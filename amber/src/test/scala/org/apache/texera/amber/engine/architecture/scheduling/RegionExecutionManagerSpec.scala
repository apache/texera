/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.texera.amber.engine.architecture.scheduling

import com.twitter.util.{Future, JavaTimer, Time, Timer}
import org.apache.pekko.actor.{ActorSystem, Props}
import org.apache.pekko.testkit.TestKit
import org.apache.texera.amber.core.storage.{
  DocumentFactory,
  ExecutionTables,
  IcebergExecutionNamespaces,
  VFSResourceType,
  VFSURIFactory
}
import org.apache.texera.amber.core.tuple.{AttributeType, Schema}
import org.apache.texera.amber.core.virtualidentity.{
  ActorVirtualIdentity,
  ChannelIdentity,
  ExecutionIdentity
}
import org.apache.texera.amber.core.workflow.OutputPort.OutputMode
import org.apache.texera.amber.core.workflow.{
  GlobalPortIdentity,
  OutputPort,
  PhysicalOp,
  PortIdentity,
  RepositoryMounts
}
import org.apache.texera.amber.core.workflow.WorkflowContext.{
  DEFAULT_EXECUTION_ID,
  DEFAULT_WORKFLOW_ID
}
import org.apache.texera.amber.engine.architecture.common.PekkoActorRefMappingService
import org.apache.texera.amber.engine.architecture.coordinator.CoordinatorConfig
import org.apache.texera.amber.engine.architecture.coordinator.execution.WorkflowExecution
import org.apache.texera.amber.engine.architecture.rpc.controlreturns._
import org.apache.texera.amber.engine.architecture.scheduling.RegionExecutionManagerTestSupport._
import org.apache.texera.amber.engine.architecture.scheduling.config.{
  OperatorConfig,
  OutputPortConfig,
  ResourceConfig,
  WorkerConfig
}
import org.apache.texera.amber.engine.architecture.worker.statistics.WorkerState
import org.apache.texera.amber.engine.common.{AmberRuntime, RecordingInlineTimer}
import org.apache.texera.amber.engine.common.virtualidentity.util.COORDINATOR
import org.scalatest.{BeforeAndAfterAll, LoneElement}
import org.scalatest.flatspec.AnyFlatSpecLike

import java.util.concurrent.{CountDownLatch, TimeUnit}
import java.util.concurrent.atomic
import scala.collection.mutable

/**
  * Tests the real region-execution lifecycle around synchronous region kill.
  *
  * The tests let the manager call the real `AsyncRPCClient.workerInterface`, capture the generated
  * `ControlInvocation`s at the coordinator output gateway, and fulfill those RPC promises
  * explicitly. This keeps the important production behavior under test:
  *
  *  - regular launch RPCs (`initializeExecutor`, `openExecutor`, `startWorker`) are allowed to
  *    complete immediately;
  *  - `endWorker` can be held pending or failed to model worker-side drain/termination behavior;
  *  - the real manager then decides when to remove actor refs, clean control channels, mark
  *    workers terminated, and allow the next region to start.
  */
class RegionExecutionManagerSpec
    extends TestKit(ActorSystem("RegionExecutionManagerSpec", AmberRuntime.pekkoConfig))
    with AnyFlatSpecLike
    with BeforeAndAfterAll
    with LoneElement
    with RegionExecutionManagerTestSupport {

  override def afterAll(): Unit = {
    TestKit.shutdownActorSystem(system)
  }

  // Stand-in backoff for the tests that care about the retry budget (how many attempts it buys)
  // rather than about the waits themselves. The real backoff values are asserted separately with
  // `RecordingInlineTimer`.
  private val fastRetryBackoffMs: Long = 5L

  "RegionExecutionManager" should "send gracefulStop only after EndWorker succeeds" in {
    val fixture = createSingleRegionFixture(endWorkerResponse = _ => None)

    launchRegion(fixture.manager)
    val completion = requestRegionCompletion(fixture.manager)

    assert(
      fixture.rpcProbe.methodTrace == Seq(InitializeExecutor, OpenExecutor, StartWorker, EndWorker)
    )
    assert(completion.poll.isEmpty)
    assert(!fixture.manager.isCompleted)
    assert(fixture.actorRefService.hasActorRef(fixture.workerId))

    fixture.rpcProbe.fulfill(fixture.rpcProbe.onlyEndWorkerCall, EmptyReturn())
    await(completion)

    assert(fixture.manager.isCompleted)
    assert(!fixture.actorRefService.hasActorRef(fixture.workerId))
    assert(workerState(fixture) == WorkerState.TERMINATED)
    assertControlChannelsAreRemoved(fixture)
  }

  private val mounts = Some(RepositoryMounts(Set("dataset-1:abc123")))

  it should "wait for the mounts of the region before initializing any executor" in {
    // What had been sent to workers at the moment the mounts were waited for.
    val waits = mutable.ArrayBuffer[(Set[String], Seq[String])]()
    var probe: CoordinatorRpcProbe = null
    val fixture = createSingleRegionFixture(
      endWorkerResponse = _ => None,
      physicalOp = createSourceOp("test-op").withRepositoryMounts(mounts),
      awaitMounted = locators => waits += ((locators, probe.methodTrace))
    )
    probe = fixture.rpcProbe

    launchRegion(fixture.manager)

    assert(waits.map(_._1) == Seq(Set("dataset-1:abc123")))
    assert(!waits.head._2.contains(InitializeExecutor))
    assert(fixture.rpcProbe.methodTrace.contains(InitializeExecutor))
  }

  it should "fail the region without initializing any executor when a mount does not appear" in {
    val fixture = createSingleRegionFixture(
      endWorkerResponse = _ => None,
      physicalOp = createSourceOp("test-op").withRepositoryMounts(mounts),
      awaitMounted = _ => throw new RuntimeException("dataset-1:abc123 did not appear as a mount")
    )

    val failure = intercept[RuntimeException](launchRegion(fixture.manager))

    assert(failure.getMessage.contains("did not appear as a mount"))
    assert(!fixture.rpcProbe.methodTrace.contains(InitializeExecutor))
  }

  it should "wait for no mount when the operators of a region name nothing" in {
    val waits = mutable.ArrayBuffer[Set[String]]()
    val fixture =
      createSingleRegionFixture(endWorkerResponse = _ => None, awaitMounted = waits += _)

    launchRegion(fixture.manager)

    assert(waits.isEmpty)
  }

  it should "retry EndWorker failures and delay gracefulStop until a retry succeeds" in {
    val attempts = new atomic.AtomicInteger(0)
    // The first EndWorker is sent on the test thread; the retry is sent later from the manager's
    // kill-retry timer thread. Block on this latch — counted down from the probe callback once the
    // retry's call has been recorded — instead of polling `endWorkerCalls` from the test thread, so
    // the test never iterates the call buffer while the timer thread is appending to it.
    val retryAttempted = new CountDownLatch(1)
    val fixture = createSingleRegionFixture(endWorkerResponse =
      _ =>
        if (attempts.incrementAndGet() == 1) {
          Some(transientEndWorkerFailure)
        } else {
          retryAttempted.countDown()
          None
        }
    )

    launchRegion(fixture.manager)
    val completion = requestRegionCompletion(fixture.manager)

    assert(
      retryAttempted.await(testTimeout.inMilliseconds, TimeUnit.MILLISECONDS),
      "EndWorker was not retried within the deadline"
    )
    assert(completion.poll.isEmpty)
    assert(!fixture.manager.isCompleted)
    assert(fixture.actorRefService.hasActorRef(fixture.workerId))

    fixture.rpcProbe.fulfill(fixture.rpcProbe.endWorkerCalls.last, EmptyReturn())
    await(completion)

    assert(fixture.manager.isCompleted)
    assert(fixture.rpcProbe.endWorkerCalls.size == 2)
    assert(!fixture.actorRefService.hasActorRef(fixture.workerId))
    assert(workerState(fixture) == WorkerState.TERMINATED)
  }

  it should "retry EndWorker when the termination timeout expires" in {
    val fixture = createSingleRegionFixture(
      endWorkerResponse = _ => None,
      maxTerminationAttempts = 2,
      killRetryBaseBackoffMs = fastRetryBackoffMs,
      terminationTimeoutMs = 10L
    )

    launchRegion(fixture.manager)
    val completion = requestRegionCompletion(fixture.manager)

    val failure = intercept[IllegalStateException] {
      await(completion)
    }

    assert(failure.getMessage.contains("could not be terminated after 2 attempts"))
    assert(fixture.rpcProbe.endWorkerCalls.size == 2)
    assert(!fixture.manager.isCompleted)
  }

  it should "complete once a retry succeeds after the termination timeout expired" in {
    // First attempt times out; the retry succeeds.
    val attempts = new atomic.AtomicInteger(0)
    val fixture = createSingleRegionFixture(
      endWorkerResponse = _ => if (attempts.incrementAndGet() == 1) None else Some(EmptyReturn()),
      maxTerminationAttempts = 2,
      killRetryBaseBackoffMs = fastRetryBackoffMs,
      terminationTimeoutMs = 50L
    )

    launchRegion(fixture.manager)
    val completion = requestRegionCompletion(fixture.manager)
    await(completion)

    assert(fixture.manager.isCompleted)
    assert(fixture.rpcProbe.endWorkerCalls.size == 2)
    assert(!fixture.actorRefService.hasActorRef(fixture.workerId))
    assert(workerState(fixture) == WorkerState.TERMINATED)
  }

  it should "leave the actor ref and control channels in place when gracefulStop itself times out" in {
    // Block the worker so gracefulStop times out. Cleanup should not happen on failure.
    val blockGate = new CountDownLatch(1)
    val physicalOp = createSourceOp("test-op")
    val workerId = createWorkerId(physicalOp)
    val region = createSingleWorkerRegion(1, physicalOp, workerId)

    val workflowExecution = WorkflowExecution()
    seedReusableWorkerExecution(workflowExecution, seedRegionId = 0, physicalOp, workerId)
    workflowExecution.initRegionExecution(region)

    val rpcProbe = new CoordinatorRpcProbe(_ => Some(EmptyReturn()))
    val coordinator = createCoordinatorHarness(rpcProbe)
    val workerRef = system.actorOf(Props(new BlockingActor(blockGate)))
    coordinator.actorRefService.registerActorRef(workerId, workerRef)
    workerRef ! BlockingActor.Block

    val controlChannelId = ChannelIdentity(workerId, COORDINATOR, isControl = true)
    rpcProbe.inputGateway.getChannel(controlChannelId)
    rpcProbe.outputGateway.getSequenceNumber(
      ChannelIdentity(COORDINATOR, workerId, isControl = true)
    )

    val manager = new RegionExecutionManager(
      region,
      isRestart = false,
      workflowExecution,
      rpcProbe.asyncRPCClient,
      CoordinatorConfig(None, None, None, None),
      coordinator.actorService,
      coordinator.actorRefService,
      maxTerminationAttempts = 1,
      killRetryBaseBackoffMs = fastRetryBackoffMs,
      killRetryTimer = new JavaTimer(true),
      terminationTimeoutMs = 50L
    )

    try {
      await(manager.syncStatusAndTransitionRegionExecutionPhase())
      val failure = intercept[IllegalStateException] {
        await(manager.syncStatusAndTransitionRegionExecutionPhase())
      }

      assert(failure.getMessage.contains("could not be terminated after 1 attempt"))
      assert(!manager.isCompleted)
      assert(coordinator.actorRefService.hasActorRef(workerId))
      assert(rpcProbe.inputGateway.getAllControlChannels.exists(_.channelId == controlChannelId))
    } finally {
      blockGate.countDown()
    }
  }

  it should "not complete the region until the coordinator has processed the cleanup message" in {
    // Hold cleanup on the coordinator thread and verify completion waits for it.
    val cleanupStarted = new CountDownLatch(1)
    val cleanupGate = new CountDownLatch(1)
    val fixture = createSingleRegionFixture(
      endWorkerResponse = _ => None,
      beforeCleanup = () => {
        cleanupStarted.countDown()
        cleanupGate.await()
      }
    )

    launchRegion(fixture.manager)
    val completion = requestRegionCompletion(fixture.manager)
    fixture.rpcProbe.fulfill(fixture.rpcProbe.onlyEndWorkerCall, EmptyReturn())

    assert(
      cleanupStarted.await(testTimeout.inMilliseconds, TimeUnit.MILLISECONDS),
      "cleanup was never attempted"
    )
    assert(completion.poll.isEmpty, "region completed before the coordinator processed cleanup")
    assert(!fixture.manager.isCompleted)

    cleanupGate.countDown()
    await(completion)

    assert(fixture.manager.isCompleted)
  }

  it should "give up with a descriptive error once the EndWorker retry budget is exhausted" in {
    // EndWorker always fails: a worker that never finishes draining.
    val fixture = createSingleRegionFixture(
      endWorkerResponse = _ => Some(transientEndWorkerFailure),
      maxTerminationAttempts = 3,
      killRetryBaseBackoffMs = fastRetryBackoffMs
    )

    launchRegion(fixture.manager)
    val completion = requestRegionCompletion(fixture.manager)

    val failure = intercept[IllegalStateException] {
      await(completion)
    }
    assert(failure.getMessage.contains("could not be terminated after 3 attempts"))
    assert(!fixture.manager.isCompleted)
    assert(fixture.rpcProbe.endWorkerCalls.size == 3)
    assert(fixture.actorRefService.hasActorRef(fixture.workerId))
  }

  it should "give up after a single attempt when the budget is one" in {
    // A budget of one means no retries: the first failure is final, and nothing is ever handed to
    // the retry timer.
    val timer = new RecordingInlineTimer
    val fixture = createSingleRegionFixture(
      endWorkerResponse = _ => Some(transientEndWorkerFailure),
      maxTerminationAttempts = 1,
      killRetryTimer = timer
    )

    launchRegion(fixture.manager)
    val completion = requestRegionCompletion(fixture.manager)

    val failure = intercept[IllegalStateException] {
      await(completion)
    }
    assert(failure.getMessage.contains("could not be terminated after 1 attempt"))
    assert(failure.getMessage.contains(fixture.workerId.toString))
    assert(fixture.rpcProbe.endWorkerCalls.size == 1)
    assert(timer.recordedDelaysInMillis.isEmpty)
  }

  it should "complete when EndWorker finally succeeds on the last permitted attempt" in {
    // Fail every attempt but the last permitted one. The give-up branch only fires when an attempt
    // both fails AND is the final one, so a success on attempt == budget must still complete the
    // region rather than report it as un-terminable. This pins the off-by-one boundary.
    val attempts = new atomic.AtomicInteger(0)
    val fixture = createSingleRegionFixture(
      endWorkerResponse = _ =>
        if (attempts.incrementAndGet() < 2) {
          Some(transientEndWorkerFailure)
        } else {
          Some(EmptyReturn())
        },
      maxTerminationAttempts = 2,
      killRetryBaseBackoffMs = fastRetryBackoffMs
    )

    launchRegion(fixture.manager)
    val completion = requestRegionCompletion(fixture.manager)

    await(completion)
    assert(fixture.manager.isCompleted)
    assert(fixture.rpcProbe.endWorkerCalls.size == 2)
    assert(!fixture.actorRefService.hasActorRef(fixture.workerId))
    assert(workerState(fixture) == WorkerState.TERMINATED)
  }

  it should "list every still-running worker and preserve the cause when giving up" in {
    // A region with several workers, all of which never finish draining. The give-up error must
    // name each stuck worker (so the user can act on it) and chain the underlying failure as cause.
    val fixture = createMultiWorkerGiveUpFixture(
      workerCount = 3,
      maxTerminationAttempts = 2,
      killRetryBaseBackoffMs = fastRetryBackoffMs
    )

    launchRegion(fixture.manager)
    val completion = requestRegionCompletion(fixture.manager)

    val failure = intercept[IllegalStateException] {
      await(completion)
    }
    assert(failure.getMessage.contains("could not be terminated after 2 attempts"))
    fixture.workerIds.foreach { workerId =>
      assert(failure.getMessage.contains(workerId.toString))
    }
    assert(failure.getCause != null)
    assert(!fixture.manager.isCompleted)
    // EndWorker is sent to every worker on every attempt.
    assert(fixture.rpcProbe.endWorkerCalls.size == fixture.workerIds.size * 2)
  }

  it should "default to a bounded ~25.4s termination budget" in {
    // 4 attempts from a 200 ms base, doubling: 200 + 400 + 800 ms = ~1.4 s of backoff, plus
    // a 6 s timeout per attempt. Worst-case teardown is ~25.4 s. This is the documented
    // contract for how long a stuck region blocks before failing loudly; pin it so changes
    // are deliberate.
    assert(RegionExecutionManager.DefaultMaxTerminationAttempts == 4)
    assert(RegionExecutionManager.DefaultKillRetryBaseBackoffMs == 200L)
    assert(RegionExecutionManager.DefaultTerminationTimeoutMs == 6000L)
  }

  it should "back off exponentially and stop once the retry budget is exhausted" in {
    // Pins what the defaults mean in practice: the manager asks for 200, then 400, then 800 ms,
    // and makes 4 EndWorker attempts. Asserted through the timer rather than through
    // `Utils.retry`'s own unit tests, so a wrong base or attempt count here is caught too.
    // The inline timer runs each wait immediately, so this costs no wall-clock time.
    val timer = new RecordingInlineTimer
    Time.withCurrentTimeFrozen { _ =>
      val fixture = createSingleRegionFixture(
        endWorkerResponse = _ => Some(transientEndWorkerFailure),
        killRetryTimer = timer,
        // Disable the termination timeout for this frozen-time retry test.
        terminationTimeoutMs = Long.MaxValue
      )

      launchRegion(fixture.manager)
      val failure = intercept[IllegalStateException] {
        await(requestRegionCompletion(fixture.manager))
      }

      assert(failure.getMessage.contains("could not be terminated after 4 attempts"))
      assert(fixture.rpcProbe.endWorkerCalls.size == 4)
      assert(timer.recordedDelaysInMillis == Seq(200L, 400L, 800L))
    }
  }

  it should "spend only the delays it needs when a retry succeeds" in {
    // A region that terminates on attempt 2 must wait 200 ms once and stop there, rather than
    // walking the rest of the backoff.
    val attempts = new atomic.AtomicInteger(0)
    val timer = new RecordingInlineTimer
    Time.withCurrentTimeFrozen { _ =>
      val fixture = createSingleRegionFixture(
        endWorkerResponse = _ =>
          if (attempts.incrementAndGet() == 1) Some(transientEndWorkerFailure)
          else Some(EmptyReturn()),
        killRetryTimer = timer,
        // Disable the termination timeout for this frozen-time retry test.
        terminationTimeoutMs = Long.MaxValue
      )

      launchRegion(fixture.manager)
      await(requestRegionCompletion(fixture.manager))

      assert(fixture.manager.isCompleted)
      assert(fixture.rpcProbe.endWorkerCalls.size == 2)
      assert(timer.recordedDelaysInMillis == Seq(200L))
    }
  }

  it should "surface the underlying cause when an output port schema is unavailable" in {
    // Reproduces issue #3546: when schema inference for an output port fails (e.g. because a
    // dataset used by the workflow has not been shared with the running user), the port's
    // schema is stored as a `Left(cause)`. The manager must surface that real cause rather
    // than discarding it behind a generic "Schema is missing" message.
    val cause = new RuntimeException("User texera1 has no access to dataset 'iris'")
    val manager = managerWithOutputStorage(Left(cause))

    val thrown = intercept[IllegalStateException] {
      await(manager.syncStatusAndTransitionRegionExecutionPhase())
    }
    assert(thrown.getCause eq cause)
    assert(thrown.getMessage.contains(cause.getMessage))
  }

  it should "fall back to the throwable's string form when the cause has no message" in {
    // Some throwables (e.g. NullPointerException) carry a null message; the surfaced text must
    // not read "...: null".
    val cause = new NullPointerException()
    assert(cause.getMessage == null)
    val manager = managerWithOutputStorage(Left(cause))

    val thrown = intercept[IllegalStateException] {
      await(manager.syncStatusAndTransitionRegionExecutionPhase())
    }
    assert(thrown.getCause eq cause)
    assert(thrown.getMessage.contains(cause.toString))
    assert(!thrown.getMessage.endsWith("null"))
  }

  it should "create the table of a result with the output mode of its port" in {
    val executionId = ExecutionIdentity(983205)
    val schema = Schema().add("text", AttributeType.STRING)
    new IcebergExecutionNamespaces().create(executionId, None)
    val manager =
      managerWithOutputStorage(Right(schema), OutputMode.SINGLE_SNAPSHOT, executionId)

    launchRegion(manager)

    val result = ExecutionTables.of(DEFAULT_WORKFLOW_ID, executionId, None).loneElement
    assert(result.kind == VFSResourceType.RESULT)
    assert(result.outputMode.contains(OutputMode.SINGLE_SNAPSHOT))
    assert(DocumentFactory.openDocument(result.uri)._2.contains(schema))
  }

  /**
    * Builds a manager for a single-source region whose only output port has the given schema and a
    * configured output storage, so that the non-dependee phase reaches
    * `createOutputPortStorageObjects` and attempts to read that schema.
    */
  private def managerWithOutputStorage(
      schema: Either[Throwable, Schema],
      mode: OutputMode = OutputMode.SET_SNAPSHOT,
      executionId: ExecutionIdentity = DEFAULT_EXECUTION_ID
  ): RegionExecutionManager = {
    val portId = PortIdentity(0)
    val physicalOp = createSourceOp("stored-output-op")
      .copy(outputPorts = Map(portId -> ((OutputPort(portId, mode = mode), List.empty, schema))))

    val workerId = createWorkerId(physicalOp)
    val globalPortId = GlobalPortIdentity(physicalOp.id, portId)
    val storageBase =
      VFSURIFactory.createPortBaseURI(DEFAULT_WORKFLOW_ID, executionId, globalPortId)
    val region = Region(
      RegionIdentity(1),
      physicalOps = Set(physicalOp),
      physicalLinks = Set.empty,
      resourceConfig = Some(
        ResourceConfig(
          operatorConfigs = Map(physicalOp.id -> OperatorConfig(List(WorkerConfig(workerId)))),
          portConfigs = Map(globalPortId -> OutputPortConfig(storageBase))
        )
      )
    )

    val workflowExecution = WorkflowExecution()
    seedReusableWorkerExecution(workflowExecution, seedRegionId = 0, physicalOp, workerId)
    workflowExecution.initRegionExecution(region)

    val rpcProbe = new CoordinatorRpcProbe(_ => None)
    val coordinator = createCoordinatorHarness(rpcProbe)
    registerLiveWorker(coordinator.actorRefService, workerId)

    new RegionExecutionManager(
      region,
      isRestart = false,
      workflowExecution,
      rpcProbe.asyncRPCClient,
      CoordinatorConfig(None, None, None, None),
      coordinator.actorService,
      coordinator.actorRefService
    )
  }

  private case class SingleRegionFixture(
      manager: RegionExecutionManager,
      rpcProbe: CoordinatorRpcProbe,
      workflowExecution: WorkflowExecution,
      region: Region,
      physicalOp: PhysicalOp,
      workerId: ActorVirtualIdentity,
      actorRefService: PekkoActorRefMappingService
  )

  private def createSingleRegionFixture(
      endWorkerResponse: WorkerRpcCall => Option[ControlReturn],
      maxTerminationAttempts: Int = RegionExecutionManager.DefaultMaxTerminationAttempts,
      killRetryBaseBackoffMs: Long = RegionExecutionManager.DefaultKillRetryBaseBackoffMs,
      killRetryTimer: Timer = new JavaTimer(true),
      terminationTimeoutMs: Long = RegionExecutionManager.DefaultTerminationTimeoutMs,
      physicalOp: PhysicalOp = createSourceOp("test-op"),
      awaitMounted: Set[String] => Unit = _ => (),
      beforeCleanup: () => Unit = () => ()
  ): SingleRegionFixture = {
    val workerId = createWorkerId(physicalOp)
    val region = createSingleWorkerRegion(1, physicalOp, workerId)

    val workflowExecution = WorkflowExecution()
    seedReusableWorkerExecution(workflowExecution, seedRegionId = 0, physicalOp, workerId)
    workflowExecution.initRegionExecution(region)

    val rpcProbe = new CoordinatorRpcProbe(endWorkerResponse)
    val coordinator = createCoordinatorHarness(rpcProbe, beforeCleanup)
    registerLiveWorker(coordinator.actorRefService, workerId)

    // Seed stale control channels to verify that successful termination removes them.
    rpcProbe.inputGateway.getChannel(ChannelIdentity(workerId, COORDINATOR, isControl = true))
    rpcProbe.outputGateway.getSequenceNumber(
      ChannelIdentity(COORDINATOR, workerId, isControl = true)
    )

    val manager = new RegionExecutionManager(
      region,
      isRestart = false,
      workflowExecution,
      rpcProbe.asyncRPCClient,
      CoordinatorConfig(None, None, None, None),
      coordinator.actorService,
      coordinator.actorRefService,
      maxTerminationAttempts,
      killRetryBaseBackoffMs,
      killRetryTimer,
      terminationTimeoutMs = terminationTimeoutMs,
      awaitMounted = awaitMounted
    )

    SingleRegionFixture(
      manager = manager,
      rpcProbe = rpcProbe,
      workflowExecution = workflowExecution,
      region = region,
      physicalOp = physicalOp,
      workerId = workerId,
      actorRefService = coordinator.actorRefService
    )
  }

  private case class MultiWorkerFixture(
      manager: RegionExecutionManager,
      rpcProbe: CoordinatorRpcProbe,
      workerIds: Seq[ActorVirtualIdentity]
  )

  // A region whose workers all fail EndWorker forever, used to exercise the give-up path's
  // aggregation over multiple workers.
  private def createMultiWorkerGiveUpFixture(
      workerCount: Int,
      maxTerminationAttempts: Int,
      killRetryBaseBackoffMs: Long
  ): MultiWorkerFixture = {
    val physicalOp = createSourceOp("multi-op")
    val workerIds = createWorkerIds(physicalOp, workerCount)
    val region = createWorkerRegion(1, physicalOp, workerIds)

    val workflowExecution = WorkflowExecution()
    seedReusableWorkerExecutions(workflowExecution, seedRegionId = 0, physicalOp, workerIds)
    workflowExecution.initRegionExecution(region)

    val rpcProbe = new CoordinatorRpcProbe(_ => Some(transientEndWorkerFailure))
    val coordinator = createCoordinatorHarness(rpcProbe)
    workerIds.foreach(registerLiveWorker(coordinator.actorRefService, _))

    val manager = new RegionExecutionManager(
      region,
      isRestart = false,
      workflowExecution,
      rpcProbe.asyncRPCClient,
      CoordinatorConfig(None, None, None, None),
      coordinator.actorService,
      coordinator.actorRefService,
      maxTerminationAttempts,
      killRetryBaseBackoffMs
    )

    MultiWorkerFixture(manager, rpcProbe, workerIds)
  }

  private def launchRegion(manager: RegionExecutionManager): Unit = {
    await(manager.syncStatusAndTransitionRegionExecutionPhase())
  }

  private def requestRegionCompletion(
      manager: RegionExecutionManager
  ): Future[Unit] = {
    manager.syncStatusAndTransitionRegionExecutionPhase()
  }

  private def workerState(fixture: SingleRegionFixture): WorkerState =
    fixture.workflowExecution
      .getRegionExecution(fixture.region.id)
      .getOperatorExecution(fixture.physicalOp.id)
      .getWorkerExecution(fixture.workerId)
      .getState

  private def assertControlChannelsAreRemoved(fixture: SingleRegionFixture): Unit = {
    assert(
      !fixture.rpcProbe.inputGateway.getAllControlChannels.exists(
        _.channelId == ChannelIdentity(fixture.workerId, COORDINATOR, isControl = true)
      )
    )
    assert(
      !fixture.rpcProbe.outputGateway.getActiveChannels.exists(
        _ == ChannelIdentity(COORDINATOR, fixture.workerId, isControl = true)
      )
    )
  }

  private def transientEndWorkerFailure: ControlError =
    ControlError(
      errorMessage = "transient EndWorker failure",
      errorDetails = "",
      stackTrace = "",
      language = ErrorLanguage.SCALA
    )
}
