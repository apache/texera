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

import com.twitter.util.{Future, Time, TimeoutException}
import org.apache.pekko.actor.{ActorSystem, Cancellable, Props}
import org.apache.pekko.pattern.AskTimeoutException
import org.apache.pekko.testkit.TestKit
import org.apache.texera.amber.core.executor.{OpExecInitInfo, OpExecWithClassName}
import org.apache.texera.amber.core.storage.VFSURIFactory
import org.apache.texera.amber.core.virtualidentity.{ActorVirtualIdentity, ChannelIdentity}
import org.apache.texera.amber.core.workflow.{
  ExecutionTimeBinding,
  GlobalPortIdentity,
  OutputPort,
  PhysicalOp,
  PortIdentity
}
import org.apache.texera.amber.core.workflow.WorkflowContext.{
  DEFAULT_EXECUTION_ID,
  DEFAULT_WORKFLOW_ID
}
import org.apache.texera.amber.engine.architecture.common.{
  PekkoActorRefMappingService,
  PekkoActorService
}
import org.apache.texera.amber.engine.architecture.coordinator.{Coordinator, CoordinatorConfig}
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
import org.apache.texera.amber.engine.common.AmberRuntime
import org.apache.texera.amber.engine.common.virtualidentity.util.COORDINATOR
import org.scalatest.BeforeAndAfterAll
import org.scalatest.flatspec.AnyFlatSpecLike

import java.util.concurrent.{CountDownLatch, TimeUnit}
import java.util.concurrent.atomic
import scala.collection.mutable
import scala.concurrent.duration._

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
    with RegionExecutionManagerTestSupport {

  override def afterAll(): Unit = {
    TestKit.shutdownActorSystem(system)
  }

  // Stand-in backoff for the tests that care about the retry budget (how many attempts it buys)
  // rather than about the waits themselves. The real backoff values are asserted separately by
  // recording delays through the test `PekkoActorService` with immediate execution.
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

  it should "mount the region's repositories before initializing any executor" in {
    val binding = new ExecutionTimeBinding {
      override def opExecInitInfo: OpExecInitInfo = OpExecWithClassName("bound")
      override def mountLocators: Set[String] = Set("dataset-1:abc123")
    }
    // What had been sent to workers at the moment the mount was asked for.
    val mounts = mutable.ArrayBuffer[(Set[String], Seq[String])]()
    var probe: CoordinatorRpcProbe = null
    val fixture = createSingleRegionFixture(
      endWorkerResponse = _ => None,
      physicalOp = createSourceOp("test-op").withExecutionTimeBinding(Some(binding)),
      ensureMounted = locators => mounts += ((locators, probe.methodTrace))
    )
    probe = fixture.rpcProbe

    launchRegion(fixture.manager)

    assert(mounts.map(_._1) == Seq(Set("dataset-1:abc123")))
    assert(!mounts.head._2.contains(InitializeExecutor))
    assert(fixture.rpcProbe.methodTrace.contains(InitializeExecutor))
  }

  it should "fail the region without initializing any executor when a mount is refused" in {
    val binding = new ExecutionTimeBinding {
      override def opExecInitInfo: OpExecInitInfo = OpExecWithClassName("bound")
      override def mountLocators: Set[String] = Set("dataset-1:abc123")
    }
    val fixture = createSingleRegionFixture(
      endWorkerResponse = _ => None,
      physicalOp = createSourceOp("test-op").withExecutionTimeBinding(Some(binding)),
      ensureMounted = _ => throw new RuntimeException("the mount request was refused: HTTP 403")
    )

    val failure = intercept[RuntimeException](launchRegion(fixture.manager))

    assert(failure.getMessage.contains("HTTP 403"))
    assert(!fixture.rpcProbe.methodTrace.contains(InitializeExecutor))
  }

  it should "not mount anything for a region whose operators name nothing" in {
    val mounts = mutable.ArrayBuffer[Set[String]]()
    val fixture =
      createSingleRegionFixture(endWorkerResponse = _ => None, ensureMounted = mounts += _)

    launchRegion(fixture.manager)

    assert(mounts.isEmpty)
  }

  it should "retry EndWorker failures and delay gracefulStop until a retry succeeds" in {
    val attempts = new atomic.AtomicInteger(0)
    // The first EndWorker is sent on the test thread; the retry is sent later from the coordinator
    // actor thread. Block on this latch — counted down from the probe callback once the retry's
    // call has been recorded — instead of polling `endWorkerCalls` from the test thread, so the
    // test never iterates the call buffer while the coordinator thread is appending to it.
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

  it should "run EndWorker retries on the coordinator actor thread and wait for an in-progress coordinator turn" in {
    val attempts = new atomic.AtomicInteger(0)
    val retryAttempted = new CountDownLatch(1)
    val retryRanOnCoordinator = new atomic.AtomicBoolean(false)
    val coordinatorBusy = new CountDownLatch(1)
    val coordinatorGate = new CountDownLatch(1)
    val isOnCoordinatorThreadRef = new atomic.AtomicReference[() => Boolean](() => false)

    val fixture = createSingleRegionFixture(
      endWorkerResponse = _ =>
        if (attempts.incrementAndGet() == 1) {
          Some(transientEndWorkerFailure)
        } else {
          retryRanOnCoordinator.set(isOnCoordinatorThreadRef.get()())
          retryAttempted.countDown()
          Some(EmptyReturn())
        },
      maxTerminationAttempts = 2,
      killRetryBaseBackoffMs = fastRetryBackoffMs
    )
    isOnCoordinatorThreadRef.set(fixture.isOnCoordinatorThread)

    launchRegion(fixture.manager)

    // Hold the coordinator actor mid-turn so a retry running directly on the timer thread would
    // race with it, while a properly serialized retry must wait in the coordinator mailbox.
    fixture.actorService.self ! Coordinator.RunOnCoordinatorThread(() => {
      coordinatorBusy.countDown()
      coordinatorGate.await()
    })
    assert(
      coordinatorBusy.await(testTimeout.inMilliseconds, TimeUnit.MILLISECONDS),
      "coordinator actor never entered its blocking turn"
    )

    try {
      val completion = requestRegionCompletion(fixture.manager)
      assert(
        !retryAttempted.await(50L, TimeUnit.MILLISECONDS),
        "EndWorker retry executed concurrently while the coordinator actor was busy"
      )

      coordinatorGate.countDown()
      await(completion)

      assert(fixture.manager.isCompleted)
      assert(fixture.rpcProbe.endWorkerCalls.size == 2)
      assert(retryRanOnCoordinator.get(), "EndWorker retry did not run on the coordinator thread")
      val scheduled = fixture.scheduledOnceCancellables()
      // Attempt 1 fails synchronously before `.within` arms a timer, so `actorService.scheduleOnce`
      // is called for the retry backoff sleep and attempt 2's `.within` timeout (cancelled on success).
      assert(scheduled.size == 2)
      assert(scheduled.last.isCancelled)
    } finally {
      coordinatorGate.countDown()
    }
  }

  it should "run timeout retries and exhaustion callbacks on the coordinator actor thread" in {
    val attempts = new atomic.AtomicInteger(0)
    val retryRanOnCoordinator = new atomic.AtomicBoolean(false)
    val failureCallbackOnCoordinator = new atomic.AtomicBoolean(false)
    val failureObserved = new CountDownLatch(1)
    val coordinatorBusy = new CountDownLatch(1)
    val coordinatorGate = new CountDownLatch(1)
    val isOnCoordinatorThreadRef = new atomic.AtomicReference[() => Boolean](() => false)

    val fixture = createSingleRegionFixture(
      endWorkerResponse = _ => {
        if (attempts.incrementAndGet() == 2) {
          retryRanOnCoordinator.set(isOnCoordinatorThreadRef.get()())
        }
        None
      },
      maxTerminationAttempts = 2,
      killRetryBaseBackoffMs = fastRetryBackoffMs,
      terminationTimeoutMs = 20L
    )
    isOnCoordinatorThreadRef.set(fixture.isOnCoordinatorThread)

    launchRegion(fixture.manager)

    // Hold the coordinator mailbox until `onFailure` is attached so the termination future cannot
    // already be satisfied before the callback is registered.
    fixture.actorService.self ! Coordinator.RunOnCoordinatorThread(() => {
      coordinatorBusy.countDown()
      coordinatorGate.await()
    })
    assert(
      coordinatorBusy.await(testTimeout.inMilliseconds, TimeUnit.MILLISECONDS),
      "coordinator actor never entered its blocking turn"
    )

    try {
      val completion = requestRegionCompletion(fixture.manager)
      completion.onFailure { _ =>
        failureCallbackOnCoordinator.set(fixture.isOnCoordinatorThread())
        failureObserved.countDown()
      }
      coordinatorGate.countDown()

      intercept[IllegalStateException](await(completion))
      assert(
        failureObserved.await(testTimeout.inMilliseconds, TimeUnit.MILLISECONDS),
        "failure callback never fired"
      )
      assert(fixture.rpcProbe.endWorkerCalls.size == 2)
      assert(
        retryRanOnCoordinator.get(),
        "timeout-triggered retry did not run on the coordinator thread"
      )
      assert(
        failureCallbackOnCoordinator.get(),
        "timeout exhaustion callback did not run on the coordinator thread"
      )
      // Attempt 1 timeout + retry backoff sleep + attempt 2 timeout, all via actorService.scheduleOnce.
      assert(fixture.scheduledOnceCancellables().size == 3)
    } finally {
      coordinatorGate.countDown()
    }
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
    withBlockedGracefulStopFixture(
      // Disable `.within` so failure comes from `gracefulStop`'s own timeout, not the attempt timer.
      terminationTimeoutMs = Long.MaxValue,
      gracefulStopTimeoutMs = 50L
    ) { fixture =>
      launchRegion(fixture.manager)
      val failure = intercept[IllegalStateException] {
        await(requestRegionCompletion(fixture.manager))
      }

      assert(failure.getMessage.contains("could not be terminated after 1 attempt"))
      assert(failure.getCause.isInstanceOf[AskTimeoutException])
      assert(!fixture.manager.isCompleted)
      assert(workerState(fixture) != WorkerState.TERMINATED)
      assert(fixture.actorRefService.hasActorRef(fixture.workerId))
      assertControlChannelsAreIntact(fixture)
    }
  }

  it should "leave the actor ref and control channels in place when the termination deadline expires during gracefulStop" in {
    // EndWorker completes, then the worker blocks in gracefulStop so the overall attempt deadline
    // (`.within`) expires before gracefulStop's own timeout does.
    withBlockedGracefulStopFixture(
      terminationTimeoutMs = 50L,
      gracefulStopTimeoutMs = RegionExecutionManager.DefaultGracefulStopTimeoutMs
    ) { fixture =>
      launchRegion(fixture.manager)
      val failure = intercept[IllegalStateException] {
        await(requestRegionCompletion(fixture.manager))
      }

      assert(failure.getMessage.contains("could not be terminated after 1 attempt"))
      assert(failure.getCause.isInstanceOf[TimeoutException])
      assert(!fixture.manager.isCompleted)
      assert(workerState(fixture) != WorkerState.TERMINATED)
      assert(fixture.actorRefService.hasActorRef(fixture.workerId))
      assertControlChannelsAreIntact(fixture)
    }
  }

  it should "run gracefulStop timeout retries and exhaustion callbacks on the coordinator actor thread" in {
    val blockGate = new CountDownLatch(1)
    val attempts = new atomic.AtomicInteger(0)
    val retryRanOnCoordinator = new atomic.AtomicBoolean(false)
    val failureCallbackOnCoordinator = new atomic.AtomicBoolean(false)
    val failureObserved = new CountDownLatch(1)
    val coordinatorBusy = new CountDownLatch(1)
    val coordinatorGate = new CountDownLatch(1)
    val isOnCoordinatorThreadRef = new atomic.AtomicReference[() => Boolean](() => false)

    val physicalOp = createSourceOp("test-op")
    val workerId = createWorkerId(physicalOp)
    val region = createSingleWorkerRegion(1, physicalOp, workerId)

    val workflowExecution = WorkflowExecution()
    seedReusableWorkerExecution(workflowExecution, seedRegionId = 0, physicalOp, workerId)
    workflowExecution.initRegionExecution(region)

    val rpcProbe = new CoordinatorRpcProbe(_ => {
      if (attempts.incrementAndGet() == 2) {
        retryRanOnCoordinator.set(isOnCoordinatorThreadRef.get()())
      }
      Some(EmptyReturn())
    })
    val coordinator = createCoordinatorHarness()
    isOnCoordinatorThreadRef.set(coordinator.isOnCoordinatorThread)

    val workerRef = system.actorOf(Props(new BlockingActor(blockGate)))
    coordinator.actorRefService.registerActorRef(workerId, workerRef)
    workerRef ! BlockingActor.Block

    val manager = new RegionExecutionManager(
      region,
      isRestart = false,
      workflowExecution,
      rpcProbe.asyncRPCClient,
      CoordinatorConfig(None, None, None, None),
      coordinator.actorService,
      coordinator.actorRefService,
      maxTerminationAttempts = 2,
      killRetryBaseBackoffMs = fastRetryBackoffMs,
      // Disable `.within` so failure comes from `gracefulStop`'s own timeout, not the attempt timer.
      terminationTimeoutMs = Long.MaxValue,
      gracefulStopTimeoutMs = 20L
    )

    try {
      launchRegion(manager)

      // Hold the coordinator mailbox until `onFailure` is attached so the termination future cannot
      // already be satisfied before the callback is registered.
      coordinator.actorService.self ! Coordinator.RunOnCoordinatorThread(() => {
        coordinatorBusy.countDown()
        coordinatorGate.await()
      })
      assert(
        coordinatorBusy.await(testTimeout.inMilliseconds, TimeUnit.MILLISECONDS),
        "coordinator actor never entered its blocking turn"
      )

      val completion = requestRegionCompletion(manager)
      completion.onFailure { _ =>
        failureCallbackOnCoordinator.set(coordinator.isOnCoordinatorThread())
        failureObserved.countDown()
      }
      coordinatorGate.countDown()

      val failure = intercept[IllegalStateException](await(completion))
      assert(failure.getCause.isInstanceOf[AskTimeoutException])
      assert(
        failureObserved.await(testTimeout.inMilliseconds, TimeUnit.MILLISECONDS),
        "failure callback never fired"
      )
      assert(rpcProbe.endWorkerCalls.size == 2)
      assert(
        retryRanOnCoordinator.get(),
        "gracefulStop-timeout retry did not run on the coordinator thread"
      )
      assert(
        failureCallbackOnCoordinator.get(),
        "gracefulStop exhaustion callback did not run on the coordinator thread"
      )
      // `.within` is disabled here, so the single scheduled task is the retry backoff sleep.
      assert(coordinator.scheduledOnceCancellables().size == 1)
    } finally {
      coordinatorGate.countDown()
      blockGate.countDown()
    }
  }

  it should "run cleanup and complete the region on the coordinator thread in a single turn after gracefulStop" in {
    val coordinatorBusy = new CountDownLatch(1)
    val coordinatorGate = new CountDownLatch(1)
    val completionOnCoordinator = new atomic.AtomicBoolean(false)
    val completionObserved = new CountDownLatch(1)
    val turnsAtCompletion = new atomic.AtomicInteger(0)

    val fixture = createSingleRegionFixture(endWorkerResponse = _ => None)

    launchRegion(fixture.manager)

    // Hold the coordinator actor mid-turn so gracefulStop finishes while the mailbox is blocked.
    fixture.actorService.self ! Coordinator.RunOnCoordinatorThread(() => {
      coordinatorBusy.countDown()
      coordinatorGate.await()
    })
    assert(
      coordinatorBusy.await(testTimeout.inMilliseconds, TimeUnit.MILLISECONDS),
      "coordinator actor never entered its blocking turn"
    )

    try {
      watch(fixture.workerRef)
      val completion = requestRegionCompletion(fixture.manager)
      completion.onSuccess { _ =>
        completionOnCoordinator.set(fixture.isOnCoordinatorThread())
        turnsAtCompletion.set(fixture.runOnCoordinatorCount())
        completionObserved.countDown()
      }
      fixture.rpcProbe.fulfill(fixture.rpcProbe.onlyEndWorkerCall, EmptyReturn())

      // Wait until gracefulStop has actually stopped the worker while the coordinator turn is
      // still held; cleanup and completion must wait for the coordinator mailbox to advance.
      expectTerminated(fixture.workerRef, 5.seconds)
      assert(completion.poll.isEmpty, "region completed while the coordinator mailbox was blocked")
      assert(!fixture.manager.isCompleted)
      assert(fixture.actorRefService.hasActorRef(fixture.workerId))
      assert(workerState(fixture) != WorkerState.TERMINATED)

      coordinatorGate.countDown()
      await(completion)
      assert(
        completionObserved.await(testTimeout.inMilliseconds, TimeUnit.MILLISECONDS),
        "completion callback never fired"
      )

      assert(fixture.manager.isCompleted)
      assert(!fixture.actorRefService.hasActorRef(fixture.workerId))
      assert(workerState(fixture) == WorkerState.TERMINATED)
      assertControlChannelsAreRemoved(fixture)
      assert(
        completionOnCoordinator.get(),
        "cleanup and completion did not run on the coordinator thread"
      )
      // Turn 1 is the blocking turn above; turn 2 is gracefulStop settling via
      // RunOnCoordinatorThread. Cleanup must finish inside turn 2 with no extra mailbox hop.
      assert(turnsAtCompletion.get() == 2)
      val scheduled = fixture.scheduledOnceCancellables()
      assert(scheduled.size == 1)
      assert(scheduled.head.isCancelled)
    } finally {
      coordinatorGate.countDown()
    }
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
    assertControlChannelsAreIntact(fixture)
  }

  it should "give up after a single attempt when the budget is one" in {
    // A budget of one means no retries: the first failure is final, and nothing is ever handed to
    // the scheduler.
    val fixture = createSingleRegionFixture(
      endWorkerResponse = _ => Some(transientEndWorkerFailure),
      maxTerminationAttempts = 1
    )

    launchRegion(fixture.manager)
    val completion = requestRegionCompletion(fixture.manager)

    val failure = intercept[IllegalStateException] {
      await(completion)
    }
    assert(failure.getMessage.contains("could not be terminated after 1 attempt"))
    assert(failure.getMessage.contains(fixture.workerId.toString))
    assert(fixture.rpcProbe.endWorkerCalls.size == 1)
    assert(fixture.scheduledOnceDelays().isEmpty)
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
    // and makes 4 EndWorker attempts. Asserted through `actorService.scheduleOnce` rather than
    // through `Utils.retry`'s own unit tests, so a wrong base, delay conversion, or attempt count
    // here is caught too. Running scheduled callbacks immediately avoids wall-clock waits.
    Time.withCurrentTimeFrozen { _ =>
      val fixture = createSingleRegionFixture(
        endWorkerResponse = _ => Some(transientEndWorkerFailure),
        // Disable the termination timeout for this frozen-time retry test.
        terminationTimeoutMs = Long.MaxValue,
        runScheduledImmediately = true
      )

      launchRegion(fixture.manager)
      val failure = intercept[IllegalStateException] {
        await(requestRegionCompletion(fixture.manager))
      }

      assert(failure.getMessage.contains("could not be terminated after 4 attempts"))
      assert(fixture.rpcProbe.endWorkerCalls.size == 4)
      assert(fixture.scheduledOnceDelays() == Seq(200.millis, 400.millis, 800.millis))
    }
  }

  it should "spend only the delays it needs when a retry succeeds" in {
    // A region that terminates on attempt 2 must wait 200 ms once and stop there, rather than
    // walking the rest of the backoff.
    val attempts = new atomic.AtomicInteger(0)
    Time.withCurrentTimeFrozen { _ =>
      val fixture = createSingleRegionFixture(
        endWorkerResponse = _ =>
          if (attempts.incrementAndGet() == 1) Some(transientEndWorkerFailure)
          else Some(EmptyReturn()),
        // Disable the termination timeout for this frozen-time retry test.
        terminationTimeoutMs = Long.MaxValue,
        runScheduledImmediately = true
      )

      launchRegion(fixture.manager)
      await(requestRegionCompletion(fixture.manager))

      assert(fixture.manager.isCompleted)
      assert(fixture.rpcProbe.endWorkerCalls.size == 2)
      assert(fixture.scheduledOnceDelays() == Seq(200.millis))
    }
  }

  it should "surface the underlying cause when an output port schema is unavailable" in {
    // Reproduces issue #3546: when schema inference for an output port fails (e.g. because a
    // dataset used by the workflow has not been shared with the running user), the port's
    // schema is stored as a `Left(cause)`. The manager must surface that real cause rather
    // than discarding it behind a generic "Schema is missing" message.
    val cause = new RuntimeException("User texera1 has no access to dataset 'iris'")
    val manager = managerWithUnresolvedOutputSchema(cause)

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
    val manager = managerWithUnresolvedOutputSchema(cause)

    val thrown = intercept[IllegalStateException] {
      await(manager.syncStatusAndTransitionRegionExecutionPhase())
    }
    assert(thrown.getCause eq cause)
    assert(thrown.getMessage.contains(cause.toString))
    assert(!thrown.getMessage.endsWith("null"))
  }

  /**
    * Builds a manager for a single-source region whose only output port has an unresolved
    * schema (`Left(cause)`) and a configured output storage, so that the non-dependee phase
    * reaches `createOutputPortStorageObjects` and attempts to read that schema.
    */
  private def managerWithUnresolvedOutputSchema(
      cause: Throwable
  ): RegionExecutionManager = {
    val portId = PortIdentity(0)
    val baseOp = createSourceOp("schema-missing-op").withOutputPorts(List(OutputPort(portId)))
    val (outPort, links, _) = baseOp.outputPorts(portId)
    val physicalOp =
      baseOp.copy(outputPorts = baseOp.outputPorts.updated(portId, (outPort, links, Left(cause))))

    val workerId = createWorkerId(physicalOp)
    val globalPortId = GlobalPortIdentity(physicalOp.id, portId)
    val storageBase =
      VFSURIFactory.createPortBaseURI(DEFAULT_WORKFLOW_ID, DEFAULT_EXECUTION_ID, globalPortId)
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
    val coordinator = createCoordinatorHarness()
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
      workerRef: org.apache.pekko.actor.ActorRef,
      actorService: PekkoActorService,
      actorRefService: PekkoActorRefMappingService,
      isOnCoordinatorThread: () => Boolean,
      runOnCoordinatorCount: () => Int,
      scheduledOnceCancellables: () => Seq[Cancellable],
      scheduledOnceDelays: () => Seq[FiniteDuration]
  )

  private def createSingleRegionFixture(
      endWorkerResponse: WorkerRpcCall => Option[ControlReturn],
      maxTerminationAttempts: Int = RegionExecutionManager.DefaultMaxTerminationAttempts,
      killRetryBaseBackoffMs: Long = RegionExecutionManager.DefaultKillRetryBaseBackoffMs,
      terminationTimeoutMs: Long = RegionExecutionManager.DefaultTerminationTimeoutMs,
      gracefulStopTimeoutMs: Long = RegionExecutionManager.DefaultGracefulStopTimeoutMs,
      physicalOp: PhysicalOp = createSourceOp("test-op"),
      ensureMounted: Set[String] => Unit = _ => (),
      runScheduledImmediately: Boolean = false,
      workerProps: Option[Props] = None
  ): SingleRegionFixture = {
    val workerId = createWorkerId(physicalOp)
    val region = createSingleWorkerRegion(1, physicalOp, workerId)

    val workflowExecution = WorkflowExecution()
    seedReusableWorkerExecution(workflowExecution, seedRegionId = 0, physicalOp, workerId)
    workflowExecution.initRegionExecution(region)

    val rpcProbe = new CoordinatorRpcProbe(endWorkerResponse)
    val coordinator = createCoordinatorHarness(runScheduledImmediately = runScheduledImmediately)
    val workerRef = workerProps match {
      case Some(props) =>
        val ref = system.actorOf(props)
        coordinator.actorRefService.registerActorRef(workerId, ref)
        ref
      case None =>
        registerLiveWorker(coordinator.actorRefService, workerId)
    }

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
      terminationTimeoutMs = terminationTimeoutMs,
      gracefulStopTimeoutMs = gracefulStopTimeoutMs,
      ensureMounted = ensureMounted
    )

    SingleRegionFixture(
      manager = manager,
      rpcProbe = rpcProbe,
      workflowExecution = workflowExecution,
      region = region,
      physicalOp = physicalOp,
      workerId = workerId,
      workerRef = workerRef,
      actorService = coordinator.actorService,
      actorRefService = coordinator.actorRefService,
      isOnCoordinatorThread = coordinator.isOnCoordinatorThread,
      runOnCoordinatorCount = coordinator.runOnCoordinatorCount,
      scheduledOnceCancellables = coordinator.scheduledOnceCancellables,
      scheduledOnceDelays = coordinator.scheduledOnceDelays
    )
  }

  private def withBlockedGracefulStopFixture(
      terminationTimeoutMs: Long,
      gracefulStopTimeoutMs: Long
  )(testBody: SingleRegionFixture => Unit): Unit = {
    val blockGate = new CountDownLatch(1)
    val fixture = createSingleRegionFixture(
      endWorkerResponse = _ => Some(EmptyReturn()),
      maxTerminationAttempts = 1,
      killRetryBaseBackoffMs = fastRetryBackoffMs,
      terminationTimeoutMs = terminationTimeoutMs,
      gracefulStopTimeoutMs = gracefulStopTimeoutMs,
      workerProps = Some(Props(new BlockingActor(blockGate)))
    )
    fixture.workerRef ! BlockingActor.Block
    try {
      testBody(fixture)
    } finally {
      blockGate.countDown()
    }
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
    val coordinator = createCoordinatorHarness()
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

  private def assertControlChannelsAreIntact(fixture: SingleRegionFixture): Unit = {
    assert(
      fixture.rpcProbe.inputGateway.getAllControlChannels.exists(
        _.channelId == ChannelIdentity(fixture.workerId, COORDINATOR, isControl = true)
      )
    )
    assert(
      fixture.rpcProbe.outputGateway.getActiveChannels.exists(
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
