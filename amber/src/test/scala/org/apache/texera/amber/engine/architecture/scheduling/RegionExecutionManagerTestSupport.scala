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

import com.twitter.util.{Await, Duration, Future, Promise}
import org.apache.pekko.actor.{Actor, ActorContext, ActorRef, Cancellable, Props}
import org.apache.pekko.testkit.TestKit
import org.apache.texera.amber.core.executor.OpExecWithClassName
import org.apache.texera.amber.core.virtualidentity.{
  ActorVirtualIdentity,
  ChannelIdentity,
  OperatorIdentity,
  PhysicalOpIdentity
}
import org.apache.texera.amber.core.workflow.PhysicalOp
import org.apache.texera.amber.core.workflow.WorkflowContext.{
  DEFAULT_EXECUTION_ID,
  DEFAULT_WORKFLOW_ID
}
import org.apache.texera.amber.engine.architecture.common.{
  PekkoActorRefMappingService,
  PekkoActorService,
  WorkflowActor
}
import org.apache.texera.amber.engine.architecture.coordinator.Coordinator
import org.apache.texera.amber.engine.architecture.coordinator.execution.WorkflowExecution
import org.apache.texera.amber.engine.architecture.messaginglayer.{
  NetworkInputGateway,
  NetworkOutputGateway
}
import org.apache.texera.amber.engine.architecture.rpc.controlcommands.ControlInvocation
import org.apache.texera.amber.engine.architecture.rpc.controlreturns._
import org.apache.texera.amber.engine.architecture.scheduling.config.{
  OperatorConfig,
  ResourceConfig,
  WorkerConfig
}
import org.apache.texera.amber.engine.architecture.worker.statistics.WorkerState
import org.apache.texera.amber.engine.common.CheckpointState
import org.apache.texera.amber.engine.common.ambermessage.WorkflowFIFOMessage
import org.apache.texera.amber.engine.common.rpc.AsyncRPCClient
import org.apache.texera.amber.engine.common.virtualidentity.util.COORDINATOR
import org.apache.texera.amber.util.VirtualIdentityUtils

import java.util.concurrent.{ConcurrentLinkedQueue, CountDownLatch}
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger, AtomicReference}
import scala.collection.mutable
import scala.concurrent.duration.FiniteDuration
import scala.jdk.CollectionConverters._

object RegionExecutionManagerTestSupport {
  val InitializeExecutor = "initializeExecutor"
  val OpenExecutor = "openExecutor"
  val StartWorker = "startWorker"
  val EndWorker = "endWorker"

  // Generous deadline for the polling helpers below. Production timing under test (notably
  // `RegionExecutionManager`'s default 200/400/800 ms termination backoff) fits comfortably; the
  // rest is headroom for slow CI.
  val testTimeout: Duration = Duration.fromSeconds(5)

  case class WorkerRpcCall(
      methodName: String,
      receiver: ActorVirtualIdentity,
      commandId: Long
  )

  case class CoordinatorHarnessFixture(
      actorService: PekkoActorService,
      actorRefService: PekkoActorRefMappingService,
      isOnCoordinatorThread: () => Boolean,
      runOnCoordinatorCount: () => Int,
      scheduledOnceCancellables: () => Seq[Cancellable],
      scheduledOnceDelays: () => Seq[FiniteDuration]
  )

  private[scheduling] class RecordingPekkoActorService(
      id: ActorVirtualIdentity,
      actorContext: ActorContext,
      runScheduledImmediately: Boolean = false
  ) extends PekkoActorService(id, actorContext) {
    private val scheduled = new ConcurrentLinkedQueue[(FiniteDuration, Cancellable)]()

    override def scheduleOnce(delay: FiniteDuration, callable: () => Unit): Cancellable = {
      if (runScheduledImmediately) {
        val cancelled = new AtomicBoolean(false)
        val cancellable = new Cancellable {
          override def cancel(): Boolean = cancelled.compareAndSet(false, true)
          override def isCancelled: Boolean = cancelled.get()
        }
        scheduled.add((delay, cancellable))
        callable()
        cancellable
      } else {
        val cancellable = super.scheduleOnce(delay, callable)
        scheduled.add((delay, cancellable))
        cancellable
      }
    }

    def scheduledOnceCancellables: Seq[Cancellable] = scheduled.asScala.map(_._2).toSeq

    def scheduledOnceDelays: Seq[FiniteDuration] = scheduled.asScala.map(_._1).toSeq
  }

  /**
    * Captures coordinator-to-worker RPCs at the same boundary used by production
    * `AsyncRPCClient.workerInterface`.
    *
    * Non-termination RPCs are completed immediately because these tests focus on termination
    * ordering. `endWorker` responses are controlled by `endWorkerResponse`, allowing each test to
    * hold termination pending, fail an attempt, or allow it to succeed. `initializeExecutor`
    * responses are controlled by `initializeExecutorResponse`, allowing a test to simulate a worker
    * whose executor fails to initialize (e.g., a Python UDF with an error at import time).
    */
  class CoordinatorRpcProbe(
      endWorkerResponse: WorkerRpcCall => Option[ControlReturn],
      initializeExecutorResponse: WorkerRpcCall => ControlReturn = _ => EmptyReturn()
  ) {
    val calls: mutable.ArrayBuffer[WorkerRpcCall] = mutable.ArrayBuffer()
    val inputGateway = new NetworkInputGateway(COORDINATOR)
    val outputGateway = new NetworkOutputGateway(COORDINATOR, handleOutput)
    val asyncRPCClient = new AsyncRPCClient(inputGateway, outputGateway, COORDINATOR)

    def methodTrace: Seq[String] = calls.map(_.methodName).toSeq

    def initializedWorkers: Seq[ActorVirtualIdentity] =
      calls.filter(_.methodName == InitializeExecutor).map(_.receiver).toSeq

    def startedWorkers: Seq[ActorVirtualIdentity] =
      calls.filter(_.methodName == StartWorker).map(_.receiver).toSeq

    def endWorkerCalls: Seq[WorkerRpcCall] =
      calls.filter(_.methodName == EndWorker).toSeq

    def onlyEndWorkerCall: WorkerRpcCall = {
      assert(endWorkerCalls.size == 1)
      endWorkerCalls.head
    }

    def fulfill(call: WorkerRpcCall, returnValue: ControlReturn): Unit = {
      asyncRPCClient.fulfillPromise(ReturnInvocation(call.commandId, returnValue))
    }

    private def handleOutput(message: WorkflowFIFOMessage): Unit = {
      message.payload match {
        case invocation: ControlInvocation =>
          recordAndMaybeFulfill(invocation)
        case _ =>
        // Client events and stats updates are irrelevant to the manager lifecycle assertions.
      }
    }

    private def recordAndMaybeFulfill(invocation: ControlInvocation): Unit = {
      val call = WorkerRpcCall(
        methodName = invocation.methodName,
        receiver = invocation.context.receiver,
        commandId = invocation.commandId
      )
      calls += call
      immediateReturn(call).foreach(fulfill(call, _))
    }

    private def immediateReturn(call: WorkerRpcCall): Option[ControlReturn] = {
      call.methodName match {
        case InitializeExecutor =>
          Some(initializeExecutorResponse(call))
        case OpenExecutor =>
          Some(EmptyReturn())
        case StartWorker =>
          // RUNNING is the worker's 2nd transition (UNINITIALIZED -> READY -> RUNNING).
          Some(WorkerStateResponse(WorkerState.RUNNING, stateVersion = 2L))
        case EndWorker =>
          endWorkerResponse(call)
        case other =>
          throw new AssertionError(s"Unexpected worker RPC in test: $other")
      }
    }
  }

  class IdleActor extends Actor {
    override def receive: Receive = { case _ => () }
  }

  object BlockingActor {
    case object Block
  }

  /**
    * Stays alive but jams its own mailbox on `Block`, so a `PoisonPill` sent afterward (e.g. by
    * `gracefulStop`) queues behind it and is never processed until `gate` counts down. Lets a test
    * force `gracefulStop` itself to time out deterministically, rather than racing a real actor
    * stop against a short test timeout.
    */
  class BlockingActor(gate: CountDownLatch) extends Actor {
    override def receive: Receive = {
      case BlockingActor.Block => gate.await()
    }
  }

  class CoordinatorHarness(
      servicesPromise: Promise[
        (RecordingPekkoActorService, PekkoActorRefMappingService, () => Boolean, () => Int)
      ],
      runScheduledImmediately: Boolean = false
  ) extends WorkflowActor(None, COORDINATOR) {
    private val activeThread = new AtomicReference[Thread](null)
    private val callbackTurns = new AtomicInteger(0)
    private val recordingActorService =
      new RecordingPekkoActorService(COORDINATOR, this.context, runScheduledImmediately)
    servicesPromise.setValue(
      (
        recordingActorService,
        actorRefMappingService,
        () => activeThread.get() eq Thread.currentThread(),
        () => callbackTurns.get()
      )
    )

    override def handleInputMessage(id: Long, workflowMsg: WorkflowFIFOMessage): Unit = ()

    override def getQueuedCredit(channelId: ChannelIdentity): Long = 0

    override def handleBackpressure(isBackpressured: Boolean): Unit = ()

    override def initState(): Unit = ()

    override def loadFromCheckpoint(chkpt: CheckpointState): Unit = ()

    override def receive: Receive =
      handleRunOnCoordinatorThread orElse super.receive

    private def runAsCoordinatorTurn(body: => Unit): Unit = {
      activeThread.set(Thread.currentThread())
      try {
        body
      } finally {
        activeThread.set(null)
      }
    }

    private def handleRunOnCoordinatorThread: Receive = {
      case Coordinator.RunOnCoordinatorThread(action) =>
        callbackTurns.incrementAndGet()
        runAsCoordinatorTurn {
          action()
        }
    }
  }

  def createSourceOp(logicalOpId: String): PhysicalOp =
    PhysicalOp.sourcePhysicalOp(
      PhysicalOpIdentity(OperatorIdentity(logicalOpId), "main"),
      DEFAULT_WORKFLOW_ID,
      DEFAULT_EXECUTION_ID,
      OpExecWithClassName("unused")
    )

  def createWorkerId(physicalOp: PhysicalOp): ActorVirtualIdentity =
    VirtualIdentityUtils.createWorkerIdentity(DEFAULT_WORKFLOW_ID, physicalOp.id, 0)

  def createWorkerIds(physicalOp: PhysicalOp, count: Int): Seq[ActorVirtualIdentity] =
    (0 until count).map(i =>
      VirtualIdentityUtils.createWorkerIdentity(DEFAULT_WORKFLOW_ID, physicalOp.id, i)
    )

  def createSingleWorkerRegion(
      regionId: Long,
      physicalOp: PhysicalOp,
      workerId: ActorVirtualIdentity
  ): Region =
    createWorkerRegion(regionId, physicalOp, Seq(workerId))

  def createWorkerRegion(
      regionId: Long,
      physicalOp: PhysicalOp,
      workerIds: Seq[ActorVirtualIdentity]
  ): Region =
    Region(
      RegionIdentity(regionId),
      physicalOps = Set(physicalOp),
      physicalLinks = Set.empty,
      resourceConfig = Some(
        ResourceConfig(
          operatorConfigs =
            Map(physicalOp.id -> OperatorConfig(workerIds.map(WorkerConfig(_)).toList))
        )
      )
    )

  def seedReusableWorkerExecution(
      workflowExecution: WorkflowExecution,
      seedRegionId: Long,
      physicalOp: PhysicalOp,
      workerId: ActorVirtualIdentity
  ): Unit =
    seedReusableWorkerExecutions(workflowExecution, seedRegionId, physicalOp, Seq(workerId))

  def seedReusableWorkerExecutions(
      workflowExecution: WorkflowExecution,
      seedRegionId: Long,
      physicalOp: PhysicalOp,
      workerIds: Seq[ActorVirtualIdentity]
  ): Unit = {
    // RegionExecutionManager skips real worker creation when an execution for this operator
    // already exists.
    val operatorExecution = workflowExecution
      .initRegionExecution(createWorkerRegion(seedRegionId, physicalOp, workerIds))
      .initOperatorExecution(physicalOp.id)
    workerIds.foreach(operatorExecution.initWorkerExecution)
  }

  def await[T](future: Future[T]): T = Await.result(future, testTimeout)

  def waitUntil(condition: => Boolean): Unit = {
    val deadline = System.nanoTime() + testTimeout.inNanoseconds
    while (!condition && System.nanoTime() < deadline) {
      Thread.sleep(20)
    }
    assert(condition, s"condition not satisfied within $testTimeout")
  }
}

trait RegionExecutionManagerTestSupport { self: TestKit =>
  import RegionExecutionManagerTestSupport._

  protected def createCoordinatorHarness(
      runScheduledImmediately: Boolean = false
  ): CoordinatorHarnessFixture = {
    val servicesPromise =
      Promise[(RecordingPekkoActorService, PekkoActorRefMappingService, () => Boolean, () => Int)]()
    val coordinatorRef =
      system.actorOf(Props(new CoordinatorHarness(servicesPromise, runScheduledImmediately)))
    val (
      harnessActorService,
      harnessActorRefService,
      isOnCoordinatorThread,
      runOnCoordinatorCount
    ) =
      Await.result(servicesPromise, testTimeout)
    harnessActorService.getAvailableNodeAddressesFunc = () => Array(coordinatorRef.path.address)
    CoordinatorHarnessFixture(
      actorService = harnessActorService,
      actorRefService = harnessActorRefService,
      isOnCoordinatorThread = isOnCoordinatorThread,
      runOnCoordinatorCount = runOnCoordinatorCount,
      scheduledOnceCancellables = () => harnessActorService.scheduledOnceCancellables,
      scheduledOnceDelays = () => harnessActorService.scheduledOnceDelays
    )
  }

  protected def registerLiveWorker(
      actorRefService: PekkoActorRefMappingService,
      workerId: ActorVirtualIdentity
  ): ActorRef = {
    val workerRef = system.actorOf(Props(new IdleActor), s"worker-${System.nanoTime()}")
    actorRefService.registerActorRef(workerId, workerRef)
    workerRef
  }
}
