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

package org.apache.texera.web.service

import org.apache.pekko.actor.ActorSystem
import org.apache.pekko.testkit.TestKit
import org.apache.texera.amber.core.executor.{OpExecInitInfo, OpExecWithClassName, OpExecWithCode}
import org.apache.texera.amber.core.tuple.{Attribute, AttributeType}
import org.apache.texera.amber.core.virtualidentity.{
  ActorVirtualIdentity,
  ExecutionIdentity,
  OperatorIdentity,
  PhysicalOpIdentity,
  WorkflowIdentity
}
import org.apache.texera.amber.core.workflow.{
  OperatorUpdate,
  PhysicalOp,
  PhysicalPlan,
  RepositoryMounts,
  WorkflowContext
}
import org.apache.texera.amber.engine.architecture.coordinator.{UpdateExecutorCompleted, Workflow}
import org.apache.texera.amber.engine.architecture.rpc.controlcommands.WorkflowReconfigureRequest
import org.apache.texera.amber.engine.architecture.rpc.controlreturns.WorkflowAggregatedState
import org.apache.texera.amber.engine.architecture.rpc.controlreturns.WorkflowAggregatedState.{
  PAUSED,
  RUNNING
}
import org.apache.texera.amber.operator.udf.UiUDFParameter
import org.apache.texera.amber.operator.udf.python.PythonUdfUiParameterInjector
import org.apache.texera.web.model.websocket.event.TexeraWebSocketEvent
import org.apache.texera.web.model.websocket.response.ModifyLogicCompletedEvent
import org.apache.texera.web.storage.{
  ExecutionReconfigurationStore,
  ExecutionStateStore,
  StateStore
}
import org.scalatest.BeforeAndAfterAll
import org.scalatest.flatspec.AnyFlatSpecLike
import org.scalatest.matchers.should.Matchers

import java.nio.file.{Path, Paths}
import scala.collection.mutable
import scala.concurrent.duration.DurationInt

/**
  * Web-service-layer tests for ExecutionReconfigurationService.
  *
  * The end-to-end engine path (reconfigureWorkflow → Fries algorithm →
  * UpdateExecutor on workers) is covered by ReconfigurationSpec. This spec covers the
  * service's own wiring:
  *
  *   - `modifyOperator`, checking a compiled edit against the operator that is currently
  *     deployed and queueing the resulting physical op,
  *   - `performReconfigurationOnResume`, i.e. empty short-circuit, request construction
  *     and store reset semantics,
  *   - the two constructor-time subscriptions: the engine's UpdateExecutorCompleted
  *     callback, and the reconfiguration-store diff handler that announces newly
  *     reconfigured operators to the frontend.
  *
  * The tests that need a real `AmberClient` share a single one (see `sharedClient`): its
  * constructor spawns a ClientActor, which spawns a real engine Coordinator whose `initState`
  * runs a schedule search, probes `SqlServer` and iterates the JVM-global `SessionState` map.
  * One such engine per suite, torn down and awaited in `afterAll`, keeps that work from leaking
  * into whichever sibling suite this shared JVM runs next.
  */
class ExecutionReconfigurationServiceSpec
    extends TestKit(ActorSystem("ExecutionReconfigurationServiceSpec"))
    with AnyFlatSpecLike
    with Matchers
    with BeforeAndAfterAll {

  private var sharedClient: RecordingExecutionClient = _

  override def beforeAll(): Unit = {
    super.beforeAll()
    sharedClient = new RecordingExecutionClient(system)
  }

  override def afterAll(): Unit = {
    try {
      // Shutting the client down stops the ClientActor and, with it, the Coordinator it spawned;
      // awaiting full system termination is what actually keeps that Coordinator's schedule
      // search / DB probe / SessionState iteration from running as a straggler in a later suite.
      if (sharedClient != null) {
        sharedClient.dispose()
      }
      TestKit.shutdownActorSystem(system, 60.seconds, verifySystemShutdown = true)
    } finally super.afterAll()
  }

  private val testExecutionId: ExecutionIdentity = ExecutionIdentity(9232L)

  private def mkPhysicalOp(name: String): PhysicalOp =
    PhysicalOp(
      id = PhysicalOpIdentity(OperatorIdentity(name), "main"),
      workflowId = WorkflowIdentity(0L),
      executionId = ExecutionIdentity(0L),
      opExecInitInfo = OpExecWithClassName(s"$name.Class", "")
    )

  /** A worker of `opName`; the name shape is what VirtualIdentityUtils parses back into a
    * PhysicalOpIdentity, which is how the diff handler maps a worker to its logical operator.
    */
  private def mkWorker(opName: String, workerIndex: Int): ActorVirtualIdentity =
    ActorVirtualIdentity(s"Worker:WF1-$opName-main-$workerIndex")

  private def mkWorkflow(physicalOps: PhysicalOp*): Workflow =
    Workflow(
      new WorkflowContext(executionId = testExecutionId),
      PhysicalPlan(physicalOps.toSet, Set.empty)
    )

  /** Service variant that records dispatched requests and skips the AmberClient
    * registration / workflow-dependent diff handler so it can be constructed
    * without a live engine.
    */
  private class RecordingService(stateStore: ExecutionStateStore)
      extends ExecutionReconfigurationService(
        client = null,
        stateStore,
        workflow = null
      ) {
    val captured: mutable.ArrayBuffer[WorkflowReconfigureRequest] = mutable.ArrayBuffer.empty
    val mounted: mutable.ArrayBuffer[Set[String]] = mutable.ArrayBuffer.empty
    override protected def dispatch(request: WorkflowReconfigureRequest): Unit =
      captured += request
    override protected def ensureMounted(locators: Set[String]): Unit = mounted += locators
    override protected def registerWorkerCompletionCallback(): Unit = ()
    override protected def registerCompletionDiffHandler(): Unit = ()
  }

  /** Service over a real workflow, with only the client-dependent seam disabled: the diff
    * handler stays live because it needs the workflow, not the client.
    */
  private class WorkflowOnlyService(stateStore: ExecutionStateStore, workflow: Workflow)
      extends ExecutionReconfigurationService(client = null, stateStore, workflow) {
    override protected def registerWorkerCompletionCallback(): Unit = ()
    override protected def directoryOf(locator: String): Path =
      Paths.get("/mnt/unit").resolve(locator.replace(':', '/'))
  }

  private final class LiveFixture(
      val client: RecordingExecutionClient,
      val stateStore: ExecutionStateStore,
      val service: ExecutionReconfigurationService
  )

  /** Builds a service with every seam left in place, so the constructor really registers the
    * engine callback and the diff handler and `dispatch` really goes through the client.
    */
  private def withLiveService(physicalOps: PhysicalOp*)(body: LiveFixture => Unit): Unit = {
    sharedClient.reset()
    val stateStore = new ExecutionStateStore
    val service = new ExecutionReconfigurationService(
      sharedClient,
      stateStore,
      mkWorkflow(physicalOps: _*)
    )
    try body(new LiveFixture(sharedClient, stateStore, service))
    finally service.unsubscribeAll()
  }

  private def withLiveOpPair(body: LiveFixture => Unit): Unit =
    withLiveService(mkPhysicalOp("opA"), mkPhysicalOp("opB"))(body)

  private def enqueueReconfigs(stateStore: ExecutionStateStore, ops: PhysicalOp*): Unit =
    stateStore.reconfigurationStore.updateState(old =>
      old.copy(unscheduledReconfigurations = ops.toList)
    )

  private def queuedReconfigs(stateStore: ExecutionStateStore) =
    stateStore.reconfigurationStore.getState.unscheduledReconfigurations

  private def completedWorkers(stateStore: ExecutionStateStore): Set[ActorVirtualIdentity] =
    stateStore.reconfigurationStore.getState.completedReconfigurations

  /**
    * The store's diff subject is cold: handlers only run once something subscribes to the
    * websocket observable, and an update whose result equals the previous state is dropped
    * before the handlers see it. So a test that cares what a state change publishes has to
    * subscribe first and count batches, not just look for events.
    *
    * Subscribing is itself observable: StateStore prepends the default state and buffers pairs,
    * so a subscriber that attaches to an already-advanced store is handed a
    * (default, current) catch-up pair before anything else -- exactly what a browser
    * reconnecting to a running execution produces.
    */
  private def recordBatches(
      store: StateStore[ExecutionReconfigurationStore]
  )(body: => Unit): Seq[Iterable[TexeraWebSocketEvent]] = {
    val batches = mutable.ListBuffer.empty[Iterable[TexeraWebSocketEvent]]
    val subscription = store.getWebsocketEventObservable
      .subscribe((batch: Iterable[TexeraWebSocketEvent]) => batches += batch)
    try body
    finally subscription.dispose()
    batches.toSeq
  }

  private def announcedOps(batch: Iterable[TexeraWebSocketEvent]): List[String] =
    batch.collect { case e: ModifyLogicCompletedEvent => e.opIds }.flatten.toList

  // ---------------------------------------------------------------------------
  // Taking a change
  // ---------------------------------------------------------------------------

  private def updateOf(
      op: PhysicalOp,
      executor: OpExecInitInfo,
      mounts: Option[RepositoryMounts] = None
  ): OperatorUpdate = OperatorUpdate(testExecutionId, op.id, executor, mounts)

  /** A service over an execution of `ops` that is in `state`, with one change already pending. */
  private def withOnePending(
      state: WorkflowAggregatedState,
      ops: PhysicalOp*
  ): (WorkflowOnlyService, ExecutionStateStore) = {
    val stateStore = new ExecutionStateStore
    stateStore.metadataStore.updateState(_.withState(state))
    enqueueReconfigs(stateStore, alreadyQueued)
    (new WorkflowOnlyService(stateStore, mkWorkflow(ops: _*)), stateStore)
  }

  private val alreadyQueued = mkPhysicalOp("already-queued")

  "modifyOperator" should "queue the deployed operator with its new executor, after the others" in {
    val deployed = mkPhysicalOp("op-a").withSuggestedWorkerNum(3)
    val (service, stateStore) = withOnePending(PAUSED, deployed, mkPhysicalOp("op-b"))
    val changed = OpExecWithClassName("op-a.Class", """{"limit":7}""")

    service.modifyOperator(updateOf(deployed, changed))

    // A user can change several operators during one pause: none of them may get lost.
    queuedReconfigs(stateStore) shouldBe
      List(alreadyQueued, deployed.copy(opExecInitInfo = changed))
  }

  private def datasetParameter(value: String): UiUDFParameter = {
    val parameter = new UiUDFParameter
    parameter.attribute = new Attribute("DATA", AttributeType.STRING)
    parameter.inputType = "dataset"
    parameter.value = value
    parameter
  }

  it should "put the directory of a dataset into the code that names it" in {
    val code =
      """from pytexera import *
        |
        |class ProcessTupleOperator(UDFOperatorV2):
        |    def process_tuple(self, tuple_, port):
        |        yield tuple_
        |""".stripMargin
    def codeReading(dataset: String): OpExecWithCode =
      OpExecWithCode(
        PythonUdfUiParameterInjector.inject(code, List(datasetParameter(dataset))),
        "python"
      )
    val deployed = mkPhysicalOp("udf").copy(opExecInitInfo = OpExecWithCode(code, "python"))
    val (service, stateStore) = withOnePending(PAUSED, deployed)
    val mounts = Some(RepositoryMounts(Set("dataset-1:v2hash")))

    service.modifyOperator(updateOf(deployed, codeReading("dataset-1:v2hash"), mounts))

    queuedReconfigs(stateStore).last shouldBe deployed.copy(
      opExecInitInfo = codeReading("/mnt/unit/dataset-1/v2hash"),
      repositoryMounts = mounts
    )
  }

  private def assertRefused(
      state: WorkflowAggregatedState,
      deployed: PhysicalOp,
      changed: PhysicalOp,
      reason: String
  ): Unit = {
    val (service, stateStore) = withOnePending(state, deployed)
    val refusal = intercept[IllegalStateException](
      service.modifyOperator(updateOf(changed, OpExecWithClassName("op-a.Class", "{}")))
    )
    refusal.getMessage shouldBe s"Operator op-a $reason"
    // A refused change leaves those alone that are already pending.
    queuedReconfigs(stateStore) shouldBe List(alreadyQueued)
  }

  it should "refuse a change that comes after the execution was resumed" in {
    // It would wait for the next pause, while the user believes that it was made.
    val op = mkPhysicalOp("op-a")
    assertRefused(RUNNING, op, op, "can't be changed, because the execution is not paused.")
  }

  it should "refuse a change to an operator that the execution does not have" in {
    assertRefused(
      PAUSED,
      mkPhysicalOp("op-b"),
      mkPhysicalOp("op-a"),
      "can't be changed, because the execution does not have it."
    )
  }

  it should "refuse a change to an operator whose setting is a loop variable" in {
    // The references that the compiler leaves on an operator inside a loop block.
    val op = mkPhysicalOp("op-a").copy(
      opExecInitInfo =
        OpExecWithClassName("op-a.Class", """{"limit":0,"stateReferences":{"/limit":"n"}}""")
    )
    assertRefused(
      PAUSED,
      op,
      op,
      "refers to loop variables, so it can't be changed during an execution."
    )

    val withoutReferences = op.copy(
      opExecInitInfo = OpExecWithClassName("op-a.Class", """{"limit":0,"stateReferences":{}}""")
    )
    val (service, stateStore) = withOnePending(PAUSED, withoutReferences)
    service.modifyOperator(updateOf(op, OpExecWithClassName("op-a.Class", "{}")))
    queuedReconfigs(stateStore) should have size 2
  }

  // ---------------------------------------------------------------------------
  // Making the changes
  // ---------------------------------------------------------------------------

  "performReconfigurationOnResume" should
    "return without dispatching when no reconfigurations are pending" in {
    val stateStore = new ExecutionStateStore()
    val service = new RecordingService(stateStore)

    noException should be thrownBy service.performReconfigurationOnResume()

    service.captured shouldBe empty
    val state = stateStore.reconfigurationStore.getState
    state.unscheduledReconfigurations shouldBe empty
    state.currentReconfigId shouldBe None
    state.completedReconfigurations shouldBe empty
  }

  private def assertDispatchedOps(request: WorkflowReconfigureRequest, ops: PhysicalOp*): Unit = {
    request.reconfiguration.map(_.targetOpId) should contain theSameElementsInOrderAs ops.map(_.id)
    request.reconfiguration.map(_.newExecInitInfo) should contain theSameElementsInOrderAs
      ops.map(_.opExecInitInfo)
  }

  it should "mount what an edited operator names and send its code" in {
    val stateStore = new ExecutionStateStore()
    val service = new RecordingService(stateStore)
    val op = mkPhysicalOp("op-1")
      .withRepositoryMounts(Some(RepositoryMounts(Set("dataset-1:abc123"))))
    enqueueReconfigs(stateStore, op)

    service.performReconfigurationOnResume()

    service.mounted shouldBe Seq(Set("dataset-1:abc123"))
    assertDispatchedOps(service.captured.head, op)
  }

  it should "dispatch one request carrying every pending reconfiguration and reset the store" in {
    val stateStore = new ExecutionStateStore()
    val service = new RecordingService(stateStore)

    val op1 = mkPhysicalOp("op-1")
    val op2 = mkPhysicalOp("op-2")
    // A worker that completed in the PREVIOUS round, i.e. the state a second pause/resume cycle
    // actually starts from.
    val staleWorker = mkWorker("op-1", 0)
    stateStore.reconfigurationStore.updateState(_ =>
      ExecutionReconfigurationStore(
        unscheduledReconfigurations = List(op1, op2),
        completedReconfigurations = Set(staleWorker)
      )
    )

    service.performReconfigurationOnResume()

    service.captured should have size 1
    val request = service.captured.head
    request.reconfigurationId should not be empty
    assertDispatchedOps(request, op1, op2)

    val state = stateStore.reconfigurationStore.getState
    state.unscheduledReconfigurations shouldBe empty
    state.currentReconfigId shouldBe Some(request.reconfigurationId)
    // The new round starts from an empty completed set. Carrying the previous round's workers
    // over would make their re-completion `old + worker` produce an equal store, which
    // StateStore drops before any diff handler runs -- the frontend would never be told the
    // second round finished.
    state.completedReconfigurations shouldBe empty
  }

  it should "use a fresh reconfigurationId on each dispatch" in {
    val stateStore = new ExecutionStateStore()
    val service = new RecordingService(stateStore)

    def queueAndDispatch(opName: String): String = {
      enqueueReconfigs(stateStore, mkPhysicalOp(opName))
      service.performReconfigurationOnResume()
      service.captured.last.reconfigurationId
    }

    val firstId = queueAndDispatch("op-a")
    val secondId = queueAndDispatch("op-b")

    firstId should not be secondId
    stateStore.reconfigurationStore.getState.currentReconfigId shouldBe Some(secondId)
  }

  it should "send the request to the coordinator over the client's grpc interface" in {
    // The tests above run against an overridden `dispatch`, which leaves the one line that
    // actually reaches the engine untested. This one keeps the real dispatch.
    withLiveService() { f =>
      val op1 = mkPhysicalOp("dispatched-op-1")
      val op2 = mkPhysicalOp("dispatched-op-2")
      enqueueReconfigs(f.stateStore, op1, op2)

      f.service.performReconfigurationOnResume()

      f.client.coordinatorCalls should have size 1
      val (calledMethod, payload) = f.client.coordinatorCalls.head
      // Named explicitly: the coordinator interface carries every control command, and reaching
      // the engine through any other one would not start a Fries round.
      calledMethod shouldBe "reconfigureWorkflow"
      val captured = payload.asInstanceOf[WorkflowReconfigureRequest]
      assertDispatchedOps(captured, op1, op2)
      // The id the engine is told to reconfigure under is the one the store now tracks; a
      // mismatch would leave the completion diff handler waiting on a round that never reports.
      f.stateStore.reconfigurationStore.getState.currentReconfigId shouldBe
        Some(captured.reconfigurationId)
    }
  }

  "onWorkerReconfigured" should
    "add the worker id to completedReconfigurations so the diff handler can fire" in {
    val stateStore = new ExecutionStateStore()
    val service = new RecordingService(stateStore)

    val w1 = ActorVirtualIdentity("Worker:WF1-E1-op-main-0")
    val w2 = ActorVirtualIdentity("Worker:WF1-E1-op-main-1")
    service.onWorkerReconfigured(w1)
    service.onWorkerReconfigured(w2)
    // duplicate completion is idempotent (Set semantics).
    service.onWorkerReconfigured(w1)

    completedWorkers(stateStore) should contain theSameElementsAs Set(w1, w2)
  }

  "the worker completion callback" should
    "announce the logical operator of every worker that reports in" in {
    // Driven only through the engine event, so it also pins that the constructor registered the
    // callback for UpdateExecutorCompleted and passed the reported worker on.
    withLiveOpPair { f =>
      val batches = recordBatches(f.stateStore.reconfigurationStore) {
        f.client.fire(UpdateExecutorCompleted(mkWorker("opA", 0)))
        f.client.fire(UpdateExecutorCompleted(mkWorker("opB", 0)))
        f.client.fire(UpdateExecutorCompleted(mkWorker("opA", 1)))
      }

      batches should have size 3
      announcedOps(batches.head) shouldBe List("opA")
      // Only the worker that just reported is announced; publishing the whole completed set
      // would re-announce opA here.
      announcedOps(batches(1)) shouldBe List("opB")
      // opA's SECOND worker announces opA a second time. Recorded as OBSERVED behaviour, not as
      // an endorsed contract: the engine emits one UpdateExecutorCompleted per worker
      // (ReconfigurationHandler.notifyOnComplete) and the handler maps each straight to its
      // logical operator, so an N-worker operator produces N ModifyLogicCompletedEvents and the
      // frontend shows N "reconfiguration on operator(s) opA complete" toasts -- the first while
      // opA's remaining workers are still running the old executor. That contradicts the comment
      // above ExecutionReconfigurationService.registerCompletionDiffHandler, which says the
      // frontend is notified "when all workers of an operator complete reconfiguration". One of
      // the two is wrong; whichever is corrected, this assertion has to be revisited.
      announcedOps(batches(2)) shouldBe List("opA")

      completedWorkers(f.stateStore) shouldBe
        Set(mkWorker("opA", 0), mkWorker("opB", 0), mkWorker("opA", 1))
    }
  }

  it should "announce every operator that completed before the client attached" in {
    // WorkflowService re-subscribes the websocket observable on every browser attach, and
    // StateStore replays a (default, current) pair to each new subscriber, so a client joining a
    // running execution is handed one diff carrying every worker that has finished so far. It is
    // the only path that produces a multi-worker diff, and therefore the only thing that
    // distinguishes announcing the whole diff from announcing one of its members.
    withLiveOpPair { f =>
      f.client.fire(UpdateExecutorCompleted(mkWorker("opA", 0)))
      f.client.fire(UpdateExecutorCompleted(mkWorker("opB", 0)))

      val batches = recordBatches(f.stateStore.reconfigurationStore) {
        // nothing to drive: the catch-up pair is delivered synchronously on subscribe.
      }

      batches should have size 1
      // Order-insensitive: the diff is a Set.
      announcedOps(batches.head) should contain theSameElementsAs List("opA", "opB")
    }
  }

  it should "announce nothing to a client that attaches after a new round has started" in {
    // Same catch-up pair, but this time it straddles a round boundary (reconfigId None -> Some).
    // It is not a completion report, so the joining client must not be told that opA finished.
    withLiveOpPair { f =>
      enqueueReconfigs(f.stateStore, mkPhysicalOp("opA"))
      f.service.performReconfigurationOnResume()
      f.client.fire(UpdateExecutorCompleted(mkWorker("opA", 0)))

      val batches = recordBatches(f.stateStore.reconfigurationStore) {
        f.client.fire(UpdateExecutorCompleted(mkWorker("opB", 0)))
      }

      batches should have size 2
      batches.head shouldBe empty
      // ...and the subscription really is live, so the empty batch above is a decision, not a
      // dead handler: the next genuine completion is announced.
      announcedOps(batches.last) shouldBe List("opB")
    }
  }

  it should "publish nothing to announce when the completed set is untouched" in {
    val opA = mkPhysicalOp("opA")
    withLiveService(opA) { f =>
      f.stateStore.metadataStore.updateState(_.withState(PAUSED))
      val batches = recordBatches(f.stateStore.reconfigurationStore) {
        // A real announcement first, so the empty batch below cannot be explained by a dead
        // subscription, a handler that was never registered, or a state that never changed.
        f.client.fire(UpdateExecutorCompleted(mkWorker("opA", 0)))
        // Queueing a reconfiguration changes the store without completing anything.
        f.service.modifyOperator(updateOf(opA, opA.opExecInitInfo))
      }

      batches should have size 2
      announcedOps(batches.head) shouldBe List("opA")
      batches.last shouldBe empty
    }
  }

  it should "stop announcing completions once the service is unsubscribed" in {
    val workerA = mkWorker("opA", 0)
    val workerB = mkWorker("opB", 0)
    withLiveOpPair { f =>
      val batches = recordBatches(f.stateStore.reconfigurationStore) {
        f.client.fire(UpdateExecutorCompleted(workerA))
        f.service.unsubscribeAll()
        // Driven through the service's own entry point rather than the engine event on purpose.
        // What this test is about is the diff handler's disposable reaching the
        // SubscriptionManager; the engine callback is a separate subscription with its own
        // disposable (covered by the test below), and routing through it would leave the empty
        // batch explainable by either one being released.
        f.service.onWorkerReconfigured(workerB)
      }

      batches should have size 2
      announcedOps(batches.head) shouldBe List("opA")
      // The store still publishes -- the second completion did change the state, as the
      // assertion below confirms -- but the handler is gone, which is only true if the
      // constructor handed its disposable to the subscription manager.
      batches.last shouldBe empty
      completedWorkers(f.stateStore) shouldBe Set(workerA, workerB)
    }
  }

  it should "release the engine subscription once the service is unsubscribed" in {
    val workerA = mkWorker("opA", 0)
    val workerB = mkWorker("opB", 0)
    withLiveOpPair { f =>
      // A live registration first, so a disposed one below cannot be confused with one that was
      // never made.
      f.client.fire(UpdateExecutorCompleted(workerA))
      completedWorkers(f.stateStore) shouldBe Set(workerA)

      f.service.unsubscribeAll()

      // The Disposable `registerCallback` handed back has to reach the SubscriptionManager, the
      // same way the diff handler's does; this is the only thing that can release it. The
      // client's own `shutdown` is not an alternative: it flips `isActive` and poison-pills the
      // ClientActor but never touches `registeredObservables`, so the subject keeps the
      // subscriber -- and with it this service, its state store and its Workflow -- attached for
      // as long as the AmberClient is reachable, which WorkflowExecutionService keeps it.
      f.client.disposedCallbacks should contain(classOf[UpdateExecutorCompleted])

      // ...and the detached callback is inert: a late engine event does not write into the store
      // of a finished execution.
      f.client.fireIfRegistered(UpdateExecutorCompleted(workerB))
      completedWorkers(f.stateStore) shouldBe Set(workerA)
    }
  }
}
