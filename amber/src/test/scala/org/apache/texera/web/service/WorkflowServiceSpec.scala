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

import io.reactivex.rxjava3.disposables.Disposable
import io.reactivex.rxjava3.subjects.BehaviorSubject
import org.apache.texera.amber.core.storage.{
  ExecutionLogStore,
  IcebergExecutionNamespaces,
  VFSURIFactory
}
import org.apache.texera.amber.core.storage.result.{OperatorResultMetadata, WorkflowResultStore}
import org.apache.texera.amber.core.virtualidentity.{
  ExecutionIdentity,
  OperatorIdentity,
  WorkflowIdentity
}
import org.apache.texera.amber.core.workflow.{ExecutionPlan, PhysicalPlan, WorkflowContext}
import org.apache.texera.amber.core.workflowruntimestate.FatalErrorType.EXECUTION_FAILURE
import org.apache.texera.amber.engine.architecture.coordinator.CoordinatorConfig
import org.apache.texera.amber.engine.architecture.rpc.controlreturns.WorkflowAggregatedState
import org.apache.texera.amber.engine.architecture.rpc.controlreturns.WorkflowAggregatedState.{
  COMPLETED,
  FAILED,
  KILLED,
  PAUSED,
  RUNNING
}
import org.apache.texera.amber.engine.common.client.AmberClient
import org.apache.texera.web.model.websocket.event.ExecutionDurationUpdateEvent
import org.apache.texera.web.WorkflowLifecycleManager
import org.apache.texera.web.model.websocket.event.{
  TexeraWebSocketEvent,
  WebResultUpdateEvent,
  WorkflowErrorEvent,
  WorkflowStateEvent
}
import org.apache.texera.web.storage.{ExecutionStateStore, WorkflowStateStore}
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import scala.collection.mutable.ArrayBuffer
import scala.concurrent.duration.DurationInt

/**
  * Unit tests for the per-workflow service that outlives a single execution: it owns the
  * cross-execution state store, republishes each new execution to every connected client, and
  * decides what becomes of the previous execution's subscriptions when a new one arrives.
  *
  * Two collaborators are stubbed, both for reasons that would otherwise make these paths
  * untestable rather than merely inconvenient:
  *
  *   - `lifeCycleManager`. The real one schedules the clean-up through `AmberRuntime`'s global
  *     actor system, which no unit test starts. Stubbing it also makes the two things
  *     `WorkflowService` actually contributes here observable: that `connect` registers a user, and
  *     that `disconnect` reports the *current execution's* state (the value that decides whether
  *     clean-up is postponed).
  *   - `resultService`, so that the third line of `unsubscribeAll` is pinned. A real
  *     `ExecutionResultService` holds no subscriptions until `attachToExecution` gives it a live
  *     Amber client, so "unsubscribed" would be indistinguishable from "never called".
  *
  * Executions are real `WorkflowExecutionService` instances with `resultService` passed as `null`
  * (the pattern `WorkflowExecutionServiceSpec` establishes: construction does no external work), so
  * the events observed here travel through the production diff handler.
  *
  * The executions that `startExecution` makes here have no engine to start (`NoEngine`), so it ends
  * with the failure of the setup.
  */
class WorkflowServiceSpec extends AnyFlatSpec with Matchers {

  /** Long enough that a stray clean-up deadline could never fire inside a test run. */
  private val cleanUpTimeoutSecs = 3600

  private class TrackingDisposable extends Disposable {
    private var disposed = false

    override def dispose(): Unit = disposed = true

    override def isDisposed: Boolean = disposed
  }

  /** Records what `WorkflowService` reports, and never schedules the real clean-up. */
  private final class RecordingLifecycleManager
      extends WorkflowLifecycleManager("WorkflowServiceSpec", cleanUpTimeoutSecs, () => ()) {
    var increaseCount = 0
    val reportedStates: ArrayBuffer[Option[WorkflowAggregatedState]] = ArrayBuffer.empty

    override def increaseUserCount(): Unit = increaseCount += 1

    override def decreaseUserCount(currentWorkflowState: Option[WorkflowAggregatedState]): Unit =
      reportedStates += currentWorkflowState

    val registeredStores: ArrayBuffer[ExecutionStateStore] = ArrayBuffer.empty

    /**
      * The real one subscribes to the store's state observable, which replays the current state
      * to a new subscriber straight away; the resulting deadline is scheduled through
      * `AmberRuntime`'s actor system, null outside a started coordinator. Left in place, every
      * state update during `startExecution` raises an NPE inside an RxJava consumer.
      *
      * Recorded rather than discarded, because this call is the single statement that arms the
      * whole deferred clean-up: stubbed to a no-op it would also be unkillable, and a build in
      * which `startExecution` never registers the deadline would look identical.
      */
    override def registerCleanUpOnStateChange(stateStore: ExecutionStateStore): Unit =
      registeredStores += stateStore
  }

  private final class RecordingResultService(
      workflowId: WorkflowIdentity,
      stateStore: WorkflowStateStore
  ) extends ExecutionResultService(workflowId, stateStore) {
    var unsubscribeCount = 0

    override def unsubscribeAll(): Unit = {
      unsubscribeCount += 1
      super.unsubscribeAll()
    }
  }

  private final class NoEngine extends RuntimeException("there is no engine here")

  private final class TestWorkflowService(id: Long, cuid: Int = 1)
      extends WorkflowService(WorkflowIdentity(id), computingUnitId = cuid, cleanUpTimeoutSecs) {
    override protected def newExecutionService(
        execution: ExecutionPlan,
        startedBy: Int,
        stateStore: ExecutionStateStore,
        errorHandler: Throwable => Unit
    ): WorkflowExecutionService =
      new WorkflowExecutionService(execution, startedBy, results, stateStore, errorHandler) {
        override protected def createAmberRuntime(config: CoordinatorConfig): AmberClient =
          throw new NoEngine
      }
    val lifecycle = new RecordingLifecycleManager
    override val lifeCycleManager: WorkflowLifecycleManager = lifecycle
    val results = new RecordingResultService(workflowId, stateStore)
    override val resultService: ExecutionResultService = results
  }

  private def planOf(wid: Int, eid: Int, cuid: Int): ExecutionPlan =
    ExecutionPlan(
      new WorkflowContext(
        WorkflowIdentity(wid),
        ExecutionIdentity(eid),
        cuid = Some(cuid)
      ),
      PhysicalPlan(Set.empty, Set.empty)
    )

  private def newExecution(): WorkflowExecutionService =
    new WorkflowExecutionService(
      planOf(1, 1, 1),
      startedBy = 1,
      null,
      new ExecutionStateStore(),
      (_: Throwable) => ()
    )

  /** Collects the events an execution's metadata store emits, in subscription order. */
  private def collectExecutionEvents(
      execution: WorkflowExecutionService
  ): ArrayBuffer[TexeraWebSocketEvent] = {
    val events = ArrayBuffer.empty[TexeraWebSocketEvent]
    execution.executionStateStore.metadataStore.getWebsocketEventObservable.subscribe {
      (evts: Iterable[TexeraWebSocketEvent]) => events ++= evts
    }
    events
  }

  "WorkflowService" should "forward workflow-level events to a connected client until the subscription is disposed" in {
    val service = new TestWorkflowService(2L)
    val events = ArrayBuffer.empty[TexeraWebSocketEvent]
    // The production diff handler on the result store is registered by
    // ExecutionResultService.attachToExecution, which needs a live client; register one here so the
    // store has something to emit and the wiring `connect` sets up is observable.
    // TWO events from a single diff on purpose: the forwarding closure does `evts.foreach(onNext)`,
    // and a one-event diff cannot tell that from `evts.headOption.foreach(onNext)`. Multi-event
    // diffs are real -- WorkflowExecutionService's own handler appends a state event and an error
    // event together.
    service.stateStore.resultStore.registerDiffHandler((_, _) =>
      Iterable(
        WebResultUpdateEvent(Map.empty, Map.empty),
        WebResultUpdateEvent(Map.empty, Map.empty)
      )
    )

    val disposable = service.connect(events += _)
    service.lifecycle.increaseCount shouldBe 1

    val update: WorkflowResultStore => WorkflowResultStore =
      _ => WorkflowResultStore(Map(OperatorIdentity("op") -> OperatorResultMetadata(1)))
    service.stateStore.resultStore.updateState(update)
    events should have size 2

    disposable.dispose()
    service.stateStore.resultStore.updateState(_ => WorkflowResultStore(Map.empty))
    events should have size 2
  }

  it should "forward events from the newest execution only, and stop when disposed" in {
    val service = new TestWorkflowService(3L)
    val events = ArrayBuffer.empty[TexeraWebSocketEvent]
    val disposable = service.connectToExecution(events += _)

    val first = newExecution()
    service.executionService.onNext(first)
    first.executionStateStore.metadataStore.updateState(_.withState(RUNNING))
    events.collect { case e: WorkflowStateEvent => e.state } should contain("Running")

    // Publishing a second execution must drop the first execution's subscriptions; otherwise a
    // stale run keeps pushing state events into a client that has moved on.
    val second = newExecution()
    service.executionService.onNext(second)
    events.clear()
    first.executionStateStore.metadataStore.updateState(_.withState(PAUSED))
    events shouldBe empty

    second.executionStateStore.metadataStore.updateState(_.withState(RUNNING))
    events should have size 1

    // A second store, because the subscription is built by mapping over getAllStores: driving only
    // the metadata store would let the fan-out be narrowed to that one store, silently cutting a
    // connected client off from stats, console, breakpoint and reconfiguration events. The stats
    // store's production diff handler is registered by ExecutionStatsService, which is not attached
    // here, so one is registered directly to give the store something to emit.
    events.clear()
    // Two events from the one diff, for the same reason as the workflow-level test above: the
    // execution-side closure also does `events.foreach(onNext)`, and a single-event diff cannot
    // distinguish that from `events.headOption.foreach(onNext)`.
    second.executionStateStore.statsStore.registerDiffHandler((_, _) =>
      Iterable(
        ExecutionDurationUpdateEvent(7L, isRunning = true),
        ExecutionDurationUpdateEvent(8L, isRunning = true)
      )
    )
    second.executionStateStore.statsStore.updateState(_.withStartTimeStamp(1234L))
    events.collect { case e: ExecutionDurationUpdateEvent => e } should have size 2

    // Cleared so the assertion below counts only what arrives AFTER dispose, rather than being
    // sensitive to how many events the checks above happened to accumulate.
    events.clear()
    disposable.dispose()
    second.executionStateStore.metadataStore.updateState(_.withState(PAUSED))
    events shouldBe empty

    // Not asserted here, deliberately: dropping the outer `disposable` (the executionService
    // handle) from the "DO NOT OPTIMIZE" composite leaks that subscription but changes no
    // observable behaviour, because the already-disposed localDisposable immediately disposes
    // anything a later callback adds to it. A test for it would assert on subscriber bookkeeping
    // rather than on behaviour.
  }

  it should "report the current execution's state when a client disconnects" in {
    val service = new TestWorkflowService(4L)

    service.disconnect()
    service.lifecycle.reportedStates shouldBe Seq(None)

    val execution = newExecution()
    service.executionService.onNext(execution)
    execution.executionStateStore.metadataStore.updateState(_.withState(RUNNING))
    service.disconnect()
    // A running execution is what postpones the clean-up deadline, so the state has to travel.
    service.lifecycle.reportedStates.last shouldBe Some(RUNNING)

    // A second, different state. With RUNNING as the only non-empty case, the read could be
    // replaced by the constant RUNNING and this test would still pass -- and that constant would
    // postpone clean-up for every workflow that ever held an execution, since
    // WorkflowLifecycleManager.decreaseUserCount branches on exactly this value.
    execution.executionStateStore.metadataStore.updateState(_.withState(COMPLETED))
    service.disconnect()
    service.lifecycle.reportedStates.last shouldBe Some(COMPLETED)
  }

  it should "dispose its own, the execution's and the result service's subscriptions" in {
    val service = new TestWorkflowService(5L)
    val ownSubscription = new TrackingDisposable
    service.addSubscription(ownSubscription)
    val execution = newExecution()
    service.executionService.onNext(execution)
    val events = collectExecutionEvents(execution)

    service.unsubscribeAll()

    ownSubscription.isDisposed shouldBe true
    service.results.unsubscribeCount shouldBe 1
    execution.executionStateStore.metadataStore.updateState(_.withState(RUNNING))
    events shouldBe empty
  }

  it should "put a new execution in the place of the one before, also when it cannot be set up" in {
    val (wid, eid, cuid) = (9411, 941106, 9414)
    val service = new TestWorkflowService(wid.toLong, cuid)
    val events = ArrayBuffer.empty[TexeraWebSocketEvent]
    service.connectToExecution(events += _)
    val previous = newExecution()
    service.executionService.onNext(previous)
    val previousEvents = collectExecutionEvents(previous)

    previous.executionStateStore.transitionTo(RUNNING)
    Seq(events, previousEvents).foreach(_.clear())
    new IcebergExecutionNamespaces().create(ExecutionIdentity(eid), None)

    // The caller is told, as it has to answer why the execution did not start.
    a[NoEngine] should be thrownBy service.startExecution(planOf(wid, eid, cuid), startedBy = 7)

    // Nobody can use the one before any more. Those who watch are told about the new one instead.
    previous.executionStateStore.metadataStore.getState.state shouldBe KILLED
    previousEvents shouldBe empty

    // So is everybody who has the workflow open ...
    val execution = service.executionService.getValue
    execution.workflowContext.executionId shouldBe ExecutionIdentity(eid)
    execution.startedBy shouldBe 7
    events.collect { case e: WorkflowStateEvent => e } shouldBe
      Seq(WorkflowStateEvent("Failed", Some(eid.toLong)))
    val Seq(error) = execution.executionStateStore.metadataStore.getState.fatalErrors: @unchecked
    events.collect { case e: WorkflowErrorEvent => e } shouldBe Seq(WorkflowErrorEvent(Seq(error)))
    error.`type` shouldBe EXECUTION_FAILURE
    error.message should include("there is no engine here")
    error.details should include("NoEngine")
    // ... and the log of the execution says so.
    execution.executionStateStore.recorder.awaitEnd(30.seconds) shouldBe true
    ExecutionLogStore
      .head(VFSURIFactory.createExecutionLogURI(WorkflowIdentity(wid), ExecutionIdentity(eid)))
      .flatMap(_.latest)
      .map(_.status) shouldBe Some(FAILED.name)

    // The clean-up deadline is armed, with this execution's own store. Nothing else in the method
    // touches `lifeCycleManager`, so without this the one statement that wires deferred clean-up
    // could be deleted from production unnoticed.
    service.lifecycle.registeredStores should have size 1
    service.lifecycle.registeredStores.head should be theSameInstanceAs
      execution.executionStateStore
  }

  it should "not let an execution take the place of one that was created later" in {
    // The compilation of the later one was faster. It stays, and is the latest one in the database too.
    val (wid, eid, cuid) = (9411, 941107, 9414)
    val service = new TestWorkflowService(wid.toLong, cuid)
    val later = new WorkflowExecutionService(
      planOf(wid, eid + 1, cuid),
      startedBy = 1,
      null,
      new ExecutionStateStore(),
      _ => ()
    )
    service.executionService.onNext(later)
    val events = collectExecutionEvents(later)

    the[WorkflowService.AlreadyReplaced] thrownBy
      service.startExecution(planOf(wid, eid, cuid), startedBy = 7) should have message
      s"Execution ${eid + 1} of this workflow was started in the meantime."

    service.executionService.getValue should be theSameInstanceAs later
    later.executionStateStore.metadataStore.updateState(_.withState(RUNNING))
    events should not be empty
  }

  "WorkflowService.getOrCreate" should "reuse one service per workflow and publish it in the registry" in {
    // The services created here stay in the JVM-wide registry (nothing but the clean-up callback
    // removes them). That is safe as long as no execution is published into them:
    // ClusterListener's node-failure recovery skips services whose executionService has no value.
    val workflowId = WorkflowIdentity(8L)
    val service = WorkflowService.getOrCreate(workflowId, computingUnitId = 2, cleanUpTimeoutSecs)

    service.workflowId shouldBe workflowId
    service.computingUnitId shouldBe 2
    WorkflowService.getOrCreate(workflowId, computingUnitId = 3, cleanUpTimeoutSecs) should
      be theSameInstanceAs service
    WorkflowService.getAllWorkflowServices should contain(service)

    val other =
      WorkflowService.getOrCreate(WorkflowIdentity(9L), computingUnitId = 2, cleanUpTimeoutSecs)
    other should not be theSameInstanceAs(service)
  }

  "WorkflowService.findExecution" should
    "find the execution that a workflow has on a computing unit" in {
    val service = WorkflowService.getOrCreate(WorkflowIdentity(10L), 2, cleanUpTimeoutSecs)
    val execution =
      new WorkflowExecutionService(
        planOf(10, 941199, 2),
        startedBy = 1,
        null,
        new ExecutionStateStore(),
        _ => ()
      )
    service.executionService.onNext(execution)
    try {
      WorkflowService.findExecution(ExecutionIdentity(941199), 2) shouldBe Some(execution)
      WorkflowService.findExecution(ExecutionIdentity(941198), 2) shouldBe None
      // Locally, the units are one process. A user of one of them has nothing to do with the others.
      WorkflowService.findExecution(ExecutionIdentity(941199), 3) shouldBe None
    } finally service.executionService = BehaviorSubject.create()
  }

  "WorkflowService.mkWorkflowStateId" should "key the registry by workflow id alone" in {
    val stateId = WorkflowService.mkWorkflowStateId(WorkflowIdentity(42L))
    stateId should include("42")
    stateId shouldBe WorkflowService.mkWorkflowStateId(WorkflowIdentity(42L))
    stateId should not be WorkflowService.mkWorkflowStateId(WorkflowIdentity(43L))
  }
}
