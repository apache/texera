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
  VFSResourceType,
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
import org.apache.texera.amber.engine.common.Utils
import org.apache.texera.amber.engine.common.client.AmberClient
import org.apache.texera.dao.MockTexeraDB
import org.apache.texera.dao.jooq.generated.Tables.{
  OPERATOR_EXECUTIONS,
  OPERATOR_PORT_EXECUTIONS,
  WORKFLOW_EXECUTIONS,
  WORKFLOW_VERSION
}
import org.apache.texera.dao.jooq.generated.enums.WorkflowComputingUnitTypeEnum
import org.apache.texera.dao.jooq.generated.tables.daos.{
  UserDao,
  WorkflowComputingUnitDao,
  WorkflowDao,
  WorkflowVersionDao
}
import org.apache.texera.dao.jooq.generated.tables.pojos.{
  User,
  Workflow,
  WorkflowComputingUnit,
  WorkflowVersion
}
import org.apache.texera.web.model.websocket.event.ExecutionDurationUpdateEvent
import org.apache.texera.web.WorkflowLifecycleManager
import org.apache.texera.web.model.websocket.event.{
  TexeraWebSocketEvent,
  WebResultUpdateEvent,
  WorkflowErrorEvent,
  WorkflowStateEvent
}
import org.apache.texera.web.service.execution.ExecutionTablesFixture
import org.apache.texera.web.storage.{ExecutionStateStore, WorkflowStateStore}
import org.scalatest.BeforeAndAfterAll
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.sql.Timestamp
import java.util.UUID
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
  *     actor system, which no unit test starts, and its callback reads `workflow_executions` from
  *     the database and shuts down the execution's Amber client. Stubbing it also makes the two
  *     things `WorkflowService` actually contributes here observable: that `connect` registers a
  *     user, and that `disconnect` reports the *current execution's* state (the value that decides
  *     whether clean-up is postponed).
  *   - `resultService`, so that the third line of `unsubscribeAll` is pinned. A real
  *     `ExecutionResultService` holds no subscriptions until `attachToExecution` gives it a live
  *     Amber client, so "unsubscribed" would be indistinguishable from "never called".
  *
  * Executions are real `WorkflowExecutionService` instances with `resultService` passed as `null`
  * (the pattern `WorkflowExecutionServiceSpec` establishes: construction does no external work), so
  * the events observed here travel through the production diff handler.
  *
  * `startExecution` runs against `MockTexeraDB`, for the previous-run clean-up it performs. The
  * executions it makes have no engine to start (`NoEngine`), so it ends with the failure of the setup.
  *
  * `clearExecutionResources` reaches real storage. Pinned here: which execution it selects (workflow
  * *and* computing unit, newest only), that it deletes exactly that execution's registry rows, that it
  * reads the registered URIs *before* deleting the rows that hold them, and that of the tables only the
  * statistics stay. Admitted survivors, listed so the coverage numbers are not mistaken for behaviour:
  *   - the large binaries, which `ExecutionStorageSpec` pins. `ExecutionStorage` issues a REAL S3
  *     delete for them against the configured endpoint on every run of this suite
  *     (`http://localhost:9000` by default). That is why the fixtures below pin explicit eids in the
  *     941100 range: `objects/1/` is the prefix `LargeBinaryManager` shares with its
  *     DEFAULT_EXECUTION_ID sentinel — a developer with `bin/local-dev.sh up` running would have that
  *     prefix recursively deleted for real.
  *   - the expiry of the statistics' snapshots, except that a failure in it does not stop the run:
  *     `previousEid` names a document that is not there, and the statistics of the others have no
  *     snapshot to expire.
  *   - which arm of `WarehouseReadGuard.skipWhileDisabled` that expiry takes.
  *
  * Not a contract, and deliberately not pinned as one: for the statistics,
  * `WarehouseReadGuard.skipWhileDisabled` sits *outside* the catch, so a statistics URI that does not
  * decode keeps every later execution of that workflow from starting. Best-effort clean-up should
  * survive it; this is a robustness gap worth fixing.
  */
class WorkflowServiceSpec
    extends AnyFlatSpec
    with Matchers
    with BeforeAndAfterAll
    with MockTexeraDB {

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
        stateStore: ExecutionStateStore,
        errorHandler: Throwable => Unit
    ): WorkflowExecutionService =
      new WorkflowExecutionService(execution, results, stateStore, errorHandler) {
        override protected def createAmberRuntime(config: CoordinatorConfig): AmberClient =
          throw new NoEngine
      }
    val lifecycle = new RecordingLifecycleManager
    override val lifeCycleManager: WorkflowLifecycleManager = lifecycle
    val results = new RecordingResultService(workflowId, stateStore)
    override val resultService: ExecutionResultService = results
  }

  // ---------------------------------------------------------------------------
  // Fixtures for the previous-run clean-up case. They need the whole user / workflow /
  // workflow_version / workflow_computing_unit chain: workflow_executions.uid, .vid and .cuid are
  // all foreign keys.
  // ---------------------------------------------------------------------------

  // Four id domains, four different literals. `getLatestExecutionID(wid, cuid)` binds two bare
  // `Integer`s into one predicate, so a fixture that reused one number for all of them would make a
  // transposition of those arguments produce byte-identical SQL.
  private val testWid = 9411

  /** A second workflow that shares `testCuid`, so the WID leg of the predicate is not vacuous. */
  private val otherWid = 9412
  private val testUid = 9413

  /** The computing unit the run under test executes on. */
  private val testCuid = 9414

  /** A second computing unit of the same workflow, so the clean-up's scope is not vacuous. */
  private val otherCuid = 9415

  /** The units that the cases on the tables run on, kept apart from every other case's rows. */
  private val namespaceCuid = 9416
  private val sharedNamespacesCuid = 9417

  // Executions carry explicit eids rather than the SERIAL's: see the header on
  // LargeBinaryManager. The relative order is load-bearing and is stated here rather than
  // inherited from insertion order.

  /** An older, superseded execution of (`testWid`, `testCuid`). Must survive untouched. */
  private val olderEid = 941100

  /** The newest execution of (`testWid`, `testCuid`): the run whose registry must be cleared. */
  private val previousEid = 941101

  /**
    * A LATER execution of the same workflow on a different computing unit. Its eid is larger than
    * `previousEid` on purpose: `getLatestExecutionID` picks the maximum eid *among the rows of
    * the requested computing unit*, so without the CUID leg this row would be chosen instead.
    */
  private val otherUnitEid = 941102

  /**
    * A LATER execution of a *different* workflow on the SAME computing unit. `workflow_computing_unit`
    * is keyed by uid and carries no wid, so one unit legitimately runs many workflows; without the
    * WID leg this row is what `getLatestExecutionID` returns, and a new run of `testWid` would
    * wipe an unrelated workflow's registry.
    */
  private val otherWorkflowEid = 941103

  /** The executions with tables: in a namespace of its own, and from before executions had one. */
  private val namespaceEid = 941104
  private val sharedNamespacesEid = 941107

  /** A later execution of (`testWid`, `testCuid`) that was created, but that the unit did not start. */
  private val neverStartedEid = 941105

  /** The execution that a case starts. The Dashboard Service has created it. */
  private val newEid = 941106

  /** The same of the cases on the tables. */
  private val afterNamespaceEid = 941108
  private val afterSharedNamespacesEid = 941109

  override protected def beforeAll(): Unit = {
    initializeDBAndReplaceDSLContext()
    val cfg = getDSLContext.configuration()

    val user = new User
    user.setUid(testUid)
    user.setName("workflow_service_spec_user")
    user.setEmail(s"workflow-service-${UUID.randomUUID()}@example.com")
    new UserDao(cfg).insert(user)

    val workflowDao = new WorkflowDao(cfg)
    val versionDao = new WorkflowVersionDao(cfg)
    List(testWid -> "workflow_service_spec_workflow", otherWid -> "workflow_service_spec_other")
      .foreach {
        case (wid, name) =>
          val workflow = new Workflow
          workflow.setWid(wid)
          workflow.setName(name)
          workflow.setContent("{}")
          workflow.setCreationTime(new Timestamp(System.currentTimeMillis()))
          workflow.setLastModifiedTime(new Timestamp(System.currentTimeMillis()))
          workflowDao.insert(workflow)

          val version = new WorkflowVersion
          version.setWid(wid)
          version.setContent("{}")
          version.setCreationTime(new Timestamp(System.currentTimeMillis()))
          versionDao.insert(version)
      }

    val unitDao = new WorkflowComputingUnitDao(cfg)
    List(
      testCuid -> "workflow_service_spec_unit",
      otherCuid -> "workflow_service_spec_other_unit",
      namespaceCuid -> "workflow_service_spec_namespace_unit",
      sharedNamespacesCuid -> "workflow_service_spec_shared_namespaces_unit"
    ).foreach {
      case (cuid, name) =>
        val unit = new WorkflowComputingUnit
        unit.setCuid(cuid)
        unit.setUid(testUid)
        unit.setName(name)
        unit.setType(WorkflowComputingUnitTypeEnum.local)
        unit.setCreationTime(new Timestamp(System.currentTimeMillis()))
        unitDao.insert(unit)
    }

    insertExecution(olderEid, testWid, testCuid, started = true)
    insertExecution(previousEid, testWid, testCuid, started = true)
    insertExecution(otherUnitEid, testWid, otherCuid, started = true)
    insertExecution(otherWorkflowEid, otherWid, testCuid, started = true)
    insertExecution(namespaceEid, testWid, namespaceCuid, started = true)
    insertExecution(sharedNamespacesEid, testWid, sharedNamespacesCuid, started = true)
    insertExecution(neverStartedEid, testWid, testCuid, started = false)
    insertExecution(newEid, testWid, testCuid, started = false)
    insertExecution(afterNamespaceEid, testWid, namespaceCuid, started = false)
    insertExecution(afterSharedNamespacesEid, testWid, sharedNamespacesCuid, started = false)

    // A different row count per execution, so a clean-up that took the wrong one cannot be
    // mistaken for one that took the right one.
    (0 until 3).foreach { i =>
      registerOperator(olderEid, s"older-op-$i")
      registerPort(olderEid, s"older-port-$i")
    }
    (0 until 2).foreach { i =>
      registerOperator(previousEid, s"prev-op-$i")
      registerPort(previousEid, s"prev-port-$i")
    }
    registerOperator(otherUnitEid, "other-op")
    registerPort(otherUnitEid, "other-port")
    (0 until 4).foreach { i =>
      registerOperator(otherWorkflowEid, s"other-wf-op-$i")
      registerPort(otherWorkflowEid, s"other-wf-port-$i")
    }
  }

  override protected def afterAll(): Unit = closeConnectionPool()

  private def versionIdOf(wid: Int): Integer =
    getDSLContext
      .select(WORKFLOW_VERSION.VID)
      .from(WORKFLOW_VERSION)
      .where(WORKFLOW_VERSION.WID.eq(wid))
      .fetchOneInto(classOf[Integer])

  /** @param started whether the unit started it, so that it has a table of statistics */
  private def insertExecution(eid: Int, wid: Int, cuid: Int, started: Boolean): Unit =
    getDSLContext
      .insertInto(WORKFLOW_EXECUTIONS)
      .set(WORKFLOW_EXECUTIONS.EID, Integer.valueOf(eid))
      .set(WORKFLOW_EXECUTIONS.VID, versionIdOf(wid))
      .set(WORKFLOW_EXECUTIONS.UID, Integer.valueOf(testUid))
      .set(WORKFLOW_EXECUTIONS.CUID, Integer.valueOf(cuid))
      // Spelled out rather than left to the DDL's default, which is RUNNING: what this suite
      // pins is a *finished* previous run being cleared. Whether a still-live execution's
      // registry may be wiped while `ExecutionResultService` is still serving from it is a
      // separate question production leaves open ("TODO: change this behavior after enabling
      // cache."), and nothing here should decide it.
      .set(
        WORKFLOW_EXECUTIONS.STATUS,
        java.lang.Short.valueOf(Utils.maptoStatusCode(COMPLETED).toShort)
      )
      .set(WORKFLOW_EXECUTIONS.NAME, s"execution-$eid")
      .set(WORKFLOW_EXECUTIONS.ENVIRONMENT_VERSION, "test")
      .set(
        WORKFLOW_EXECUTIONS.RUNTIME_STATS_URI,
        // There is no such table, so that the clean-up finds nothing to expire in it.
        if (started)
          VFSURIFactory
            .createRuntimeStatisticsURI(WorkflowIdentity(wid), ExecutionIdentity(eid))
            .toString
        else null
      )
      .execute()

  /** A console-message registry row that names no table. */
  private def registerOperator(eid: Int, operatorId: String): Unit =
    getDSLContext
      .insertInto(OPERATOR_EXECUTIONS)
      .set(OPERATOR_EXECUTIONS.WORKFLOW_EXECUTION_ID, Integer.valueOf(eid))
      .set(OPERATOR_EXECUTIONS.OPERATOR_ID, operatorId)
      .execute()

  /** A result registry row that names no table. */
  private def registerPort(eid: Int, globalPortId: String): Unit =
    getDSLContext
      .insertInto(OPERATOR_PORT_EXECUTIONS)
      .set(OPERATOR_PORT_EXECUTIONS.WORKFLOW_EXECUTION_ID, Integer.valueOf(eid))
      .set(OPERATOR_PORT_EXECUTIONS.GLOBAL_PORT_ID, globalPortId)
      .execute()

  private def operatorRowCount(eid: Int): Int =
    getDSLContext.fetchCount(
      OPERATOR_EXECUTIONS,
      OPERATOR_EXECUTIONS.WORKFLOW_EXECUTION_ID.eq(eid)
    )

  private def portRowCount(eid: Int): Int =
    getDSLContext.fetchCount(
      OPERATOR_PORT_EXECUTIONS,
      OPERATOR_PORT_EXECUTIONS.WORKFLOW_EXECUTION_ID.eq(eid)
    )

  private def executionRowCount(eid: Int): Int =
    getDSLContext.fetchCount(WORKFLOW_EXECUTIONS, WORKFLOW_EXECUTIONS.EID.eq(eid))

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

  it should "clear the previous run's storage registry, on its computing unit only, before starting a new execution" in {
    // Registered result and console documents outlive the run that produced them; starting a new
    // execution is what drops them (there is no cache yet), so if the registry rows survive here
    // every re-run leaks a result table and a console-message document with no owner left to
    // delete them.
    //
    // The service is built on `otherCuid` while the execution is for `testCuid`, and the latter is
    // what counts. The two really do diverge in the field: `getOrCreate` keys its registry on the
    // workflow id alone, so a second opener's computing unit is dropped and the cached service's
    // field goes stale (#7676). Collapsing them into one value would make the scoping this test is
    // named for unobservable.
    val service = new TestWorkflowService(testWid.toLong, otherCuid)

    operatorRowCount(previousEid) shouldBe 2
    portRowCount(previousEid) shouldBe 2

    a[NoEngine] should be thrownBy service.startExecution(planOf(testWid, newEid, testCuid))

    // Neither the new execution nor the one that never started is "the previous run", although both
    // are newer and on the same unit: neither has anything to clear.
    operatorRowCount(previousEid) shouldBe 0
    portRowCount(previousEid) shouldBe 0
    // The execution record itself stays. Both registry tables cascade on workflow_executions, so
    // deleting the row would empty them too -- while also erasing the run from the user's history.
    executionRowCount(previousEid) shouldBe 1

    // Scoped to the computing unit of the execution. `otherUnitEid` is a newer execution of the same
    // workflow on another unit, so a clean-up that ignored the unit -- or that followed the service's
    // stale field instead -- would take these rows and leave the previous run's.
    operatorRowCount(otherUnitEid) shouldBe 1
    portRowCount(otherUnitEid) shouldBe 1

    // Scoped to this workflow too. `otherWorkflowEid` is the newest execution on `testCuid`, so
    // dropping the workflow leg of the predicate destroys an unrelated workflow's registry
    // instead -- a unit hosts many workflows, it is keyed by user, not by workflow.
    operatorRowCount(otherWorkflowEid) shouldBe 4
    portRowCount(otherWorkflowEid) shouldBe 4

    // Only the newest run of this (workflow, unit) is cleared, and only that one: `olderEid` is
    // superseded, and its rows witness both halves -- selecting the oldest instead of the newest
    // would strand `previousEid`'s documents, and widening the delete from "this execution" to
    // "up to this execution" would take every earlier run's registry with it.
    operatorRowCount(olderEid) shouldBe 3
    portRowCount(olderEid) shouldBe 3
  }

  it should "drop the tables of the previous run's results, and keep its statistics" in {
    // An execution from before executions had namespaces has its tables in shared ones, where only
    // the URIs in its registry rows lead to them. So for that one, this is also what places the read
    // of those rows before their deletion: reversed, every table would be stranded.
    val inNamespace = new ExecutionTablesFixture(testWid, namespaceEid).create()
    val inShared = new ExecutionTablesFixture(testWid, sharedNamespacesEid).createShared()
    Seq(
      (inNamespace, namespaceCuid, afterNamespaceEid),
      (inShared, sharedNamespacesCuid, afterSharedNamespacesEid)
    ).foreach {
      case (previous, cuid, newEid) =>
        withClue(s"execution ${previous.eid}: ") {
          try {
            previous.kinds shouldBe previous.uris.keySet
            portRowCount(previous.eid) shouldBe 1

            val service = new TestWorkflowService(testWid.toLong, cuid)
            a[NoEngine] should be thrownBy service.startExecution(planOf(testWid, newEid, cuid))

            previous.kinds shouldBe Set(VFSResourceType.RUNTIME_STATISTICS)
            portRowCount(previous.eid) shouldBe 0
            operatorRowCount(previous.eid) shouldBe 0
          } finally previous.cleanUp()
        }
    }
  }

  it should "put a new execution in the place of the one before, also when it cannot be set up" in {
    val service = new TestWorkflowService(testWid.toLong, otherCuid)
    val events = ArrayBuffer.empty[TexeraWebSocketEvent]
    service.connectToExecution(events += _)
    val previous = newExecution()
    service.executionService.onNext(previous)
    val previousEvents = collectExecutionEvents(previous)

    previous.executionStateStore.transitionTo(RUNNING)
    Seq(events, previousEvents).foreach(_.clear())
    new IcebergExecutionNamespaces().create(ExecutionIdentity(newEid), None)

    // The caller is told, as it has to answer why the execution did not start.
    a[NoEngine] should be thrownBy service.startExecution(planOf(testWid, newEid, testCuid))

    // Nobody can use the one before any more. Those who watch are told about the new one instead.
    previous.executionStateStore.metadataStore.getState.state shouldBe KILLED
    previousEvents shouldBe empty

    // So is everybody who has the workflow open ...
    val execution = service.executionService.getValue
    execution.workflowContext.executionId shouldBe ExecutionIdentity(newEid)
    events.collect { case e: WorkflowStateEvent => e } shouldBe
      Seq(WorkflowStateEvent("Failed", Some(newEid.toLong)))
    val Seq(error) = execution.executionStateStore.metadataStore.getState.fatalErrors: @unchecked
    events.collect { case e: WorkflowErrorEvent => e } shouldBe Seq(WorkflowErrorEvent(Seq(error)))
    error.`type` shouldBe EXECUTION_FAILURE
    error.message should include("there is no engine here")
    error.details should include("NoEngine")
    // ... and the log of the execution says so.
    execution.executionStateStore.recorder.awaitEnd(30.seconds) shouldBe true
    ExecutionLogStore
      .head(VFSURIFactory.createExecutionLogURI(WorkflowIdentity(testWid), ExecutionIdentity(newEid)))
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
      null,
      new ExecutionStateStore(),
      _ => ()
    )
    service.executionService.onNext(later)
    val events = collectExecutionEvents(later)

    the[WorkflowService.AlreadyReplaced] thrownBy
      service.startExecution(planOf(wid, eid, cuid)) should have message
      s"Execution ${eid + 1} of this workflow was started in the meantime."

    service.executionService.getValue should be theSameInstanceAs later
    later.executionStateStore.metadataStore.updateState(_.withState(RUNNING))
    events should not be empty
  }

  "WorkflowService.getOrCreate" should "reuse one service per workflow and publish it in the registry" in {
    // The services created here stay in the JVM-wide registry (nothing but the DB-backed clean-up
    // callback removes them). That is safe as long as no execution is published into them:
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
      new WorkflowExecutionService(planOf(10, 941199, 2), null, new ExecutionStateStore(), _ => ())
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
