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

import io.opentelemetry.context.{Context, ContextKey}
import io.reactivex.rxjava3.disposables.Disposable
import io.reactivex.rxjava3.subjects.Subject
import org.apache.texera.amber.core.storage.VFSURIFactory
import org.apache.texera.amber.core.storage.result.{OperatorResultMetadata, WorkflowResultStore}
import org.apache.texera.amber.core.virtualidentity.{
  ExecutionIdentity,
  OperatorIdentity,
  WorkflowIdentity
}
import org.apache.texera.amber.core.workflow.{PhysicalPlan, WorkflowContext, WorkflowSettings}
import org.apache.texera.amber.engine.architecture.rpc.controlreturns.WorkflowAggregatedState
import org.apache.texera.amber.engine.architecture.rpc.controlreturns.WorkflowAggregatedState.{
  COMPLETED,
  FAILED,
  PAUSED,
  RUNNING
}
import org.apache.texera.amber.engine.common.Utils
import org.apache.texera.amber.engine.common.client.AmberClient
import org.apache.texera.amber.operator.source.scan.csv.CSVScanSourceOpDesc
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
  WorkflowExecutionsDao,
  WorkflowVersionDao
}
import org.apache.texera.dao.jooq.generated.tables.pojos.{
  User,
  Workflow,
  WorkflowComputingUnit,
  WorkflowExecutions,
  WorkflowVersion
}
import org.apache.texera.web.model.websocket.event.ExecutionDurationUpdateEvent
import org.apache.texera.common.compiler.model.LogicalPlanPojo
import org.apache.texera.web.{TestActorSystem, WorkflowLifecycleManager}
import org.apache.texera.web.model.websocket.event.{
  TexeraWebSocketEvent,
  WebResultUpdateEvent,
  WorkflowErrorEvent,
  WorkflowQueuedEvent,
  WorkflowStateEvent
}
import org.apache.texera.web.model.websocket.request.WorkflowExecuteRequest
import org.apache.texera.web.resource.dashboard.user.workflow.WorkflowExecutionsResource
import org.apache.texera.web.storage.{ExecutionStateStore, WorkflowStateStore}
import org.scalatest.BeforeAndAfterAll
import org.scalatest.concurrent.Eventually.eventually
import org.scalatest.concurrent.PatienceConfiguration.Timeout
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import org.scalatest.time.{Seconds, Span}

import java.net.URI
import java.sql.Timestamp
import java.util.concurrent.{
  CancellationException,
  CompletableFuture,
  ConcurrentLinkedQueue,
  ExecutionException
}
import java.util.concurrent.atomic.AtomicInteger
import java.util.UUID
import scala.collection.mutable.ArrayBuffer
import scala.jdk.CollectionConverters._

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
  * Executions are real `WorkflowExecutionService` instances with `coordinatorConfig`/`resultService`
  * passed as `null` (the pattern `WorkflowExecutionServiceSpec` establishes: construction does no
  * external work), so the events observed here travel through the production diff handler.
  *
  * Three cases run `initExecutionService` end to end against `MockTexeraDB`: two for the
  * previous-run clean-up it performs before inserting the new execution row, and one for the
  * queue slot freed by a run that fails to compile. All three are steered into a
  * compilation failure (a CSV scan with no file selected, the recipe `WorkflowExecutionServiceSpec`
  * establishes) so the method stops inside `executeWorkflow` and never reaches
  * `ComputingUnitMaster.createAmberRuntime`, which builds an `AmberClient` on
  * `AmberRuntime.actorSystem` — null outside a started coordinator. That stopping point is
  * asserted rather than assumed: it rests entirely on `executeWorkflow`'s early `return`, and
  * without the assertion, removing that `return` would send this "unit" test into
  * `createAmberRuntime` on whatever actor system another suite left installed in the shared JVM,
  * still green, because `initExecutionService`'s catch-all absorbs the fallout. A fourth case does
  * reach it, on an actor system of its own, to test a setup that fails after the engine is created.
  *
  * `clearExecutionResources` reaches real storage, so only part of it is observable in process.
  * Pinned here: which execution it selects (workflow *and* computing unit, newest only), that it
  * deletes exactly that execution's registry rows, and that it reads the registered URIs *before*
  * deleting the rows that hold them. Admitted survivors, listed so the coverage numbers are not
  * mistaken for behaviour:
  *   - `LargeBinaryManager.deleteByExecution` (the last line). Its injectable overload is
  *     `private[util]` and the call site uses the one-arg one, so deleting the line, or handing
  *     it a different execution id, is invisible here. It also issues a REAL S3 delete against
  *     the configured endpoint on every run of this suite (`http://localhost:9000` by default).
  *     That is why the fixtures below pin explicit eids in the 941100 range instead of taking the
  *     `SERIAL`: a fresh `MockTexeraDB` database hands out eid 1, and `objects/1/` is the prefix
  *     `LargeBinaryManager` shares with its DEFAULT_EXECUTION_ID sentinel — a developer with
  *     `bin/local-dev.sh up` running would have that prefix recursively deleted for real.
  *   - the runtime-statistics block, except that a failure in it does not stop the run:
  *     `previousEid` names a document that is not there, so no snapshot is ever expired.
  *   - which arm of `WarehouseReadGuard.skipWhileDisabled` either loop takes: both arms end in
  *     `DocumentFactory`, which needs a live Iceberg/LakeFS backend, and no failure there leaves
  *     the loop body.
  *   - swapping the two URI reads with each other. That is an equivalent mutant, not a gap: the
  *     two lists are concatenated and every element is treated identically.
  *
  * Not a contract, and deliberately not pinned as one: `WarehouseReadGuard.skipWhileDisabled` and
  * `WorkflowExecutionsResource`'s `URI.create` both sit *outside* the per-URI catch, so a single
  * registry row whose URI does not decode aborts `initExecutionService` before the new execution
  * row is even inserted — after which the user can start no run at all of that workflow.
  * Best-effort clean-up should survive an undecodable row; this is a robustness gap worth fixing.
  * The read-order case below uses it only as the one in-process witness that the reads happen
  * while the rows still exist. If the gap is ever closed, re-point that case at whatever new
  * evidence shows the read happened — do not delete it, the ordering it pins is real.
  *
  * Deliberately not covered:
  *   - the replay block of `initExecutionService`. It only mutates a local `CoordinatorConfig`
  *     whose `stateRestoreConfOpt` is read past the compilation failure, so on every path a unit
  *     test can reach it has no observable effect at all; pinning it would mean reflecting into
  *     `WorkflowExecutionService`'s private field.
  *   - the fault-tolerance block of `initExecutionService`, gated on
  *     `ApplicationConfig.faultToleranceLogRootFolder`: a `val` on a Scala `object` with no
  *     override seam, read at class-initialization time in a JVM shared with every other suite.
  *   - `resolveLakekeeperWarehouseName`, owned by `WorkflowServiceWarehouseSpec`.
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
      * state update during `initExecutionService` raises an NPE inside an RxJava consumer.
      *
      * Recorded rather than discarded, because this call is the single statement that arms the
      * whole deferred clean-up: stubbed to a no-op it would also be unkillable, and a build in
      * which `initExecutionService` never registers the deadline would look identical.
      */
    override def registerCleanUpOnStateChange(stateStore: ExecutionStateStore): Unit =
      registeredStores += stateStore
  }

  private final class RecordingResultService(
      workflowId: WorkflowIdentity,
      computingUnitId: Int,
      stateStore: WorkflowStateStore
  ) extends ExecutionResultService(workflowId, computingUnitId, stateStore) {
    var unsubscribeCount = 0

    /** When set, attaching a run fails, which is a setup step after the engine is created. */
    var attachFailure: Option[Throwable] = None

    override def attachToExecution(
        executionId: ExecutionIdentity,
        stateStore: ExecutionStateStore,
        physicalPlan: PhysicalPlan,
        client: AmberClient
    ): Unit = {
      attachFailure.foreach(throw _)
      super.attachToExecution(executionId, stateStore, physicalPlan, client)
    }

    override def unsubscribeAll(): Unit = {
      unsubscribeCount += 1
      super.unsubscribeAll()
    }
  }

  private final class TestWorkflowService(
      id: Long,
      cuid: Int = 1,
      queue: ExecutionQueue[WorkflowIdentity] = TestQueues.unlimited()
  ) extends WorkflowService(
        WorkflowIdentity(id),
        computingUnitId = cuid,
        cleanUpTimeoutSecs,
        queue
      ) {
    val lifecycle = new RecordingLifecycleManager
    override val lifeCycleManager: WorkflowLifecycleManager = lifecycle
    val results = new RecordingResultService(workflowId, computingUnitId, stateStore)
    override val resultService: ExecutionResultService = results
  }

  /** Its runs start and never finish, like a paused run. No engine, no database. */
  private final class UnfinishedRunWorkflowService(
      id: Long,
      queue: ExecutionQueue[WorkflowIdentity],
      onStart: () => Unit = () => (),
      cleanUpTimeout: Int = cleanUpTimeoutSecs
  ) extends WorkflowService(WorkflowIdentity(id), computingUnitId = 1, cleanUpTimeout, queue) {
    override def initExecutionService(
        req: WorkflowExecuteRequest,
        userOpt: Option[User],
        sessionUri: URI,
        releaseSlot: () => Unit
    ): Unit = {
      onStart()
      executionService.onNext(newExecution(releaseSlot))
    }
  }

  // ---------------------------------------------------------------------------
  // Fixtures for the previous-run clean-up case. `initExecutionService` needs the whole
  // user / workflow / workflow_version / workflow_computing_unit chain before it can insert
  // its own execution row: workflow_executions.uid, .vid and .cuid are all foreign keys.
  // ---------------------------------------------------------------------------

  // Four id domains, four different literals. `getLatestExecutionID(wid, cuid)` binds two bare
  // `Integer`s into one predicate and `insertNewExecution` takes wid and uid side by side, so a
  // fixture that reused one number for all of them would make every transposition of those
  // arguments produce byte-identical SQL.
  private val testWid = 9411

  /** A second workflow that shares `testCuid`, so the WID leg of the predicate is not vacuous. */
  private val otherWid = 9412

  /** A workflow with no executions, for the queue case, so there is no previous run to clear. */
  private val queueWid = 9417
  private val testUid = 9413

  /** The computing unit the run under test executes on. */
  private val testCuid = 9414

  /** A second computing unit of the same workflow, so the clean-up's scope is not vacuous. */
  private val otherCuid = 9415

  /** The unit the read-before-delete case runs on, kept apart from every other case's rows. */
  private val probeCuid = 9416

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

  /** The read-before-delete case's execution; the only fixture with a registry URI. */
  private val probeEid = 941104

  private val fixtureEids: Seq[Integer] =
    Seq(olderEid, previousEid, otherUnitEid, otherWorkflowEid, probeEid).map(Integer.valueOf)

  private var executingUser: User = _

  override protected def beforeAll(): Unit = {
    initializeDBAndReplaceDSLContext()
    val cfg = getDSLContext.configuration()

    executingUser = new User
    executingUser.setUid(testUid)
    executingUser.setName("workflow_service_spec_user")
    executingUser.setEmail(s"workflow-service-${UUID.randomUUID()}@example.com")
    new UserDao(cfg).insert(executingUser)

    val workflowDao = new WorkflowDao(cfg)
    val versionDao = new WorkflowVersionDao(cfg)
    List(
      testWid -> "workflow_service_spec_workflow",
      otherWid -> "workflow_service_spec_other",
      queueWid -> "workflow_service_spec_queue"
    )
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
      probeCuid -> "workflow_service_spec_probe_unit"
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

    insertExecution(olderEid, testWid, testCuid, "older-run")
    insertExecution(previousEid, testWid, testCuid, "previous-run")
    insertExecution(otherUnitEid, testWid, otherCuid, "other-unit-run")
    insertExecution(otherWorkflowEid, otherWid, testCuid, "other-workflow-run")
    insertExecution(probeEid, testWid, probeCuid, "probe-run")
    WorkflowExecutionsResource.updateRuntimeStatsUri(
      testWid,
      previousEid,
      VFSURIFactory.createRuntimeStatisticsURI(
        WorkflowIdentity(testWid),
        ExecutionIdentity(previousEid)
      )
    )

    // Keep the SERIAL sequence ahead of our explicit fixture ids, so the execution that
    // production inserts below cannot land on eid 1 -- LargeBinaryManager's DEFAULT_EXECUTION_ID
    // sentinel, whose `objects/1/` prefix is shared rather than owned (see the header).
    //
    // The table name is qualified from the generated metadata rather than written bare:
    // `pg_get_serial_sequence` resolves its argument through the connection's search_path, and
    // only the throwaway connection that ran the DDL had `texera_db` on it. Every other statement
    // in this fixture goes through jOOQ, which qualifies for us -- a bare name here raises
    // `relation "workflow_executions" does not exist` and aborts the suite.
    getDSLContext.execute(
      "select setval(pg_get_serial_sequence(?, ?), ?, true)",
      s"${WORKFLOW_EXECUTIONS.getSchema.getName}.${WORKFLOW_EXECUTIONS.getName}",
      WORKFLOW_EXECUTIONS.EID.getName,
      Integer.valueOf(probeEid)
    )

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
    registerOperator(probeEid, "probe-op")
    // The one registry URI in the fixture: syntactically a URI, but not a `vfs` one, so
    // `VFSURIFactory.decodeURI` rejects it. See the header -- this is the witness that the
    // registry was read, not an assertion that malformed rows ought to be fatal.
    registerPort(probeEid, "probe-port", resultUri = "bogus:///stranded")
  }

  override protected def afterAll(): Unit = closeConnectionPool()

  private def versionIdOf(wid: Int): Integer =
    getDSLContext
      .select(WORKFLOW_VERSION.VID)
      .from(WORKFLOW_VERSION)
      .where(WORKFLOW_VERSION.WID.eq(wid))
      .fetchOneInto(classOf[Integer])

  private def insertExecution(eid: Int, wid: Int, cuid: Int, name: String): Unit =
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
      .set(WORKFLOW_EXECUTIONS.NAME, name)
      .set(WORKFLOW_EXECUTIONS.ENVIRONMENT_VERSION, "test")
      .execute()

  /** A console-message registry row. The URI column stays NULL: see the header comment. */
  private def registerOperator(eid: Int, operatorId: String): Unit =
    getDSLContext
      .insertInto(OPERATOR_EXECUTIONS)
      .set(OPERATOR_EXECUTIONS.WORKFLOW_EXECUTION_ID, Integer.valueOf(eid))
      .set(OPERATOR_EXECUTIONS.OPERATOR_ID, operatorId)
      .execute()

  /** A result registry row. The URI column stays NULL unless a case needs otherwise. */
  private def registerPort(eid: Int, globalPortId: String, resultUri: String = null): Unit =
    getDSLContext
      .insertInto(OPERATOR_PORT_EXECUTIONS)
      .set(OPERATOR_PORT_EXECUTIONS.WORKFLOW_EXECUTION_ID, Integer.valueOf(eid))
      .set(OPERATOR_PORT_EXECUTIONS.GLOBAL_PORT_ID, globalPortId)
      .set(OPERATOR_PORT_EXECUTIONS.RESULT_URI, resultUri)
      .execute()

  /** Executions this fixture did not seed: after a run, exactly the ones production inserted. */
  private def executionsOutsideFixture: Int =
    getDSLContext.fetchCount(WORKFLOW_EXECUTIONS, WORKFLOW_EXECUTIONS.EID.notIn(fixtureEids: _*))

  private def insertedExecution(): WorkflowExecutions =
    new WorkflowExecutionsDao(getDSLContext.configuration()).fetchOneByEid(
      getDSLContext
        .select(WORKFLOW_EXECUTIONS.EID)
        .from(WORKFLOW_EXECUTIONS)
        .where(WORKFLOW_EXECUTIONS.EID.notIn(fixtureEids: _*))
        .fetchOneInto(classOf[Integer])
    )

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

  private def emptyRequest: WorkflowExecuteRequest =
    WorkflowExecuteRequest(
      executionName = "test",
      engineVersion = "test",
      logicalPlan = LogicalPlanPojo(List.empty, List.empty, List.empty, List.empty),
      replayFromExecution = None,
      workflowSettings = WorkflowSettings(),
      emailNotificationEnabled = false,
      computingUnitId = 1,
      warehouseId = None
    )

  private def submit(
      service: WorkflowService,
      req: WorkflowExecuteRequest = emptyRequest,
      userOpt: Option[User] = Some(executingUser),
      onStarted: ExecutionIdentity => Unit = _ => ()
  ): CompletableFuture[Unit] =
    service.submitExecution(req, userOpt, new URI("vfs:///session"), onStarted)

  /**
    * Reads `service`'s queue position on a new thread and returns once it is read. It is added to
    * `events` when the returned latch is released.
    */
  private def holdPlaceInLine(
      service: WorkflowService,
      events: ConcurrentLinkedQueue[TexeraWebSocketEvent]
  ): (TestThread, Hold) = {
    val send = new Hold
    val reader = TestQueues.inThread(service.tellPlaceInLine { place =>
      send.here()
      events.add(place)
    })
    send.awaitHeld()
    (reader, send)
  }

  /**
    * Kills `service`'s queued run `waiting` on a new thread and returns once the run is removed,
    * before Killed is sent. Sending continues when the returned latch is released.
    */
  private def holdKill(
      service: WorkflowService,
      waiting: CompletableFuture[Unit]
  ): (TestThread, Hold) = {
    val tell = new Hold
    // Runs on the killer's thread when the run is cancelled.
    waiting.whenComplete((_: Unit, _: Throwable) => tell.here())
    val killer = TestQueues.inThread(service.cancelQueuedExecution())
    tell.awaitHeld()
    (killer, tell)
  }

  /** A service on `full`'s queue that adds "Started" to `events` when its run starts. */
  private def recordingStarts(
      id: Long,
      full: FullQueue,
      events: ConcurrentLinkedQueue[TexeraWebSocketEvent]
  ): WorkflowService =
    new UnfinishedRunWorkflowService(
      id,
      full.queue,
      onStart = () => events.add(WorkflowStateEvent("Started"))
    )

  /** The states in `events`, with a queued run as "Queued #<position>" and an error as "Failed". */
  private def states(events: Iterable[TexeraWebSocketEvent]): Seq[String] =
    events.collect {
      case WorkflowStateEvent(state)     => state
      case WorkflowQueuedEvent(position) => s"Queued #$position"
      case _: WorkflowErrorEvent         => "Failed"
    }.toSeq

  private def newExecution(releaseSlot: () => Unit = () => ()): WorkflowExecutionService = {
    val request = WorkflowExecuteRequest(
      executionName = "test",
      engineVersion = "test",
      logicalPlan = LogicalPlanPojo(List.empty, List.empty, List.empty, List.empty),
      replayFromExecution = None,
      workflowSettings = WorkflowSettings(),
      emailNotificationEnabled = false,
      computingUnitId = 1,
      warehouseId = None
    )
    new WorkflowExecutionService(
      null,
      new WorkflowContext(),
      null,
      request,
      new ExecutionStateStore(),
      (_: Throwable) => (),
      Integer.valueOf(1), // uid; these tests never resolve a file
      None,
      new URI("vfs:///test"),
      releaseSlot
    )
  }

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
        WebResultUpdateEvent(1L, Map.empty, Map.empty),
        WebResultUpdateEvent(1L, Map.empty, Map.empty)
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

  it should "refuse an invalid warehouse pick before detaching the previous execution" in {
    // The pick is resolved before the teardown: an agent (or a stale client)
    // asking for a warehouse the deployment will reject must not take the
    // execution already running down with it (#7751). With the feature off,
    // any explicit pick is refused (#6930), which is the cheapest way to make
    // resolution fail here.
    val service = new TestWorkflowService(9L)
    val previous = newExecution()
    service.executionService.onNext(previous)
    val events = collectExecutionEvents(previous)
    val request = WorkflowExecuteRequest(
      executionName = "test",
      engineVersion = "test",
      logicalPlan = LogicalPlanPojo(List.empty, List.empty, List.empty, List.empty),
      replayFromExecution = None,
      workflowSettings = WorkflowSettings(),
      emailNotificationEnabled = false,
      computingUnitId = 1,
      warehouseId = Some(1)
    )

    val error = intercept[IllegalArgumentException] {
      submit(service, request)
    }
    error.getMessage should include("warehouse")

    previous.executionStateStore.metadataStore.updateState(_.withState(RUNNING))
    events should not be empty
  }

  it should "refuse to start an execution with no user id, leaving the previous one attached" in {
    val service = new TestWorkflowService(6L)
    val previous = newExecution()
    service.executionService.onNext(previous)
    val events = collectExecutionEvents(previous)
    val request = WorkflowExecuteRequest(
      executionName = "test",
      engineVersion = "test",
      logicalPlan = LogicalPlanPojo(List.empty, List.empty, List.empty, List.empty),
      replayFromExecution = None,
      workflowSettings = WorkflowSettings(),
      emailNotificationEnabled = false,
      computingUnitId = 1,
      warehouseId = None
    )

    // uid is NOT NULL in the DB, so this has to fail before the execution row is inserted.
    val error = intercept[IllegalArgumentException] {
      submit(service, request, userOpt = None)
    }
    error.getMessage should include("user id")

    // A request that is going to be refused must not take the running execution
    // with it: its subscriptions are still live.
    previous.executionStateStore.metadataStore.updateState(_.withState(RUNNING))
    events should not be empty
  }

  it should "clear the previous run's storage registry, on its computing unit only, before starting a new execution" in {
    // Registered result and console documents outlive the run that produced them; starting a new
    // execution is what drops them (there is no cache yet), so if the registry rows survive here
    // every re-run leaks a result table and a console-message document with no owner left to
    // delete them.
    //
    // The service is built on `otherCuid` while the request names `testCuid`. Production reads
    // the REQUEST's unit here, and the two really do diverge in the field: `getOrCreate` keys its
    // registry on the workflow id alone, so a second opener's computing unit is dropped and the
    // cached service's field goes stale while the request stays right (#7676). Collapsing them
    // into one value would make the scoping this test is named for unobservable.
    val service = new TestWorkflowService(testWid.toLong, otherCuid)
    val scan = new CSVScanSourceOpDesc()
    scan.setOperatorId("scan-op")
    val request = WorkflowExecuteRequest(
      executionName = "cleanup-spec-run",
      engineVersion = "test",
      // A CSV scan with no file selected: compilation rejects it, so this reaches the clean-up
      // and the execution insert for real, then stops inside executeWorkflow without needing a
      // coordinator to come up.
      logicalPlan = LogicalPlanPojo(List(scan), List.empty, List.empty, List.empty),
      replayFromExecution = None,
      workflowSettings = WorkflowSettings(),
      emailNotificationEnabled = false,
      computingUnitId = testCuid,
      warehouseId = None
    )

    operatorRowCount(previousEid) shouldBe 2
    portRowCount(previousEid) shouldBe 2
    executionsOutsideFixture shouldBe 0

    submit(service, request)

    val execution = service.executionService.getValue
    // Stopped exactly where the header says it stops: one fatal error, the compiler's. A second
    // one would mean the run fell through into `createAmberRuntime` on a null workflow.
    val fatalErrors = execution.executionStateStore.metadataStore.getState.fatalErrors
    fatalErrors should have size 1
    fatalErrors.head.message should include("No file selected")

    // The clean-up deadline is armed, with this execution's own store. Nothing else in the method
    // touches `lifeCycleManager`, so without this the one statement that wires deferred clean-up
    // could be deleted from production unnoticed.
    service.lifecycle.registeredStores should have size 1
    service.lifecycle.registeredStores.head should be theSameInstanceAs
      execution.executionStateStore

    operatorRowCount(previousEid) shouldBe 0
    portRowCount(previousEid) shouldBe 0
    // The execution record itself stays. Both registry tables cascade on workflow_executions, so
    // deleting the row would empty them too -- while also erasing the run from the user's history.
    executionRowCount(previousEid) shouldBe 1

    // Scoped to the computing unit this REQUEST runs on. `otherUnitEid` is a newer execution of
    // the same workflow on another unit, so a clean-up that ignored the unit -- or that followed
    // the service's stale field instead -- would take these rows and leave the previous run's.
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

    // The new execution row, recorded after the clean-up rather than deleted by it, and derived
    // from the request throughout.
    executionsOutsideFixture shouldBe 1
    val newRow = insertedExecution()
    newRow.getName shouldBe "cleanup-spec-run"
    newRow.getCuid.intValue() shouldBe testCuid
    newRow.getUid.intValue() shouldBe testUid
    newRow.getVid shouldBe versionIdOf(testWid)
    newRow.getEnvironmentVersion shouldBe """{"engine_version":"test"}"""
    // Past every fixture id, i.e. the sequence bump in `beforeAll` reached the sequence. A
    // `setval` that quietly resolved to NULL would leave the SERIAL at 1 -- the id whose S3
    // prefix `LargeBinaryManager` treats as a shared sentinel (see the header).
    newRow.getEid.intValue() should be > fixtureEids.map(_.intValue()).max
  }

  it should "read the previous run's registered URIs before it deletes the rows that hold them" in {
    // `clearExecutionResources` collects the result and console URIs and only then drops the
    // registry rows. Reversed, the collection comes back empty and every document the previous
    // run wrote is stranded with nothing left pointing at it -- and no assertion on row counts
    // can tell the two orders apart, because the rows are gone either way.
    //
    // The witness is `probeEid`'s registry row, whose URI the decoder rejects: reaching it at all
    // proves the read happened while the row still existed. That the rejection escapes the whole
    // method is a robustness gap in production, not a contract -- see the header.
    val service = new TestWorkflowService(testWid.toLong, probeCuid)
    val scan = new CSVScanSourceOpDesc()
    scan.setOperatorId("scan-op")
    val request = WorkflowExecuteRequest(
      executionName = "probe-spec-run",
      engineVersion = "test",
      logicalPlan = LogicalPlanPojo(List(scan), List.empty, List.empty, List.empty),
      replayFromExecution = None,
      workflowSettings = WorkflowSettings(),
      emailNotificationEnabled = false,
      computingUnitId = probeCuid,
      warehouseId = None
    )

    portRowCount(probeEid) shouldBe 1
    operatorRowCount(probeEid) shouldBe 1

    // A start failure fails the run's future, as it does for a queued run.
    val error = intercept[ExecutionException](submit(service, request).get()).getCause
    error shouldBe an[IllegalArgumentException]
    // From the decoder, not from the uid check the sibling case above exercises.
    error.getMessage should include("Invalid URI scheme")

    // ...and the registry rows are already gone by then, which is what places the read before the
    // delete rather than merely somewhere in the same method.
    portRowCount(probeEid) shouldBe 0
    operatorRowCount(probeEid) shouldBe 0
  }

  // -- the computing unit's execution queue (#10065) ---------------------------------------------
  //
  // Placed after the clean-up cases on purpose: the run below inserts an execution row, and those
  // cases count rows outside their fixture.

  it should "free its slot in the execution queue once its run finishes" in {
    // The run fails to compile (the recipe above), which is a final state. If the slot were not
    // freed, every later run in the computing unit would wait forever.
    val (queue, _) = TestQueues.singleSlot()
    val service = new TestWorkflowService(queueWid.toLong, testCuid, queue)
    val scan = new CSVScanSourceOpDesc()
    scan.setOperatorId("scan-op")
    val request = emptyRequest.copy(
      executionName = "queue-spec-run",
      logicalPlan = LogicalPlanPojo(List(scan), List.empty, List.empty, List.empty),
      computingUnitId = testCuid
    )

    submit(service, request).isDone shouldBe true
    service.executionService.getValue.executionStateStore.metadataStore.getState.state shouldBe
      FAILED

    // The only slot is free again, so another workflow's run starts at once.
    queue.submit(WorkflowIdentity(-2L))(_ => ()).isDone shouldBe true
  }

  it should "free its slot when its run's setup fails after creating the engine" in {
    // The engine never starts, so it never sends a state that would free the slot later.
    TestActorSystem.use {
      val (queue, _) = TestQueues.singleSlot()
      // No earlier run on this unit, so there is nothing to clear.
      val service = new TestWorkflowService(queueWid.toLong, otherCuid, queue)
      service.results.attachFailure = Some(new IllegalStateException("the storage is down"))

      submit(service, emptyRequest.copy(computingUnitId = otherCuid)).isDone shouldBe true

      val execution = service.executionService.getValue
      execution.client.isShutDown shouldBe true
      execution.executionStateStore.metadataStore.getState.state shouldBe FAILED
      execution.executionStateStore.metadataStore.getState.fatalErrors should not be empty
      queue.submit(WorkflowIdentity(-2L))(_ => ()).isDone shouldBe true
    }
  }

  it should "let go of the execution queue on clean-up when its run has no engine" in {
    // A run that failed to compile has no engine to shut down. If clean-up stopped there, the
    // computing unit's queue would keep this service forever.
    TestActorSystem.use {
      val (queue, _) = TestQueues.singleSlot()
      val service = new UnfinishedRunWorkflowService(34L, queue, cleanUpTimeout = 0)
      val session = service.connect(_ => ())
      submit(service)

      session.dispose()
      service.disconnect()

      eventually(Timeout(Span(10, Seconds))) {
        queue.placesMoved.asInstanceOf[Subject[_]].hasObservers shouldBe false
      }
      queue.submit(WorkflowIdentity(-2L))(_ => ()).isDone shouldBe true
    }
  }

  it should "put its clean-up off while it has a run waiting in the queue or starting" in {
    // Clean-up would remove this service from the registry while its run is queued or starting,
    // and the run would then execute where no client can reach it. Checked through the service's
    // lifecycle manager, so the wiring is tested too.
    val full = new FullQueue
    val start = new Hold
    val service = new UnfinishedRunWorkflowService(12L, full.queue, onStart = () => start.here())
    service.lifeCycleManager.hasRunWaiting() shouldBe false

    submit(service)
    service.lifeCycleManager.hasRunWaiting() shouldBe true
    service.cancelQueuedExecution() shouldBe true
    service.lifeCycleManager.hasRunWaiting() shouldBe false

    submit(service)
    val starter = TestQueues.inThread(full.releaseHolder())
    start.awaitHeld()
    service.lifeCycleManager.hasRunWaiting() shouldBe true
    start.release()
    TestQueues.joinAll(starter)
    service.lifeCycleManager.hasRunWaiting() shouldBe false
  }

  it should "tell a connected session about a run that waits in the queue, and its kill" in {
    // Sent through `connect`: before the run starts, there is no execution to send its state.
    val service = new UnfinishedRunWorkflowService(16L, new FullQueue().queue)
    val events = ArrayBuffer.empty[TexeraWebSocketEvent]
    service.connect(events += _)
    submit(service)
    service.cancelQueuedExecution() shouldBe true

    states(events) shouldBe Seq("Queued #1", "Killed")
  }

  it should "tell a session each place its waiting run moves up to, and that it left the line" in {
    // The run moves up when a run ahead is cancelled and when one is dequeued to start.
    val full = new FullQueue
    val ahead = new UnfinishedRunWorkflowService(17L, full.queue)
    val next = new UnfinishedRunWorkflowService(18L, full.queue)
    val behind = new UnfinishedRunWorkflowService(19L, full.queue)
    val events = ArrayBuffer.empty[TexeraWebSocketEvent]
    behind.connect(events += _)
    Seq(ahead, next, behind).foreach(submit(_))

    ahead.cancelQueuedExecution() shouldBe true
    full.releaseHolder()
    behind.executionService.getValue shouldBe null
    states(events) shouldBe Seq("Queued #3", "Queued #2", "Queued #1")

    // Starts in the slot `next` frees, and every session gets Initializing.
    next.executionService.getValue.executionStateStore.metadataStore
      .updateState(_.withState(COMPLETED))
    full.runStarts()
    behind.executionService.getValue should not be null
    states(events) shouldBe Seq("Queued #3", "Queued #2", "Queued #1", "Initializing")
  }

  it should "send a place read before its run was killed ahead of the Killed" in {
    // A position read just before the kill (by a new session, or as the queue moves). Sent after
    // Killed, it would show the run as queued again, and nothing would correct it.
    val service = new UnfinishedRunWorkflowService(20L, new FullQueue().queue)
    val events = new ConcurrentLinkedQueue[TexeraWebSocketEvent]()
    service.connect(events.add(_))
    submit(service)
    val (opening, send) = holdPlaceInLine(service, events)

    val killer = TestQueues.inThreadUntilBlocked(service.cancelQueuedExecution())
    send.release()
    TestQueues.joinAll(opening, killer)
    states(events.asScala) shouldBe Seq("Queued #1", "Queued #1", "Killed")
  }

  it should "start a run that left the line only once a place read for it has been sent" in {
    // Sent after the run's first state, the position would show the running run as queued. The
    // `placesMoved` emission for the dequeue can arrive too late to rely on: here it is queued
    // behind the emission for another run's cancel.
    val full = new FullQueue
    val events = new ConcurrentLinkedQueue[TexeraWebSocketEvent]()
    val service = recordingStarts(21L, full, events)
    val behind = new UnfinishedRunWorkflowService(22L, full.queue)
    service.connect(events.add(_))
    Seq(service, behind).foreach(submit(_))
    val (opening, send) = holdPlaceInLine(service, events)

    val canceller = TestQueues.inThreadUntilBlocked(behind.cancelQueuedExecution())
    val starter = TestQueues.inThreadUntilBlocked(full.releaseHolder())
    send.release()
    TestQueues.joinAll(opening, canceller, starter)
    states(events.asScala) shouldBe Seq("Queued #1", "Queued #1", "Initializing", "Started")
  }

  it should "send a killed run's Killed before a newer run of its workflow that waited starts" in {
    // The newer run is queued behind the killed one, and a freed slot starts it on another thread
    // while Killed is still being sent. If it started first, it would show as killed.
    val full = new FullQueue
    val events = new ConcurrentLinkedQueue[TexeraWebSocketEvent]()
    val service = recordingStarts(23L, full, events)
    val deliver = new Hold
    service.connect { event =>
      if (event == WorkflowStateEvent("Killed")) deliver.here()
      events.add(event)
    }
    submit(service)
    val killer = TestQueues.inThread(service.cancelQueuedExecution())
    deliver.awaitHeld()

    val resubmitter = TestQueues.inThreadUntilBlocked(submit(service))
    val starter = TestQueues.inThreadUntilBlocked(full.releaseHolder())
    deliver.release()
    TestQueues.joinAll(killer, resubmitter, starter)
    states(events.asScala) shouldBe Seq("Queued #1", "Killed", "Initializing", "Started")
  }

  it should "send a killed run's Killed before a newer run of its workflow starts" in {
    // If the newer run started first, it would show as killed while running, and Run would
    // replace it.
    val full = new FullQueue
    val events = new ConcurrentLinkedQueue[TexeraWebSocketEvent]()
    val service = recordingStarts(24L, full, events)
    service.connect(events.add(_))
    val waiting = submit(service)
    // The run is still queued, so once it is killed a newer run takes the free slot at once.
    full.freeSlot()
    val (killer, tell) = holdKill(service, waiting)

    val resubmitter = TestQueues.inThreadUntilBlocked(submit(service))
    tell.release()
    TestQueues.joinAll(killer, resubmitter)
    states(events.asScala) shouldBe Seq("Queued #1", "Killed", "Initializing", "Started")
  }

  it should "send a killed run's Killed before the place of a newer run of its workflow" in {
    // If Killed were sent after that position, the newer queued run would show as killed.
    val full = new FullQueue
    val events = new ConcurrentLinkedQueue[TexeraWebSocketEvent]()
    val service = new UnfinishedRunWorkflowService(27L, full.queue)
    service.connect(events.add(_))
    val (killer, tell) = holdKill(service, submit(service))

    val resubmitter = TestQueues.inThreadUntilBlocked(submit(service))
    tell.release()
    TestQueues.joinAll(killer, resubmitter)
    // The second position is re-sent because the kill emitted `placesMoved`.
    states(events.asScala) shouldBe Seq("Queued #1", "Killed", "Queued #1", "Queued #1")
  }

  it should "send a run's failure to start before a newer run of its workflow starts" in {
    // If the error were sent after the newer run started, the running run would show as failed.
    val full = new FullQueue
    val events = new ConcurrentLinkedQueue[TexeraWebSocketEvent]()
    val starts = new AtomicInteger()
    val fail = new Hold
    val newerStarted = new Hold
    val service = new UnfinishedRunWorkflowService(
      25L,
      full.queue,
      onStart = () =>
        if (starts.getAndIncrement() == 0) {
          fail.here()
          throw new IllegalStateException("the picked warehouse is gone")
        } else {
          events.add(WorkflowStateEvent("Started"))
          newerStarted.release()
        }
    )
    service.connect(events.add(_))
    val first = submit(service)
    // Block the failed run's thread, as a slow one would, until the newer run has started.
    first.whenComplete((_: Unit, _: Throwable) => newerStarted.here())
    val starter = TestQueues.inThread(full.releaseHolder())
    fail.awaitHeld()

    val resubmitter = TestQueues.inThread(submit(service))
    TestQueues.awaitWaiting(resubmitter)
    fail.release()
    TestQueues.joinAll(starter, resubmitter)
    states(events.asScala) shouldBe Seq(
      "Queued #1",
      "Initializing",
      "Failed",
      "Initializing",
      "Started"
    )
  }

  it should "give the submitter its run's execution id before a newer run of its workflow starts" in {
    // The events of a run do not name it. Told only after the newer run's Initializing, the
    // submitter would take that run for its own.
    val events = new ConcurrentLinkedQueue[TexeraWebSocketEvent]()
    val tell = new Hold
    val service = new UnfinishedRunWorkflowService(28L, TestQueues.unlimited())
    service.connect(events.add(_))
    val starter = TestQueues.inThread(
      submit(
        service,
        onStarted = executionId => {
          tell.here()
          events.add(WorkflowStateEvent(s"Started ${executionId.id}"))
        }
      )
    )
    tell.awaitHeld()

    val resubmitter = TestQueues.inThread(submit(service))
    TestQueues.awaitWaiting(resubmitter)
    tell.release()
    TestQueues.joinAll(starter, resubmitter)
    val executionId = WorkflowContext.DEFAULT_EXECUTION_ID.id
    states(events.asScala) shouldBe Seq("Initializing", s"Started $executionId", "Initializing")
  }

  it should "keep a run going whose submitter is gone when it starts" in {
    val (queue, _) = TestQueues.singleSlot()
    val service = new UnfinishedRunWorkflowService(29L, queue)

    val started =
      submit(service, onStarted = _ => throw new IllegalStateException("the session is closed"))

    started.isCompletedExceptionally shouldBe false
    // The run still holds the only slot.
    queue.submit(WorkflowIdentity(-5L))(_ => ()).isDone shouldBe false
  }

  it should "tell a start that fails with a CancellationException as a failure, not a kill" in {
    val events = new ConcurrentLinkedQueue[TexeraWebSocketEvent]()
    val service = new UnfinishedRunWorkflowService(
      26L,
      TestQueues.unlimited(),
      onStart = () => throw new CancellationException("a lookup the start waited for was cancelled")
    )
    service.connect(events.add(_))
    submit(service)
    states(events.asScala) shouldBe Seq("Initializing", "Failed")
  }

  it should "refuse a bad request before it takes over the slot of its running run" in {
    // If the request replaced the running run and then failed validation, it would free the slot
    // while the run keeps going.
    val (queue, _) = TestQueues.singleSlot()
    val service = new UnfinishedRunWorkflowService(14L, queue)
    submit(service)

    val error = intercept[IllegalArgumentException] {
      submit(service, userOpt = None)
    }
    error.getMessage should include("user id")

    // The running run still holds the only slot.
    queue.submit(WorkflowIdentity(-4L))(_ => ()).isDone shouldBe false
  }

  it should "free its run's slot when the run is torn down before it finished" in {
    // A paused run with no session open is cleaned up without reaching a final state; a newer run
    // replaces a run the same way.
    val (queue, executor) = TestQueues.singleSlot()
    val service = new UnfinishedRunWorkflowService(13L, queue)
    submit(service)
    var nextStarted = false
    queue.submit(WorkflowIdentity(-3L))(_ => nextStarted = true)
    nextStarted shouldBe false

    // What both the workflow's clean-up and a replacing run do to the current run.
    service.unsubscribeAll()
    executor.runAll()

    nextStarted shouldBe true
  }

  it should "free its run's slot even when tearing the run down fails" in {
    var released = false
    val execution = newExecution(() => released = true)
    execution.addSubscription(Disposable.fromAction(() => throw new IllegalStateException("no")))

    an[IllegalStateException] should be thrownBy execution.unsubscribeAll()
    released shouldBe true
  }

  it should "start a run that waited in the trace context of whoever submitted it" in {
    val probe = ContextKey.named[String]("execution-queue-probe")
    var seen: Option[String] = None
    val full = new FullQueue
    val service = new UnfinishedRunWorkflowService(
      15L,
      full.queue,
      onStart = () => seen = Option(Context.current().get(probe))
    )
    val scope = Context.current().`with`(probe, "submitter").makeCurrent()
    try submit(service)
    finally scope.close()

    // Started from the queue on this thread, where the submitter's context is not current.
    full.releaseHolder()
    seen shouldBe Some("submitter")
  }

  it should "record the engine version as a JSON object" in {
    // Persisted as the execution's environment version, so the key is part of the stored format.
    new TestWorkflowService(7L).convertToJson("1.2.3") shouldBe """{"engine_version":"1.2.3"}"""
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

  "WorkflowService.mkWorkflowStateId" should "key the registry by workflow id alone" in {
    val stateId = WorkflowService.mkWorkflowStateId(WorkflowIdentity(42L))
    stateId should include("42")
    stateId shouldBe WorkflowService.mkWorkflowStateId(WorkflowIdentity(42L))
    stateId should not be WorkflowService.mkWorkflowStateId(WorkflowIdentity(43L))
  }
}
