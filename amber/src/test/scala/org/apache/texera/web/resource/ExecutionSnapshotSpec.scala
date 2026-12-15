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

package org.apache.texera.web.resource

import com.google.protobuf.timestamp.Timestamp
import io.dropwizard.jackson.Jackson
import org.apache.texera.amber.core.virtualidentity.{ExecutionIdentity, WorkflowIdentity}
import org.apache.texera.amber.core.workflow.{PortIdentity, WorkflowContext, WorkflowSettings}
import org.apache.texera.amber.core.workflowruntimestate.FatalErrorType.{
  COMPILATION_ERROR,
  EXECUTION_FAILURE
}
import org.apache.texera.amber.core.workflowruntimestate.WorkflowFatalError
import org.apache.texera.amber.engine.architecture.rpc.controlcommands.{
  ConsoleMessage,
  ConsoleMessageType
}
import org.apache.texera.amber.engine.architecture.rpc.controlreturns.WorkflowAggregatedState
import org.apache.texera.amber.engine.architecture.rpc.controlreturns.WorkflowAggregatedState._
import org.apache.texera.amber.engine.architecture.worker.statistics.{
  PortTupleMetricsMapping,
  TupleMetrics
}
import org.apache.texera.amber.engine.common.executionruntimestate.{
  ExecutionConsoleStore,
  OperatorConsole,
  OperatorMetrics,
  OperatorStatistics
}
import org.apache.texera.amber.operator.source.scan.csv.CSVScanSourceOpDesc
import org.apache.texera.amber.util.JSONUtils
import org.apache.texera.auth.SessionUser
import org.apache.texera.common.compiler.model.LogicalPlanPojo
import org.apache.texera.dao.MockTexeraDB
import org.apache.texera.dao.jooq.generated.Tables.{WORKFLOW_EXECUTIONS, WORKFLOW_VERSION}
import org.apache.texera.dao.jooq.generated.enums.{PrivilegeEnum, WorkflowComputingUnitTypeEnum}
import org.apache.texera.dao.jooq.generated.tables.daos.{
  UserDao,
  WorkflowComputingUnitDao,
  WorkflowDao,
  WorkflowOfUserDao,
  WorkflowUserAccessDao,
  WorkflowVersionDao
}
import org.apache.texera.dao.jooq.generated.tables.pojos.{
  User,
  Workflow,
  WorkflowComputingUnit,
  WorkflowOfUser,
  WorkflowUserAccess,
  WorkflowVersion
}
import org.apache.texera.web.model.websocket.request.WorkflowExecuteRequest
import org.apache.texera.web.resource.dashboard.user.workflow.WorkflowExecutionsResource
import org.apache.texera.web.service.{WorkflowExecutionService, WorkflowService}
import org.apache.texera.web.storage.ExecutionStateStore
import org.scalatest.BeforeAndAfterAll
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.net.URI
import java.sql.{Timestamp => SqlTimestamp}
import java.time.Instant
import javax.ws.rs.{ForbiddenException, NotFoundException, WebApplicationException}

/**
  * Tests for the read of a workflow's current or last execution on a computing unit.
  *
  * No engine runs here. The execution a computing unit holds is stood in for by a
  * `WorkflowExecutionService` with no coordinator and no client, the pattern
  * `SyncExecutionResourceSpec` uses, published on a real `WorkflowService`; its stores are filled
  * with what an engine would have reported. The `workflow_executions` rows are real rows in the
  * embedded database.
  */
class ExecutionSnapshotSpec
    extends AnyFlatSpec
    with Matchers
    with BeforeAndAfterAll
    with MockTexeraDB {

  /**
    * Repo-unique ids: `WorkflowService` keeps a JVM-wide map nothing in a test run empties, and
    * sbt runs amber's suites in one JVM.
    */
  private val ownerUid = 946401
  private val readerUid = 946402
  private val strangerUid = 946403

  /** Each case that publishes an in-memory execution owns one of these, so cases do not meet. */
  private val neverExecutedWid = 946410
  private val recordedWid = 946411
  private val liveWid = 946412
  private val otherUnitWid = 946413
  private val recoveringWid = 946414
  private val cappedWid = 946415
  private val publicWid = 946416
  private val noExecutionYetWid = 946417
  private val inFlightWid = 946418
  private val refusedWid = 946419
  private val replacedWid = 946430
  private val ownRequestWid = 946431
  private val finishedWid = 946432
  private val allWids = List(
    inFlightWid,
    refusedWid,
    replacedWid,
    ownRequestWid,
    finishedWid,
    neverExecutedWid,
    recordedWid,
    liveWid,
    otherUnitWid,
    recoveringWid,
    cappedWid,
    publicWid,
    noExecutionYetWid
  )

  private val cuid = 946420
  private val otherCuid = 946421

  private val resource = new SyncExecutionResource()

  override protected def beforeAll(): Unit = {
    initializeDBAndReplaceDSLContext()
    val cfg = getDSLContext.configuration()
    val now = new SqlTimestamp(System.currentTimeMillis())

    val userDao = new UserDao(cfg)
    List(ownerUid -> "ada", readerUid -> "grace", strangerUid -> "mallory").foreach {
      case (uid, name) =>
        val user = new User
        user.setUid(uid)
        user.setName(name)
        user.setEmail(s"$name@example.com")
        userDao.insert(user)
    }

    val workflowDao = new WorkflowDao(cfg)
    val versionDao = new WorkflowVersionDao(cfg)
    val ownerDao = new WorkflowOfUserDao(cfg)
    allWids.foreach { wid =>
      val workflow = new Workflow
      workflow.setWid(wid)
      workflow.setName(s"workflow-$wid")
      workflow.setContent("{}")
      workflow.setIsPublic(wid == publicWid)
      workflow.setCreationTime(now)
      workflow.setLastModifiedTime(now)
      workflowDao.insert(workflow)

      val version = new WorkflowVersion
      version.setWid(wid)
      version.setContent("{}")
      version.setCreationTime(now)
      versionDao.insert(version)

      ownerDao.insert(new WorkflowOfUser(Integer.valueOf(ownerUid), Integer.valueOf(wid)))
    }

    new WorkflowUserAccessDao(cfg).insert(
      new WorkflowUserAccess(
        Integer.valueOf(readerUid),
        Integer.valueOf(liveWid),
        PrivilegeEnum.READ
      )
    )

    val unitDao = new WorkflowComputingUnitDao(cfg)
    List(cuid, otherCuid).foreach { id =>
      val unit = new WorkflowComputingUnit
      unit.setCuid(id)
      unit.setUid(ownerUid)
      unit.setName(s"unit-$id")
      unit.setType(WorkflowComputingUnitTypeEnum.local)
      unit.setCreationTime(now)
      unitDao.insert(unit)
    }
  }

  override protected def afterAll(): Unit = closeConnectionPool()

  private def insertExecution(
      wid: Int,
      onCuid: Int,
      name: String,
      uid: Int = ownerUid,
      status: Short = 1,
      lastUpdate: Option[Long] = None
  ): Int = {
    val vid = getDSLContext
      .select(WORKFLOW_VERSION.VID)
      .from(WORKFLOW_VERSION)
      .where(WORKFLOW_VERSION.WID.eq(wid))
      .fetchOneInto(classOf[Integer])
    val row = getDSLContext
      .insertInto(WORKFLOW_EXECUTIONS)
      .set(WORKFLOW_EXECUTIONS.VID, vid)
      .set(WORKFLOW_EXECUTIONS.UID, Integer.valueOf(uid))
      .set(WORKFLOW_EXECUTIONS.CUID, Integer.valueOf(onCuid))
      .set(WORKFLOW_EXECUTIONS.NAME, name)
      .set(WORKFLOW_EXECUTIONS.STATUS, java.lang.Short.valueOf(status))
      .set(WORKFLOW_EXECUTIONS.ENVIRONMENT_VERSION, "test")
      .set(WORKFLOW_EXECUTIONS.STARTING_TIME, new SqlTimestamp(1700000000000L))
    lastUpdate
      .map(time => row.set(WORKFLOW_EXECUTIONS.LAST_UPDATE_TIME, new SqlTimestamp(time)))
      .getOrElse(row)
      .returning(WORKFLOW_EXECUTIONS.EID)
      .fetchOne()
      .getEid
  }

  /**
    * Publishes an execution the computing unit `onCuid` holds for the workflow, as if `eid` were
    * running there, and returns its stores to fill.
    */
  private def holdExecution(
      wid: Int,
      onCuid: Int,
      eid: Int,
      uid: Int = ownerUid,
      sessionUri: URI = canvasSession
  ): ExecutionStateStore = {
    val stores = new ExecutionStateStore()
    // Not through updateState's own state transition: that writes the execution row, and these
    // cases set the row themselves.
    stores.metadataStore.updateState(_.withExecutionId(ExecutionIdentity(eid.toLong)))
    val execution = new WorkflowExecutionService(
      null,
      new WorkflowContext(),
      null,
      WorkflowExecuteRequest(
        executionName = "test",
        engineVersion = "test",
        logicalPlan = LogicalPlanPojo(List.empty, List.empty, List.empty, List.empty),
        replayFromExecution = None,
        workflowSettings = WorkflowSettings(),
        emailNotificationEnabled = false,
        computingUnitId = onCuid,
        warehouseId = None
      ),
      stores,
      (_: Throwable) => (),
      Integer.valueOf(uid),
      None,
      sessionUri
    )
    WorkflowService
      .getOrCreate(WorkflowIdentity(wid.toLong), onCuid)
      .executionService
      .onNext(execution)
    stores
  }

  /** The session an execution started from the canvas carries: the browser's websocket. */
  private def canvasSession = new URI("ws://localhost:8085/wsapi/workflow-websocket")

  /** The session an execution started through the sync endpoint carries. */
  private def syncSession(wid: Int) = new URI(s"sync-execution://$wid")

  private def heldBy(wid: Int): WorkflowExecutionService =
    WorkflowService.get(WorkflowIdentity(wid.toLong)).get.executionService.getValue

  /** A request whose plan cannot compile: it gets as far as the engine and fails there. */
  private def runRequest(replaceRunningExecution: Boolean = false): SyncExecutionRequest = {
    val scan = new CSVScanSourceOpDesc()
    scan.setOperatorId("scan-op")
    SyncExecutionRequest(
      executionName = "agent-execution",
      logicalPlan = LogicalPlanPojo(List(scan), List.empty, List.empty, List.empty),
      workflowSettings = None,
      targetOperatorIds = List("scan-op"),
      timeoutSeconds = 5,
      maxOperatorResultCharLimit = 100000,
      maxOperatorResultCellCharLimit = 20000,
      replaceRunningExecution = replaceRunningExecution
    )
  }

  private def refusal(run: => Any): ExecutionSnapshot = {
    val refused = intercept[WebApplicationException](run)
    refused.getResponse.getStatus shouldBe 409
    refused.getResponse.getEntity.asInstanceOf[ExecutionSnapshot]
  }

  private def metrics(
      state: WorkflowAggregatedState,
      inputs: Seq[(Int, Long)],
      outputs: Seq[(Int, Long)]
  ): OperatorMetrics =
    OperatorMetrics(
      operatorState = state,
      operatorStatistics = OperatorStatistics(
        inputMetrics = inputs.map {
          case (port, count) => PortTupleMetricsMapping(PortIdentity(port), TupleMetrics(count, 0))
        },
        outputMetrics = outputs.map {
          case (port, count) => PortTupleMetricsMapping(PortIdentity(port), TupleMetrics(count, 0))
        }
      )
    )

  private def console(messages: (ConsoleMessageType, String, String)*): OperatorConsole =
    OperatorConsole(consoleMessages = messages.map {
      case (msgType, title, message) =>
        ConsoleMessage.defaultInstance.withMsgType(msgType).withTitle(title).withMessage(message)
    })

  private def sessionUser(uid: Int): SessionUser = {
    val user = new User
    user.setUid(uid)
    user.setEmail(s"user-$uid@example.com")
    new SessionUser(user)
  }

  "ExecutionSnapshotReader.read" should "find nothing for a workflow never executed on the unit" in {
    ExecutionSnapshotReader.read(neverExecutedWid, cuid) shouldBe None
  }

  it should "find nothing for a workflow that does not exist" in {
    ExecutionSnapshotReader.read(946499, cuid) shouldBe None
  }

  it should "read the newest execution's row once the unit no longer holds it" in {
    insertExecution(recordedWid, cuid, "older", status = 3)
    val newest = insertExecution(
      recordedWid,
      cuid,
      "newest",
      uid = readerUid,
      status = 4,
      lastUpdate = Some(1700000005000L)
    )
    // A later execution on another unit is not this unit's last execution.
    insertExecution(recordedWid, otherCuid, "elsewhere", status = 3)

    val snapshot = ExecutionSnapshotReader
      .read(recordedWid, cuid)
      .getOrElse(fail("expected the recorded execution"))

    snapshot shouldBe ExecutionSnapshot(
      executionId = newest.toLong,
      executionName = "newest",
      state = "Failed",
      inMemory = false,
      startedBy = ExecutionStarter(readerUid, "grace"),
      startTime = 1700000000000L,
      lastUpdateTime = Some(1700000005000L),
      operators = Map.empty,
      errors = List.empty
    )
  }

  it should "name every recorded status, and call an unknown one Unknown" in {
    val expected = List[(Short, String)](
      (0, "Initializing"),
      (1, "Running"),
      (2, "Paused"),
      (3, "Completed"),
      (4, "Failed"),
      (5, "Killed"),
      (-1, "Unknown")
    )
    expected.foreach {
      case (status, name) =>
        insertExecution(recordedWid, cuid, s"status-$status", status = status)
        ExecutionSnapshotReader.read(recordedWid, cuid).map(_.state) shouldBe Some(name)
    }
  }

  it should "read the state, operators and errors of the execution the unit holds" in {
    val eid = insertExecution(liveWid, cuid, "user-run", uid = readerUid)
    val stores = holdExecution(liveWid, cuid, eid)
    stores.metadataStore.updateState(
      _.withState(RUNNING).withFatalErrors(
        Seq(
          WorkflowFatalError(
            EXECUTION_FAILURE,
            Timestamp(Instant.ofEpochSecond(1700000001L)),
            "worker lost",
            "a long stack trace",
            "join",
            "worker-1"
          ),
          WorkflowFatalError(
            COMPILATION_ERROR,
            Timestamp(Instant.ofEpochSecond(1700000002L)),
            "no file selected",
            "",
            "unknown operator",
            ""
          )
        )
      )
    )
    stores.statsStore.updateState(
      _.withOperatorInfo(
        Map(
          "scan" -> metrics(COMPLETED, inputs = Seq.empty, outputs = Seq(0 -> 5000L)),
          // Two input ports and two output ports: the counts are summed across ports.
          "join" -> metrics(
            RUNNING,
            inputs = Seq(0 -> 5000L, 1 -> 20L),
            outputs = Seq(0 -> 7L, 1 -> 3L)
          )
        )
      )
    )
    stores.consoleStore.updateState(_ =>
      ExecutionConsoleStore(
        Map(
          "join" -> console(
            (ConsoleMessageType.PRINT, "progress", "50%"),
            // Python: the whole error is in the message.
            (ConsoleMessageType.ERROR, "ValueError", "Traceback ...\nValueError: bad row"),
            // Scala: the error is in the title, and the message is shorter here.
            (ConsoleMessageType.ERROR, "java.lang.IllegalStateException: boom", "at X")
          ),
          // Logged an error before reporting any statistics.
          "udf" -> console((ConsoleMessageType.ERROR, "SyntaxError: invalid syntax", "")),
          // Printed only: not an operator the stats did not already list.
          "quiet" -> console((ConsoleMessageType.PRINT, "hello", ""))
        )
      )
    )

    val snapshot =
      ExecutionSnapshotReader.read(liveWid, cuid).getOrElse(fail("expected the held execution"))

    snapshot.executionId shouldBe eid.toLong
    snapshot.executionName shouldBe "user-run"
    snapshot.state shouldBe "Running"
    snapshot.inMemory shouldBe true
    snapshot.startedBy shouldBe ExecutionStarter(readerUid, "grace")
    snapshot.operators shouldBe Map(
      "scan" -> OperatorExecutionSnapshot("Completed", 0L, 5000L, List.empty),
      "join" -> OperatorExecutionSnapshot(
        "Running",
        5020L,
        10L,
        List("Traceback ...\nValueError: bad row", "java.lang.IllegalStateException: boom")
      ),
      "udf" -> OperatorExecutionSnapshot("Unknown", 0L, 0L, List("SyntaxError: invalid syntax"))
    )
    snapshot.errors shouldBe List(
      ExecutionErrorSnapshot("EXECUTION_FAILURE", "worker lost", "join"),
      ExecutionErrorSnapshot("COMPILATION_ERROR", "no file selected", "unknown operator")
    )
  }

  it should "read the held execution rather than a newer row it has not caught up with" in {
    // The engine's stores are what the canvas shows; the row's status lags them.
    val eid = insertExecution(liveWid, cuid, "second-run", status = 1)
    val stores = holdExecution(liveWid, cuid, eid)
    stores.metadataStore.updateState(_.withState(PAUSED))

    val snapshot = ExecutionSnapshotReader.read(liveWid, cuid).get
    snapshot.executionId shouldBe eid.toLong
    snapshot.state shouldBe "Paused"
    snapshot.operators shouldBe Map.empty
    snapshot.errors shouldBe List.empty
  }

  it should "not take an execution held for another unit as this unit's" in {
    val here = insertExecution(otherUnitWid, cuid, "here", status = 3)
    val elsewhere = insertExecution(otherUnitWid, otherCuid, "elsewhere", status = 1)
    holdExecution(otherUnitWid, otherCuid, elsewhere).metadataStore.updateState(
      _.withState(RUNNING)
    )

    val onThisUnit = ExecutionSnapshotReader.read(otherUnitWid, cuid).get
    onThisUnit.executionId shouldBe here.toLong
    onThisUnit.inMemory shouldBe false
    onThisUnit.state shouldBe "Completed"

    val onTheOther = ExecutionSnapshotReader.read(otherUnitWid, otherCuid).get
    onTheOther.executionId shouldBe elsewhere.toLong
    onTheOther.inMemory shouldBe true
  }

  it should "report a recovering execution as the canvas does" in {
    val eid = insertExecution(recoveringWid, cuid, "recovering")
    val stores = holdExecution(recoveringWid, cuid, eid)

    stores.metadataStore.updateState(_.withState(RUNNING).withIsRecovering(true))
    ExecutionSnapshotReader.read(recoveringWid, cuid).get.state shouldBe "Recovering"

    stores.metadataStore.updateState(_.withState(COMPLETED))
    ExecutionSnapshotReader.read(recoveringWid, cuid).get.state shouldBe "Completed"
  }

  it should "keep the newest console errors and both ends of an oversized one" in {
    val eid = insertExecution(cappedWid, cuid, "noisy")
    val stores = holdExecution(cappedWid, cuid, eid)
    val limit = ExecutionSnapshotReader.MaxErrorChars
    val oversized = "A" * limit + "MIDDLE" + "Z" * limit
    val errors = (1 to ExecutionSnapshotReader.MaxConsoleErrorsPerOperator + 2).map(i =>
      (ConsoleMessageType.ERROR, s"error $i", "")
    ) :+ ((ConsoleMessageType.ERROR, "long", oversized))
    stores.consoleStore.updateState(_ => ExecutionConsoleStore(Map("udf" -> console(errors: _*))))
    stores.metadataStore.updateState(
      _.withFatalErrors(
        Seq(WorkflowFatalError(EXECUTION_FAILURE, Timestamp(Instant.EPOCH), oversized, "", "", ""))
      )
    )

    val snapshot = ExecutionSnapshotReader.read(cappedWid, cuid).get
    val kept = snapshot.operators("udf").consoleErrors
    kept should have size ExecutionSnapshotReader.MaxConsoleErrorsPerOperator
    // The three oldest of the thirteen are dropped.
    kept.head shouldBe "error 4"
    val truncated = kept.last
    truncated.length should be <= limit
    truncated should startWith("AAAA")
    truncated should endWith("ZZZZ")
    truncated should include("...[truncated]...")
    truncated should not include "MIDDLE"
    snapshot.errors.map(_.message) shouldBe List(truncated)

    // Exactly at the limit is left alone.
    stores.consoleStore.updateState(_ =>
      ExecutionConsoleStore(Map("udf" -> console((ConsoleMessageType.ERROR, "B" * limit, ""))))
    )
    ExecutionSnapshotReader.read(cappedWid, cuid).get.operators("udf").consoleErrors shouldBe
      List("B" * limit)
  }

  it should "fall back to the row when the unit holds the workflow but no execution yet" in {
    val eid = insertExecution(noExecutionYetWid, cuid, "earlier", status = 3)
    // A canvas is open on the workflow: the service exists, and nothing has run in it.
    WorkflowService.getOrCreate(WorkflowIdentity(noExecutionYetWid.toLong), cuid)

    val snapshot = ExecutionSnapshotReader.read(noExecutionYetWid, cuid).get
    snapshot.executionId shouldBe eid.toLong
    snapshot.inMemory shouldBe false
  }

  it should "not create workflow state by reading" in {
    ExecutionSnapshotReader.read(neverExecutedWid, cuid)
    WorkflowService.get(WorkflowIdentity(neverExecutedWid.toLong)) shouldBe None
  }

  "getExecution" should "return the execution to the workflow's owner" in {
    val snapshot = resource.getExecution(liveWid, cuid, sessionUser(ownerUid))
    snapshot.inMemory shouldBe true
    snapshot.executionName shouldBe "second-run"
  }

  it should "return it to a user with read access, whoever started it" in {
    resource.getExecution(liveWid, cuid, sessionUser(readerUid)).executionName shouldBe "second-run"
  }

  it should "refuse a user without access to the workflow" in {
    a[ForbiddenException] should be thrownBy
      resource.getExecution(liveWid, cuid, sessionUser(strangerUid))
  }

  it should "refuse a workflow that does not exist, rather than reveal that" in {
    a[ForbiddenException] should be thrownBy
      resource.getExecution(946499, cuid, sessionUser(ownerUid))
  }

  it should "let anyone read the execution of a public workflow" in {
    insertExecution(publicWid, cuid, "public-run", status = 3)
    resource.getExecution(publicWid, cuid, sessionUser(strangerUid)).executionName shouldBe
      "public-run"
  }

  it should "answer not found for a workflow never executed on the unit" in {
    a[NotFoundException] should be thrownBy
      resource.getExecution(neverExecutedWid, cuid, sessionUser(ownerUid))
    a[NotFoundException] should be thrownBy
      resource.getExecution(liveWid, otherCuid, sessionUser(ownerUid))
  }

  "An ExecutionSnapshot" should "reach the caller as the JSON the agent service reads" in {
    // The mapper the computing unit answers with: Dropwizard's, plus the workflow modules.
    val mapper = JSONUtils.registerWorkflowModules(Jackson.newObjectMapper())
    val snapshot = ExecutionSnapshot(
      executionId = 12L,
      executionName = "Untitled Execution",
      state = "Failed",
      inMemory = true,
      startedBy = ExecutionStarter(7, "grace"),
      startTime = 1700000000000L,
      lastUpdateTime = None,
      operators =
        Map("udf" -> OperatorExecutionSnapshot("Failed", 5000L, 0L, List("ValueError: bad row"))),
      errors = List(ExecutionErrorSnapshot("EXECUTION_FAILURE", "worker lost", "udf"))
    )

    mapper.readTree(mapper.writeValueAsString(snapshot)) shouldBe mapper.readTree(
      """{
        |  "executionId": 12,
        |  "executionName": "Untitled Execution",
        |  "state": "Failed",
        |  "inMemory": true,
        |  "startedBy": { "uid": 7, "name": "grace" },
        |  "startTime": 1700000000000,
        |  "lastUpdateTime": null,
        |  "operators": {
        |    "udf": {
        |      "state": "Failed",
        |      "inputTuples": 5000,
        |      "outputTuples": 0,
        |      "consoleErrors": ["ValueError: bad row"]
        |    }
        |  },
        |  "errors": [{ "type": "EXECUTION_FAILURE", "message": "worker lost", "operatorId": "udf" }]
        |}""".stripMargin
    )

    mapper
      .readTree(mapper.writeValueAsString(snapshot.copy(lastUpdateTime = Some(1700000005000L))))
      .get("lastUpdateTime")
      .asLong() shouldBe 1700000005000L
  }

  "ExecutionSnapshotReader.readInFlight" should "find nothing while no execution is held" in {
    ExecutionSnapshotReader.readInFlight(neverExecutedWid) shouldBe None
    // A canvas is open on the workflow and nothing has run in it.
    ExecutionSnapshotReader.readInFlight(noExecutionYetWid) shouldBe None
  }

  it should "find the held execution until it reaches a state it no longer leaves" in {
    val eid = insertExecution(inFlightWid, otherCuid, "user-run", uid = readerUid)
    val stores = holdExecution(inFlightWid, otherCuid, eid, uid = readerUid)

    // Held on another unit than a caller might name: this process keeps one per workflow.
    List(UNINITIALIZED, READY, RUNNING, PAUSING, PAUSED, RESUMING).foreach { state =>
      stores.metadataStore.updateState(_.withState(state))
      val held = ExecutionSnapshotReader
        .readInFlight(inFlightWid)
        .getOrElse(fail(s"expected the execution to count as going while $state"))
      held.execution shouldBe heldBy(inFlightWid)
      held.snapshot.executionId shouldBe eid.toLong
      held.snapshot.startedBy shouldBe ExecutionStarter(readerUid, "grace")
      held.snapshot.inMemory shouldBe true
    }

    List(COMPLETED, FAILED, KILLED, TERMINATED).foreach { state =>
      stores.metadataStore.updateState(_.withState(state))
      ExecutionSnapshotReader.readInFlight(inFlightWid) shouldBe None
    }
  }

  "executeWorkflowSync" should "refuse to end an execution another user started" in {
    val eid = insertExecution(refusedWid, cuid, "user-run", uid = readerUid)
    val stores = holdExecution(refusedWid, cuid, eid, uid = readerUid)
    stores.metadataStore.updateState(_.withState(RUNNING))
    val held = heldBy(refusedWid)

    val running = refusal(
      resource.executeWorkflowSync(refusedWid.toLong, cuid, runRequest(), sessionUser(ownerUid))
    )

    running.executionId shouldBe eid.toLong
    running.executionName shouldBe "user-run"
    running.state shouldBe "Running"
    running.startedBy shouldBe ExecutionStarter(readerUid, "grace")
    // Nothing was touched: the same execution is held, still running.
    heldBy(refusedWid) shouldBe held
    stores.metadataStore.getState.state shouldBe RUNNING
    WorkflowExecutionsResource
      .getLatestExecutionID(refusedWid, cuid)
      .map(_.intValue()) shouldBe Some(eid)
  }

  it should "refuse to end the caller's own execution started from the canvas" in {
    // Still held from the case above; now it is the caller's own, from the canvas.
    val eid = insertExecution(refusedWid, cuid, "my-canvas-run", uid = ownerUid)
    holdExecution(refusedWid, cuid, eid, uid = ownerUid).metadataStore
      .updateState(_.withState(PAUSED))

    val running = refusal(
      resource.executeWorkflowSync(refusedWid.toLong, cuid, runRequest(), sessionUser(ownerUid))
    )
    running.executionName shouldBe "my-canvas-run"
    running.state shouldBe "Paused"
    running.startedBy shouldBe ExecutionStarter(ownerUid, "ada")
  }

  it should "refuse to end an execution another user's agent started" in {
    val eid = insertExecution(refusedWid, cuid, "agent-execution", uid = readerUid)
    holdExecution(
      refusedWid,
      cuid,
      eid,
      uid = readerUid,
      sessionUri = syncSession(refusedWid)
    ).metadataStore
      .updateState(_.withState(RUNNING))

    refusal(
      resource.executeWorkflowSync(refusedWid.toLong, cuid, runRequest(), sessionUser(ownerUid))
    ).startedBy shouldBe ExecutionStarter(readerUid, "grace")
  }

  it should "refuse an execution held on another unit, which the request would end as well" in {
    refusal(
      resource.executeWorkflowSync(
        refusedWid.toLong,
        otherCuid,
        runRequest(),
        sessionUser(ownerUid)
      )
    ).executionName shouldBe "agent-execution"
  }

  it should "end the execution when the request says to replace it" in {
    val eid = insertExecution(replacedWid, cuid, "user-run", uid = readerUid)
    holdExecution(replacedWid, cuid, eid, uid = readerUid).metadataStore
      .updateState(_.withState(RUNNING))
    val held = heldBy(replacedWid)

    val result = resource.executeWorkflowSync(
      replacedWid.toLong,
      cuid,
      runRequest(replaceRunningExecution = true),
      sessionUser(ownerUid)
    )

    // The request went through to the engine, which rejects the plan: a result, not a refusal.
    result.state shouldBe "Failed"
    heldBy(replacedWid) should not be held
    heldBy(replacedWid).uid shouldBe ownerUid
    WorkflowExecutionsResource
      .getLatestExecutionID(replacedWid, cuid)
      .get
      .intValue() should be > eid
  }

  it should "replace the caller's own earlier request without being told to" in {
    // A request the agent stopped waiting for keeps going on the unit until its own timeout.
    val eid = insertExecution(ownRequestWid, cuid, "agent-execution", uid = ownerUid)
    holdExecution(
      ownRequestWid,
      cuid,
      eid,
      uid = ownerUid,
      sessionUri = syncSession(ownRequestWid)
    ).metadataStore
      .updateState(_.withState(RUNNING))
    val held = heldBy(ownRequestWid)

    val result =
      resource.executeWorkflowSync(ownRequestWid.toLong, cuid, runRequest(), sessionUser(ownerUid))

    result.state shouldBe "Failed"
    heldBy(ownRequestWid) should not be held
  }

  it should "start over an execution that has finished, whoever started it" in {
    val eid = insertExecution(finishedWid, cuid, "user-run", uid = readerUid, status = 3)
    holdExecution(finishedWid, cuid, eid, uid = readerUid).metadataStore
      .updateState(_.withState(COMPLETED))
    val held = heldBy(finishedWid)

    val result =
      resource.executeWorkflowSync(finishedWid.toLong, cuid, runRequest(), sessionUser(ownerUid))

    result.state shouldBe "Failed"
    heldBy(finishedWid) should not be held
  }

  "A SyncExecutionRequest" should "not ask to replace a running execution unless it says so" in {
    val mapper = JSONUtils.registerWorkflowModules(Jackson.newObjectMapper())
    def request(extra: String): SyncExecutionRequest =
      mapper.readValue(
        s"""{
           |  "executionName": "agent-execution",
           |  "logicalPlan": { "operators": [], "links": [], "opsToViewResult": [], "opsToReuseResult": [] },
           |  "targetOperatorIds": [],
           |  "timeoutSeconds": 5,
           |  "maxOperatorResultCharLimit": 100,
           |  "maxOperatorResultCellCharLimit": 10
           |  $extra
           |}""".stripMargin,
        classOf[SyncExecutionRequest]
      )

    // What every caller sent before the field existed.
    request("").replaceRunningExecution shouldBe false
    request(""", "replaceRunningExecution": false""").replaceRunningExecution shouldBe false
    request(""", "replaceRunningExecution": true""").replaceRunningExecution shouldBe true
  }
}
