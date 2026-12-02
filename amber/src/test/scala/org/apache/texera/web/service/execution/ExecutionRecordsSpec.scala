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

package org.apache.texera.web.service.execution

import org.apache.texera.amber.core.executor.OpExecInitInfo
import org.apache.texera.amber.core.storage.VFSResourceType._
import org.apache.texera.amber.core.storage.{ExecutionTable, VFSURIFactory}
import org.apache.texera.amber.core.virtualidentity.{
  ExecutionIdentity,
  OperatorIdentity,
  PhysicalOpIdentity,
  WorkflowIdentity
}
import org.apache.texera.amber.core.workflow.OutputPort.OutputMode
import org.apache.texera.amber.core.workflow._
import org.apache.texera.amber.engine.architecture.rpc.controlreturns.WorkflowAggregatedState
import org.apache.texera.amber.engine.architecture.rpc.controlreturns.WorkflowAggregatedState._
import org.apache.texera.amber.engine.common.Utils.maptoStatusCode
import org.apache.texera.amber.util.serde.GlobalPortIdentitySerde.SerdeOps
import org.apache.texera.dao.DatabaseFlatSpec
import org.apache.texera.dao.jooq.generated.Tables._
import org.apache.texera.dao.jooq.generated.enums.OutputModeEnum
import org.apache.texera.web.ExecutionDatabaseTestSupport
import org.jooq.exception.DataAccessException

import java.net.URI
import scala.jdk.CollectionConverters._

class ExecutionRecordsSpec extends DatabaseFlatSpec with ExecutionDatabaseTestSupport {

  private val uid = 98322
  private val wid = WorkflowIdentity(98322)
  private val otherWid = 98323
  private var eid: ExecutionIdentity = _
  private var otherEid: ExecutionIdentity = _

  override protected def cleanup(): Unit = {
    getDSLContext.deleteFrom(WORKFLOW).where(WORKFLOW.WID.in(wid.id.toInt, otherWid)).execute()
    getDSLContext.deleteFrom(USER).where(USER.UID.eq(uid)).execute()
  }

  override protected def onBeforeEach(): Unit = {
    insertUser(uid, "execution_records_user", "execution.records@example.com")
    insertWorkflow(wid.id.toInt, "execution_records_workflow")
    val vid = insertWorkflowVersion(wid.id.toInt).getVid
    eid = ExecutionIdentity(insertWorkflowExecution(vid, uid).getEid.longValue)
    otherEid = ExecutionIdentity(insertWorkflowExecution(vid, uid).getEid.longValue)
  }

  private def portOf(operator: String, port: Int = 0): GlobalPortIdentity =
    GlobalPortIdentity(
      PhysicalOpIdentity(OperatorIdentity(operator), "main"),
      PortIdentity(port),
      input = false
    )

  private def resultUriOf(port: GlobalPortIdentity, warehouse: Option[String] = None): URI =
    VFSURIFactory.resultURI(VFSURIFactory.createPortBaseURI(wid, eid, port, warehouse))

  private def operator(id: String, ports: (Int, OutputMode)*): PhysicalOp =
    PhysicalOp
      .oneToOnePhysicalOp(
        PhysicalOpIdentity(OperatorIdentity(id), "main"),
        wid,
        eid,
        OpExecInitInfo.Empty
      )
      .withOutputPorts(ports.toList.map {
        case (port, mode) => OutputPort(PortIdentity(port), mode = mode)
      })

  private def planWith(
      operators: Set[PhysicalOp],
      kept: Set[GlobalPortIdentity],
      warehouse: Option[String] = None
  ): ExecutionPlan = {
    val settings = WorkflowSettings(outputPortsNeedingStorage = kept)
    ExecutionPlan(
      new WorkflowContext(wid, eid, settings, warehouse = warehouse),
      PhysicalPlan(operators, Set.empty)
    )
  }

  /** The result rows of an execution: port, URI, mode, size and row count. */
  private def resultsOf(eid: ExecutionIdentity) =
    getDSLContext
      .selectFrom(OPERATOR_PORT_EXECUTIONS)
      .where(OPERATOR_PORT_EXECUTIONS.WORKFLOW_EXECUTION_ID.eq(eid.id.toInt))
      .fetch()
      .asScala
      .map(row =>
        (
          row.getGlobalPortId,
          row.getResultUri,
          Option(row.getOutputMode),
          Option(row.getResultSize).map(_.longValue),
          Option(row.getResultCount).map(_.longValue)
        )
      )
      .toSet

  private def consolesOf(eid: ExecutionIdentity): Set[(String, String, Long)] =
    getDSLContext
      .selectFrom(OPERATOR_EXECUTIONS)
      .where(OPERATOR_EXECUTIONS.WORKFLOW_EXECUTION_ID.eq(eid.id.toInt))
      .fetch()
      .asScala
      .map(row =>
        (row.getOperatorId, row.getConsoleMessagesUri, row.getConsoleMessagesSize.longValue)
      )
      .toSet

  private def statisticsOf(eid: ExecutionIdentity): (String, Option[Long]) = {
    val row = workflowExecutionsDao.fetchOneByEid(eid.id.toInt)
    (row.getRuntimeStatsUri, Option(row.getRuntimeStatsSize).map(_.longValue))
  }

  "The planned results of an execution" should "be those that its workflow keeps" in {
    val (filter, split) = (portOf("filter"), portOf("split", port = 1))
    val chart = portOf("chart")
    ExecutionRecords.recordPlannedResults(
      planWith(
        Set(
          operator("scan", 0 -> OutputMode.SET_SNAPSHOT),
          operator("filter", 0 -> OutputMode.SET_SNAPSHOT),
          operator("split", 0 -> OutputMode.SET_SNAPSHOT, 1 -> OutputMode.SET_DELTA),
          operator("chart", 0 -> OutputMode.SINGLE_SNAPSHOT)
        ),
        kept = Set(filter, split, chart),
        warehouse = Some("user-1")
      )
    )

    def planned(port: GlobalPortIdentity, mode: OutputModeEnum) =
      (
        port.serializeAsString,
        resultUriOf(port, Some("user-1")).toString,
        Some(mode),
        Some(0L),
        None
      )
    resultsOf(eid) shouldBe Set(
      planned(filter, OutputModeEnum.SET_SNAPSHOT),
      planned(split, OutputModeEnum.SET_DELTA),
      planned(chart, OutputModeEnum.SINGLE_SNAPSHOT)
    )
    resultsOf(otherEid) shouldBe empty
    statisticsOf(eid)._1 shouldBe null
  }

  "An execution that has started" should "have the location of its statistics" in {
    ExecutionRecords.recordStart(new WorkflowContext(wid, eid, warehouse = Some("user-1")))
    statisticsOf(eid)._1 shouldBe s"vfs:///wh/user-1/wid/${wid.id}/eid/${eid.id}/runtimestatistics"
    statisticsOf(otherEid)._1 shouldBe null
  }

  "An output mode" should "be stored by its name" in {
    // Walks the proto's values, so a new mode missing from the match fails here, not at runtime.
    OutputMode.values.foreach { mode =>
      ExecutionRecords.toOutputModeEnum(mode).getLiteral shouldBe mode.name
    }
    an[IllegalArgumentException] should be thrownBy
      ExecutionRecords.toOutputModeEnum(OutputMode.Unrecognized(99))
  }

  "The tables of an execution" should "be recorded with what they hold, each time they are looked at" in {
    // Sizes above 2 GiB have to survive (#6978).
    val threeGiB = 3L * 1024 * 1024 * 1024
    val (filter, scan) = (portOf("filter"), portOf("scan"))
    val statistics = VFSURIFactory.createRuntimeStatisticsURI(wid, eid)
    val console = VFSURIFactory.createConsoleMessagesURI(wid, eid, OperatorIdentity("udf"))
    ExecutionRecords.recordPlannedResults(
      planWith(Set(operator("filter", 0 -> OutputMode.SET_DELTA)), kept = Set(filter))
    )

    def look(bytes: Long, rows: Long): Unit =
      ExecutionRecords.recordTables(
        eid,
        Seq(
          ExecutionTable(RESULT, filter.serializeAsString, resultUriOf(filter), rows, bytes),
          // One that the engine stores for itself, so the plan does not tell it.
          ExecutionTable(
            RESULT,
            scan.serializeAsString,
            resultUriOf(scan),
            rows + 1,
            bytes + 1,
            Some(OutputMode.SET_SNAPSHOT)
          ),
          ExecutionTable(CONSOLE_MESSAGES, "udf", console, rows, bytes + 2),
          ExecutionTable(RUNTIME_STATISTICS, "", statistics, rows, bytes + 3)
        )
      )

    Seq((100L, 1L), (threeGiB, 5000000000L)).foreach {
      case (bytes, rows) =>
        look(bytes, rows)
        resultsOf(eid) shouldBe Set(
          (
            filter.serializeAsString,
            resultUriOf(filter).toString,
            Some(OutputModeEnum.SET_DELTA),
            Some(bytes),
            Some(rows)
          ),
          (
            scan.serializeAsString,
            resultUriOf(scan).toString,
            Some(OutputModeEnum.SET_SNAPSHOT),
            Some(bytes + 1),
            Some(rows + 1)
          )
        )
        consolesOf(eid) shouldBe Set(("udf", console.toString, bytes + 2))
        statisticsOf(eid) shouldBe ((statistics.toString, Some(bytes + 3)))
    }
    resultsOf(otherEid) shouldBe empty
    consolesOf(otherEid) shouldBe empty
    statisticsOf(otherEid)._1 shouldBe null
  }

  private def setStatus(executionId: ExecutionIdentity, status: WorkflowAggregatedState): Unit = {
    val row = workflowExecutionsDao.fetchOneByEid(executionId.id.toInt)
    row.setStatus(maptoStatusCode(status).toShort)
    workflowExecutionsDao.update(row)
  }

  private def resultTable(operator: String, rows: Long): ExecutionTable =
    ExecutionTable(
      RESULT,
      portOf(operator).serializeAsString,
      resultUriOf(portOf(operator)),
      rows,
      bytes = rows * 10
    )

  "The executions that were replaced" should "be those of a workflow on a unit before the last one that has started" in {
    val unit: Int = insertComputingUnit(uid, "unit").getCuid
    val otherUnit: Int = insertComputingUnit(uid, "other unit").getCuid
    insertWorkflow(otherWid, "other workflow")
    val vid: Int = insertWorkflowVersion(wid.id.toInt).getVid
    // A later version is still the same workflow.
    val laterVid: Int = insertWorkflowVersion(wid.id.toInt).getVid
    val otherVid: Int = insertWorkflowVersion(otherWid).getVid

    def execution(
        status: WorkflowAggregatedState = COMPLETED,
        vid: Int = vid,
        cuid: Option[Int] = Some(unit),
        hasStarted: Boolean = true,
        records: ExecutionIdentity => Unit = recordResult
    ): ExecutionIdentity = {
      val row = insertWorkflowExecution(
        vid,
        uid,
        cuidOpt = cuid,
        status = maptoStatusCode(status)
      )
      val executionId = ExecutionIdentity(row.getEid.longValue)
      records(executionId)
      if (hasStarted) {
        val statistics = VFSURIFactory.createRuntimeStatisticsURI(wid, executionId)
        ExecutionRecords
          .recordTables(executionId, Seq(ExecutionTable(RUNTIME_STATISTICS, "", statistics, 1, 1)))
      }
      executionId
    }
    def recordResult(executionId: ExecutionIdentity): Unit =
      ExecutionRecords.recordTables(executionId, Seq(resultTable("op", 1)))
    def recordConsole(executionId: ExecutionIdentity): Unit =
      ExecutionRecords.recordTables(
        executionId,
        Seq(ExecutionTable(CONSOLE_MESSAGES, "udf", URI.create("vfs:///console"), 1, 1))
      )
    def replaced: List[ExecutionIdentity] = ExecutionRecords.replaced(wid, unit)

    val first = execution(COMPLETED)
    replaced shouldBe empty
    val before = Seq(
      first,
      execution(FAILED, laterVid),
      execution(KILLED, records = recordConsole)
    )
    val running = execution(RUNNING)
    execution(records = _ => ())
    execution(cuid = Some(otherUnit))
    execution(cuid = None)
    execution(vid = otherVid)
    execution(RUNNING)
    // These have not started, so they have not replaced anything.
    execution(READY, hasStarted = false)
    execution(FAILED, hasStarted = false)
    replaced should contain theSameElementsAs before

    // It does not matter who ends first.
    setStatus(running, KILLED)
    replaced should contain theSameElementsAs before :+ running
  }

  "An execution that was deleted" should "get no records of its tables" in {
    workflowExecutionsDao.deleteById(eid.id.toInt)
    val console = VFSURIFactory.createConsoleMessagesURI(wid, eid, OperatorIdentity("udf"))

    a[DataAccessException] should be thrownBy
      ExecutionRecords
        .recordTables(eid, Seq(ExecutionTable(CONSOLE_MESSAGES, "udf", console, 1, 1)))
    consolesOf(eid) shouldBe empty
  }
}
