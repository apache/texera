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

import org.apache.texera.amber.core.storage.{ExecutionTable, VFSResourceType, VFSURIFactory}
import org.apache.texera.amber.core.virtualidentity.{ExecutionIdentity, WorkflowIdentity}
import org.apache.texera.amber.core.workflow.OutputPort.OutputMode
import org.apache.texera.amber.core.workflow.{ExecutionPlan, TerminalWorkflowExecutionStatus}
import org.apache.texera.amber.util.serde.GlobalPortIdentitySerde.SerdeOps
import org.apache.texera.dao.SqlServer
import org.apache.texera.dao.SqlServer.withTransaction
import org.apache.texera.dao.jooq.generated.Tables.{
  OPERATOR_EXECUTIONS,
  OPERATOR_PORT_EXECUTIONS,
  USER,
  USER_WAREHOUSE,
  WORKFLOW_EXECUTIONS,
  WORKFLOW_VERSION
}
import org.apache.texera.dao.jooq.generated.enums.OutputModeEnum
import org.apache.texera.web.resource.dashboard.user.workflow.WorkflowExecutionsResource
import org.jooq.impl.DSL
import org.jooq.{Condition, DSLContext, Field, Table}

import java.net.URI
import java.sql.Timestamp
import scala.jdk.CollectionConverters._

/**
  * How a user is told about the status of an execution.
  *
  * @param linkBase where the user works with Texera.
  */
private[execution] final case class StatusEmail(address: String, linkBase: URI)

/**
  * An execution as the database has it.
  *
  * @param computingUnitId None for an execution from before that was recorded.
  * @param warehouse       the warehouse it writes into; None for the shared one.
  * @param status          its status, as a code of `Utils.maptoStatusCode`.
  * @param updatedAtMs     since when it has this status; None if it has the one that it was created
  *                        with.
  * @param email           None if the user did not ask for e-mails.
  */
private[execution] final case class ExecutionRecord(
    executionId: ExecutionIdentity,
    workflowId: WorkflowIdentity,
    computingUnitId: Option[Int],
    warehouse: Option[String],
    status: Short,
    startedAtMs: Long,
    updatedAtMs: Option[Long],
    email: Option[StatusEmail]
) {
  val logUri: URI = VFSURIFactory.createExecutionLogURI(workflowId, executionId, warehouse)

  def hasFailed: Boolean = status == ExecutionRecords.Failed
}

/** Reads and changes what the database has of executions that are created already. */
private[execution] object ExecutionRecords {

  val Failed: Short = TerminalWorkflowExecutionStatus.Failed.id.toShort

  private def context: DSLContext = SqlServer.getInstance().createDSLContext()

  /** The executions that have not ended, and those that failed since `failedSinceMs`. */
  def notEndedOrFailedSince(failedSinceMs: Long): List[ExecutionRecord] =
    context
      .select(
        WORKFLOW_EXECUTIONS.EID,
        WORKFLOW_VERSION.WID,
        WORKFLOW_EXECUTIONS.CUID,
        USER_WAREHOUSE.LAKEKEEPER_WAREHOUSE_NAME,
        WORKFLOW_EXECUTIONS.STATUS,
        WORKFLOW_EXECUTIONS.STARTING_TIME,
        WORKFLOW_EXECUTIONS.LAST_UPDATE_TIME,
        WORKFLOW_EXECUTIONS.EMAIL_LINK_BASE,
        USER.EMAIL
      )
      .from(WORKFLOW_EXECUTIONS)
      .join(WORKFLOW_VERSION)
      .on(WORKFLOW_VERSION.VID.eq(WORKFLOW_EXECUTIONS.VID))
      .join(USER)
      .on(USER.UID.eq(WORKFLOW_EXECUTIONS.UID))
      .leftJoin(USER_WAREHOUSE)
      .on(USER_WAREHOUSE.WHID.eq(WORKFLOW_EXECUTIONS.WHID))
      .where(
        WORKFLOW_EXECUTIONS.STATUS
          .notIn(TerminalWorkflowExecutionStatus.dbStatuses: _*)
          .or(
            WORKFLOW_EXECUTIONS.STATUS
              .eq(Failed)
              .and(WORKFLOW_EXECUTIONS.LAST_UPDATE_TIME.ge(new Timestamp(failedSinceMs)))
          )
      )
      .orderBy(WORKFLOW_EXECUTIONS.EID)
      .fetch()
      .asScala
      .toList
      .map(row =>
        ExecutionRecord(
          ExecutionIdentity(row.get(WORKFLOW_EXECUTIONS.EID).longValue),
          WorkflowIdentity(row.get(WORKFLOW_VERSION.WID).longValue),
          Option(row.get(WORKFLOW_EXECUTIONS.CUID)).map(_.intValue),
          Option(row.get(USER_WAREHOUSE.LAKEKEEPER_WAREHOUSE_NAME)),
          row.get(WORKFLOW_EXECUTIONS.STATUS),
          row.get(WORKFLOW_EXECUTIONS.STARTING_TIME).getTime,
          Option(row.get(WORKFLOW_EXECUTIONS.LAST_UPDATE_TIME)).map(_.getTime),
          for {
            linkBase <- Option(row.get(WORKFLOW_EXECUTIONS.EMAIL_LINK_BASE))
            address <- Option(row.get(USER.EMAIL))
          } yield StatusEmail(address, URI.create(linkBase))
        )
      )

  /**
    * Records what a look at `execution` has found. If somebody else has changed its status since it was
    * read, nothing is recorded, since they have looked later.
    *
    * @param tables its tables, see [[recordTables]]; None if they were not looked at.
    * @param change its new status, and since when it has that; None if it has not changed.
    * @return whether this call changed the status, so of several Dashboard Services that try, one does.
    */
  def record(
      execution: ExecutionRecord,
      tables: Option[Seq[ExecutionTable]],
      change: Option[(Short, Long)]
  ): Boolean =
    withTransaction(context) { transaction =>
      val eid = Integer.valueOf(execution.executionId.id.toInt)
      val isAsRead = transaction
        .selectOne()
        .from(WORKFLOW_EXECUTIONS)
        .where(WORKFLOW_EXECUTIONS.EID.eq(eid))
        .and(WORKFLOW_EXECUTIONS.STATUS.eq(execution.status))
        .forUpdate()
        .fetchOne() != null
      if (isAsRead) {
        tables.foreach(recordTables(execution.executionId, _, transaction))
        change.foreach {
          case (status, sinceMs) =>
            if (hasEnded(status)) tables.foreach(forgetOtherResults(eid, _, transaction))
            transaction
              .update(WORKFLOW_EXECUTIONS)
              .set(WORKFLOW_EXECUTIONS.STATUS, Short.box(status))
              .set(WORKFLOW_EXECUTIONS.LAST_UPDATE_TIME, new Timestamp(sinceMs))
              .where(WORKFLOW_EXECUTIONS.EID.eq(eid))
              .execute()
        }
      }
      isAsRead && change.isDefined
    }

  private def hasEnded(status: Short): Boolean =
    TerminalWorkflowExecutionStatus.dbStatuses.contains(Short.box(status))

  /** Forgets the planned results that an execution which has ended did not get to. */
  private def forgetOtherResults(
      eid: Integer,
      tables: Seq[ExecutionTable],
      transaction: DSLContext
  ): Unit =
    transaction
      .deleteFrom(OPERATOR_PORT_EXECUTIONS)
      .where(OPERATOR_PORT_EXECUTIONS.WORKFLOW_EXECUTION_ID.eq(eid))
      .and(
        OPERATOR_PORT_EXECUTIONS.GLOBAL_PORT_ID
          .notIn(tables.filter(_.kind == VFSResourceType.RESULT).map(_.owner): _*)
      )
      .execute()

  /**
    * The executions of a workflow on a computing unit that a later one has replaced, since it has started
    * there. Only those are answered that have ended, and whose results are still recorded.
    */
  def replaced(workflowId: WorkflowIdentity, computingUnitId: Int): List[ExecutionIdentity] = {
    def recordedIn(table: Table[_], executionId: Field[Integer]): Condition =
      DSL.exists(
        DSL.selectOne().from(table).where(executionId.eq(WORKFLOW_EXECUTIONS.EID))
      )
    WorkflowExecutionsResource
      .getLatestExecutionID(workflowId.id.toInt, computingUnitId)
      .toList
      .flatMap { latestStarted =>
        context
          .select(WORKFLOW_EXECUTIONS.EID)
          .from(WORKFLOW_EXECUTIONS)
          .join(WORKFLOW_VERSION)
          .on(WORKFLOW_VERSION.VID.eq(WORKFLOW_EXECUTIONS.VID))
          .where(WORKFLOW_VERSION.WID.eq(workflowId.id.toInt))
          .and(WORKFLOW_EXECUTIONS.CUID.eq(computingUnitId))
          .and(WORKFLOW_EXECUTIONS.EID.lt(latestStarted))
          .and(WORKFLOW_EXECUTIONS.STATUS.in(TerminalWorkflowExecutionStatus.dbStatuses: _*))
          .and(
            recordedIn(OPERATOR_PORT_EXECUTIONS, OPERATOR_PORT_EXECUTIONS.WORKFLOW_EXECUTION_ID)
              .or(recordedIn(OPERATOR_EXECUTIONS, OPERATOR_EXECUTIONS.WORKFLOW_EXECUTION_ID))
          )
          .fetch(WORKFLOW_EXECUTIONS.EID)
          .asScala
          .map(eid => ExecutionIdentity(eid.longValue))
      }
  }

  /** Where the replay logs are of the executions that ended before `endedBeforeMs`. */
  def replayLogsOfThoseEndedBefore(endedBeforeMs: Long): List[(ExecutionIdentity, String)] =
    context
      .select(WORKFLOW_EXECUTIONS.EID, WORKFLOW_EXECUTIONS.LOG_LOCATION)
      .from(WORKFLOW_EXECUTIONS)
      .where(WORKFLOW_EXECUTIONS.LOG_LOCATION.ne(""))
      .and(WORKFLOW_EXECUTIONS.STATUS.in(TerminalWorkflowExecutionStatus.dbStatuses: _*))
      .and(WORKFLOW_EXECUTIONS.LAST_UPDATE_TIME.lt(new Timestamp(endedBeforeMs)))
      .fetch()
      .asScala
      .toList
      .map(row => (ExecutionIdentity(row.value1.longValue), row.value2))

  def forgetReplayLog(executionId: ExecutionIdentity): Unit =
    context
      .update(WORKFLOW_EXECUTIONS)
      .setNull(WORKFLOW_EXECUTIONS.LOG_LOCATION)
      .where(WORKFLOW_EXECUTIONS.EID.eq(executionId.id.toInt))
      .execute()

  /**
    * Records that a computing unit has started an execution: where its statistics are, whose table the unit
    * makes first, and where the results are going to be that its workflow keeps. The plan says which ones
    * these are, so they can be listed at once. An execution without a location of the statistics has no
    * results to read.
    */
  def recordStart(started: ExecutionPlan): Unit = {
    val execution = started.context
    val eid = Integer.valueOf(execution.executionId.id.toInt)
    withTransaction(context) { transaction =>
      val statistics = VFSURIFactory.createRuntimeStatisticsURI(
        execution.workflowId,
        execution.executionId,
        execution.warehouse
      )
      val recorded = transaction
        .update(WORKFLOW_EXECUTIONS)
        .set(WORKFLOW_EXECUTIONS.RUNTIME_STATS_URI, statistics.toString)
        .where(WORKFLOW_EXECUTIONS.EID.eq(eid))
        .returning(WORKFLOW_EXECUTIONS.STATUS)
        .fetchOne()
      // One that has ended already has the results that were found, and one that was deleted has none.
      if (recorded != null && !hasEnded(recorded.getStatus)) {
        execution.workflowSettings.outputPortsNeedingStorage.foreach { port =>
          val baseUri = VFSURIFactory.createPortBaseURI(
            execution.workflowId,
            execution.executionId,
            port,
            execution.warehouse
          )
          transaction
            .insertInto(OPERATOR_PORT_EXECUTIONS)
            .set(OPERATOR_PORT_EXECUTIONS.WORKFLOW_EXECUTION_ID, eid)
            .set(OPERATOR_PORT_EXECUTIONS.GLOBAL_PORT_ID, port.serializeAsString)
            .set(OPERATOR_PORT_EXECUTIONS.RESULT_URI, VFSURIFactory.resultURI(baseUri).toString)
            .set(
              OPERATOR_PORT_EXECUTIONS.OUTPUT_MODE,
              toOutputModeEnum(
                started.plan.getOperator(port.opId).outputPorts(port.portId)._1.mode
              )
            )
            // Its table may have been found already.
            .onDuplicateKeyIgnore()
            .execute()
        }
      }
    }
  }

  /**
    * The stored form of a port's output mode. Recorded with the URI so that a finished
    * execution's results can be listed without the engine's physical plan (#8994).
    * output_mode_enum in sql/texera_ddl.sql mirrors OutputMode.
    */
  def toOutputModeEnum(mode: OutputMode): OutputModeEnum =
    mode match {
      case OutputMode.SET_SNAPSHOT    => OutputModeEnum.SET_SNAPSHOT
      case OutputMode.SET_DELTA       => OutputModeEnum.SET_DELTA
      case OutputMode.SINGLE_SNAPSHOT => OutputModeEnum.SINGLE_SNAPSHOT
      case OutputMode.Unrecognized(_) =>
        throw new IllegalArgumentException(s"Unrecognized output mode: $mode")
    }

  /**
    * Records the tables that an execution has now, and how much they hold. Among them are the results
    * that the engine stores only to hand them to the next region, and the console messages, which the
    * plan does not tell.
    */
  def recordTables(
      executionId: ExecutionIdentity,
      tables: Seq[ExecutionTable],
      dsl: DSLContext = context
  ): Unit = {
    val eid = Integer.valueOf(executionId.id.toInt)
    tables.foreach { table =>
      val uri = table.uri.toString
      val bytes = Long.box(table.bytes)
      val rowCount = Long.box(table.rowCount)
      table.kind match {
        case VFSResourceType.RESULT =>
          dsl
            .insertInto(OPERATOR_PORT_EXECUTIONS)
            .set(OPERATOR_PORT_EXECUTIONS.WORKFLOW_EXECUTION_ID, eid)
            .set(OPERATOR_PORT_EXECUTIONS.GLOBAL_PORT_ID, table.owner)
            .set(OPERATOR_PORT_EXECUTIONS.RESULT_URI, uri)
            .set(
              OPERATOR_PORT_EXECUTIONS.OUTPUT_MODE,
              table.outputMode.map(toOutputModeEnum).orNull
            )
            .set(OPERATOR_PORT_EXECUTIONS.RESULT_SIZE, bytes)
            .set(OPERATOR_PORT_EXECUTIONS.RESULT_COUNT, rowCount)
            .onDuplicateKeyUpdate()
            .set(OPERATOR_PORT_EXECUTIONS.RESULT_SIZE, bytes)
            .set(OPERATOR_PORT_EXECUTIONS.RESULT_COUNT, rowCount)
            .execute()
        case VFSResourceType.CONSOLE_MESSAGES =>
          dsl
            .insertInto(OPERATOR_EXECUTIONS)
            .set(OPERATOR_EXECUTIONS.WORKFLOW_EXECUTION_ID, eid)
            .set(OPERATOR_EXECUTIONS.OPERATOR_ID, table.owner)
            .set(OPERATOR_EXECUTIONS.CONSOLE_MESSAGES_URI, uri)
            .set(OPERATOR_EXECUTIONS.CONSOLE_MESSAGES_SIZE, bytes)
            .onDuplicateKeyUpdate()
            .set(OPERATOR_EXECUTIONS.CONSOLE_MESSAGES_SIZE, bytes)
            .execute()
        case VFSResourceType.RUNTIME_STATISTICS =>
          dsl
            .update(WORKFLOW_EXECUTIONS)
            .set(WORKFLOW_EXECUTIONS.RUNTIME_STATS_URI, uri)
            .set(WORKFLOW_EXECUTIONS.RUNTIME_STATS_SIZE, bytes)
            .where(WORKFLOW_EXECUTIONS.EID.eq(eid))
            .execute()
        case _ =>
      }
    }
  }
}
