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

import org.apache.texera.amber.core.storage.VFSURIFactory
import org.apache.texera.amber.core.virtualidentity.{ExecutionIdentity, WorkflowIdentity}
import org.apache.texera.amber.core.workflow.TerminalWorkflowExecutionStatus
import org.apache.texera.dao.SqlServer
import org.apache.texera.dao.jooq.generated.Tables.{
  USER,
  USER_WAREHOUSE,
  WORKFLOW_EXECUTIONS,
  WORKFLOW_VERSION
}
import org.jooq.DSLContext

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
  * @param warehouse   the warehouse it writes into; None for the shared one.
  * @param status      its status, as a code of `Utils.maptoStatusCode`.
  * @param updatedAtMs since when it has this status; None if it has the one that it was created with.
  * @param email       None if the user did not ask for e-mails.
  */
private[execution] final case class ExecutionRecord(
    executionId: ExecutionIdentity,
    workflowId: WorkflowIdentity,
    warehouse: Option[String],
    status: Short,
    startedAtMs: Long,
    updatedAtMs: Option[Long],
    email: Option[StatusEmail]
) {
  val logUri: URI = VFSURIFactory.createExecutionLogURI(workflowId, executionId, warehouse)

  def hasFailed: Boolean = status == ExecutionRecords.Failed
}

/** Reads and changes what the database has of executions, for [[ExecutionClosingJob]]. */
private[execution] object ExecutionRecords {

  val Failed: Short = TerminalWorkflowExecutionStatus.Failed.id.toShort

  private def context: DSLContext = SqlServer.getInstance().createDSLContext()

  /** The executions that have not ended, and those that failed since `failedSinceMs`. */
  def notEndedOrFailedSince(failedSinceMs: Long): List[ExecutionRecord] =
    context
      .select(
        WORKFLOW_EXECUTIONS.EID,
        WORKFLOW_VERSION.WID,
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
    * Gives `execution` another status, unless somebody else did so since it was read.
    *
    * @return whether this call changed the status, so of several Dashboard Services that try, one does.
    */
  def updateStatus(execution: ExecutionRecord, status: Short, sinceMs: Long): Boolean =
    context
      .update(WORKFLOW_EXECUTIONS)
      .set(WORKFLOW_EXECUTIONS.STATUS, Short.box(status))
      .set(WORKFLOW_EXECUTIONS.LAST_UPDATE_TIME, new Timestamp(sinceMs))
      .where(WORKFLOW_EXECUTIONS.EID.eq(execution.executionId.id.toInt))
      .and(WORKFLOW_EXECUTIONS.STATUS.eq(execution.status))
      .execute() == 1
}
