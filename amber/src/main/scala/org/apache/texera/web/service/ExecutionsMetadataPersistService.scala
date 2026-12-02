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

import com.typesafe.scalalogging.LazyLogging
import org.apache.texera.amber.core.virtualidentity.{ExecutionIdentity, WorkflowIdentity}
import org.apache.texera.amber.engine.architecture.rpc.controlreturns.WorkflowAggregatedState.{
  FAILED,
  UNINITIALIZED
}
import org.apache.texera.amber.engine.common.Utils.maptoStatusCode
import org.apache.texera.dao.SqlServer
import org.apache.texera.dao.jooq.generated.Tables.{WORKFLOW_EXECUTIONS, WORKFLOW_VERSION}
import org.apache.texera.dao.jooq.generated.tables.daos.WorkflowExecutionsDao
import org.apache.texera.dao.jooq.generated.tables.pojos.WorkflowExecutions
import org.apache.texera.web.resource.dashboard.user.workflow.WorkflowVersionResource._
import org.jooq.exception.DataAccessException
import org.jooq.impl.DSL
import play.api.libs.json.Json

import java.net.URI
import java.sql.Timestamp

/**
  * This global object handles inserting a new entry to the DB to store metadata information about every workflow execution
  * It also updates the entry if an execution status is updated
  */
object ExecutionsMetadataPersistService extends LazyLogging {

  /** The status of an execution that is created, and that no computing unit has started yet. */
  private val NotStarted: java.lang.Short = Short.box(maptoStatusCode(UNINITIALIZED))

  private def context =
    SqlServer
      .getInstance()
      .createDSLContext()
  private def workflowExecutionsDao =
    new WorkflowExecutionsDao(
      context.configuration
    )

  /**
    * Takes the id of an execution that is about to be created, see [[insertNewExecution]]. An id that
    * is never used stays free.
    */
  def reserveExecutionId(): ExecutionIdentity =
    ExecutionIdentity(
      context.fetchValue(
        DSL.field(
          "nextval(pg_get_serial_sequence({0}, {1}))",
          classOf[java.lang.Long],
          DSL.inline(s"${WORKFLOW_EXECUTIONS.getSchema.getName}.${WORKFLOW_EXECUTIONS.getName}"),
          DSL.inline(WORKFLOW_EXECUTIONS.EID.getName)
        )
      )
    )

  /**
    * This method inserts a new entry of a workflow execution in the database. Its status says that it
    * has not started yet.
    *
    * @param executionId   the id of the execution, from [[reserveExecutionId]]
    * @param workflowId    the given workflow
    * @param uid           user id that initiated the execution
    * @param engineVersion the version of Texera the workflow is executed with
    * @param logLocation   where the execution writes its replay log, if it writes one
    * @param emailLinkBase where the user works with Texera, if they want e-mails about the status, see
    *                      [[org.apache.texera.web.service.execution.ExecutionClosingJob]]
    */
  def insertNewExecution(
      executionId: ExecutionIdentity,
      workflowId: WorkflowIdentity,
      uid: Integer,
      executionName: String,
      engineVersion: String,
      computingUnitId: Integer,
      warehouseId: Option[Int] = None,
      logLocation: Option[URI] = None,
      emailLinkBase: Option[URI] = None
  ): Unit = {
    // first retrieve the latest version of this workflow
    val vid = getLatestVersion(workflowId.id.toInt)
    val newExecution = new WorkflowExecutions()
    newExecution.setEid(Integer.valueOf(Math.toIntExact(executionId.id)))
    newExecution.setStatus(NotStarted)
    if (executionName != "") {
      newExecution.setName(executionName)
    }
    newExecution.setVid(vid)
    newExecution.setUid(uid)
    newExecution.setStartingTime(new Timestamp(System.currentTimeMillis()))
    newExecution.setEnvironmentVersion(
      Json.stringify(Json.obj("engine_version" -> engineVersion))
    )

    // Set computing unit ID if provided
    newExecution.setCuid(computingUnitId)
    // The warehouse this run writes into (#6870); null = the shared default warehouse.
    warehouseId.foreach(id => newExecution.setWhid(id))
    logLocation.foreach(location => newExecution.setLogLocation(location.toString))
    emailLinkBase.foreach(base => newExecution.setEmailLinkBase(base.toString))

    try {
      workflowExecutionsDao.insert(newExecution)
    } catch {
      // A NOT NULL column (e.g. uid, vid, cuid) was null. Postgres reports this
      // as SQLState 23502; surface a readable message instead of the raw
      // jOOQ/JDBC stack trace, while preserving the original as the cause.
      case e: DataAccessException if e.sqlState() == "23502" =>
        throw new IllegalArgumentException(
          "Cannot persist workflow execution: a required field (uid, vid, or cuid) was null.",
          e
        )
    }
  }

  /**
    * Records that an execution has failed before it started. An execution that a computing unit has
    * started is left alone: the unit records its status.
    */
  def markFailedToStart(executionId: ExecutionIdentity): Unit =
    context
      .update(WORKFLOW_EXECUTIONS)
      .set(WORKFLOW_EXECUTIONS.STATUS, Short.box(maptoStatusCode(FAILED)))
      .set(WORKFLOW_EXECUTIONS.LAST_UPDATE_TIME, new Timestamp(System.currentTimeMillis()))
      .where(WORKFLOW_EXECUTIONS.EID.eq(Integer.valueOf(Math.toIntExact(executionId.id))))
      .and(WORKFLOW_EXECUTIONS.STATUS.eq(NotStarted))
      .execute()

  /**
    * Where execution `executionId` of workflow `workflowId` wrote its replay log; None when there is no
    * such execution, or when it wrote none.
    */
  def logLocationOf(executionId: ExecutionIdentity, workflowId: WorkflowIdentity): Option[String] =
    Option(
      context
        .select(WORKFLOW_EXECUTIONS.LOG_LOCATION)
        .from(WORKFLOW_EXECUTIONS)
        .join(WORKFLOW_VERSION)
        .on(WORKFLOW_VERSION.VID.eq(WORKFLOW_EXECUTIONS.VID))
        .where(WORKFLOW_EXECUTIONS.EID.cast(classOf[java.lang.Long]).eq(executionId.id))
        .and(WORKFLOW_VERSION.WID.eq(Integer.valueOf(Math.toIntExact(workflowId.id))))
        .fetchOneInto(classOf[String])
    ).filter(_.nonEmpty)

  /** The workflow and the computing unit of an execution; None when there is no such execution. */
  def whereExecuted(executionId: ExecutionIdentity): Option[(Integer, Integer)] =
    Option(
      context
        .select(WORKFLOW_VERSION.WID, WORKFLOW_EXECUTIONS.CUID)
        .from(WORKFLOW_EXECUTIONS)
        .join(WORKFLOW_VERSION)
        .on(WORKFLOW_VERSION.VID.eq(WORKFLOW_EXECUTIONS.VID))
        .where(WORKFLOW_EXECUTIONS.EID.cast(classOf[java.lang.Long]).eq(executionId.id))
        .fetchOne()
    ).map(row => (row.value1(), row.value2()))

  def tryUpdateExistingExecution(
      executionId: ExecutionIdentity
  )(updateFunc: WorkflowExecutions => Unit): Unit = {
    try {
      val execution = workflowExecutionsDao.fetchOneByEid(executionId.id.toInt)
      updateFunc(execution)
      workflowExecutionsDao.update(execution)
    } catch {
      case t: Throwable =>
        logger.info("Unable to update execution. Error = " + t.getMessage)
    }
  }
}
