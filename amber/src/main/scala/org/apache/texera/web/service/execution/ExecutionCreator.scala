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

import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.node.JsonNodeFactory
import com.typesafe.scalalogging.LazyLogging
import org.apache.texera.amber.core.virtualidentity.{ExecutionIdentity, WorkflowIdentity}
import org.apache.texera.amber.core.workflow.{
  ExecutionPlan,
  PhysicalPlanCodec,
  ReplaySource,
  WorkflowSettings
}
import org.apache.texera.auth.util.{ComputingUnitAccess, WorkflowAccess}
import org.apache.texera.common.config.{ApplicationConfig, StorageConfig}
import org.apache.texera.dao.SqlServer
import org.apache.texera.dao.jooq.generated.enums.PrivilegeEnum
import org.apache.texera.dao.jooq.generated.tables.daos.WorkflowComputingUnitDao
import org.apache.texera.dao.jooq.generated.tables.pojos.{User, WorkflowComputingUnit}
import org.apache.texera.web.model.http.request.execution.{
  CreateExecutionRequest,
  ReplayExecutionInfo,
  StartExecutionRequest
}
import org.apache.texera.web.service.ExecutionsMetadataPersistService
import org.apache.texera.web.service.execution.ExecutionCreator._
import org.apache.texera.web.service.execution.WorkflowCompilingClient.PlanRequest

import java.net.URI
import javax.ws.rs.core.Response.Status
import javax.ws.rs.{BadRequestException, ForbiddenException, WebApplicationException}
import scala.util.control.NonFatal

object ExecutionCreator {

  /**
    * The workflow has errors, so there is no execution of it (400).
    *
    * @param operatorErrors the error of each operator that has one, by the operator's id, as the
    *                       Workflow Compiling Service answers them; empty when the workflow as a whole
    *                       has an error
    */
  final class WorkflowNotCompiled(message: String, val operatorErrors: JsonNode)
      extends BadRequestException(message)

  /** What the user is answered when another service did not do what it was asked for. */
  private def answerTo(failure: Throwable): WebApplicationException =
    failure match {
      case answer: WebApplicationException => answer
      case refused: ServiceClient.Refused =>
        new WebApplicationException(refused.getMessage, refused, Status.BAD_GATEWAY)
      case late: ServiceClient.Unanswered if late.timedOut =>
        new WebApplicationException(late.getMessage, late, Status.GATEWAY_TIMEOUT)
      case unreachable: ServiceClient.Unanswered =>
        new WebApplicationException(
          unreachable.getMessage,
          unreachable,
          Status.SERVICE_UNAVAILABLE
        )
      case other =>
        new WebApplicationException(
          Option(other.getMessage).getOrElse(other.toString),
          other,
          Status.INTERNAL_SERVER_ERROR
        )
    }
}

/**
  * Creates and starts executions: what `POST /api/executions` on the Dashboard Service does, in the
  * order of #9689.
  *
  *  1. '''Check''': the user may read the workflow, and execute workflows on the computing unit.
  *  1. '''Plan''': the Workflow Compiling Service makes the physical plan, with the access of the
  *     user. A workflow with errors stops here, so it creates no execution.
  *  1. '''Record''': the execution is inserted into the database.
  *  1. '''Complete''': what the engine would otherwise have to look up is added to the plan.
  *  1. '''Start''': the plan is sent to the computing unit, which executes it.
  *
  * An execution that fails in one of the last two steps is recorded as failed, and the user sees
  * why. The plan can hold a password, for example of a SQL source, so it only goes to the computing
  * unit: it is not answered to the user, not stored and not logged.
  *
  * @param linker     adds a link to each input file to the plan (#5013)
  * @param namespaces creates the namespace the execution writes into (#9831)
  * @param access     gives the execution access to its namespace (#9833)
  */
class ExecutionCreator(
    compiler: WorkflowCompilingClient = new HttpWorkflowCompilingClient(),
    costHints: WorkflowIdentity => Map[String, Double] = CostHints.load,
    linker: InputLinker = InputLinker.None,
    namespaces: ExecutionNamespaces = ExecutionNamespaces.None,
    access: CatalogAccess = CatalogAccess.None,
    units: ComputingUnitClient = new HttpComputingUnitClient(),
    warehousesEnabled: Boolean = StorageConfig.warehouseEnabled,
    replayLogRoot: Option[URI] = ApplicationConfig.faultToleranceLogRootFolder
) extends LazyLogging {

  /**
    * @param authorization the `Authorization` header the user sent
    * @param requestUri    where the user sent the request, so where they work with Texera
    * @return the id of the execution, which the computing unit has started
    */
  def create(
      request: CreateExecutionRequest,
      user: User,
      authorization: String,
      requestUri: URI
  ): ExecutionIdentity = {
    // 1. Check
    requireWellFormed(request)
    val uid = user.getUid
    val workflowId = WorkflowIdentity(request.wid.toLong)
    val unit = requireAccess(request, uid)
    val warehouse = warehouseOf(request, uid)
    val replay = request.replayFromExecution.map(replaySourceOf(request.wid, _))

    // 2. Plan. It names the execution, so the execution has its id before it exists.
    val executionId = ExecutionsMetadataPersistService.reserveExecutionId()
    val replayLog = replayLogRoot.map(_.resolve(s"${request.wid}/${executionId.id}/"))
    val compiled = compile(request, executionId, warehouse, authorization)

    // 3. Record
    ExecutionsMetadataPersistService.insertNewExecution(
      executionId,
      workflowId,
      uid,
      request.executionName,
      request.engineVersion,
      unit.getCuid,
      request.warehouseId,
      replayLog
    )
    logger.info(
      s"Created execution ${executionId.id} of workflow ${request.wid} on computing unit " +
        s"${unit.getCuid}."
    )

    try {
      // 4. Complete
      compiled.context.costHints = costHints(workflowId)
      val linked = linker.link(compiled.copy(replay = replay, replayLog = replayLog), uid)
      val plan = namespaces.create(linked)
      val catalogToken = access.grant(plan)

      // 5. Start
      units.start(
        unit,
        StartExecutionRequest(
          PhysicalPlanCodec.toJson(PhysicalPlanCodec.encode(plan)),
          unit.getCuid,
          catalogToken,
          Option.when(request.emailNotificationEnabled)(requestUri.resolve("/").toString)
        ),
        authorization
      )
    } catch {
      case NonFatal(failure) =>
        recordFailure(executionId)
        throw answerTo(failure)
    }
    executionId
  }

  private def requireWellFormed(request: CreateExecutionRequest): Unit = {
    def refuse(problem: String): Nothing = throw new BadRequestException(problem)
    if (request == null) refuse("The request has no body.")
    if (request.logicalPlan == null || !request.logicalPlan.isObject) {
      refuse("The request names no workflow to execute.")
    }
    request.replayFromExecution.foreach { replay =>
      if (Option(replay.interaction).forall(_.isBlank)) {
        refuse(s"The request names no interaction of execution ${replay.eid} to replay up to.")
      }
    }
  }

  /**
    * The computing unit of the request, when the user may read the workflow and execute workflows on
    * the unit, and the unit is not terminated.
    */
  private def requireAccess(
      request: CreateExecutionRequest,
      uid: Integer
  ): WorkflowComputingUnit = {
    val cuid = request.computingUnitId
    if (!WorkflowAccess.hasReadAccess(request.wid, uid)) {
      throw new ForbiddenException(s"You have no access to workflow ${request.wid}.")
    }
    if (ComputingUnitAccess.getComputingUnitAccess(cuid, uid) != PrivilegeEnum.WRITE) {
      throw new ForbiddenException(s"You have no write access to computing unit $cuid.")
    }
    val unit = new WorkflowComputingUnitDao(
      SqlServer.getInstance().createDSLContext().configuration()
    ).fetchOneByCuid(cuid)
    if (unit.getTerminateTime != null) {
      throw new WebApplicationException(s"Computing unit $cuid is terminated.", Status.CONFLICT)
    }
    unit
  }

  /** The Lakekeeper name of the warehouse the execution writes into; None for the shared one. */
  private def warehouseOf(request: CreateExecutionRequest, uid: Integer): Option[String] =
    try ExecutionWarehouse.resolveLakekeeperWarehouseName(
      request.warehouseId,
      uid,
      warehousesEnabled
    )
    catch {
      case refused: IllegalArgumentException => throw new BadRequestException(refused.getMessage)
    }

  /** The replay log of the execution to replay, which has to be one of the same workflow. */
  private def replaySourceOf(wid: Int, replay: ReplayExecutionInfo): ReplaySource = {
    val log = ExecutionsMetadataPersistService
      .logLocationOf(ExecutionIdentity(replay.eid), WorkflowIdentity(wid.toLong))
      .getOrElse {
        throw new BadRequestException(
          s"Workflow $wid has no execution ${replay.eid} with a replay log."
        )
      }
    ReplaySource(new URI(log), replay.interaction)
  }

  private def compile(
      request: CreateExecutionRequest,
      executionId: ExecutionIdentity,
      warehouse: Option[String],
      authorization: String
  ): ExecutionPlan =
    try {
      val plan = compiler.planFor(
        PlanRequest(
          request.wid.toLong,
          executionId.id,
          warehouse,
          request.workflowSettings.getOrElse(
            WorkflowSettings(dataTransferBatchSize = ApplicationConfig.defaultDataTransferBatchSize)
          ),
          request.logicalPlan
        ),
        authorization
      )
      PhysicalPlanCodec.decode(PhysicalPlanCodec.fromJson(plan))
    } catch {
      case refused: ServiceClient.Refused if refused.status == Status.BAD_REQUEST.getStatusCode =>
        val operatorErrors = Option(refused.answer.get("operatorErrors"))
          .filter(_.isObject)
          .getOrElse(JsonNodeFactory.instance.objectNode())
        throw new WorkflowNotCompiled(refused.getMessage, operatorErrors)
      case NonFatal(failure) => throw answerTo(failure)
    }

  /** A failure to record the failure is only logged: the user is owed the reason of the first one. */
  private def recordFailure(executionId: ExecutionIdentity): Unit =
    try ExecutionsMetadataPersistService.markFailedToStart(executionId)
    catch {
      case NonFatal(failure) =>
        logger.error(s"Could not record that execution ${executionId.id} has failed.", failure)
    }
}
