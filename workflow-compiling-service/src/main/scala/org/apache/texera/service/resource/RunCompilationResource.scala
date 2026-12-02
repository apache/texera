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

package org.apache.texera.service.resource

import io.dropwizard.auth.Auth
import jakarta.annotation.security.RolesAllowed
import jakarta.ws.rs.core.{MediaType, Response}
import jakarta.ws.rs.{BadRequestException, Consumes, POST, Path, Produces}
import org.apache.texera.amber.core.storage.FileResolver
import org.apache.texera.amber.core.virtualidentity.{
  ExecutionIdentity,
  OperatorIdentity,
  WorkflowIdentity
}
import org.apache.texera.amber.core.workflow.{PhysicalPlanCodec, WorkflowContext, WorkflowSettings}
import org.apache.texera.amber.core.workflowruntimestate.WorkflowFatalError
import org.apache.texera.auth.SessionUser
import org.apache.texera.common.compiler.model.LogicalPlanPojo
import org.apache.texera.common.compiler.{CompileFor, WorkflowCompilationFailed, WorkflowCompiler}
import org.apache.texera.service.resource.RunCompilationResource._

object RunCompilationResource {

  /**
    * The execution to make the physical plan of.
    *
    * @param warehouse the name in the catalog of the warehouse that the execution writes into; None for
    *                  the shared one
    */
  case class PlanRequest(
      workflowId: Long,
      executionId: Long,
      warehouse: Option[String],
      settings: WorkflowSettings,
      logicalPlan: LogicalPlanPojo
  )

  /** @param plan the plan, as the text that [[PhysicalPlanCodec]] writes */
  case class PlanResponse(plan: String)

  /** The operator that was changed while the execution is paused, and the workflow with the change. */
  case class UpdateRequest(
      workflowId: Long,
      executionId: Long,
      logicalPlan: LogicalPlanPojo,
      operatorId: String
  )

  /** @param update what the operator executes from then on, as the text of an `OperatorUpdate` */
  case class UpdateResponse(update: String)

  /** @param operatorErrors the first error of each operator that has one, by the operator's id */
  case class WorkflowErrors(
      code: Int,
      message: String,
      operatorErrors: Map[String, WorkflowFatalError]
  )
}

/**
  * Compiles workflows to execute them. The Dashboard Service asks for this when it creates an
  * execution, and when an operator is changed while the execution is paused. It asks with the token of
  * the user, so what the workflow names is looked up with their access.
  *
  * A plan can hold a password, for example of a SQL source, so it is not logged. Errors are answered
  * as `{"code", "message"}`, and those of operators also as [[WorkflowErrors.operatorErrors]].
  */
@Consumes(Array(MediaType.APPLICATION_JSON))
@Produces(Array(MediaType.APPLICATION_JSON))
@RolesAllowed(Array("REGULAR", "ADMIN"))
@Path("/compile")
class RunCompilationResource {

  @POST
  @Path("/run")
  def makePlan(request: PlanRequest, @Auth user: SessionUser): Response = {
    require(request, "body")
    val settings = require(request.settings, "settings")
    val workflow = require(request.logicalPlan, "logicalPlan")
    val compiler =
      compilerFor(request.workflowId, request.executionId, user, settings, request.warehouse)
    try {
      val plan = PhysicalPlanCodec.encode(compiler.compile(workflow).executionPlanOrThrow)
      // Refuses a plan that cannot be executed, for example one without operators.
      PhysicalPlanCodec.decode(plan)
      Response.ok(PlanResponse(PhysicalPlanCodec.toJson(plan))).build()
    } catch {
      case failed: WorkflowCompilationFailed =>
        val status = Response.Status.BAD_REQUEST
        val errors = failed.operatorErrors.map { case (operator, error) => operator.id -> error }
        Response
          .status(status)
          .entity(WorkflowErrors(status.getStatusCode, failed.getMessage, errors))
          .build()
      // The workflow as a whole has an error, for example a circle.
      case refused: IllegalArgumentException => throw new BadRequestException(refused.getMessage)
    }
  }

  @POST
  @Path("/update")
  def compileUpdate(request: UpdateRequest, @Auth user: SessionUser): UpdateResponse = {
    require(request, "body")
    val workflow = require(request.logicalPlan, "logicalPlan")
    val operatorId = OperatorIdentity(require(request.operatorId, "operatorId"))
    compilerFor(request.workflowId, request.executionId, user)
      .compileUpdate(workflow, operatorId)
      .fold(
        refused =>
          throw new BadRequestException(Option(refused.getMessage).getOrElse(refused.toString)),
        update => UpdateResponse(update.toJson)
      )
  }

  private def compilerFor(
      workflowId: Long,
      executionId: Long,
      user: SessionUser,
      settings: WorkflowSettings = WorkflowContext.DEFAULT_WORKFLOW_SETTINGS,
      warehouse: Option[String] = None
  ): WorkflowCompiler =
    new WorkflowCompiler(
      new WorkflowContext(
        WorkflowIdentity(workflowId),
        ExecutionIdentity(executionId),
        settings,
        warehouse = warehouse
      ),
      CompileFor.Execution(
        FileResolver.forUser(user.getUid),
        FileResolver.repositoryVersionResolverForUser(user.getUid)
      )
    )

  private def require[A](part: A, name: String): A =
    if (part == null) throw new BadRequestException(s"The request has no $name.") else part
}
