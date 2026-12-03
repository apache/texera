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

import io.dropwizard.auth.Auth
import org.apache.texera.amber.core.storage.{CatalogSignIn, ExecutionNamespace, ExecutionSignIn}
import org.apache.texera.amber.core.workflow.{ExecutionPlan, OperatorUpdate}
import org.apache.texera.auth.{CatalogToken, SessionUser}
import org.apache.texera.web.auth.ComputingUnitToken
import org.apache.texera.web.model.http.request.execution.{
  StartExecutionRequest,
  UpdateExecutionRequest
}
import org.apache.texera.web.resource.PlanExecutionResource.started
import org.apache.texera.web.service.{WorkflowExecutionService, WorkflowService}

import java.util.concurrent.ConcurrentHashMap
import javax.annotation.security.RolesAllowed
import javax.ws.rs.core.MediaType
import javax.ws.rs.core.Response.Status
import javax.ws.rs.{
  BadRequestException,
  Consumes,
  HeaderParam,
  InternalServerErrorException,
  POST,
  Path,
  Produces,
  WebApplicationException
}
import scala.util.control.NonFatal

object PlanExecutionResource {

  /** The executions that this computing unit was asked to start. It starts each of them only once. */
  private val started = ConcurrentHashMap.newKeySet[Long]()
}

/**
  * How the Dashboard Service has a computing unit execute a workflow. The unit gets the plan and executes
  * it. It neither compiles a workflow nor creates an execution. Nobody else may ask for this (403), see
  * [[ComputingUnitToken]].
  *
  * Errors are answered as `{"code", "message"}`, and the message is shown to the user.
  *
  * @param startExecution starts an execution on the computing unit that its context names, for the user
  *                       with this id
  */
@Path("/execution")
@Consumes(Array(MediaType.APPLICATION_JSON))
@Produces(Array(MediaType.APPLICATION_JSON))
@RolesAllowed(Array("REGULAR", "ADMIN"))
class PlanExecutionResource(startExecution: (ExecutionPlan, Int) => Unit) {

  // No-arg constructor for Jersey.
  def this() =
    this((execution, startedBy) =>
      WorkflowService.withService(execution.context.workflowId, execution.context.cuid.get)(
        _.startExecution(execution, startedBy)
      )
    )

  /**
    * Starts an execution, in place of the one before of the same workflow. This answers once the engine
    * is set up. From then on, the execution is followed and controlled over the websocket.
    *
    * @return 204. Otherwise 400 when this version cannot read the plan, 409 when the execution was
    *         started before, or a later one of the workflow was, and 500 when it cannot be set up.
    */
  @POST
  @Path("/start")
  def start(
      request: StartExecutionRequest,
      @HeaderParam("Authorization") authorization: String,
      @Auth user: SessionUser
  ): Unit = {
    ComputingUnitToken.require(authorization, request.computingUnitId)
    val execution =
      readable(WorkflowExecutionService.readPlan(request.plan, Some(request.computingUnitId)))
    val executionId = execution.context.executionId.id
    if (!started.add(executionId)) {
      throw new WebApplicationException(
        s"Execution $executionId was already started.",
        Status.CONFLICT
      )
    }
    // From here on, the engine signs in to the catalog as this execution.
    request.catalogToken.foreach(token =>
      CatalogSignIn.asExecution(
        ExecutionSignIn(
          ExecutionNamespace.nameOf(execution.context.executionId),
          CatalogToken(token)
        )
      )
    )
    try startExecution(execution, user.getUid)
    catch {
      case late: WorkflowService.AlreadyReplaced =>
        throw new WebApplicationException(late.getMessage, Status.CONFLICT)
      case NonFatal(failure) => throw explained(failure)
    }
  }

  /**
    * Changes an operator of a paused execution, for when the execution is resumed.
    *
    * @return 204. Otherwise 400 when this version cannot read the change, and 409 when the operator
    *         cannot be changed now.
    */
  @POST
  @Path("/update")
  def update(
      request: UpdateExecutionRequest,
      @HeaderParam("Authorization") authorization: String
  ): Unit = {
    ComputingUnitToken.require(authorization, request.computingUnitId)
    val update = readable(OperatorUpdate.fromJson(request.update))
    def refuse(reason: String): Nothing = throw new WebApplicationException(reason, Status.CONFLICT)
    val execution = WorkflowService
      .findExecution(update.executionId, request.computingUnitId)
      .getOrElse(
        refuse(s"The computing unit does not have execution ${update.executionId.id} any more.")
      )
    try execution.executionReconfigurationService.modifyOperator(update)
    catch { case refused: IllegalStateException => refuse(refused.getMessage) }
  }

  private def readable[A](read: => A): A =
    try read
    catch {
      case refused: IllegalArgumentException => throw new BadRequestException(refused.getMessage)
      case NonFatal(failure)                 => throw explained(failure)
    }

  /** With its message. Otherwise the answer would only be that there was an error. */
  private def explained(failure: Throwable): InternalServerErrorException =
    new InternalServerErrorException(
      Option(failure.getMessage).getOrElse(failure.toString),
      failure
    )
}
