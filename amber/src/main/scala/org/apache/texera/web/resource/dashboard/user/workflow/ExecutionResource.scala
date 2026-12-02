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

package org.apache.texera.web.resource.dashboard.user.workflow

import io.dropwizard.auth.Auth
import org.apache.texera.amber.core.virtualidentity.ExecutionIdentity
import org.apache.texera.auth.SessionUser
import org.apache.texera.web.model.http.request.execution.{
  CreateExecutionRequest,
  UpdateOperatorRequest
}
import org.apache.texera.web.model.http.response.execution.{
  CreateExecutionResponse,
  WorkflowErrorsResponse
}
import org.apache.texera.web.service.execution.ExecutionCreator.WorkflowNotCompiled
import org.apache.texera.web.service.execution.{ExecutionCreator, OperatorUpdates}

import javax.annotation.security.RolesAllowed
import javax.ws.rs.core.{Context, HttpHeaders, MediaType, Response, UriInfo}
import javax.ws.rs.{Consumes, HeaderParam, POST, Path, PathParam, Produces}

object ExecutionResource {

  // Jersey makes a resource for each request; they share these.
  private lazy val creator = new ExecutionCreator()
  private lazy val updates = new OperatorUpdates()
}

/**
  * Executes workflows. Only the Dashboard Service serves this, unlike [[WorkflowExecutionsResource]],
  * which is about existing executions and which the computing units serve too.
  */
@Path("/executions")
@Consumes(Array(MediaType.APPLICATION_JSON))
@Produces(Array(MediaType.APPLICATION_JSON))
@RolesAllowed(Array("REGULAR", "ADMIN"))
class ExecutionResource(creator: ExecutionCreator, updates: OperatorUpdates) {

  // No-arg constructor for Jersey.
  def this() = this(ExecutionResource.creator, ExecutionResource.updates)

  /**
    * Creates an execution of a workflow and starts it on a computing unit (see [[ExecutionCreator]]).
    *
    * @return 201 with the id of the execution. Otherwise `{"code", "message"}`, and for a workflow
    *         with errors (400) also `operatorErrors`:
    *          - 400 when the request or the workflow has an error
    *          - 403 when the user may not use the workflow or the computing unit
    *          - 409 when the computing unit is terminated, or a later execution of the workflow was started
    *            in the meantime
    *          - 502, 503 or 504 when the Workflow Compiling Service or the computing unit fails, cannot
    *            be reached, or takes too long
    */
  @POST
  def create(
      request: CreateExecutionRequest,
      @Auth user: SessionUser,
      @HeaderParam(HttpHeaders.AUTHORIZATION) authorization: String,
      @Context uriInfo: UriInfo
  ): Response =
    try {
      val executionId =
        creator.create(request, user.getUser, authorization, uriInfo.getRequestUri)
      Response
        .status(Response.Status.CREATED)
        .entity(CreateExecutionResponse(executionId.id))
        .build()
    } catch {
      case errors: WorkflowNotCompiled =>
        val status = errors.getResponse.getStatus
        Response
          .status(status)
          .entity(WorkflowErrorsResponse(status, errors.getMessage, errors.operatorErrors))
          .build()
    }

  /**
    * Changes an operator of a paused execution, for when the execution is resumed (see
    * [[OperatorUpdates]]).
    *
    * @return 204. Otherwise `{"code", "message"}`:
    *          - 400 when the operator cannot be changed like this
    *          - 403 when the user may not use the workflow or the computing unit, and 404 when there is
    *            no such execution
    *          - 409 when the execution is not paused, or the computing unit does not have it any more
    *          - 502, 503 or 504 as for a new execution
    */
  @POST
  @Path("/{eid}/updates")
  def update(
      @PathParam("eid") executionId: Long,
      request: UpdateOperatorRequest,
      @Auth user: SessionUser,
      @HeaderParam(HttpHeaders.AUTHORIZATION) authorization: String
  ): Unit =
    updates.change(ExecutionIdentity(executionId), request, user.getUser, authorization)
}
