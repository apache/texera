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

import org.apache.texera.amber.core.virtualidentity.ExecutionIdentity
import org.apache.texera.amber.core.workflow.OperatorUpdate
import org.apache.texera.dao.jooq.generated.tables.pojos.User
import org.apache.texera.web.model.http.request.execution.{
  UpdateExecutionRequest,
  UpdateOperatorRequest
}
import org.apache.texera.web.service.ExecutionsMetadataPersistService
import org.apache.texera.web.service.execution.WorkflowCompilingClient.UpdateRequest

import javax.ws.rs.core.Response.Status
import javax.ws.rs.{BadRequestException, NotFoundException}
import scala.util.control.NonFatal

/**
  * Changes operators of paused executions: what `POST /api/executions/{eid}/updates` on the Dashboard
  * Service does. The Workflow Compiling Service compiles the changed operator, with the access of the
  * user, and the computing unit makes the change when the execution is resumed. The datasets and
  * models that the changed operator reads as directories are mounted in between.
  *
  * As a plan, a change can hold a password, so it only goes to the computing unit.
  */
class OperatorUpdates(
    compiler: WorkflowCompilingClient = new HttpWorkflowCompilingClient(),
    mounts: RepositoryMountClient = new HttpRepositoryMountClient(),
    units: ComputingUnitClient = new HttpComputingUnitClient()
) {

  /**
    * @param authorization the `Authorization` header the user sent
    * @throws javax.ws.rs.WebApplicationException if the operator is not changed, with why
    */
  def change(
      executionId: ExecutionIdentity,
      request: UpdateOperatorRequest,
      user: User,
      authorization: String
  ): Unit = {
    if (request == null) throw new BadRequestException("The request has no body.")
    val (workflowId, computingUnitId) =
      ExecutionsMetadataPersistService.whereExecuted(executionId).getOrElse {
        throw new NotFoundException(s"There is no execution ${executionId.id}.")
      }
    val unit = ExecutionAccess.requireAccess(workflowId, computingUnitId, user.getUid)

    try {
      val update = compile(workflowId, executionId, request, authorization)
      mounts.mount(update.repositoryMounts, unit.getCuid, authorization)
      units.update(unit, UpdateExecutionRequest(update.toJson, unit.getCuid), authorization)
    } catch { case NonFatal(failure) => throw ServiceClient.answerTo(failure) }
  }

  private def compile(
      workflowId: Integer,
      executionId: ExecutionIdentity,
      request: UpdateOperatorRequest,
      authorization: String
  ): OperatorUpdate =
    try OperatorUpdate.fromJson(
      compiler.updateFor(
        UpdateRequest(
          workflowId.longValue(),
          executionId.id,
          request.operatorId,
          request.logicalPlan
        ),
        authorization
      )
    )
    catch {
      case refused: ServiceClient.Refused if refused.status == Status.BAD_REQUEST.getStatusCode =>
        throw new BadRequestException(refused.getMessage)
    }
}
