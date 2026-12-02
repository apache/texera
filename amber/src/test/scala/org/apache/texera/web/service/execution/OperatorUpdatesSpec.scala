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
import org.apache.texera.amber.core.executor.OpExecWithCode
import org.apache.texera.amber.core.virtualidentity.{
  ExecutionIdentity,
  OperatorIdentity,
  PhysicalOpIdentity
}
import org.apache.texera.amber.core.workflow.{OperatorUpdate, RepositoryMounts}
import org.apache.texera.amber.util.JSONUtils.objectMapper
import org.apache.texera.dao.DatabaseFlatSpec
import org.apache.texera.dao.jooq.generated.enums.PrivilegeEnum
import org.apache.texera.dao.jooq.generated.tables.pojos.{User, WorkflowComputingUnit}
import org.apache.texera.web.ExecutionDatabaseTestSupport
import org.apache.texera.web.model.http.request.execution.{
  StartExecutionRequest,
  UpdateExecutionRequest,
  UpdateOperatorRequest
}
import org.apache.texera.web.service.execution.WorkflowCompilingClient.{PlanRequest, UpdateRequest}
import org.scalatest.LoneElement

import javax.ws.rs.WebApplicationException
import scala.collection.mutable

class OperatorUpdatesSpec
    extends DatabaseFlatSpec
    with ExecutionDatabaseTestSupport
    with LoneElement {

  private val wid = 8200
  private val owner = 8200
  private val stranger = 8201
  private val token = "Bearer token-of-the-user"

  private var unit: WorkflowComputingUnit = _
  private var executionId: Long = _

  override protected def onBeforeEach(): Unit = {
    insertUser(owner, "updates_spec_owner", "updates_spec_owner@example.com")
    insertUser(stranger, "updates_spec_stranger", "updates_spec_stranger@example.com")
    insertWorkflow(wid, "updates_spec")
    insertWorkflowOfUser(owner, wid)
    val version = insertWorkflowVersion(wid)
    unit = insertComputingUnit(owner, "updates_spec_unit")
    executionId =
      insertWorkflowExecution(version.getVid, owner, cuidOpt = Some(unit.getCuid)).getEid.toLong
  }

  override protected def cleanup(): Unit =
    cleanupWorkflowRecords(Seq(wid), uids = Seq(owner, stranger), includeComputingUnits = true)

  private def update: OperatorUpdate =
    OperatorUpdate(
      ExecutionIdentity(executionId),
      PhysicalOpIdentity(OperatorIdentity("udf"), "main"),
      OpExecWithCode("password = 'hunter2'", "python"),
      Some(RepositoryMounts(Set("dataset-1:abc")))
    )

  private val workflow: JsonNode =
    objectMapper.readTree("""{"operators": [{"operatorID": "udf", "code": "$k"}]}""")
  private val request = UpdateOperatorRequest("udf", workflow)

  /** The three services, which note what they are asked for, and then do what the parameters say. */
  private class Deployment(
      whenCompiling: => Unit = (),
      whenMounting: => Unit = (),
      whenUpdating: => Unit = ()
  ) {
    val compiled: mutable.Buffer[(UpdateRequest, String)] = mutable.Buffer()
    val mounted: mutable.Buffer[(Set[RepositoryMounts], Integer, String)] = mutable.Buffer()
    val updated: mutable.Buffer[(WorkflowComputingUnit, UpdateExecutionRequest, String)] =
      mutable.Buffer()

    private val compiler = new WorkflowCompilingClient {
      override def planFor(request: PlanRequest, authorization: String): String = fail()
      override def updateFor(request: UpdateRequest, authorization: String): String = {
        compiled += ((request, authorization))
        whenCompiling
        update.toJson
      }
    }
    private val units = new ComputingUnitClient {
      override def start(
          unit: WorkflowComputingUnit,
          request: StartExecutionRequest,
          authorization: String
      ): Unit = fail()
      override def update(
          unit: WorkflowComputingUnit,
          request: UpdateExecutionRequest,
          authorization: String
      ): Unit = {
        updated += ((unit, request, authorization))
        whenUpdating
      }
    }
    private val mounts: RepositoryMountClient = (repositories, cuid, authorization) => {
      updated shouldBe empty
      mounted += ((repositories.toSet, cuid, authorization))
      whenMounting
    }
    private val updates = new OperatorUpdates(compiler, mounts, units)

    def change(
        as: Int = owner,
        executionId: Long = executionId,
        request: UpdateOperatorRequest = request
    ): Unit = {
      val user = new User
      user.setUid(as)
      updates.change(ExecutionIdentity(executionId), request, user, token)
    }

    def refusalOf(change: => Unit): (Int, String) = {
      val refused = intercept[WebApplicationException](change)
      (refused.getResponse.getStatus, refused.getMessage)
    }
  }

  private def refused(status: Int, message: String): ServiceClient.Refused =
    new ServiceClient.Refused(status, message, objectMapper.createObjectNode())

  "OperatorUpdates" should "have the change compiled, and made on the unit of the execution" in {
    val deployment = new Deployment()

    deployment.change()

    deployment.compiled.loneElement shouldBe
      ((UpdateRequest(wid.toLong, executionId, "udf", workflow), token))
    val (updatedOn, sent, authorization) = deployment.updated.loneElement
    updatedOn.getCuid shouldBe unit.getCuid
    sent shouldBe UpdateExecutionRequest(update.toJson, unit.getCuid)
    authorization shouldBe token
  }

  it should "have mounted what the changed operator names, before the unit gets the change" in {
    val deployment = new Deployment()

    deployment.change()

    deployment.mounted.loneElement shouldBe
      ((update.repositoryMounts.toSet, unit.getCuid, token))
    deployment.updated should have size 1
  }

  it should "refuse a user who may not execute the workflow on the unit" in {
    val deployment = new Deployment()

    deployment.refusalOf(deployment.change(as = stranger)) shouldBe
      ((403, s"You have no access to workflow $wid."))
    insertWorkflowUserAccess(stranger, wid, PrivilegeEnum.WRITE)
    deployment.refusalOf(deployment.change(as = stranger)) shouldBe
      ((403, s"You have no write access to computing unit ${unit.getCuid}."))

    deployment.compiled shouldBe empty
    deployment.mounted shouldBe empty
    deployment.updated shouldBe empty
  }

  it should "refuse a request without a body" in {
    val deployment = new Deployment()
    deployment.refusalOf(deployment.change(request = null)) shouldBe
      ((400, "The request has no body."))
  }

  it should "refuse an execution that does not exist" in {
    val deployment = new Deployment()
    Seq(executionId + 1000, Long.MaxValue).foreach { missing =>
      deployment.refusalOf(deployment.change(executionId = missing)) shouldBe
        ((404, s"There is no execution $missing."))
    }
  }

  it should "answer why the operator cannot be changed like this, or not now" in {
    val notCompiled = new Deployment(whenCompiling = throw refused(400, "The code has an error."))
    notCompiled.refusalOf(notCompiled.change()) shouldBe ((400, "The code has an error."))
    notCompiled.updated shouldBe empty

    val notPaused = new Deployment(whenUpdating = throw refused(409, "It is not paused."))
    notPaused.refusalOf(notPaused.change()) shouldBe ((409, "It is not paused."))
  }

  it should "answer that a service of the deployment has failed" in {
    val broken = new Deployment(whenCompiling = throw refused(500, "It has been logged."))
    broken.refusalOf(broken.change()) shouldBe ((502, "It has been logged."))

    val without = new Deployment(whenMounting = throw refused(503, "Mounting is not enabled."))
    without.refusalOf(without.change()) shouldBe ((502, "Mounting is not enabled."))
    without.updated shouldBe empty

    def unanswered(timedOut: Boolean) =
      new ServiceClient.Unanswered(timedOut, "The computing unit is silent.", null)
    val late = new Deployment(whenUpdating = throw unanswered(timedOut = true))
    late.refusalOf(late.change()) shouldBe ((504, "The computing unit is silent."))
    val unreachable = new Deployment(whenUpdating = throw unanswered(timedOut = false))
    unreachable.refusalOf(unreachable.change()) shouldBe ((503, "The computing unit is silent."))
  }

  "UpdateExecutionRequest" should "not show the change when it is printed" in {
    UpdateExecutionRequest(update.toJson, 3).toString shouldBe
      "UpdateExecutionRequest(computingUnitId=3)"
  }
}
