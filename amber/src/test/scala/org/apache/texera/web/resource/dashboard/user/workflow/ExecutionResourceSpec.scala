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

import io.dropwizard.setup.Bootstrap
import org.apache.texera.amber.core.virtualidentity.ExecutionIdentity
import org.apache.texera.amber.core.workflow.{ExecutionMode, WorkflowSettings}
import org.apache.texera.amber.util.JSONUtils.objectMapper
import org.apache.texera.dao.jooq.generated.enums.UserRoleEnum
import org.apache.texera.dao.jooq.generated.tables.pojos.User
import org.apache.texera.web.model.http.request.execution.{
  CreateExecutionRequest,
  ReplayExecutionInfo,
  UpdateOperatorRequest
}
import org.apache.texera.web.service.execution.ExecutionCreator.WorkflowNotCompiled
import org.apache.texera.web.service.execution.{ExecutionCreator, OperatorUpdates}
import org.apache.texera.web.{InMemoryApi, TexeraWebApplication, TexeraWebConfiguration}
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.net.URI
import javax.ws.rs.{ForbiddenException, WebApplicationException}
import scala.collection.mutable

/**
  * What the routes read and answer. What they do is the business of ExecutionCreatorSpec and
  * OperatorUpdatesSpec.
  */
class ExecutionResourceSpec extends AnyFlatSpec with Matchers {

  private val user = new User
  user.setUid(5)
  user.setName("resource_spec")
  user.setEmail("resource_spec@example.com")
  user.setRole(UserRoleEnum.REGULAR)

  private case class Created(
      request: CreateExecutionRequest,
      user: User,
      authorization: String,
      requestUri: URI
  )

  private case class Changed(
      executionId: ExecutionIdentity,
      request: UpdateOperatorRequest,
      user: User,
      authorization: String
  )

  /** The routes, with services that note what they are asked for, and then do what is given. */
  private class Route(creating: => Long = fail(), changing: => Unit = fail()) {
    val created: mutable.Buffer[Created] = mutable.Buffer()
    val changed: mutable.Buffer[Changed] = mutable.Buffer()

    private val creator = new ExecutionCreator() {
      override def create(
          request: CreateExecutionRequest,
          user: User,
          authorization: String,
          requestUri: URI
      ): ExecutionIdentity = {
        created += Created(request, user, authorization, requestUri)
        ExecutionIdentity(creating)
      }
    }
    private val updates = new OperatorUpdates() {
      override def change(
          executionId: ExecutionIdentity,
          request: UpdateOperatorRequest,
          user: User,
          authorization: String
      ): Unit = {
        changed += Changed(executionId, request, user, authorization)
        changing
      }
    }
    private val mapper = {
      val application = new TexeraWebApplication
      val bootstrap = new Bootstrap[TexeraWebConfiguration](application)
      application.initialize(bootstrap)
      bootstrap.getObjectMapper
    }
    // Both are about executions, and have the same path.
    private val api = new InMemoryApi(
      mapper,
      new ExecutionResource(creator, updates),
      new WorkflowExecutionsResource()
    )

    def post(
        body: String,
        as: Option[User] = Some(user),
        path: String = "/executions"
    ): (Int, String) = {
      val (status, answer) = api.post(path, body, as)
      (status, answer.toString)
    }
  }

  // "$k" refers to a loop variable, where the limit is a number otherwise.
  private val logicalPlan =
    """{"operators": [{"operatorID": "limit-1", "operatorType": "Limit", "limit": "$k"}],
      | "links": [], "opsToViewResult": [], "opsToReuseResult": []}""".stripMargin

  "POST /api/executions" should "create the execution that the request describes" in {
    val route = new Route(42)

    route.post(s"""{
      "wid": 7, "computingUnitId": 3, "logicalPlan": $logicalPlan,
      "engineVersion": "1.4.0", "executionName": "first try",
      "workflowSettings": {"dataTransferBatchSize": 100, "executionMode": "MATERIALIZED"},
      "warehouseId": 9, "emailNotificationEnabled": true,
      "replayFromExecution": {"eid": 41, "interaction": "Replay_1"}
    }""") shouldBe (201, """{"eid":42}""")

    val created = route.created.head
    created.request shouldBe CreateExecutionRequest(
      wid = 7,
      computingUnitId = 3,
      logicalPlan = objectMapper.readTree(logicalPlan),
      engineVersion = "1.4.0",
      executionName = "first try",
      workflowSettings = Some(WorkflowSettings(100, ExecutionMode.MATERIALIZED)),
      warehouseId = Some(9),
      emailNotificationEnabled = true,
      replayFromExecution = Some(ReplayExecutionInfo(41L, "Replay_1"))
    )
    created.user.getUid shouldBe user.getUid
    created.authorization should startWith("Bearer ")
    created.requestUri shouldBe URI.create("http://texera.example.com:8080/api/executions")
  }

  it should "take the defaults for what the request leaves out" in {
    val route = new Route(42)

    route.post(
      s"""{"wid": 7, "computingUnitId": 3, "logicalPlan": $logicalPlan, "engineVersion": "1"}"""
    )

    route.created.head.request shouldBe CreateExecutionRequest(
      wid = 7,
      computingUnitId = 3,
      logicalPlan = objectMapper.readTree(logicalPlan),
      engineVersion = "1",
      executionName = "",
      workflowSettings = None,
      warehouseId = None,
      emailNotificationEnabled = false,
      replayFromExecution = None
    )
  }

  it should "answer the error of each operator of a workflow with errors" in {
    val errors = objectMapper.readTree("""{"limit-1": {"message": "The limit is negative."}}""")
    val route = new Route(throw new WorkflowNotCompiled("1 operator has an error.", errors))

    route.post("{}") shouldBe (
      400,
      """{"code":400,"message":"1 operator has an error.",""" +
        """"operatorErrors":{"limit-1":{"message":"The limit is negative."}}}"""
    )
  }

  it should "answer why else there is no execution" in {
    new Route(throw new ForbiddenException("You have no access to workflow 7."))
      .post("{}") shouldBe (403, """{"code":403,"message":"You have no access to workflow 7."}""")
    new Route(throw new WebApplicationException("The computing unit could not be reached.", 503))
      .post("{}") shouldBe
      (503, """{"code":503,"message":"The computing unit could not be reached."}""")
  }

  it should "only be there for users who are logged in and may execute workflows" in {
    val route = new Route(42)
    val inactive = new User
    inactive.setUid(6)
    inactive.setName("inactive")
    inactive.setRole(UserRoleEnum.INACTIVE)

    route.post("{}", as = None)._1 shouldBe 401
    route.post("{}", as = Some(inactive))._1 shouldBe 403

    route.created shouldBe empty
  }

  it should "refuse a body that is not a request" in {
    val route = new Route(42)

    Seq("not JSON", "[]", """{"wid": "seven"}""").foreach { body =>
      route.post(body)._1 shouldBe 400
    }

    route.created shouldBe empty
  }

  "POST /api/executions/{eid}/updates" should "change an operator of the execution" in {
    val route = new Route(changing = ())

    route.post(
      s"""{"operatorId": "limit-1", "logicalPlan": $logicalPlan}""",
      path = "/executions/42/updates"
    ) shouldBe ((204, ""))

    val Seq(Changed(executionId, request, as, authorization)) = route.changed.toSeq: @unchecked
    executionId shouldBe ExecutionIdentity(42)
    request shouldBe UpdateOperatorRequest("limit-1", objectMapper.readTree(logicalPlan))
    as.getUid shouldBe user.getUid
    authorization should startWith("Bearer ")
  }

  it should "answer why the operator cannot be changed" in {
    val route =
      new Route(changing = throw new WebApplicationException("The execution is not paused.", 409))
    route.post("{}", path = "/executions/42/updates") shouldBe
      ((409, """{"code":409,"message":"The execution is not paused."}"""))
  }

  it should "only be there for users who are logged in" in {
    val route = new Route(changing = ())
    route.post("{}", as = None, path = "/executions/42/updates")._1 shouldBe 401
    route.changed shouldBe empty
  }
}
