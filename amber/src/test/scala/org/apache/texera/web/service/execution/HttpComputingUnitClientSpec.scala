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

import org.apache.texera.amber.util.JSONUtils.objectMapper
import org.apache.texera.common.config.ComputingUnitConfig
import org.apache.texera.dao.jooq.generated.enums.{UserRoleEnum, WorkflowComputingUnitTypeEnum}
import org.apache.texera.dao.jooq.generated.tables.pojos.{User, WorkflowComputingUnit}
import org.apache.texera.web.model.http.request.execution.{
  StartExecutionRequest,
  UpdateExecutionRequest
}
import org.apache.texera.web.InMemoryApi
import org.apache.texera.web.auth.ComputingUnitToken
import org.apache.texera.web.service.execution.StubService.Answer
import org.scalatest.LoneElement
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.net.URI
import scala.util.Using

class HttpComputingUnitClientSpec extends AnyFlatSpec with Matchers with LoneElement {

  private val token = {
    val user = new User
    user.setUid(7)
    user.setName("ada")
    user.setEmail("ada@example.com")
    user.setRole(UserRoleEnum.REGULAR)
    InMemoryApi.authorizationOf(user)
  }
  private val start = StartExecutionRequest("""{"formatVersion":1}""", computingUnitId = 3)

  private def unit(unitType: WorkflowComputingUnitTypeEnum, uri: String): WorkflowComputingUnit = {
    val unit = new WorkflowComputingUnit
    unit.setCuid(3)
    unit.setType(unitType)
    unit.setUri(uri)
    unit
  }
  private def local(uri: String) = unit(WorkflowComputingUnitTypeEnum.local, uri)
  private def kubernetes(uri: String) = unit(WorkflowComputingUnitTypeEnum.kubernetes, uri)

  "HttpComputingUnitClient" should "start an execution on a unit" in {
    Using.resource(new StubService(_ => Answer(204))) { service =>
      new HttpComputingUnitClient().start(
        kubernetes(service.endpoint.getAuthority),
        start.copy(catalogToken = Some("token-of-the-execution")),
        token
      )

      val request = service.requests.loneElement
      (request.method, request.path) shouldBe (("POST", "/api/execution/start"))
      request.body shouldBe objectMapper
        .createObjectNode()
        .put("plan", """{"formatVersion":1}""")
        .put("computingUnitId", 3)
        .put("catalogToken", "token-of-the-execution")
      noException should be thrownBy ComputingUnitToken.require(request.authorization, 3)
    }
  }

  it should "leave out what a request does not have" in {
    Using.resource(new StubService(_ => Answer(204))) { service =>
      new HttpComputingUnitClient(service.endpoint).start(local("anywhere"), start, token)

      val sent = service.requests.head.body
      sent shouldBe
        objectMapper
          .createObjectNode()
          .put("plan", """{"formatVersion":1}""")
          .put("computingUnitId", 3)
    }
  }

  it should "change an operator of an execution on a unit" in {
    Using.resource(new StubService(_ => Answer(204))) { service =>
      new HttpComputingUnitClient().update(
        kubernetes(service.endpoint.getAuthority),
        UpdateExecutionRequest("""{"formatVersion":1}""", computingUnitId = 3),
        token
      )

      val request = service.requests.loneElement
      (request.method, request.path) shouldBe (("POST", "/api/execution/update"))
      request.body shouldBe objectMapper
        .createObjectNode()
        .put("update", """{"formatVersion":1}""")
        .put("computingUnitId", 3)
      noException should be thrownBy ComputingUnitToken.require(request.authorization, 3)
    }
  }

  it should "reach a unit on Kubernetes where it was recorded to be" in {
    val client = new HttpComputingUnitClient(URI.create("http://local-unit:8085"))

    client.endpointOf(kubernetes("computing-unit-3.units.pool.svc.cluster.local:8085")) shouldBe
      URI.create("http://computing-unit-3.units.pool.svc.cluster.local:8085")
    client.endpointOf(kubernetes(" https://unit.example.com ")) shouldBe
      URI.create("https://unit.example.com")
  }

  it should "reach every local unit at the address of the deployment, not at the one of the user" in {
    new HttpComputingUnitClient(URI.create("http://local-unit:8085"))
      .endpointOf(local("http://somewhere.else.example.com")) shouldBe
      URI.create("http://local-unit:8085")
    new HttpComputingUnitClient().endpointOf(local("")) shouldBe
      URI.create(ComputingUnitConfig.localComputingUnitEndpoint)
  }

  it should "say that a unit has no address yet" in {
    // The computing unit manager records the address when it creates the pod.
    Seq("", " ", null).foreach { uri =>
      val unreachable = intercept[ServiceClient.Unanswered] {
        new HttpComputingUnitClient().start(kubernetes(uri), start, token)
      }
      unreachable.timedOut shouldBe false
      unreachable.getMessage shouldBe "The computing unit has no address yet."
    }
  }

  it should "say that a unit is of an earlier version when it does not know the route" in {
    Using.resource(new StubService(_ => Answer(404, """{"code": 404, "message": "Not Found"}"""))) {
      service =>
        val client = new HttpComputingUnitClient(service.endpoint)
        val message =
          "The computing unit is of an earlier version, which cannot do this. Please create a new one."
        the[ServiceClient.Refused] thrownBy client.start(
          local(""),
          start,
          token
        ) should have message
          message
        the[ServiceClient.Refused] thrownBy
          client.update(local(""), UpdateExecutionRequest("", 3), token) should have message message
    }
  }

  it should "pass on why a unit does not start an execution" in {
    val error = """{"code": 409, "message": "Execution 5 was already started."}"""
    Using.resource(new StubService(_ => Answer(409, error))) { service =>
      val refused = intercept[ServiceClient.Refused] {
        new HttpComputingUnitClient(service.endpoint).start(local(""), start, token)
      }
      (refused.status, refused.getMessage) shouldBe (409, "Execution 5 was already started.")
    }
  }

  "StartExecutionRequest" should "not show the plan or the token when it is printed" in {
    val printed = start.copy(plan = "pässword", catalogToken = Some("token")).toString

    printed shouldBe "StartExecutionRequest(computingUnitId=3)"
  }
}
