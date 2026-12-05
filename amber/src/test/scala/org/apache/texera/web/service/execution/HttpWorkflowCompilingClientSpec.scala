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

import org.apache.texera.amber.core.workflow.{ExecutionMode, WorkflowSettings}
import org.apache.texera.amber.util.JSONUtils.objectMapper
import org.apache.texera.web.service.execution.StubService.{Answer, Request}
import org.apache.texera.web.service.execution.WorkflowCompilingClient.{PlanRequest, UpdateRequest}
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import scala.util.Using

class HttpWorkflowCompilingClientSpec extends AnyFlatSpec with Matchers {

  private val token = "Bearer token-of-the-user"
  private val request = PlanRequest(
    workflowId = 7,
    executionId = 42,
    warehouse = Some("user-1-2"),
    WorkflowSettings(dataTransferBatchSize = 100, ExecutionMode.MATERIALIZED),
    objectMapper.readTree("""{"operators": [{"operatorID": "limit-1", "limit": "$k"}]}""")
  )

  "HttpWorkflowCompilingClient" should "ask for the plan of an execution, with the token of the user" in {
    Using.resource(new StubService(_ => Answer(200, """{"plan": "{\"formatVersion\":1}"}"""))) {
      service =>
        new HttpWorkflowCompilingClient(service.endpoint).planFor(request, token) shouldBe
          """{"formatVersion":1}"""

        service.requests shouldBe List(
          Request(
            "POST",
            "/api/compile/run",
            token,
            objectMapper.readTree("""{
              "workflowId": 7,
              "executionId": 42,
              "warehouse": "user-1-2",
              "settings": {"dataTransferBatchSize": 100, "executionMode": "MATERIALIZED"},
              "logicalPlan": {"operators": [{"operatorID": "limit-1", "limit": "$k"}]}
            }""")
          )
        )
    }
  }

  it should "name no warehouse for an execution that writes into the shared one" in {
    Using.resource(new StubService(_ => Answer(200, """{"plan": ""}"""))) { service =>
      new HttpWorkflowCompilingClient(service.endpoint)
        .planFor(request.copy(warehouse = None), token)

      service.requests.head.body.has("warehouse") shouldBe false
    }
  }

  it should "fail when the answer has no plan" in {
    Seq("{}", "", """{"plan": null}""", """{"plan": {"formatVersion": 1}}""").foreach { answer =>
      Using.resource(new StubService(_ => Answer(200, answer))) { service =>
        intercept[IllegalStateException] {
          new HttpWorkflowCompilingClient(service.endpoint).planFor(request, token)
        }.getMessage shouldBe "The Workflow Compiling Service answered without a plan."
      }
    }
  }

  it should "ask what a changed operator executes, with the token of the user" in {
    Using.resource(new StubService(_ => Answer(200, """{"update": "{\"formatVersion\":1}"}"""))) {
      service =>
        new HttpWorkflowCompilingClient(service.endpoint)
          .updateFor(UpdateRequest(7, 42, "limit-1", request.logicalPlan), token) shouldBe
          """{"formatVersion":1}"""

        service.requests shouldBe List(
          Request(
            "POST",
            "/api/compile/update",
            token,
            objectMapper.readTree("""{
              "workflowId": 7,
              "executionId": 42,
              "operatorId": "limit-1",
              "logicalPlan": {"operators": [{"operatorID": "limit-1", "limit": "$k"}]}
            }""")
          )
        )
    }
  }

  it should "pass on the errors of the operators" in {
    val error = """{"code": 400, "message": "1 error", "operatorErrors": {"limit-1": {}}}"""
    Using.resource(new StubService(_ => Answer(400, error))) { service =>
      val refused = intercept[ServiceClient.Refused] {
        new HttpWorkflowCompilingClient(service.endpoint).planFor(request, token)
      }
      refused.status shouldBe 400
      refused.answer.get("operatorErrors").has("limit-1") shouldBe true
    }
  }
}
