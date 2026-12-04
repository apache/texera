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
import org.apache.texera.web.service.execution.StubService.Answer
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.net.{InetAddress, ServerSocket, URI}
import java.util.concurrent.CountDownLatch
import scala.concurrent.duration.DurationInt
import scala.util.Using

class ServiceClientSpec extends AnyFlatSpec with Matchers {

  private val client = new ServiceClient("The test service")
  private val body = objectMapper.createObjectNode().put("secret", "pässword")
  private val noHeaders = Map.empty[String, String]

  private def post(uri: URI, headers: Map[String, String] = noHeaders) =
    client.post(uri, body, headers, 10.seconds)

  "ServiceClient" should "post the JSON with the headers, and answer the JSON of the service" in {
    Using.resource(new StubService(_ => Answer(201, """{"eid": 5}"""))) { service =>
      post(service.endpoint.resolve("/api/thing"), Map("Authorization" -> "Bearer x"))
        .get("eid")
        .asInt() shouldBe 5

      service.requests shouldBe List(
        StubService.Request("POST", "/api/thing", "Bearer x", body)
      )
    }
  }

  it should "answer a missing node when the service answers nothing" in {
    Using.resource(new StubService(_ => Answer(204))) { service =>
      post(service.endpoint).isMissingNode shouldBe true
    }
  }

  it should "fail with the status, message and JSON of an error" in {
    val error =
      """{"code": 400, "message": "The limit is negative.", "operatorErrors": {"a": {}}}"""
    Using.resource(new StubService(_ => Answer(400, error))) { service =>
      val refused = intercept[ServiceClient.Refused](post(service.endpoint))

      refused.status shouldBe 400
      refused.getMessage shouldBe "The limit is negative."
      refused.answer.get("operatorErrors").has("a") shouldBe true
    }
  }

  it should "name the service and the status of an error that says nothing" in {
    Seq("", "<html>502 Bad Gateway</html>", "[]", """{"message": " "}""", """{"code": 502}""")
      .foreach { answer =>
        Using.resource(new StubService(_ => Answer(502, answer))) { service =>
          val refused = intercept[ServiceClient.Refused](post(service.endpoint))
          (refused.status, refused.getMessage) shouldBe (502, "The test service answered 502.")
        }
      }
  }

  it should "say that a service cannot be reached" in {
    // A port that was free a moment ago, where nobody listens.
    val port =
      Using.resource(new ServerSocket(0, 1, InetAddress.getLoopbackAddress))(_.getLocalPort)

    Seq(s"http://127.0.0.1:$port", "http://no-such-host.invalid:1").foreach { address =>
      val unreachable = intercept[ServiceClient.Unanswered](post(URI.create(address)))
      unreachable.timedOut shouldBe false
      unreachable.getMessage shouldBe "The test service could not be reached."
    }
  }

  it should "say that a service does not answer in time" in {
    val done = new CountDownLatch(1)
    Using.resource(new StubService(_ => { done.await(); Answer(200, "{}") })) { service =>
      val late = intercept[ServiceClient.Unanswered] {
        client.post(service.endpoint, body, noHeaders, 200.millis)
      }
      done.countDown()

      late.timedOut shouldBe true
      late.getMessage shouldBe "The test service did not answer within 200 milliseconds."
    }
  }

  it should "not put what it sends or gets into an error" in {
    // The body of a request and of an answer can hold a physical plan with a password.
    Using.resource(new StubService(_ => Answer(500, """{"plan": "pässword"}"""))) { service =>
      val refused = intercept[ServiceClient.Refused](post(service.endpoint))
      refused.toString should not include "pässword"
    }
  }
}
