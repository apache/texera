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

import org.apache.texera.amber.core.workflow.RepositoryMounts
import org.apache.texera.amber.util.JSONUtils.objectMapper
import org.apache.texera.web.service.execution.StubService.{Answer, Request}
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import scala.util.Using

class HttpRepositoryMountClientSpec extends AnyFlatSpec with Matchers {

  private val token = "Bearer token-of-the-user"

  private def mountRequest(repository: String, commit: String): Request =
    Request(
      "POST",
      "/api/mounts/7",
      token,
      objectMapper.readTree(s"""{"repositoryName": "$repository", "commitHash": "$commit"}""")
    )

  "HttpRepositoryMountClient" should
    "ask once for each dataset and model, with the token of the user" in {
    Using.resource(new StubService(_ => Answer(200, """{"mountPath": "/mnt/x"}"""))) { service =>
      new HttpRepositoryMountClient(service.endpoint).mount(
        Seq(
          RepositoryMounts(Set("dataset-1:d4t4", "model-1:m0d3l")),
          RepositoryMounts(Set("dataset-1:d4t4", "dataset-1:n3w3r"))
        ),
        7,
        token
      )

      service.requests should contain theSameElementsAs Seq(
        mountRequest("dataset-1", "d4t4"),
        mountRequest("dataset-1", "n3w3r"),
        mountRequest("model-1", "m0d3l")
      )
    }
  }

  it should "ask for nothing when there is nothing to mount" in {
    Using.resource(new StubService(_ => Answer(503))) { service =>
      new HttpRepositoryMountClient(service.endpoint).mount(Seq.empty, 7, token)
      service.requests shouldBe empty
    }
  }

  it should "pass on why something cannot be mounted" in {
    val error = """{"code": 503, "message": "Repository mounting is not enabled here."}"""
    Using.resource(new StubService(_ => Answer(503, error))) { service =>
      intercept[ServiceClient.Refused] {
        new HttpRepositoryMountClient(service.endpoint)
          .mount(Seq(RepositoryMounts(Set("dataset-1:d4t4"))), 7, token)
      }.getMessage shouldBe "Repository mounting is not enabled here."
    }
  }
}
