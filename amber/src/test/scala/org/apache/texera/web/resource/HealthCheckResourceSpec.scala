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

import javax.ws.rs.ServiceUnavailableException
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

class HealthCheckResourceSpec extends AnyFlatSpec with Matchers {

  // The /healthcheck endpoint is what readiness probes hit. On success the
  // contract is still an exact `{"status": "ok"}` JSON body, so deployment
  // manifests need no change; the new behavior is only the failure path.
  "HealthCheckResource.healthCheck" should "return the canonical status map when the database answers" in {
    new HealthCheckResource(() => ()).healthCheck shouldBe Map("status" -> "ok")
  }

  it should "report 503 when the database check fails" in {
    val resource =
      new HealthCheckResource(() => throw new RuntimeException("database down"))
    val thrown = intercept[ServiceUnavailableException] {
      resource.healthCheck
    }
    thrown.getResponse.getStatus shouldBe 503
  }
}
