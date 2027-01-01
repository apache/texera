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

package org.apache.texera.service

import org.apache.texera.auth.{RoleAnnotationEnforcer, UnauthorizedExceptionMapper}
import org.apache.texera.service.AccessControlServiceRunSpec.SpecPayload
import org.apache.texera.service.activity.UserActivityEventListener
import org.apache.texera.service.resource.{
  AccessControlResource,
  ComputingUnitMountResource,
  HealthCheckResource,
  LiteLLMModelsResource,
  LiteLLMProxyResource
}
import org.glassfish.jersey.server.filter.RolesAllowedDynamicFeature
import org.mockito.ArgumentMatchers.isA
import org.mockito.Mockito.verify
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

class AccessControlServiceRunSpec extends AnyFlatSpec with Matchers with ServiceRunBehaviors {

  "AccessControlService.run" should "register UserActivityEventListener on the Jersey environment" in {
    val Wiring(jersey, _, _) = runMocked(new AccessControlService)

    verify(jersey).register(classOf[HealthCheckResource])
    verify(jersey).register(classOf[AccessControlResource])
    verify(jersey).register(classOf[LiteLLMProxyResource])
    verify(jersey).register(classOf[LiteLLMModelsResource])
    verify(jersey).register(classOf[ComputingUnitMountResource])
    verify(jersey).register(isA(classOf[UserActivityEventListener]))
    verify(jersey).register(classOf[UnauthorizedExceptionMapper])
    // Without this feature Jersey ignores @RolesAllowed on the LiteLLM proxies.
    verify(jersey).register(classOf[RolesAllowedDynamicFeature])
    verify(jersey).setUrlPattern("/api/*")
  }

  // Every endpoint this service registers declares @RolesAllowed/@PermitAll/@DenyAll.
  "AccessControlService's registered resources" should "all declare access control" in {
    RoleAnnotationEnforcer.findUnannotatedEndpoints(
      Seq(
        classOf[AccessControlResource],
        classOf[LiteLLMProxyResource],
        classOf[LiteLLMModelsResource],
        classOf[ComputingUnitMountResource],
        classOf[HealthCheckResource]
      )
    ) shouldBe empty
  }

  // --- initialize() ---

  private lazy val initialized = pooledInitialize(new AccessControlService)

  "AccessControlService.initialize" should behave like substitutingInitialize(initialized.bootstrap)

  it should "register the Scala module on Dropwizard's object mapper" in {
    assertScalaModule(
      initialized.bootstrap.getObjectMapper,
      SpecPayload("user@example.com", Map("read" -> Some(Seq(1, 2)), "write" -> None)),
      """{"userEmail":"user@example.com","grantedAccess":{"read":[1,2],"write":null}}"""
    )
  }

  it should behave like poolOpeningInitialize(initialized)
}

object AccessControlServiceRunSpec {

  /** Stands in for the payloads this service returns: camelCase names, a Map, a Seq and an Option. */
  final case class SpecPayload(userEmail: String, grantedAccess: Map[String, Option[Seq[Int]]])
}
