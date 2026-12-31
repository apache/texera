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

import io.dropwizard.auth.AuthDynamicFeature
import org.apache.texera.auth.UnauthorizedExceptionMapper
import org.apache.texera.service.NotebookMigrationServiceRunSpec.SpecPayload
import org.apache.texera.service.resource.{HealthCheckResource, NotebookMigrationResource}
import org.glassfish.jersey.server.filter.RolesAllowedDynamicFeature
import org.mockito.ArgumentMatchers.isA
import org.mockito.Mockito.verify
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

class NotebookMigrationServiceRunSpec extends AnyFlatSpec with Matchers with ServiceRunBehaviors {

  "NotebookMigrationService.run" should "register the resources and the JWT auth stack on the Jersey environment" in {
    val Wiring(jersey, _, _) = runMocked(new NotebookMigrationService)

    verify(jersey).setUrlPattern("/api/*")
    verify(jersey).register(classOf[HealthCheckResource])
    verify(jersey).register(classOf[NotebookMigrationResource])
    // Auth stack from registerAuthFeatures — without these, @RolesAllowed / @Auth are ignored.
    verify(jersey).register(isA(classOf[AuthDynamicFeature]))
    verify(jersey).register(classOf[UnauthorizedExceptionMapper])
    verify(jersey).register(classOf[RolesAllowedDynamicFeature])
  }

  // --- initialize() ---

  private lazy val initialized = pooledInitialize(new NotebookMigrationService)

  "NotebookMigrationService.initialize" should behave like substitutingInitialize(
    initialized.bootstrap
  )

  it should "register the Scala module on Dropwizard's object mapper" in {
    assertScalaModule(
      initialized.bootstrap.getObjectMapper,
      SpecPayload("notebook.ipynb", Map("migrated" -> Some(Seq(1, 2)), "failed" -> None)),
      """{"notebookName":"notebook.ipynb","cellOutcomes":{"migrated":[1,2],"failed":null}}"""
    )
  }

  it should behave like poolOpeningInitialize(initialized)
}

object NotebookMigrationServiceRunSpec {

  /** Stands in for the payloads this service returns: camelCase names, a Map, a Seq and an Option. */
  final case class SpecPayload(notebookName: String, cellOutcomes: Map[String, Option[Seq[Int]]])
}
