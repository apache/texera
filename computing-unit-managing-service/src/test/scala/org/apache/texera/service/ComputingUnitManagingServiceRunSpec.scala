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
import org.apache.texera.auth.RoleAnnotationEnforcer
import org.apache.texera.common.config.StorageConfig
import org.apache.texera.dao.SqlServer
import org.apache.texera.service.ComputingUnitManagingServiceRunSpec.SpecPayload
import org.apache.texera.service.resource.{
  AdminComputingUnitResource,
  ComputingUnitAccessResource,
  ComputingUnitManagingResource,
  HealthCheckResource
}
import org.glassfish.jersey.server.filter.RolesAllowedDynamicFeature
import org.mockito.ArgumentMatchers.isA
import org.mockito.Mockito.verify
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.sql.DriverManager

class ComputingUnitManagingServiceRunSpec
    extends AnyFlatSpec
    with Matchers
    with ServiceRunBehaviors {

  // Booting the service opens a real connection pool, so this path is only exercisable where
  // Postgres is provisioned at the configured JDBC URL (as in CI).
  private def databaseReachable: Boolean =
    try {
      DriverManager
        .getConnection(
          StorageConfig.jdbcUrl,
          StorageConfig.jdbcUsername,
          StorageConfig.jdbcPassword
        )
        .close()
      true
    } catch {
      case _: Throwable => false
    }

  // Every endpoint this service registers declares @RolesAllowed/@PermitAll/@DenyAll.
  "ComputingUnitManagingService's registered resources" should "all declare access control" in {
    RoleAnnotationEnforcer.findUnannotatedEndpoints(
      Seq(
        classOf[ComputingUnitManagingResource],
        classOf[ComputingUnitAccessResource],
        classOf[AdminComputingUnitResource],
        classOf[HealthCheckResource]
      )
    ) shouldBe empty
  }

  "ComputingUnitManagingService.run" should "register the admin resource on the Jersey environment" in {
    assume(
      databaseReachable,
      "run() requires a reachable Postgres at the configured JDBC URL (provided in CI)"
    )

    try {
      val Wiring(jersey, _, _) = runMocked(new ComputingUnitManagingService)

      verify(jersey).register(isA(classOf[ComputingUnitManagingResource]))
      verify(jersey).register(isA(classOf[ComputingUnitAccessResource]))
      verify(jersey).register(isA(classOf[AdminComputingUnitResource]))
      verify(jersey).setUrlPattern("/api/*")
      // Without these two, Jersey never enforces AdminComputingUnitResource's
      // @RolesAllowed(ADMIN) and the cross-user listing is readable by any authenticated user.
      verify(jersey).register(isA(classOf[AuthDynamicFeature]))
      verify(jersey).register(classOf[RolesAllowedDynamicFeature])
    } finally {
      // run() calls SqlServer.initConnection, which opens a real HikariCP pool against the
      // configured JDBC URL. Close it so the pool's threads/connections don't outlive this suite
      // in the shared forked JVM. Swallowed because run() may have failed before initConnection,
      // and a throw here would mask that failure.
      try SqlServer.getInstance().close()
      catch { case _: Throwable => () }
    }
  }

  // --- initialize() ---
  // Unlike run(), initialize() opens no connection pool: Dropwizard's Bootstrap only allocates
  // in-memory scaffolding (an object mapper, a metric registry, a file-reading configuration
  // source provider), so these run everywhere, with no database and no port.

  "ComputingUnitManagingService.initialize" should behave like substitutingInitialize(
    initializedBootstrap(new ComputingUnitManagingService)
  )

  it should "register the Scala module on Dropwizard's object mapper" in {
    assertScalaModule(
      initializedBootstrap(new ComputingUnitManagingService).getObjectMapper,
      SpecPayload("cu-1", Map("running" -> Some(Seq(1, 2)), "terminated" -> None)),
      """{"unitName":"cu-1","unitAccess":{"running":[1,2],"terminated":null}}"""
    )
  }
}

object ComputingUnitManagingServiceRunSpec {

  /** Stands in for the payloads this service returns: camelCase names, a Map, a Seq and an Option. */
  final case class SpecPayload(unitName: String, unitAccess: Map[String, Option[Seq[Int]]])
}
