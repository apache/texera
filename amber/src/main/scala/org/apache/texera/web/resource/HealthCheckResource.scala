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

import org.apache.texera.dao.SqlServer

import javax.ws.rs.core.MediaType
import javax.ws.rs.{GET, Path, Produces, ServiceUnavailableException}
import scala.util.control.NonFatal

/**
  * Liveness/readiness endpoint for the webserver. The check is only meaningful
  * if it fails when the webserver cannot do its job, and the webserver cannot
  * serve anything without the database, so the endpoint verifies a real
  * database round-trip before reporting healthy. The database probe is
  * constructor-injected so it can be stubbed in tests.
  */
@Path("/healthcheck")
@Produces(Array(MediaType.APPLICATION_JSON))
class HealthCheckResource(databaseCheck: () => Unit) {

  def this() = this(HealthCheckResource.defaultDatabaseCheck)

  @GET
  def healthCheck: Map[String, String] = {
    try databaseCheck()
    catch {
      case NonFatal(_) =>
        // 503 so readiness probes take the webserver out of rotation instead of
        // a misleading 200 while the database is unreachable.
        throw new ServiceUnavailableException("database is not reachable")
    }
    Map("status" -> "ok")
  }
}

object HealthCheckResource {

  /** Borrow a pooled connection and run the cheapest query that proves the
    * database answered. Throws if the pool cannot hand out a live connection.
    */
  private def defaultDatabaseCheck(): Unit =
    SqlServer.getInstance().createDSLContext().selectOne().fetch()
}
