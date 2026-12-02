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

package org.apache.texera.web

import com.codahale.metrics.MetricRegistry
import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import io.dropwizard.auth.AuthValueFactoryProvider
import io.dropwizard.jersey.jackson.JacksonMessageBodyProvider
import io.dropwizard.jersey.validation.Validators
import io.dropwizard.setup.{Environment, ExceptionMapperBinder}
import org.apache.texera.auth.JwtAuth.{jwtClaims, jwtToken}
import org.apache.texera.auth.SessionUser
import org.apache.texera.dao.jooq.generated.tables.pojos.User
import org.apache.texera.web.auth.JwtAuth.setupJwtAuth
import org.glassfish.jersey.internal.MapPropertiesDelegate
import org.glassfish.jersey.server.filter.RolesAllowedDynamicFeature
import org.glassfish.jersey.server.{ApplicationHandler, ContainerRequest, ResourceConfig}

import java.io.{ByteArrayInputStream, ByteArrayOutputStream}
import java.net.URI
import java.nio.charset.StandardCharsets.UTF_8
import java.security.Principal
import javax.ws.rs.core.{MediaType, SecurityContext}
import scala.util.Try

object InMemoryApi {

  def tokenOf(user: User): String = jwtToken(jwtClaims(user))

  /** The `Authorization` header with the token that a user has from the login. */
  def authorizationOf(user: User): String = s"Bearer ${tokenOf(user)}"

  private val anonymous: SecurityContext = new SecurityContext {
    override def getUserPrincipal: Principal = null
    override def isUserInRole(role: String): Boolean = false
    override def isSecure: Boolean = false
    override def getAuthenticationScheme: String = null
  }
}

/**
  * The REST API of `resources` as our Dropwizard applications serve it, with its JSON, login tokens,
  * roles and errors, but without a port.
  *
  * @param mapper what the application reads and writes JSON with
  */
class InMemoryApi(mapper: ObjectMapper, resources: AnyRef*) {
  import InMemoryApi._

  private val handler: ApplicationHandler = {
    val environment =
      new Environment("test", mapper, Validators.newValidator(), new MetricRegistry(), null)
    setupJwtAuth(environment)
    val jersey = environment.jersey
    jersey.register(new AuthValueFactoryProvider.Binder[SessionUser](classOf[SessionUser]))
    jersey.register(classOf[RolesAllowedDynamicFeature])
    jersey.register(new JacksonMessageBodyProvider(mapper))
    jersey.register(new ExceptionMapperBinder(false))
    resources.foreach(resource => jersey.register(resource))
    new ApplicationHandler(new ResourceConfig(jersey.getResourceConfig))
  }

  /** The status that a POST of `body` is answered, and the JSON; missing when there is none. */
  def post(path: String, body: String, user: Option[User]): (Int, JsonNode) =
    postWith(user.map(authorizationOf), path, body)

  /** As `post`, with another `Authorization` header than that of a user. */
  def postWith(authorization: Option[String], path: String, body: String): (Int, JsonNode) =
    send("POST", path, authorization, body)

  /** As `post`, for a GET without a login. */
  def get(path: String): (Int, JsonNode) = send("GET", path, authorization = None, body = "")

  private def send(
      method: String,
      path: String,
      authorization: Option[String],
      body: String
  ): (Int, JsonNode) = {
    val request = new ContainerRequest(
      URI.create("http://texera.example.com:8080/api/"),
      URI.create(s"http://texera.example.com:8080/api$path"),
      method,
      anonymous,
      new MapPropertiesDelegate()
    )
    request.header("Content-Type", MediaType.APPLICATION_JSON)
    authorization.foreach(request.header("Authorization", _))
    request.setEntityStream(new ByteArrayInputStream(body.getBytes(UTF_8)))
    val answer = new ByteArrayOutputStream()
    val response = handler.apply(request, answer).get()
    // A request that the login stops is answered with plain text.
    (response.getStatus, Try(mapper.readTree(answer.toByteArray)).getOrElse(mapper.missingNode()))
  }
}
