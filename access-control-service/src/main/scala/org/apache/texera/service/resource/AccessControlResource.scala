// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package org.apache.texera.service.resource

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.module.scala.DefaultScalaModule
import com.typesafe.scalalogging.LazyLogging
import jakarta.annotation.security.{PermitAll, RolesAllowed}
import jakarta.ws.rs.client.{Client, ClientBuilder, Entity}
import jakarta.ws.rs.core._
import jakarta.ws.rs.{Consumes, DELETE, GET, PATCH, POST, PUT, Path, Produces}
import org.apache.texera.auth.JwtParser.parseToken
import org.apache.texera.auth.SessionUser
import org.apache.texera.auth.util.{ComputingUnitAccess, HeaderField}
import org.apache.texera.common.config.{GuiConfig, KubernetesConfig, LLMConfig}
import org.apache.texera.dao.SqlServer
import org.apache.texera.dao.jooq.generated.enums.{PrivilegeEnum, UserRoleEnum}
import org.apache.texera.dao.jooq.generated.tables.daos.{UserJupyterDao, WorkflowComputingUnitDao}

import java.net.{URI, URLDecoder}
import java.nio.charset.StandardCharsets
import java.util.Optional
import scala.jdk.CollectionConverters.{CollectionHasAsScala, MapHasAsScala}
import scala.util.matching.Regex

object AccessControlResource extends LazyLogging {

  private val mapper: ObjectMapper = new ObjectMapper().registerModule(DefaultScalaModule)

  // Regex for the paths that require authorization
  private val wsapiWorkflowWebsocket: Regex = """.*/wsapi/workflow-websocket.*""".r
  private val apiExecutionsStats: Regex = """.*/api/executions/[0-9]+/stats/[0-9]+.*""".r
  private val apiExecutionsResultExport: Regex = """.*/api/executions/result/export.*""".r
  private val pveRoute: Regex = """^/?(?:auth/)?(?:api/|wsapi/)?pve(?:/.*)?$""".r
  // Agent service: authenticate any /api/agents request (Phase 1 — see #5561).
  private val apiAgents: Regex = """^/?(?:auth/)?api/agents(?:/.*)?$""".r
  // Path patterns whose cuid lives in the URL path rather than the query string.
  private val pvePvesCuidPath: Regex = """^/?(?:auth/)?(?:api/|wsapi/)?pve/pves/([0-9]+)$""".r
  private val pvePackagesCuidPath: Regex =
    """^/?(?:auth/)?(?:api/|wsapi/)?pve/([0-9]+)/[^/]+/packages/.+$""".r
  // Per-user JupyterLab. The uid is in the path because a browser cannot attach Texera
  // credentials to the requests Jupyter's own scripts make, so it is the only place the
  // owner can be read from.
  private val jupyterPath: Regex = jupyterPathRegex(KubernetesConfig.jupyterBaseUrl)

  // Built from the same setting the gateway route and the pods are rendered from, so the
  // prefix cannot be honoured in one place and not another. Quoted: it is a path, not a
  // pattern.
  private[texera] def jupyterPathRegex(basePath: String): Regex = {
    val prefix = basePath.stripPrefix("/").stripSuffix("/")
    ("^/?(?:auth/)?" + Regex.quote(prefix) + "/([0-9]+)(?:/.*)?$").r
  }

  /**
    * Authorize the request based on the path and headers.
    * @param uriInfo URI sent by Envoy or API Gateway
    * @param headers HTTP headers sent by Envoy or API Gateway which include
    *                headers sent by the client (browser)
    * @return HTTP Response with appropriate status code and headers
    */
  def authorize(
      uriInfo: UriInfo,
      headers: HttpHeaders,
      bodyOpt: Option[String] = None
  ): Response = {
    val path = uriInfo.getPath
    logger.info(s"Authorizing request for path: $path")

    path match {
      case jupyterPath(uid) => routeToJupyter(uid)
      case wsapiWorkflowWebsocket() | apiExecutionsStats() | apiExecutionsResultExport() |
          pveRoute() =>
        checkComputingUnitAccess(uriInfo, headers, bodyOpt)
      case apiAgents() =>
        checkAgentAccess(uriInfo, headers, bodyOpt)
      case _ =>
        logger.warn(s"No authorization logic for path: $path. Denying access.")
        Response.status(Response.Status.FORBIDDEN).build()
    }
  }

  /**
    * Resolve which JupyterLab pod a request belongs to. This routes; it does not authorize.
    *
    * Jupyter is loaded in an iframe and then issues its own requests for assets, contents and
    * kernel websockets. None of those can carry a Texera token, and there is no session cookie
    * to fall back on, so the caller cannot be authenticated per request. What protects one
    * user's notebooks from another is the per-user Jupyter token, which is derived from a
    * server-held secret and is unguessable; reaching the right pod without it yields a 403 from
    * Jupyter itself. Cross-pod traffic is blocked separately by a NetworkPolicy.
    */
  private def routeToJupyter(uid: String): Response = {
    // Envoy routes on an authority, so the scheme and base path are stripped off. The parse
    // stays inside the guard so a malformed row is denied rather than raised as a 500.
    val authority =
      try {
        val dao = new UserJupyterDao(SqlServer.getInstance().createDSLContext().configuration())
        Option(dao.fetchOneByUid(uid.toInt))
          .map(row => new URI(row.getInternalUrl).getAuthority)
          .filter(a => a != null && a.nonEmpty)
      } catch {
        case e: Exception =>
          logger.error(s"Failed to resolve the Jupyter registered for user $uid", e)
          return Response.status(Response.Status.FORBIDDEN).build()
      }

    authority match {
      case Some(host) =>
        logger.info(s"Routing Jupyter for user $uid to recorded host: $host")
        Response.ok().header("Host", host).build()
      case None =>
        logger.warn(s"Refusing Jupyter for user $uid: no usable Jupyter address is registered")
        Response.status(Response.Status.FORBIDDEN).build()
    }
  }

  // Extract the bearer token from the access-token query param, the
  // Authorization header, or a "token" field in the body (in that order).
  private def extractBearerToken(
      uriInfo: UriInfo,
      headers: HttpHeaders,
      bodyOpt: Option[String]
  ): String = {
    val qToken = Option(uriInfo.getQueryParameters().getFirst("access-token"))
      .map(_.trim)
      .filter(_.nonEmpty)
    val hToken = Option(headers.getRequestHeader("Authorization"))
      .flatMap(_.asScala.headOption)
      .map(_.replaceFirst("(?i)^Bearer\\s+", "")) // case-insensitive "Bearer "
      .map(_.trim)
      .filter(_.nonEmpty)
    val bToken = bodyOpt.flatMap(extractTokenFromBody)
    qToken.orElse(hToken).orElse(bToken).getOrElse("")
  }

  // Phase 1 agent authorization: authenticate the JWT and require a
  // REGULAR/ADMIN role (mirrors `isAuthorizedRole` in agent-service/src/server.ts;
  // change the two together). Per-agent ownership is enforced in agent-service; on
  // success, return the user identity headers (only the k8s gateway forwards them).
  private def checkAgentAccess(
      uriInfo: UriInfo,
      headers: HttpHeaders,
      bodyOpt: Option[String]
  ): Response = {
    val token = extractBearerToken(uriInfo, headers, bodyOpt)
    val userSession: Optional[SessionUser] =
      try parseToken(token)
      catch {
        case e: Exception =>
          logger.error(s"Failed parsing token for agent request: $e")
          Optional.empty()
      }

    if (userSession.isEmpty) {
      return Response.status(Response.Status.UNAUTHORIZED).build()
    }

    val user = userSession.get()
    if (!(user.isRoleOf(UserRoleEnum.REGULAR) || user.isRoleOf(UserRoleEnum.ADMIN))) {
      return Response.status(Response.Status.FORBIDDEN).build()
    }

    Response
      .ok()
      .header(HeaderField.UserId, user.getUid.toString)
      .header(HeaderField.UserName, user.getName)
      .header(HeaderField.UserEmail, user.getEmail)
      .build()
  }

  private def checkComputingUnitAccess(
      uriInfo: UriInfo,
      headers: HttpHeaders,
      bodyOpt: Option[String]
  ): Response = {
    val queryParams: Map[String, String] = uriInfo
      .getQueryParameters()
      .asScala
      .view
      .mapValues(values => values.asScala.headOption.getOrElse(""))
      .toMap

    logger.info(
      s"Request URI: ${uriInfo.getRequestUri} and headers: ${headers.getRequestHeaders.asScala} and queryParams: $queryParams"
    )

    val token: String = extractBearerToken(uriInfo, headers, bodyOpt)
    logger.info(s"token extracted from request $token")

    val cuid = queryParams.get("cuid").filter(_.nonEmpty).getOrElse {
      uriInfo.getPath match {
        case pvePvesCuidPath(c)     => c
        case pvePackagesCuidPath(c) => c
        case _                      => ""
      }
    }
    val cuidInt =
      try {
        cuid.toInt
      } catch {
        case _: NumberFormatException =>
          return Response.status(Response.Status.FORBIDDEN).build()
      }

    var cuAccess: PrivilegeEnum = PrivilegeEnum.NONE
    var userSession: Optional[SessionUser] = Optional.empty()
    try {
      userSession = parseToken(token)
      if (userSession.isEmpty)
        return Response.status(Response.Status.FORBIDDEN).build()

      val uid = userSession.get().getUid
      cuAccess = ComputingUnitAccess.getComputingUnitAccess(cuidInt, uid)
      if (cuAccess == PrivilegeEnum.NONE)
        return Response.status(Response.Status.FORBIDDEN).build()
    } catch {
      case e: Exception =>
        logger.error(s"Failed parsing token $e")
        return Response.status(Response.Status.FORBIDDEN).build()
    }

    // Dynamic Routing Logic
    // Route to the URI recorded for the computing unit (written by the managing
    // service when the pod is created). This recorded URI is the single source
    // of truth for where the unit is reachable, allowing units to live anywhere
    // the gateway can route to. If no URI has been recorded, the unit is not
    // routable and the connection is refused.
    val cuDao = new WorkflowComputingUnitDao(
      SqlServer.getInstance().createDSLContext().configuration()
    )
    val unit = cuDao.fetchOneByCuid(cuidInt)
    // A stopped or terminated unit has no pod to route to.
    if (unit != null && (unit.getStopTime != null || unit.getTerminateTime != null))
      return Response.status(Response.Status.FORBIDDEN).build()
    val recordedUri = Option(unit).flatMap(u => Option(u.getUri)).map(_.trim).filter(_.nonEmpty)

    val targetHost = recordedUri match {
      case Some(uri) =>
        logger.info(s"Routing CU $cuidInt to recorded host: $uri")
        uri
      case None =>
        logger.warn(s"Refusing CU $cuidInt: no URI recorded for the computing unit")
        return Response.status(Response.Status.FORBIDDEN).build()
    }

    Response
      .ok()
      .header(HeaderField.UserComputingUnitAccess, cuAccess.toString)
      .header(HeaderField.UserId, userSession.get().getUid.toString)
      .header(HeaderField.UserName, userSession.get().getName)
      .header(HeaderField.UserEmail, userSession.get().getEmail)
      .header("Host", targetHost) // Envoy ExtAuth: Rewrite Host
      .build()
  }

  // Extracts a top-level "token" field from a JSON body
  private def extractTokenFromBody(body: String): Option[String] = {
    // 1) Try JSON
    val jsonToken: Option[String] =
      try {
        val node = mapper.readTree(body)
        if (node != null && node.has("token"))
          Option(node.get("token").asText()).map(_.trim).filter(_.nonEmpty)
        else None
      } catch {
        case _: Exception => None
      }

    // 2) Try application/x-www-form-urlencoded
    def extractTokenFromUrlEncoded(s: String): Option[String] = {
      // fast path: must contain '=' or '&'
      if (!s.contains("=")) return None
      val pairs = s.split("&").iterator
      var found: Option[String] = None
      while (pairs.hasNext && found.isEmpty) {
        val p = pairs.next()
        val idx = p.indexOf('=')
        val key = if (idx >= 0) p.substring(0, idx) else p
        if (key == "token") {
          val raw = if (idx >= 0) p.substring(idx + 1) else ""
          val decoded = URLDecoder.decode(raw, StandardCharsets.UTF_8.name())
          val v = decoded.trim
          if (v.nonEmpty) found = Some(v)
        }
      }
      found
    }

    // 3) Try multipart/form-data (best-effort; parses raw body text)
    def extractTokenFromMultipart(s: String): Option[String] = {
      // Look for the part with name="token" and capture its content until the next boundary
      val partWithBoundary = "(?s)name\\s*=\\s*\"token\"[^\\r\\n]*\\r?\\n\\r?\\n(.*?)\\r?\\n--".r
      val partToEnd = "(?s)name\\s*=\\s*\"token\"[^\\r\\n]*\\r?\\n\\r?\\n(.*)".r

      partWithBoundary
        .findFirstMatchIn(s)
        .map(_.group(1).trim)
        .filter(_.nonEmpty)
        .orElse(partToEnd.findFirstMatchIn(s).map(_.group(1).trim).filter(_.nonEmpty))
    }

    jsonToken
      .orElse(extractTokenFromUrlEncoded(body))
      .orElse(extractTokenFromMultipart(body))
  }
}
// The routing proxy authenticates each request itself via parseToken in the
// resource body (the /api/agents branch returns 401 for a missing or invalid token
// and 403 for a disallowed role; the computing-unit branches return 403 when a check
// fails). @PermitAll lets a request without an Authorization header reach that code;
// JwtAuthFilter still answers 401 for a header token that parseToken rejects.
@Produces(Array(MediaType.APPLICATION_JSON))
@Path("/auth")
@PermitAll
class AccessControlResource extends LazyLogging {

  @GET
  @Path("/{path:.*}")
  def authorizeGet(
      @Context uriInfo: UriInfo,
      @Context headers: HttpHeaders
  ): Response = {
    AccessControlResource.authorize(uriInfo, headers)
  }

  @POST
  @Path("/{path:.*}")
  def authorizePost(
      @Context uriInfo: UriInfo,
      @Context headers: HttpHeaders,
      body: String
  ): Response = {
    logger.info("Request body: " + body)
    AccessControlResource.authorize(uriInfo, headers, Option(body).map(_.trim).filter(_.nonEmpty))
  }

  @PUT
  @Path("/{path:.*}")
  def authorizePut(
      @Context uriInfo: UriInfo,
      @Context headers: HttpHeaders,
      body: String
  ): Response = {
    AccessControlResource.authorize(uriInfo, headers, Option(body).map(_.trim).filter(_.nonEmpty))
  }

  @PATCH
  @Path("/{path:.*}")
  def authorizePatch(
      @Context uriInfo: UriInfo,
      @Context headers: HttpHeaders,
      body: String
  ): Response = {
    AccessControlResource.authorize(uriInfo, headers, Option(body).map(_.trim).filter(_.nonEmpty))
  }

  @DELETE
  @Path("/{path:.*}")
  def authorizeDelete(
      @Context uriInfo: UriInfo,
      @Context headers: HttpHeaders
  ): Response = {
    AccessControlResource.authorize(uriInfo, headers)
  }
}

// Forwards chat completions to LiteLLM with the server's master key, so
// only authenticated users may call it.
@Path("/chat")
@RolesAllowed(Array("REGULAR", "ADMIN"))
@Produces(Array(MediaType.APPLICATION_JSON))
@Consumes(Array(MediaType.APPLICATION_JSON))
class LiteLLMProxyResource(
    copilotEnabled: Boolean,
    litellmBaseUrl: String,
    litellmApiKey: String
) extends LazyLogging {

  // No-arg constructor for Jersey reflection. Tests use the param-ful form.
  def this() =
    this(
      GuiConfig.guiWorkflowWorkspaceCopilotEnabled,
      LLMConfig.baseUrl,
      LLMConfig.masterKey
    )

  private val client: Client = ClientBuilder.newClient()

  @POST
  @Path("/{path:.*}")
  def proxyPost(
      @Context uriInfo: UriInfo,
      @Context headers: HttpHeaders,
      body: String
  ): Response = {
    if (!copilotEnabled) {
      return Response
        .status(Response.Status.FORBIDDEN)
        .entity(LiteLLMProxyResource.CopilotDisabledBody)
        .build()
    }

    // uriInfo.getPath returns "chat/completions" for /api/chat/completions
    // We want to forward as "/chat/completions" to LiteLLM
    val fullPath = uriInfo.getPath
    val targetUrl = s"$litellmBaseUrl/$fullPath"

    logger.info(s"Proxying POST request to LiteLLM: $targetUrl")

    try {
      val requestBuilder = client
        .target(targetUrl)
        .request(MediaType.APPLICATION_JSON)
        .header("Authorization", s"Bearer $litellmApiKey")

      // Forward other relevant headers from the original request
      headers.getRequestHeaders.asScala.foreach {
        case (key, values)
            if !key.equalsIgnoreCase("Authorization") &&
              !key.equalsIgnoreCase("Host") &&
              !key.equalsIgnoreCase("Content-Length") =>
          values.asScala.foreach(value => requestBuilder.header(key, value))
        case _ => // Skip Authorization, Host, and Content-Length headers
      }

      val response = requestBuilder.post(Entity.json(body))

      // Build response with same status and body from LiteLLM
      val responseBody = response.readEntity(classOf[String])
      val responseBuilder = Response
        .status(response.getStatus)
        .entity(responseBody)

      // Forward response headers
      response.getHeaders.asScala.foreach {
        case (key, values) =>
          values.asScala.foreach(value => responseBuilder.header(key, value))
      }

      responseBuilder.build()
    } catch {
      case e: Exception =>
        logger.error(s"Error proxying request to LiteLLM: ${e.getMessage}", e)
        Response
          .status(Response.Status.BAD_GATEWAY)
          .entity(s"""{"error": "Failed to proxy request to LiteLLM: ${e.getMessage}"}""")
          .build()
    }
  }
}

object LiteLLMProxyResource {
  val CopilotDisabledBody: String = """{"error": "Copilot feature is disabled"}"""
}

@Path("/models")
@RolesAllowed(Array("REGULAR", "ADMIN"))
@Produces(Array(MediaType.APPLICATION_JSON))
class LiteLLMModelsResource(
    copilotEnabled: Boolean,
    litellmBaseUrl: String,
    litellmApiKey: String
) extends LazyLogging {

  // No-arg constructor for Jersey reflection. Tests use the param-ful form.
  def this() =
    this(
      GuiConfig.guiWorkflowWorkspaceCopilotEnabled,
      LLMConfig.baseUrl,
      LLMConfig.masterKey
    )

  private val client: Client = ClientBuilder.newClient()

  @GET
  def getModels: Response = {
    if (!copilotEnabled) {
      return Response
        .status(Response.Status.FORBIDDEN)
        .entity(LiteLLMProxyResource.CopilotDisabledBody)
        .build()
    }

    val targetUrl = s"$litellmBaseUrl/models"

    logger.info(s"Fetching models from LiteLLM: $targetUrl")

    try {
      val response = client
        .target(targetUrl)
        .request(MediaType.APPLICATION_JSON)
        .header("Authorization", s"Bearer $litellmApiKey")
        .get()

      // Build response with same status and body from LiteLLM
      val responseBody = response.readEntity(classOf[String])
      val responseBuilder = Response
        .status(response.getStatus)
        .entity(responseBody)

      // Forward response headers
      response.getHeaders.asScala.foreach {
        case (key, values) =>
          values.asScala.foreach(value => responseBuilder.header(key, value))
      }

      responseBuilder.build()
    } catch {
      case e: Exception =>
        logger.error(s"Error fetching models from LiteLLM: ${e.getMessage}", e)
        Response
          .status(Response.Status.BAD_GATEWAY)
          .entity(s"""{"error": "Failed to fetch models from LiteLLM: ${e.getMessage}"}""")
          .build()
    }
  }
}
