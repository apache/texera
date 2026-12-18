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

import com.fasterxml.jackson.module.scala.DefaultScalaModule
import com.github.dirkraft.dropwizard.fileassets.FileAssetsBundle
import com.typesafe.scalalogging.LazyLogging
import io.dropwizard.auth.AuthValueFactoryProvider
import io.dropwizard.configuration.{EnvironmentVariableSubstitutor, SubstitutingSourceProvider}
import io.dropwizard.setup.{Bootstrap, Environment}
import io.dropwizard.websockets.WebsocketBundle
import org.apache.texera.common.config.{ApplicationConfig, StorageConfig}
import org.apache.texera.amber.engine.common.Utils
import org.apache.texera.amber.util.ObjectMapperUtils
import org.apache.texera.auth.SessionUser
import org.apache.texera.dao.SqlServer
import org.apache.texera.web.auth.JwtAuth.setupJwtAuth
import org.apache.texera.web.resource._
import org.apache.texera.web.resource.auth.{
  AppleAuthResource,
  AuthResource,
  GoogleAuthResource,
  OrcidAuthResource
}
import org.apache.texera.web.resource.dashboard.DashboardResource
import org.apache.texera.web.resource.dashboard.admin.execution.AdminExecutionResource
import org.apache.texera.web.resource.dashboard.admin.user.AdminUserResource
import org.apache.texera.web.resource.dashboard.hub.HubResource
import org.apache.texera.web.resource.dashboard.user.UserResource
import org.apache.texera.web.resource.dashboard.user.warehouse.WarehouseResource
import org.apache.texera.web.resource.dashboard.user.quota.UserQuotaResource
import org.apache.texera.web.resource.dashboard.user.workflow.{
  WorkflowAccessResource,
  WorkflowExecutionsResource,
  WorkflowResource,
  WorkflowVersionResource
}
import org.apache.texera.web.resource.pythonvirtualenvironment.UserPveResource
import org.eclipse.jetty.server.session.SessionHandler
import org.eclipse.jetty.servlet.FilterHolder
import org.eclipse.jetty.websocket.server.WebSocketUpgradeFilter
import org.glassfish.jersey.server.filter.RolesAllowedDynamicFeature

import java.time.Duration

object TexeraWebApplication {

  def main(args: Array[String]): Unit = {

    // start web server
    new TexeraWebApplication().run(
      "server",
      Utils.amberHomePath
        .resolve("src")
        .resolve("main")
        .resolve("resources")
        .resolve("web-config.yml")
        .toString
    )
  }
}

class TexeraWebApplication(
    experimentalFrontendEnabled: Boolean = ApplicationConfig.experimentalFrontendEnabled
) extends io.dropwizard.Application[TexeraWebConfiguration]
    with LazyLogging {

  override def initialize(bootstrap: Bootstrap[TexeraWebConfiguration]): Unit = {
    // enable environment variable substitution in YAML config
    bootstrap.setConfigurationSourceProvider(
      new SubstitutingSourceProvider(
        bootstrap.getConfigurationSourceProvider,
        new EnvironmentVariableSubstitutor(false)
      )
    )
    // serve static frontend GUI files
    bootstrap.addBundle(new FileAssetsBundle("../../frontend/dist", "/", "index.html"))
    if (experimentalFrontendEnabled) {
      // Its own servlet name: both bundles would otherwise register as "file-assets" and clash.
      bootstrap.addBundle(
        new FileAssetsBundle(
          "../../frontend-react/dist",
          SpaFallbackFilter.ExperimentalPath,
          "index.html",
          "experimental-assets"
        )
      )
    }
    // add websocket bundle
    bootstrap.addBundle(new WebsocketBundle(classOf[CollaborationResource]))
    // register scala module to dropwizard default object mapper
    bootstrap.getObjectMapper.registerModule(DefaultScalaModule)
  }

  override def run(configuration: TexeraWebConfiguration, environment: Environment): Unit = {
    org.apache.texera.observability.OtelInit.init("texera-web-application")
    ObjectMapperUtils.warmupObjectMapperForOperatorsSerde()

    // serve backend at /api
    environment.jersey.setUrlPattern("/api/*")

    // Record RED metrics and server spans for every /api request, including
    // /auth/login, so request rate, latency, and error rate are observable.
    environment.jersey.register(classOf[org.apache.texera.observability.HttpServerTelemetryFilter])

    SqlServer.initConnection(
      StorageConfig.jdbcUrl,
      StorageConfig.jdbcUsername,
      StorageConfig.jdbcPassword
    )

    val webSocketUpgradeFilter =
      WebSocketUpgradeFilter.configureContext(environment.getApplicationContext)
    webSocketUpgradeFilter.getFactory.getPolicy.setIdleTimeout(Duration.ofHours(1).toMillis)
    environment.getApplicationContext.setAttribute(
      classOf[WebSocketUpgradeFilter].getName,
      webSocketUpgradeFilter
    )

    // register SessionHandler
    environment.servlets.setSessionHandler(new SessionHandler)

    environment.jersey.register(classOf[SystemMetadataResource])

    environment.jersey.register(classOf[HealthCheckResource])

    setupJwtAuth(environment)

    environment.jersey.register(
      new AuthValueFactoryProvider.Binder[SessionUser](classOf[SessionUser])
    )
    environment.jersey.register(classOf[RolesAllowedDynamicFeature])

    environment.jersey.register(classOf[AuthResource])
    environment.jersey.register(classOf[GoogleAuthResource])
    environment.jersey.register(classOf[OrcidAuthResource])
    environment.jersey.register(classOf[AppleAuthResource])
    environment.jersey.register(classOf[UserConfigResource])
    environment.jersey.register(classOf[FeedbackResource])
    environment.jersey.register(classOf[AdminUserResource])
    environment.jersey.register(classOf[WorkflowAccessResource])
    environment.jersey.register(classOf[WorkflowResource])
    environment.jersey.register(classOf[HubResource])
    environment.jersey.register(classOf[UserResource])
    environment.jersey.register(classOf[WorkflowVersionResource])
    environment.jersey.register(classOf[WorkflowExecutionsResource])
    environment.jersey.register(classOf[DashboardResource])
    environment.jersey.register(classOf[GmailResource])
    environment.jersey.register(classOf[AdminExecutionResource])
    environment.jersey.register(classOf[UserQuotaResource])
    environment.jersey.register(classOf[AIAssistantResource])
    environment.jersey.register(classOf[HuggingFaceModelResource])
    environment.jersey.register(classOf[WarehouseResource])
    // The account's saved Python environments. Served here and not by a computing unit: on
    // Kubernetes a request routed to a unit has to name one to pass the gateway's authorization,
    // and the Environments page has no unit to name (#9767).
    environment.jersey.register(classOf[UserPveResource])

    AuthResource.createAdminUser()

    // Set Cache-Control on static frontend asset responses.
    environment.getApplicationContext.addFilter(
      new FilterHolder(new StaticAssetCacheFilter),
      "/*",
      java.util.EnumSet.allOf(classOf[javax.servlet.DispatcherType])
    )

    // Route request logs through SLF4J, controlled by TEXERA_SERVICE_LOG_LEVEL.
    // TODO: replace with RequestLoggingFilter.register() from common/auth once Dropwizard is upgraded to 4.x
    val requestLogger = org.slf4j.LoggerFactory.getLogger("org.eclipse.jetty.server.RequestLog")
    environment.getApplicationContext.addFilter(
      new FilterHolder(new javax.servlet.Filter {
        override def init(filterConfig: javax.servlet.FilterConfig): Unit = {}
        override def doFilter(
            request: javax.servlet.ServletRequest,
            response: javax.servlet.ServletResponse,
            chain: javax.servlet.FilterChain
        ): Unit = {
          chain.doFilter(request, response)
          if (requestLogger.isInfoEnabled) {
            val req = request.asInstanceOf[javax.servlet.http.HttpServletRequest]
            val resp = response.asInstanceOf[javax.servlet.http.HttpServletResponse]
            requestLogger.info(
              s"""${req.getRemoteAddr} - "${req.getMethod} ${req.getRequestURI} ${req.getProtocol}" ${resp.getStatus}"""
            )
          }
        }
        override def destroy(): Unit = {}
      }),
      "/*",
      java.util.EnumSet.allOf(classOf[javax.servlet.DispatcherType])
    )

    // Answer a direct load or reload of an app route with its frontend's index document and a
    // 200, as a single-page app needs. Only on the request itself: the forward it issues is
    // served by the asset servlet as any file. The 404-to-index error page this replaces kept the
    // error's status on the response (#9768). After the request logger, so the access line still
    // names the route that was loaded rather than the index it was answered with.
    environment.getApplicationContext.addFilter(
      new FilterHolder(new SpaFallbackFilter),
      "/*",
      java.util.EnumSet.of(javax.servlet.DispatcherType.REQUEST)
    )
  }
}
