/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  See the License for the specific language
 * governing permissions and limitations under the License.
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 */

package org.apache.texera.observability

import com.typesafe.scalalogging.LazyLogging
import io.opentelemetry.api.GlobalOpenTelemetry
import io.opentelemetry.api.trace.{Span, SpanKind, StatusCode}
import io.opentelemetry.context.{Context, Scope}
import io.opentelemetry.context.propagation.TextMapGetter
import jakarta.annotation.Priority
import jakarta.ws.rs.container.{
  ContainerRequestContext,
  ContainerRequestFilter,
  ContainerResponseContext,
  ContainerResponseFilter
}
import jakarta.ws.rs.core.UriInfo
import jakarta.ws.rs.ext.Provider

import scala.jdk.CollectionConverters._
import scala.util.Try

/**
  * Jersey filter that gives a Dropwizard service the same inbound-request
  * visibility the engine already has (issue #9851): one SERVER span per request
  * and a RED-metrics record via [[HttpServerMetrics]]. Register it on a service
  * with ``environment.jersey.register(classOf[HttpServerTelemetryFilter])``; it
  * is inert when the SDK is disabled (the global tracer/meter are no-ops).
  *
  * The span continues an incoming W3C trace when the globally-configured
  * propagator can extract one, so once trace context is propagated into a service
  * its request joins the caller's trace; until then each request is its own
  * trace. A very low ``@Priority`` makes the request half run first and the
  * response half run last, so the span brackets auth and every other filter.
  */
@Provider
@Priority(1)
class HttpServerTelemetryFilter
    extends ContainerRequestFilter
    with ContainerResponseFilter
    with LazyLogging {

  import HttpServerTelemetryFilter._

  override def filter(requestContext: ContainerRequestContext): Unit = {
    Try {
      val method = requestContext.getMethod
      val route = routeOf(requestContext.getUriInfo)
      val parent = GlobalOpenTelemetry.getPropagators.getTextMapPropagator
        .extract(Context.current(), requestContext, HeaderGetter)
      val span = TexeraTracer.tracer
        .spanBuilder(s"$method $route")
        .setSpanKind(SpanKind.SERVER)
        .setParent(parent)
        .setAttribute(AttrMethod, method)
        .setAttribute(AttrRoute, route)
        .startSpan()
      val scope = span.makeCurrent()
      requestContext.setProperty(PropSpan, span)
      requestContext.setProperty(PropScope, scope)
      requestContext.setProperty(PropRoute, route)
      requestContext.setProperty(PropStartNanos, java.lang.Long.valueOf(System.nanoTime()))
    }.failed.foreach(t =>
      // Telemetry must never break request handling.
      logger.warn(s"HTTP server telemetry (request) failed: ${t.getMessage}")
    )
  }

  override def filter(
      requestContext: ContainerRequestContext,
      responseContext: ContainerResponseContext
  ): Unit = {
    // No span means the request half didn't run (e.g. an unmatched route);
    // nothing to close or record.
    Option(requestContext.getProperty(PropSpan).asInstanceOf[Span]).foreach { span =>
      Try {
        val scope = requestContext.getProperty(PropScope).asInstanceOf[Scope]
        val route =
          Option(requestContext.getProperty(PropRoute)).map(_.toString).getOrElse(UnknownRoute)
        val startNanos =
          Option(requestContext.getProperty(PropStartNanos))
            .map(_.asInstanceOf[java.lang.Long].longValue())
            .getOrElse(System.nanoTime())
        val status = responseContext.getStatus
        val durationSeconds = (System.nanoTime() - startNanos) / 1e9

        span.setAttribute(AttrStatus, status.toLong)
        // 5xx is a server fault; 4xx is the caller's and must not inflate the
        // server's error rate, so only 5xx marks the span ERROR.
        if (status >= 500) span.setStatus(StatusCode.ERROR)

        HttpServerMetrics.recordRequest(requestContext.getMethod, route, status, durationSeconds)

        if (scope != null) scope.close()
        span.end()
      }.failed.foreach { t =>
        logger.warn(s"HTTP server telemetry (response) failed: ${t.getMessage}")
        // The span was started; make sure it is always ended.
        Try(span.end())
      }
    }
  }
}

object HttpServerTelemetryFilter {

  private val PropSpan = "org.apache.texera.observability.span"
  private val PropScope = "org.apache.texera.observability.scope"
  private val PropRoute = "org.apache.texera.observability.route"
  private val PropStartNanos = "org.apache.texera.observability.startNanos"

  private val AttrMethod = "http.request.method"
  private val AttrRoute = "http.route"
  private val AttrStatus = "http.response.status_code"

  /** Placeholder route when no matched template is available (keeps cardinality bounded). */
  private[observability] val UnknownRoute = "UNKNOWN"

  /** Reads trace-context headers off the incoming request for the propagator. */
  private val HeaderGetter: TextMapGetter[ContainerRequestContext] =
    new TextMapGetter[ContainerRequestContext] {
      override def keys(carrier: ContainerRequestContext): java.lang.Iterable[String] =
        carrier.getHeaders.keySet
      override def get(carrier: ContainerRequestContext, key: String): String =
        if (carrier == null) null else carrier.getHeaderString(key)
    }

  /**
    * The matched route *template* (``/dataset/{did}``), so metric and span
    * cardinality is bounded by the number of endpoints, not by request data.
    * Falls back to [[UnknownRoute]] when Jersey cannot supply matched templates.
    */
  private[observability] def routeOf(uriInfo: UriInfo): String = {
    uriInfo match {
      case ext: org.glassfish.jersey.server.ExtendedUriInfo =>
        val templates = ext.getMatchedTemplates
        if (templates == null || templates.isEmpty) UnknownRoute
        else {
          // Matched templates come most-specific first; reverse to read root-down.
          val joined = templates.asScala.reverseIterator
            .map(_.getTemplate)
            .mkString
          normalize(joined)
        }
      case _ => UnknownRoute
    }
  }

  /** Collapse any doubled slashes from template concatenation and drop a trailing slash. */
  private[observability] def normalize(path: String): String = {
    val collapsed = path.replaceAll("/{2,}", "/")
    if (collapsed.length > 1 && collapsed.endsWith("/")) collapsed.dropRight(1) else collapsed
  }
}
