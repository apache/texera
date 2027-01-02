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

import io.opentelemetry.api.GlobalOpenTelemetry
import io.opentelemetry.api.common.AttributeKey
import io.opentelemetry.api.trace.{SpanKind, StatusCode}
import io.opentelemetry.context.propagation.ContextPropagators
import io.opentelemetry.api.trace.propagation.W3CTraceContextPropagator
import io.opentelemetry.sdk.OpenTelemetrySdk
import io.opentelemetry.sdk.metrics.SdkMeterProvider
import io.opentelemetry.sdk.testing.exporter.InMemoryMetricReader
import io.opentelemetry.sdk.trace.SdkTracerProvider
import io.opentelemetry.sdk.trace.`export`.SimpleSpanProcessor
import io.opentelemetry.sdk.trace.data.SpanData
import io.opentelemetry.sdk.testing.exporter.InMemorySpanExporter
import jakarta.ws.rs.container.{ContainerRequestContext, ContainerResponseContext}
import jakarta.ws.rs.core.{MultivaluedHashMap, UriInfo}
import org.glassfish.jersey.server.ExtendedUriInfo
import org.glassfish.jersey.uri.UriTemplate
import org.mockito.ArgumentMatchers.{any, anyString}
import org.mockito.Mockito.{doAnswer, mock, when}
import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import scala.jdk.CollectionConverters._

class HttpServerTelemetryFilterSpec extends AnyFlatSpec with Matchers with BeforeAndAfterEach {

  private var spanExporter: InMemorySpanExporter = _
  private var metricReader: InMemoryMetricReader = _
  private var sdk: OpenTelemetrySdk = _

  override def beforeEach(): Unit = {
    GlobalOpenTelemetry.resetForTest()
    HttpServerMetrics.resetForTest()
    spanExporter = InMemorySpanExporter.create()
    metricReader = InMemoryMetricReader.create()
    sdk = OpenTelemetrySdk
      .builder()
      .setTracerProvider(
        SdkTracerProvider
          .builder()
          .addSpanProcessor(SimpleSpanProcessor.create(spanExporter))
          .build()
      )
      .setMeterProvider(SdkMeterProvider.builder().registerMetricReader(metricReader).build())
      .setPropagators(ContextPropagators.create(W3CTraceContextPropagator.getInstance()))
      .build()
    GlobalOpenTelemetry.set(sdk)
  }

  override def afterEach(): Unit = {
    HttpServerMetrics.resetForTest()
    sdk.close()
    GlobalOpenTelemetry.resetForTest()
  }

  // ----- route templating: the cardinality guard ------------------------

  "routeOf" should "build a template path from matched templates, not the concrete path" in {
    val uriInfo = mock(classOf[ExtendedUriInfo])
    // Jersey returns matched templates most-specific first.
    when(uriInfo.getMatchedTemplates).thenReturn(
      List(new UriTemplate("/{did}"), new UriTemplate("/dataset")).asJava
    )
    HttpServerTelemetryFilter.routeOf(uriInfo) shouldBe "/dataset/{did}"
  }

  it should "fall back to UNKNOWN when no templates matched" in {
    val uriInfo = mock(classOf[ExtendedUriInfo])
    when(uriInfo.getMatchedTemplates).thenReturn(java.util.Collections.emptyList[UriTemplate]())
    HttpServerTelemetryFilter.routeOf(uriInfo) shouldBe HttpServerTelemetryFilter.UnknownRoute
  }

  it should "fall back to UNKNOWN for a non-Jersey UriInfo" in {
    HttpServerTelemetryFilter.routeOf(mock(classOf[UriInfo])) shouldBe
      HttpServerTelemetryFilter.UnknownRoute
  }

  "normalize" should "collapse doubled slashes and trim a trailing slash" in {
    HttpServerTelemetryFilter.normalize("/dataset//{did}/") shouldBe "/dataset/{did}"
    HttpServerTelemetryFilter.normalize("/") shouldBe "/"
  }

  // ----- end to end over the filter -------------------------------------

  private def mockRequest(method: String, template: String): ContainerRequestContext = {
    val req = mock(classOf[ContainerRequestContext])
    val uriInfo = mock(classOf[ExtendedUriInfo])
    when(uriInfo.getMatchedTemplates).thenReturn(List(new UriTemplate(template)).asJava)
    when(req.getMethod).thenReturn(method)
    when(req.getUriInfo).thenReturn(uriInfo)
    when(req.getHeaders).thenReturn(new MultivaluedHashMap[String, String]())
    when(req.getHeaderString(anyString())).thenReturn(null)
    val props = scala.collection.mutable.Map[String, Object]()
    when(req.getProperty(anyString())).thenAnswer(inv => props.getOrElse(inv.getArgument(0), null))
    doAnswer { inv =>
      props(inv.getArgument(0)) = inv.getArgument(1); null
    }.when(req).setProperty(anyString(), any())
    req
  }

  private def run(method: String, template: String, status: Int): SpanData = {
    val filter = new HttpServerTelemetryFilter
    val req = mockRequest(method, template)
    val resp = mock(classOf[ContainerResponseContext])
    when(resp.getStatus).thenReturn(status)
    filter.filter(req)
    filter.filter(req, resp)
    spanExporter.getFinishedSpanItems.asScala.head
  }

  "the filter" should "emit one SERVER span named by method and route with http attributes" in {
    val span = run("GET", "/dataset", 200)
    span.getName shouldBe "GET /dataset"
    span.getKind shouldBe SpanKind.SERVER
    span.getAttributes.get(AttrMethod) shouldBe "GET"
    span.getAttributes.get(AttrRoute) shouldBe "/dataset"
    span.getAttributes.get(AttrStatus) shouldBe 200L
    span.getStatus.getStatusCode shouldBe StatusCode.UNSET
  }

  it should "mark the span ERROR on a 5xx but not on a 4xx" in {
    run("GET", "/a", 503).getStatus.getStatusCode shouldBe StatusCode.ERROR
    spanExporter.reset()
    run("GET", "/b", 404).getStatus.getStatusCode shouldBe StatusCode.UNSET
  }

  it should "record the request into the duration histogram" in {
    run("POST", "/upload", 201)
    val metric = metricReader
      .collectAllMetrics()
      .asScala
      .find(_.getName == "http.server.request.duration")
      .getOrElse(fail("duration metric not recorded"))
    val point = metric.getHistogramData.getPoints.asScala.head
    point.getCount shouldBe 1L
    point.getAttributes.get(AttrStatus) shouldBe 201L
  }

  private val AttrMethod = AttributeKey.stringKey("http.request.method")
  private val AttrRoute = AttributeKey.stringKey("http.route")
  private val AttrStatus = AttributeKey.longKey("http.response.status_code")
}
