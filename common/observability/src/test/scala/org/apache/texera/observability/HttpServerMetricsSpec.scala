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

import io.opentelemetry.sdk.metrics.SdkMeterProvider
import io.opentelemetry.sdk.metrics.data.MetricData
import io.opentelemetry.sdk.testing.exporter.InMemoryMetricReader
import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import scala.jdk.CollectionConverters._

class HttpServerMetricsSpec extends AnyFlatSpec with Matchers with BeforeAndAfterEach {

  private var reader: InMemoryMetricReader = _
  private var provider: SdkMeterProvider = _

  override def beforeEach(): Unit = {
    reader = InMemoryMetricReader.create()
    provider = SdkMeterProvider.builder().registerMetricReader(reader).build()
    HttpServerMetrics.resetForTest()
    HttpServerMetrics.bindForTest(provider.get("org.apache.texera"))
  }

  override def afterEach(): Unit = {
    HttpServerMetrics.resetForTest()
    provider.close()
  }

  private def duration(): Option[MetricData] =
    reader.collectAllMetrics().asScala.find(_.getName == "http.server.request.duration")

  "HttpServerMetrics" should "record a duration sample tagged with method, route and status" in {
    HttpServerMetrics.recordRequest("GET", "/dataset/{did}", 200, 0.12)

    val metric = duration().getOrElse(fail("http.server.request.duration not recorded"))
    val point = metric.getHistogramData.getPoints.asScala.head
    point.getCount shouldBe 1L
    point.getSum shouldBe (0.12 +- 1e-9)
    val attrs = point.getAttributes
    attrs.get(
      io.opentelemetry.api.common.AttributeKey.stringKey("http.request.method")
    ) shouldBe "GET"
    attrs.get(
      io.opentelemetry.api.common.AttributeKey.stringKey("http.route")
    ) shouldBe "/dataset/{did}"
    attrs.get(
      io.opentelemetry.api.common.AttributeKey.longKey("http.response.status_code")
    ) shouldBe 200L
  }

  it should "separate series by status code so the error rate is derivable" in {
    HttpServerMetrics.recordRequest("POST", "/upload", 200, 0.2)
    HttpServerMetrics.recordRequest("POST", "/upload", 500, 0.3)

    val points = duration()
      .getOrElse(fail("metric missing"))
      .getHistogramData
      .getPoints
      .asScala
    val byStatus = points
      .map(p =>
        p.getAttributes.get(
          io.opentelemetry.api.common.AttributeKey.longKey("http.response.status_code")
        ) -> p.getCount
      )
      .toMap
    byStatus shouldBe Map(200L -> 1L, 500L -> 1L)
  }

  it should "clamp a negative duration to zero rather than record a bogus sample" in {
    HttpServerMetrics.recordRequest("GET", "/health", 200, -5.0)
    val point = duration().getOrElse(fail("metric missing")).getHistogramData.getPoints.asScala.head
    point.getSum shouldBe 0.0
  }
}
