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
import io.opentelemetry.api.common.{AttributeKey, Attributes}
import io.opentelemetry.api.metrics.Meter

/**
  * RED (requests / errors / duration) metrics for a service's inbound HTTP
  * traffic (issue #9851). Today only the engine is instrumented in depth; the
  * other services announce startup and then write scattered logs, so a problem
  * outside the engine has nowhere to look. Registering
  * [[HttpServerTelemetryFilter]] on a Dropwizard service feeds this facade, and
  * the service's error rate and latency become visible like the engine's.
  *
  * One instrument carries it all: the OpenTelemetry-semconv duration histogram
  * ``http.server.request.duration``. Its count is the request rate, its buckets
  * are the latency distribution, and splitting by ``http.response.status_code``
  * gives the error rate, so no separate counter is needed and standard HTTP
  * dashboards read it out of the box.
  *
  * Cardinality is bounded by construction: the only labels are the HTTP method,
  * the matched route *template* (``/dataset/{did}``, never ``/dataset/42``), and
  * the numeric status code. There is no method that accepts a raw path or an
  * arbitrary label, mirroring [[WorkflowMetrics]].
  */
object HttpServerMetrics extends LazyLogging {

  private val MethodKey: AttributeKey[String] = AttributeKey.stringKey("http.request.method")
  private val RouteKey: AttributeKey[String] = AttributeKey.stringKey("http.route")
  private val StatusKey: AttributeKey[java.lang.Long] =
    AttributeKey.longKey("http.response.status_code")

  private val InstrumentationScope = "org.apache.texera"

  /** Semconv-recommended bucket bounds (seconds) for http.server.request.duration. */
  private val DurationBuckets: java.util.List[java.lang.Double] = {
    val builder = new java.util.ArrayList[java.lang.Double]()
    Seq(0.005, 0.01, 0.025, 0.05, 0.075, 0.1, 0.25, 0.5, 0.75, 1.0, 2.5, 5.0, 7.5, 10.0)
      .foreach(b => builder.add(java.lang.Double.valueOf(b)))
    builder
  }

  @volatile private var _duration: io.opentelemetry.api.metrics.DoubleHistogram = _

  /** Bind the instrument to the current global meter. Idempotent; first call wins. */
  def ensureBound(): Unit =
    synchronized {
      if (_duration == null) bind(GlobalOpenTelemetry.getMeter(InstrumentationScope))
    }

  private[observability] def bindForTest(meter: Meter): Unit =
    synchronized {
      bind(meter)
    }

  private[observability] def resetForTest(): Unit =
    synchronized {
      _duration = null
    }

  private def bind(meter: Meter): Unit = {
    _duration = meter
      .histogramBuilder("http.server.request.duration")
      .setDescription("Duration of inbound HTTP server requests.")
      .setUnit("s")
      .setExplicitBucketBoundariesAdvice(DurationBuckets)
      .build()
    logger.info(s"HTTP server metrics bound to meter scope '$InstrumentationScope'")
  }

  /**
    * Record one completed HTTP request. ``route`` must be a matched template so
    * cardinality stays bounded; the filter passes a safe placeholder when a
    * request matched no resource.
    */
  def recordRequest(
      method: String,
      route: String,
      statusCode: Int,
      durationSeconds: Double
  ): Unit = {
    ensureBound()
    val attrs = Attributes.of(
      MethodKey,
      method,
      RouteKey,
      route,
      StatusKey,
      java.lang.Long.valueOf(statusCode.toLong)
    )
    _duration.record(math.max(durationSeconds, 0.0), attrs)
  }
}
