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

package org.apache.texera.observability

import io.opentelemetry.api.OpenTelemetry
import io.opentelemetry.api.common.AttributeKey
import io.opentelemetry.api.trace.{Span, SpanContext, TraceFlags, TraceState}
import io.opentelemetry.context.Context
import io.opentelemetry.sdk.resources.Resource
import io.opentelemetry.sdk.testing.exporter.InMemorySpanExporter
import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import scala.jdk.CollectionConverters._

class OtelInitSpec extends AnyFlatSpec with Matchers with BeforeAndAfterEach {

  override def beforeEach(): Unit = {
    OtelInit.resetForTest()
  }

  override def afterEach(): Unit = {
    OtelInit.resetForTest()
  }

  private val localEndpoint = "http://localhost:4317"

  private def enabledAt(endpoint: String): Map[String, String] =
    Map("OTEL_SDK_DISABLED" -> "false", "OTEL_EXPORTER_OTLP_ENDPOINT" -> endpoint)

  private def initWith(
      env: Map[String, String],
      name: String = "svc"
  ): (Option[OpenTelemetry], InMemorySpanExporter) = {
    val exporter = InMemorySpanExporter.create()
    (OtelInit.initForTest(name, env, exporter), exporter)
  }

  private def assertInert(env: Map[String, String]): Unit = {
    val (result, exporter) = initWith(env)
    result shouldBe None
    exporter.getFinishedSpanItems.asScala shouldBe empty
  }

  private def rejectEndpoints(diagnostic: Option[String])(cases: (String, String)*): Unit =
    cases.foreach {
      case (description, endpoint) =>
        it should s"reject $description" in {
          val result = OtelInit.validateEndpoint(endpoint, OtelInit.DefaultAllowedHosts)
          result.isLeft shouldBe true
          diagnostic.foreach(fragment => result.left.toOption.get should include(fragment))
        }
    }

  private def resourceAttribute(resource: Resource, key: String): Option[String] =
    Option(resource.getAttribute(AttributeKey.stringKey(key)))

  private def resourceAttributes(resource: Resource): Map[String, String] =
    resource.getAttributes.asMap.asScala.iterator.map {
      case (k, v) => k.getKey -> v.toString
    }.toMap

  // ----- validateEndpoint: pure function, exhaustive cases -------------

  "validateEndpoint" should "accept loopback OTLP http(s) URLs" in {
    Seq(localEndpoint, "http://127.0.0.1:4317", "https://localhost:4318").foreach { endpoint =>
      withClue(s"endpoint $endpoint: ") {
        OtelInit.validateEndpoint(endpoint, OtelInit.DefaultAllowedHosts) shouldBe Right(())
      }
    }
  }

  rejectEndpoints(Some("scheme"))(
    "a grpc:// endpoint (the OTLP exporter accepts only http/https)" -> "grpc://127.0.0.1:4317",
    "file:// schemes (path traversal style attack)" -> "file:///etc/passwd"
  )
  rejectEndpoints(Some("host"))(
    "arbitrary remote hosts not in the allowlist" -> "http://attacker.example.com:4317"
  )

  it should "accept hosts added to the allowlist" in {
    val widened = OtelInit.DefaultAllowedHosts + "collector.internal"
    OtelInit.validateEndpoint("http://collector.internal:4317", widened) shouldBe Right(())
  }

  rejectEndpoints(None)(
    "endpoints with no scheme" -> "localhost:4317",
    "endpoints with no host" -> "http:///path",
    "completely malformed input" -> "not a uri at all :: bad"
  )

  // ----- buildResource: passthrough with service.name protected ---------

  "buildResource" should "always include the service.name from the argument" in {
    val r = OtelInit.buildResource("my-service", "")
    resourceAttribute(r, "service.name") shouldBe Some("my-service")
  }

  it should "honor keys from OTEL_RESOURCE_ATTRIBUTES" in {
    val r = OtelInit.buildResource("svc", "service.version=1.2.3,deployment.environment=staging")
    resourceAttribute(r, "service.version") shouldBe Some("1.2.3")
    resourceAttribute(r, "deployment.environment") shouldBe Some("staging")
  }

  it should "pass custom keys through so new resource fields need no code edit" in {
    val r = OtelInit.buildResource(
      "svc",
      "service.version=1.0,custom.tag=team-a,texera.region.id=us-west"
    )
    val attrs = resourceAttributes(r)

    attrs("service.version") shouldBe "1.0"
    attrs("custom.tag") shouldBe "team-a"
    attrs("texera.region.id") shouldBe "us-west"
  }

  it should "refuse to let OTEL_RESOURCE_ATTRIBUTES override service.name" in {
    val r = OtelInit.buildResource("real-svc", "service.name=spoofed")
    resourceAttribute(r, "service.name") shouldBe Some("real-svc")
  }

  it should "default a distinct service.instance.id per process so same-named processes stay apart" in {
    val key = AttributeKey.stringKey("service.instance.id")
    val id1 = OtelInit.buildResource("computing-unit-master", "").getAttribute(key)
    val id2 = OtelInit.buildResource("computing-unit-master", "").getAttribute(key)
    id1 should not be null
    id1 should not be id2
  }

  it should "let OTEL_RESOURCE_ATTRIBUTES override service.instance.id" in {
    val r = OtelInit.buildResource("svc", "service.instance.id=cu-7")
    resourceAttribute(r, "service.instance.id") shouldBe Some("cu-7")
  }

  it should "carry the texera.* resource attrs so a CU JVM auto-tags every emitted record" in {
    val r = OtelInit.buildResource(
      "texera-computing-unit-master",
      "texera.computing_unit.id=8,texera.workflow.id=441,texera.execution.id=1234"
    )
    val attrs = resourceAttributes(r)
    attrs("texera.computing_unit.id") shouldBe "8"
    attrs("texera.workflow.id") shouldBe "441"
    attrs("texera.execution.id") shouldBe "1234"
  }

  it should "ignore malformed pairs without crashing" in {
    val r = OtelInit.buildResource("svc", ",,,=,foo,service.version=,=bar,service.version=1.0,")
    resourceAttribute(r, "service.version") shouldBe Some("1.0")
  }

  it should "handle empty / null input cleanly" in {
    OtelInit.parseAttrs("") shouldBe empty
    OtelInit.parseAttrs(null) shouldBe empty
  }

  // ----- end-to-end init: span emission + disable behaviour -------------

  "init" should "be a no-op when OTEL_SDK_DISABLED is explicitly set to true" in {
    assertInert(Map("OTEL_SDK_DISABLED" -> "true"))
  }

  it should "stay inert by default when OTEL_SDK_DISABLED is unset (issue #5367)" in {
    // OTEL_SDK_DISABLED omitted; the SDK stays disabled by default.
    assertInert(Map("OTEL_EXPORTER_OTLP_ENDPOINT" -> localEndpoint))
  }

  it should "stay inert for any OTEL_SDK_DISABLED value other than an explicit false" in {
    assertInert(Map("OTEL_SDK_DISABLED" -> "", "OTEL_EXPORTER_OTLP_ENDPOINT" -> localEndpoint))
  }

  it should "emit a single service.start span when enabled with a valid endpoint" in {
    val (result, exporter) = initWith(enabledAt(localEndpoint), "my-service")
    result.isDefined shouldBe true

    // BatchSpanProcessor is async; flush before reading.
    result.get
      .asInstanceOf[io.opentelemetry.sdk.OpenTelemetrySdk]
      .getSdkTracerProvider
      .forceFlush()
      .join(2, java.util.concurrent.TimeUnit.SECONDS)

    val spans = exporter.getFinishedSpanItems.asScala
    spans should have size 1
    spans.head.getName shouldBe "service.start"
  }

  it should "configure a W3C trace-context propagator so trace context crosses boundaries (issue #9849)" in {
    val exporter = InMemorySpanExporter.create()
    val result = OtelInit.initForTest(
      "svc",
      Map(
        "OTEL_SDK_DISABLED" -> "false",
        "OTEL_EXPORTER_OTLP_ENDPOINT" -> "http://localhost:4317"
      ),
      exporter
    )
    result.isDefined shouldBe true

    // Without an explicit propagator the SDK installs a no-op one, whose field
    // set is empty and which drops injected context. Assert the real W3C one.
    val propagator = result.get.getPropagators.getTextMapPropagator
    propagator.fields.asScala should contain("traceparent")

    val sc = SpanContext.createFromRemoteParent(
      "0af7651916cd43dd8448eb211c80319c",
      "b7ad6b7169203331",
      TraceFlags.getSampled,
      TraceState.getDefault
    )
    val carrier =
      TracePropagation.inject(Context.root().`with`(Span.wrap(sc)), propagator)
    carrier.keys should contain("traceparent")
    Span
      .fromContext(TracePropagation.extract(carrier, propagator))
      .getSpanContext
      .getTraceId shouldBe "0af7651916cd43dd8448eb211c80319c"
  }

  it should "refuse to initialize when the endpoint scheme is file://" in {
    assertInert(enabledAt("file:///etc/passwd"))
  }

  it should "refuse to initialize when the endpoint host is off-allowlist" in {
    assertInert(enabledAt("http://attacker.example.com:4317"))
  }

  it should "be idempotent — second init returns the same instance" in {
    val exporter = InMemorySpanExporter.create()
    val env = enabledAt(localEndpoint)
    val first = OtelInit.initForTest("svc", env, exporter)
    val second = OtelInit.initForTest("svc", env, exporter)
    second shouldBe first
  }

  // ----- clampIntervalMs: parse + range fallback ------------------------

  behavior of "clampIntervalMs"

  Seq(
    "fall back to the default when the value is absent" -> None,
    "fall back to the default when the value is not a number" -> Some("not-a-number"),
    "fall back to the default when the value is below the minimum" ->
      Some((OtelInit.MinMetricIntervalMs - 1).toString),
    "fall back to the default when the value is above the maximum" ->
      Some((OtelInit.MaxMetricIntervalMs + 1).toString)
  ).foreach {
    case (description, value) =>
      it should description in {
        OtelInit.clampIntervalMs(value) shouldBe OtelInit.DefaultMetricIntervalMs
      }
  }

  it should "keep an in-range value" in {
    val inRange = OtelInit.MinMetricIntervalMs + 1234
    OtelInit.clampIntervalMs(Some(inRange.toString)) shouldBe inRange
  }

  it should "accept the range boundaries" in {
    OtelInit.clampIntervalMs(Some(OtelInit.MinMetricIntervalMs.toString)) shouldBe
      OtelInit.MinMetricIntervalMs
    OtelInit.clampIntervalMs(Some(OtelInit.MaxMetricIntervalMs.toString)) shouldBe
      OtelInit.MaxMetricIntervalMs
  }
}
