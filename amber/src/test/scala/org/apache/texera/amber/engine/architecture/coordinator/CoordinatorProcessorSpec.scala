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

package org.apache.texera.amber.engine.architecture.coordinator

import io.opentelemetry.api.GlobalOpenTelemetry
import io.opentelemetry.api.trace.propagation.W3CTraceContextPropagator
import io.opentelemetry.api.trace.{Span, SpanContext, TraceFlags, TraceState}
import io.opentelemetry.context.Context
import io.opentelemetry.context.propagation.ContextPropagators
import io.opentelemetry.sdk.OpenTelemetrySdk
import io.opentelemetry.sdk.common.CompletableResultCode
import io.opentelemetry.sdk.trace.SdkTracerProvider
import io.opentelemetry.sdk.trace.`export`.{SimpleSpanProcessor, SpanExporter}
import io.opentelemetry.sdk.trace.data.SpanData
import org.apache.texera.amber.core.virtualidentity.{ExecutionIdentity, WorkflowIdentity}
import org.apache.texera.amber.core.workflow.WorkflowContext
import org.apache.texera.amber.engine.architecture.worker.WorkflowWorker.MainThreadDelegateMessage
import org.apache.texera.amber.engine.common.ambermessage.WorkflowFIFOMessage
import org.apache.texera.amber.engine.common.virtualidentity.util.COORDINATOR
import org.apache.texera.observability.{SpanAttrs, TracePropagation}
import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.{util => ju}
import scala.jdk.CollectionConverters._

/**
  * Verifies the engine side of end-to-end trace propagation (issue #9849): given
  * the trace context the web layer captured onto the [[WorkflowContext]], the
  * coordinator starts engine spans on that same trace, so work past the
  * web -> engine handoff is no longer a dark gap in the run's timeline.
  */
class CoordinatorProcessorSpec extends AnyFlatSpec with Matchers with BeforeAndAfterEach {

  // A fixed remote parent standing in for the web request's span.
  private val traceId = "0af7651916cd43dd8448eb211c80319c"
  private val spanId = "b7ad6b7169203331"
  private val invalidParent = "0000000000000000"

  /** Minimal in-memory exporter so the test stays free of the sdk-testing dep. */
  private class CapturingExporter extends SpanExporter {
    private val captured = new ju.concurrent.ConcurrentLinkedQueue[SpanData]()
    override def `export`(spans: ju.Collection[SpanData]): CompletableResultCode = {
      captured.addAll(spans)
      CompletableResultCode.ofSuccess()
    }
    override def flush(): CompletableResultCode = CompletableResultCode.ofSuccess()
    override def shutdown(): CompletableResultCode = CompletableResultCode.ofSuccess()
    def spans: Seq[SpanData] = captured.asScala.toSeq
  }

  private var exporter: CapturingExporter = _
  private var sdk: OpenTelemetrySdk = _

  override def beforeEach(): Unit = {
    // Reset first so GlobalOpenTelemetry.set never throws on re-entry.
    GlobalOpenTelemetry.resetForTest()
    exporter = new CapturingExporter
    sdk = OpenTelemetrySdk
      .builder()
      .setTracerProvider(
        SdkTracerProvider.builder().addSpanProcessor(SimpleSpanProcessor.create(exporter)).build()
      )
      .setPropagators(ContextPropagators.create(W3CTraceContextPropagator.getInstance()))
      .build()
    GlobalOpenTelemetry.set(sdk)
  }

  override def afterEach(): Unit = {
    sdk.getSdkTracerProvider.close()
    GlobalOpenTelemetry.resetForTest()
  }

  private def mkProcessor(wc: WorkflowContext): CoordinatorProcessor = {
    val outputHandler: Either[MainThreadDelegateMessage, WorkflowFIFOMessage] => Unit = _ => ()
    new CoordinatorProcessor(wc, CoordinatorConfig(None, None, None, None), COORDINATOR, outputHandler)
  }

  /** A WorkflowContext carrying the fixed remote parent, as the web layer captures it. */
  private def wcWithPropagatedTrace(): WorkflowContext = {
    val wc = new WorkflowContext(
      workflowId = WorkflowIdentity(7L),
      executionId = ExecutionIdentity(9L)
    )
    val carrier = TracePropagation.inject(
      Context
        .root()
        .`with`(
          Span.wrap(
            SpanContext
              .createFromRemoteParent(traceId, spanId, TraceFlags.getSampled, TraceState.getDefault)
          )
        ),
      W3CTraceContextPropagator.getInstance()
    )
    wc.traceParent = carrier.get("traceparent")
    wc.traceState = carrier.get("tracestate")
    wc
  }

  "startEngineSpan" should "parent the engine span to the trace carried across the boundary" in {
    val span = mkProcessor(wcWithPropagatedTrace()).startEngineSpan("engine.startWorkflow")
    span.end()

    val finished = exporter.spans
    finished should have size 1
    val recorded = finished.head
    recorded.getName shouldBe "engine.startWorkflow"
    // Same trace id + the web span as parent == the handoff is now one timeline.
    recorded.getTraceId shouldBe traceId
    recorded.getParentSpanId shouldBe spanId
    // Standard correlation labels are stamped from the WorkflowContext.
    recorded.getAttributes.get(SpanAttrs.WorkflowId).longValue() shouldBe 7L
    recorded.getAttributes.get(SpanAttrs.ExecutionId).longValue() shouldBe 9L
  }

  it should "start a fresh trace root when no trace was propagated" in {
    val span = mkProcessor(new WorkflowContext()).startEngineSpan("engine.startWorkflow")
    span.end()

    val recorded = exporter.spans.head
    // No carrier -> root context -> the engine span is a new trace, not a child.
    recorded.getParentSpanId shouldBe invalidParent
    recorded.getTraceId should not be traceId
    recorded.getSpanContext.isValid shouldBe true
  }
}
