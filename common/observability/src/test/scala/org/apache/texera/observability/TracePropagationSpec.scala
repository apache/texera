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

import io.opentelemetry.api.trace.propagation.W3CTraceContextPropagator
import io.opentelemetry.api.trace.{Span, SpanContext, TraceFlags, TraceState}
import io.opentelemetry.context.Context
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

class TracePropagationSpec extends AnyFlatSpec with Matchers {

  // A fixed, valid remote parent to stand in for the web request's span.
  private val traceId = "0af7651916cd43dd8448eb211c80319c"
  private val spanId = "b7ad6b7169203331"
  private val w3c = W3CTraceContextPropagator.getInstance()

  private def contextWithParent(state: TraceState = TraceState.getDefault): Context = {
    val sc = SpanContext.createFromRemoteParent(traceId, spanId, TraceFlags.getSampled, state)
    Context.root().`with`(Span.wrap(sc))
  }

  "inject" should "write a W3C traceparent that names the active span" in {
    val carrier = TracePropagation.inject(contextWithParent(), w3c)
    carrier.keys should contain("traceparent")
    // W3C format: version-traceid-spanid-flags
    carrier("traceparent") should include(traceId)
    carrier("traceparent") should include(spanId)
  }

  it should "produce an empty carrier when there is no active span" in {
    // The root context carries an invalid span; W3C writes nothing for it.
    TracePropagation.inject(Context.root(), w3c) shouldBe empty
  }

  "extract" should "rebuild the same remote parent that was injected" in {
    val carrier = TracePropagation.inject(contextWithParent(), w3c)
    val rebuilt = Span.fromContext(TracePropagation.extract(carrier, w3c)).getSpanContext
    rebuilt.getTraceId shouldBe traceId
    rebuilt.getSpanId shouldBe spanId
    rebuilt.isValid shouldBe true
    // A span built under the extracted context shares the trace: boundary crossed.
    rebuilt.isRemote shouldBe true
  }

  it should "preserve tracestate across the round trip" in {
    val state = TraceState.builder().put("vendor", "v1").build()
    val carrier = TracePropagation.inject(contextWithParent(state), w3c)
    carrier.keys should contain("tracestate")
    val rebuilt = Span.fromContext(TracePropagation.extract(carrier, w3c)).getSpanContext
    rebuilt.getTraceState.get("vendor") shouldBe "v1"
  }

  it should "return a root context for an empty carrier" in {
    val ctx = TracePropagation.extract(Map.empty[String, String], w3c)
    Span.fromContext(ctx).getSpanContext.isValid shouldBe false
  }

  it should "return a root context for a malformed traceparent rather than throw" in {
    val ctx = TracePropagation.extract(Map("traceparent" -> "not-a-valid-header"), w3c)
    Span.fromContext(ctx).getSpanContext.isValid shouldBe false
  }

  "a full round trip" should "carry a trace from one side of a boundary to the other" in {
    // Mimics the web -> engine handoff: inject on the producing side, move the
    // plain-string carrier across, extract on the consuming side.
    val onTheWire: Map[String, String] = TracePropagation.inject(contextWithParent(), w3c)
    onTheWire.values.foreach(_ shouldBe a[String])
    val rebuilt = Span.fromContext(TracePropagation.extract(onTheWire, w3c)).getSpanContext
    rebuilt.getTraceId shouldBe traceId
  }
}
