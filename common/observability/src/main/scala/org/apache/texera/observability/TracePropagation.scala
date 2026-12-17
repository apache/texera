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

import io.opentelemetry.api.GlobalOpenTelemetry
import io.opentelemetry.context.Context
import io.opentelemetry.context.propagation.{TextMapGetter, TextMapPropagator, TextMapSetter}

import java.{lang => jl, util => ju}
import scala.jdk.CollectionConverters._

/**
  * Carries a trace across a boundary where the OpenTelemetry [[Context]] cannot
  * flow on its own: a Pekko actor hop, a thread handoff, or a separate process.
  *
  * Within one thread the active context propagates implicitly, so direct
  * callers (see [[TexeraTracer]]) never need this. Texera's engine, however,
  * runs a workflow in actors that are detached from the web thread that
  * received the request (and, in a distributed deployment, in a different
  * process), so the trace is dropped at that handoff. This object turns the
  * active context into a small W3C text-map carrier of plain strings that can
  * ride along existing plumbing (e.g. [[org.apache.texera.amber.core.workflow.WorkflowContext]]),
  * then rebuilds a parent context on the far side so engine spans join the same
  * trace as the web request (issue #9849).
  *
  * Every method is a safe no-op when telemetry is disabled: [[inject]] returns
  * an empty map (the no-op propagator writes nothing) and [[extract]] returns a
  * root context, so a span built from it simply starts a new trace.
  */
object TracePropagation {

  /** Writes carrier entries into a mutable java map (OTel injects via a setter). */
  private val setter: TextMapSetter[ju.Map[String, String]] =
    (carrier: ju.Map[String, String], key: String, value: String) =>
      if (carrier != null && key != null && value != null) {
        carrier.put(key, value)
        ()
      }

  /** Reads carrier entries back out of an immutable Scala map on extract. */
  private val getter: TextMapGetter[Map[String, String]] =
    new TextMapGetter[Map[String, String]] {
      override def keys(carrier: Map[String, String]): jl.Iterable[String] =
        carrier.keys.asJava
      override def get(carrier: Map[String, String], key: String): String =
        if (carrier == null) null else carrier.getOrElse(key, null)
    }

  /** The globally-registered propagator; a no-op instance when the SDK is off. */
  private def globalPropagator: TextMapPropagator =
    GlobalOpenTelemetry.getPropagators.getTextMapPropagator

  /**
    * Inject the currently-active trace context into a fresh carrier. Call this
    * on the thread that owns the parent span, just before handing work off
    * across a boundary.
    */
  def inject(): Map[String, String] = inject(Context.current())

  /**
    * Inject the given context into a fresh carrier. `propagator` is injectable
    * for tests; production callers use the global one.
    */
  def inject(
      context: Context,
      propagator: TextMapPropagator = globalPropagator
  ): Map[String, String] = {
    val carrier = new ju.HashMap[String, String]()
    propagator.inject(context, carrier, setter)
    carrier.asScala.toMap
  }

  /**
    * Rebuild a parent context from a carrier produced by [[inject]]. An empty
    * or trace-less carrier yields a root context (the far-side span becomes a
    * new trace root), so this never fails on a run that carried no trace.
    */
  def extract(
      carrier: Map[String, String],
      propagator: TextMapPropagator = globalPropagator
  ): Context =
    propagator.extract(Context.root(), carrier, getter)
}
