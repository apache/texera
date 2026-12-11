# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

"""
UDF-execution instrumentation for the pyamber worker (issue #9850).

The Python UDF operator used to report nothing back: a run could not tell how
long the UDF took or whether it failed, and the operator left a dark gap in the
middle of an otherwise connected trace. This module closes that gap with the
same basic facts the operators around it already report:

  * a span per operator execution (open -> close) so the UDF shows up on the
    run's timeline, continuing the engine's trace when one was handed to the
    worker;
  * a per-invocation duration histogram and a success/failure counter so the
    dashboard can see how heavy and how reliable user code is;
  * exceptions recorded onto the execution span so a UDF failure reads as a
    failed step with its error attached, not a silent gap.

One pyamber worker process runs exactly one worker, so a single process-global
instance ([[get_udf_telemetry]]) holds the state. Every method is a safe no-op
when telemetry is disabled: the global tracer/meter are the API no-ops, so spans
are non-recording and counters go nowhere.
"""

import threading
import time

from opentelemetry import metrics, trace
from opentelemetry.trace import Span, SpanKind, Status, StatusCode

from core.util.otel.otel_bootstrap import INSTRUMENTATION_SCOPE

# Span / attribute names, kept aligned with the JVM side's SpanAttrs so signals
# from both sides of the engine boundary share label keys.
_SPAN_NAME = "udf.execute"
_ATTR_WORKER_ID = "texera.worker.id"
_ATTR_OPERATOR = "texera.operator.id"
_ATTR_OUTCOME = "texera.outcome"

# Duration buckets in seconds, hard-coded so request input cannot reshape them.
_DURATION_BUCKETS = [
    0.001,
    0.005,
    0.01,
    0.05,
    0.1,
    0.5,
    1.0,
    5.0,
    10.0,
    30.0,
    60.0,
    300.0,
]


class UdfTelemetry:
    """
    Facade over the UDF instruments and the current execution span. Tracer and
    meter are injectable so tests can wire test providers without the process
    globals; production uses the globally-registered ones.
    """

    def __init__(self, tracer=None, meter=None):
        self._tracer = tracer or trace.get_tracer(INSTRUMENTATION_SCOPE)
        meter = meter or metrics.get_meter(INSTRUMENTATION_SCOPE)
        self._invocations = meter.create_counter(
            "texera.udf.invocations",
            description="Number of UDF operator invocations (process_tuple, "
            "on_finish, state callbacks).",
        )
        self._invocation_duration = meter.create_histogram(
            "texera.udf.invocation.duration",
            unit="s",
            description="Duration of a single UDF operator invocation.",
            explicit_bucket_boundaries_advisory=_DURATION_BUCKETS,
        )
        self._execution_duration = meter.create_histogram(
            "texera.udf.execution.duration",
            unit="s",
            description="End-to-end duration of a UDF operator execution "
            "(open to close) on one worker.",
            explicit_bucket_boundaries_advisory=_DURATION_BUCKETS,
        )
        self._lock = threading.Lock()
        self._span: Span | None = None
        self._start_ns: int | None = None
        self._failed = False

    def start_execution(
        self,
        worker_id: str,
        operator_id: str | None = None,
        traceparent: str | None = None,
    ) -> None:
        """
        Begin the operator-execution span, parented to the engine's trace when a
        W3C traceparent was propagated to this worker, so the UDF joins the run's
        one connected trace. Safe to call once per worker at executor open.
        """
        parent_ctx = None
        if traceparent:
            from opentelemetry.propagate import extract

            parent_ctx = extract({"traceparent": traceparent})
        attributes = {_ATTR_WORKER_ID: worker_id}
        if operator_id:
            attributes[_ATTR_OPERATOR] = operator_id
        span = self._tracer.start_span(
            _SPAN_NAME,
            context=parent_ctx,
            kind=SpanKind.INTERNAL,
            attributes=attributes,
        )
        with self._lock:
            self._span = span
            self._start_ns = time.monotonic_ns()
            self._failed = False

    def record_invocation(self, duration_seconds: float, failed: bool) -> None:
        """Record one UDF invocation's duration and success/failure outcome."""
        outcome = "failure" if failed else "success"
        attrs = {_ATTR_OUTCOME: outcome}
        self._invocations.add(1, attrs)
        self._invocation_duration.record(max(duration_seconds, 0.0), attrs)

    def record_failure(self, exc: BaseException) -> None:
        """
        Mark the execution failed: record the exception on the span and set its
        status to ERROR, so the UDF shows as a failed step with its error rather
        than a silent gap. This is the single funnel the worker routes UDF
        exceptions through.
        """
        with self._lock:
            span = self._span
            self._failed = True
        if span is not None and span.is_recording():
            span.record_exception(exc)
            span.set_status(Status(StatusCode.ERROR, str(exc)))

    def end_execution(self) -> None:
        """
        End the operator-execution span and record its total duration. Safe to
        call even when no execution was started (worker torn down before open).
        """
        with self._lock:
            span = self._span
            start_ns = self._start_ns
            failed = self._failed
            self._span = None
            self._start_ns = None
            self._failed = False
        if span is None:
            return
        if start_ns is not None:
            duration_s = (time.monotonic_ns() - start_ns) / 1e9
            self._execution_duration.record(
                duration_s, {_ATTR_OUTCOME: "failure" if failed else "success"}
            )
        if not failed and span.is_recording():
            span.set_status(Status(StatusCode.OK))
        span.end()


# ---- process-global accessor --------------------------------------------

_instance: UdfTelemetry | None = None
_instance_lock = threading.Lock()


def get_udf_telemetry() -> UdfTelemetry:
    """
    The process-global UDF telemetry. Lazily built against the globally-registered
    tracer/meter on first use (after init_otel, or the API no-ops when disabled).
    """
    global _instance
    if _instance is None:
        with _instance_lock:
            if _instance is None:
                _instance = UdfTelemetry()
    return _instance


def set_udf_telemetry_for_test(instance: UdfTelemetry | None) -> None:
    """Install (or clear with None) the global instance. Test-only."""
    global _instance
    with _instance_lock:
        _instance = instance
