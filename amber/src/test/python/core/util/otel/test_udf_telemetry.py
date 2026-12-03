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

import pytest
from core.util.otel.udf_telemetry import UdfTelemetry
from opentelemetry.sdk.metrics import MeterProvider
from opentelemetry.sdk.metrics.export import InMemoryMetricReader
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import (
    InMemorySpanExporter,
)
from opentelemetry.trace import StatusCode


@pytest.fixture
def harness():
    span_exporter = InMemorySpanExporter()
    tracer_provider = TracerProvider()
    tracer_provider.add_span_processor(SimpleSpanProcessor(span_exporter))
    reader = InMemoryMetricReader()
    meter_provider = MeterProvider(metric_readers=[reader])
    telemetry = UdfTelemetry(
        tracer=tracer_provider.get_tracer("t"),
        meter=meter_provider.get_meter("t"),
    )
    return telemetry, span_exporter, reader


def _counter_points(reader, name):
    points = []
    data = reader.get_metrics_data()
    for rm in data.resource_metrics:
        for sm in rm.scope_metrics:
            for metric in sm.metrics:
                if metric.name == name:
                    points.extend(metric.data.data_points)
    return points


class TestExecutionSpan:
    def test_successful_execution_emits_one_ok_span_with_labels(self, harness):
        telemetry, span_exporter, _ = harness
        telemetry.start_execution(worker_id="worker-1", operator_id="my_udf")
        telemetry.end_execution()

        spans = span_exporter.get_finished_spans()
        assert len(spans) == 1
        span = spans[0]
        assert span.name == "udf.execute"
        assert span.attributes["texera.worker.id"] == "worker-1"
        assert span.attributes["texera.operator.id"] == "my_udf"
        assert span.status.status_code == StatusCode.OK

    def test_failure_marks_span_error_and_attaches_the_exception(self, harness):
        telemetry, span_exporter, _ = harness
        telemetry.start_execution(worker_id="worker-1")
        telemetry.record_failure(ValueError("boom in user code"))
        telemetry.end_execution()

        span = span_exporter.get_finished_spans()[0]
        assert span.status.status_code == StatusCode.ERROR
        event_names = [e.name for e in span.events]
        assert "exception" in event_names

    def test_execution_span_continues_a_propagated_trace(self, harness):
        telemetry, span_exporter, _ = harness
        # A W3C traceparent as the engine would hand it to the worker.
        trace_id_hex = "0af7651916cd43dd8448eb211c80319c"
        parent_span_hex = "b7ad6b7169203331"
        traceparent = f"00-{trace_id_hex}-{parent_span_hex}-01"

        telemetry.start_execution(worker_id="w", traceparent=traceparent)
        telemetry.end_execution()

        span = span_exporter.get_finished_spans()[0]
        assert format(span.context.trace_id, "032x") == trace_id_hex
        assert format(span.parent.span_id, "016x") == parent_span_hex

    def test_end_without_start_is_a_noop(self, harness):
        telemetry, span_exporter, _ = harness
        telemetry.end_execution()  # must not raise
        assert span_exporter.get_finished_spans() == ()


class TestInvocationMetrics:
    def test_counts_success_and_failure_separately(self, harness):
        telemetry, _, reader = harness
        telemetry.record_invocation(0.01, failed=False)
        telemetry.record_invocation(0.02, failed=False)
        telemetry.record_invocation(0.03, failed=True)

        points = _counter_points(reader, "texera.udf.invocations")
        by_outcome = {p.attributes["texera.outcome"]: p.value for p in points}
        assert by_outcome == {"success": 2, "failure": 1}

    def test_records_invocation_duration_histogram(self, harness):
        telemetry, _, reader = harness
        telemetry.record_invocation(0.25, failed=False)

        points = _counter_points(reader, "texera.udf.invocation.duration")
        assert len(points) == 1
        assert points[0].count == 1
        assert points[0].sum == pytest.approx(0.25)

    def test_execution_duration_recorded_on_end(self, harness):
        telemetry, _, reader = harness
        telemetry.start_execution(worker_id="w")
        telemetry.end_execution()

        points = _counter_points(reader, "texera.udf.execution.duration")
        assert len(points) == 1
        assert points[0].count == 1
        assert points[0].attributes["texera.outcome"] == "success"
