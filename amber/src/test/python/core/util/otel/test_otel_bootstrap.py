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
from core.util.otel import otel_bootstrap
from core.util.otel.otel_bootstrap import (
    _DEFAULT_ALLOWED_HOSTS,
    _build_providers,
    _install_loguru_otel_bridge,
    init_otel,
    reset_for_test,
    validate_endpoint,
)
from loguru import logger
from opentelemetry.sdk._logs import LoggerProvider
from opentelemetry.sdk._logs.export import (
    InMemoryLogExporter,
    SimpleLogRecordProcessor,
)
from opentelemetry.sdk.metrics.export import InMemoryMetricReader
from opentelemetry.sdk.trace.export.in_memory_span_exporter import (
    InMemorySpanExporter,
)


@pytest.fixture(autouse=True)
def _reset():
    reset_for_test()
    yield
    reset_for_test()


class TestValidateEndpoint:
    def test_accepts_loopback_http_and_https(self):
        assert (
            validate_endpoint("http://127.0.0.1:4317", _DEFAULT_ALLOWED_HOSTS) is None
        )
        assert (
            validate_endpoint("http://localhost:4317", _DEFAULT_ALLOWED_HOSTS) is None
        )
        assert (
            validate_endpoint("https://localhost:4318", _DEFAULT_ALLOWED_HOSTS) is None
        )

    def test_rejects_non_loopback_host(self):
        reason = validate_endpoint(
            "http://attacker.example.com:4317", _DEFAULT_ALLOWED_HOSTS
        )
        assert reason is not None and "host" in reason

    def test_rejects_disallowed_scheme(self):
        assert "scheme" in validate_endpoint(
            "file:///etc/passwd", _DEFAULT_ALLOWED_HOSTS
        )
        assert "scheme" in validate_endpoint(
            "grpc://127.0.0.1:4317", _DEFAULT_ALLOWED_HOSTS
        )

    def test_rejects_missing_scheme(self):
        assert "scheme" in validate_endpoint("127.0.0.1:4317", _DEFAULT_ALLOWED_HOSTS)


class TestInitOtel:
    def test_disabled_by_default(self):
        assert init_otel("svc", env={}) is False

    def test_disabled_when_not_explicitly_false(self):
        assert init_otel("svc", env={"OTEL_SDK_DISABLED": "true"}) is False
        assert init_otel("svc", env={"OTEL_SDK_DISABLED": ""}) is False

    def test_disabled_on_invalid_endpoint(self):
        enabled = init_otel(
            "svc",
            env={
                "OTEL_SDK_DISABLED": "false",
                "OTEL_EXPORTER_OTLP_ENDPOINT": "http://attacker.example.com:4317",
            },
            set_global=False,
        )
        assert enabled is False

    def test_enabled_with_valid_config_and_injected_exporters(self):
        enabled = init_otel(
            "svc",
            env={
                "OTEL_SDK_DISABLED": "false",
                "OTEL_EXPORTER_OTLP_ENDPOINT": "http://127.0.0.1:4317",
            },
            span_exporter=InMemorySpanExporter(),
            metric_reader=InMemoryMetricReader(),
            log_exporter=InMemoryLogExporter(),
            set_global=False,
        )
        assert enabled is True

    def test_extra_allowed_host_opens_the_allowlist(self):
        enabled = init_otel(
            "svc",
            env={
                "OTEL_SDK_DISABLED": "false",
                "OTEL_EXPORTER_OTLP_ENDPOINT": "http://collector.internal:4317",
                "TEXERA_OTEL_ALLOWED_HOSTS": "collector.internal",
            },
            span_exporter=InMemorySpanExporter(),
            metric_reader=InMemoryMetricReader(),
            log_exporter=InMemoryLogExporter(),
            set_global=False,
        )
        assert enabled is True

    def test_idempotent(self):
        first = init_otel(
            "svc",
            env={"OTEL_SDK_DISABLED": "false"},
            span_exporter=InMemorySpanExporter(),
            metric_reader=InMemoryMetricReader(),
            log_exporter=InMemoryLogExporter(),
            set_global=False,
        )
        # A second call short-circuits on the init guard and reports enabled.
        second = init_otel("svc", env={"OTEL_SDK_DISABLED": "true"})
        assert first is True and second is True

    def test_never_raises_when_provider_build_fails(self, monkeypatch):
        # A failure while building the SDK must leave the worker running with
        # telemetry simply off, never propagate out of init_otel.
        def boom(*_args, **_kwargs):
            raise RuntimeError("provider construction blew up")

        monkeypatch.setattr(otel_bootstrap, "_build_providers", boom)
        assert (
            init_otel("svc", env={"OTEL_SDK_DISABLED": "false"}, set_global=False)
            is False
        )


class TestBuildProviders:
    def test_span_flows_to_the_exporter(self):
        exporter = InMemorySpanExporter()
        tp, _, _ = _build_providers(
            "svc", {}, "http://127.0.0.1:4317", True, span_exporter=exporter
        )
        tp.get_tracer("t").start_span("s").end()
        tp.force_flush()
        assert len(exporter.get_finished_spans()) == 1

    def test_resource_carries_service_name(self):
        exporter = InMemorySpanExporter()
        tp, _, _ = _build_providers(
            "my-worker",
            {"texera.worker.id": "w7"},
            "http://127.0.0.1:4317",
            True,
            span_exporter=exporter,
        )
        tp.get_tracer("t").start_span("s").end()
        tp.force_flush()
        resource = exporter.get_finished_spans()[0].resource
        assert resource.attributes["service.name"] == "my-worker"
        assert resource.attributes["texera.worker.id"] == "w7"


class TestLoguruBridge:
    def test_loguru_records_reach_the_otel_log_pipeline(self):
        exporter = InMemoryLogExporter()
        provider = LoggerProvider()
        provider.add_log_record_processor(SimpleLogRecordProcessor(exporter))
        sink_id = _install_loguru_otel_bridge(provider)
        try:
            logger.info("hello from a udf")
        finally:
            if sink_id is not None:
                logger.remove(sink_id)
        provider.force_flush()
        bodies = [r.log_record.body for r in exporter.get_finished_logs()]
        assert any("hello from a udf" in str(b) for b in bodies)
