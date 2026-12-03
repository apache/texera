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
Bootstraps the OpenTelemetry SDK for the pyamber Python UDF worker.

This mirrors the JVM-side ``OtelInit`` (common/observability) so the Python
worker reports the same way the rest of Texera does (issue #9850): it is
disabled by default and only turns on when ``OTEL_SDK_DISABLED`` is explicitly
``false``; it reads the same ``OTEL_EXPORTER_OTLP_ENDPOINT`` and validates it
against a scheme + host allowlist before any exporter is built; and it installs
the W3C Trace Context propagator so a trace handed to the worker continues on
the same timeline. It never raises: a misconfiguration or an unreachable
collector leaves the worker running with telemetry simply switched off.
"""

import logging
import os
from collections.abc import Callable, Mapping
from urllib.parse import urlparse

from loguru import logger

# Endpoint schemes we accept; OTLP-over-gRPC speaks to http/https endpoints.
_ALLOWED_SCHEMES = frozenset({"http", "https"})

# Hosts accepted for the OTLP endpoint by default (loopback only); extend with
# TEXERA_OTEL_ALLOWED_HOSTS, a comma-separated list.
_DEFAULT_ALLOWED_HOSTS = frozenset({"localhost", "127.0.0.1", "::1", "[::1]"})

# 127.0.0.1 (not "localhost") to force IPv4 toward a natively-run collector on a
# dual-stack host, matching the JVM default.
_DEFAULT_ENDPOINT = "http://127.0.0.1:4317"

# The single instrumentation scope, shared with the JVM side so every
# Texera-produced signal groups under one logical name in the backend.
INSTRUMENTATION_SCOPE = "org.apache.texera"

# Idempotency guard: init_otel() is a no-op after the first successful call.
_initialized = False

# The loguru sink id for the OTel log bridge, so reset_for_test can remove it.
_loguru_sink_id: int | None = None


def _validate_endpoint(endpoint: str, allowed_hosts: frozenset) -> str | None:
    """Return None when the endpoint is acceptable, else a human-readable reason."""
    try:
        parsed = urlparse(endpoint)
    except Exception as exc:  # pragma: no cover - urlparse is extremely lenient
        return f"unparseable URI ({type(exc).__name__})"
    scheme = (parsed.scheme or "").lower()
    if not scheme:
        return "missing scheme"
    if scheme not in _ALLOWED_SCHEMES:
        return f"scheme '{scheme}' not in allowlist {sorted(_ALLOWED_SCHEMES)}"
    host = (parsed.hostname or "").lower()
    if not host:
        return "missing host"
    if host not in allowed_hosts:
        return f"host '{host}' not in allowlist"
    return None


def _resolve_allowed_hosts(env: Mapping[str, str]) -> frozenset:
    extra = {
        h.strip().lower()
        for h in env.get("TEXERA_OTEL_ALLOWED_HOSTS", "").split(",")
        if h.strip()
    }
    return frozenset(_DEFAULT_ALLOWED_HOSTS | extra)


def _build_providers(
    service_name: str,
    resource_attributes: Mapping[str, str],
    endpoint: str,
    insecure: bool,
    span_exporter=None,
    metric_reader=None,
    log_exporter=None,
) -> tuple[object, object, object]:
    """
    Build (tracer_provider, meter_provider, logger_provider) without touching
    any global state. Exporters are injectable so tests can wire in-memory ones
    and avoid a network connection; when omitted, OTLP-over-gRPC exporters are
    built against ``endpoint``.
    """
    from opentelemetry.sdk._logs import LoggerProvider
    from opentelemetry.sdk._logs.export import BatchLogRecordProcessor
    from opentelemetry.sdk.metrics import MeterProvider
    from opentelemetry.sdk.metrics.export import PeriodicExportingMetricReader
    from opentelemetry.sdk.resources import Resource
    from opentelemetry.sdk.trace import TracerProvider
    from opentelemetry.sdk.trace.export import BatchSpanProcessor

    attrs = {"service.name": service_name}
    attrs.update(resource_attributes or {})
    resource = Resource.create(attrs)

    if span_exporter is None:
        from opentelemetry.exporter.otlp.proto.grpc.trace_exporter import (
            OTLPSpanExporter,
        )

        span_exporter = OTLPSpanExporter(endpoint=endpoint, insecure=insecure)
    tracer_provider = TracerProvider(resource=resource)
    tracer_provider.add_span_processor(BatchSpanProcessor(span_exporter))

    if metric_reader is None:
        from opentelemetry.exporter.otlp.proto.grpc.metric_exporter import (
            OTLPMetricExporter,
        )

        metric_reader = PeriodicExportingMetricReader(
            OTLPMetricExporter(endpoint=endpoint, insecure=insecure)
        )
    meter_provider = MeterProvider(resource=resource, metric_readers=[metric_reader])

    logger_provider = LoggerProvider(resource=resource)
    if log_exporter is None:
        from opentelemetry.exporter.otlp.proto.grpc._log_exporter import (
            OTLPLogExporter,
        )

        log_exporter = OTLPLogExporter(endpoint=endpoint, insecure=insecure)
    logger_provider.add_log_record_processor(BatchLogRecordProcessor(log_exporter))

    return tracer_provider, meter_provider, logger_provider


def _install_loguru_otel_bridge(logger_provider) -> int | None:
    """
    Route loguru records into the OTel logs pipeline so UDF logs are exported
    and (when a span is active) carry the run's trace id. Implemented on the
    stable stdlib ``LoggingHandler``: a loguru sink forwards each record to a
    stdlib logger that owns the handler, and the handler stamps the active span
    context automatically. Returns the loguru sink id (for teardown) or None.
    """
    try:
        from opentelemetry.sdk._logs import LoggingHandler

        handler = LoggingHandler(level=logging.NOTSET, logger_provider=logger_provider)
        bridge = logging.getLogger("pyamber.otel")
        bridge.setLevel(logging.NOTSET)
        bridge.propagate = False
        # Replace any bridge handler from a previous init so logs aren't doubled.
        for existing in list(bridge.handlers):
            bridge.removeHandler(existing)
        bridge.addHandler(handler)

        def _sink(message) -> None:
            record = message.record
            std_record = logging.LogRecord(
                name=record["name"] or "pyamber",
                # loguru level numbers line up with stdlib (DEBUG 10 ... CRITICAL
                # 50); the OTel handler maps the number to a severity.
                level=record["level"].no,
                pathname=record["file"].path if record["file"] else "",
                lineno=record["line"] or 0,
                msg=record["message"],
                args=(),
                exc_info=None,
            )
            bridge.handle(std_record)

        return logger.add(_sink, level=0)
    except Exception as exc:
        logger.warning(f"Failed to install loguru->OTel log bridge: {exc}")
        return None


def init_otel(
    service_name: str,
    resource_attributes: Mapping[str, str] | None = None,
    env: Mapping[str, str] | None = None,
    span_exporter=None,
    metric_reader=None,
    log_exporter=None,
    install_log_bridge: bool = True,
    set_global: bool = True,
) -> bool:
    """
    Initialize OpenTelemetry for this worker process. Returns True when telemetry
    was turned on, False when it is disabled or misconfigured. Never raises.

    Disabled unless ``OTEL_SDK_DISABLED`` is explicitly ``false``. The exporters
    and ``set_global`` are injectable so tests can build the pipeline with
    in-memory exporters and without mutating process-global providers.
    """
    global _initialized, _loguru_sink_id
    if _initialized:
        return True

    env = env if env is not None else os.environ
    try:
        disabled = env.get("OTEL_SDK_DISABLED", "true")
        if disabled.lower() != "false":
            logger.info(
                "OpenTelemetry disabled (OTEL_SDK_DISABLED not false); "
                "no telemetry will be emitted."
            )
            return False

        endpoint = env.get("OTEL_EXPORTER_OTLP_ENDPOINT", _DEFAULT_ENDPOINT)
        allowed_hosts = _resolve_allowed_hosts(env)
        reason = _validate_endpoint(endpoint, allowed_hosts)
        if reason is not None:
            logger.warning(
                f"OpenTelemetry disabled: invalid OTEL_EXPORTER_OTLP_ENDPOINT, "
                f"{reason}. Set TEXERA_OTEL_ALLOWED_HOSTS to extend the allowlist."
            )
            return False
        insecure = urlparse(endpoint).scheme.lower() == "http"

        tracer_provider, meter_provider, logger_provider = _build_providers(
            service_name,
            resource_attributes or {},
            endpoint,
            insecure,
            span_exporter=span_exporter,
            metric_reader=metric_reader,
            log_exporter=log_exporter,
        )

        if set_global:
            from opentelemetry import _logs, metrics, trace
            from opentelemetry.propagate import set_global_textmap
            from opentelemetry.trace.propagation.tracecontext import (
                TraceContextTextMapPropagator,
            )

            trace.set_tracer_provider(tracer_provider)
            metrics.set_meter_provider(meter_provider)
            _logs.set_logger_provider(logger_provider)
            # W3C Trace Context so a traceparent handed to the worker continues
            # the same trace (pairs with the engine-boundary propagation work).
            set_global_textmap(TraceContextTextMapPropagator())

            if install_log_bridge:
                _loguru_sink_id = _install_loguru_otel_bridge(logger_provider)

        _initialized = True
        logger.info(
            f"OpenTelemetry initialized for service '{service_name}' "
            f"(endpoint={endpoint})."
        )
        return True
    except Exception as exc:
        logger.warning(
            f"OpenTelemetry initialization failed; continuing without telemetry: {exc}"
        )
        return False


def reset_for_test() -> None:
    """Forget any initialization so a test can re-run init_otel. Test-only."""
    global _initialized, _loguru_sink_id
    _initialized = False
    if _loguru_sink_id is not None:
        try:
            logger.remove(_loguru_sink_id)
        except ValueError:
            pass
        _loguru_sink_id = None


# Re-exported for tests that want to exercise endpoint validation directly.
validate_endpoint: Callable[[str, frozenset], str | None] = _validate_endpoint
