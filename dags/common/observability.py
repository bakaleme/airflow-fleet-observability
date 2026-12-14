"""OTLP observability bootstrap for Airflow 3.4 tasks on self-hosted Maple.

Airflow 3.4 already configures the global OpenTelemetry ``TracerProvider`` and
``MeterProvider`` when ``AIRFLOW__TRACES__OTEL_ON`` / ``AIRFLOW__METRICS__OTEL_ON``
are enabled.  It does **not** bridge Python ``logging`` to OTLP, so this module
adds the missing log pipeline (``LoggerProvider`` + ``OTLPLogExporter`` +
``LoggingHandler``) and correlates records with the active span.

Rules this module follows:

* Traces and metrics stay with the SDK ``TracerProvider`` / ``MeterProvider``
  Airflow installs; building replacements would orphan Airflow's parent task
  span and metric flushing, so this module owns only the log pipeline.
* Initialise once per PID.  LocalExecutor and Celery fork/execute task runners,
  so a PID-scoped guard is required (a module guard alone would skip the fork).
* ``task_span()`` owns the standard task lifecycle: initialise, open the span,
  record failures, and record task duration when asked.  Export is batched,
  with a final flush at process exit (atexit); there is no per-task flush.
  Use it instead of repeating the same try/except/finally in every DAG.
* ``flush_observability()`` remains the low-level flush used by operator
  hooks.  It never replaces the providers Airflow owns.
"""

from __future__ import annotations

import atexit
import logging
import os
import time
import urllib.parse
from collections.abc import Generator, Mapping
from contextlib import contextmanager
from typing import TYPE_CHECKING, Any

from airflow.sdk.observability import trace
from opentelemetry import metrics

try:  # exporter-http >= 1.46: public path (private _log_exporter is a
    # deprecated shim slated for removal — open-telemetry/opentelemetry-python#5995)
    from opentelemetry.exporter.otlp.proto.http.log_exporter import OTLPLogExporter
except ImportError:  # older exporter-http exposes only the private module
    from opentelemetry.exporter.otlp.proto.http._log_exporter import OTLPLogExporter
from opentelemetry.instrumentation.logging import LoggingInstrumentor
from opentelemetry.instrumentation.logging.handler import LoggingHandler
from opentelemetry.sdk.resources import Resource
from opentelemetry.trace import Status, StatusCode

if TYPE_CHECKING:
    from opentelemetry.trace import Span, Tracer

try:  # opentelemetry-sdk >= 1.46 renames the private _logs package to logs
    from opentelemetry import logs as _otel_logs
    from opentelemetry.sdk.logs import LoggerProvider
    from opentelemetry.sdk.logs.export import BatchLogRecordProcessor
except ImportError:  # older SDKs (Airflow 3.4.0 pinned opentelemetry-sdk==1.45.2)
    from opentelemetry import _logs as _otel_logs
    from opentelemetry.sdk._logs import LoggerProvider
    from opentelemetry.sdk._logs.export import BatchLogRecordProcessor

# ---------------------------------------------------------------------------
# Runtime configuration helpers.  Values are read from the process environment
# on initialization rather than frozen at import time so forked workers and
# tests always see current settings.
# ---------------------------------------------------------------------------
__all__ = [
    "deployment_environment",
    "flush_observability",
    "init_task_observability",
    "service_name",
    "task_span",
]

_DEFAULT_OTLP_ENDPOINT = "http://maple:4318"

_log = logging.getLogger(__name__)

# Per-PID guard: task runners may be forked, and each child needs its own
# providers, exporters and logging handlers.
_INITIALIZED_PID: int | None = None
_INIT_FAILURE_PID: int | None = None
_INIT_LAST_FAILURE_MONOTONIC: float = 0.0
_INIT_FAILURE_RETRY_SECONDS = 60.0
_ATEXIT_REGISTERED_PID: int | None = None
_LOGGER_PROVIDER: LoggerProvider | None = None


def _otlp_endpoint() -> str:
    """Return the configured OTLP/HTTP base endpoint without a trailing slash."""
    return (
        os.getenv("OTEL_EXPORTER_OTLP_ENDPOINT", "").strip().rstrip("/")
        or _DEFAULT_OTLP_ENDPOINT
    )


class _EmitOnceFilter(logging.Filter):
    """Drop a record that another Maple handler already exported.

    The OTLP handler is attached to both the root logger and ``airflow.task``.
    If ``airflow.task`` propagates, the same record reaches both handlers; this
    filter guarantees one OTLP log record per Python log call.
    """

    def filter(self, record: logging.LogRecord) -> bool:
        if getattr(record, "_maple_otlp_emitted", False):
            return False
        record._maple_otlp_emitted = True  # type: ignore[attr-defined]
        return True


def deployment_environment() -> str:
    """Return ``deployment.environment.name`` from OTEL_RESOURCE_ATTRIBUTES.

    The first non-empty occurrence wins (duplicate keys keep the first
    value, matching the pre-cache scan behaviour); ``_resource_attributes``
    itself is last-wins like the OTel env parser.
    """
    for part in os.getenv("OTEL_RESOURCE_ATTRIBUTES", "").split(","):
        key, separator, value = part.partition("=")
        if (
            separator
            and key.strip() == "deployment.environment.name"
            and value.strip()
        ):
            return value.strip()
    return "unknown"


def service_name() -> str:
    """Return the service identity (OTEL_SERVICE_NAME, else the resource attr)."""
    return _resource_attributes().get("service.name") or "airflow-unknown"


def _parse_env_pairs(raw: str, *, unquote_values: bool = False) -> dict[str, str]:
    """Parse comma-separated ``key=value`` pairs (OTel env-var format)."""
    pairs: dict[str, str] = {}
    for item in raw.split(","):
        key, separator, value = item.partition("=")
        if separator and key.strip():
            pairs[key.strip()] = (
                urllib.parse.unquote(value.strip()) if unquote_values else value.strip()
            )
    return pairs


def _resource_attributes() -> dict[str, Any]:
    """Build OTel Resource attributes from OTEL_RESOURCE_ATTRIBUTES and OTEL_SERVICE_NAME."""
    attributes: dict[str, Any] = _parse_env_pairs(
        os.getenv("OTEL_RESOURCE_ATTRIBUTES", "")
    )
    service_name = os.getenv("OTEL_SERVICE_NAME", "").strip()
    if service_name:
        attributes["service.name"] = service_name
    elif "service.name" not in attributes:
        attributes["service.name"] = "airflow-unknown"
    return attributes


def _otlp_headers() -> dict[str, str]:
    """Build OTLP/HTTP headers from OTEL_EXPORTER_OTLP_HEADERS or MAPLE_INGEST_KEY."""
    headers: dict[str, str] = {}
    raw = os.getenv("OTEL_EXPORTER_OTLP_HEADERS", "").strip()
    if raw:
        headers = _parse_env_pairs(raw, unquote_values=True)

    # "Authorization=Bearer " (unset MAPLE_INGEST_KEY) parses to an empty token.
    token_present = bool(headers.get("Authorization", "").removeprefix("Bearer").strip())
    if not token_present and "x-maple-ingest-key" not in headers:
        key = os.getenv("MAPLE_INGEST_KEY", "").strip()
        if key:
            headers["Authorization"] = f"Bearer {key}"
        else:
            headers.pop("Authorization", None)
            _log.warning(
                "No OTLP ingest key configured (set OTEL_EXPORTER_OTLP_HEADERS or MAPLE_INGEST_KEY)"
            )

    return headers


def _build_logger_provider(
    resource: Resource, headers: dict[str, str], endpoint: str
) -> LoggerProvider:
    provider = LoggerProvider(resource=resource)
    provider.add_log_record_processor(
        BatchLogRecordProcessor(
            OTLPLogExporter(endpoint=f"{endpoint}/v1/logs", headers=headers)
        )
    )
    _otel_logs.set_logger_provider(provider)
    return provider


def _ensure_otlp_handlers(provider: LoggerProvider) -> None:
    """Attach one OTLP handler per logger for this PID's provider (idempotent).

    Airflow re-applies its logging config per task run, which can drop a
    handler added by an earlier task in the same worker process, so this runs
    on every ``init_task_observability()`` call even when the PID guard skips
    provider construction.  It also replaces handlers inherited across
    ``fork()``: those still point at the parent's provider, whose export thread
    does not survive the fork.
    """
    for logger_name in ("", "airflow.task"):
        logger = logging.getLogger(logger_name)
        for handler in list(logger.handlers):
            if not getattr(handler, "_maple_otlp_handler", False):
                continue
            if getattr(handler, "_logger_provider", None) is provider:
                break  # already bound to this PID's provider
            logger.removeHandler(handler)
            handler.close()
        else:
            handler = LoggingHandler(level=logging.INFO, logger_provider=provider)
            handler._maple_otlp_handler = True  # type: ignore[attr-defined]
            handler.addFilter(_EmitOnceFilter())
            logger.addHandler(handler)


def init_task_observability() -> None:
    """Install the OTLP log pipeline once per PID (traces/metrics stay Airflow's)."""
    global _INITIALIZED_PID, _ATEXIT_REGISTERED_PID, _LOGGER_PROVIDER
    global _INIT_FAILURE_PID, _INIT_LAST_FAILURE_MONOTONIC

    pid = os.getpid()

    if _INITIALIZED_PID != pid:
        # A failed build must not disable custom logging for the PID's
        # lifetime (a long-lived Celery worker would never recover), but
        # retrying on every task would spam warnings: retry at most once
        # per _INIT_FAILURE_RETRY_SECONDS per PID.
        retry_throttled = (
            _INIT_FAILURE_PID == pid
            and time.monotonic() - _INIT_LAST_FAILURE_MONOTONIC
            < _INIT_FAILURE_RETRY_SECONDS
        )
        if not retry_throttled:
            try:
                resource = Resource.create(_resource_attributes())
                headers = _otlp_headers()
                endpoint = _otlp_endpoint()

                # Airflow never installs an OTLP log provider, so this is ours to own.
                _LOGGER_PROVIDER = _build_logger_provider(resource, headers, endpoint)
                # One INFO line in the task log file (handlers attach below):
                # distinguishes "pipeline installed" from "never initialised"
                # or "export failing" when debugging missing logs.  SDK
                # queue-full drops and export failures already log
                # warnings/errors of their own.
                _log.info(
                    "OTLP log pipeline installed (service=%s, endpoint=%s/v1/logs)",
                    service_name(),
                    endpoint,
                )

                try:
                    if not LoggingInstrumentor().is_instrumented_by_opentelemetry:
                        # Inject trace context into Python log records without touching
                        # the logging format.  Our own handler is the only OTLP one, so
                        # the instrumentor's automatic handler must stay disabled.
                        LoggingInstrumentor().instrument(
                            set_logging_format=False,
                            inject_trace_context=True,
                            enable_log_auto_instrumentation=False,
                        )
                except Exception:  # pragma: no cover - instrumentation is best effort
                    _log.warning("LoggingInstrumentor could not be installed", exc_info=True)
            except Exception:
                # Observability setup must never fail the user's task: log and
                # continue without custom telemetry (native Airflow spans are
                # unaffected).  Record the failure for throttled retry above
                # instead of marking the PID done forever.
                _INIT_FAILURE_PID = pid
                _INIT_LAST_FAILURE_MONOTONIC = time.monotonic()
                _log.warning(
                    "OTLP observability init failed; continuing without it",
                    exc_info=True,
                )
            else:
                _INITIALIZED_PID = pid
                _INIT_FAILURE_PID = None

    if _LOGGER_PROVIDER is not None:
        _ensure_otlp_handlers(_LOGGER_PROVIDER)

    if _ATEXIT_REGISTERED_PID != pid:
        atexit.register(flush_observability)
        _ATEXIT_REGISTERED_PID = pid


def flush_observability() -> None:
    """Flush buffered logs, metrics and spans.  Safe to call at any time."""
    # Prefer the provider this PID created: ``set_logger_provider`` is a Once
    # guard that survives ``fork()``, so the global may still be the parent's
    # provider whose export thread died in the child.
    providers = (
        ("logs", _LOGGER_PROVIDER or _otel_logs.get_logger_provider()),
        ("metrics", metrics.get_meter_provider()),
        ("traces", trace.get_tracer_provider()),
    )
    for signal, provider in providers:
        force_flush = getattr(provider, "force_flush", None)
        if force_flush is None:
            continue
        try:
            force_flush()
        except Exception:  # pragma: no cover - never fail a task on flush
            _log.warning("force_flush failed for %s", signal, exc_info=True)


@contextmanager
def task_span(
    name: str,
    *,
    tracer: Tracer,
    attributes: Mapping[str, Any] | None = None,
    duration_histogram: Any | None = None,
    duration_labels: Mapping[str, Any] | None = None,
) -> Generator[Span, None, None]:
    """Run a task body inside one span with the standard OTLP lifecycle.

    The order is deliberate and matches what the DAGs used to spell out by hand:

    1. ``init_task_observability()`` installs the per-PID log pipeline before
       the span opens, so log records correlate with this process's spans.
    2. The span is opened and yielded to the task body.  Attributes are set
       once at entry, starting with ``deployment.environment.name`` (callers
       may override it); the body can add or update attributes as it learns
       more.
    3. Any exception is recorded on the span, marks it failed, and is re-raised
       unchanged so Airflow retries and reports it as usual.
    4. Flushing is left to the batch processors and the atexit hook
       registered by ``init_task_observability()``; flushing per task
       would defeat batching (three synchronous exports per task).

    Pass ``duration_histogram``/``duration_labels`` to record the task
    duration (ms, with ``deployment.environment.name`` added) in the
    ``finally`` below — recorded even when the task fails, so callers do
    not need their own timer/finally scaffolding.
    """
    if duration_labels and duration_histogram is None:
        raise ValueError("duration_labels requires duration_histogram")
    init_task_observability()
    started = time.perf_counter()
    environment_name = deployment_environment()
    merged: dict[str, Any] = {"deployment.environment.name": environment_name}
    if attributes:
        merged.update(attributes)
    span_opened = False
    try:
        with tracer.start_as_current_span(name) as span:
            span_opened = True
            try:
                span.set_attributes(merged)
                yield span
            except Exception as exc:
                span.record_exception(exc)
                span.set_status(Status(StatusCode.ERROR, str(exc)))
                raise
    finally:
        if duration_histogram is not None and span_opened:
            labels: dict[str, Any] = {
                "deployment.environment.name": environment_name
            }
            if duration_labels:
                labels.update(duration_labels)
            try:
                duration_histogram.record(
                    (time.perf_counter() - started) * 1000, attributes=labels
                )
            except Exception:  # pragma: no cover - never mask the task outcome
                _log.warning("duration histogram record failed", exc_info=True)
