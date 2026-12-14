"""Contract and unit tests for the Maple observability bootstrap.

These tests run on a bare host (no Airflow and no OpenTelemetry installed).
The ``airflow.sdk`` / ``opentelemetry`` modules are stubbed while
``dags/common/observability.py`` is loaded, so the pure helpers, the
``logging``-based duplicate filter and the per-PID lifecycle are exercised for
real.  The DAGs are verified as source contracts with :mod:`ast`, and the three
Compose stacks (plus the standalone Maple stack) are verified as text
contracts.

Run:

    python3 -m unittest tests/test_observability_and_dags.py
"""

from __future__ import annotations

import ast
import importlib.util
import json
import logging
import os
import pathlib
import re
import runpy
import shutil
import subprocess
import sys
import time
import types
import unittest
from unittest import mock

ROOT = pathlib.Path(__file__).resolve().parents[1]
DAGS_DIR = ROOT / "dags"
OBSERVABILITY_PATH = DAGS_DIR / "common" / "observability.py"

REPOSITORY_URL = "https://github.com/bakaleme/airflow-fleet-observability"
DEFAULT_SERVICE_VERSION = "3.4.1"

# Team -> OTEL_SERVICE_NAME used by the matching Compose stack.
COMPOSE_ENVIRONMENTS = {
    "team-a": "airflow-team-a",
    "team-b": "airflow-team-b",
    "team-c": "airflow-team-c",
}

# Every DAG lives in the folder its team's Airflow scans.
DAG_PATHS = {
    "orders_pipeline.py": DAGS_DIR / "team-a" / "orders_pipeline.py",
    "plain_reference.py": DAGS_DIR / "team-a" / "plain_reference.py",
    "data_quality_pipeline.py": DAGS_DIR / "team-b" / "data_quality_pipeline.py",
    "ml_training_pipeline.py": DAGS_DIR / "team-b" / "ml_training_pipeline.py",
    "operator_patterns_showcase.py": (
        DAGS_DIR / "team-c" / "operator_patterns_showcase.py"
    ),
    "platform_smoke.py": DAGS_DIR / "team-c" / "platform_smoke.py",
}

DAG_CONTRACTS = {
    filename: path.stem for filename, path in DAG_PATHS.items()
}

# These DAGs share the OTLP lifecycle helper.  plain_reference.py is the
# deliberate control and must not import or call any telemetry code.
INSTRUMENTED_DAGS = (
    "orders_pipeline.py",
    "ml_training_pipeline.py",
    "data_quality_pipeline.py",
    "platform_smoke.py",
    "operator_patterns_showcase.py",
)
PLAIN_DAG = "plain_reference.py"

COMPOSE_FILES = {
    "team-a": ROOT / "deployments" / "team-a" / "compose.yaml",
    "team-b": ROOT / "deployments" / "team-b" / "compose.yaml",
    "team-c": ROOT / "deployments" / "team-c" / "compose.yaml",
}

MAPLE_COMPOSE = ROOT / "compose" / "maple" / "compose.yaml"


# ---------------------------------------------------------------------------
# Minimal Airflow / OpenTelemetry stubs
# ---------------------------------------------------------------------------
class _StubLoggingHandler(logging.Handler):
    """Stand-in for ``opentelemetry.instrumentation.logging.handler.LoggingHandler``.

    It records the records it emits instead of sending them over OTLP, which is
    exactly what the propagation test needs to count emissions.
    """

    def __init__(self, level=logging.NOTSET, logger_provider=None):
        super().__init__(level=level)
        # Mirror the real handler, which stores the provider on
        # ``_logger_provider``; ``_ensure_otlp_handlers`` reads that name to
        # detect handlers inherited from a parent PID.
        self._logger_provider = logger_provider
        self.emitted: list[logging.LogRecord] = []

    def emit(self, record: logging.LogRecord) -> None:
        self.emitted.append(record)


class _StubExporter:
    def __init__(self, *args, **kwargs):
        self.endpoint = kwargs.get("endpoint")
        self.headers = kwargs.get("headers")


class _StubProcessor:
    def __init__(self, exporter=None, *args, **kwargs):
        self.exporter = exporter


class _StubProvider:
    """Generic SDK provider (trace / metrics / logs)."""

    def __init__(self, *args, **kwargs):
        self.resource = kwargs.get("resource")

    def add_log_record_processor(self, processor):  # pragma: no cover - test stub
        self.log_record_processor = processor

    def force_flush(self, timeout_millis=None):  # pragma: no cover - test stub
        return True


class _StubResource:
    def __init__(self, attributes=None, **kwargs):
        pass

    @classmethod
    def create(cls, attributes=None, **kwargs):
        return cls(attributes=attributes, **kwargs)


class _StubLoggingInstrumentor:
    is_instrumented_by_opentelemetry = False
    instrument_kwargs = None

    def instrument(self, **kwargs):  # pragma: no cover - test stub
        _StubLoggingInstrumentor.is_instrumented_by_opentelemetry = True
        _StubLoggingInstrumentor.instrument_kwargs = dict(kwargs)


class _StubStatus:
    def __init__(self, status_code=None, description=""):
        self.status_code = status_code
        self.description = description


class _StubStatusCode:
    ERROR = "ERROR"


def _make_module(name: str, **attributes) -> types.ModuleType:
    module = types.ModuleType(name)
    module.__path__ = []  # let the import system treat every stub as a package
    for attribute_name, attribute_value in attributes.items():
        setattr(module, attribute_name, attribute_value)
    return module


def _build_stub_modules() -> dict[str, types.ModuleType]:
    logs_state: dict[str, object] = {"provider": None}

    def set_logger_provider(provider):
        logs_state["provider"] = provider

    def get_logger_provider():
        return logs_state["provider"]

    trace_module = _make_module(
        "opentelemetry.trace",
        get_tracer_provider=lambda: _StubProvider(),
        get_tracer=lambda *args, **kwargs: mock.MagicMock(),
        Status=_StubStatus,
        StatusCode=_StubStatusCode,
    )
    metrics_module = _make_module(
        "opentelemetry.metrics",
        get_meter_provider=lambda: _StubProvider(),
        get_meter=lambda *args, **kwargs: mock.MagicMock(),
    )
    logs_module = _make_module(
        "opentelemetry.logs",
        set_logger_provider=set_logger_provider,
        get_logger_provider=get_logger_provider,
    )
    private_logs_module = _make_module(
        "opentelemetry._logs",
        set_logger_provider=set_logger_provider,
        get_logger_provider=get_logger_provider,
    )

    modules = [
        ("airflow", _make_module("airflow")),
        ("airflow.sdk", _make_module("airflow.sdk", dag=mock.MagicMock(), task=mock.MagicMock())),
        (
            "airflow.sdk.observability",
            _make_module("airflow.sdk.observability", trace=trace_module),
        ),
        (
            "opentelemetry",
            _make_module(
                "opentelemetry",
                logs=logs_module,
                _logs=private_logs_module,
                metrics=metrics_module,
                trace=trace_module,
            ),
        ),
        ("opentelemetry.logs", logs_module),
        ("opentelemetry._logs", private_logs_module),
        ("opentelemetry.metrics", metrics_module),
        ("opentelemetry.trace", trace_module),
        ("opentelemetry.exporter", _make_module("opentelemetry.exporter")),
        ("opentelemetry.exporter.otlp", _make_module("opentelemetry.exporter.otlp")),
        ("opentelemetry.exporter.otlp.proto", _make_module("opentelemetry.exporter.otlp.proto")),
        (
            "opentelemetry.exporter.otlp.proto.http",
            _make_module("opentelemetry.exporter.otlp.proto.http"),
        ),
        (
            "opentelemetry.exporter.otlp.proto.http.log_exporter",
            _make_module(
                "opentelemetry.exporter.otlp.proto.http.log_exporter",
                OTLPLogExporter=_StubExporter,
            ),
        ),
        (
            "opentelemetry.exporter.otlp.proto.http._log_exporter",
            _make_module(
                "opentelemetry.exporter.otlp.proto.http._log_exporter",
                OTLPLogExporter=_StubExporter,
            ),
        ),
        ("opentelemetry.instrumentation", _make_module("opentelemetry.instrumentation")),
        (
            "opentelemetry.instrumentation.logging",
            _make_module(
                "opentelemetry.instrumentation.logging",
                LoggingInstrumentor=_StubLoggingInstrumentor,
            ),
        ),
        (
            "opentelemetry.instrumentation.logging.handler",
            _make_module(
                "opentelemetry.instrumentation.logging.handler",
                LoggingHandler=_StubLoggingHandler,
            ),
        ),
        ("opentelemetry.sdk", _make_module("opentelemetry.sdk")),
        (
            "opentelemetry.sdk.resources",
            _make_module("opentelemetry.sdk.resources", Resource=_StubResource),
        ),
        (
            "opentelemetry.sdk.logs",
            _make_module("opentelemetry.sdk.logs", LoggerProvider=_StubProvider),
        ),
        (
            "opentelemetry.sdk.logs.export",
            _make_module(
                "opentelemetry.sdk.logs.export",
                BatchLogRecordProcessor=_StubProcessor,
            ),
        ),
    ]

    module_map = dict(modules)
    for name, module in modules:
        parent_name, _, child_name = name.rpartition(".")
        parent = module_map.get(parent_name)
        if parent is not None:
            setattr(parent, child_name, module)
    return module_map


def _load_observability_module():
    stubs = _build_stub_modules()
    previous = {name: sys.modules.get(name) for name in stubs}
    sys.modules.update(stubs)
    try:
        spec = importlib.util.spec_from_file_location(
            "maple_observability_under_test", OBSERVABILITY_PATH
        )
        if spec is None or spec.loader is None:  # pragma: no cover - defensive
            raise RuntimeError(f"cannot load {OBSERVABILITY_PATH}")
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        return module
    finally:
        for name, previous_module in previous.items():
            if previous_module is None:
                sys.modules.pop(name, None)
            else:
                sys.modules[name] = previous_module


obs = _load_observability_module()


def _compose_env(deployment: str) -> dict[str, str]:
    service = COMPOSE_ENVIRONMENTS[deployment]
    return {
        "OTEL_SERVICE_NAME": service,
        "OTEL_RESOURCE_ATTRIBUTES": (
            f"service.name={service},service.version={DEFAULT_SERVICE_VERSION},"
            f"deployment.environment.name={deployment},"
            f"vcs.repository.url.full={REPOSITORY_URL}"
        ),
    }


# ---------------------------------------------------------------------------
# Resource identity
# ---------------------------------------------------------------------------
class ResourceAttributeTests(unittest.TestCase):
    def test_resource_attributes_identify_each_deployment(self):
        for deployment, service in COMPOSE_ENVIRONMENTS.items():
            with self.subTest(deployment=deployment):
                with mock.patch.dict(os.environ, _compose_env(deployment), clear=True):
                    self.assertEqual(obs.deployment_environment(), deployment)
                    attributes = obs._resource_attributes()

                self.assertEqual(attributes["service.name"], service)
                self.assertEqual(attributes["deployment.environment.name"], deployment)
                self.assertEqual(attributes["service.version"], DEFAULT_SERVICE_VERSION)
                self.assertEqual(attributes["vcs.repository.url.full"], REPOSITORY_URL)

    def test_no_hardcoded_repository_or_version_identity(self):
        # External adopters copy observability.py wholesale.  With no
        # OTEL_RESOURCE_ATTRIBUTES the module must not inject this repo's URL
        # or an Airflow version: identity comes only from the environment.
        with mock.patch.dict(os.environ, {}, clear=True):
            attributes = obs._resource_attributes()
            environment = obs.deployment_environment()
            self.assertEqual(obs.service_name(), "airflow-unknown")

        self.assertEqual(attributes["service.name"], "airflow-unknown")
        self.assertEqual(environment, "unknown")
        self.assertNotIn("service.version", attributes)
        self.assertNotIn("vcs.repository.url.full", attributes)
        self.assertNotIn(REPOSITORY_URL, attributes.values())
        self.assertNotIn(DEFAULT_SERVICE_VERSION, attributes.values())
        self.assertFalse(hasattr(obs, "DEFAULT_REPOSITORY_URL"))
        self.assertFalse(hasattr(obs, "DEFAULT_SERVICE_VERSION"))

    def test_resource_attributes_returns_a_copy(self):
        with mock.patch.dict(
            os.environ,
            {"OTEL_RESOURCE_ATTRIBUTES": "service.name=svc"},
            clear=True,
        ):
            mutated = obs._resource_attributes()
            mutated["service.name"] = "mutated"
            mutated["injected"] = "x"
            fresh = obs._resource_attributes()
        self.assertEqual(fresh["service.name"], "svc")
        self.assertNotIn("injected", fresh)

    def test_deployment_environment_first_duplicate_wins(self):
        env = {
            "OTEL_RESOURCE_ATTRIBUTES": (
                "deployment.environment.name=prod,deployment.environment.name=dev"
            )
        }
        with mock.patch.dict(os.environ, env, clear=True):
            self.assertEqual(obs.deployment_environment(), "prod")
        env = {
            "OTEL_RESOURCE_ATTRIBUTES": (
                "deployment.environment.name=,deployment.environment.name=dev"
            )
        }
        with mock.patch.dict(os.environ, env, clear=True):
            self.assertEqual(obs.deployment_environment(), "dev")

    def test_resource_attributes_from_arbitrary_env(self):
        cases = [
            (
                "service-name-env-wins",
                {
                    "OTEL_SERVICE_NAME": "from-env",
                    "OTEL_RESOURCE_ATTRIBUTES": (
                        "service.name=from-attrs,deployment.environment.name=prod"
                    ),
                },
                {"service.name": "from-env"},
                [],
            ),
            (
                "service-name-from-attrs",
                {"OTEL_RESOURCE_ATTRIBUTES": "service.name=from-attrs"},
                {"service.name": "from-attrs"},
                [],
            ),
            (
                "env-supplied-version-and-repository",
                {
                    "OTEL_RESOURCE_ATTRIBUTES": (
                        "service.version=9.9.9,"
                        "vcs.repository.url.full=https://example.test/airflow-fork"
                    )
                },
                {
                    "service.version": "9.9.9",
                    "vcs.repository.url.full": "https://example.test/airflow-fork",
                },
                [],
            ),
            (
                "malformed-entries-ignored",
                {
                    "OTEL_RESOURCE_ATTRIBUTES": (
                        "garbage,=no-key,deployment.environment.name=staging"
                    )
                },
                {"deployment.environment.name": "staging"},
                ["service.version", "garbage"],
            ),
            (
                "whitespace-tolerated",
                {
                    "OTEL_RESOURCE_ATTRIBUTES": (
                        " deployment.environment.name = staging , service.name = spaced "
                    )
                },
                {
                    "deployment.environment.name": "staging",
                    "service.name": "spaced",
                },
                [],
            ),
        ]
        for name, env, present, absent in cases:
            with self.subTest(name=name):
                with mock.patch.dict(os.environ, env, clear=True):
                    attributes = obs._resource_attributes()
                    # The public wrappers mirror the parsed attributes.
                    self.assertEqual(
                        obs.service_name(), attributes["service.name"]
                    )
                    self.assertEqual(
                        obs.deployment_environment(),
                        attributes.get("deployment.environment.name", "unknown"),
                    )
                for key, expected in present.items():
                    self.assertEqual(attributes[key], expected)
                for key in absent:
                    self.assertNotIn(key, attributes)


# ---------------------------------------------------------------------------
# OTLP authentication headers
# ---------------------------------------------------------------------------
class OtlpHeaderTests(unittest.TestCase):
    def test_otlp_headers_table(self):
        cases = [
            (
                "bearer-from-otel-headers",
                {"OTEL_EXPORTER_OTLP_HEADERS": "Authorization=Bearer secret-token"},
                {"Authorization": "Bearer secret-token"},
                None,
            ),
            (
                "additional-headers-preserved",
                {
                    "OTEL_EXPORTER_OTLP_HEADERS": (
                        "Authorization=Bearer secret-token,X-Scope-OrgID=tenant-a"
                    )
                },
                {
                    "Authorization": "Bearer secret-token",
                    "X-Scope-OrgID": "tenant-a",
                },
                None,
            ),
            (
                "falls-back-to-maple-ingest-key",
                {"MAPLE_INGEST_KEY": "ingest-123"},
                {"Authorization": "Bearer ingest-123"},
                None,
            ),
            # A missing key must not silently ship a placeholder token
            # such as "Bearer MAPLE_TEST"; Maple would reject it and the
            # failure would look like a network problem.
            ("no-key-no-authorization", {}, {}, "ingest key"),
            (
                "blank-ingest-key-does-not-authorize",
                {"MAPLE_INGEST_KEY": "   "},
                {},
                "ingest key",
            ),
            (
                "empty-bearer-falls-back-to-ingest-key",
                {
                    "OTEL_EXPORTER_OTLP_HEADERS": "Authorization=Bearer ",
                    "MAPLE_INGEST_KEY": "ingest-123",
                },
                {"Authorization": "Bearer ingest-123"},
                None,
            ),
            (
                "x-maple-ingest-key-suppresses-fallback",
                {"OTEL_EXPORTER_OTLP_HEADERS": "x-maple-ingest-key=abc"},
                {"x-maple-ingest-key": "abc"},
                None,
            ),
            (
                "keys-and-values-trimmed",
                {
                    "OTEL_EXPORTER_OTLP_HEADERS": (
                        " Authorization = Bearer secret-token , X-Env = prod "
                    )
                },
                {"Authorization": "Bearer secret-token", "X-Env": "prod"},
                None,
            ),
            (
                "percent-encoded-bearer-space",
                {
                    "OTEL_EXPORTER_OTLP_HEADERS": "Authorization=Bearer%20secret-token"
                },
                {"Authorization": "Bearer secret-token"},
                None,
            ),
        ]
        for name, env, expected, warn in cases:
            with self.subTest(name=name):
                with mock.patch.dict(os.environ, env, clear=True):
                    if warn is None:
                        headers = obs._otlp_headers()
                    else:
                        with self.assertLogs(
                            obs.__name__, level="WARNING"
                        ) as captured:
                            headers = obs._otlp_headers()
                self.assertEqual(headers, expected)
                if warn is not None:
                    self.assertTrue(
                        any(warn in message for message in captured.output),
                        captured.output,
                    )


# ---------------------------------------------------------------------------
# OTLP endpoint resolution
# ---------------------------------------------------------------------------
class OtlpEndpointTests(unittest.TestCase):
    def test_default_endpoint_is_used_when_unset(self):
        with mock.patch.dict(os.environ, {}, clear=True):
            self.assertEqual(obs._DEFAULT_OTLP_ENDPOINT, "http://maple:4318")
        # A set-but-blank endpoint falls back to the default (as Compose's
        # ${VAR:-default} interpolation does), never an empty base URL.
        with mock.patch.dict(
            os.environ, {"OTEL_EXPORTER_OTLP_ENDPOINT": "  "}, clear=True
        ):
            self.assertEqual(obs._otlp_endpoint(), "http://maple:4318")

    def test_endpoint_is_read_at_call_time_not_frozen_at_import(self):
        # The module was imported once at collection time with no endpoint
        # configured; changing the environment afterwards must still take
        # effect (forked workers and tests mutate it after import).
        with mock.patch.dict(
            os.environ, {"OTEL_EXPORTER_OTLP_ENDPOINT": "http://first:4318"}, clear=True
        ):
            self.assertEqual(obs._otlp_endpoint(), "http://first:4318")
            os.environ["OTEL_EXPORTER_OTLP_ENDPOINT"] = "http://second:4318"
            self.assertEqual(obs._otlp_endpoint(), "http://second:4318")

    def test_trailing_slashes_and_whitespace_are_stripped(self):
        with mock.patch.dict(
            os.environ,
            {"OTEL_EXPORTER_OTLP_ENDPOINT": "  http://maple:4318///  "},
            clear=True,
        ):
            self.assertEqual(obs._otlp_endpoint(), "http://maple:4318")


# ---------------------------------------------------------------------------
# One OTLP log record per Python log call
# ---------------------------------------------------------------------------
class EmitOnceFilterTests(unittest.TestCase):
    @staticmethod
    def _record(message: str = "contract") -> logging.LogRecord:
        return logging.LogRecord(
            "airflow.task", logging.INFO, __file__, 1, message, None, None
        )

    def test_each_python_log_call_gets_its_own_emission(self):
        first = obs._EmitOnceFilter()
        second = obs._EmitOnceFilter()
        first_record = self._record("one")
        second_record = self._record("two")

        self.assertTrue(first.filter(first_record))
        self.assertFalse(second.filter(first_record))

        self.assertTrue(first.filter(second_record))
        self.assertFalse(second.filter(second_record))

    def _propagate_once(self, *, filtered: bool) -> tuple[int, int]:
        task_logger = logging.getLogger("airflow.task")
        root_logger = logging.getLogger()
        old_level = task_logger.level
        old_propagate = task_logger.propagate
        task_handler = obs.LoggingHandler(level=logging.DEBUG)
        root_handler = obs.LoggingHandler(level=logging.DEBUG)
        if filtered:
            task_handler.addFilter(obs._EmitOnceFilter())
            root_handler.addFilter(obs._EmitOnceFilter())

        task_logger.addHandler(task_handler)
        root_logger.addHandler(root_handler)
        try:
            task_logger.setLevel(logging.INFO)
            task_logger.propagate = True
            task_logger.info("propagates from airflow.task to root")
        finally:
            task_logger.removeHandler(task_handler)
            root_logger.removeHandler(root_handler)
            task_logger.setLevel(old_level)
            task_logger.propagate = old_propagate

        return len(task_handler.emitted), len(root_handler.emitted)

    def test_propagation_from_task_logger_to_root_emits_once(self):
        # Control first: proves the record really visits both loggers.
        self.assertEqual(self._propagate_once(filtered=False), (1, 1))
        self.assertEqual(self._propagate_once(filtered=True), (1, 0))


# ---------------------------------------------------------------------------
class OtlpLoggerBuilderTests(unittest.TestCase):
    """Pin the log builder's exporter endpoint/headers and global install.

    Trace/metric providers are Airflow's in every documented deployment
    (OTEL_ON), so this module builds only the log pipeline Airflow lacks.
    The setter is mocked and asserted on the mock: the real SDK setter
    is Once-guarded, so reading back globals would be order-dependent.
    """

    def test_logger_builder_pins_endpoint_headers_and_global_install(self):
        resource = obs.Resource.create({"service.name": "svc-test"})
        headers = {"Authorization": "Bearer test-token", "X-Scope-OrgID": "tenant-a"}
        with mock.patch.object(obs._otel_logs, "set_logger_provider") as set_provider:
            provider = obs._build_logger_provider(resource, headers, "http://maple:4318")

        self.assertIs(provider.resource, resource)
        exporter = provider.log_record_processor.exporter
        self.assertEqual(exporter.endpoint, "http://maple:4318/v1/logs")
        self.assertEqual(exporter.headers, headers)
        set_provider.assert_called_once_with(provider)


# Per-PID observability lifecycle
# ---------------------------------------------------------------------------
class ObservabilityLifecycleTests(unittest.TestCase):
    """Exercise init/flush against the real ``logging`` module.

    The OpenTelemetry SDK is stubbed (see ``_build_stub_modules``), but the
    handlers ``_ensure_otlp_handlers`` installs are real ``logging.Handler``
    subclasses attached to the real root and ``airflow.task`` loggers, so
    handler ownership across ``fork()`` and Airflow's per-task logging reconfig
    is verified behaviourally.
    """

    LOGGER_NAMES = ("", "airflow.task")

    def setUp(self) -> None:
        self._root_handlers = list(logging.getLogger().handlers)
        self._task_handlers = list(logging.getLogger("airflow.task").handlers)
        self._saved_state = (
            obs._INITIALIZED_PID,
            obs._ATEXIT_REGISTERED_PID,
            obs._LOGGER_PROVIDER,
            obs._INIT_FAILURE_PID,
            obs._INIT_LAST_FAILURE_MONOTONIC,
        )
        self._env = mock.patch.dict(
            os.environ, {"MAPLE_INGEST_KEY": "lifecycle-test-key"}, clear=True
        )
        self._env.start()
        obs._INITIALIZED_PID = None
        obs._ATEXIT_REGISTERED_PID = None
        obs._LOGGER_PROVIDER = None
        obs._INIT_FAILURE_PID = None
        obs._INIT_LAST_FAILURE_MONOTONIC = 0.0
        _StubLoggingInstrumentor.is_instrumented_by_opentelemetry = False
        _StubLoggingInstrumentor.instrument_kwargs = None

    def tearDown(self) -> None:
        self._env.stop()
        for name in self.LOGGER_NAMES:
            logger = logging.getLogger(name)
            for handler in list(logger.handlers):
                if getattr(handler, "_maple_otlp_handler", False):
                    logger.removeHandler(handler)
                    handler.close()
        logging.getLogger().handlers = self._root_handlers
        logging.getLogger("airflow.task").handlers = self._task_handlers
        (
            obs._INITIALIZED_PID,
            obs._ATEXIT_REGISTERED_PID,
            obs._LOGGER_PROVIDER,
            obs._INIT_FAILURE_PID,
            obs._INIT_LAST_FAILURE_MONOTONIC,
        ) = self._saved_state

    @staticmethod
    def _pid(pid: int):
        return mock.patch.object(obs.os, "getpid", return_value=pid)

    def _maple_handlers(self, logger_name: str) -> list[logging.Handler]:
        return [
            handler
            for handler in logging.getLogger(logger_name).handlers
            if getattr(handler, "_maple_otlp_handler", False)
        ]

    def test_init_builds_only_logger_pipeline(self):
        with mock.patch("atexit.register") as register, mock.patch.object(
            obs._otel_logs, "set_logger_provider"
        ) as set_logger, mock.patch.dict(
            os.environ, {"OTEL_EXPORTER_OTLP_ENDPOINT": "http://maple:4318///"}
        ), self._pid(4001):
            obs.init_task_observability()
            logger_provider = obs._LOGGER_PROVIDER

        # Trace/metric providers are Airflow's: init never touches their
        # setters (the stub modules no longer even provide them).
        self.assertFalse(hasattr(obs.trace, "set_tracer_provider"))
        self.assertFalse(hasattr(obs.metrics, "set_meter_provider"))
        self.assertEqual(
            _StubLoggingInstrumentor.instrument_kwargs,
            {
                "set_logging_format": False,
                "inject_trace_context": True,
                "enable_log_auto_instrumentation": False,
            },
        )
        self.assertEqual(
            logger_provider.log_record_processor.exporter.endpoint,
            "http://maple:4318/v1/logs",
        )
        self.assertEqual(
            logger_provider.log_record_processor.exporter.headers,
            {"Authorization": "Bearer lifecycle-test-key"},
        )
        set_logger.assert_called_once_with(logger_provider)
        register.assert_called_once_with(obs.flush_observability)
        self.assertEqual(obs._INITIALIZED_PID, 4001)

    def test_instrumentor_skipped_when_already_instrumented(self):
        _StubLoggingInstrumentor.is_instrumented_by_opentelemetry = True
        with mock.patch("atexit.register"), self._pid(4003):
            obs.init_task_observability()
        self.assertIsNone(_StubLoggingInstrumentor.instrument_kwargs)

    def test_init_failure_throttles_retries_then_recovers(self):
        # A broken observability setup must never fail the user's task,
        # and must not disable custom logging for the PID forever:
        # immediate retries are throttled, a later attempt can succeed.
        real_build = obs._build_logger_provider
        with mock.patch.object(
            obs,
            "_build_logger_provider",
            side_effect=[RuntimeError("boom"), real_build],
        ) as build, self._pid(2002):
            obs.init_task_observability()
            self.assertIsNone(obs._INITIALIZED_PID)
            self.assertIsNone(obs._LOGGER_PROVIDER)
            obs.init_task_observability()  # throttled: no second attempt yet
            self.assertEqual(build.call_count, 1)
            # Relative to the monotonic clock, not 0.0: a freshly booted
            # CI runner can have been up for less than the retry interval.
            obs._INIT_LAST_FAILURE_MONOTONIC = (
                time.monotonic() - obs._INIT_FAILURE_RETRY_SECONDS - 1
            )
            obs.init_task_observability()
        self.assertEqual(build.call_count, 2)
        self.assertEqual(obs._INITIALIZED_PID, 2002)
        self.assertIsNotNone(obs._LOGGER_PROVIDER)

    def test_init_success_logs_install_line(self):
        with mock.patch("atexit.register"), self._pid(4004), self.assertLogs(
            obs.__name__, level="INFO"
        ) as captured:
            obs.init_task_observability()
        self.assertTrue(
            any("OTLP log pipeline installed" in line for line in captured.output)
        )

    def test_same_pid_reuses_provider_and_registers_atexit_once(self):
        with mock.patch("atexit.register") as register, self._pid(1001):
            obs.init_task_observability()
            provider = obs._LOGGER_PROVIDER
            obs.init_task_observability()

        self.assertIsNotNone(provider)
        self.assertIs(obs._LOGGER_PROVIDER, provider)
        self.assertEqual(obs._INITIALIZED_PID, 1001)
        register.assert_called_once_with(obs.flush_observability)

        for name in self.LOGGER_NAMES:
            with self.subTest(logger=name or "root"):
                handlers = self._maple_handlers(name)
                self.assertEqual(
                    len(handlers), 1, "a second init must not duplicate handlers"
                )
                self.assertIs(handlers[0]._logger_provider, provider)

    def test_new_pid_rebuilds_provider_and_replaces_parent_handlers(self):
        # Simulate a Celery/LocalExecutor fork: the child inherits the parent's
        # handlers, which point at a LoggerProvider whose export thread did not
        # survive the fork.
        with mock.patch("atexit.register") as parent_register, self._pid(2001):
            obs.init_task_observability()
            parent_provider = obs._LOGGER_PROVIDER
            parent_handlers = {
                name: self._maple_handlers(name)[0] for name in self.LOGGER_NAMES
            }

        with mock.patch("atexit.register") as child_register, self._pid(2002):
            obs.init_task_observability()
            child_provider = obs._LOGGER_PROVIDER

        self.assertIsNotNone(parent_provider)
        self.assertIsNotNone(child_provider)
        self.assertIsNot(parent_provider, child_provider)
        self.assertEqual(obs._INITIALIZED_PID, 2002)
        parent_register.assert_called_once_with(obs.flush_observability)
        child_register.assert_called_once_with(obs.flush_observability)

        for name in self.LOGGER_NAMES:
            with self.subTest(logger=name or "root"):
                handlers = self._maple_handlers(name)
                self.assertEqual(len(handlers), 1)
                self.assertIs(handlers[0]._logger_provider, child_provider)
                self.assertNotIn(
                    parent_handlers[name],
                    logging.getLogger(name).handlers,
                    "handler inherited from the parent PID must be replaced",
                )

    def test_handlers_are_reattached_after_airflow_clears_loggers(self):
        # Airflow re-applies its logging config between tasks, which can drop
        # the OTLP handler without changing the PID.
        plain = logging.NullHandler()
        logging.getLogger().addHandler(plain)
        with mock.patch("atexit.register"), self._pid(3001):
            obs.init_task_observability()
            provider = obs._LOGGER_PROVIDER

            for name in self.LOGGER_NAMES:
                logger = logging.getLogger(name)
                for handler in self._maple_handlers(name):
                    logger.removeHandler(handler)
                self.assertEqual(self._maple_handlers(name), [])

            obs.init_task_observability()
            # Non-Maple handlers are left untouched by re-attachment.
            self.assertIn(plain, logging.getLogger().handlers)

        self.assertIs(obs._LOGGER_PROVIDER, provider)
        self.assertEqual(obs._INITIALIZED_PID, 3001)
        for name in self.LOGGER_NAMES:
            with self.subTest(logger=name or "root"):
                handlers = self._maple_handlers(name)
                self.assertEqual(len(handlers), 1)
                self.assertIs(handlers[0]._logger_provider, provider)


class FlushObservabilityTests(unittest.TestCase):
    @staticmethod
    def _providers() -> tuple[mock.MagicMock, mock.MagicMock, mock.MagicMock]:
        return (
            mock.MagicMock(name="logger_provider"),
            mock.MagicMock(name="meter_provider"),
            mock.MagicMock(name="tracer_provider"),
        )

    def _flush_with(self, logs, metrics_provider, traces):
        with mock.patch.object(obs, "_LOGGER_PROVIDER", logs), mock.patch.object(
            obs.metrics, "get_meter_provider", return_value=metrics_provider
        ), mock.patch.object(obs.trace, "get_tracer_provider", return_value=traces):
            obs.flush_observability()

    def test_flush_observability(self):
        def assert_all_flushed(logs, metrics_provider, traces):
            logs.force_flush.assert_called_once_with()
            metrics_provider.force_flush.assert_called_once_with()
            traces.force_flush.assert_called_once_with()

        with self.subTest("stored providers are all flushed"):
            logs, metrics_provider, traces = self._providers()
            self._flush_with(logs, metrics_provider, traces)
            assert_all_flushed(logs, metrics_provider, traces)

        with self.subTest("falls back to the global logger provider"):
            logs, metrics_provider, traces = self._providers()
            with mock.patch.object(obs, "_LOGGER_PROVIDER", None), mock.patch.object(
                obs._otel_logs, "get_logger_provider", return_value=logs
            ), mock.patch.object(
                obs.metrics, "get_meter_provider", return_value=metrics_provider
            ), mock.patch.object(
                obs.trace, "get_tracer_provider", return_value=traces
            ):
                obs.flush_observability()
            assert_all_flushed(logs, metrics_provider, traces)

        with self.subTest("provider failures never raise"):
            logs, metrics_provider, traces = self._providers()
            logs.force_flush.side_effect = RuntimeError("log exporter down")
            metrics_provider.force_flush.side_effect = RuntimeError(
                "metric exporter down"
            )
            traces.force_flush.side_effect = RuntimeError("span exporter down")

            with self.assertLogs(obs.__name__, level="WARNING") as captured:
                self._flush_with(logs, metrics_provider, traces)

            assert_all_flushed(logs, metrics_provider, traces)
            self.assertEqual(len(captured.output), 3, captured.output)

        with self.subTest("providers without force_flush are skipped"):
            logs, metrics_provider, traces = self._providers()
            self._flush_with(logs, metrics_provider, object())
            logs.force_flush.assert_called_once_with()
            metrics_provider.force_flush.assert_called_once_with()


class _RecordingSpan:
    def __init__(self, name: str, calls: list):
        self.name = name
        self.calls = calls
        self.attributes: dict[str, object] = {}
        self.exceptions: list[BaseException] = []
        self.status: _StubStatus | None = None
        self.ended = False

    def set_attributes(self, attributes: dict) -> None:
        self.attributes.update(attributes)

    def is_recording(self) -> bool:
        return True

    def set_attribute(self, key: str, value: object) -> None:
        self.attributes[key] = value

    def record_exception(self, exc: BaseException) -> None:
        self.exceptions.append(exc)

    def set_status(self, status: _StubStatus, description: str | None = None) -> None:
        self.status = status

    def __enter__(self):
        self.calls.append("enter")
        return self

    def __exit__(self, exc_type, exc, traceback):
        self.ended = True
        self.calls.append("exit")
        return False


class _RecordingTracer:
    def __init__(self):
        self.calls: list = []

    def start_as_current_span(self, name: str) -> _RecordingSpan:
        self.calls.append(f"start:{name}")
        return _RecordingSpan(name, self.calls)


class TaskSpanHelperTests(unittest.TestCase):
    """Verify the shared lifecycle helper, not just the DAG source contracts."""

    def test_success_initialises_opens_span_and_does_not_flush(self):
        tracer = _RecordingTracer()

        with mock.patch.object(
            obs, "init_task_observability", side_effect=lambda: tracer.calls.append("init")
        ), mock.patch.object(obs, "flush_observability") as flush:
            with obs.task_span(
                "demo.span",
                tracer=tracer,
                attributes={"deployment.environment.name": "dev"},
            ) as span:
                tracer.calls.append("body")
                self.assertFalse(span.ended)

        self.assertEqual(
            tracer.calls,
            [
                "init",
                "start:demo.span",
                "enter",
                "body",
                "exit",
            ],
        )
        # Batching is left to the processors + atexit hook: no per-task flush.
        flush.assert_not_called()
        self.assertEqual(span.name, "demo.span")
        self.assertEqual(span.attributes, {"deployment.environment.name": "dev"})
        self.assertIsNone(span.status)
        self.assertEqual(span.exceptions, [])

        # Same success path without caller attributes: only the injected
        # environment name remains.
        tracer = _RecordingTracer()
        with mock.patch.object(obs, "init_task_observability"), mock.patch.object(
            obs, "flush_observability"
        ) as flush, mock.patch.object(
            obs, "deployment_environment", return_value="staging"
        ):
            with obs.task_span("demo.span", tracer=tracer) as span:
                pass
        self.assertEqual(span.attributes, {"deployment.environment.name": "staging"})
        flush.assert_not_called()

    def test_failure_is_recorded_on_the_span_and_re_raised(self):
        tracer = _RecordingTracer()
        error = RuntimeError("deliberate failure")

        with mock.patch.object(obs, "init_task_observability"), mock.patch.object(
            obs, "flush_observability"
        ) as flush:
            with self.assertRaises(RuntimeError) as caught:
                with obs.task_span("demo.span", tracer=tracer) as span:
                    raise error

        self.assertIs(caught.exception, error)
        self.assertEqual(span.exceptions, [error])
        self.assertIsNotNone(span.status)
        self.assertEqual(span.status.status_code, obs.StatusCode.ERROR)
        self.assertEqual(span.status.description, "deliberate failure")
        self.assertTrue(span.ended)
        flush.assert_not_called()

    def test_duration_histogram_records_on_success_and_failure(self):
        class _Histogram:
            def __init__(self):
                self.records = []

            def record(self, value, attributes=None):
                self.records.append((value, dict(attributes or {})))

        tracer = _RecordingTracer()
        hist = _Histogram()
        with mock.patch.object(obs, "init_task_observability"), mock.patch.object(
            obs, "flush_observability"
        ), mock.patch.object(
            obs, "deployment_environment", return_value="staging"
        ):
            with obs.task_span(
                "demo.span",
                tracer=tracer,
                duration_histogram=hist,
                duration_labels={"stage": "extract"},
            ):
                pass
            with self.assertRaises(RuntimeError):
                with obs.task_span(
                    "demo.span",
                    tracer=tracer,
                    duration_histogram=hist,
                    duration_labels={
                        "stage": "extract",
                        "deployment.environment.name": "caller-wins",
                    },
                ):
                    raise RuntimeError("boom")

        self.assertEqual(len(hist.records), 2)
        for value, _labels in hist.records:
            self.assertGreaterEqual(value, 0)
        # Env label is injected; caller labels merge and win on conflict.
        self.assertEqual(
            hist.records[0][1],
            {"deployment.environment.name": "staging", "stage": "extract"},
        )
        self.assertEqual(
            hist.records[1][1],
            {"deployment.environment.name": "caller-wins", "stage": "extract"},
        )

        # A failing histogram must not mask the task outcome.
        class _FailingHistogram:
            def record(self, value, attributes=None):
                raise RuntimeError("histogram down")

        with mock.patch.object(obs, "init_task_observability"):
            with self.assertLogs(obs.__name__, level="WARNING") as captured:
                with obs.task_span(
                    "demo.span",
                    tracer=tracer,
                    duration_histogram=_FailingHistogram(),
                ):
                    pass
        self.assertTrue(
            any(
                "duration histogram record failed" in message
                for message in captured.output
            ),
            captured.output,
        )

        # If the span never opens, no duration is recorded.
        class _FailingTracer(_RecordingTracer):
            def start_as_current_span(self, name):
                raise RuntimeError("no span")

        fresh_hist = _Histogram()
        with mock.patch.object(obs, "init_task_observability"):
            with self.assertRaises(RuntimeError):
                with obs.task_span(
                    "demo.span",
                    tracer=_FailingTracer(),
                    duration_histogram=fresh_hist,
                ):
                    pass
        self.assertEqual(fresh_hist.records, [])

        # Labels without a histogram would be silently dropped: reject
        # before init runs.
        with mock.patch.object(obs, "init_task_observability") as init:
            with self.assertRaisesRegex(
                ValueError, "duration_labels requires duration_histogram"
            ):
                with obs.task_span(
                    "demo.span",
                    tracer=tracer,
                    duration_labels={"stage": "extract"},
                ):
                    pass
        init.assert_not_called()

# ---------------------------------------------------------------------------
# DAG source contracts
# ---------------------------------------------------------------------------
def _parse_dag(filename: str) -> ast.Module:
    return ast.parse(
        DAG_PATHS[filename].read_text(encoding="utf-8"), filename=filename
    )


def _call_target(node: ast.AST) -> str:
    parts: list[str] = []
    while isinstance(node, ast.Attribute):
        parts.append(node.attr)
        node = node.value
    if isinstance(node, ast.Name):
        parts.append(node.id)
        return ".".join(reversed(parts))
    return ""


def _decorator_target(decorator: ast.AST) -> str:
    return _call_target(decorator.func if isinstance(decorator, ast.Call) else decorator)


def _decorated_functions(
    tree: ast.Module, target: str
) -> list[tuple[ast.FunctionDef | ast.AsyncFunctionDef, ast.AST]]:
    found = []
    for node in ast.walk(tree):
        if not isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            continue
        for decorator in node.decorator_list:
            if _decorator_target(decorator) == target:
                found.append((node, decorator))
    return found


def _function_calls(
    function: ast.FunctionDef | ast.AsyncFunctionDef, target: str
) -> list[ast.Call]:
    return [
        node
        for node in ast.walk(function)
        if isinstance(node, ast.Call) and _call_target(node.func) == target
    ]


class DagContractTests(unittest.TestCase):
    def test_dags_parse_and_declare_the_expected_dag_id(self):
        for filename, expected_dag_id in DAG_CONTRACTS.items():
            with self.subTest(dag=filename):
                tree = _parse_dag(filename)
                decorators = _decorated_functions(tree, "dag")

                self.assertEqual(len(decorators), 1)
                _, decorator_call = decorators[0]
                dag_ids = [
                    keyword.value.value
                    for keyword in decorator_call.keywords
                    if keyword.arg == "dag_id" and isinstance(keyword.value, ast.Constant)
                ]
                self.assertEqual(dag_ids, [expected_dag_id])

    def test_instrumented_dags_import_the_shared_span_helper(self):
        required = {"task_span"}
        for filename in INSTRUMENTED_DAGS:
            with self.subTest(dag=filename):
                tree = _parse_dag(filename)
                imports = [
                    node
                    for node in ast.walk(tree)
                    if isinstance(node, ast.ImportFrom)
                    and node.module == "common.observability"
                ]
                imported_names = {
                    alias.name for node in imports for alias in node.names
                }
                self.assertTrue(
                    required.issubset(imported_names),
                    f"{filename} imports {sorted(imported_names)}",
                )

    def test_every_task_uses_the_shared_span_lifecycle(self):
        for filename in INSTRUMENTED_DAGS:
            with self.subTest(dag=filename):
                tree = _parse_dag(filename)
                tasks = _decorated_functions(tree, "task") + _decorated_functions(
                    tree, "task.branch"
                )
                self.assertGreater(len(tasks), 0, f"{filename} defines no tasks")

                for function, _ in tasks:
                    with self.subTest(dag=filename, task=function.name):
                        self.assertGreaterEqual(
                            len(_function_calls(function, "task_span")),
                            1,
                            "task does not use task_span for its lifecycle",
                        )
                        # The helper owns init/span/error/flush; repeating any
                        # of those inside a task would duplicate the lifecycle.
                        self.assertEqual(
                            _function_calls(function, "init_task_observability"),
                            [],
                            "task still initialises observability by hand",
                        )
                        self.assertEqual(
                            _function_calls(function, "flush_observability"),
                            [],
                            "task still flushes observability by hand",
                        )
                        self.assertEqual(
                            _function_calls(
                                function, "tracer.start_as_current_span"
                            ),
                            [],
                            "task still opens its span by hand",
                        )

    def test_plain_reference_dag_has_no_observability_code(self):
        tree = _parse_dag(PLAIN_DAG)
        calls = [
            _call_target(node.func)
            for node in ast.walk(tree)
            if isinstance(node, ast.Call)
        ]
        for forbidden in (
            "init_task_observability",
            "flush_observability",
            "task_span",
            "tracer.start_as_current_span",
            "meter.create_counter",
            "meter.create_histogram",
        ):
            with self.subTest(call=forbidden):
                self.assertNotIn(forbidden, calls)

        imported_modules = {
            node.module for node in ast.walk(tree) if isinstance(node, ast.ImportFrom)
        }
        imported_names = {
            alias.name
            for node in ast.walk(tree)
            if isinstance(node, ast.ImportFrom)
            for alias in node.names
        }
        self.assertNotIn("common.observability", imported_modules)
        self.assertNotIn("opentelemetry", imported_modules)
        self.assertNotIn("airflow.sdk.observability", imported_modules)
        self.assertFalse(
            {name for name in imported_names if "otel" in name.lower()},
            imported_names,
        )

# ---------------------------------------------------------------------------
# Operator patterns showcase contracts
# ---------------------------------------------------------------------------
class OperatorPatternShowcaseTests(unittest.TestCase):
    """Contracts for classic-operator hooks and W3C trace propagation."""

    FILENAME = "operator_patterns_showcase.py"

    def setUp(self) -> None:
        self.tree = _parse_dag(self.FILENAME)

    def _function_named(self, name: str):
        functions = [
            node
            for node in ast.walk(self.tree)
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) and node.name == name
        ]
        self.assertEqual(len(functions), 1, f"expected exactly one {name}()")
        return functions[0]

    def _classic_operator_kwargs(self, operator: str) -> dict[str, ast.AST]:
        calls = [
            node
            for node in ast.walk(self.tree)
            if isinstance(node, ast.Call) and _call_target(node.func) == operator
        ]
        self.assertEqual(len(calls), 1, f"expected exactly one {operator}()")
        return {keyword.arg: keyword.value for keyword in calls[0].keywords}

    def _module_metric(self, metric_name: str) -> ast.Assign | None:
        for node in self.tree.body:
            if not isinstance(node, ast.Assign) or not isinstance(node.value, ast.Call):
                continue
            call = node.value
            if _call_target(call.func) not in ("meter.create_counter", "meter.create_histogram"):
                continue
            if (
                call.args
                and isinstance(call.args[0], ast.Constant)
                and call.args[0].value == metric_name
            ):
                return node
        return None

    @staticmethod
    def _string_literals(node: ast.AST) -> set[str]:
        return {
            child.value
            for child in ast.walk(node)
            if isinstance(child, ast.Constant) and isinstance(child.value, str)
        }

    @staticmethod
    def _method_calls(node: ast.AST, method_name: str) -> list[ast.Call]:
        return [
            child
            for child in ast.walk(node)
            if isinstance(child, ast.Call)
            and isinstance(child.func, ast.Attribute)
            and child.func.attr == method_name
        ]

    def test_dag_metadata_matches_the_showcase_contract(self):
        decorators = _decorated_functions(self.tree, "dag")
        keywords = {keyword.arg: keyword.value for keyword in decorators[0][1].keywords}

        self.assertIsInstance(keywords["schedule"], ast.Constant)
        self.assertIsNone(keywords["schedule"].value)
        self.assertIs(keywords["catchup"].value, False)
        self.assertEqual(
            [element.value for element in keywords["tags"].elts],
            ["maple", "team-c", "operators", "showcase"],
        )

    def test_classic_operators_are_imported_from_the_standard_provider(self):
        imports = {
            alias.asname or alias.name: node.module
            for node in ast.walk(self.tree)
            if isinstance(node, ast.ImportFrom)
            for alias in node.names
        }

        self.assertEqual(
            imports.get("BashOperator"), "airflow.providers.standard.operators.bash"
        )
        self.assertEqual(
            imports.get("PythonOperator"), "airflow.providers.standard.operators.python"
        )

    def test_bash_operator_wires_the_observability_execute_hooks(self):
        keywords = self._classic_operator_kwargs("BashOperator")

        self.assertEqual(keywords["task_id"].value, "verify_bash_hooks")
        self.assertEqual(_call_target(keywords["pre_execute"]), "otel_pre_execute")
        self.assertEqual(_call_target(keywords["post_execute"]), "otel_post_execute")

    def test_pre_execute_bootstraps_and_tags_the_active_worker_span(self):
        function = self._function_named("otel_pre_execute")

        self.assertGreaterEqual(
            len(_function_calls(function, "init_task_observability")), 1
        )
        literals = self._string_literals(function)
        self.assertIn("airflow.operator", literals)
        self.assertIn("deployment.environment.name", literals)

        calls = {
            _call_target(child.func)
            for child in ast.walk(function)
            if isinstance(child, ast.Call)
        }
        self.assertIn("trace.get_current_span", calls)
        self.assertTrue(
            {"span.set_attributes", "span.set_attribute"} & calls,
            "pre-execute does not tag the active worker span",
        )

    def test_post_execute_flushes_telemetry(self):
        function = self._function_named("otel_post_execute")

        self.assertGreaterEqual(
            len(_function_calls(function, "flush_observability")), 1
        )

    def test_python_operator_records_metrics_and_injects_a_traceparent(self):
        python_keywords = self._classic_operator_kwargs("PythonOperator")
        self.assertEqual(python_keywords["task_id"].value, "emit_trace_context")
        self.assertIsInstance(python_keywords["python_callable"], ast.Name)
        function = self._function_named(python_keywords["python_callable"].id)

        span_calls = _function_calls(function, "task_span")
        self.assertEqual(
            [call.args[0].value for call in span_calls],
            ["showcase.python_operator.run"],
        )

        counter_assignment = self._module_metric("showcase.operator.executions")
        histogram_assignment = self._module_metric("showcase.operator.duration")
        self.assertIsNotNone(counter_assignment)
        self.assertIsNotNone(histogram_assignment)
        counter_name = counter_assignment.targets[0].id
        histogram_name = histogram_assignment.targets[0].id
        self.assertGreaterEqual(
            len(_function_calls(function, f"{counter_name}.add")), 1
        )
        # Duration is recorded by task_span itself (duration_histogram=),
        # not by a .record call in the task body.
        duration_kwargs = [
            keyword.value
            for keyword in span_calls[0].keywords
            if keyword.arg == "duration_histogram"
        ]
        self.assertEqual(len(duration_kwargs), 1)
        self.assertEqual(
            ast.unparse(duration_kwargs[0]).strip(), histogram_name
        )
        histogram_units = [
            keyword.value.value
            for keyword in histogram_assignment.value.keywords
            if keyword.arg == "unit"
        ]
        self.assertEqual(histogram_units, ["ms"])

        inject_calls = self._method_calls(function, "inject")
        self.assertEqual(len(inject_calls), 1)
        self.assertIn(
            "TraceContextTextMapPropagator()", ast.unparse(inject_calls[0].func)
        )

        payload: dict[str, ast.AST] = {}
        for node in ast.walk(function):
            if isinstance(node, ast.Return) and isinstance(node.value, ast.Dict):
                payload = {
                    key.value: value
                    for key, value in zip(node.value.keys, node.value.values, strict=True)
                    if isinstance(key, ast.Constant)
                }
        self.assertEqual(
            set(payload),
            {"airflow/trace_sampled", "airflow/dagrun_parent_trace_context"},
        )
        self.assertIs(payload["airflow/trace_sampled"].value, True)

    def test_traceparent_pattern_accepts_w3c_and_rejects_malformed_values(self):
        pattern = None
        for node in ast.walk(self.tree):
            if (
                isinstance(node, ast.Assign)
                and any(
                    isinstance(target, ast.Name)
                    and target.id == "TRACEPARENT_RE"
                    for target in node.targets
                )
                and isinstance(node.value, ast.Call)
                and node.value.args
                and isinstance(node.value.args[0], ast.Constant)
            ):
                pattern = node.value.args[0].value
        self.assertIsInstance(pattern, str)
        compiled = re.compile(pattern)

        valid = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
        self.assertIsNotNone(compiled.fullmatch(valid))
        for invalid in (
            "",
            "00-4bf92f3577b34da6a3ce929d0e0e473-00f067aa0ba902b7-01",
            "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b-01",
            "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-1",
            "01-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
            "00-4BF92F3577B34DA6A3CE929D0E0E4736-00F067AA0BA902B7-01",
        ):
            with self.subTest(traceparent=invalid):
                self.assertIsNone(compiled.fullmatch(invalid))

    def test_taskflow_consumer_verifies_the_propagated_traceparent(self):
        consumers = [
            function
            for function, _ in _decorated_functions(self.tree, "task")
            if function.name == "verify_trace_propagation"
        ]
        self.assertEqual(len(consumers), 1)
        function = consumers[0]

        self.assertEqual(
            [argument.arg for argument in function.args.args], ["propagated_conf"]
        )
        span_calls = _function_calls(function, "task_span")
        self.assertEqual(
            [call.args[0].value for call in span_calls],
            ["showcase.traceparent.verify"],
        )

        literals = self._string_literals(function)
        self.assertIn("airflow/dagrun_parent_trace_context", literals)
        self.assertIn("showcase.traceparent.verified", literals)
        names = {
            child.id for child in ast.walk(function) if isinstance(child, ast.Name)
        }
        self.assertTrue(
            {"TRACEPARENT_PATTERN", "TRACEPARENT_RE"} & names,
            "consumer does not reuse the W3C traceparent pattern",
        )

    def test_taskflow_consumer_is_wired_to_the_python_operator_output(self):
        dag_functions = _decorated_functions(self.tree, "dag")
        self.assertEqual(len(dag_functions), 1)
        calls = [
            node
            for node in ast.walk(dag_functions[0][0])
            if isinstance(node, ast.Call)
            and _call_target(node.func) == "verify_trace_propagation"
        ]
        self.assertEqual(len(calls), 1)
        self.assertEqual(len(calls[0].args), 1)
        self.assertIsInstance(calls[0].args[0], ast.Attribute)
        self.assertEqual(calls[0].args[0].attr, "output")


# ---------------------------------------------------------------------------
# platform_smoke opt-in failure contract
# ---------------------------------------------------------------------------
class PlatformSmokeContractTests(unittest.TestCase):
    def setUp(self) -> None:
        # Capture the real task body without asking Airflow to schedule it.
        modules = _build_stub_modules()
        sdk = modules["airflow.sdk"]
        sdk.Param = mock.Mock()
        sdk.dag.return_value = lambda factory: factory
        sdk.get_current_context = mock.Mock()
        self.context = sdk.get_current_context
        span_context = mock.MagicMock()
        self.span = span_context.return_value.__enter__.return_value
        modules["common.observability"] = _make_module(
            "common.observability", task_span=span_context,
            deployment_environment=lambda: "dev",
            service_name=lambda: "airflow-team-c",
        )
        with mock.patch.dict(sys.modules, modules):
            dag = runpy.run_path(str(DAG_PATHS["platform_smoke.py"]))
        self.run_task = sdk.task.call_args.args[0]
        self.counter = dag["platform_smoke_runs_counter"]
        self.assertIs(sdk.Param.call_args.args[0], False)
        self.assertEqual(sdk.Param.call_args.kwargs["type"], "boolean")

    def test_failure_then_recovery(self):
        self.context.return_value = {"params": {"fail": True}}
        with self.assertLogs(level="ERROR"), self.assertRaisesRegex(RuntimeError, "fail=true"):
            self.run_task()
        self.span.set_attribute.assert_called_with("smoke.status", "failed_on_request")
        self.counter.add.assert_not_called()

        self.context.return_value = {"params": {}}
        with mock.patch("time.sleep"):
            result = self.run_task()
            self.assertEqual(result["status"], "ok")
            self.assertEqual(result["service_name"], "airflow-team-c")
        self.span.set_attribute.assert_called_with("smoke.status", "ok")
        self.counter.add.assert_called_once()


class _RecordingCounter:
    def __init__(self, name):
        self.calls = []

    def add(self, amount, attributes=None):
        self.calls.append((amount, attributes))


class _RecordingHistogram:
    def __init__(self, name):
        self.calls = []

    def record(self, value, attributes=None):
        self.calls.append((value, attributes))


class _StubMeter:
    def __init__(self):
        self.counters = {}
        self.histograms = {}

    def create_counter(self, name, **kwargs):
        counter = _RecordingCounter(name)
        self.counters[name] = counter
        return counter

    def create_histogram(self, name, **kwargs):
        histogram = _RecordingHistogram(name)
        self.histograms[name] = histogram
        return histogram


class _StubXComArg:
    """Sentinel for wired task outputs; supports ``branch >> [a, b]``."""

    def __init__(self, name):
        pass

    def __rshift__(self, other):
        return other


class _StubOperator:
    """Classic-operator stand-in: accepts wiring kwargs, supports ``>>``."""

    def __init__(self, task_id=None, **kwargs):
        self.output = _StubXComArg(task_id or "operator")

    def __rshift__(self, other):
        return other


class _StubPropagator:
    """W3C inject stand-in: writes a spec-shaped traceparent fixture."""

    def inject(self, carrier):
        carrier["traceparent"] = "00-" + "a" * 32 + "-" + "b" * 16 + "-01"


class _DagBodyExecutionTests(unittest.TestCase):
    """Shared harness: execute real ``@task`` bodies with stubbed Airflow/OTel.

    Pins body logic only — NOT scheduling, XCom, retries, or context
    injection.  Subclasses set ``DAG_FILENAME``/``EXPECTED_BODIES`` and
    feed hand-computed fixtures through ``_run()``; expected values are
    independent literals, never recomputed from the code.
    """

    DAG_FILENAME = ""
    EXPECTED_BODIES: tuple[str, ...] = ()

    def _stub_modules(self):
        modules = _build_stub_modules()
        sdk = modules["airflow.sdk"]
        sdk.dag = lambda *a, **k: (lambda f: f)
        self.task_bodies = {}

        def capture_task(func):
            self.task_bodies[func.__name__] = func

            def placeholder(*args, **kwargs):
                return _StubXComArg(func.__name__)

            placeholder.__name__ = func.__name__
            return placeholder

        capture_task.branch = capture_task
        sdk.task = capture_task
        self.meter = _StubMeter()
        modules["opentelemetry.metrics"].get_meter = lambda *a, **k: self.meter

        def task_span(name, **kw):
            return _RecordingSpan(name, [])

        modules["common"] = _make_module("common")
        modules["common.observability"] = _make_module(
            "common.observability", task_span=task_span
        )
        modules["common"].observability = modules["common.observability"]
        return modules

    def setUp(self):
        modules = self._stub_modules()
        with mock.patch.dict(sys.modules, modules):
            self.namespace = runpy.run_path(str(DAG_PATHS[self.DAG_FILENAME]))
        self.assertEqual(list(self.task_bodies), list(self.EXPECTED_BODIES))

    def _run(self, name, *args):
        with mock.patch("time.sleep"):
            return self.task_bodies[name](*args)


class OrdersPipelineExecutionTests(_DagBodyExecutionTests):
    """orders_pipeline body logic: malformed injection, validation, tax,
    buckets, aggregation."""

    DAG_FILENAME = "orders_pipeline.py"
    EXPECTED_BODIES = (
        "extract_orders",
        "validate_orders",
        "transform_orders",
        "load_orders",
    )

    def test_extract_malformed_indices(self):
        orders = self._run("extract_orders")
        self.assertEqual(len(orders), 240)
        self.assertEqual(orders[0]["order_id"], "ORD-00000")
        self.assertEqual(orders[-1]["order_id"], "ORD-00239")
        # 239 * 7 minutes after 2026-01-01T00:00Z.
        self.assertEqual(orders[-1]["created_at"], "2026-01-02T03:53:00+00:00")
        # amount=-1.0 at index % 41 == 0; region="" at index % 67 == 0.
        self.assertEqual(
            [o["order_id"] for o in orders if o["amount"] == -1.0],
            [
                "ORD-00000",
                "ORD-00041",
                "ORD-00082",
                "ORD-00123",
                "ORD-00164",
                "ORD-00205",
            ],
        )
        self.assertEqual(
            [o["order_id"] for o in orders if o["region"] == ""],
            ["ORD-00000", "ORD-00067", "ORD-00134", "ORD-00201"],
        )
        # 6 + 4 malformed, overlapping only at index 0 => 9 rejected.
        self.assertEqual(len(self._run("validate_orders", orders)), 231)
        self.assertEqual(self.meter.counters["orders.rejected"].calls, [(9, None)])

    def test_chain_hand_computed(self):
        raw = [
            {"order_id": "ORD-T001", "region": "north", "amount": 100.00},
            {"order_id": "ORD-T002", "region": "south", "amount": 50.00},
            {"order_id": "ORD-T003", "region": "east", "amount": 300.00},
            {"order_id": "ORD-T004", "region": "west", "amount": 200.00},
            {"order_id": "ORD-BAD-AMOUNT", "region": "north", "amount": -1.00},
            {"order_id": "ORD-BAD-REGION", "region": "", "amount": 75.00},
        ]
        valid = self._run("validate_orders", raw)
        self.assertEqual(
            [o["order_id"] for o in valid],
            ["ORD-T001", "ORD-T002", "ORD-T003", "ORD-T004"],
        )
        transformed = self._run("transform_orders", valid)
        # north/east 8% tax, else 6%; bucket on total: high>=300, medium>=100.
        self.assertEqual(
            [(o["tax"], o["total"], o["bucket"]) for o in transformed],
            [
                (8.0, 108.0, "medium"),
                (3.0, 53.0, "low"),
                (24.0, 324.0, "high"),
                (12.0, 212.0, "medium"),
            ],
        )
        self.assertEqual(
            self._run("load_orders", transformed),
            {
                "rows_loaded": 4,
                "total_revenue": 697.0,
                "revenue_by_region": {
                    "east": 324.0,
                    "north": 108.0,
                    "south": 53.0,
                    "west": 212.0,
                },
                "high_value_orders": 1,
            },
        )
        self.assertEqual(
            self.meter.histograms["orders.batch.revenue"].calls, [(697.0, None)]
        )

    def test_validate_edges(self):
        rows = [
            {"amount": 0.0, "region": "north"},
            {"amount": -1.0, "region": ""},
            {"amount": 10.0, "region": ""},
            {"amount": 10.0, "region": "north"},
        ]
        self.assertEqual(
            self._run("validate_orders", rows),
            [{"amount": 10.0, "region": "north"}],
        )
        self.assertEqual(self.meter.counters["orders.rejected"].calls, [(3, None)])
        self.assertEqual(self._run("validate_orders", []), [])

    def test_transform_bucket_boundaries(self):
        rows = [
            {"order_id": "B-100", "region": "south", "amount": 94.34},
            {"order_id": "B-099", "region": "south", "amount": 94.33},
            {"order_id": "B-300", "region": "north", "amount": 277.78},
            {"order_id": "B-299", "region": "north", "amount": 277.77},
            {"order_id": "B-OTHER", "region": "central", "amount": 75.00},
        ]
        transformed = self._run("transform_orders", rows)
        self.assertEqual(
            [(o["tax"], o["total"], o["bucket"]) for o in transformed],
            [
                (5.66, 100.0, "medium"),
                (5.66, 99.99, "low"),
                (22.22, 300.0, "high"),
                (22.22, 299.99, "medium"),
                (4.5, 79.5, "low"),
            ],
        )


class DataQualityPipelineExecutionTests(_DagBodyExecutionTests):
    """data_quality_pipeline body logic: check literals and the
    healthy/degraded report consolidation (checks fail by return
    value, never by raising — see the DAG docstring)."""

    DAG_FILENAME = "data_quality_pipeline.py"
    EXPECTED_BODIES = (
        "check_freshness",
        "check_schema",
        "check_volume",
        "build_quality_report",
    )

    def test_checks_pass_with_literals(self):
        freshness = self._run("check_freshness")
        self.assertEqual(freshness["check"], "freshness")
        self.assertEqual(freshness["age_minutes"], 45.0)
        self.assertEqual(freshness["max_age_minutes"], 120)
        self.assertEqual(freshness["status"], "pass")

        schema = self._run("check_schema")
        self.assertEqual(schema["missing_columns"], [])
        self.assertEqual(schema["unexpected_columns"], ["ingested_at"])
        # Unexpected columns alone do not fail the schema check.
        self.assertEqual(schema["status"], "pass")

        volume = self._run("check_volume")
        self.assertEqual(volume["row_count"], 4820)
        self.assertEqual(volume["min_expected"], 1000)
        self.assertEqual(volume["max_expected"], 10000)
        self.assertEqual(volume["status"], "pass")

        self.assertEqual(
            self.meter.counters["dq.checks.run"].calls,
            [
                (1, {"check_type": "freshness", "outcome": "pass"}),
                (1, {"check_type": "schema", "outcome": "pass"}),
                (1, {"check_type": "volume", "outcome": "pass"}),
            ],
        )

    def test_report_healthy_and_degraded(self):
        passing = [
            {"check": "freshness", "status": "pass"},
            {"check": "schema", "status": "pass"},
            {"check": "volume", "status": "pass"},
        ]
        report = self._run("build_quality_report", *passing)
        self.assertEqual(report["overall_status"], "healthy")
        self.assertEqual(report["checks_run"], 3)
        self.assertEqual(report["failed_checks"], [])
        self.assertEqual(
            report["details"],
            {"freshness": "pass", "schema": "pass", "volume": "pass"},
        )
        self.assertIn("generated_at", report)

        degraded = self._run(
            "build_quality_report",
            {"check": "freshness", "status": "fail"},
            {"check": "schema", "status": "pass"},
            {"check": "volume", "status": "fail"},
        )
        self.assertEqual(degraded["overall_status"], "degraded")
        # Failed checks are listed in input order.
        self.assertEqual(degraded["failed_checks"], ["freshness", "volume"])
        self.assertEqual(
            degraded["details"],
            {"freshness": "fail", "schema": "pass", "volume": "fail"},
        )


class MlPipelineExecutionTests(_DagBodyExecutionTests):
    """ml_training_pipeline body logic: deterministic dataset/train
    metrics, the promotion gate (incl. force_archive override), and
    branch routing.  Context params are stubbed per test."""

    DAG_FILENAME = "ml_training_pipeline.py"
    EXPECTED_BODIES = (
        "generate_dataset",
        "train_model",
        "evaluate_model",
        "promote_or_archive",
        "promote_model",
        "archive_model",
    )

    def _stub_modules(self):
        self.context_params: dict[str, object] = {}
        modules = super()._stub_modules()
        sdk = modules["airflow.sdk"]
        class _StubParam:
            def __init__(self, default=None, **kwargs):
                pass

        sdk.Param = _StubParam
        sdk.get_current_context = lambda: {"params": self.context_params}
        return modules

    def test_generate_dataset_is_deterministic(self):
        first = self._run("generate_dataset")
        second = self._run("generate_dataset")
        self.assertEqual(first, second)
        self.assertEqual(first["rows"], 1500)
        self.assertEqual(first["features"], 24)
        self.assertEqual(first["seed"], 20260101)
        self.assertEqual(first["snapshot"], "2026-01-01T00:00:00+00:00")
        self.assertTrue(0 < first["positive_class_ratio"] < 1)

    def test_train_model_metrics_from_seed(self):
        model = self._run("train_model", {"seed": 20260101, "rows": 1500})
        self.assertEqual(
            model,
            {
                "model_version": "risk-model-v1-20260101",
                "algorithm": "gradient_boosting",
                "epochs": 12,
                "rows_trained": 1500,
                "accuracy": 0.81,
                "f1_score": 0.79,
            },
        )
        # seed % 7 == 0 lands accuracy exactly on the 0.80 gate.
        boundary = self._run("train_model", {"seed": 7, "rows": 1500})
        self.assertEqual(boundary["accuracy"], 0.8)
        self.assertEqual(boundary["f1_score"], 0.78)

    def _evaluate(self, accuracy):
        model = {
            "model_version": "risk-model-v1-20260101",
            "algorithm": "gradient_boosting",
            "accuracy": accuracy,
            "epochs": 12,
            "rows_trained": 1500,
            "f1_score": 0.79,
        }
        return self._run("evaluate_model", model)

    def test_evaluate_gate_and_force_archive(self):
        payload = self._evaluate(0.81)
        self.assertEqual(payload["precision"], 0.82)
        self.assertEqual(payload["recall"], 0.77)
        self.assertEqual(payload["quality_gate"], 0.8)
        self.assertTrue(payload["target_met"])
        self.assertFalse(payload["force_archive"])
        # Exactly at the gate passes; below it fails; force_archive
        # overrides a passing accuracy.
        self.assertTrue(self._evaluate(0.8)["target_met"])
        self.assertFalse(self._evaluate(0.79)["target_met"])
        self.context_params = {"force_archive": True}
        forced = self._evaluate(0.81)
        self.assertFalse(forced["target_met"])
        self.assertTrue(forced["force_archive"])
        self.assertEqual(
            self.meter.histograms["ml.model.accuracy"].calls,
            [
                (0.81, {"ml.model.algorithm": "gradient_boosting"}),
                (0.8, {"ml.model.algorithm": "gradient_boosting"}),
                (0.79, {"ml.model.algorithm": "gradient_boosting"}),
                (0.81, {"ml.model.algorithm": "gradient_boosting"}),
            ],
        )

    def test_promote_and_archive_bodies(self):
        payload = {
            "model_version": "risk-model-v1-20260101",
            "algorithm": "gradient_boosting",
            "accuracy": 0.81,
            "target_met": True,
            "force_archive": False,
        }
        promoted = self._run("promote_model", payload)
        self.assertEqual(
            promoted,
            {
                "model_version": "risk-model-v1-20260101",
                "action": "promoted",
                "accuracy": 0.81,
                "stage": "production_candidate",
            },
        )
        self.assertEqual(
            self.meter.counters["ml.models.promoted"].calls,
            [(1, {"ml.model.algorithm": "gradient_boosting"})],
        )
        # Below-gate archive reason names the gate...
        below_gate = {**payload, "target_met": False, "accuracy": 0.79}
        archived = self._run("archive_model", below_gate)
        self.assertEqual(
            archived,
            {
                "model_version": "risk-model-v1-20260101",
                "action": "archived",
                "accuracy": 0.79,
                "reason": "accuracy below gate 0.8",
            },
        )
        # ...while a forced archive of a passing model says so.
        forced = self._run(
            "archive_model", {**payload, "target_met": False, "force_archive": True}
        )
        self.assertEqual(forced["reason"], "force_archive requested")

    def test_full_chain_default_seed_promotes(self):
        dataset = self._run("generate_dataset")
        model = self._run("train_model", dataset)
        payload = self._run("evaluate_model", model)
        self.assertEqual(
            self._run("promote_or_archive", payload), "promote_model"
        )
        promoted = self._run("promote_model", payload)
        self.assertEqual(promoted["stage"], "production_candidate")
        self.assertEqual(promoted["accuracy"], 0.81)
        self.assertEqual(promoted["action"], "promoted")

    def test_branch_routing(self):
        base = {
            "model_version": "risk-model-v1-20260101",
            "accuracy": 0.81,
            "quality_gate": 0.8,
        }
        self.assertEqual(
            self._run("promote_or_archive", {**base, "target_met": True}),
            "promote_model",
        )
        self.assertEqual(
            self._run("promote_or_archive", {**base, "target_met": False}),
            "archive_model",
        )


class OperatorShowcaseExecutionTests(_DagBodyExecutionTests):
    """operator_patterns_showcase hooks/bodies with stubbed operators.

    Pins hook behaviour (init + current-span tagging with operator-name
    fallback, flush-on-post) and the traceparent produce/verify chain.
    Also executes the operator bodies themselves: the BashOperator command
    via a real ``bash -c`` subprocess and the PythonOperator callable via
    the captured operator wiring.  Scheduling, XCom, retries and Airflow
    context injection remain Airflow's and are not exercised here.
    """

    DAG_FILENAME = "operator_patterns_showcase.py"
    EXPECTED_BODIES = ("verify_trace_propagation",)

    def _stub_modules(self):
        self.hook_calls: list[str] = []
        self.current_span = _RecordingSpan("worker.verify_bash_hooks", [])
        modules = super()._stub_modules()
        common_obs = modules["common.observability"]
        common_obs.init_task_observability = lambda: self.hook_calls.append("init")
        common_obs.flush_observability = lambda: self.hook_calls.append("flush")
        common_obs.deployment_environment = lambda: "team-c"
        modules["airflow.sdk.observability"].trace.get_current_span = (
            lambda: self.current_span
        )
        for package in (
            "airflow.providers",
            "airflow.providers.standard",
            "airflow.providers.standard.operators",
            "opentelemetry.trace.propagation",
        ):
            modules[package] = _make_module(package)
        # Capturing operator stand-ins: record each operator's wiring
        # kwargs (bash_command, python_callable/op_kwargs, hooks) by
        # task_id so tests can execute the real bodies Airflow would run.
        self.captured_operators: dict[str, _StubOperator] = {}
        test_case = self

        class _CapturingOperator(_StubOperator):
            def __init__(self, task_id=None, **kwargs):
                super().__init__(task_id=task_id, **kwargs)
                self.task_id = task_id
                self.operator_kwargs = kwargs
                test_case.captured_operators[task_id] = self

        modules["airflow.providers.standard.operators.bash"] = _make_module(
            "airflow.providers.standard.operators.bash",
            BashOperator=_CapturingOperator,
        )
        modules["airflow.providers.standard.operators.python"] = _make_module(
            "airflow.providers.standard.operators.python",
            PythonOperator=_CapturingOperator,
        )
        modules["opentelemetry.trace.propagation.tracecontext"] = _make_module(
            "opentelemetry.trace.propagation.tracecontext",
            TraceContextTextMapPropagator=_StubPropagator,
        )
        return modules

    def test_hooks_tag_current_span_and_flush(self):
        pre_execute = self.namespace["otel_pre_execute"]
        post_execute = self.namespace["otel_post_execute"]

        # ti without an operator attr: fall back to task.operator_name.
        ti = types.SimpleNamespace()
        task = types.SimpleNamespace(operator_name="BashOperator")
        pre_execute({"ti": ti, "task": task})
        self.assertEqual(self.hook_calls, ["init"])
        self.assertEqual(
            self.current_span.attributes,
            {
                "deployment.environment.name": "team-c",
                "airflow.operator": "BashOperator",
            },
        )

        # ti.operator wins when present.
        self.current_span.attributes.clear()
        ti_with_operator = types.SimpleNamespace(operator="PythonOperator")
        pre_execute({"ti": ti_with_operator, "task": task})
        self.assertEqual(
            self.current_span.attributes["airflow.operator"], "PythonOperator"
        )

        # No ti at all: init still runs, but nothing is tagged.
        self.current_span.attributes.clear()
        self.hook_calls.clear()
        pre_execute({})
        self.assertEqual(self.hook_calls, ["init"])
        self.assertEqual(self.current_span.attributes, {})

        # No operator attrs anywhere: the task's class name is the
        # last-resort operator identity.
        self.current_span.attributes.clear()
        pre_execute({"ti": ti, "task": _StubOperator(task_id="verify_bash_hooks")})
        self.assertEqual(
            self.current_span.attributes["airflow.operator"], "_StubOperator"
        )

        # A non-recording span is left alone.
        self.current_span.attributes.clear()
        self.current_span.is_recording = lambda: False
        pre_execute({"ti": ti, "task": task})
        self.assertEqual(self.current_span.attributes, {})

        post_execute({})
        self.assertEqual(self.hook_calls[-1], "flush")

        # Execute the BashOperator body for real.  The captured wiring pins
        # the same hook functions; the command itself ("echo ... &&
        # date -u") needs only bash + coreutils -- no Airflow context, env
        # beyond PATH, or filesystem effects -- so run it via bash -c in a
        # throwaway cwd with a minimal PATH-only environment.
        import tempfile

        bash_operator = self.captured_operators["verify_bash_hooks"]
        self.assertIs(bash_operator.operator_kwargs["pre_execute"], pre_execute)
        self.assertIs(bash_operator.operator_kwargs["post_execute"], post_execute)
        bash_command = bash_operator.operator_kwargs["bash_command"]
        minimal_env = {
            "PATH": os.environ.get("PATH", "/usr/local/bin:/usr/bin:/bin")
        }
        with tempfile.TemporaryDirectory() as tmp_cwd:
            process = subprocess.run(
                ["bash", "-c", bash_command],
                cwd=tmp_cwd,
                env=minimal_env,
                capture_output=True,
                text=True,
                check=False,
                timeout=30,
            )
        self.assertEqual(process.returncode, 0, process.stderr)
        output_lines = process.stdout.splitlines()
        self.assertEqual(
            output_lines[0], "operator_patterns_showcase bash hook check"
        )
        self.assertGreaterEqual(len(output_lines), 2)  # the `date -u` line
        self.assertTrue(output_lines[1].strip())

    def test_python_operator_and_consumer_chain(self):
        # Execute the PythonOperator body via the captured operator wiring
        # (its python_callable with its op_kwargs, default {}), not by
        # reaching into the DAG namespace directly.
        python_operator = self.captured_operators["emit_trace_context"]
        python_callable = python_operator.operator_kwargs["python_callable"]
        self.assertIs(python_callable, self.namespace["run_python_operator"])
        op_kwargs = python_operator.operator_kwargs.get("op_kwargs", {})
        with mock.patch("time.sleep"):
            payload = python_callable(**op_kwargs)
        self.assertEqual(payload["airflow/trace_sampled"], True)
        traceparent = payload["airflow/dagrun_parent_trace_context"]
        self.assertIsNotNone(self.namespace["TRACEPARENT_RE"].fullmatch(traceparent))
        self.assertEqual(
            self.meter.counters["showcase.operator.executions"].calls,
            [(1, {"airflow.operator": "PythonOperator"})],
        )

        verified = self._run("verify_trace_propagation", payload)
        self.assertEqual(verified, {"verified": True, "traceparent": traceparent})

        rejected = self._run("verify_trace_propagation", {})
        self.assertEqual(rejected, {"verified": False, "traceparent": ""})


# ---------------------------------------------------------------------------
# Compose stack contracts
# ---------------------------------------------------------------------------
# Rendered-contract helpers.  The deployment files ``extends:`` services
# from deployments/_common/compose.yaml, so the settings that matter (OTEL
# exporters, networks, shared environment) no longer appear literally in
# each deployment file.  These tests therefore validate the
# *effective* configuration from ``docker compose config``, which resolves
# YAML anchors, merge keys, ``extends`` inheritance and ${VAR}
# interpolation exactly as a real invocation does.  Interpolation inputs
# are pinned to dummy values in the subprocess environment so renders are
# hermetic: a developer's real .env or shell variables can neither change
# the outcome nor leak into assertion output.
_RENDERED_COMPOSE_CACHE: dict[tuple[str, bool], dict] = {}

# Supporting services that intentionally carry no Airflow environment.
_COMPOSE_SUPPORTING_SERVICES = frozenset({"postgres", "redis"})

_DUMMY_INTERPOLATION = {
    "MAPLE_INGEST_KEY": "dummy-ingest-key",
    "AIRFLOW_FERNET_KEY": "dummy-fernet-key",
    "AIRFLOW_JWT_SECRET": "dummy-jwt-secret",
    "AIRFLOW_ADMIN_USERNAME": "dummy-admin-user",
    "AIRFLOW_ADMIN_PASSWORD": "dummy-admin-password",
    "AIRFLOW_ADMIN_EMAIL": "dummy-admin@example.invalid",
}
_LOCAL_OTLP_ENDPOINT = "http://maple:4318"
_REMOTE_OTLP_ENDPOINT = "https://maple.remote.example.invalid"


def _rendered_compose(environment: str, *, remote: bool = False) -> dict:
    """Return the effective Compose model for one deployment.

    Uses the standard CLI form documented in each deployment file, run
    from the repository root::

        docker compose --env-file .env.example \
            -f deployments/<env>/compose.yaml config --format json

    ``remote=True`` renders the remote-server mode documented in the
    deployment headers (MAPLE_NETWORK_EXTERNAL=false and
    MAPLE_OTLP_ENDPOINT pointing at the observability server).
    """
    cache_key = (environment, remote)
    if cache_key in _RENDERED_COMPOSE_CACHE:
        return _RENDERED_COMPOSE_CACHE[cache_key]
    env = {
        key: value
        for key, value in os.environ.items()
        if not key.startswith(("MAPLE_", "AIRFLOW_", "COMPOSE_"))
    }
    env.update(_DUMMY_INTERPOLATION)
    env["MAPLE_OTLP_ENDPOINT"] = (
        _REMOTE_OTLP_ENDPOINT if remote else _LOCAL_OTLP_ENDPOINT
    )
    env["MAPLE_NETWORK_EXTERNAL"] = "false" if remote else "true"
    command = [
        "docker",
        "compose",
        "--env-file",
        ".env.example",
        "-f",
        f"deployments/{environment}/compose.yaml",
        "config",
        "--format",
        "json",
    ]
    process = subprocess.run(
        command,
        cwd=ROOT,
        env=env,
        capture_output=True,
        text=True,
        check=False,
        timeout=60,
    )
    if process.returncode != 0:
        raise AssertionError(
            f"docker compose config failed for {environment} "
            f"(remote={remote}): {process.stderr.strip()}"
        )
    rendered = json.loads(process.stdout)
    _RENDERED_COMPOSE_CACHE[cache_key] = rendered
    return rendered


def _airflow_services(rendered: dict) -> dict:
    """Services carrying the shared Airflow environment (all but postgres/redis)."""
    return {
        name: service
        for name, service in rendered.get("services", {}).items()
        if name not in _COMPOSE_SUPPORTING_SERVICES
    }


def _service_environment(service: dict) -> dict:
    environment = service.get("environment") or {}
    if isinstance(environment, dict):
        return environment
    # Compose can also render the list form ["KEY=value", ...].
    parsed = {}
    for entry in environment:
        key, _, value = entry.partition("=")
        parsed[key] = value
    return parsed


def _service_networks(service: dict) -> set[str]:
    networks = service.get("networks") or []
    if isinstance(networks, dict):
        return set(networks)
    return set(networks)


LOOPBACK_PORT_MAPPING = re.compile(
    r"^127\.0\.0\.1:(?P<host_port>\d+):(?P<container_port>\d+)(?:/(?:tcp|udp))?$"
)


def _published_port_mappings(text: str) -> list[str]:
    """Return every short-form host port mapping declared under ``ports:``.

    Only ``ports:`` blocks are scanned, so named volumes (``./dags:/opt/...``)
    and healthcheck bodies cannot be mistaken for published host ports.
    """
    mappings: list[str] = []
    in_ports = False
    for line in text.splitlines():
        if re.match(r"^[ \t]*ports:[ \t]*$", line):
            in_ports = True
            continue
        if not in_ports:
            continue
        stripped = line.strip()
        if not stripped or stripped.startswith("#"):
            continue
        match = re.match(
            r"^[ \t]*-[ \t]*[\"']?(?P<value>[^\"'\s#]+)[\"']?[ \t]*$", line
        )
        if match is None:
            in_ports = False
            continue
        mappings.append(match.group("value"))
    return mappings


class TeamsRegistryTests(unittest.TestCase):
    """deployments/teams.yaml is the single source for team identity."""

    @classmethod
    def setUpClass(cls):
        spec = importlib.util.spec_from_file_location(
            "fleet_status_under_test", ROOT / "scripts" / "fleet_status.py"
        )
        cls.fleet_status = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(cls.fleet_status)
        cls.registry = cls.fleet_status.load_team_registry()

    def test_registry_covers_every_compose_environment(self):
        self.assertTrue(self.registry, "teams.yaml parsed to an empty registry")
        self.assertEqual(set(self.registry), set(COMPOSE_FILES))
        self.assertEqual(set(self.registry), set(COMPOSE_ENVIRONMENTS))
        self.assertEqual(list(self.registry), ["team-a", "team-b", "team-c"])

    def test_image_and_version_literals_agree(self):
        # The Airflow version + image tag are spelled in places that
        # cannot share a variable (Makefile, two shell scripts, the
        # Compose ${IMAGE:-\} fallback, the Dockerfile base image and
        # each team's service.version).  Pin them together so a
        # one-place bump fails loudly instead of drifting silently.
        def image_default(text: str) -> str:
            match = re.search(r"\$\{IMAGE:-([^}]+)\}", text)
            self.assertIsNotNone(match)
            return match.group(1)

        makefile = re.search(
            r"^IMAGE \?= (\S+)$",
            (ROOT / "Makefile").read_text(encoding="utf-8"),
            re.MULTILINE,
        )
        self.assertIsNotNone(makefile)
        defaults = {
            makefile.group(1),
            image_default((ROOT / "scripts" / "airflow-up.sh").read_text(encoding="utf-8")),
            image_default((ROOT / "scripts" / "build-image.sh").read_text(encoding="utf-8")),
            image_default(
                (ROOT / "deployments" / "_common" / "compose.yaml").read_text(encoding="utf-8")
            ),
        }
        self.assertEqual(len(defaults), 1, defaults)
        image = defaults.pop()
        version = image.rsplit(":", 1)[-1]
        dockerfile = re.search(
            r"^FROM apache/airflow:([0-9.]+)-python",
            (ROOT / "docker" / "airflow" / "Dockerfile").read_text(encoding="utf-8"),
            re.MULTILINE,
        )
        self.assertIsNotNone(dockerfile)
        self.assertEqual(dockerfile.group(1), version)
        self.assertEqual(version, DEFAULT_SERVICE_VERSION)
        for team, path in COMPOSE_FILES.items():
            with self.subTest(team=team):
                match = re.search(r"service\.version=([0-9.]+)", path.read_text(encoding="utf-8"))
                self.assertIsNotNone(match)
                self.assertEqual(match.group(1), version)

    def test_registry_matches_compose_files(self):
        for team, info in self.registry.items():
            with self.subTest(team=team):
                text = COMPOSE_FILES[team].read_text(encoding="utf-8")
                self.assertIn(f"OTEL_SERVICE_NAME: {info['service']}", text)
                self.assertIn(f"deployment.environment.name={team},", text)
                self.assertIn(f"/opt/airflow/dags/{team}", text)
                self.assertIn(f"127.0.0.1:{info['port']}:8080", text)
                if info.get("flower_port"):
                    self.assertIn(
                        f"127.0.0.1:{info['flower_port']}:5555", text
                    )

    def test_registry_matches_dag_folders(self):
        for team, info in self.registry.items():
            with self.subTest(team=team):
                stems = {
                    path.stem
                    for path in (DAGS_DIR / team).glob("*.py")
                    if path.name != "__init__.py"
                }
                self.assertEqual(stems, set(info["dags"]))
                self.assertLessEqual(set(info["trace_dags"]), set(info["dags"]))
        # The no-telemetry baseline is run but never expected to trace.
        self.assertNotIn("plain_reference", self.registry["team-a"]["trace_dags"])

    def test_docs_team_tables_match_registry(self):
        readme = (ROOT / "README.md").read_text(encoding="utf-8")
        demo = (ROOT / "docs" / "DEMO.md").read_text(encoding="utf-8")
        for team, info in self.registry.items():
            with self.subTest(team=team):
                for document in (readme, demo):
                    self.assertIn(f"`{info['service']}`", document)
                    self.assertIn(info["executor"], document)
                    for dag in info["dags"]:
                        self.assertIn(f"`{dag}`", document)
        # HANDOFF's diagram is the remaining copy: pin executor, port and
        # full DAG IDs against the registry (its mermaid labels carry no
        # service names or backticks, so substring asserts differ).
        handoff = (ROOT / "HANDOFF.md").read_text(encoding="utf-8")
        mermaid = handoff.split("```mermaid", 1)[1].split("```", 1)[0]
        for team, info in self.registry.items():
            with self.subTest(team=team, document="HANDOFF.md"):
                # Each team's mermaid box is one line carrying its port,
                # executor and DAG ids together.
                box = next(
                    line
                    for line in mermaid.splitlines()
                    if f":{info['port']}" in line
                )
                self.assertIn(info["executor"], box)
                for dag in info["dags"]:
                    self.assertIn(dag, box)

    def test_verifier_and_cli_parsers_agree_on_registry(self):
        # verify-all.sh consumes verify_all.py's parser; the CLI carries its
        # own copy for standalone use. Both must read the committed registry
        # identically or the two surfaces drift.
        process = subprocess.run(
            [
                sys.executable,
                str(ROOT / "scripts" / "verify_all.py"),
                "teams",
                str(ROOT / "deployments" / "teams.yaml"),
            ],
            capture_output=True,
            text=True,
            check=False,
            timeout=60,
        )
        self.assertEqual(process.returncode, 0, process.stderr)
        rows = {}
        for line in process.stdout.splitlines():
            team, port, service, dags, trace_dags, flower = line.split("\t")
            rows[team] = {
                "port": int(port),
                "service": service,
                "dags": dags.split(),
                "trace_dags": trace_dags.split(),
                "flower_port": int(flower) if flower else None,
            }
        self.assertEqual(list(rows), list(self.registry))
        for team, info in self.registry.items():
            with self.subTest(team=team):
                self.assertEqual(rows[team]["port"], info["port"])
                self.assertEqual(rows[team]["service"], info["service"])
                self.assertEqual(rows[team]["dags"], info["dags"])
                self.assertEqual(rows[team]["trace_dags"], info["trace_dags"])
                self.assertEqual(
                    rows[team]["flower_port"], info.get("flower_port")
                )

    def test_shell_entrypoints_read_registry_not_hardcoded_teams(self):
        # The registry load lives in the shared _lib.sh (sourced by every
        # entrypoint), not copied per script.
        for name in (
            "airflow-up.sh",
            "airflow-down.sh",
            "airflow-logs.sh",
            "airflow-trigger.sh",
            "verify-all.sh",
        ):
            with self.subTest(script=name):
                text = (ROOT / "scripts" / name).read_text(encoding="utf-8")
                self.assertIn("_lib.sh", text)
        verify_all = (ROOT / "scripts" / "verify-all.sh").read_text(encoding="utf-8")
        self.assertIn("\nload_teams\n", verify_all)

    def test_media_assets_are_copied_at_render_time_not_committed(self):
        script = (ROOT / "scripts" / "render-media.sh").read_text(encoding="utf-8")
        self.assertIn("docs/screenshots/team-*.png", script)
        self.assertIn("media-src/fframes/team-demo/media", script)
        # Clean sync: stale screenshots must not linger in the walkthrough.
        self.assertIn('rm -f "$TEAM_DEMO_MEDIA"/team_*.png', script)
        # snake_case rename: team-trace-detail.png -> team_trace_detail.png.
        self.assertIn("team_${stem//-/_}.png", script)
        # No-screenshot guard: an unmatched glob must fail loudly, not
        # silently render a walkthrough without screenshots.
        self.assertIn(
            "error: no screenshots matched docs/screenshots/team-*.png", script
        )
        gitignore = (ROOT / ".gitignore").read_text(encoding="utf-8")
        self.assertIn("media-src/fframes/team-demo/media/team_*.png", gitignore)

    @unittest.skipUnless(
        shutil.which("docker"),
        "docker compose is needed to validate rendered effective settings",
    )
    def test_rendered_executor_matches_registry(self):
        for team, info in self.registry.items():
            with self.subTest(team=team):
                rendered = _rendered_compose(team)
                env_map = _service_environment(rendered["services"]["api-server"])
                self.assertEqual(
                    env_map.get("AIRFLOW__CORE__EXECUTOR"), info["executor"]
                )


class DagFolderLayoutTests(unittest.TestCase):
    def test_each_dag_lives_in_its_team_folder(self):
        for filename, path in DAG_PATHS.items():
            with self.subTest(dag=filename):
                self.assertTrue(path.is_file(), f"{path} is missing")
                self.assertIn(path.parent.name, COMPOSE_ENVIRONMENTS)

    def test_no_dags_are_left_at_the_shared_root(self):
        # `common/` holds shared helpers; every DAG belongs to one team.
        root_dags = sorted(path.name for path in DAGS_DIR.glob("*.py"))
        self.assertEqual(root_dags, [])


class ComposeContractTests(unittest.TestCase):
    @unittest.skipUnless(
        shutil.which("docker"),
        "docker compose is needed to validate rendered effective settings",
    )
    def test_compose_refuses_to_start_without_required_airflow_secrets(self):
        # Fernet/JWT/admin credentials have no defaults: an incomplete .env
        # must fail rendering with a named variable, not silently fall back
        # to well-known demo values.
        env = {
            key: value
            for key, value in os.environ.items()
            if not key.startswith(("MAPLE_", "AIRFLOW_", "COMPOSE_"))
        }
        env.update(_DUMMY_INTERPOLATION)
        for missing in (
            "AIRFLOW_FERNET_KEY",
            "AIRFLOW_JWT_SECRET",
            "AIRFLOW_ADMIN_PASSWORD",
        ):
            with self.subTest(missing=missing):
                partial = dict(env)
                del partial[missing]
                process = subprocess.run(
                    [
                        "docker",
                        "compose",
                        "--env-file",
                        "/dev/null",
                        "-f",
                        "deployments/team-a/compose.yaml",
                        "config",
                        "--format",
                        "json",
                    ],
                    cwd=ROOT,
                    env=partial,
                    capture_output=True,
                    text=True,
                    check=False,
                    timeout=60,
                )
                self.assertNotEqual(process.returncode, 0)
                self.assertIn(missing, process.stderr)

    def test_maple_image_tracks_latest_with_always_pull(self):
        # Maple floats on :latest (unlike the digest-pinned Airflow base):
        # pull_policy: always makes every `make maple-up` refresh it, so
        # there is no pinned digest to bump by hand.
        compose_text = MAPLE_COMPOSE.read_text(encoding="utf-8")
        self.assertIn("image: ghcr.io/mapletechlabs/maple:latest", compose_text)
        self.assertRegex(compose_text, r"(?m)^\s+pull_policy:\s*always\s*$")
        self.assertNotIn("@sha256:", compose_text)
        maple_up = (ROOT / "scripts" / "maple-up.sh").read_text(encoding="utf-8")
        self.assertIn("maple_compose up -d", maple_up)
        # Datastores float on a major tag but are digest-pinned, and the
        # Airflow services carry an explicit shutdown grace period.
        common = (ROOT / "deployments" / "_common" / "compose.yaml").read_text(
            encoding="utf-8"
        )
        self.assertRegex(common, r"image:\s*postgres:16@sha256:[0-9a-f]{64}")
        self.assertRegex(common, r"image:\s*redis:7-alpine@sha256:[0-9a-f]{64}")
        self.assertRegex(common, r"(?m)^\s+stop_grace_period:\s*30s\s*$")

    def test_maple_health_is_probed_from_the_host_not_the_container(self):
        # The Maple image ships no HTTP client; a bash /dev/tcp healthcheck
        # breaks silently if the image drops bash. Health must be probed
        # from the host script against the published loopback port instead.
        compose_text = MAPLE_COMPOSE.read_text(encoding="utf-8")
        self.assertIsNone(re.search(r"(?m)^\s+healthcheck\s*:", compose_text))
        self.assertNotIn("/dev/tcp", compose_text)
        maple_up = (ROOT / "scripts" / "maple-up.sh").read_text(encoding="utf-8")
        self.assertIn("curl -fsS", maple_up)
        self.assertIn("http://localhost:4318/health", maple_up)
        self.assertNotIn(".State.Health", maple_up)

    def test_published_demo_ports_bind_to_loopback_only(self):
        # Demo stacks publish Maple, the Airflow API and Flower.  Binding to
        # 0.0.0.0 (Compose's default for "HOST:CONTAINER") exposes the whole
        # host's network, so every mapping must pin 127.0.0.1 explicitly.
        stacks = {"maple": MAPLE_COMPOSE, **COMPOSE_FILES}
        for stack, path in stacks.items():
            with self.subTest(stack=stack):
                text = path.read_text(encoding="utf-8")
                mappings = _published_port_mappings(text)
                self.assertTrue(mappings, f"{stack} compose file publishes no ports")
                for mapping in mappings:
                    with self.subTest(stack=stack, mapping=mapping):
                        self.assertFalse(
                            mapping.startswith("0.0.0.0"),
                            f"{stack} publishes {mapping} on every interface",
                        )
                        self.assertRegex(mapping, LOOPBACK_PORT_MAPPING)

    @unittest.skipUnless(
        shutil.which("docker"),
        "docker compose is needed to validate rendered effective settings",
    )
    def test_rendered_compose_contracts(self):
        # Effective Compose settings that live in the shared base file and
        # reach every Airflow service via the included base, asserted on the
        # rendered model: OTLP exporter/protocol/endpoint and network
        # membership in both local and remote modes; DAG folder and
        # deployment identity in local mode (identity stays in each
        # deployment file, merged over the shared base environment).
        for environment in COMPOSE_FILES:
            for remote in (False, True):
                with self.subTest(environment=environment, remote=remote):
                    rendered = _rendered_compose(environment, remote=remote)
                    # Compose omits `external` from the rendered model
                    # when it is false.
                    network = rendered.get("networks", {}).get("maple-obs", {})
                    self.assertEqual(network.get("name"), "maple-obs")
                    self.assertIs(network.get("external", False), not remote)
                    services = _airflow_services(rendered)
                    self.assertTrue(services)
                    expected_endpoint = (
                        _REMOTE_OTLP_ENDPOINT if remote else _LOCAL_OTLP_ENDPOINT
                    )
                    for name, service in services.items():
                        with self.subTest(
                            environment=environment, remote=remote, service=name
                        ):
                            env_map = _service_environment(service)
                            self.assertEqual(
                                env_map.get("OTEL_TRACES_EXPORTER"),
                                "otlp_proto_http",
                            )
                            self.assertEqual(
                                env_map.get("OTEL_EXPORTER_OTLP_PROTOCOL"),
                                "http/protobuf",
                            )
                            self.assertEqual(
                                env_map.get("OTEL_EXPORTER_OTLP_ENDPOINT"),
                                expected_endpoint,
                            )
                            networks = _service_networks(service)
                            self.assertIn("maple-obs", networks)
                            self.assertIn("default", networks)
                            if not remote:
                                self.assertEqual(
                                    env_map.get("AIRFLOW__CORE__DAGS_FOLDER"),
                                    f"/opt/airflow/dags/{environment}",
                                )
                                self.assertEqual(
                                    env_map.get("PYTHONPATH"), "/opt/airflow/dags"
                                )
                                self.assertEqual(
                                    env_map.get("OTEL_SERVICE_NAME"),
                                    f"airflow-{environment}",
                                )
                                self.assertEqual(
                                    env_map.get("AIRFLOW__API_AUTH__JWT_ISSUER"),
                                    f"airflow-{environment}",
                                )
                                resource_attributes = env_map.get(
                                    "OTEL_RESOURCE_ATTRIBUTES", ""
                                )
                                self.assertIn(
                                    f"deployment.environment.name={environment}",
                                    resource_attributes,
                                )
                                self.assertIn(
                                    "service.version=", resource_attributes
                                )
                                self.assertIn(
                                    "vcs.repository.url.full=", resource_attributes
                                )

    def test_remote_deployment_settings_are_documented(self):
        # Assert .env.example contains the documented default settings.
        # (Rendered remote-mode propagation is pinned by the rendered
        # compose contract tests above.)
        env_example = pathlib.Path(ROOT / ".env.example").read_text(encoding="utf-8")
        self.assertIn("MAPLE_OTLP_ENDPOINT=http://maple:4318", env_example)
        self.assertIn("MAPLE_NETWORK_EXTERNAL=true", env_example)

if __name__ == "__main__":
    unittest.main()
