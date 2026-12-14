"""Unit tests for ``scripts/verify_all.py``.

No network, Docker, deployment or DAG triggering: the pure helpers behind
``scripts/verify-all.sh`` (run listing/picking, health-component gating and
exact Maple span/run matching) are exercised with canned JSON shaped like
the real Airflow 3.4.1 / Maple output.

Run:
    python3 -m unittest tests/test_verify_all.py -v
"""

from __future__ import annotations

import base64
import contextlib
import io
import json
import os
import pathlib
import re
import subprocess
import sys
import tempfile
import time
import unittest
from typing import ClassVar
from unittest import mock

ROOT = pathlib.Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))

import verify_all as va  # noqa: E402

SMOKE_RUN = "manual__2026-12-12T16:11:50.421519+00:00"
ORDERS_RUN = "manual__2026-12-12T16:12:20.123456+00:00"
DAG_RUNS = {"platform_smoke": SMOKE_RUN, "orders_pipeline": ORDERS_RUN}


def dag_run_span(dag_id, run_id, *, name=None, timestamp="2026-12-12T16:12:30Z", trace="t" * 32):
    attributes = {}
    if dag_id is not None:
        attributes["airflow.dag_id"] = dag_id
    if run_id is not None:
        attributes["airflow.dag_run.run_id"] = run_id
    return {
        "traceId": trace,
        "spanName": name if name is not None else f"dag_run.{dag_id}",
        "timestamp": timestamp,
        "attributes": attributes,
    }


def both_dag_spans():
    return [
        dag_run_span("platform_smoke", SMOKE_RUN, timestamp="2026-12-12T16:11:59Z"),
        dag_run_span("orders_pipeline", ORDERS_RUN, timestamp="2026-12-12T16:12:30Z"),
    ]


def healthy_payload(**overrides):
    payload = {
        "metadatabase": {"status": "healthy"},
        "scheduler": {"status": "healthy", "latest_scheduler_heartbeat": "2026-12-12T18:59:07Z"},
        "triggerer": {"status": "healthy"},
        "dag_processor": {"status": "healthy"},
    }
    payload.update(overrides)
    return payload


def run_main(argv, stdin_text):
    stdout = io.StringIO()
    with mock.patch.object(sys, "stdin", io.StringIO(stdin_text)), contextlib.redirect_stdout(stdout):
        code = va.main(argv)
    return code, stdout.getvalue()


class TestParseRuns(unittest.TestCase):
    def test_parse_runs_shapes(self):
        with self.subTest("leading log lines are skipped"):
            text = 'INFO - starting\n[{"run_id": "manual__1", "state": "running"}]\n'
            self.assertEqual(va.parse_runs(text)[0]["run_id"], "manual__1")
        with self.subTest("no json raises"):
            with self.assertRaises(va.InputError):
                va.parse_runs("no json here")
        with self.subTest("object instead of array raises"):
            with self.assertRaises(va.InputError):
                va.parse_runs('{"run_id": "manual__1"}')
        with self.subTest("non-dict entries are dropped"):
            runs = va.parse_runs('[{"run_id": "a"}, "junk", 7]')
            self.assertEqual(runs, [{"run_id": "a"}])

    def test_load_json_skips_undecodable_bracket(self):
        self.assertEqual(va._load_json('[not json] {"a": 1}'), {"a": 1})
        self.assertEqual(va._load_json('log line [ {"x": 2} ]'), [{"x": 2}])

    def test_load_json_skips_many_undecodable_brackets(self):
        text = "".join("{bad} " for _ in range(31)) + '{"a": 1}'
        self.assertEqual(va._load_json(text), {"a": 1})
        # Cap: a valid value needing a 33rd candidate is never reached.
        text = "".join("{bad} " for _ in range(32)) + '{"a": 1}'
        with self.assertRaises(va.InputError):
            va._load_json(text)


class TestFindRunState(unittest.TestCase):
    RUNS: ClassVar[list[dict[str, str]]] = [
        {"run_id": "manual__a", "state": "success"},
        {"run_id": "manual__ab", "state": "failed"},
    ]

    def test_exact_run_id(self):
        self.assertEqual(va.find_run_state(self.RUNS, "manual__a"), "success")
        self.assertEqual(va.find_run_state(self.RUNS, "manual__ab"), "failed")
        dup_runs = [
            {"run_id": "manual__x", "state": "first"},
            {"run_id": "manual__x", "state": "second"},
        ]
        self.assertEqual(va.find_run_state(dup_runs, "manual__x"), "first")

    def test_prefix_is_not_a_match(self):
        self.assertIsNone(va.find_run_state(self.RUNS, "manual__"))

    def test_unknown_run_returns_none(self):
        self.assertIsNone(va.find_run_state(self.RUNS, "manual__zzz"))


class TestHealthOk(unittest.TestCase):
    def test_health_ok_table(self):
        missing_scheduler = healthy_payload()
        del missing_scheduler["scheduler"]
        missing_metadatabase = healthy_payload()
        del missing_metadatabase["metadatabase"]
        cases = [
            ("all-components-healthy", healthy_payload(), True),
            (
                "only-required-present-and-healthy",
                {
                    "metadatabase": {"status": "healthy"},
                    "scheduler": {"status": "healthy"},
                },
                True,
            ),
            (
                "unhealthy-scheduler",
                healthy_payload(scheduler={"status": "unhealthy"}),
                False,
            ),
            (
                "unhealthy-optional-component",
                healthy_payload(triggerer={"status": "unhealthy"}),
                False,
            ),
            ("missing-scheduler", missing_scheduler, False),
            ("missing-metadatabase", missing_metadatabase, False),
            (
                "status-case-sensitive",
                healthy_payload(scheduler={"status": "Healthy"}),
                False,
            ),
            (
                "status-trailing-space",
                healthy_payload(scheduler={"status": "healthy "}),
                False,
            ),
            ("missing-status", healthy_payload(scheduler={}), False),
            (
                "non-dict-component",
                healthy_payload(scheduler="healthy"),
                False,
            ),
            ("empty-payload", {}, False),
            ("list-payload", [], False),
            ("none-payload", None, False),
            ("string-payload", "healthy", False),
        ]
        for name, payload, expected in cases:
            with self.subTest(name=name):
                self.assertEqual(va.health_ok(payload), expected)


class TestSpanIdentity(unittest.TestCase):
    def test_dag_id_sources(self):
        cases = [
            (
                "attribute-wins-over-worker-name",
                dag_run_span("platform_smoke", SMOKE_RUN, name="worker.smoke_test"),
                "platform_smoke",
            ),
            (
                "exact-span-name",
                {"spanName": "dag_run.platform_smoke", "attributes": {}},
                "platform_smoke",
            ),
            (
                "fallback-when-attribute-absent",
                {
                    "spanName": "dag_run.platform_smoke",
                    "attributes": {"airflow.dag_run.run_id": SMOKE_RUN},
                },
                "platform_smoke",
            ),
            (
                "longer-dag-id-is-its-own-identity",
                dag_run_span("platform_smoke_v2", "manual__x"),
                "platform_smoke_v2",
            ),
            (
                "empty-attribute-falls-back-to-name",
                {
                    "spanName": "dag_run.platform_smoke",
                    "attributes": {"airflow.dag_id": ""},
                },
                "platform_smoke",
            ),
            (
                "unrelated-span-name-has-no-identity",
                {
                    "spanName": "platform.smoke.verify",
                    "attributes": {"note": "platform_smoke"},
                },
                None,
            ),
        ]
        for name, span, expected in cases:
            with self.subTest(name=name):
                if expected is None:
                    self.assertIsNone(va.span_dag_id(span))
                else:
                    self.assertEqual(va.span_dag_id(span), expected)

    def test_run_id_from_attribute_only(self):
        self.assertEqual(va.span_run_id(dag_run_span("platform_smoke", SMOKE_RUN)), SMOKE_RUN)
        self.assertIsNone(va.span_run_id(dag_run_span("platform_smoke", None)))
        self.assertIsNone(va.span_run_id({"spanName": "dag_run.platform_smoke"}))


class TestPickTraces(unittest.TestCase):
    def test_pick_traces_matches_exact_runs(self):
        with self.subTest("both dags exact runs match"):
            payload = {"spans": both_dag_spans()}
            chosen, count = va.pick_traces(payload, DAG_RUNS)
            self.assertEqual(count, 2)
            self.assertEqual(chosen["spanName"], "dag_run.orders_pipeline")  # newest

        with self.subTest("other run of same dag does not satisfy specific run"):
            spans = [
                *both_dag_spans(),
                dag_run_span(
                    "platform_smoke",
                    "manual__earlier",
                    timestamp="2026-12-12T15:00:00Z",
                ),
            ]
            _chosen, count = va.pick_traces({"spans": spans}, DAG_RUNS)
            self.assertEqual(count, 2)

        with self.subTest("non-dict spans are ignored"):
            spans = [*both_dag_spans(), "junk", None, 42]
            _, count = va.pick_traces({"spans": spans}, DAG_RUNS)
            self.assertEqual(count, 2)

    def test_pick_traces_rejects_non_matches(self):
        def task_span_spans():
            spans = both_dag_spans()
            spans[0]["spanName"] = "task_run.smoke_test"
            return spans

        def missing_trace_id_spans():
            spans = both_dag_spans()
            del spans[0]["traceId"]
            return spans

        cases = [
            ("task-span-not-root", {"spans": task_span_spans()}, DAG_RUNS),
            (
                "substring-dag-id",
                {
                    "spans": [
                        dag_run_span("platform_smoke_v2", SMOKE_RUN),
                        *both_dag_spans()[1:],
                    ]
                },
                DAG_RUNS,
            ),
            (
                "dag-id-in-unrelated-attribute",
                {
                    "spans": [
                        *both_dag_spans()[1:],
                        {
                            "spanName": "dag_run.unrelated_pipeline",
                            "timestamp": "2026-12-12T16:13:00Z",
                            "attributes": {
                                "note": "ran platform_smoke and orders_pipeline"
                            },
                        },
                    ]
                },
                DAG_RUNS,
            ),
            (
                "span-name-merely-containing-prefix",
                {
                    "spans": [
                        *both_dag_spans()[1:],
                        {
                            "spanName": "x.dag_run.platform_smoke",
                            "attributes": {},
                            "timestamp": "2026-12-12T16:13:00Z",
                        },
                    ]
                },
                DAG_RUNS,
            ),
            (
                "wrong-run-id",
                {
                    "spans": [
                        dag_run_span(
                            "platform_smoke", "manual__someone_elses_run"
                        ),
                        *both_dag_spans()[1:],
                    ]
                },
                DAG_RUNS,
            ),
            (
                # Maple root-span summaries (no --span-name) have empty
                # attributes, so no run_id can match.
                "missing-run-id-attribute",
                {
                    "spans": [
                        *both_dag_spans()[1:],
                        {
                            "spanName": "dag_run.platform_smoke",
                            "attributes": {},
                            "timestamp": "2026-12-12T16:13:00Z",
                        },
                    ]
                },
                DAG_RUNS,
            ),
            (
                "missing-trace-id",
                {"spans": missing_trace_id_spans()},
                DAG_RUNS,
            ),
            (
                "only-one-dag-present",
                {"spans": both_dag_spans()[:1]},
                DAG_RUNS,
            ),
            ("empty-spans", {"spans": []}, DAG_RUNS),
            ("missing-spans-key", {}, DAG_RUNS),
            ("spans-not-a-list", {"spans": "nope"}, DAG_RUNS),
            ("payload-is-list", [], DAG_RUNS),
            ("payload-none", None, DAG_RUNS),
            ("empty-expected", {"spans": both_dag_spans()}, {}),
        ]
        for name, payload, expected in cases:
            with self.subTest(name=name):
                self.assertIsNone(va.pick_traces(payload, expected))


class TestHasService(unittest.TestCase):
    SERVICES: ClassVar[list[dict[str, str]]] = [{"name": "airflow-team-a"}, {"name": "airflow-team-a-2"}, {"name": "maple"}]

    def test_exact_name_matches(self):
        self.assertTrue(va.has_service(self.SERVICES, "airflow-team-a"))

    def test_prefix_is_not_a_match(self):
        self.assertFalse(va.has_service(self.SERVICES, "airflow-de"))
        self.assertFalse(va.has_service(self.SERVICES, "airflow"))

    def test_non_list_input(self):
        self.assertFalse(va.has_service({"name": "airflow-team-a"}, "airflow-team-a"))
        self.assertFalse(va.has_service(None, "airflow-team-a"))
        self.assertFalse(
            va.has_service(["junk", None, {"name": "x"}], "airflow-team-a")
        )


class TestTeamsMode(unittest.TestCase):
    FIXTURE = (
        "# comment\n"
        "team-x:\n"
        "  title: Team X — Example\n"
        "  port: 9001\n"
        "  executor: LocalExecutor\n"
        "  service: airflow-team-x\n"
        "  environment: team-x\n"
        "  dags: alpha plain_reference\n"
        "  trace_dags: alpha\n"
        "\n"
        "team-y:\n"
        "  port: 9002\n"
        "  service: airflow-team-y\n"
        "  dags: beta\n"
        "  trace_dags: beta\n"
    )

    def test_parse_and_tsv_from_fixture(self):
        teams = va.parse_teams_registry(self.FIXTURE.splitlines())
        self.assertEqual(list(teams), ["team-x", "team-y"])
        self.assertEqual(teams["team-x"]["port"], 9001)
        self.assertEqual(teams["team-x"]["dags"], ["alpha", "plain_reference"])
        self.assertEqual(teams["team-x"]["trace_dags"], ["alpha"])
        self.assertEqual(teams["team-y"]["service"], "airflow-team-y")

        with tempfile.TemporaryDirectory() as tmp:
            path = pathlib.Path(tmp) / "teams.yaml"
            path.write_text(self.FIXTURE, encoding="utf-8")
            stdout = io.StringIO()
            with contextlib.redirect_stdout(stdout):
                code = va.main(["teams", str(path)])
        self.assertEqual(code, 0)
        self.assertEqual(
            stdout.getvalue(),
            "team-x\t9001\tairflow-team-x\talpha plain_reference\talpha\t\n"
            "team-y\t9002\tairflow-team-y\tbeta\tbeta\t\n",
        )

    def test_teams_file_edges(self):
        with self.subTest("missing file is a usage error"):
            stderr = io.StringIO()
            with contextlib.redirect_stderr(stderr):
                code = va.main(["teams", "/nonexistent/teams.yaml"])
            self.assertEqual(code, va.EXIT_USAGE)
            self.assertIn("cannot read teams registry", stderr.getvalue())

        with self.subTest("empty registry prints nothing"):
            with tempfile.TemporaryDirectory() as tmp:
                path = pathlib.Path(tmp) / "teams.yaml"
                path.write_text("", encoding="utf-8")
                code, out = run_main(["teams", str(path)], "")
            self.assertEqual(code, 0)
            self.assertEqual(out, "")


class ShellContractTests(unittest.TestCase):
    """Pins for the bash driver <-> python seam.

    verify-all.sh talks to verify_all.py by mode name and exit code;
    renaming a mode or the teams TSV shape in python alone would break
    the live driver silently, so both sides are pinned here.
    """

    def test_verify_all_modes_exist_in_shell_driver(self):
        driver = (ROOT / "scripts" / "verify-all.sh").read_text(encoding="utf-8")
        for mode in ("health", "runs-state", "maple-services", "maple-pick"):
            with self.subTest(mode=mode):
                self.assertIn(f'"$VERIFY_PY" {mode}', driver)

    def test_lib_read_env_compose_and_load_errors(self):
        with tempfile.TemporaryDirectory() as tmp:
            env_file = pathlib.Path(tmp) / ".env"
            env_file.write_bytes(b'QUOTED="quoted val"\r\nPLAIN=abc\r\n')
            stub = pathlib.Path(tmp) / "docker"
            stub.write_text("#!/bin/sh\nprintf '%s\\n' \"$*\"\n", encoding="utf-8")
            stub.chmod(0o755)
            base_env = {
                **os.environ,
                "PATH": f"{tmp}:{os.environ['PATH']}",
                "DOCKER_HOST": "unix:///var/run/docker.sock",
            }

            def run_lib(script, extra_env):
                return subprocess.run(
                    ["bash", "-c", script],
                    cwd=ROOT,
                    env={**base_env, **extra_env},
                    capture_output=True,
                    text=True,
                    timeout=60,
                    check=False,
                )

            source_lib = f'source "{ROOT}/scripts/_lib.sh"\n'
            # read_env: first match wins, CR and surrounding quotes stripped.
            proc = run_lib(
                source_lib + 'read_env QUOTED; printf "\\n"; read_env PLAIN; printf "\\n"',
                {"ENV_FILE": str(env_file)},
            )
            self.assertEqual(proc.returncode, 0, proc.stderr)
            self.assertEqual(proc.stdout, "quoted val\nabc\n")
            # compose(): --env-file only when the file exists.
            proc = run_lib(
                source_lib + "compose team-a config -q",
                {"ENV_FILE": str(env_file)},
            )
            self.assertEqual(proc.returncode, 0, proc.stderr)
            self.assertIn(f"--env-file {env_file}", proc.stdout)
            proc = run_lib(
                source_lib + "compose team-a config -q",
                {"ENV_FILE": str(pathlib.Path(tmp) / "missing.env")},
            )
            self.assertEqual(proc.returncode, 0, proc.stderr)
            self.assertNotIn("--env-file", proc.stdout)
            self.assertIn("deployments/team-a/compose.yaml", proc.stdout)
            # A relative ENV_FILE is canonicalised against the repo root.
            proc = run_lib(
                source_lib + 'printf "%s" "$ENV_FILE"',
                {"ENV_FILE": "relative.env"},
            )
            self.assertEqual(proc.returncode, 0, proc.stderr)
            self.assertEqual(proc.stdout, str(ROOT / "relative.env"))
            # An ENV_FILE that is a directory fails loudly in compose()
            # instead of being silently dropped.
            envdir = pathlib.Path(tmp) / "envdir"
            envdir.mkdir()
            proc = run_lib(
                source_lib + "compose team-a config -q",
                {"ENV_FILE": str(envdir)},
            )
            self.assertEqual(proc.returncode, 1)
            self.assertIn("not a regular file", proc.stderr)
            # An explicit empty DOCKER_HOST= opts out of Kiri selection.
            if pathlib.Path("/run/kiri/docker.sock").exists():
                proc = run_lib(
                    source_lib + 'printf "%s" "$DOCKER_HOST"',
                    {"DOCKER_HOST": ""},
                )
                self.assertEqual(proc.returncode, 0, proc.stderr)
                self.assertEqual(proc.stdout, "")
            # load_teams: missing registry is a hard error.
            proc = run_lib(
                source_lib + "load_teams",
                {"TEAMS_FILE": str(pathlib.Path(tmp) / "nope.yaml")},
            )
            self.assertEqual(proc.returncode, 1)
            self.assertIn("missing team registry", proc.stderr)

    def _helper_workspace(self, tmp_path: str) -> tuple[pathlib.Path, dict[str, str]]:
        root = pathlib.Path(tmp_path)
        (root / "scripts").mkdir()
        (root / "helpers").mkdir()
        (root / "scripts" / "_lib.sh").write_text(
            (ROOT / "scripts" / "_lib.sh").read_text(encoding="utf-8"),
            encoding="utf-8",
        )
        for name in ("setup.sh", "check_connection.sh", "doctor.sh"):
            target = root / "helpers" / name
            target.write_text(
                (ROOT / "helpers" / name).read_text(encoding="utf-8"),
                encoding="utf-8",
            )
            target.chmod(0o755)
        (root / ".env.example").write_text(
            "MAPLE_INGEST_KEY=replace-with-maple-ingest-key\n"
            "AIRFLOW_FERNET_KEY=replace-with-fernet-key\n",
            encoding="utf-8",
        )
        fleet_stub = """import sys
name = sys.argv[-1] if len(sys.argv) > 1 else ""
if name == "bad401":
    print("error: deployment 'bad401' unreachable: FleetStatusError: credential lookup failed with HTTP 401")
    raise SystemExit(1)
if name == "bad401raw":
    print("error: deployment 'bad401raw' unreachable: HTTPError: HTTP Error 401: Unauthorized")
    raise SystemExit(1)
if name == "bad404":
    print("error: deployment 'bad404' unreachable: FleetStatusError: DAG list failed with HTTP 404")
    raise SystemExit(1)
if name == "badconn":
    print("error: deployment 'badconn' unreachable: URLError: <urlopen error [Errno 111] Connection refused>")
    raise SystemExit(1)
if name == "port401":
    print("error: deployment 'port401' unreachable: URLError: <urlopen error [Errno 111] Connection refused> http://127.0.0.1:4010")
    raise SystemExit(1)
if name == "badcfg":
    print("usage: fleet_status.py [-h] [--timeout TIMEOUT] selection")
    raise SystemExit(2)
print(name + " | ok")
"""
        (root / "scripts" / "fleet_status.py").write_text(
            fleet_stub, encoding="utf-8"
        )
        env = {
            **os.environ,
            "DOCKER_HOST": "unix:///var/run/docker.sock",
            "ENV_FILE": str(root / ".env"),
        }
        env.pop("AIRFLOW_FLEET_DEPLOYMENTS", None)
        env.pop("MAPLE_ACCESS_TOKEN", None)
        return root, env

    def _old_python_stub(self, stubbin: pathlib.Path) -> None:
        import shutil

        real = shutil.which("python3")
        stub = stubbin / "python3"
        stub.write_text(
            '#!/bin/sh\ncase "$*" in\n  *version_info*) exit 1 ;;\nesac\n'
            f'exec {real} "$@"\n',
            encoding="utf-8",
        )
        stub.chmod(0o755)

    def test_setup_scaffolds_env_once(self):
        with tempfile.TemporaryDirectory() as tmp:
            root, env = self._helper_workspace(tmp)
            proc = subprocess.run(
                ["bash", "helpers/setup.sh"],
                cwd=root,
                env=env,
                capture_output=True,
                text=True,
                timeout=60,
                check=False,
            )
            self.assertEqual(proc.returncode, 0, proc.stderr)
            env_file = root / ".env"
            self.assertTrue(env_file.exists())
            self.assertEqual(env_file.stat().st_mode & 0o777, 0o600)
            self.assertIn("placeholders still to fill", proc.stdout)
            before = env_file.read_bytes()
            proc2 = subprocess.run(
                ["bash", "helpers/setup.sh"],
                cwd=root,
                env=env,
                capture_output=True,
                text=True,
                timeout=60,
                check=False,
            )
            self.assertEqual(proc2.returncode, 0, proc2.stderr)
            self.assertIn("already exists", proc2.stdout)
            self.assertEqual(env_file.read_bytes(), before)

    def test_setup_refuses_invalid_env_targets(self):
        with tempfile.TemporaryDirectory() as tmp:
            root, env = self._helper_workspace(tmp)
            target = root / "envdir"
            target.mkdir()
            target.chmod(0o755)
            env["ENV_FILE"] = str(target)
            proc = subprocess.run(
                ["bash", "helpers/setup.sh"],
                cwd=root,
                env=env,
                capture_output=True,
                text=True,
                timeout=60,
                check=False,
            )
            self.assertEqual(proc.returncode, 1)
            self.assertIn("not a regular file", proc.stderr)
            self.assertNotIn("OK created", proc.stdout)
            self.assertEqual(target.stat().st_mode & 0o777, 0o755)
            self.assertFalse((target / ".env.example").exists())

            env["ENV_FILE"] = str(root / "missing" / ".env")
            proc = subprocess.run(
                ["bash", "helpers/setup.sh"],
                cwd=root,
                env=env,
                capture_output=True,
                text=True,
                timeout=60,
                check=False,
            )
            self.assertEqual(proc.returncode, 1)
            self.assertIn("could not create", proc.stderr)
            self.assertNotIn("OK created", proc.stdout)

            (root / ".env.example").unlink()
            env["ENV_FILE"] = str(root / "new.env")
            proc = subprocess.run(
                ["bash", "helpers/setup.sh"],
                cwd=root,
                env=env,
                capture_output=True,
                text=True,
                timeout=60,
                check=False,
            )
            self.assertEqual(proc.returncode, 1)
            self.assertIn(".env.example is missing", proc.stderr)
            self.assertFalse((root / "new.env").exists())

    def test_fleet_deployment_names_mirror_cli(self):
        with tempfile.TemporaryDirectory() as tmp:
            root, env = self._helper_workspace(tmp)
            env_file = root / ".env"
            env_file.write_text(
                "export AIRFLOW_FLEET_DEPLOYMENTS=Prod-One, prod-two ,Prod-One\n",
                encoding="utf-8",
            )

            def names(extra_env: dict[str, str] | None = None) -> subprocess.CompletedProcess:
                run_env = {**env, "AIRFLOW_FLEET_DEPLOYMENTS": ""}
                run_env.pop("AIRFLOW_FLEET_DEPLOYMENTS")
                run_env.update(extra_env or {})
                return subprocess.run(
                    ["bash", "-c", "source scripts/_lib.sh; fleet_deployment_names"],
                    cwd=root,
                    env=run_env,
                    capture_output=True,
                    text=True,
                    timeout=60,
                    check=False,
                )

            proc = names()
            self.assertEqual(proc.returncode, 0, proc.stderr)
            self.assertEqual(proc.stdout, "prod-one\nprod-two\n")
            self.assertNotIn("awk:", proc.stderr)

            proc = names({"AIRFLOW_FLEET_DEPLOYMENTS": ""})
            self.assertEqual(proc.stdout, "team-a\nteam-b\nteam-c\n")

            proc = names({"AIRFLOW_FLEET_DEPLOYMENTS": "*"})
            self.assertEqual(proc.stdout, "*\n")

            env_file.unlink()
            proc = names()
            self.assertEqual(proc.stdout, "team-a\nteam-b\nteam-c\n")
            self.assertNotIn("awk:", proc.stderr)

    def test_setup_fails_for_old_python(self):
        with tempfile.TemporaryDirectory() as tmp:
            root, env = self._helper_workspace(tmp)
            stubbin = root / "bin"
            stubbin.mkdir()
            self._old_python_stub(stubbin)
            env["PATH"] = f"{stubbin}:{os.environ['PATH']}"
            proc = subprocess.run(
                ["bash", "helpers/setup.sh"],
                cwd=root,
                env=env,
                capture_output=True,
                text=True,
                timeout=60,
                check=False,
            )
            self.assertEqual(proc.returncode, 1)
            self.assertIn("FAIL python3", proc.stdout + proc.stderr)
            self.assertTrue((root / ".env").exists())

    def test_check_connection_classifies_failures(self):
        with tempfile.TemporaryDirectory() as tmp:
            root, env = self._helper_workspace(tmp)
            proc = subprocess.run(
                [
                    "bash",
                    "helpers/check_connection.sh",
                    "good",
                    "bad401",
                    "bad401raw",
                    "bad404",
                    "badconn",
                    "port401",
                    "badcfg",
                ],
                cwd=root,
                env=env,
                capture_output=True,
                text=True,
                timeout=60,
                check=False,
            )
            self.assertEqual(proc.returncode, 1, proc.stdout)
            self.assertIn("PASS good", proc.stdout)
            self.assertIn("FAIL bad401", proc.stdout)
            self.assertIn("authentication failed", proc.stdout)
            self.assertIn("FAIL bad401raw", proc.stdout)
            self.assertNotIn("FAIL bad401raw — timed out", proc.stdout)
            self.assertIn("FAIL bad404", proc.stdout)
            self.assertIn("not found", proc.stdout)
            self.assertIn("FAIL badconn", proc.stdout)
            self.assertIn("cannot connect", proc.stdout)
            self.assertIn("FAIL port401", proc.stdout)
            self.assertIn("cannot connect", proc.stdout)
            self.assertNotIn("FAIL port401 — authentication", proc.stdout)
            self.assertIn("FAIL badcfg", proc.stdout)
            self.assertIn("configuration error", proc.stdout)
            self.assertNotIn("FAIL badcfg — timed out", proc.stdout)
            help_proc = subprocess.run(
                ["bash", "helpers/check_connection.sh", "--help", "extra"],
                cwd=root,
                env=env,
                capture_output=True,
                text=True,
                timeout=60,
                check=False,
            )
            self.assertEqual(help_proc.returncode, 0)
            bogus = subprocess.run(
                ["bash", "helpers/check_connection.sh", "--bogus"],
                cwd=root,
                env=env,
                capture_output=True,
                text=True,
                timeout=60,
                check=False,
            )
            self.assertEqual(bogus.returncode, 2)

    def test_doctor_skips_maple_and_warns_placeholders(self):
        with tempfile.TemporaryDirectory() as tmp:
            root, env = self._helper_workspace(tmp)
            env_file = root / ".env"
            env_file.write_text(
                "MAPLE_INGEST_KEY=replace-with-x\n"
                "MAPLE_ACCESS_TOKEN=replace-with-y\n"
                "AIRFLOW_FLEET_DEPLOYMENTS=team-a\n",
                encoding="utf-8",
            )
            env_file.chmod(0o644)
            proc = subprocess.run(
                ["bash", "helpers/doctor.sh"],
                cwd=root,
                env=env,
                capture_output=True,
                text=True,
                timeout=120,
                check=False,
            )
            self.assertEqual(proc.returncode, 0, proc.stdout + proc.stderr)
            self.assertIn("[OK] python3", proc.stdout)
            self.assertIn("expected 600", proc.stdout)
            self.assertIn("placeholders still to fill", proc.stdout)
            self.assertIn("PASS team-a", proc.stdout)
            self.assertIn("[SKIP] Maple not configured", proc.stdout)

    def test_doctor_skips_local_maple_check_for_remote_setup(self):
        with tempfile.TemporaryDirectory() as tmp:
            root, env = self._helper_workspace(tmp)
            env_file = root / ".env"
            env_file.write_text(
                "MAPLE_ACCESS_TOKEN=configured-token\n"
                "MAPLE_INGEST_KEY=configured-key\n"
                "AIRFLOW_FLEET_DEPLOYMENTS=team-a\n",
                encoding="utf-8",
            )
            env_file.chmod(0o600)
            stubbin = root / "bin"
            stubbin.mkdir()
            docker_stub = stubbin / "docker"
            docker_stub.write_text(
                "#!/bin/sh\n"
                'case "$1" in\n'
                "  ps) exit 0 ;;\n"
                "  compose) exit 0 ;;\n"
                "esac\n"
                "exit 0\n",
                encoding="utf-8",
            )
            docker_stub.chmod(0o755)
            env["PATH"] = f"{stubbin}:{os.environ['PATH']}"
            proc = subprocess.run(
                ["bash", "helpers/doctor.sh"],
                cwd=root,
                env=env,
                capture_output=True,
                text=True,
                timeout=120,
                check=False,
            )
            self.assertEqual(proc.returncode, 0, proc.stdout + proc.stderr)
            self.assertIn("local 'maple' container is not running", proc.stdout)
            self.assertIn("ignore for a remote Maple", proc.stdout)

    def test_helpers_tolerate_unparseable_compose_version(self):
        with tempfile.TemporaryDirectory() as tmp:
            root, env = self._helper_workspace(tmp)
            stubbin = root / "bin"
            stubbin.mkdir()
            docker_stub = stubbin / "docker"
            docker_stub.write_text(
                "#!/bin/sh\n"
                'case "$1" in\n'
                "  ps) exit 0 ;;\n"
                "  compose) exit 0 ;;\n"
                "esac\n"
                "exit 0\n",
                encoding="utf-8",
            )
            docker_stub.chmod(0o755)
            env["PATH"] = f"{stubbin}:{os.environ['PATH']}"
            for script in ("helpers/setup.sh", "helpers/doctor.sh"):
                proc = subprocess.run(
                    ["bash", script],
                    cwd=root,
                    env=env,
                    capture_output=True,
                    text=True,
                    timeout=120,
                    check=False,
                )
                self.assertEqual(proc.returncode, 0, proc.stdout + proc.stderr)
                self.assertNotIn("integer expected", proc.stderr)
                # Unknown Compose must be a warning, never a bare OK:
                # setup warns on stderr, doctor prints [WARN] on stdout.
                combined = proc.stdout + proc.stderr
                self.assertIn("version unknown", combined)
                self.assertNotIn("OK docker found (version unknown)", combined)
                self.assertNotIn("[OK] docker present (Compose version unknown)", combined)

            docker_stub.write_text(
                "#!/bin/sh\n"
                'case "$1" in\n'
                "  ps) exit 0 ;;\n"
                '  compose) echo "2.24.0" ;;\n'
                "esac\n"
                "exit 0\n",
                encoding="utf-8",
            )
            proc = subprocess.run(
                ["bash", "helpers/setup.sh"],
                cwd=root,
                env=env,
                capture_output=True,
                text=True,
                timeout=60,
                check=False,
            )
            self.assertEqual(proc.returncode, 0, proc.stderr)
            self.assertIn("older than 2.24.4", proc.stderr)

    def test_doctor_fails_for_old_python(self):
        with tempfile.TemporaryDirectory() as tmp:
            root, env = self._helper_workspace(tmp)
            stubbin = root / "bin"
            stubbin.mkdir()
            self._old_python_stub(stubbin)
            env["PATH"] = f"{stubbin}:{os.environ['PATH']}"
            proc = subprocess.run(
                ["bash", "helpers/doctor.sh"],
                cwd=root,
                env=env,
                capture_output=True,
                text=True,
                timeout=120,
                check=False,
            )
            self.assertEqual(proc.returncode, 1)
            self.assertIn("[FAIL] python3", proc.stdout)

    def test_airflow_up_tightens_env_file_permissions(self):
        with tempfile.TemporaryDirectory() as tmp:
            stubbin = pathlib.Path(tmp) / "bin"
            state = pathlib.Path(tmp) / "state"
            stubbin.mkdir()
            state.mkdir()
            env_file = pathlib.Path(tmp) / ".env"
            env_file.write_text(
                "AIRFLOW_FERNET_KEY=test-fernet\n"
                "AIRFLOW_JWT_SECRET=test-jwt\n"
                "AIRFLOW_ADMIN_USERNAME=admin\n"
                "AIRFLOW_ADMIN_PASSWORD=test-pass\n"
                "MAPLE_INGEST_KEY=test-ingest\n"
                "MAPLE_ACCESS_TOKEN=test-access\n",
                encoding="utf-8",
            )
            env_file.chmod(0o644)
            for name, content in (
                ("docker", _DOCKER_STUB),
                ("curl", _CURL_STUB),
            ):
                stub = stubbin / name
                stub.write_text(content, encoding="utf-8")
                stub.chmod(0o755)
            (state / "make_traces.py").write_text(_TRACES_HELPER, encoding="utf-8")
            (state / "triggers").touch()
            env = {
                **os.environ,
                "PATH": f"{stubbin}:{os.environ['PATH']}",
                "STUB_STATE": str(state),
                "ENV_FILE": str(env_file),
            }
            env.pop("DOCKER_HOST", None)
            proc = subprocess.run(
                ["bash", "scripts/airflow-up.sh", "team-a"],
                cwd=ROOT,
                env=env,
                capture_output=True,
                text=True,
                timeout=120,
                check=False,
            )
            mode = oct(env_file.stat().st_mode)[-3:]
        self.assertEqual(proc.returncode, 0, proc.stdout + proc.stderr)
        self.assertEqual(mode, "600")

    def test_build_image_tags_digest_pull_on_stock_docker(self):
        with tempfile.TemporaryDirectory() as tmp:
            stubbin = pathlib.Path(tmp) / "bin"
            state = pathlib.Path(tmp) / "state"
            stubbin.mkdir()
            state.mkdir()
            docker_stub = stubbin / "docker"
            docker_stub.write_text(
                """#!/usr/bin/env bash
state="$STUB_STATE"
printf '%s\\n' "$*" >> "$state/calls"
case "$1" in
  image)
    ref=""
    if [ "${3:-}" = "--format" ]; then ref="${5:-}"; else ref="${3:-}"; fi
    case "$ref" in
      *@sha256:*) echo sha256:config ;;
      apache/airflow:3.4.1-python3.12) [ -f "$state/base-tagged" ] || exit 1 ;;
      airflow-maple:3.4.1)
        [ -f "$state/built" ] || exit 1
        echo "    airflow-maple:3.4.1  123 bytes"
        ;;
      *) exit 1 ;;
    esac
    ;;
  tag) touch "$state/base-tagged" ;;
  build) touch "$state/built" ;;
  buildx) exit 1 ;;
  pull) : ;;
esac
exit 0
""",
                encoding="utf-8",
            )
            docker_stub.chmod(0o755)
            env = {
                **os.environ,
                "PATH": f"{stubbin}:{os.environ['PATH']}",
                "DOCKER_HOST": "unix:///var/run/docker.sock",
                "STUB_STATE": str(state),
            }
            env.pop("FORCE_PULL", None)
            proc = subprocess.run(
                ["bash", "scripts/build-image.sh"],
                cwd=ROOT,
                env=env,
                capture_output=True,
                text=True,
                timeout=120,
                check=False,
            )
            calls = (state / "calls").read_text(encoding="utf-8")
        self.assertEqual(proc.returncode, 0, proc.stdout + proc.stderr)
        self.assertIn("tag sha256:config apache/airflow:3.4.1-python3.12", calls)
        self.assertIn("skipping base-image identity verification", proc.stderr)
        self.assertIn("Built airflow-maple:3.4.1", proc.stdout)

    def test_airflow_up_refuses_directory_env_file(self):
        with tempfile.TemporaryDirectory() as tmp:
            target = pathlib.Path(tmp) / "envdir"
            target.mkdir()
            target.chmod(0o755)
            env = {
                **os.environ,
                "ENV_FILE": str(target),
            }
            env.pop("DOCKER_HOST", None)
            proc = subprocess.run(
                ["bash", "scripts/airflow-up.sh", "team-a"],
                cwd=ROOT,
                env=env,
                capture_output=True,
                text=True,
                timeout=60,
                check=False,
            )
            self.assertEqual(proc.returncode, 1)
            self.assertIn("not a regular file", proc.stderr)
            self.assertEqual(target.stat().st_mode & 0o777, 0o755)
            self.assertFalse((target / ".env.example").exists())

    def test_airflow_up_generates_placeholder_secrets(self):
        with tempfile.TemporaryDirectory() as tmp:
            stubbin = pathlib.Path(tmp) / "bin"
            state = pathlib.Path(tmp) / "state"
            stubbin.mkdir()
            state.mkdir()
            env_file = pathlib.Path(tmp) / ".env"
            env_file.write_text(
                "AIRFLOW_FERNET_KEY=replace-with-fernet-key\n"
                "AIRFLOW_JWT_SECRET=replace-with-jwt-secret\n"
                "AIRFLOW_ADMIN_USERNAME=admin\n"
                "AIRFLOW_ADMIN_PASSWORD=test-pass\n"
                "MAPLE_INGEST_KEY=replace-with-maple-ingest-key\n"
                "MAPLE_ACCESS_TOKEN=test-access\n",
                encoding="utf-8",
            )
            env_file.chmod(0o644)
            for name, content in (
                ("docker", _DOCKER_STUB),
                ("curl", _CURL_STUB),
            ):
                stub = stubbin / name
                stub.write_text(content, encoding="utf-8")
                stub.chmod(0o755)
            (state / "make_traces.py").write_text(_TRACES_HELPER, encoding="utf-8")
            (state / "triggers").touch()
            env = {
                **os.environ,
                "PATH": f"{stubbin}:{os.environ['PATH']}",
                "STUB_STATE": str(state),
                "ENV_FILE": str(env_file),
            }
            env.pop("DOCKER_HOST", None)
            proc = subprocess.run(
                ["bash", "scripts/airflow-up.sh", "team-a"],
                cwd=ROOT,
                env=env,
                capture_output=True,
                text=True,
                timeout=120,
                check=False,
            )
            updated = env_file.read_text(encoding="utf-8")
            mode = oct(env_file.stat().st_mode)[-3:]
        self.assertEqual(proc.returncode, 0, proc.stdout + proc.stderr)
        self.assertEqual(mode, "600")
        self.assertIn("Generated missing Airflow secrets", proc.stdout)
        self.assertNotIn("replace-with-fernet-key", updated)
        self.assertNotIn("replace-with-jwt-secret", updated)
        self.assertIn("MAPLE_INGEST_KEY=replace-with-maple-ingest-key", updated)
        self.assertIn("MAPLE_ACCESS_TOKEN=test-access", updated)
        fernet = re.search(r"^AIRFLOW_FERNET_KEY=(\S+)$", updated, re.MULTILINE)
        self.assertIsNotNone(fernet)
        self.assertEqual(len(base64.urlsafe_b64decode(fernet.group(1))), 32)

    def _run_airflow_up_stub(
        self, tmp: str, case: str, env_text: str, extra_env: dict[str, str] | None = None
    ):
        base = pathlib.Path(tmp) / case
        stubbin = base / "bin"
        state = base / "state"
        stubbin.mkdir(parents=True)
        state.mkdir(parents=True)
        env_file = base / ".env"
        env_file.write_text(env_text, encoding="utf-8")
        env_file.chmod(0o644)
        for name, content in (("docker", _DOCKER_STUB), ("curl", _CURL_STUB)):
            stub = stubbin / name
            stub.write_text(content, encoding="utf-8")
            stub.chmod(0o755)
        (state / "make_traces.py").write_text(_TRACES_HELPER, encoding="utf-8")
        (state / "triggers").touch()
        env = {
            **os.environ,
            "PATH": f"{stubbin}:{os.environ['PATH']}",
            "STUB_STATE": str(state),
            "ENV_FILE": str(env_file),
        }
        env.pop("DOCKER_HOST", None)
        env.update(extra_env or {})
        proc = subprocess.run(
            ["bash", "scripts/airflow-up.sh", "team-a"],
            cwd=ROOT,
            env=env,
            capture_output=True,
            text=True,
            timeout=180,
            check=False,
        )
        return proc, env_file, state

    _AIRFLOW_UP_ENV = (
        "AIRFLOW_FERNET_KEY=test-fernet\n"
        "AIRFLOW_JWT_SECRET=test-jwt\n"
        "AIRFLOW_ADMIN_USERNAME=admin\n"
        "AIRFLOW_ADMIN_PASSWORD=test-pass\n"
        "MAPLE_INGEST_KEY=test-ingest\n"
        "MAPLE_ACCESS_TOKEN=test-access\n"
    )

    def test_airflow_up_shell_env_wins_over_env_file(self):
        with tempfile.TemporaryDirectory() as tmp:
            # Shell false beats .env true: the script must take the local
            # network branch Compose will actually render.
            proc, _, _ = self._run_airflow_up_stub(
                tmp,
                "shellfalse",
                self._AIRFLOW_UP_ENV + "MAPLE_NETWORK_EXTERNAL=true\n",
                {"MAPLE_NETWORK_EXTERNAL": "false"},
            )
            self.assertEqual(proc.returncode, 0, proc.stdout + proc.stderr)
            self.assertIn("Compose will create a local 'maple-obs' network", proc.stdout)
            self.assertNotIn("external network 'maple-obs' not found", proc.stderr)
            # A non-boolean value is a clear error, not a silent branch.
            proc, _, _ = self._run_airflow_up_stub(
                tmp,
                "bogus",
                self._AIRFLOW_UP_ENV,
                {"MAPLE_NETWORK_EXTERNAL": "bogus"},
            )
            self.assertEqual(proc.returncode, 1)
            self.assertIn("not a boolean", proc.stderr)

    def test_airflow_up_requires_healthy_health_body(self):
        with tempfile.TemporaryDirectory() as tmp:
            # The first two HTTP-200 health responses report an unhealthy
            # scheduler; success must wait for a fully healthy body.
            proc, _, state = self._run_airflow_up_stub(
                tmp,
                "healthbody",
                self._AIRFLOW_UP_ENV,
                {"STUB_HEALTH_UNHEALTHY_FIRST": "2"},
            )
            self.assertEqual(proc.returncode, 0, proc.stdout + proc.stderr)
            self.assertIn("team-a API is healthy", proc.stdout)
            probes = int((state / "health-count").read_text(encoding="utf-8"))
            self.assertGreaterEqual(probes, 3)

    def test_maple_up_rejects_identical_keys_and_old_compose(self):
        with tempfile.TemporaryDirectory() as tmp:
            stubbin = pathlib.Path(tmp) / "bin"
            state = pathlib.Path(tmp) / "state"
            stubbin.mkdir()
            state.mkdir()
            docker_stub = stubbin / "docker"
            docker_stub.write_text(
                "#!/bin/sh\n"
                "printf '%s\\n' \"$*\" >> \"$STUB_STATE/calls\"\n"
                'case "$*" in\n'
                '  *"compose version"*) echo "${STUB_COMPOSE_VER:-2.40.0}" ;;\n'
                "esac\n"
                "exit 0\n",
                encoding="utf-8",
            )
            docker_stub.chmod(0o755)
            env_file = pathlib.Path(tmp) / ".env"

            def run(extra_env: dict[str, str]) -> subprocess.CompletedProcess:
                env = {
                    **os.environ,
                    "PATH": f"{stubbin}:{os.environ['PATH']}",
                    "STUB_STATE": str(state),
                    "ENV_FILE": str(env_file),
                }
                env.pop("DOCKER_HOST", None)
                env.update(extra_env)
                return subprocess.run(
                    ["bash", "scripts/maple-up.sh"],
                    cwd=ROOT,
                    env=env,
                    capture_output=True,
                    text=True,
                    timeout=60,
                    check=False,
                )

            env_file.write_text(
                "MAPLE_INGEST_KEY=aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa\n"
                "MAPLE_ACCESS_TOKEN=aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa\n",
                encoding="utf-8",
            )
            proc = run({})
            self.assertEqual(proc.returncode, 1)
            self.assertIn("must differ", proc.stderr)
            calls = (state / "calls").read_text(encoding="utf-8") if (state / "calls").exists() else ""
            self.assertNotIn("up -d", calls)

            env_file.write_text(
                "MAPLE_INGEST_KEY=aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa\n"
                "MAPLE_ACCESS_TOKEN=bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb\n",
                encoding="utf-8",
            )
            proc = run({"STUB_COMPOSE_VER": "2.20.0"})
            self.assertEqual(proc.returncode, 1)
            self.assertIn("older than 2.24.4", proc.stderr)
            calls = (state / "calls").read_text(encoding="utf-8")
            self.assertNotIn("up -d", calls)

    def _logging_docker_stub(self, tmp: str, body: str):
        stubbin = pathlib.Path(tmp) / "bin"
        state = pathlib.Path(tmp) / "state"
        stubbin.mkdir(parents=True, exist_ok=True)
        state.mkdir(parents=True, exist_ok=True)
        stub = stubbin / "docker"
        stub.write_text(
            "#!/usr/bin/env bash\n"
            "printf '%s\\n' \"$*\" >> \"$STUB_STATE/calls\"\n" + body,
            encoding="utf-8",
        )
        stub.chmod(0o755)
        return stubbin, state

    def _stub_env(self, stubbin: pathlib.Path, state: pathlib.Path, extra=None):
        env = {
            **os.environ,
            "PATH": f"{stubbin}:{os.environ['PATH']}",
            "STUB_STATE": str(state),
        }
        env.pop("DOCKER_HOST", None)
        env.update(extra or {})
        return env

    def test_trigger_all_fails_when_dag_nowhere(self):
        with tempfile.TemporaryDirectory() as tmp:
            stubbin, state = self._logging_docker_stub(
                tmp,
                'case "$*" in\n'
                '  *exec*)\n'
                '    if [ "${STUB_TRIGGER_MODE:-missing}" = missing ]; then\n'
                '      echo "Error: Dag with id not found" >&2; exit 1\n'
                "    fi\n"
                '    echo "triggered-ok" ;;\n'
                "esac\n"
                "exit 0\n",
            )

            def run(mode: str):
                return subprocess.run(
                    ["bash", "scripts/airflow-trigger.sh", "all", "no_such_dag"],
                    cwd=ROOT,
                    env=self._stub_env(stubbin, state, {"STUB_TRIGGER_MODE": mode}),
                    capture_output=True,
                    text=True,
                    timeout=120,
                    check=False,
                )

            proc = run("missing")
            self.assertEqual(proc.returncode, 1, proc.stdout + proc.stderr)
            combined = proc.stdout + proc.stderr
            self.assertIn("is not deployed in team-a", combined)
            self.assertIn("not triggered in any deployment", combined)
            proc = run("ok")
            self.assertEqual(proc.returncode, 0, proc.stdout + proc.stderr)
            self.assertIn("triggered-ok", proc.stdout)

    def test_airflow_down_target_arity_and_volumes_profile(self):
        with tempfile.TemporaryDirectory() as tmp:
            stubbin, state = self._logging_docker_stub(tmp, "exit 0\n")

            def run(args: list[str]):
                return subprocess.run(
                    ["bash", "scripts/airflow-down.sh", *args],
                    cwd=ROOT,
                    env=self._stub_env(stubbin, state),
                    capture_output=True,
                    text=True,
                    timeout=60,
                    check=False,
                )

            proc = run(["team-a", "team-b"])
            self.assertEqual(proc.returncode, 2)
            calls_file = state / "calls"
            self.assertFalse(calls_file.exists())
            proc = run(["team-a", "--volumes"])
            self.assertEqual(proc.returncode, 0, proc.stdout + proc.stderr)
            calls = calls_file.read_text(encoding="utf-8")
            # --profile is a global Compose flag: it must precede `down`.
            self.assertIn("--profile celery down", calls)
            self.assertIn("--volumes", calls)

    def test_maple_down_volumes_refuses_attached_containers(self):
        with tempfile.TemporaryDirectory() as tmp:
            stubbin, state = self._logging_docker_stub(
                tmp,
                'case "$*" in\n'
                '  *"network inspect"*) printf \'%s\' "${STUB_ATTACHED:-maple }" ;;\n'
                "esac\n"
                "exit 0\n",
            )
            env_file = pathlib.Path(tmp) / ".env"
            env_file.write_text("MAPLE_INGEST_KEY=x\n", encoding="utf-8")

            def run(attached: str):
                return subprocess.run(
                    ["bash", "scripts/maple-down.sh", "--volumes"],
                    cwd=ROOT,
                    env=self._stub_env(
                        stubbin,
                        state,
                        {"ENV_FILE": str(env_file), "STUB_ATTACHED": attached},
                    ),
                    capture_output=True,
                    text=True,
                    timeout=60,
                    check=False,
                )

            proc = run("maple airflow-team-a-api-server-1 ")
            self.assertEqual(proc.returncode, 1)
            self.assertIn("still attached", proc.stderr)
            proc = run("maple ")
            self.assertEqual(proc.returncode, 0, proc.stdout + proc.stderr)
            self.assertIn("down", (state / "calls").read_text(encoding="utf-8"))

    def test_setup_fails_when_tighten_fails(self):
        with tempfile.TemporaryDirectory() as tmp:
            root, env = self._helper_workspace(tmp)
            env_file = root / ".env"
            env_file.write_text("EXAMPLE=1\n", encoding="utf-8")
            env_file.chmod(0o644)
            stubbin = root / "bin"
            stubbin.mkdir()
            chmod_stub = stubbin / "chmod"
            chmod_stub.write_text("#!/bin/sh\nexit 1\n", encoding="utf-8")
            chmod_stub.chmod(0o755)
            env["PATH"] = f"{stubbin}:{os.environ['PATH']}"
            proc = subprocess.run(
                ["bash", "helpers/setup.sh"],
                cwd=root,
                env=env,
                capture_output=True,
                text=True,
                timeout=60,
                check=False,
            )
            self.assertEqual(proc.returncode, 1)
            self.assertIn("FAIL could not tighten", proc.stderr)
            self.assertEqual(env_file.stat().st_mode & 0o777, 0o644)

    def test_doctor_labels_demo_defaults(self):
        with tempfile.TemporaryDirectory() as tmp:
            root, env = self._helper_workspace(tmp)
            env.pop("AIRFLOW_FLEET_DEPLOYMENTS", None)
            proc = subprocess.run(
                ["bash", "helpers/doctor.sh"],
                cwd=root,
                env=env,
                capture_output=True,
                text=True,
                timeout=120,
                check=False,
            )
            self.assertEqual(proc.returncode, 0, proc.stdout + proc.stderr)
            self.assertIn(
                "[WARN] deployments: team-a team-b team-c (built-in demo defaults",
                proc.stdout,
            )

    def test_workflow_run_blocks_parse_as_bash(self):
        def blocks(path: pathlib.Path) -> list[str]:
            lines = path.read_text(encoding="utf-8").splitlines()
            found: list[str] = []
            i = 0
            while i < len(lines):
                match = re.match(r"^(\s*)run:\s*\|\s*$", lines[i])
                single = re.match(r"^(\s*)run:\s*(\S.*)$", lines[i])
                if match:
                    indent = len(match.group(1))
                    block: list[str] = []
                    i += 1
                    while i < len(lines):
                        line = lines[i]
                        if line.strip() == "":
                            block.append("")
                            i += 1
                            continue
                        if len(line) - len(line.lstrip()) > indent:
                            block.append(line[indent + 2:] if len(line) > indent + 2 else "")
                            i += 1
                            continue
                        break
                    found.append("\n".join(block))
                elif single:
                    found.append(single.group(2))
                    i += 1
                else:
                    i += 1
            return found

        for name in ("ci.yml", "live-smoke.yml"):
            found = blocks(ROOT / ".github" / "workflows" / name)
            self.assertTrue(found, name)
            for block in found:
                with self.subTest(workflow=name, block=block[:40]):
                    with tempfile.NamedTemporaryFile(
                        "w", suffix=".sh", delete=False, encoding="utf-8"
                    ) as handle:
                        handle.write(block)
                        handle.flush()
                        proc = subprocess.run(
                            ["bash", "-n", handle.name],
                            capture_output=True,
                            text=True,
                            timeout=30,
                            check=False,
                        )
                    pathlib.Path(handle.name).unlink(missing_ok=True)
                    self.assertEqual(proc.returncode, 0, proc.stderr + block)
        # The run-state poll must survive a transient curl/JSON failure.
        smoke = (ROOT / ".github" / "workflows" / "live-smoke.yml").read_text(
            encoding="utf-8"
        )
        self.assertRegex(smoke, r"state=\$\(curl[\s\S]*?\|\| true\)")

    def test_gitignore_covers_secret_files(self):
        lines = (ROOT / ".gitignore").read_text(encoding="utf-8").splitlines()
        for needle in ("*.env", ".envrc", "api-token.txt", "run-id.txt"):
            self.assertIn(needle, lines)

    def test_render_media_validates_before_deleting_and_preserves_gif(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = pathlib.Path(tmp) / "root"
            (root / "scripts").mkdir(parents=True)
            (root / "scripts" / "render-media.sh").write_text(
                (ROOT / "scripts" / "render-media.sh").read_text(encoding="utf-8"),
                encoding="utf-8",
            )
            (root / "docs" / "screenshots").mkdir(parents=True)
            (root / "docs" / "media").mkdir(parents=True)
            stubbin = root / "bin"
            stubbin.mkdir()
            tmpdir = root / "tmp"
            tmpdir.mkdir()
            for proj in ("team-demo", "fleet-cli"):
                binary = (
                    root
                    / "media-src"
                    / "fframes"
                    / proj
                    / "target"
                    / "release"
                    / proj
                )
                binary.parent.mkdir(parents=True)
                binary.write_text(
                    "#!/bin/sh\n"
                    'case "$1" in\n'
                    "  timeline|inspect) exit 0 ;;\n"
                    '  render) prev=""; for a in "$@"; do if [ "$prev" = "-o" ]; then printf x > "$a"; fi; prev="$a"; done ;;\n'
                    "esac\n"
                    "exit 0\n",
                    encoding="utf-8",
                )
                binary.chmod(0o755)
            cargo = stubbin / "cargo"
            cargo.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
            cargo.chmod(0o755)
            ffmpeg = stubbin / "ffmpeg"
            ffmpeg.write_text(
                "#!/bin/sh\n"
                'for last; do :; done\n'
                'printf partial > "$last"\n'
                'if [ "${STUB_FFMPEG_FAIL:-0}" = 1 ]; then exit 1; fi\n'
                "exit 0\n",
                encoding="utf-8",
            )
            ffmpeg.chmod(0o755)
            env = {
                **os.environ,
                "PATH": f"{stubbin}:{os.environ['PATH']}",
                "TMPDIR": str(tmpdir),
            }

            def run(extra: dict[str, str]):
                return subprocess.run(
                    ["bash", "scripts/render-media.sh"],
                    cwd=root,
                    env={**env, **extra},
                    capture_output=True,
                    text=True,
                    timeout=60,
                    check=False,
                )

            # (a) No screenshots: fail before deleting copied media.
            media_dir = root / "media-src" / "fframes" / "team-demo" / "media"
            media_dir.mkdir(parents=True)
            sentinel = media_dir / "team_keep.png"
            sentinel.write_text("keep", encoding="utf-8")
            proc = run({})
            self.assertEqual(proc.returncode, 1)
            self.assertIn("no screenshots matched", proc.stderr)
            self.assertTrue(sentinel.exists())

            # (b) ffmpeg writes a partial GIF then fails: the committed
            # GIF is untouched and no temp dir leaks.
            (root / "docs" / "screenshots" / "team-a.png").write_text(
                "shot", encoding="utf-8"
            )
            gif = root / "docs" / "media" / "team-demo.gif"
            gif.write_text("good-gif", encoding="utf-8")
            proc = run({"STUB_FFMPEG_FAIL": "1"})
            self.assertEqual(proc.returncode, 1, proc.stdout + proc.stderr)
            self.assertEqual(gif.read_text(encoding="utf-8"), "good-gif")
            self.assertEqual(list(tmpdir.iterdir()), [])

    def test_resolve_targets_and_maple_compose(self):
        with tempfile.TemporaryDirectory() as tmp:
            stub = pathlib.Path(tmp) / "docker"
            stub.write_text("#!/bin/sh\nprintf '%s\\n' \"$*\"\n", encoding="utf-8")
            stub.chmod(0o755)
            env = {
                **os.environ,
                "PATH": f"{tmp}:{os.environ['PATH']}",
                "DOCKER_HOST": "unix:///var/run/docker.sock",
                "ENV_FILE": str(ROOT / ".env"),
                "TEAMS_FILE": str(ROOT / "deployments" / "teams.yaml"),
            }
            script = (
                f'source "{ROOT}/scripts/_lib.sh"\n'
                "load_teams\n"
                'resolve_targets all && printf "all:%s\\n" "${TARGETS[*]}"\n'
                'resolve_targets team-b && printf "team-b:%s\\n" "${TARGETS[*]}"\n'
                'resolve_targets bogus || printf "bogus:rejected\\n"\n'
                "maple_compose up -d\n"
                "maple_compose stop\n"
            )
            proc = subprocess.run(
                ["bash", "-c", script],
                cwd=ROOT,
                env=env,
                capture_output=True,
                text=True,
                timeout=60,
                check=False,
            )
        self.assertEqual(proc.returncode, 0, proc.stderr)
        self.assertIn("all:team-a team-b team-c", proc.stdout)
        self.assertIn("team-b:team-b", proc.stdout)
        self.assertIn("bogus:rejected", proc.stdout)
        for verb in ("up -d", "stop"):
            self.assertIn(
                f"compose --env-file {ROOT}/.env -f {ROOT}/compose/maple/compose.yaml {verb}",
                proc.stdout,
            )


_DOCKER_STUB = r"""#!/usr/bin/env bash
state="$STUB_STATE"
printf '%s\n' "docker $*" >> "$state/calls.log"

dispatch_airflow() {
    local sub="$3" dag="" run_id="" prev="" arg line rid=""
    case "$sub" in
        unpause)
            if [[ "${STUB_UNPAUSE_MISSING:-0}" == "1" ]]; then
                echo "DAG $4 does not exist" >&2
                return 1
            fi
            echo "unpaused $4"
            ;;
        trigger)
            for arg in "$@"; do
                if [[ "$prev" == "trigger" ]]; then dag="$arg"; fi
                if [[ "$prev" == "--run-id" ]]; then run_id="$arg"; fi
                prev="$arg"
            done
            echo "$CURRENT_DEPLOY/$dag=$run_id" >> "$state/triggers"
            echo "triggered $dag"
            ;;
        list-runs)
            dag="$4"
            if [[ "$CURRENT_SVC" == "scheduler" && "${STUB_SCHEDULER_FAIL:-0}" == "1" ]]; then
                echo "scheduler unavailable" >&2
                return 1
            fi
            while IFS= read -r line; do
                if [[ "$line" == "$CURRENT_DEPLOY/$dag="* ]]; then rid="${line#*=}"; fi
            done < "$state/triggers"
            printf '[{"run_id": "%s", "state": "%s"}]' "$rid" "${STUB_RUN_STATE:-success}"
            ;;
    esac
}

dispatch_maple() {
    case "$*" in
        *services*)
            if [[ "$*" == *"--format"* ]]; then
                printf '%s' '[{"name": "airflow-team-a"}, {"name": "airflow-team-b"}, {"name": "airflow-team-c"}, {"name": "maple-selfcheck"}]'
            else
                printf '%s\n' "airflow-team-a" "airflow-team-b" "airflow-team-c" "maple-selfcheck"
            fi
            ;;
        *traces*)
            if [[ "${STUB_TRACES_EMPTY:-0}" == "1" ]]; then
                printf '%s' '{"spans": []}'
            else
                python3 "$state/make_traces.py" "$state"
            fi
            ;;
    esac
}

if [[ "$1" == "--context" ]]; then
    shift 2
fi

case "$1" in
    version)
        echo "client=27.0.0 server=27.0.0 kiri=stub"
        ;;
    exec)
        shift
        cid="$1"
        shift
        if [[ "$cid" == fake-cid-* ]] && mkdir "$state/exec-$cid.failed" 2>/dev/null; then
            echo "stale container" >&2
            exit 1
        fi
        case "$*" in
            *maple*) dispatch_maple "$@"; exit $? ;;
            *)
                rest="${cid#fake-cid-}"
                CURRENT_SVC="${rest%%_*}"
                CURRENT_DEPLOY="${rest#*_}"
                dispatch_airflow "$@"; exit $?
                ;;
        esac
        ;;
    compose)
        shift
        deploy="unknown"
        while [[ $# -gt 0 ]]; do
            case "$1" in
                -f) deploy="$(printf '%s' "$2" | sed -E 's#.*/deployments/([^/]+)/.*#\1#')"; shift 2 ;;
                --env-file) shift 2 ;;
                *) break ;;
            esac
        done
        sub="$1"; shift
        case "$sub" in
            ps)
                if [[ "$*" == *"-q"* ]]; then
                    for last; do :; done
                    echo "fake-cid-${last}_${deploy}"
                fi
                ;;
            exec)
                if [[ "$1" == "-T" ]]; then shift; fi
                CURRENT_SVC="$1"; CURRENT_DEPLOY="$deploy"; shift
                case "$*" in
                    *airflow*) dispatch_airflow "$@"; exit $? ;;
                    *) dispatch_maple "$@"; exit $? ;;
                esac
                ;;
            *)
                echo "stub compose $sub ok"
                ;;
        esac
        ;;
esac
exit 0
"""

_CURL_STUB = r"""#!/usr/bin/env bash
url="" out="" want_code=0 prev=""
for arg in "$@"; do
    case "$prev" in
        -o) out="$arg" ;;
        -w) want_code=1 ;;
    esac
    case "$arg" in
        http://*|https://*) url="$arg" ;;
    esac
    prev="$arg"
done
if [[ "${STUB_HEALTH_FAIL:-0}" == "1" && "$url" == *"/api/v2/monitor/health"* ]]; then
    exit 1
fi
body='{}' code=200
case "$url" in
    *":4318/health"*)
        if [[ "${STUB_MAPLE_HEALTH_FAIL:-0}" == "1" ]]; then code=500; fi
        ;;
    *"/v1/traces"*) body='' code=202 ;;
    *"/api/v2/monitor/health"*)
        body='{"metadatabase": {"status": "healthy"}, "scheduler": {"status": "healthy"}, "triggerer": {"status": "healthy"}, "dag_processor": {"status": "healthy"}}'
        if [[ -n "${STUB_HEALTH_UNHEALTHY_FIRST:-}" ]]; then
            cfile="$STUB_STATE/health-count"
            c="$(cat "$cfile" 2>/dev/null || echo 0)"; c=$((c + 1)); echo "$c" > "$cfile"
            if (( c <= STUB_HEALTH_UNHEALTHY_FIRST )); then
                body='{"metadatabase": {"status": "healthy"}, "scheduler": {"status": "unhealthy"}}'
            fi
        fi
        ;;
esac
if [[ -n "$out" ]]; then
    printf '%s' "$body" > "$out"
else
    printf '%s' "$body"
fi
if [[ "$want_code" == "1" ]]; then
    printf '%s' "$code"
fi
exit 0
"""

_SYSTEMCTL_STUB = "#!/usr/bin/env bash\nexit 0\n"

_TRACES_HELPER = '''import json
import sys

state = sys.argv[1]
spans = []
try:
    lines = open(f"{state}/triggers").read().splitlines()
except FileNotFoundError:
    lines = []
for line in lines:
    if "=" not in line:
        continue
    key, run_id = line.split("=", 1)
    dag = key.split("/", 1)[1]
    spans.append({
        "traceId": f"trace-{dag}",
        "spanName": f"dag_run.{dag}",
        "timestamp": "2026-12-12T16:13:00Z",
        "attributes": {
            "airflow.dag_id": dag,
            "airflow.dag_run.run_id": run_id,
        },
    })
print(json.dumps({"spans": spans}))
'''


class VerifyAllOrchestrationTests(unittest.TestCase):
    """Full verify-all.sh runs against stubbed docker/curl/systemctl.

    The stub docker simulates stale direct-exec containers (first
    ``docker exec`` per cid fails, compose fallback succeeds), a dead
    scheduler (list-runs falls back to api-server), and stateful
    trigger/run-id bookkeeping so Step 5/6 parsers see their own runs.
    """

    def _run_verify(self, tmp, extra_env):
        stubbin = pathlib.Path(tmp) / "bin"
        state = pathlib.Path(tmp) / "state"
        stubbin.mkdir()
        state.mkdir()
        (state / "make_traces.py").write_text(_TRACES_HELPER, encoding="utf-8")
        for name, content in (
            ("docker", _DOCKER_STUB),
            ("curl", _CURL_STUB),
            ("systemctl", _SYSTEMCTL_STUB),
        ):
            path = stubbin / name
            path.write_text(content, encoding="utf-8")
            path.chmod(0o755)
        env_file = pathlib.Path(tmp) / ".env"
        env_file.write_text(
            "MAPLE_INGEST_KEY=test-ingest\nMAPLE_ACCESS_TOKEN=test-access\n",
            encoding="utf-8",
        )
        env = {
            **os.environ,
            "PATH": f"{stubbin}:{os.environ['PATH']}",
            "STUB_STATE": str(state),
            "ENV_FILE": str(env_file),
            # Pin a non-Kiri dummy host: _lib.sh only auto-selects Kiri
            # when DOCKER_HOST is unset, and Step 1 must not depend on
            # the real /run/kiri/docker.sock filesystem state.
            "DOCKER_HOST": "unix:///var/run/docker.sock",
            "VERIFY_POLL_INTERVAL": "1",
            "VERIFY_RUN_TIMEOUT": "10",
            "VERIFY_TRACE_TIMEOUT": "10",
            "STUB_SCHEDULER_FAIL": "0",
            "STUB_UNPAUSE_MISSING": "0",
            "STUB_TRACES_EMPTY": "0",
            "STUB_HEALTH_FAIL": "0",
            "STUB_MAPLE_HEALTH_FAIL": "0",
            "STUB_RUN_STATE": "success",
            **extra_env,
        }
        started = time.monotonic()
        process = subprocess.run(
            ["bash", "scripts/verify-all.sh"],
            cwd=ROOT,
            env=env,
            capture_output=True,
            text=True,
            timeout=180,
            check=False,
        )
        # Generous bound (measured <=5s/test): catches regressions to
        # poll-until-default-deadline without flaking on loaded hosts.
        self.assertLess(time.monotonic() - started, 30)
        calls = ""
        triggers = ""
        calls_path = state / "calls.log"
        if calls_path.exists():
            calls = calls_path.read_text(encoding="utf-8")
        triggers_path = state / "triggers"
        if triggers_path.exists():
            triggers = triggers_path.read_text(encoding="utf-8")
        return process, calls, triggers

    def test_verify_end_to_end_with_stale_and_fallback_paths(self):
        with tempfile.TemporaryDirectory() as tmp:
            proc, calls, triggers = self._run_verify(
                tmp, {"STUB_SCHEDULER_FAIL": "1"}
            )
        self.assertEqual(proc.returncode, 0, proc.stdout + proc.stderr)
        self.assertIn("all teams verified end to end", proc.stdout)
        # Stale direct execs recovered via the compose fallback...
        self.assertIn("docker compose", calls)
        self.assertIn("exec", calls)
        # ...and every DAG was triggered exactly once.
        self.assertEqual(len(triggers.strip().splitlines()), 6)

    def test_unpause_missing_dag_fails_fast(self):
        with tempfile.TemporaryDirectory() as tmp:
            proc, _calls, _triggers = self._run_verify(
                tmp, {"STUB_UNPAUSE_MISSING": "1"}
            )
        self.assertNotEqual(proc.returncode, 0)
        self.assertIn("could not unpause", proc.stderr)

    def test_maple_verify_failure_aborts_before_triggering(self):
        with tempfile.TemporaryDirectory() as tmp:
            proc, _calls, _triggers = self._run_verify(
                tmp, {"STUB_MAPLE_HEALTH_FAIL": "1"}
            )
        self.assertNotEqual(proc.returncode, 0)
        self.assertIn("Maple ingest and API checks failed", proc.stderr)
        self.assertNotIn("Triggering DAGs", proc.stdout)

    def test_health_deadline_fails_fast(self):
        with tempfile.TemporaryDirectory() as tmp:
            proc, _calls, _triggers = self._run_verify(
                tmp,
                {"STUB_HEALTH_FAIL": "1", "VERIFY_HEALTH_TIMEOUT": "3"},
            )
        self.assertNotEqual(proc.returncode, 0)
        self.assertIn("did not become healthy", proc.stderr)

    def test_run_deadline_expiry_reports_failures(self):
        with tempfile.TemporaryDirectory() as tmp:
            proc, _calls, _triggers = self._run_verify(
                tmp,
                {"STUB_RUN_STATE": "queued", "VERIFY_RUN_TIMEOUT": "3"},
            )
        self.assertNotEqual(proc.returncode, 0)
        self.assertIn("did not succeed", proc.stderr)
        self.assertIn("DagRun failure(s)", proc.stderr)

    def test_missing_traces_fail_after_deadline(self):
        with tempfile.TemporaryDirectory() as tmp:
            proc, _calls, _triggers = self._run_verify(
                tmp,
                {"STUB_TRACES_EMPTY": "1", "VERIFY_TRACE_TIMEOUT": "4"},
            )
        self.assertNotEqual(proc.returncode, 0)
        self.assertIn("missing one or more expected DAG run spans", proc.stderr)
        self.assertIn("Maple trace failure(s)", proc.stderr)


class TestCli(unittest.TestCase):
    def test_health_mode_malformed_json(self):
        code, _ = run_main(["health"], "not json")
        self.assertEqual(code, va.EXIT_NOT_READY)

    def test_runs_state_mode_unknown_run(self):
        code, out = run_main(["runs-state", "manual__nope"], '[{"run_id": "manual__a", "state": "success"}]')
        self.assertEqual(code, va.EXIT_NOT_READY)
        self.assertEqual(out, "")

    def test_runs_state_mode_success(self):
        code, out = run_main(["runs-state", "manual__a"], '[{"run_id": "manual__a", "state": "success"}]')
        self.assertEqual(code, 0)
        self.assertEqual(out.strip(), "success")

    def test_maple_pick_mode_prints_tsv_line(self):
        payload = json.dumps({"spans": both_dag_spans()})
        code, out = run_main(
            ["maple-pick", "platform_smoke", SMOKE_RUN, "orders_pipeline", ORDERS_RUN], payload
        )
        self.assertEqual(code, 0)
        trace_id, count = out.strip().split("\t")
        self.assertEqual(trace_id, "t" * 32)
        self.assertEqual(count, "2")

    def test_maple_services_mode(self):
        code, _ = run_main(["maple-services", "airflow-team-a"], '[{"name": "airflow-team-a"}]')
        self.assertEqual(code, 0)
        code, _ = run_main(["maple-services", "airflow-team-a"], '[{"name": "airflow-team-a-2"}]')
        self.assertEqual(code, va.EXIT_NOT_READY)

    def test_exit_code_literals_match_the_documented_contract(self):
        self.assertEqual(va.EXIT_USAGE, 2)
        self.assertEqual(va.EXIT_NOT_READY, 3)

    def test_arity_errors_are_usage_errors(self):
        cases = [
            ([], ""),
            (["wat"], "{}"),
            (["runs-state"], "[]"),
            (["runs-state", "a", "b"], "[]"),
            (["maple-services"], "[]"),
            (["maple-services", "a", "b"], "[]"),
            (["teams"], ""),
            (["teams", "a", "b"], ""),
            (["maple-pick"], "{}"),
            (["maple-pick", "platform_smoke"], "{}"),
            (["health", "extra"], json.dumps(healthy_payload())),
        ]
        for argv, stdin in cases:
            with self.subTest(argv=argv):
                code, _ = run_main(argv, stdin)
                self.assertEqual(code, va.EXIT_USAGE)

    def test_health_mode_success(self):
        code, out = run_main(["health"], json.dumps(healthy_payload()))
        self.assertEqual(code, 0)
        self.assertEqual(out, "")

    def test_maple_pick_mode_no_match_is_not_ready(self):
        code, _ = run_main(
            ["maple-pick", "orders_pipeline", ORDERS_RUN], '{"spans": []}'
        )
        self.assertEqual(code, va.EXIT_NOT_READY)

    def test_runs_state_mode_malformed_json_is_not_ready(self):
        code, _ = run_main(["runs-state", "manual__a"], "not json")
        self.assertEqual(code, va.EXIT_NOT_READY)

if __name__ == "__main__":
    unittest.main()
