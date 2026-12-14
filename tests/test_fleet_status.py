"""Unit tests for ``scripts/fleet_status.py``.

These tests need no network and no Docker: the pure helpers (``.env``
parsing, age formatting, state normalisation, row building and human
rendering) are exercised directly, and ``fetch_deployment`` is given a
stubbed token provider and HTTP getter.

Run:
    python3 -m unittest tests/test_fleet_status.py -v
"""

from __future__ import annotations

import contextlib
import http.client
import http.server
import io
import json
import os
import pathlib
import shutil
import socket
import subprocess
import sys
import tempfile
import threading
import unittest
import urllib.error
import urllib.parse
from datetime import UTC, datetime, timedelta
from unittest import mock

ROOT = pathlib.Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))

import fleet_status as fs  # noqa: E402

NOW = datetime(2026, 12, 12, 12, 0, 0, tzinfo=UTC)
DAG_IDS = [
    "data_quality_pipeline",
    "ml_training_pipeline",
    "operator_patterns_showcase",
    "orders_pipeline",
    "platform_smoke",
]
DAG_TAGS = {
    "data_quality_pipeline": ["maple", "data-quality", "demo"],
    "ml_training_pipeline": ["maple", "ml", "demo"],
    "operator_patterns_showcase": ["maple", "operators", "showcase"],
    "orders_pipeline": ["maple", "orders", "demo"],
    "platform_smoke": ["maple", "smoke", "demo"],
}


def _iso(moment: datetime) -> str:
    return moment.isoformat().replace("+00:00", "Z")


def _run(state: str, ago: timedelta, dag_id: str = "orders_pipeline") -> dict:
    stamp = _iso(NOW - ago)
    return {
        "dag_run_id": f"scheduled__{stamp}",
        "dag_id": dag_id,
        "state": state,
        "run_after": stamp,
        "start_date": stamp,
        "end_date": stamp,
    }


def _payload(
    deployment: str = "team-a",
    *,
    reachable: bool = True,
    dag_ids: list[str] | None = None,
) -> dict:
    """A stubbed raw API payload in the shape build_rows consumes."""
    runs = {
        "orders_pipeline": _run("success", timedelta(minutes=2)),
        "platform_smoke": _run("running", timedelta(minutes=5), "platform_smoke"),
        "data_quality_pipeline": _run("failed", timedelta(hours=3), "data_quality_pipeline"),
        "ml_training_pipeline": None,
        "operator_patterns_showcase": fs.STATE_UNKNOWN,
    }
    return {
        "deployment": deployment,
        "executor": fs.DEPLOYMENTS[deployment]["executor"],
        "api": f"http://localhost:{fs.DEPLOYMENTS[deployment]['port']}",
        "dags": [
            {
                "dag_id": dag_id,
                "is_paused": False,
                "tags": [{"name": tag} for tag in DAG_TAGS[dag_id]],
            }
            for dag_id in (DAG_IDS if dag_ids is None else dag_ids)
        ],
        "runs_by_dag": runs,
        "reachable": reachable,
        "error": None if reachable else "URLError: connection refused",
    }


def _write_env_file(text: str) -> pathlib.Path:
    handle = tempfile.NamedTemporaryFile(
        "w", suffix=".env", delete=False, encoding="utf-8"
    )
    handle.write(text)
    handle.close()
    return pathlib.Path(handle.name)


def _table_rows(section: str) -> list[list[str]]:
    """Parse a rendered table section into stripped cells, minus rules."""
    rows: list[list[str]] = []
    for line in section.splitlines():
        if "|" not in line:
            continue
        cells = [cell.strip() for cell in line.split("|")]
        if all(cell and set(cell) == {"-"} for cell in cells):
            continue
        rows.append(cells)
    return rows


def _url_query(url: str) -> dict[str, list[str]]:
    return urllib.parse.parse_qs(urllib.parse.urlsplit(url).query)


def _page_of(dags: list[dict], url: str) -> dict:
    """Serve one ``/api/v2/dags`` page using limit/offset from *url*."""
    query = _url_query(url)
    offset = int(query["offset"][0])
    limit = int(query["limit"][0])
    return {
        "dags": dags[offset:offset + limit],
        "total_entries": len(dags),
    }


class EnvParsingTests(unittest.TestCase):
    def _write_env(self, text: str) -> pathlib.Path:
        path = _write_env_file(text)
        self.addCleanup(lambda: path.unlink(missing_ok=True))
        return path

    def test_comments_blank_lines_and_quotes_are_handled(self):
        path = self._write_env(
            "# a comment\n"
            "\n"
            "AIRFLOW_ADMIN_USERNAME=admin\n"
            'AIRFLOW_ADMIN_PASSWORD="s3cret pass"\n'
            "AIRFLOW_ADMIN_EMAIL='admin@example.com'\n"
            "export OTHER_KEY=other\n"
            "NOT_A_PAIR\n"
        )
        values = fs.parse_env_file(path)
        self.assertEqual(values["AIRFLOW_ADMIN_USERNAME"], "admin")
        self.assertEqual(values["AIRFLOW_ADMIN_PASSWORD"], "s3cret pass")
        self.assertEqual(values["AIRFLOW_ADMIN_EMAIL"], "admin@example.com")
        self.assertEqual(values["OTHER_KEY"], "other")
        self.assertNotIn("NOT_A_PAIR", values)
        missing = pathlib.Path(tempfile.gettempdir()) / "fleet-status-no-such.env"
        self.assertEqual(fs.parse_env_file(missing), {})

    def test_credentials_precedence_and_pair_fallback(self):
        path = self._write_env(
            "AIRFLOW_ADMIN_USERNAME=file-user\n"
            "AIRFLOW_ADMIN_PASSWORD=file-pass\n"
        )
        global_pair = {
            "AIRFLOW_ADMIN_USERNAME": "global-user",
            "AIRFLOW_ADMIN_PASSWORD": "global-pass",
        }
        cases = [
            # Real environment wins over the file; file fills the gaps.
            (
                "env-wins-over-file",
                path,
                {
                    "AIRFLOW_ADMIN_USERNAME": "env-user",
                    "AIRFLOW_ADMIN_PASSWORD": "env-pass",
                },
                None,
                ("env-user", "env-pass"),
            ),
            ("file-fallback", path, {}, None, ("file-user", "file-pass")),
            # Blank env values count as unset and fall through to the file.
            (
                "blank-falls-through-to-file",
                path,
                {
                    "AIRFLOW_ADMIN_USERNAME": "   ",
                    "AIRFLOW_ADMIN_PASSWORD": " env-pass ",
                },
                None,
                ("file-user", "env-pass"),
            ),
            # A complete per-deployment pair wins over the global pair.
            (
                "deployment-pair-wins",
                None,
                {
                    **global_pair,
                    "AIRFLOW_TEAM_C_USERNAME": "team-c-user",
                    "AIRFLOW_TEAM_C_PASSWORD": "team-c-pass",
                },
                "team-c",
                ("team-c-user", "team-c-pass"),
            ),
            (
                "other-deployment-uses-global",
                None,
                {
                    **global_pair,
                    "AIRFLOW_TEAM_C_USERNAME": "team-c-user",
                    "AIRFLOW_TEAM_C_PASSWORD": "team-c-pass",
                },
                "team-a",
                ("global-user", "global-pass"),
            ),
            # Pairs are never mixed: a lone per-deployment field falls
            # back to the whole global pair, not to a global partner.
            (
                "lone-username-uses-global-pair",
                None,
                {**global_pair, "AIRFLOW_TEAM_A_USERNAME": "team-a-user"},
                "team-a",
                ("global-user", "global-pass"),
            ),
            (
                "lone-password-uses-global-pair",
                None,
                {**global_pair, "AIRFLOW_TEAM_A_PASSWORD": "team-a-pass"},
                "team-a",
                ("global-user", "global-pass"),
            ),
            (
                "both-fields-use-deployment-pair",
                None,
                {
                    **global_pair,
                    "AIRFLOW_TEAM_A_USERNAME": "team-a-user",
                    "AIRFLOW_TEAM_A_PASSWORD": "team-a-pass",
                },
                "team-a",
                ("team-a-user", "team-a-pass"),
            ),
        ]
        for name, env_file, environ, deployment, expected in cases:
            with self.subTest(name=name):
                self.assertEqual(
                    fs.credentials_from(env_file, environ, deployment=deployment),
                    expected,
                )

    def test_env_file_env_var_is_honoured_by_default(self):
        with tempfile.TemporaryDirectory() as tmp:
            env_file = pathlib.Path(tmp) / "custom.env"
            env_file.write_text(
                "AIRFLOW_FLEET_DEPLOYMENTS=envfileteam\n", encoding="utf-8"
            )
            process = subprocess.run(
                [
                    sys.executable,
                    "-c",
                    "import sys; sys.path.insert(0, 'scripts'); "
                    "import fleet_status as fs; "
                    "print(fs.runtime_env(fs.DEFAULT_ENV_FILE)"
                    ".get('AIRFLOW_FLEET_DEPLOYMENTS'))",
                ],
                cwd=ROOT,
                env={**os.environ, "ENV_FILE": str(env_file)},
                capture_output=True,
                text=True,
                timeout=60,
                check=False,
            )
        self.assertEqual(process.returncode, 0, process.stderr)
        self.assertEqual(process.stdout.strip(), "envfileteam")

    def test_runtime_env_includes_env_only_values_and_env_wins(self):
        path = self._write_env(
            "AIRFLOW_TEAM_A_API_URL=http://file.example.com\n"
            "ONLY_FILE=kept\n"
        )
        environ = {
            "AIRFLOW_TEAM_A_API_URL": "https://env.example.com",
            "AIRFLOW_TEAM_B_API_URL": "https://team-b.example.com",
        }
        values = fs.runtime_env(path, environ)
        # Env-only variable (not in .env) is carried through.
        self.assertEqual(
            values["AIRFLOW_TEAM_B_API_URL"], "https://team-b.example.com"
        )
        # Real environment overrides the file value for the same key.
        self.assertEqual(
            values["AIRFLOW_TEAM_A_API_URL"], "https://env.example.com"
        )
        self.assertEqual(values["ONLY_FILE"], "kept")

    def test_missing_credentials_raise_without_leaking_values(self):
        path = self._write_env("AIRFLOW_ADMIN_USERNAME=admin\n")
        with self.assertRaises(fs.FleetStatusError) as raised:
            fs.credentials_from(path, {})
        message = str(raised.exception)
        self.assertIn("AIRFLOW_ADMIN_PASSWORD", message)
        self.assertNotIn("admin", message)


class TokenFromTests(unittest.TestCase):
    def _write_env(self, text: str) -> pathlib.Path:
        path = _write_env_file(text)
        self.addCleanup(lambda: path.unlink(missing_ok=True))
        return path

    def test_token_precedence(self):
        path = self._write_env(
            "AIRFLOW_API_TOKEN=file-token\n"
            "AIRFLOW_TEAM_A_TOKEN=file-team-a-token\n"
        )
        with tempfile.NamedTemporaryFile(
            "w", suffix=".tok", delete=False, encoding="utf-8"
        ) as handle:
            handle.write("global-file-token")
            token_path = handle.name
        self.addCleanup(lambda: pathlib.Path(token_path).unlink(missing_ok=True))
        deployment_env = {
            "AIRFLOW_TEAM_C_TOKEN": "team-c-token",
            "AIRFLOW_API_TOKEN": "global-token",
        }
        cases = [
            (
                "deployment-token-wins",
                lambda: fs.token_from(None, deployment_env, deployment="team-c"),
                "team-c-token",
            ),
            (
                "global-token",
                lambda: fs.token_from(None, deployment_env),
                "global-token",
            ),
            (
                "env-wins-over-file",
                lambda: fs.token_from(path, {"AIRFLOW_API_TOKEN": "env-token"}),
                "env-token",
            ),
            ("file-fallback", lambda: fs.token_from(path, {}), "file-token"),
            (
                "deployment-file-token",
                lambda: fs.token_from(path, {}, deployment="team-a"),
                "file-team-a-token",
            ),
            ("blank-is-unset", lambda: fs.token_from(None, {}), None),
            (
                "blank-deployment-is-unset",
                lambda: fs.token_from(
                    None, {"AIRFLOW_API_TOKEN": "   "}, deployment="team-a"
                ),
                None,
            ),
            (
                "blank-env-falls-through-to-file",
                lambda: fs.token_from(path, {"AIRFLOW_API_TOKEN": "  "}),
                "file-token",
            ),
            (
                "global-token-file",
                lambda: fs.token_from(
                    None,
                    {"AIRFLOW_API_TOKEN_FILE": token_path},
                    deployment="team-b",
                ),
                "global-file-token",
            ),
            (
                "hyphenated-name",
                lambda: fs.token_from(
                    None,
                    {"AIRFLOW_TEAM_C_EU_TOKEN": "eu-token"},
                    deployment="team-c-eu",
                ),
                "eu-token",
            ),
        ]
        for name, call, expected in cases:
            with self.subTest(name=name):
                if expected is None:
                    self.assertIsNone(call())
                else:
                    self.assertEqual(call(), expected)

    def test_token_file_wins_and_is_reread_on_refresh(self):
        with tempfile.NamedTemporaryFile(
            "w", suffix=".tok", delete=False, encoding="utf-8"
        ) as handle:
            handle.write("token-one\n")
            token_path = handle.name
        self.addCleanup(lambda: pathlib.Path(token_path).unlink(missing_ok=True))
        environ = {
            "AIRFLOW_TEAM_A_TOKEN_FILE": token_path,
            "AIRFLOW_TEAM_A_TOKEN": "static-token",
        }
        # File wins over the static token...
        self.assertEqual(
            fs.token_from(None, environ, deployment="team-a"), "token-one"
        )
        # ...and re-reading after the file rotates yields the new token,
        # which is what the 401/403 refresh in fetch_deployment relies on.
        pathlib.Path(token_path).write_text("token-two\n", encoding="utf-8")
        self.assertEqual(
            fs.token_from(None, environ, deployment="team-a"), "token-two"
        )

    def test_token_file_missing_or_empty_raises_without_leaking(self):
        with self.assertRaises(fs.FleetStatusError) as caught:
            fs.token_from(
                None,
                {"AIRFLOW_TEAM_A_TOKEN_FILE": "/nonexistent/token"},
                deployment="team-a",
            )
        self.assertIn("AIRFLOW_TEAM_A_TOKEN_FILE", str(caught.exception))
        with tempfile.NamedTemporaryFile(
            "w", suffix=".tok", delete=False, encoding="utf-8"
        ) as handle:
            handle.write("   \n")
            empty_path = handle.name
        self.addCleanup(lambda: pathlib.Path(empty_path).unlink(missing_ok=True))
        with self.assertRaises(fs.FleetStatusError):
            fs.token_from(
                None,
                {"AIRFLOW_TEAM_A_TOKEN_FILE": empty_path},
                deployment="team-a",
            )

class SafeErrorTests(unittest.TestCase):
    def test_safe_error_redacts_all_secrets_longest_first(self):
        with self.subTest("token and password"):
            message = fs._safe_error(
                RuntimeError("login failed for user with token tok-123 and pw-456"),
                secrets=("tok-123", "pw-456"),
            )
            self.assertIn("***", message)
            self.assertNotIn("tok-123", message)
            self.assertNotIn("pw-456", message)
        with self.subTest("overlapping secrets"):
            message = fs._safe_error(
                RuntimeError("value abcdef"), secrets=("abc", "abcdef")
            )
            self.assertNotIn("def", message)
        with self.subTest("url-encoded secret forms"):
            message = fs._safe_error(
                RuntimeError("echo tok%20%25123 and tok+%25123 done"),
                secrets=("tok %123",),
            )
            self.assertNotIn("tok%20%25123", message)
            self.assertNotIn("tok+%25123", message)
            self.assertIn("***", message)


class FormatAgeTests(unittest.TestCase):
    def test_format_age_buckets_and_inputs(self):
        cases = [
            (NOW - timedelta(seconds=30), "30s ago"),
            (NOW - timedelta(minutes=2), "2m ago"),
            (NOW - timedelta(hours=3), "3h ago"),
            (NOW - timedelta(days=4), "4d ago"),
            (_iso(NOW - timedelta(minutes=2)), "2m ago"),
            (None, "none"),
            ("not-a-date", "none"),
            (NOW + timedelta(minutes=5), "0s ago"),
            ("2026-12-12T11:58:00", "2m ago"),  # naive ISO is read as UTC
        ]
        for value, expected in cases:
            with self.subTest(value=repr(value), expected=expected):
                self.assertEqual(fs.format_age(value, NOW), expected)


class NormalizeStateTests(unittest.TestCase):
    def test_normalize_state_table(self):
        cases = [
            ({"state": "queued"}, "queued"),
            ({"state": "failed"}, "failed"),
            (None, "none"),
            ({"state": None}, "none"),
            ({"state": "upstream_failed"}, "failed"),
            ({"state": "mystery"}, "?"),
        ]
        for raw, expected in cases:
            with self.subTest(raw=repr(raw), expected=expected):
                self.assertEqual(fs.normalize_state(raw), expected)

    def test_normalize_dag_entry_carries_lookup_error(self):
        entry = fs.normalize_dag_entry("d1", False, ("?", "HTTPError 503"), now=NOW)
        self.assertEqual(entry["state"], "?")
        self.assertEqual(entry["error"], "HTTPError 503")
        self.assertIsNone(entry["dag_run_id"])

        ok = fs.normalize_dag_entry("d1", False, {"state": "success"}, now=NOW)
        self.assertIsNone(ok["error"])

    def test_fetch_latest_runs_preserves_error_detail(self):
        def failing_get_json(url, token, timeout):
            raise urllib.error.HTTPError(url, 503, "Unavailable", {}, io.BytesIO(b""))

        selected = [("d1", {"dag_id": "d1"}), ("d2", {"dag_id": "d2"})]
        runs = fs._fetch_latest_runs(
            failing_get_json, "http://x.test", "tok", 1.0, selected
        )
        self.assertEqual(runs["d1"], ("?", "HTTPError 503"))
        self.assertEqual(runs["d2"], ("?", "HTTPError 503"))


class BuildRowsTests(unittest.TestCase):
    def test_counts_last_activity_and_states(self):
        rows = fs.build_rows([_payload("team-a")], now=NOW)
        self.assertEqual(len(rows), 1)
        row = rows[0]
        self.assertTrue(row["reachable"])
        self.assertEqual(row["dag_count"], 5)
        self.assertEqual(row["running_count"], 1)
        self.assertEqual(row["failed_count"], 1)
        self.assertEqual(row["last_activity_age"], "2m ago")
        states = {entry["dag_id"]: entry["state"] for entry in row["dags"]}
        self.assertEqual(states["orders_pipeline"], "success")
        self.assertEqual(states["platform_smoke"], "running")
        self.assertEqual(states["ml_training_pipeline"], "none")
        self.assertEqual(states["operator_patterns_showcase"], "?")

        # A run carrying only end_date still counts as activity.
        payload = _payload("team-a", dag_ids=["orders_pipeline"])
        payload["runs_by_dag"] = {
            "orders_pipeline": {"end_date": _iso(NOW - timedelta(minutes=7))}
        }
        end_only_row = fs.build_rows([payload], now=NOW)[0]
        self.assertEqual(end_only_row["last_activity_age"], "7m ago")

        # Timestamp priority: run_after beats start_date beats end_date.
        priority = _payload("team-a", dag_ids=["orders_pipeline"])
        priority["runs_by_dag"] = {
            "orders_pipeline": {
                "run_after": _iso(NOW - timedelta(minutes=2)),
                "start_date": _iso(NOW - timedelta(minutes=50)),
                "end_date": _iso(NOW - timedelta(minutes=90)),
            }
        }
        priority_row = fs.build_rows([priority], now=NOW)[0]
        self.assertEqual(priority_row["dags"][0]["age"], "2m ago")
        self.assertEqual(priority_row["last_activity_age"], "2m ago")

        # A blank run_after is skipped for both age and last activity.
        blank_first = _payload("team-a", dag_ids=["orders_pipeline"])
        blank_first["runs_by_dag"] = {
            "orders_pipeline": {
                "run_after": "   ",
                "start_date": _iso(NOW - timedelta(minutes=50)),
            }
        }
        blank_row = fs.build_rows([blank_first], now=NOW)[0]
        self.assertEqual(blank_row["dags"][0]["age"], "50m ago")
        self.assertEqual(blank_row["last_activity_age"], "50m ago")

    def test_build_rows_skips_non_mapping_and_missing_id_dags(self):
        payload = _payload("team-a", dag_ids=[])
        payload["dags"] = [
            "junk",
            {"no_id": 1},
            {"dag_id": None},
            {"dag_id": "orders_pipeline", "is_paused": False, "tags": []},
        ]
        rows = fs.build_rows([payload], now=NOW)
        self.assertEqual(
            [e["dag_id"] for e in rows[0]["dags"]], ["orders_pipeline"]
        )

    def test_build_rows_runs_lookup_uses_original_dag_id_type(self):
        payload = _payload("team-a", dag_ids=[])
        payload["dags"] = [{"dag_id": 123, "is_paused": False, "tags": []}]
        payload["runs_by_dag"] = {123: _run("running", timedelta(minutes=1))}
        row = fs.build_rows([payload], now=NOW)[0]
        self.assertEqual(row["dags"][0]["dag_id"], "123")
        self.assertEqual(row["dags"][0]["state"], "running")

    def test_build_rows_strips_url_userinfo_from_api(self):
        payload = _payload("team-a", dag_ids=["orders_pipeline"])
        payload["api"] = "http://user:pw413@a.test:8080/base"
        row = fs.build_rows([payload], now=NOW)[0]
        self.assertEqual(row["api"], "http://a.test:8080/base")

    def test_unreachable_payload_shape(self):
        rows = fs.build_rows([_payload("team-c", reachable=False)], now=NOW)
        row = rows[0]
        self.assertFalse(row["reachable"])
        self.assertIsNotNone(row["error"])
        self.assertIsNone(row["last_activity"])
        self.assertTrue(
            all(entry["state"] == "?" for entry in row["dags"])
        )

    def test_rows_are_json_serialisable_from_stubbed_payload(self):
        rows = fs.build_rows([_payload("team-b")], now=NOW)
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["deployment"], "team-b")
        self.assertEqual(len(rows[0]["dags"]), len(DAG_IDS))
        # Round-trips through json without errors (no datetimes/sets).
        decoded = json.loads(json.dumps(rows))
        self.assertEqual(decoded[0]["dag_count"], 5)
        self.assertEqual(
            decoded[0]["dags"][0]["tags"],
            DAG_TAGS["data_quality_pipeline"],
        )


class DagFilterTests(unittest.TestCase):
    def test_select_dags_skips_non_mapping_and_missing_id(self):
        raw = [
            {"dag_id": "orders_pipeline"},
            "junk",
            {"no_id": 1},
            {"dag_id": "platform_smoke"},
        ]
        selected = fs._select_dags(raw, (), ())
        self.assertEqual(
            [dag_id for dag_id, _ in selected],
            ["orders_pipeline", "platform_smoke"],
        )

    def test_dag_tag_names_accepts_api_objects_and_plain_strings(self):
        dag = {"tags": [{"name": "maple"}, {"name": ""}, "ml"]}
        self.assertEqual(fs.dag_tag_names(dag), ["maple", "ml"])
        self.assertEqual(fs.dag_tag_names({}), [])

    def test_select_dags_excludes_exact_and_glob(self):
        selected = fs._select_dags(
            _payload("team-a")["dags"], (), ["platform_smoke", "data_quality_*"]
        )
        self.assertEqual(len(selected), 3)
        self.assertEqual(
            [dag_id for dag_id, _dag in selected],
            ["ml_training_pipeline", "operator_patterns_showcase", "orders_pipeline"],
        )

    def test_select_dags_includes_only_matching_tags_case_insensitively(self):
        selected = fs._select_dags(_payload("team-a")["dags"], ["ML"], ())
        self.assertEqual(len(selected), 1)
        self.assertEqual(selected[0][0], "ml_training_pipeline")
        self.assertEqual(
            fs.dag_tag_names(selected[0][1]), DAG_TAGS["ml_training_pipeline"]
        )

    def test_parser_accepts_repeatable_tag_and_exclude_flags(self):
        parser = fs.build_parser(deployments=["team-a", "team-b", "team-c"])
        args = parser.parse_args(
            [
                "all",
                "--tag",
                "ml",
                "--tag",
                "orders",
                "--exclude-dag",
                "scratch_*",
            ]
        )
        self.assertEqual(args.tag, ["ml", "orders"])
        self.assertEqual(args.exclude_dag, ["scratch_*"])


class PaginationTests(unittest.TestCase):
    @staticmethod
    def _token_provider(deployment, base_url, timeout):
        return "stub-token"

    def test_fetch_all_dags_follows_offsets_until_short_page(self):
        dags = [{"dag_id": f"dag_{index:03d}"} for index in range(150)]
        urls: list[str] = []

        def get_json(url, token, timeout):
            urls.append(url)
            return _page_of(dags, url)

        result = fs.fetch_all_dags(
            get_json, "https://airflow.example.com", "token", 1.0
        )
        self.assertEqual(
            [dag["dag_id"] for dag in result],
            [dag["dag_id"] for dag in dags],
        )
        self.assertEqual(
            [urllib.parse.urlsplit(url).path for url in urls],
            ["/api/v2/dags", "/api/v2/dags"],
        )
        self.assertEqual(
            [_url_query(url)["offset"] for url in urls], [["0"], ["100"]]
        )
        self.assertTrue(
            all(_url_query(url)["limit"] == ["100"] for url in urls)
        )

    def test_fetch_all_dags_tolerates_unparsable_total_entries(self):
        dags = [{"dag_id": f"dag_{index:03d}"} for index in range(120)]

        def run_with_total(total):
            urls: list[str] = []

            def get_json(url, token, timeout):
                urls.append(url)
                page = _page_of(dags, url)
                page["total_entries"] = total
                return page

            with self.subTest(total_entries=total):
                result = fs.fetch_all_dags(
                    get_json, "http://localhost:8080", None, 1.0
                )
                self.assertEqual(len(result), 120)
                self.assertEqual(
                    sorted(_url_query(url)["offset"] for url in urls),
                    [["0"], ["100"]],
                )

        # Junk total: falls back to sequential offset following.
        run_with_total("not-a-number")
        # Numeric-string total: parsed and used to stop after page 2.
        run_with_total("120")

    def test_dag_page_caps_mappings_and_counts_raw(self):
        body = {
            "dags": [{"dag_id": f"dag-{i}"} for i in range(120)] + ["junk"] * 30
        }
        batch, raw_len = fs._dag_page(body)
        self.assertEqual(len(batch), 100)
        self.assertEqual(raw_len, 150)
        self.assertEqual(batch[0]["dag_id"], "dag-0")
        self.assertEqual(batch[-1]["dag_id"], "dag-99")

    def test_max_dags_cap_stops_a_server_ignoring_offset(self):
        calls = {"n": 0}

        def get_json(url, token, timeout):
            calls["n"] += 1
            # Always a full page of the same DAGs, ignoring offset; no
            # total_entries, so only the MAX_DAGS cap can stop the loop.
            return {
                "dags": [{"dag_id": f"dag_{i:03d}"} for i in range(100)],
            }

        with mock.patch.object(fs, "MAX_DAGS", 250):
            result = fs.fetch_all_dags(get_json, "http://localhost:8080", None, 1.0)
        self.assertEqual(len(result), 250)
        self.assertEqual(calls["n"], 3)

    def test_total_entries_stops_without_requesting_an_extra_page(self):
        dags = [{"dag_id": f"dag_{index:03d}"} for index in range(100)]
        urls: list[str] = []

        def get_json(url, token, timeout):
            urls.append(url)
            return _page_of(dags, url)

        result = fs.fetch_all_dags(get_json, "http://localhost:8080", None, 1.0)
        self.assertEqual(len(result), 100)
        self.assertEqual(len(urls), 1)

    def test_fetch_deployment_lists_every_dag_past_one_hundred(self):
        dags = [
            {"dag_id": f"dag_{index:03d}", "is_paused": False}
            for index in range(120)
        ]
        urls: list[str] = []

        def get_json(url, token, timeout):
            urls.append(url)
            if "/dagRuns" in url:
                return {"dag_runs": []}
            return _page_of(dags, url)

        row = fs.fetch_deployment(
            "team-a",
            timeout=1.0,
            token_provider=self._token_provider,
            http_get_json=get_json,
            now=NOW,
        )
        self.assertTrue(row["reachable"])
        self.assertEqual(row["dag_count"], 120)
        self.assertEqual(
            [entry["dag_id"] for entry in row["dags"]],
            [dag["dag_id"] for dag in dags],
        )
        self.assertTrue(all(entry["state"] == "none" for entry in row["dags"]))
        self.assertIn(
            ["100"],
            [
                _url_query(url)["offset"]
                for url in urls
                if "/dagRuns" not in url
            ],
        )


class FilterBeforeFetchTests(unittest.TestCase):
    @staticmethod
    def _token_provider(deployment, base_url, timeout):
        return "stub-token"

    def test_excluded_dags_never_trigger_run_requests(self):
        urls: list[str] = []

        def get_json(url, token, timeout):
            urls.append(url)
            if "/dagRuns" in url:
                return {"dag_runs": []}
            return {
                "dags": [
                    {
                        "dag_id": dag_id,
                        "is_paused": False,
                        "tags": [{"name": tag} for tag in DAG_TAGS[dag_id]],
                    }
                    for dag_id in DAG_IDS
                ],
                "total_entries": len(DAG_IDS),
            }

        row = fs.fetch_deployment(
            "team-a",
            timeout=1.0,
            token_provider=self._token_provider,
            http_get_json=get_json,
            include_tags=["ml", "orders"],
            exclude_dags=["ml_*"],
            now=NOW,
        )
        self.assertTrue(row["reachable"])
        self.assertEqual(
            [entry["dag_id"] for entry in row["dags"]], ["orders_pipeline"]
        )
        run_urls = [url for url in urls if "/dagRuns" in url]
        self.assertEqual(len(run_urls), 1)
        self.assertTrue(
            run_urls[0].split("?")[0].endswith("/dags/orders_pipeline/dagRuns")
        )
        self.assertEqual(
            _url_query(run_urls[0]),
            {"limit": ["1"], "order_by": ["-run_after"]},
        )
        list_urls = [url for url in urls if "/dagRuns" not in url]
        self.assertEqual(len(list_urls), 1)
        self.assertEqual(_url_query(list_urls[0])["offset"], ["0"])


class RenderHumanTests(unittest.TestCase):
    def test_summary_status_column_reports_ok_and_unreachable(self):
        rows = fs.build_rows(
            [_payload("team-a"), _payload("team-c", reachable=False)], now=NOW
        )
        summary = fs.render_human(rows).split("\n\n")[0]
        table = _table_rows(summary)
        headers = table[0]
        self.assertEqual(
            headers,
            [
                "DEPLOYMENT", "EXECUTOR", "API", "STATUS", "DAGS",
                "RUNNING", "FAILED", "LAST ACTIVITY",
            ],
        )
        by_name = {row[0]: row for row in table[1:]}
        status_col = headers.index("STATUS")
        self.assertEqual(by_name["team-a"][status_col], "ok")
        self.assertEqual(by_name["team-c"][status_col], "unreachable")
        executor_col = headers.index("EXECUTOR")
        api_col = headers.index("API")
        self.assertEqual(by_name["team-a"][executor_col], "LocalExecutor")
        self.assertEqual(by_name["team-c"][executor_col], "CeleryExecutor")
        self.assertEqual(by_name["team-a"][api_col], "http://localhost:8080")
        self.assertIn("2m ago", summary)
        with self.assertRaises(fs.FleetStatusError):
            fs.render_human(rows, layout="grid")

    def test_absent_dag_is_dash_on_reachable_and_question_on_unreachable(self):
        rows = fs.build_rows(
            [
                _payload("team-a", dag_ids=["orders_pipeline"]),
                _payload(
                    "team-c",
                    reachable=False,
                    dag_ids=["orders_pipeline", "ml_training_pipeline"],
                ),
            ],
            now=NOW,
        )
        matrix = fs.render_human(rows).split("\n\n")[1]
        table = _table_rows(matrix)
        headers = table[0]
        dag_column = headers.index("ml_training_pipeline")
        by_name = {row[0]: row for row in table[1:]}
        # team-a is reachable but does not run that DAG.
        self.assertEqual(by_name["team-a"][dag_column], "-")
        self.assertEqual(by_name["team-a"][headers.index("orders_pipeline")], "success")
        # team-c could not be queried at all, so every cell is unknown.
        self.assertEqual(by_name["team-c"][dag_column], "?")
        self.assertEqual(by_name["team-c"][headers.index("orders_pipeline")], "?")

    def test_list_layout_renders_vertical_table(self):
        rows = fs.build_rows(
            [_payload("team-a"), _payload("team-c", reachable=False)], now=NOW
        )
        text = fs.render_human(rows, layout="list")
        summary, detail = text.split("\n\n")
        self.assertIn("STATUS", summary)
        table = _table_rows(detail)
        self.assertEqual(table[0], ["DEPLOYMENT", "DAG", "STATE", "AGE"])
        bodies = {tuple(row[:2]): row for row in table[1:]}
        self.assertEqual(
            bodies[("team-a", "orders_pipeline")],
            ["team-a", "orders_pipeline", "success", "2m ago"],
        )
        self.assertEqual(
            bodies[("team-a", "ml_training_pipeline")],
            ["team-a", "ml_training_pipeline", "none", "-"],
        )
        # An unreachable deployment keeps one visible placeholder row.
        self.assertEqual(
            bodies[("team-c", "-")], ["team-c", "-", "?", "-"]
        )
        # Every DAG appears once per reachable deployment, vertically.
        for dag_id in DAG_IDS:
            self.assertIn(("team-a", dag_id), bodies)
        self.assertNotIn("DEPLOYMENT | data_quality_pipeline", text)


class _FakeResponse:
    def __init__(self, payload):
        self._body = json.dumps(payload).encode()

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False

    def read(self):
        return self._body


class HttpRetryTests(unittest.TestCase):
    """_http_json retries transient GET failures with bounded backoff."""

    def _get(self, side_effects, method="GET"):
        sleeps = []
        with mock.patch.object(
            fs, "_open_request", side_effect=side_effects
        ) as opener, mock.patch.object(
            fs.time, "sleep", side_effect=lambda s: sleeps.append(s)
        ), mock.patch.object(fs.random, "uniform", return_value=0.0):
            try:
                result = fs._http_json(method, "http://x.test/api", timeout=1.0)
            except Exception as exc:
                result = exc
        return result, opener, sleeps

    def test_transient_failures_are_retried_then_succeed(self):
        # _get mocks random.uniform to 0.0, so backoff sleeps are exact.
        cases = [
            ("url-error", [urllib.error.URLError("boom")], {"ok": True}, [0.25]),
        ]
        for code in (429, 502, 503, 504):
            err = urllib.error.HTTPError(
                "http://x.test", code, "Transient", {}, io.BytesIO(b"")
            )
            cases.append((f"http-{code}", [err], {"ok": 1}, [0.25]))
        cases.append(
            (
                "timeout+connection",
                [TimeoutError("timed out"), ConnectionError("reset by peer")],
                {"ok": True},
                [0.25, 0.5],
            )
        )
        for name, errors, expected, expected_sleeps in cases:
            with self.subTest(name=name):
                result, opener, sleeps = self._get(
                    [*errors, _FakeResponse(expected)]
                )
                for err in errors:
                    if isinstance(err, urllib.error.HTTPError):
                        err.close()
                self.assertEqual(result, expected)
                # True == 1 in Python, so pin the payload type separately.
                self.assertIs(type(result["ok"]), type(expected["ok"]))
                self.assertEqual(opener.call_count, len(errors) + 1)
                self.assertEqual(sleeps, expected_sleeps)

    def test_retry_after_header_is_honoured_and_capped(self):
        cases = [("2", 2.0), ("999", 30.0), ("soon", 0.25)]
        for header, expected_sleep in cases:
            with self.subTest(retry_after=header):
                err = urllib.error.HTTPError(
                    "http://x.test",
                    429,
                    "Too Many",
                    {"Retry-After": header},
                    io.BytesIO(b""),
                )
                result, opener, sleeps = self._get(
                    [err, _FakeResponse({"ok": True})]
                )
                err.close()
                self.assertEqual(result, {"ok": True})
                self.assertEqual(opener.call_count, 2)
                self.assertEqual(sleeps, [expected_sleep])

    def test_retry_after_http_date_is_honoured(self):
        import email.utils
        from datetime import UTC, datetime, timedelta

        future = email.utils.format_datetime(
            datetime.now(UTC) + timedelta(seconds=2), usegmt=True
        )
        past = email.utils.format_datetime(
            datetime.now(UTC) - timedelta(seconds=60), usegmt=True
        )
        for header, lo, hi in [(future, 1.0, 2.0), (past, 0.25, 0.25)]:
            with self.subTest(retry_after=header):
                err = urllib.error.HTTPError(
                    "http://x.test",
                    503,
                    "Unavailable",
                    {"Retry-After": header},
                    io.BytesIO(b""),
                )
                result, _opener, sleeps = self._get([err, _FakeResponse({"ok": True})])
                err.close()
                self.assertEqual(result, {"ok": True})
                self.assertEqual(len(sleeps), 1)
                self.assertGreaterEqual(sleeps[0], lo)
                self.assertLessEqual(sleeps[0], hi)

    def test_non_object_json_raises_without_retry(self):
        result, opener, sleeps = self._get([_FakeResponse([1, 2, 3])])
        self.assertIsInstance(result, fs.FleetStatusError)
        self.assertEqual(opener.call_count, 1)
        self.assertEqual(sleeps, [])

    def test_empty_body_returns_empty_dict(self):
        class _EmptyResponse:
            def __enter__(self):
                return self

            def __exit__(self, *args):
                return False

            def read(self):
                return b""

        result, opener, _sleeps = self._get([_EmptyResponse()])
        self.assertEqual(result, {})
        self.assertEqual(opener.call_count, 1)

    def test_401_is_not_retried_by_http_layer(self):
        err = urllib.error.HTTPError("http://x.test", 401, "Unauthorized", {}, io.BytesIO(b""))
        result, opener, sleeps = self._get([err])
        err.close()
        self.assertIsInstance(result, urllib.error.HTTPError)
        self.assertEqual(opener.call_count, 1)
        self.assertEqual(sleeps, [])

    def test_open_request_dispatches_by_host_kind(self):
        # Pooling (see HttpConnectionPoolTests) only takes bodyless
        # GETs; every other request must still dispatch to the
        # loopback / remote urllib openers by host kind.
        local = mock.MagicMock()
        remote = mock.MagicMock()
        with mock.patch.object(fs, "_LOCAL_OPENER", local), mock.patch.object(
            fs, "_DEFAULT_OPENER", remote
        ):
            fs._open_request(
                urllib.request.Request(
                    "http://localhost:8080/api", data=b"{}", method="POST"
                ),
                1.0,
            )
            fs._open_request(
                urllib.request.Request(
                    "https://127.0.0.1:8080/api", data=b"{}", method="POST"
                ),
                1.0,
            )
            fs._open_request(
                urllib.request.Request(
                    "https://airflow.example.com/api",
                    data=b"{}",
                    method="POST",
                ),
                1.0,
            )
        self.assertEqual(local.open.call_count, 2)
        self.assertEqual(remote.open.call_count, 1)

    def test_cross_origin_redirect_strips_authorization(self):
        # Both openers (loopback and remote) must carry the guard.
        for opener in (fs._LOCAL_OPENER, fs._DEFAULT_OPENER):
            self.assertTrue(
                any(
                    isinstance(handler, fs._NoCrossOriginAuthRedirect)
                    for handler in opener.handlers
                )
            )
        handler = fs._NoCrossOriginAuthRedirect()
        req = urllib.request.Request(
            "http://a.test/x", headers={"Authorization": "Bearer t"}
        )
        cross = handler.redirect_request(req, None, 302, "Found", {}, "http://b.test/y")
        self.assertIsNotNone(cross)
        self.assertIsNone(cross.get_header("Authorization"))
        same = handler.redirect_request(req, None, 302, "Found", {}, "http://a.test/y")
        self.assertIsNotNone(same)
        self.assertEqual(same.get_header("Authorization"), "Bearer t")
        # Same host but different port or scheme downgrade is still a
        # different origin: the token must not follow.
        port_change = handler.redirect_request(
            req, None, 302, "Found", {}, "http://a.test:9999/y"
        )
        self.assertIsNotNone(port_change)
        self.assertIsNone(port_change.get_header("Authorization"))
        secure_req = urllib.request.Request(
            "https://a.test/x", headers={"Authorization": "Bearer t"}
        )
        downgrade = handler.redirect_request(
            secure_req, None, 302, "Found", {}, "http://a.test/y"
        )
        self.assertIsNotNone(downgrade)
        self.assertIsNone(downgrade.get_header("Authorization"))
        with self.assertRaises(ValueError):
            fs._url_origin("http://a.test:bad/x")

    def test_post_is_not_retried(self):
        result, opener, sleeps = self._get(
            [urllib.error.URLError("boom")], method="POST"
        )
        self.assertIsInstance(result, urllib.error.URLError)
        self.assertEqual(opener.call_count, 1)
        self.assertEqual(sleeps, [])

    def test_retries_exhaust_after_max_attempts(self):
        result, opener, sleeps = self._get(
            [urllib.error.URLError("x")] * 3
        )
        self.assertIsInstance(result, urllib.error.URLError)
        self.assertEqual(opener.call_count, 3)
        self.assertEqual(sleeps, [0.25, 0.5])

    def test_http_concurrency_is_bounded_across_threads(self):
        lock = fs.threading.Lock()
        state = {"cur": 0, "peak": 0}

        barrier = fs.threading.Barrier(2, timeout=5)

        def fake_open(request, timeout):
            with lock:
                state["cur"] += 1
                state["peak"] = max(state["peak"], state["cur"])
            barrier.wait()
            with lock:
                state["cur"] -= 1
            return _FakeResponse({"ok": True})

        with mock.patch.object(fs, "_open_request", side_effect=fake_open):
            threads = [
                fs.threading.Thread(
                    target=fs._http_json,
                    args=("GET", "http://x.test/api"),
                    kwargs={"timeout": 5.0},
                )
                for _ in range(32)
            ]
            for thread in threads:
                thread.start()
            for thread in threads:
                thread.join(timeout=10)
        self.assertLessEqual(state["peak"], fs.MAX_HTTP_CONCURRENCY)
        self.assertGreater(state["peak"], 1)


class _FakePooledHeaders(dict):
    def get(self, key, default=None):
        for name, value in self.items():
            if name.lower() == str(key).lower():
                return value
        return default


class _FakePooledResponse:
    def __init__(
        self,
        body=b'{"ok": true}',
        *,
        status=200,
        reason="OK",
        headers=None,
        will_close=False,
        read_error=None,
    ):
        self._body = body
        self.status = status
        self.reason = reason
        self.msg = _FakePooledHeaders(headers or {})
        self.will_close = will_close
        self._read_error = read_error

    def read(self):
        if self._read_error is not None:
            raise self._read_error
        return self._body


class _FakePooledConnection:
    def __init__(
        self, responses=(), request_error=None, request_errors_by_call=None
    ):
        self.sock = None
        self.timeout = None
        self.requests = []
        self.closed = False
        self._responses = list(responses)
        self._request_errors = dict(request_errors_by_call or {})
        if request_error is not None:
            self._request_errors[0] = request_error

    def request(self, method, url, headers=None, body=None):
        call = len(self.requests)
        self.requests.append((method, url, dict(headers or {})))
        if call in self._request_errors:
            raise self._request_errors.pop(call)

    def getresponse(self):
        return self._responses.pop(0)

    def close(self):
        self.closed = True


class _StubConnectionFactory:
    def __init__(self, connections):
        self._connections = list(connections)
        self.created = []

    def __call__(self, scheme, host, port, timeout):
        conn = self._connections.pop(0)
        self.created.append((scheme, host, port, timeout, conn))
        return conn


def _has_authorization(headers) -> bool:
    return any(name.lower() == "authorization" for name in headers)


class HttpConnectionPoolTests(unittest.TestCase):
    """Pooled keep-alive GET transport in ``_open_request``."""

    def _install_pool(self, factory=None, max_idle=16):
        old_pool = fs._HTTP_POOL
        pool = fs._HTTPConnectionPool(
            factory=factory, max_idle_per_origin=max_idle
        )
        fs._HTTP_POOL = pool

        def restore():
            pool.close_all()
            fs._HTTP_POOL = old_pool

        self.addCleanup(restore)
        return pool

    def _install_stub(self, connections):
        factory = _StubConnectionFactory(connections)
        self._install_pool(factory=factory)
        return factory

    def test_second_get_reuses_pooled_connection(self):
        conn = _FakePooledConnection(
            [_FakePooledResponse(), _FakePooledResponse()]
        )
        factory = self._install_stub([conn])
        for _ in range(2):
            result = fs._http_json(
                "GET",
                "http://127.0.0.1:9999/api",
                token="tok",
                timeout=1.0,
            )
            self.assertEqual(result, {"ok": True})
        self.assertEqual(len(factory.created), 1)
        self.assertEqual(factory.created[0][:4], ("http", "127.0.0.1", 9999, 1.0))
        self.assertEqual(len(conn.requests), 2)
        self.assertFalse(conn.closed)
        self.assertTrue(_has_authorization(conn.requests[0][2]))

    def test_connection_close_response_is_discarded(self):
        first = _FakePooledConnection(
            [_FakePooledResponse(will_close=True)]
        )
        second = _FakePooledConnection([_FakePooledResponse()])
        factory = self._install_stub([first, second])
        for _ in range(2):
            fs._http_json("GET", "http://127.0.0.1:9999/api", timeout=1.0)
        self.assertEqual(len(factory.created), 2)
        self.assertTrue(first.closed)
        self.assertFalse(second.closed)

    def test_transport_error_discards_connection(self):
        bad = _FakePooledConnection(
            request_error=ConnectionResetError("reset by peer")
        )
        good = _FakePooledConnection([_FakePooledResponse()])
        factory = self._install_stub([bad, good])
        with self.assertRaises(urllib.error.URLError):
            with fs._open_request(
                urllib.request.Request("http://127.0.0.1:9999/api"), 1.0
            ) as response:
                response.read()
        self.assertTrue(bad.closed)
        with fs._open_request(
            urllib.request.Request("http://127.0.0.1:9999/api"), 1.0
        ) as response:
            self.assertEqual(json.loads(response.read()), {"ok": True})
        self.assertEqual(len(factory.created), 2)

    def test_incomplete_body_discards_connection(self):
        bad = _FakePooledConnection(
            [
                _FakePooledResponse(
                    read_error=http.client.IncompleteRead(b"part")
                )
            ]
        )
        good = _FakePooledConnection([_FakePooledResponse()])
        factory = self._install_stub([bad, good])
        with self.assertRaises(urllib.error.URLError):
            with fs._open_request(
                urllib.request.Request("http://127.0.0.1:9999/api"), 1.0
            ) as response:
                response.read()
        self.assertTrue(bad.closed)
        with fs._open_request(
            urllib.request.Request("http://127.0.0.1:9999/api"), 1.0
        ) as response:
            self.assertEqual(json.loads(response.read()), {"ok": True})
        self.assertEqual(len(factory.created), 2)

    def test_stale_pooled_connection_is_retried_once_on_fresh(self):
        stale = _FakePooledConnection(
            [_FakePooledResponse()],
            request_errors_by_call={
                1: ConnectionResetError("server closed idle conn")
            },
        )
        fresh = _FakePooledConnection([_FakePooledResponse()])
        factory = self._install_stub([stale, fresh])
        fs._http_json("GET", "http://127.0.0.1:9999/api", timeout=1.0)
        # Server-side idle close: the pooled conn fails before any
        # response, so the GET is retried once on a fresh connection
        # within the same attempt (no backoff sleep).
        result = fs._http_json(
            "GET", "http://127.0.0.1:9999/api", timeout=1.0
        )
        self.assertEqual(result, {"ok": True})
        self.assertTrue(stale.closed)
        self.assertEqual(len(factory.created), 2)

    def test_non_2xx_surfaces_http_error_and_reuses_connection(self):
        conn = _FakePooledConnection(
            [
                _FakePooledResponse(
                    b'{"detail": "no"}',
                    status=401,
                    reason="Unauthorized",
                    headers={"Retry-After": "7"},
                ),
                _FakePooledResponse(),
            ]
        )
        factory = self._install_stub([conn])
        with self.assertRaises(urllib.error.HTTPError) as raised:
            fs._http_json(
                "GET",
                "http://127.0.0.1:9999/api",
                token="tok",
                timeout=1.0,
            )
        error = raised.exception
        self.assertEqual(error.code, 401)
        self.assertEqual(error.url, "http://127.0.0.1:9999/api")
        self.assertEqual(error.headers.get("Retry-After"), "7")
        self.assertEqual(error.read(), b'{"detail": "no"}')
        error.close()
        # Body was fully read, so the connection went back to the pool.
        self.assertFalse(conn.closed)
        self.assertEqual(
            fs._http_json("GET", "http://127.0.0.1:9999/api", timeout=1.0),
            {"ok": True},
        )
        self.assertEqual(len(factory.created), 1)
        self.assertEqual(len(conn.requests), 2)

    def test_retryable_status_retries_via_http_layer_on_pooled_conn(self):
        conn = _FakePooledConnection(
            [
                _FakePooledResponse(
                    b"{}", status=503, reason="Service Unavailable"
                ),
                _FakePooledResponse(),
            ]
        )
        factory = self._install_stub([conn])
        with mock.patch.object(fs.time, "sleep", lambda _s: None):
            result = fs._http_json(
                "GET", "http://127.0.0.1:9999/api", timeout=1.0
            )
        self.assertEqual(result, {"ok": True})
        self.assertEqual(len(factory.created), 1)
        self.assertEqual(len(conn.requests), 2)

    def test_pooled_redirect_strips_auth_cross_origin_only(self):
        with self.subTest("cross-origin (port change) strips"):
            first = _FakePooledConnection(
                [
                    _FakePooledResponse(
                        b"",
                        status=302,
                        reason="Found",
                        headers={"Location": "http://127.0.0.1:10000/next"},
                    )
                ]
            )
            second = _FakePooledConnection([_FakePooledResponse()])
            factory = self._install_stub([first, second])
            result = fs._http_json(
                "GET",
                "http://127.0.0.1:9999/start",
                token="secret-tok",
                timeout=1.0,
            )
            self.assertEqual(result, {"ok": True})
            self.assertTrue(_has_authorization(first.requests[0][2]))
            self.assertFalse(_has_authorization(second.requests[0][2]))
            self.assertEqual(
                [created[2] for created in factory.created], [9999, 10000]
            )
        with self.subTest("same-origin keeps"):
            conn = _FakePooledConnection(
                [
                    _FakePooledResponse(
                        b"",
                        status=302,
                        reason="Found",
                        headers={"Location": "/next?x=1"},
                    ),
                    _FakePooledResponse(),
                ]
            )
            factory = self._install_stub([conn])
            result = fs._http_json(
                "GET",
                "http://127.0.0.1:9999/start",
                token="secret-tok",
                timeout=1.0,
            )
            self.assertEqual(result, {"ok": True})
            self.assertEqual(len(factory.created), 1)
            self.assertEqual(conn.requests[1][1], "/next?x=1")
            self.assertTrue(_has_authorization(conn.requests[1][2]))

    def test_pooled_redirect_loop_raises_http_error(self):
        conn = _FakePooledConnection(
            [
                _FakePooledResponse(
                    b"",
                    status=302,
                    reason="Found",
                    headers={"Location": "/loop"},
                )
                for _ in range(8)
            ]
        )
        self._install_stub([conn])
        with self.assertRaises(urllib.error.HTTPError) as raised:
            with fs._open_request(
                urllib.request.Request("http://127.0.0.1:9999/loop"), 1.0
            ) as response:
                response.read()
        self.assertEqual(raised.exception.code, 302)
        raised.exception.close()

    def test_proxy_decision_keys_and_proxied_fallback(self):
        proxy_env = {
            "http_proxy": "http://proxy.test:3128",
            "https_proxy": "http://proxy.test:3128",
            "no_proxy": "",
            "NO_PROXY": "",
        }
        with mock.patch.dict(os.environ, proxy_env, clear=True):
            loopback_key = fs._pool_key_for_url("http://127.0.0.1:9999/a")
            self.assertEqual(
                loopback_key, ("http", "127.0.0.1", 9999, "direct")
            )
            # Proxied remote origins are never pooled.
            self.assertIsNone(
                fs._pool_key_for_url("https://airflow.example.com/a")
            )
            self.assertIsNone(
                fs._pool_key_for_url("http://airflow.example.com/a")
            )
        with mock.patch.dict(
            os.environ,
            {"all_proxy": "http://proxy.test:3128", "no_proxy": ""},
            clear=True,
        ):
            # urllib falls back to the "all" proxy for any scheme.
            self.assertIsNone(
                fs._pool_key_for_url("https://airflow.example.com/a")
            )
        no_proxy_env = {
            **proxy_env,
            "no_proxy": "airflow.example.com",
            "NO_PROXY": "airflow.example.com",
        }
        with mock.patch.dict(os.environ, no_proxy_env, clear=True):
            remote_key = fs._pool_key_for_url("https://airflow.example.com/a")
            self.assertEqual(
                remote_key, ("https", "airflow.example.com", 443, "direct")
            )
            self.assertNotEqual(remote_key, loopback_key)
        # A proxied GET falls back to the urllib opener untouched.
        factory = self._install_stub([])
        remote = mock.MagicMock()
        remote.open.return_value = _FakeResponse({"ok": True})
        with mock.patch.dict(
            os.environ, proxy_env, clear=True
        ), mock.patch.object(fs, "_DEFAULT_OPENER", remote):
            with fs._open_request(
                urllib.request.Request(
                    "https://airflow.example.com/api",
                    headers={"Authorization": "Bearer tok"},
                ),
                1.0,
            ) as response:
                self.assertEqual(json.loads(response.read()), {"ok": True})
        self.assertEqual(remote.open.call_count, 1)
        self.assertEqual(factory.created, [])

    def test_pool_checkout_exclusivity_and_idle_cap(self):
        made = []

        def factory(scheme, host, port, timeout):
            conn = _FakePooledConnection()
            made.append(conn)
            return conn

        pool = fs._HTTPConnectionPool(factory=factory, max_idle_per_origin=1)
        key = ("http", "127.0.0.1", 9999, "direct")
        first, reused_first = pool.checkout(key, 1.0)
        second, reused_second = pool.checkout(key, 1.0)
        self.assertFalse(reused_first)
        self.assertFalse(reused_second)
        self.assertIsNot(first, second)
        pool.checkin(key, first)
        pool.checkin(key, second)  # over the idle cap: closed, not pooled
        self.assertFalse(first.closed)
        self.assertTrue(second.closed)
        third, reused_third = pool.checkout(key, 1.0)
        self.assertTrue(reused_third)
        self.assertIs(third, first)
        self.assertEqual(len(made), 2)
        pool.discard(third)

    def test_real_http11_server_reuses_one_connection(self):
        lock = threading.Lock()
        state = {"connections": 0, "requests": 0}

        class Handler(http.server.BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def setup(self):
                super().setup()
                # Production servers (uvicorn/asyncio) disable Nagle
                # on accepted sockets; without this the stdlib
                # handler's separate header/body writes stall ~40ms
                # per request on persistent connections.
                self.request.setsockopt(
                    socket.IPPROTO_TCP, socket.TCP_NODELAY, 1
                )
                with lock:
                    state["connections"] += 1

            def do_GET(self):
                with lock:
                    state["requests"] += 1
                data = b'{"ok": true}'
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

            def log_message(self, *args):
                pass

        server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        self._install_pool()
        port = server.server_address[1]
        for _ in range(5):
            self.assertEqual(
                fs._http_json(
                    "GET", f"http://127.0.0.1:{port}/api", timeout=5.0
                ),
                {"ok": True},
            )
        self.assertEqual(state["requests"], 5)
        self.assertEqual(state["connections"], 1)


class FetchDeploymentTests(unittest.TestCase):
    def test_fetch_with_stubbed_token_provider_and_http(self):
        seen: dict[str, str] = {}

        def token_provider(deployment, base_url, timeout):
            seen["deployment"] = deployment
            seen["base_url"] = base_url
            return "stub-token"

        def http_get_json(url, token, timeout):
            seen["token"] = token
            if "/dagRuns" in url:
                dag_id = url.split("/dags/")[1].split("/dagRuns")[0]
                if dag_id == "orders_pipeline":
                    return {"dag_runs": [_run("success", timedelta(minutes=2))]}
                return {"dag_runs": []}
            return {
                "dags": [
                    {"dag_id": dag_id, "is_paused": False} for dag_id in DAG_IDS
                ]
            }

        row = fs.fetch_deployment(
            "team-a",
            timeout=1.0,
            token_provider=token_provider,
            http_get_json=http_get_json,
            now=NOW,
        )
        self.assertTrue(row["reachable"])
        self.assertEqual(seen["token"], "stub-token")
        self.assertEqual(seen["base_url"], "http://localhost:8080")
        self.assertEqual(row["dag_count"], 5)
        # The token must never leak into the result payload.
        self.assertNotIn("stub-token", json.dumps(row))

    def test_token_refresh_once_on_401_and_403(self):
        def run_refresh(code):
            tokens = iter(["tok-1", "tok-2"])
            seen_tokens = []

            def token_provider(deployment, base_url, timeout):
                return next(tokens)

            def http_get_json(url, token, timeout):
                seen_tokens.append(token)
                if token == "tok-1":
                    raise urllib.error.HTTPError(
                        url, code, "Auth rejected", {}, io.BytesIO(b"")
                    )
                if "/dagRuns" in url:
                    return {"dag_runs": [_run("success", timedelta(minutes=2))]}
                return {
                    "dags": [{"dag_id": "orders_pipeline", "is_paused": False}],
                    "total_entries": 1,
                }

            row = fs.fetch_deployment(
                "team-a",
                timeout=1.0,
                token_provider=token_provider,
                http_get_json=http_get_json,
                now=NOW,
            )
            self.assertTrue(row["reachable"])
            self.assertEqual(row["dags"][0]["state"], "success")
            self.assertEqual(seen_tokens[0], "tok-1")
            self.assertIn("tok-2", seen_tokens[1:])

        for code in (401, 403):
            with self.subTest(code=code):
                run_refresh(code)

    def test_request_token_without_access_token_raises(self):
        with mock.patch.object(fs, "_http_json", return_value={}):
            with self.assertRaises(fs.FleetStatusError):
                fs._request_token("http://x.test", "user", "pw", 1.0)

    def test_provider_failure_sanitisation(self):
        def run(provider):
            return fs.fetch_deployment(
                "team-a", timeout=1.0, token_provider=provider, now=NOW
            )

        with self.subTest("generic exception text is discarded"):
            def failing_provider(deployment, base_url, timeout):
                raise RuntimeError("pw=PROVIDER_PW tok=PROVIDER_TOK")

            row = run(failing_provider)
            self.assertFalse(row["reachable"])
            self.assertNotIn("PROVIDER_PW", row["error"])
            self.assertNotIn("PROVIDER_TOK", row["error"])
            self.assertIn("credential lookup failed (RuntimeError)", row["error"])

        with self.subTest("http error keeps only the status code"):
            def failing_provider(deployment, base_url, timeout):
                err = urllib.error.HTTPError(
                    "http://localhost:8080/auth/token",
                    401,
                    "Unauthorized tok=PROVIDER_TOK",
                    {},
                    io.BytesIO(b""),
                )
                err.close()
                raise err

            row = run(failing_provider)
            self.assertFalse(row["reachable"])
            self.assertIn("credential lookup failed with HTTP 401", row["error"])
            self.assertNotIn("PROVIDER_TOK", row["error"])

    def test_secret_sources_redacted_from_errors(self):
        with self.subTest("env-configured token and password"):
            def token_provider(deployment, base_url, timeout):
                raise fs.FleetStatusError(
                    "bad token envtok123 and password envpw456 in message"
                )

            row = fs.fetch_deployment(
                "team-a",
                timeout=1.0,
                token_provider=token_provider,
                environ={
                    "AIRFLOW_TEAM_A_TOKEN": " envtok123 ",
                    "AIRFLOW_ADMIN_PASSWORD": " envpw456 ",
                },
                now=NOW,
            )
            self.assertFalse(row["reachable"])
            self.assertNotIn("envtok123", row["error"])
            self.assertNotIn("envpw456", row["error"])
            self.assertIn("***", row["error"])

        with self.subTest("refreshed token"):
            tokens = iter(["tok-old", "tok-new"])

            def token_provider(deployment, base_url, timeout):
                return next(tokens)

            def http_get_json(url, token, timeout):
                if token == "tok-old":
                    raise urllib.error.HTTPError(
                        url, 403, "Forbidden", {}, io.BytesIO(b"")
                    )
                raise urllib.error.URLError(
                    f"failed with Bearer {token} and tok-old"
                )

            row = fs.fetch_deployment(
                "team-a",
                timeout=1.0,
                token_provider=token_provider,
                http_get_json=http_get_json,
                now=NOW,
            )
            self.assertFalse(row["reachable"])
            self.assertNotIn("tok-new", row["error"])
            self.assertNotIn("tok-old", row["error"])
            self.assertIn("***", row["error"])

    def test_concurrent_401s_refresh_only_once(self):
        barrier = threading.Barrier(2, timeout=5)
        calls = {"provider": 0}

        def token_provider(deployment, base_url, timeout):
            calls["provider"] += 1
            return "tok-1" if calls["provider"] == 1 else "tok-2"

        def http_get_json(url, token, timeout):
            if "/dagRuns" in url:
                if token == "tok-1":
                    # Both per-DAG lookups are in flight with the stale
                    # token; release them into 401 at the same moment.
                    barrier.wait()
                    raise urllib.error.HTTPError(
                        url, 401, "Unauthorized", {}, io.BytesIO(b"")
                    )
                return {"dag_runs": [_run("success", timedelta(minutes=2))]}
            return {
                "dags": [{"dag_id": "dag_a"}, {"dag_id": "dag_b"}],
                "total_entries": 2,
            }

        row = fs.fetch_deployment(
            "team-a",
            timeout=1.0,
            token_provider=token_provider,
            http_get_json=http_get_json,
            now=NOW,
        )
        self.assertTrue(row["reachable"])
        self.assertEqual(
            [entry["state"] for entry in row["dags"]], ["success", "success"]
        )
        # Initial token plus exactly one shared refresh for both lookups.
        self.assertEqual(calls["provider"], 2)

    def test_unreachable_deployment_is_reported_not_raised(self):
        def token_provider(deployment, base_url, timeout):
            return "stub-token"

        def http_get_json(url, token, timeout):
            raise urllib.error.URLError("connection refused")

        row = fs.fetch_deployment(
            "team-b",
            timeout=1.0,
            token_provider=token_provider,
            http_get_json=http_get_json,
            now=NOW,
        )
        self.assertFalse(row["reachable"])
        self.assertEqual(row["dag_count"], 0)
        self.assertIn("URLError", row["error"])
        self.assertNotIn("stub-token", json.dumps(row))

    def test_per_dag_failure_marks_only_that_dag_unknown(self):
        def token_provider(deployment, base_url, timeout):
            return "stub-token"

        def http_get_json(url, token, timeout):
            if "/dagRuns" in url:
                if "orders_pipeline" in url:
                    raise urllib.error.URLError("boom")
                return {"dag_runs": []}
            return {"dags": [{"dag_id": "orders_pipeline", "is_paused": True}]}

        row = fs.fetch_deployment(
            "team-a",
            token_provider=token_provider,
            http_get_json=http_get_json,
            now=NOW,
        )
        self.assertTrue(row["reachable"])
        self.assertEqual(row["dags"][0]["state"], "?")
        self.assertTrue(row["dags"][0]["is_paused"])

    def test_per_dag_run_lookups_run_concurrently(self):
        barrier = threading.Barrier(2, timeout=5)

        def token_provider(deployment, base_url, timeout):
            return "stub-token"

        def http_get_json(url, token, timeout):
            if "/dagRuns" in url:
                # Both lookups must be in flight at once; a sequential
                # implementation cannot release the barrier in time.
                barrier.wait()
                return {"dag_runs": []}
            return {
                "dags": [{"dag_id": "dag_a"}, {"dag_id": "dag_b"}],
                "total_entries": 2,
            }

        row = fs.fetch_deployment(
            "team-a",
            token_provider=token_provider,
            http_get_json=http_get_json,
            now=NOW,
        )
        self.assertTrue(row["reachable"])
        self.assertEqual(
            [entry["state"] for entry in row["dags"]], ["none", "none"]
        )

class RefreshingGetJsonTests(unittest.TestCase):
    def test_refreshes_once_under_concurrency(self):
        tokens = iter(["tok-1", "tok-2"])
        acquire_calls = {"n": 0}

        def acquire():
            acquire_calls["n"] += 1
            return next(tokens)

        barrier = threading.Barrier(2, timeout=5)

        def get_json(url, token, timeout):
            if token == "tok-1":
                barrier.wait()
                raise urllib.error.HTTPError(
                    url, 401, "Unauthorized", {}, io.BytesIO(b"")
                )
            return {"ok": token}

        adapter = fs._RefreshingGetJson(get_json, acquire)
        results: list[dict] = []
        errors: list[Exception] = []

        def call():
            try:
                results.append(adapter("http://x.test", "ignored", 1.0))
            except Exception as exc:  # collected for assertion below
                errors.append(exc)

        threads = [threading.Thread(target=call) for _ in range(2)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=10)
        self.assertEqual(errors, [])
        self.assertEqual(results, [{"ok": "tok-2"}, {"ok": "tok-2"}])
        self.assertEqual(acquire_calls["n"], 2)  # initial + one shared refresh
        self.assertEqual(adapter.seen_tokens, ["tok-1", "tok-2"])

    def test_same_token_from_acquire_does_not_retry(self):
        calls = {"acquire": 0, "http": 0}

        def acquire():
            calls["acquire"] += 1
            return "same-token"

        def get_json(url, token, timeout):
            calls["http"] += 1
            raise urllib.error.HTTPError(
                url, 403, "Forbidden", {}, io.BytesIO(b"")
            )

        adapter = fs._RefreshingGetJson(get_json, acquire)
        with self.assertRaises(urllib.error.HTTPError):
            adapter("http://x.test", "ignored", 1.0)
        self.assertEqual(calls, {"acquire": 2, "http": 1})

    def test_second_401_after_refresh_propagates(self):
        tokens = iter(["tok-1", "tok-2"])

        def get_json(url, token, timeout):
            raise urllib.error.HTTPError(
                url, 401, "Unauthorized", {}, io.BytesIO(b"")
            )

        adapter = fs._RefreshingGetJson(get_json, lambda: next(tokens))
        with self.assertRaises(urllib.error.HTTPError):
            adapter("http://x.test", "ignored", 1.0)
        self.assertEqual(adapter.seen_tokens, ["tok-1", "tok-2"])
        self.assertEqual(adapter.current_token, "tok-2")


class FleetRegistryParserTests(unittest.TestCase):
    def _write_registry(self, text):
        handle = tempfile.NamedTemporaryFile(
            "w", suffix=".yaml", delete=False, encoding="utf-8"
        )
        handle.write(text)
        handle.close()
        self.addCleanup(lambda: pathlib.Path(handle.name).unlink(missing_ok=True))
        return handle.name

    def test_parses_teams_fixture(self):
        path = self._write_registry(
            "team-x:\n"
            "  port: 9001\n"
            "  flower_port: 5559\n"
            "  executor: CeleryExecutor\n"
            "  service: airflow-team-x\n"
            "  environment: team-x\n"
            "  dags: alpha beta\n"
            "  trace_dags: alpha\n"
            "\n"
            "team-y:\n"
            "  port: notaport\n"
            "  executor: LocalExecutor\n"
            "  service: airflow-team-y\n"
            "  environment: team-y\n"
            "  dags: gamma\n"
            "  trace_dags: gamma\n"
        )
        registry = fs.load_team_registry(path)
        self.assertEqual(registry["team-x"]["port"], 9001)
        self.assertEqual(registry["team-x"]["flower_port"], 5559)
        self.assertEqual(registry["team-x"]["dags"], ["alpha", "beta"])
        self.assertEqual(registry["team-x"]["trace_dags"], ["alpha"])
        self.assertEqual(registry["team-x"]["service"], "airflow-team-x")
        # Non-digit ports stay strings (the verify_all twin behaves alike).
        self.assertEqual(registry["team-y"]["port"], "notaport")
        self.assertEqual(list(registry), ["team-x", "team-y"])
        self.assertEqual(fs.load_team_registry("/nonexistent/teams.yaml"), {})

    def test_standalone_copy_falls_back_to_builtin_defaults(self):
        # fleet_status.py is copyable alone: with no deployments/teams.yaml
        # beside it, import warns and the static defaults take over.
        with tempfile.TemporaryDirectory() as tmp:
            # Nest the copy so its parent-of-parent is the empty tempdir:
            # the registry lookup (repo_root/deployments/teams.yaml) then
            # deterministically misses regardless of what /tmp contains.
            copied = pathlib.Path(tmp) / "sub" / "fleet_status.py"
            copied.parent.mkdir()
            shutil.copyfile(ROOT / "scripts" / "fleet_status.py", copied)
            process = subprocess.run(
                [sys.executable, str(copied), "--help"],
                capture_output=True,
                text=True,
                timeout=60,
                check=False,
            )
        self.assertEqual(process.returncode, 0, process.stderr)
        self.assertIn("team registry not found", process.stderr)
        self.assertIn("team-a", process.stdout)
        self.assertIn("team-c", process.stdout)

    def test_malformed_registry_returns_empty(self):
        # Garbage/comment-only registries parse to {} so the caller
        # falls back to the built-in defaults instead of crashing.
        for content in ("not yaml: [\n", "# only a comment\n", "\n"):
            with self.subTest(content=repr(content)):
                path = self._write_registry(content)
                self.assertEqual(fs.load_team_registry(path), {})

class RemoteDeploymentTests(unittest.TestCase):
    def test_plaintext_warning_fires_once_per_host(self):
        stderr = io.StringIO()
        with mock.patch.object(fs, "_WARNED_PLAINTEXT_HOSTS", set()), contextlib.redirect_stderr(
            stderr
        ):
            fs.normalize_api_url("http://plain-once.example.test")
            fs.normalize_api_url("http://plain-once.example.test")
            fs.normalize_api_url("http://localhost:8080")
        self.assertEqual(stderr.getvalue().count("plaintext http"), 1)

    def test_api_url_defaults_and_overrides(self):
        self.assertEqual(
            fs.deployment_api_url("team-a", {}), "http://localhost:8080"
        )
        self.assertEqual(
            fs.deployment_api_url(
                "team-b", {"AIRFLOW_TEAM_B_API_URL": "https://team-b.example.com/"}
            ),
            "https://team-b.example.com",
        )
        # A scheme-less host is accepted and given http://.
        self.assertEqual(
            fs.deployment_api_url(
                "team-c", {"AIRFLOW_TEAM_C_API_URL": "team-c-airflow.internal:8082"}
            ),
            "http://team-c-airflow.internal:8082",
        )

    def test_fetch_uses_configured_remote_url(self):
        def run_fetch(deployment, **kwargs):
            seen: dict[str, str] = {}

            def token_provider(dep, base_url, timeout):
                seen["base_url"] = base_url
                return "stub-token"

            def http_get_json(url, token, timeout):
                if "/dagRuns" in url:
                    return {"dag_runs": []}
                return {
                    "dags": [{"dag_id": "orders_pipeline", "is_paused": False}]
                }

            row = fs.fetch_deployment(
                deployment,
                token_provider=token_provider,
                http_get_json=http_get_json,
                now=NOW,
                **kwargs,
            )
            return row, seen["base_url"]

        with self.subTest("known team api_url override is normalised"):
            row, base_url = run_fetch(
                "team-c",
                environ={
                    "AIRFLOW_TEAM_C_API_URL": "https://team-c-airflow.example.com/"
                },
            )
            self.assertEqual(base_url, "https://team-c-airflow.example.com")
            self.assertEqual(row["api"], "https://team-c-airflow.example.com")
            self.assertTrue(row["reachable"])

        with self.subTest("unknown team url and executor from environ"):
            environ = {
                "AIRFLOW_ANALYTICS_API_URL": "https://analytics.example.com/",
                "AIRFLOW_ANALYTICS_EXECUTOR": "CeleryExecutor",
            }
            row, base_url = run_fetch("analytics", environ=environ)
            self.assertTrue(row["reachable"])
            self.assertEqual(row["executor"], "CeleryExecutor")
            self.assertEqual(row["api"], "https://analytics.example.com")
            self.assertEqual(base_url, "https://analytics.example.com")
            self.assertEqual(row["dag_count"], 1)


class CustomFleetTests(unittest.TestCase):
    def test_default_fleet_list(self):
        self.assertEqual(fs.fleet_deployments({}), ["team-a", "team-b", "team-c"])
        self.assertEqual(
            fs.fleet_deployments({"AIRFLOW_FLEET_DEPLOYMENTS": ""}),
            ["team-a", "team-b", "team-c"],
        )
        self.assertEqual(
            fs.fleet_deployments({"AIRFLOW_FLEET_DEPLOYMENTS": "   "}),
            ["team-a", "team-b", "team-c"],
        )
        with mock.patch.dict(os.environ, {}, clear=True):
            self.assertEqual(fs.fleet_deployments(), ["team-a", "team-b", "team-c"])

    def test_env_override_order_trimming_and_dedupe(self):
        environ = {
            "AIRFLOW_FLEET_DEPLOYMENTS": "  Analytics , etl, ANALYTICS , ml,, analytics "
        }
        self.assertEqual(
            fs.fleet_deployments(environ), ["analytics", "etl", "ml"]
        )

    def test_invalid_name_raises_fleet_status_error(self):
        with self.assertRaises(fs.FleetStatusError) as raised:
            fs.fleet_deployments(
                {"AIRFLOW_FLEET_DEPLOYMENTS": "good,Bad Name!"}
            )
        self.assertIn("bad name!", str(raised.exception))
        with self.assertRaises(fs.FleetStatusError):
            fs.fleet_deployments({"AIRFLOW_FLEET_DEPLOYMENTS": "-leading"})

    def test_deployment_info_defaults_and_executor_override(self):
        self.assertEqual(
            fs.deployment_info("team-a", {}),
            {"port": 8080, "executor": "LocalExecutor"},
        )
        self.assertEqual(
            fs.deployment_info("team-c", {"AIRFLOW_TEAM_C_EXECUTOR": "CustomExecutor"}),
            {"port": 8082, "executor": "CustomExecutor"},
        )
        self.assertEqual(
            fs.deployment_info("analytics", {}),
            {"port": None, "executor": "unknown"},
        )
        self.assertEqual(
            fs.deployment_info(
                "analytics",
                {
                    "AIRFLOW_ANALYTICS_API_URL": "https://analytics.example.com/",
                    "AIRFLOW_ANALYTICS_EXECUTOR": "CeleryExecutor",
                },
            ),
            {"port": None, "executor": "CeleryExecutor"},
        )

    def test_unknown_name_without_url_is_unreachable_not_raised(self):
        def token_provider(deployment, base_url, timeout):
            return "stub-token"

        def http_get_json(url, token, timeout):
            return {"dags": []}

        row = fs.fetch_deployment(
            "analytics",
            token_provider=token_provider,
            http_get_json=http_get_json,
            environ={},
            now=NOW,
        )
        self.assertFalse(row["reachable"])
        self.assertIn("AIRFLOW_ANALYTICS_API_URL", row["error"])
        self.assertEqual(row["executor"], "unknown")

    def test_hyphenated_name_uses_underscore_env_key(self):
        environ = {
            "AIRFLOW_TEAM_C_EU_API_URL": "https://eu.example.com/",
            "AIRFLOW_TEAM_C_EU_EXECUTOR": "KubernetesExecutor",
        }
        self.assertEqual(
            fs.deployment_api_url("team-c-eu", environ),
            "https://eu.example.com",
        )
        self.assertEqual(
            fs.deployment_info("team-c-eu", environ),
            {"port": None, "executor": "KubernetesExecutor"},
        )
        self.assertEqual(
            fs.fleet_deployments({"AIRFLOW_FLEET_DEPLOYMENTS": "team-c-eu"}),
            ["team-c-eu"],
        )

    def test_parser_accepts_configured_custom_name_and_all(self):
        parser = fs.build_parser(deployments=["analytics", "etl"])
        self.assertEqual(parser.parse_args(["analytics"]).selection, "analytics")
        self.assertEqual(parser.parse_args(["all"]).selection, "all")
        # Also via an environ mapping, and via the real environment.
        parser = fs.build_parser(
            environ={"AIRFLOW_FLEET_DEPLOYMENTS": "analytics,etl"}
        )
        self.assertEqual(parser.parse_args(["etl"]).selection, "etl")
        with mock.patch.dict(
            os.environ, {"AIRFLOW_FLEET_DEPLOYMENTS": "analytics"}
        ):
            self.assertEqual(
                fs.build_parser().parse_args(["analytics"]).selection,
                "analytics",
            )
            self.assertEqual(fs.fleet_deployments(), ["analytics"])
        self.assertEqual(
            fs._validated_deployment_names(["analytics", "etl"]),
            ["analytics", "etl"],
        )
        # Default CLI choices remain all/team-a/team-b/team-c when unset.
        with mock.patch.dict(os.environ, {}, clear=True):
            self.assertEqual(fs.build_parser().parse_args(["team-c"]).selection, "team-c")
            self.assertEqual(
                fs.fleet_deployments(), ["team-a", "team-b", "team-c"]
            )


class CliSelectionTests(unittest.TestCase):
    def test_selection_accepts_unconfigured_wellformed_name(self):
        # `make fleet ENV=team-b` must keep working when the user has
        # configured a different fleet (e.g. SETUP's analytics example).
        parser = fs.build_parser(
            environ={"AIRFLOW_FLEET_DEPLOYMENTS": "analytics"}
        )
        self.assertEqual(parser.parse_args(["team-b"]).selection, "team-b")
        self.assertEqual(parser.parse_args(["ALL"]).selection, "all")
        self.assertEqual(parser.parse_args(["New-Name_1"]).selection, "new-name_1")

    def test_selection_rejects_malformed_name(self):
        parser = fs.build_parser()
        with contextlib.redirect_stderr(io.StringIO()):
            with self.assertRaises(SystemExit) as caught:
                parser.parse_args(["not a name"])
        self.assertEqual(caught.exception.code, 2)

    def test_build_parser_rejects_string_and_mapping_deployments(self):
        for bad in ("team-a", {"AIRFLOW_FLEET_DEPLOYMENTS": "team-a"}):
            with self.subTest(deployments=repr(bad)):
                with self.assertRaisesRegex(
                    fs.FleetStatusError, "must be a list of deployment names"
                ):
                    fs.build_parser(deployments=bad)

    def test_parser_defaults_and_flags(self):
        args = fs.build_parser().parse_args([])
        self.assertEqual(args.selection, "all")
        self.assertFalse(args.json_output)
        self.assertEqual(args.timeout, 5.0)
        self.assertEqual(args.layout, "matrix")
        args = fs.build_parser().parse_args(
            ["team-b", "--json", "--timeout", "9", "--layout", "list"]
        )
        self.assertEqual(args.selection, "team-b")
        self.assertTrue(args.json_output)
        self.assertEqual(args.timeout, 9.0)
        self.assertEqual(args.layout, "list")

    def test_invalid_layout_and_timeout_are_rejected_by_the_parser(self):
        for argv in (["--layout", "wide"], ["--timeout", "0"], ["--timeout", "-1"]):
            with self.subTest(argv=argv):
                with self.assertRaises(SystemExit) as raised:
                    with contextlib.redirect_stderr(io.StringIO()):
                        fs.build_parser().parse_args(argv)
                self.assertEqual(raised.exception.code, 2)


class FetchDeploymentsTests(unittest.TestCase):
    def test_concurrent_fetch_preserves_requested_order(self):
        barrier = threading.Barrier(2, timeout=5)

        def fake(deployment, **kwargs):
            if deployment in ("team-a", "team-b"):
                # Both deployments must be in flight together; a
                # sequential loop cannot release the barrier.
                barrier.wait()
            return {"deployment": deployment}

        with mock.patch.object(fs, "fetch_deployment", side_effect=fake):
            rows = fs.fetch_deployments(["team-a", "team-b", "team-c"])
        self.assertEqual(
            [row["deployment"] for row in rows], ["team-a", "team-b", "team-c"]
        )


class MainCliTests(unittest.TestCase):
    """``main()`` behaviour with the environment and HTTP layer stubbed."""

    MISSING_ENV_FILE = (
        pathlib.Path(tempfile.gettempdir()) / "fleet-status-no-main.env"
    )

    def _run_main(
        self,
        argv: list[str],
        env: dict[str, str],
    ) -> tuple[int, str, str]:
        stdout = io.StringIO()
        stderr = io.StringIO()
        with mock.patch.dict(os.environ, env, clear=True), mock.patch.object(
            fs, "DEFAULT_ENV_FILE", self.MISSING_ENV_FILE
        ), contextlib.redirect_stdout(stdout), contextlib.redirect_stderr(
            stderr
        ):
            code = fs.main(argv)
        return code, stdout.getvalue(), stderr.getvalue()

    @staticmethod
    def _stub_http(calls: list[tuple[str, str, str | None]]):
        def fake(method, url, *, payload=None, token=None, timeout=5.0):
            calls.append((method, url, token))
            if url.endswith("/auth/token"):
                return {"access_token": "exchanged-token"}
            if "/dagRuns" in url:
                return {"dag_runs": [_run("success", timedelta(minutes=2))]}
            return {
                "dags": [{"dag_id": "orders_pipeline", "is_paused": False}],
                "total_entries": 1,
            }

        return fake

    def test_main_auth_selection(self):
        def run(env):
            calls: list[tuple[str, str, str | None]] = []
            with mock.patch.object(
                fs, "_http_json", side_effect=self._stub_http(calls)
            ):
                code, stdout, stderr = self._run_main(["--json"], env)
            return code, stdout, stderr, calls

        with self.subTest("deployment bearer bypasses auth endpoint"):
            code, stdout, stderr, calls = run(
                {
                    "AIRFLOW_FLEET_DEPLOYMENTS": "team-c",
                    "AIRFLOW_TEAM_C_API_URL": "https://team-c-airflow.example.com",
                    "AIRFLOW_TEAM_C_TOKEN": "team-c-bearer",
                    # Credentials are present but must not be exchanged.
                    "AIRFLOW_ADMIN_USERNAME": "admin",
                    "AIRFLOW_ADMIN_PASSWORD": "admin-pass",
                }
            )
            self.assertEqual(code, 0)
            self.assertEqual(stderr, "")
            self.assertTrue(calls)
            self.assertFalse(
                any(url.endswith("/auth/token") for _, url, _ in calls)
            )
            for method, _url, token in calls:
                self.assertEqual(method, "GET")
                self.assertEqual(token, "team-c-bearer")
            payload = json.loads(stdout)
            self.assertEqual(
                payload["deployments"][0]["dags"][0]["state"], "success"
            )

        with self.subTest("global bearer applies to every deployment"):
            code, _stdout, stderr, calls = run(
                {
                    "AIRFLOW_FLEET_DEPLOYMENTS": "team-a,team-c",
                    "AIRFLOW_TEAM_A_API_URL": "https://team-a-airflow.example.com",
                    "AIRFLOW_TEAM_C_API_URL": "https://team-c-airflow.example.com",
                    "AIRFLOW_API_TOKEN": "global-bearer",
                }
            )
            self.assertEqual(code, 0)
            self.assertEqual(stderr, "")
            self.assertFalse(
                any(url.endswith("/auth/token") for _, url, _ in calls)
            )
            self.assertEqual(
                {token for _, _, token in calls}, {"global-bearer"}
            )

        with self.subTest("missing bearer falls back to auth exchange"):
            code, _stdout, stderr, calls = run(
                {
                    "AIRFLOW_FLEET_DEPLOYMENTS": "team-a",
                    "AIRFLOW_TEAM_A_API_URL": "https://team-a-airflow.example.com",
                    "AIRFLOW_ADMIN_USERNAME": "admin",
                    "AIRFLOW_ADMIN_PASSWORD": "admin-pass",
                }
            )
            self.assertEqual(code, 0)
            self.assertEqual(stderr, "")
            posts = [
                url for method, url, _ in calls if method == "POST"
            ]
            self.assertEqual(
                posts, ["https://team-a-airflow.example.com/auth/token"]
            )
            get_tokens = {
                token for method, _, token in calls if method == "GET"
            }
            self.assertEqual(get_tokens, {"exchanged-token"})

    def test_no_dags_matched_filter_message_and_list_layout_through_main(self):
        with self.subTest("env tag filter matching nothing"):
            calls: list[tuple[str, str, str | None]] = []
            env = {
                "AIRFLOW_FLEET_DEPLOYMENTS": "team-a",
                "AIRFLOW_TEAM_A_API_URL": "https://team-a-airflow.example.com",
                "AIRFLOW_API_TOKEN": "global-bearer",
                "AIRFLOW_FLEET_TAGS": "no-such-tag",
            }
            with mock.patch.object(
                fs, "_http_json", side_effect=self._stub_http(calls)
            ):
                code, stdout, stderr = self._run_main([], env)
            self.assertEqual(code, 0)
            self.assertEqual(stdout, "")
            self.assertIn("No DAGs matched the filter.", stderr)

        with self.subTest("list layout through main"):
            calls = []
            env = {
                "AIRFLOW_FLEET_DEPLOYMENTS": "team-a",
                "AIRFLOW_TEAM_A_API_URL": "https://team-a-airflow.example.com",
                "AIRFLOW_API_TOKEN": "global-bearer",
            }
            with mock.patch.object(
                fs, "_http_json", side_effect=self._stub_http(calls)
            ):
                code, stdout, stderr = self._run_main(["--layout", "list"], env)
            self.assertEqual(code, 0)
            self.assertIn("DEPLOYMENT", stdout)
            self.assertIn("orders_pipeline", stdout)

        with self.subTest("unreachable deployment stays visible under filter"):
            def stub(method, url, *, payload=None, token=None, timeout=5.0):
                if "team-b" in url:
                    raise urllib.error.URLError("connection refused")
                return self._stub_http([])(
                    method, url, payload=payload, token=token, timeout=timeout
                )

            env = {
                "AIRFLOW_FLEET_DEPLOYMENTS": "team-a,team-b",
                "AIRFLOW_TEAM_A_API_URL": "https://team-a-airflow.example.com",
                "AIRFLOW_TEAM_B_API_URL": "https://team-b-airflow.example.com",
                "AIRFLOW_API_TOKEN": "global-bearer",
                "AIRFLOW_FLEET_TAGS": "no-such-tag",
            }
            with mock.patch.object(fs, "_http_json", side_effect=stub):
                code, stdout, stderr = self._run_main([], env)
            self.assertEqual(code, 1)
            self.assertIn("team-b", stdout)
            self.assertNotIn("team-a", stdout)
            self.assertIn("unreachable", stdout)
            self.assertNotIn("No DAGs matched", stderr)

    def test_unreachable_json_still_prints_payload_and_exits_one(self):
        def refuse(method, url, *, payload=None, token=None, timeout=5.0):
            raise urllib.error.URLError("connection refused")

        env = {
            "AIRFLOW_FLEET_DEPLOYMENTS": "team-a",
            "AIRFLOW_TEAM_A_API_URL": "https://team-a-airflow.example.com",
            "AIRFLOW_API_TOKEN": "global-bearer",
        }
        with mock.patch.object(fs, "_http_json", side_effect=refuse):
            code, stdout, stderr = self._run_main(["--json"], env)
        self.assertEqual(code, 1)
        payload = json.loads(stdout)
        self.assertFalse(payload["deployments"][0]["reachable"])
        self.assertIn("unreachable", stderr)

    def test_main_json_envelope_shape(self):
        calls: list[tuple[str, str, str | None]] = []
        env = {
            "AIRFLOW_FLEET_DEPLOYMENTS": "team-b",
            "AIRFLOW_TEAM_B_API_URL": "https://team-b-airflow.example.com",
            "AIRFLOW_API_TOKEN": "global-bearer",
        }
        with mock.patch.object(
            fs, "_http_json", side_effect=self._stub_http(calls)
        ):
            code, stdout, _stderr = self._run_main(["--json"], env)
        self.assertEqual(code, 0)
        payload = json.loads(stdout)
        self.assertEqual(set(payload), {"generated_at", "deployments"})
        self.assertEqual(len(payload["deployments"]), 1)
        self.assertTrue(payload["generated_at"].endswith("Z"))
        self.assertIsNotNone(fs.parse_timestamp(payload["generated_at"]))
        deployment = payload["deployments"][0]
        self.assertEqual(deployment["deployment"], "team-b")
        self.assertEqual(
            deployment["api"], "https://team-b-airflow.example.com"
        )
        self.assertEqual(deployment["dag_count"], 1)
        self.assertEqual(deployment["dags"][0]["dag_id"], "orders_pipeline")
        self.assertIn("state", deployment["dags"][0])

    def test_env_tag_filter_normalisation_through_main(self):
        def stub(method, url, *, payload=None, token=None, timeout=5.0):
            if "/dagRuns" in url:
                return {"dag_runs": []}
            return {
                "dags": [
                    {
                        "dag_id": "ml_training_pipeline",
                        "is_paused": False,
                        "tags": [{"name": "ML"}],
                    }
                ]
            }

        env = {
            "AIRFLOW_FLEET_DEPLOYMENTS": "team-a",
            "AIRFLOW_TEAM_A_API_URL": "https://team-a-airflow.example.com",
            "AIRFLOW_API_TOKEN": "global-bearer",
            "AIRFLOW_FLEET_TAGS": " ML , demo ,,",
        }
        with mock.patch.object(fs, "_http_json", side_effect=stub):
            code, stdout, _stderr = self._run_main(["--json"], env)
        self.assertEqual(code, 0)
        payload = json.loads(stdout)
        self.assertEqual(payload["deployments"][0]["dag_count"], 1)
        self.assertEqual(
            payload["deployments"][0]["dags"][0]["dag_id"],
            "ml_training_pipeline",
        )

        with self.subTest("env exclude patterns hide matching dags"):
            env["AIRFLOW_FLEET_EXCLUDE_DAGS"] = " scratch_* , ml_* "
            del env["AIRFLOW_FLEET_TAGS"]
            with mock.patch.object(fs, "_http_json", side_effect=stub):
                code, stdout, _stderr = self._run_main(["--json"], env)
            self.assertEqual(code, 0)
            self.assertEqual(json.loads(stdout)["deployments"], [])

        with self.subTest("cli exclude values are stripped"):
            env = {
                "AIRFLOW_FLEET_DEPLOYMENTS": "team-a",
                "AIRFLOW_TEAM_A_API_URL": "https://team-a-airflow.example.com",
                "AIRFLOW_API_TOKEN": "global-bearer",
            }
            with mock.patch.object(fs, "_http_json", side_effect=stub):
                code, stdout, _stderr = self._run_main(
                    ["--json", "--exclude-dag", " ml_training_pipeline "], env
                )
            self.assertEqual(code, 0)
            self.assertEqual(json.loads(stdout)["deployments"], [])

    def test_invalid_fleet_configuration_exits_two_cleanly(self):
        code, stdout, stderr = self._run_main(
            [],
            {"AIRFLOW_FLEET_DEPLOYMENTS": "good,Bad Name!"},
        )
        self.assertEqual(code, 2)
        self.assertEqual(stdout, "")
        self.assertIn("error:", stderr)
        self.assertIn("bad name!", stderr)
        self.assertNotIn("Traceback", stderr)

    def test_unreachable_servers_still_exit_one_with_clear_stderr(self):
        def refuse(method, url, *, payload=None, token=None, timeout=5.0):
            raise urllib.error.URLError("connection refused")

        env = {
            "AIRFLOW_FLEET_DEPLOYMENTS": "team-a",
            "AIRFLOW_TEAM_A_API_URL": "https://team-a-airflow.example.com",
            "AIRFLOW_API_TOKEN": "global-bearer",
        }
        with mock.patch.object(fs, "_http_json", side_effect=refuse):
            code, stdout, stderr = self._run_main([], env)
        self.assertEqual(code, 1)
        self.assertIn("unreachable", stdout)
        self.assertIn("STATUS", stdout)
        self.assertIn("error: deployment 'team-a' unreachable", stderr)

    def test_tag_filter_hides_deployments_without_matching_dags(self):
        def stub(method, url, *, payload=None, token=None, timeout=5.0):
            deployment = "team-a" if "8080" in url else "team-b"
            if "/dagRuns" in url:
                return {"dag_runs": []}
            dag_id = (
                "orders_pipeline"
                if deployment == "team-a"
                else "ml_training_pipeline"
            )
            tag = "orders" if deployment == "team-a" else "ml"
            return {
                "dags": [
                    {
                        "dag_id": dag_id,
                        "is_paused": False,
                        "tags": [{"name": tag}],
                    }
                ],
                "total_entries": 1,
            }

        env = {
            "AIRFLOW_FLEET_DEPLOYMENTS": "team-a,team-b",
            "AIRFLOW_API_TOKEN": "stub-token",
        }
        with mock.patch.object(fs, "_http_json", side_effect=stub):
            code, stdout, stderr = self._run_main(["--tag", "ml"], env)
        self.assertEqual(code, 0)
        self.assertEqual(stderr, "")
        self.assertIn("team-b", stdout)
        self.assertNotIn("team-a", stdout)


class EndToEndServerTests(unittest.TestCase):
    """Run ``main()`` against a real local HTTP server (stdlib only)."""

    def test_main_against_stub_airflow_server(self):
        dags = [
            {"dag_id": "orders_pipeline", "is_paused": False, "tags": []},
            {"dag_id": "platform_smoke", "is_paused": False, "tags": []},
        ]
        requests: list[str] = []
        auth_headers: list[str | None] = []
        lock = threading.Lock()

        class Handler(http.server.BaseHTTPRequestHandler):
            def do_POST(self):  # no POST must happen with a bearer token
                with lock:
                    requests.append(f"POST {self.path}")
                self.send_error(405)

            def do_GET(self):
                with lock:
                    requests.append(f"GET {self.path}")
                    auth_headers.append(self.headers.get("Authorization"))
                parsed = urllib.parse.urlsplit(self.path)
                if parsed.path == "/api/v2/dags":
                    body = _page_of(dags, self.path)
                elif parsed.path.startswith(
                    "/api/v2/dags/"
                ) and parsed.path.endswith("/dagRuns"):
                    body = {
                        "dag_runs": [
                            {
                                "dag_run_id": "scheduled__e2e",
                                "state": "success",
                                "run_after": "2026-12-12T11:58:00Z",
                                "start_date": "2026-12-12T11:58:00Z",
                                "end_date": "2026-12-12T11:59:00Z",
                            }
                        ]
                    }
                else:
                    self.send_error(404)
                    return
                data = json.dumps(body).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

            def log_message(self, *args):
                pass

        server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()

        def stop():
            server.shutdown()
            server.server_close()
            thread.join(timeout=5)

        self.addCleanup(stop)
        port = server.server_address[1]
        env = {
            "AIRFLOW_FLEET_DEPLOYMENTS": "team-a",
            "AIRFLOW_TEAM_A_API_URL": f"http://127.0.0.1:{port}",
            "AIRFLOW_API_TOKEN": "e2e-token",
        }
        stdout = io.StringIO()
        stderr = io.StringIO()
        missing = (
            pathlib.Path(tempfile.gettempdir()) / "fleet-status-no-e2e.env"
        )
        with mock.patch.dict(os.environ, env, clear=True), mock.patch.object(
            fs, "DEFAULT_ENV_FILE", missing
        ), contextlib.redirect_stdout(stdout), contextlib.redirect_stderr(
            stderr
        ):
            code = fs.main([])

        self.assertEqual(code, 0)
        self.assertEqual(stderr.getvalue(), "")
        output = stdout.getvalue()
        self.assertIn(f"http://127.0.0.1:{port}", output)
        summary = _table_rows(output.split("\n\n")[0])
        headers = summary[0]
        self.assertEqual(summary[1][headers.index("STATUS")], "ok")
        self.assertIn("orders_pipeline", output)
        self.assertIn("platform_smoke", output)
        self.assertIn("success", output)

        # Only authenticated GETs; no /auth/token exchange happened.
        self.assertTrue(requests)
        self.assertTrue(all(item.startswith("GET ") for item in requests))
        self.assertFalse(any("/auth/token" in item for item in requests))
        self.assertEqual(set(auth_headers), {"Bearer e2e-token"})
        self.assertTrue(
            any(
                _url_query(item.split(" ", 2)[1]).get("offset") == ["0"]
                for item in requests
                if "/api/v2/dags?" in item
            )
        )
        self.assertTrue(
            any(
                item.split(" ")[1].split("?")[0].endswith("/dagRuns")
                and _url_query(item.split(" ")[1])
                == {"limit": ["1"], "order_by": ["-run_after"]}
                for item in requests
            )
        )


if __name__ == "__main__":
    unittest.main()
