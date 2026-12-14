"""Read-only fleet status for configured Airflow deployments.

One command shows every deployment (default: team-a, team-b, team-c) and
the latest DagRun state for every DAG in each one.  This is the POC's
headline "tracking multiple deployments and multiple DAGs" surface.

Usage:

    python3 scripts/fleet_status.py [all|team-a|team-b|team-c]
    python3 scripts/fleet_status.py --json
    python3 scripts/fleet_status.py team-a --timeout 10
    python3 scripts/fleet_status.py --tag ml --exclude-dag scratch_*
    python3 scripts/fleet_status.py --layout list

The script only issues HTTP GET requests (plus the POST to /auth/token
needed to authenticate when no bearer token is configured) against the
Airflow APIs.  Each deployment defaults to ``http://localhost:8080``,
``:8081`` and ``:8082``; set ``AIRFLOW_TEAM_A_API_URL``,
``AIRFLOW_TEAM_B_API_URL`` or ``AIRFLOW_TEAM_C_API_URL`` (in the
environment or ``.env``) when the deployments live on different
servers.  It never creates, triggers, pauses or deletes anything, and
it never prints the admin password or the access token.  ``/api/v2/dags``
is paginated (100 per page) so fleets with more than 100 DAGs are shown
in full; per-DAG run lookups and per-deployment fetches run concurrently
(8 workers each) while deployment and DAG order stays deterministic.

Authentication uses a direct bearer token when one is configured:
``AIRFLOW_<NAME>_TOKEN`` for one deployment, then the global
``AIRFLOW_API_TOKEN``.  This suits OIDC/SSO/managed Airflow servers that
issue tokens out of band.  Without a token, credentials are read from
``AIRFLOW_ADMIN_USERNAME`` / ``AIRFLOW_ADMIN_PASSWORD`` and exchanged at
``POST /auth/token``.  A deployment can override the credentials with
``AIRFLOW_TEAM_A_USERNAME`` / ``AIRFLOW_TEAM_A_PASSWORD`` (same pattern
for team-b and team-c) when servers do not share an admin account.
Per-deployment credentials are used as a pair: both the per-deployment
username and password must be set, otherwise the global pair is used
and fields are never mixed across the two pairs.  Real
environment variables take precedence over the repository ``.env``
file, which is parsed directly (simple ``KEY=VALUE`` lines; comments,
blank lines and surrounding quotes are handled).  Pure standard library
only.
"""

from __future__ import annotations

import argparse
import email.message
import email.utils
import fnmatch
import functools
import http.client
import io
import json
import os
import random
import re
import ssl
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Callable, Mapping, MutableMapping
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

# Concurrent HTTP workers: one pool per deployment for its DAG run
# lookups, and one pool in ``main`` for the deployments themselves.
MAX_WORKERS = 8
DEFAULT_TIMEOUT_S = 5.0

# ``/api/v2/dags`` pagination.  The API caps ``limit`` at 100 and a
# fleet with more DAGs than that needs extra requests; the safety cap
# keeps a misbehaving server (one that ignores ``offset``) from making
# the script loop forever.
DAG_PAGE_SIZE = 100
MAX_DAGS = 10000

# Deployment name -> (port, executor).  Static fallback used only when
# deployments/teams.yaml cannot be read (see load_team_registry below);
# the registry is the primary source.
DEPLOYMENTS: dict[str, dict[str, Any]] = {
    "team-a": {"port": 8080, "executor": "LocalExecutor"},
    "team-b": {"port": 8081, "executor": "CeleryExecutor"},
    "team-c": {"port": 8082, "executor": "CeleryExecutor"},
}
DEPLOYMENT_ORDER: tuple[str, ...] = ("team-a", "team-b", "team-c")

_DEPLOYMENT_NAME_RE = re.compile(r"^[a-z0-9][a-z0-9_-]*$")


class FleetStatusError(Exception):
    """A fleet lookup failed in a way that should be reported, not raised."""


def _env_prefix(name: str) -> str:
    """Environment prefix for *name* (``team-a`` -> ``AIRFLOW_TEAM_A``)."""
    return f"AIRFLOW_{str(name).strip().upper().replace('-', '_')}"


def _validated_deployment_names(
    names: Any, *, context: str = ""
) -> list[str]:
    """Trim/lowercase/dedupe deployment names, rejecting invalid ones.

    ``context`` (e.g. ``" in AIRFLOW_FLEET_DEPLOYMENTS"``) is spliced
    into the error message.  An empty result yields the default fleet.
    """
    result: list[str] = []
    seen: set[str] = set()
    for part in names:
        name = str(part).strip().lower()
        if not name:
            continue
        if not _DEPLOYMENT_NAME_RE.match(name):
            raise FleetStatusError(
                f"invalid deployment name {name!r}{context}: names must "
                "match ^[a-z0-9][a-z0-9_-]*$"
            )
        if name not in seen:
            seen.add(name)
            result.append(name)
    return result or list(DEPLOYMENT_ORDER)


def fleet_deployments(
    environ: Mapping[str, str] | None = None,
) -> list[str]:
    """Return configured deployment names from ``AIRFLOW_FLEET_DEPLOYMENTS``.

    The variable is a comma-separated list.  Names are trimmed,
    lowercased, empties dropped and duplicates removed preserving
    order.  An unset or blank variable yields the default fleet
    (``team-a``, ``team-b``, ``team-c``).  Invalid names raise
    :class:`FleetStatusError`.
    """
    env_values = os.environ if environ is None else environ
    raw = env_values.get("AIRFLOW_FLEET_DEPLOYMENTS", "")
    if raw is None or not str(raw).strip():
        return list(DEPLOYMENT_ORDER)
    return _validated_deployment_names(
        str(raw).split(","), context=" in AIRFLOW_FLEET_DEPLOYMENTS"
    )


def _csv_values(raw: Any) -> list[str]:
    """Split a comma-separated value, trimming and dropping empties."""
    return [part.strip() for part in str(raw or "").split(",") if part.strip()]


def dag_tag_names(dag: Mapping[str, Any]) -> list[str]:
    """Return the tag names from an Airflow DAG API object."""
    names: list[str] = []
    for tag in dag.get("tags") or []:
        name = tag.get("name") if isinstance(tag, Mapping) else tag
        if name is not None and str(name).strip():
            names.append(str(name).strip())
    return names


def deployment_info(
    name: str,
    environ: Mapping[str, str] | None = None,
) -> dict[str, Any]:
    """Return ``{"port": ..., "executor": ...}`` defaults for *name*.

    Known demo names keep their port/executor defaults; any name's
    executor can be overridden with ``AIRFLOW_<NAME>_EXECUTOR``.
    Unknown names have no default port (``None``) and executor
    ``"unknown"`` unless overridden.
    """
    env_values = os.environ if environ is None else environ
    normalized = str(name).strip().lower()
    defaults = DEPLOYMENTS.get(normalized, {})
    executor = defaults.get("executor", "unknown")
    override = str(
        env_values.get(f"{_env_prefix(normalized)}_EXECUTOR", "") or ""
    ).strip()
    if override:
        executor = override
    return {"port": defaults.get("port"), "executor": executor}


REPO_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_ENV_FILE = Path(os.environ.get("ENV_FILE") or REPO_ROOT / ".env")


def load_team_registry(
    path: Path | str | None = None,
) -> dict[str, dict[str, Any]]:
    """Parse ``deployments/teams.yaml`` (simple subset; see that file).

    Returns ``{team: {"port": int, "executor": str, "service": str,
    "environment": str, "dags": [...], "trace_dags": [...]}}``
    in file order.  A missing or unreadable file yields ``{}`` so callers
    can fall back to the static defaults above.
    """
    registry_path = (
        Path(path) if path is not None else REPO_ROOT / "deployments" / "teams.yaml"
    )
    try:
        lines = registry_path.read_text(encoding="utf-8").splitlines()
    except OSError:
        return {}
    teams: dict[str, dict[str, Any]] = {}
    current: dict[str, Any] | None = None
    for line in lines:
        stripped = line.strip()
        if not stripped or stripped.startswith("#"):
            continue
        if not line[0].isspace():
            header = re.match(r"^([a-z0-9][a-z0-9_-]*):$", stripped)
            if not header:
                current = None
                continue
            current = {}
            teams[header.group(1)] = current
            continue
        if current is None:
            continue
        pair = re.match(r"^([a-z_]+):\s*(.*)$", stripped)
        if not pair:
            continue
        key, value = pair.group(1), pair.group(2).strip()
        if key in ("dags", "trace_dags"):
            current[key] = value.split()
        elif key in ("port", "flower_port"):
            current[key] = int(value) if value.isdigit() else value
        else:
            current[key] = value
    return teams


_TEAM_REGISTRY = load_team_registry()
if _TEAM_REGISTRY:
    DEPLOYMENTS = {
        name: {
            "port": info.get("port"),
            "executor": info.get("executor", "unknown"),
        }
        for name, info in _TEAM_REGISTRY.items()
    }
    DEPLOYMENT_ORDER = tuple(_TEAM_REGISTRY)
else:
    print(
        "warning: team registry not found; using built-in team defaults"
        " (deployments/teams.yaml)",
        file=sys.stderr,
    )


_WARNED_PLAINTEXT_HOSTS: set[str] = set()


def normalize_api_url(value: str) -> str:
    """Return a base URL without a trailing slash, adding http:// if needed."""
    url = str(value).strip().rstrip("/")
    if url and "://" not in url:
        url = f"http://{url}"
    parsed = urllib.parse.urlsplit(url)
    host = (parsed.hostname or "").lower()
    if (
        parsed.scheme == "http"
        and host
        and host not in _LOOPBACK_HOSTS
        and host not in _WARNED_PLAINTEXT_HOSTS
    ):
        _WARNED_PLAINTEXT_HOSTS.add(host)
        print(
            f"warning: {host} uses plaintext http; credentials and tokens "
            "will be sent unencrypted (use https for remote deployments)",
            file=sys.stderr,
        )
    return url


def deployment_api_url(
    deployment: str,
    environ: Mapping[str, str] | None = None,
) -> str:
    """Resolve one deployment's API base URL.

    ``AIRFLOW_<NAME>_API_URL`` (from *environ* or ``os.environ``) wins;
    otherwise the local demo port is used.  This is what lets one
    workstation show deployments that live on different servers.
    """
    env_values = os.environ if environ is None else environ
    prefix = _env_prefix(deployment)
    override = str(env_values.get(f"{prefix}_API_URL", "") or "").strip()
    if override:
        return normalize_api_url(override)
    info = deployment_info(deployment, env_values)
    if info["port"] is not None:
        return f"http://localhost:{info['port']}"
    raise FleetStatusError(
        f"{prefix}_API_URL is not set "
        f"(set {prefix}_API_URL for deployment '{deployment}')"
    )

# Cell values used in the human matrix and the JSON payload.
STATE_RUNNING = "running"
STATE_FAILED = "failed"
STATE_NONE = "none"
STATE_UNKNOWN = "?"
# The DAG does not exist on a deployment that is otherwise reachable.
# Distinct from "?" (the deployment could not be queried).
STATE_ABSENT = "-"

_KNOWN_STATES = {"success", STATE_RUNNING, "queued", STATE_FAILED}


# ---------------------------------------------------------------------------
# .env parsing and credentials
# ---------------------------------------------------------------------------
def parse_env_file(path: Path | str) -> dict[str, str]:
    """Parse a simple ``KEY=VALUE`` file.  A missing file yields ``{}``.

    Comment lines (starting with ``#``) and blank lines are ignored, as
    are lines without ``=``.  A leading ``export`` is tolerated and one
    pair of surrounding quotes around the value is stripped.
    """
    env_path = Path(path)
    if not env_path.is_file():
        return {}
    values: dict[str, str] = {}
    for raw_line in env_path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#"):
            continue
        if line.startswith("export "):
            line = line[len("export "):].strip()
        key, separator, value = line.partition("=")
        if not separator or not key.strip():
            continue
        stripped = value.strip()
        if (
            len(stripped) >= 2
            and stripped[0] == stripped[-1]
            and stripped[0] in ("'", '"')
        ):
            stripped = stripped[1:-1]
        values[key.strip()] = stripped
    return values


def runtime_env(
    env_file: Path | str | None = DEFAULT_ENV_FILE,
    environ: Mapping[str, str] | None = None,
) -> dict[str, str]:
    """Return file values overlaid by the full real environment.

    Variables that exist only in the real environment (e.g.
    ``AIRFLOW_DEV_API_URL=https://... make fleet``) are carried
    through, and real-environment values override file values for the
    same key.
    """
    values = parse_env_file(env_file) if env_file is not None else {}
    values.update(dict(os.environ if environ is None else environ))
    return values


def _env_lookup(
    env_values: Mapping[str, str], file_values: Mapping[str, str]
) -> Callable[[str], str]:
    """Return lookup(key) over env-then-file values ("" when unset).

    Real-environment values win over .env-file values; blank counts
    as unset.  Callers needing stripped/None semantics adapt the
    returned string (see ``token_from``).
    """

    def lookup(key: str) -> str:
        for source in (env_values, file_values):
            raw = source.get(key)
            if raw is not None and str(raw).strip():
                return str(raw).strip()
        return ""

    return lookup


def credentials_from(
    env_file: Path | str | None = None,
    environ: Mapping[str, str] | None = None,
    *,
    deployment: str | None = None,
) -> tuple[str, str]:
    """Resolve ``(username, password)`` with real env taking precedence.

    When *deployment* is given, the per-deployment pair
    ``AIRFLOW_<NAME>_USERNAME`` / ``AIRFLOW_<NAME>_PASSWORD`` is used
    only when *both* values are non-empty; otherwise the global
    ``AIRFLOW_ADMIN_USERNAME`` / ``AIRFLOW_ADMIN_PASSWORD`` pair is
    the fallback.  Fields are never mixed across the two pairs (a
    lone ``AIRFLOW_DEV_USERNAME`` is not paired with the global
    password).  Raises :class:`FleetStatusError` naming the missing
    variable(s); values themselves are never included in the message.
    """
    env_values = dict(os.environ if environ is None else environ)
    file_values = parse_env_file(env_file) if env_file is not None else {}
    prefix = f"{_env_prefix(deployment)}_" if deployment else ""

    lookup = _env_lookup(env_values, file_values)

    if prefix:
        deployment_username = lookup(f"{prefix}USERNAME")
        deployment_password = lookup(f"{prefix}PASSWORD")
        if deployment_username and deployment_password:
            return deployment_username, deployment_password

    username = lookup("AIRFLOW_ADMIN_USERNAME")
    password = lookup("AIRFLOW_ADMIN_PASSWORD")
    if username and password:
        return username, password

    missing = []
    if not username:
        missing.append("AIRFLOW_ADMIN_USERNAME")
    if not password:
        missing.append("AIRFLOW_ADMIN_PASSWORD")
    hint = (
        f" (or both {prefix}USERNAME/{prefix}PASSWORD as a pair)"
        if prefix
        else ""
    )
    raise FleetStatusError(
        "missing credential variable(s): " + ", ".join(missing) + hint
        + " (set them in the environment or in .env)"
    )


def token_from(
    env_file: Path | str | None = None,
    environ: Mapping[str, str] | None = None,
    *,
    deployment: str | None = None,
) -> str | None:
    """Return a directly configured bearer token, if any.

    Deployments on OIDC/SSO/managed Airflow servers often issue tokens
    out of band, so no ``/auth/token`` exchange is possible.  A token
    *file* (``AIRFLOW_<NAME>_TOKEN_FILE``, then ``AIRFLOW_API_TOKEN_FILE``)
    wins over a static token: its contents are re-read on every call, so
    when the fetching code refreshes after a 401/403 a rotated file
    yields the new token.  Otherwise the per-deployment
    ``AIRFLOW_<NAME>_TOKEN`` wins, then the global
    ``AIRFLOW_API_TOKEN``.  Real environment variables take precedence
    over the ``.env`` file for the same key, and blank values count as
    unset.  Returns ``None`` when no token is configured.
    """
    env_values = dict(os.environ if environ is None else environ)
    file_values = parse_env_file(env_file) if env_file is not None else {}

    _raw_lookup = _env_lookup(env_values, file_values)

    def lookup(key: str) -> str | None:
        return _raw_lookup(key) or None

    def from_file(key: str) -> str | None:
        path = lookup(key)
        if path is None:
            return None
        try:
            value = Path(path).expanduser().read_text(encoding="utf-8").strip()
        except OSError as exc:
            raise FleetStatusError(
                f"cannot read token file for {key}: {exc.strerror or exc}"
            ) from exc
        if not value:
            raise FleetStatusError(f"token file for {key} is empty: {path}")
        return value

    if deployment:
        file_token = from_file(f"{_env_prefix(deployment)}_TOKEN_FILE")
        if file_token:
            return file_token
    global_file_token = from_file("AIRFLOW_API_TOKEN_FILE")
    if global_file_token:
        return global_file_token
    if deployment:
        deployment_token = lookup(f"{_env_prefix(deployment)}_TOKEN")
        if deployment_token:
            return deployment_token
    return lookup("AIRFLOW_API_TOKEN")


# ---------------------------------------------------------------------------
# Timestamps and ages
# ---------------------------------------------------------------------------
def parse_timestamp(value: Any) -> datetime | None:
    """Parse an ISO-8601 timestamp (``Z`` tolerated); ``None`` if invalid.

    Naive timestamps are assumed to be UTC.  Aware results keep their
    own offset; callers compare through :func:`format_age`, which
    normalises naive ``now`` values the same way.
    """
    if value is None:
        return None
    if isinstance(value, datetime):
        parsed = value
    elif isinstance(value, str):
        text = value.strip()
        if not text:
            return None
        if text.endswith(("Z", "z")):
            text = text[:-1] + "+00:00"
        try:
            parsed = datetime.fromisoformat(text)
        except ValueError:
            return None
    else:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=UTC)
    return parsed


def format_age(
    value: Any,
    now: datetime | str | None = None,
) -> str:
    """Format *value* relative to *now* as ``2m ago`` / ``3h ago`` / ``4d ago``.

    Accepts a datetime, an ISO-8601 string, or ``None`` (rendered as
    ``"none"``).  Invalid timestamps also render as ``"none"`` and a
    future timestamp clamps to ``"0s ago"`` rather than going negative.
    """
    moment = parse_timestamp(value)
    if moment is None:
        return STATE_NONE
    reference = parse_timestamp(now) if now is not None else None
    if reference is None:
        reference = datetime.now(UTC)
    seconds = int((reference - moment).total_seconds())
    if seconds < 0:
        seconds = 0
    if seconds < 60:
        return f"{seconds}s ago"
    minutes = seconds // 60
    if minutes < 60:
        return f"{minutes}m ago"
    hours = minutes // 60
    if hours < 24:
        return f"{hours}h ago"
    return f"{hours // 24}d ago"


# ---------------------------------------------------------------------------
# State normalisation and row building
# ---------------------------------------------------------------------------
def normalize_state(run: Any) -> str:
    """Normalise a latest-run payload (or raw state) to a matrix cell.

    ``None`` / empty means the DAG has no runs (``"none"``).  The
    sentinel string ``"?"`` (unreachable DAG) passes through, as do
    the recognised Airflow states.  ``upstream_failed`` is reported
    as ``"failed"``; anything unrecognised becomes ``"?"``.
    """
    if run is None:
        return STATE_NONE
    if isinstance(run, str):
        raw_state = run
    elif isinstance(run, Mapping):
        raw_state = run.get("state")
        if raw_state is None:
            # A run mapping without a state is treated as no run yet,
            # unless it is the explicit unreachable sentinel handled
            # by callers before reaching this helper.
            return STATE_NONE
    else:
        raw_state = str(run)
    state = str(raw_state).strip().lower()
    if state in ("", STATE_NONE):
        return STATE_NONE
    if state == "upstream_failed":
        return STATE_FAILED
    if state in _KNOWN_STATES:
        return state
    return STATE_UNKNOWN


def normalize_dag_entry(
    dag_id: str,
    is_paused: Any,
    run: Any,
    *,
    now: datetime | str | None = None,
    tags: list[str] | None = None,
) -> dict[str, Any]:
    """Build one JSON-ready DAG entry from a raw dag dict and latest run.

    *run* may be a run mapping, ``None`` (no runs) or ``"?"`` when the
    per-DAG run lookup itself failed — or a ``("?", detail)`` tuple
    carrying a compact error label for that failure.  *tags* are the
    Airflow DAG tag names, included for filtering and grouping.
    """
    tag_names = list(tags or [])
    failed_lookup = run == STATE_UNKNOWN or (
        isinstance(run, tuple) and len(run) == 2 and run[0] == STATE_UNKNOWN
    )
    lookup_error = run[1] if isinstance(run, tuple) and failed_lookup else None
    run_map: Mapping[str, Any] = (
        {}
        if failed_lookup
        else (run if isinstance(run, Mapping) else {})
    )
    stamp = None
    if run_map:
        for key in ("run_after", "start_date", "end_date"):
            value = run_map.get(key)
            if isinstance(value, str) and value.strip():
                stamp = value
                break
    return {
        "dag_id": dag_id,
        "tags": tag_names,
        "is_paused": bool(is_paused) if isinstance(is_paused, bool) else None,
        "state": (
            STATE_UNKNOWN
            if failed_lookup
            else normalize_state(run if run_map else None)
        ),
        "dag_run_id": run_map.get("dag_run_id") if run_map else None,
        "run_after": run_map.get("run_after") if run_map else None,
        "start_date": run_map.get("start_date") if run_map else None,
        "end_date": run_map.get("end_date") if run_map else None,
        "age": format_age(stamp, now) if stamp else None,
        "error": lookup_error,
    }


def build_rows(
    payloads: Any,
    *,
    now: datetime | str | None = None,
) -> list[dict[str, Any]]:
    """Build normalised deployment rows from raw API payloads.

    Each payload is a mapping with keys ``deployment``, ``executor``,
    ``api``, ``dags`` (raw dag dicts with ``dag_id``/``is_paused``),
    ``runs_by_dag`` (dag_id -> run mapping, ``None`` for no runs, or
    ``"?"`` for a failed per-DAG lookup), plus optional ``reachable``
    (default ``True``) and ``error``.  The result is JSON-ready and is
    the shape used by both the human table and ``--json`` output.
    """
    rows: list[dict[str, Any]] = []
    for payload in payloads:
        deployment = str(payload.get("deployment", ""))
        info = DEPLOYMENTS.get(deployment, {})
        executor = payload.get("executor") or info.get("executor", "unknown")
        port = info.get("port")
        api = payload.get("api") or (
            f"http://localhost:{port}" if port is not None else ""
        )
        if api:
            parsed_api = urllib.parse.urlsplit(api)
            if parsed_api.username or parsed_api.password:
                try:
                    api_port = parsed_api.port
                except ValueError:
                    api_port = None
                netloc = parsed_api.hostname or ""
                if api_port:
                    netloc = f"{netloc}:{api_port}"
                api = urllib.parse.urlunsplit(
                    (
                        parsed_api.scheme,
                        netloc,
                        parsed_api.path,
                        parsed_api.query,
                        parsed_api.fragment,
                    )
                )
        reachable = bool(payload.get("reachable", True))
        error = payload.get("error")
        runs_by_dag: Mapping[str, Any] = payload.get("runs_by_dag") or {}

        # Payload dags arrive pre-filtered to mappings by the fetch path
        # (_dag_page + _select_dags), so entries are consumed as-is.
        entries: list[dict[str, Any]] = []
        for dag in payload.get("dags") or []:
            if not isinstance(dag, Mapping):
                continue
            raw_dag_id = dag.get("dag_id")
            if not raw_dag_id:
                continue
            dag_id = str(raw_dag_id)
            tags = dag_tag_names(dag)
            run_value: Any = (
                STATE_UNKNOWN if not reachable else runs_by_dag.get(raw_dag_id)
            )
            entries.append(
                normalize_dag_entry(
                    dag_id,
                    dag.get("is_paused"),
                    run_value,
                    now=now,
                    tags=tags,
                )
            )

        stamps = []
        for entry in entries:
            for key in ("run_after", "start_date", "end_date"):
                value = entry.get(key)
                if isinstance(value, str) and value.strip():
                    stamps.append(parse_timestamp(value))
                    break
        stamps = [stamp for stamp in stamps if stamp is not None]
        last_activity_dt = max(stamps) if stamps else None
        last_activity = (
            last_activity_dt.isoformat().replace("+00:00", "Z")
            if last_activity_dt is not None
            else None
        )
        rows.append(
            {
                "deployment": deployment,
                "executor": str(executor),
                "api": str(api),
                "reachable": reachable,
                "error": str(error) if error else None,
                "dag_count": len(entries),
                "running_count": sum(
                    1 for entry in entries if entry["state"] == STATE_RUNNING
                ),
                "failed_count": sum(
                    1 for entry in entries if entry["state"] == STATE_FAILED
                ),
                "last_activity": last_activity,
                "last_activity_age": (
                    format_age(last_activity_dt, now)
                    if last_activity_dt is not None
                    else None
                ),
                "dags": entries,
            }
        )
    return rows


# ---------------------------------------------------------------------------
# Human rendering
# ---------------------------------------------------------------------------
def _render_table(headers: list[str], rows: list[list[str]]) -> str:
    """Render a plain `` | ``-separated table with padded columns."""
    widths = [len(header) for header in headers]
    for row in rows:
        for index, cell in enumerate(row):
            widths[index] = max(widths[index], len(cell))

    def fmt(cells: list[str]) -> str:
        return " | ".join(
            cell.ljust(widths[index]) for index, cell in enumerate(cells)
        ).rstrip()

    lines = [fmt(headers), "-+-".join("-" * width for width in widths)]
    lines.extend(fmt(row) for row in rows)
    return "\n".join(lines)


def _render_matrix(deployments: list[dict[str, Any]]) -> str:
    """Render the horizontal ``deployment x DAG`` state matrix."""
    dag_ids: list[str] = []
    seen_ids: set[str] = set()
    for deployment in deployments:
        for entry in deployment.get("dags") or []:
            dag_id = entry.get("dag_id")
            if dag_id and str(dag_id) not in seen_ids:
                seen_ids.add(str(dag_id))
                dag_ids.append(str(dag_id))
    headers = ["DEPLOYMENT", *dag_ids]
    table_rows: list[list[str]] = []
    for deployment in deployments:
        by_dag = {
            entry.get("dag_id"): entry.get("state", STATE_UNKNOWN)
            for entry in deployment.get("dags") or []
        }
        reachable = bool(deployment.get("reachable", True))
        cells = [str(deployment.get("deployment", ""))]
        for dag_id in dag_ids:
            if not reachable:
                # The deployment could not be queried at all.
                cells.append(STATE_UNKNOWN)
            else:
                # A reachable server that simply does not run this DAG
                # is not an unknown state.
                cells.append(str(by_dag.get(dag_id, STATE_ABSENT)))
        table_rows.append(cells)
    return _render_table(headers, table_rows)


def _render_dag_list(deployments: list[dict[str, Any]]) -> str:
    """Render the vertical ``DEPLOYMENT | DAG | STATE | AGE`` view."""
    headers = ["DEPLOYMENT", "DAG", "STATE", "AGE"]
    table_rows: list[list[str]] = []
    for deployment in deployments:
        name = str(deployment.get("deployment", ""))
        entries = list(deployment.get("dags") or [])
        if not bool(deployment.get("reachable", True)):
            table_rows.append([name, STATE_ABSENT, STATE_UNKNOWN, STATE_ABSENT])
            continue
        if not entries:
            # Reachable, but every DAG was filtered out.
            table_rows.append([name, STATE_ABSENT, STATE_ABSENT, STATE_ABSENT])
            continue
        for entry in entries:
            table_rows.append(
                [
                    name,
                    str(entry.get("dag_id", "")),
                    str(entry.get("state", STATE_UNKNOWN)),
                    str(entry.get("age") or STATE_ABSENT),
                ]
            )
    return _render_table(headers, table_rows)


def render_human(
    deployments: Any,
    *,
    layout: str = "matrix",
) -> str:
    """Render the summary table plus a per-DAG view.

    ``layout="matrix"`` (default) adds the horizontal DAG matrix;
    ``layout="list"`` adds a vertical ``DEPLOYMENT | DAG | STATE | AGE``
    table that stays readable for fleets with dozens of DAGs.  In both
    layouts an unreachable deployment shows ``"?"``, while a DAG that
    does not exist on a reachable deployment shows ``"-"``.
    """
    if layout not in ("matrix", "list"):
        raise FleetStatusError(
            f"unknown layout {layout!r}: expected 'matrix' or 'list'"
        )
    rows = list(deployments)
    summary_headers = [
        "DEPLOYMENT", "EXECUTOR", "API", "STATUS", "DAGS",
        "RUNNING", "FAILED", "LAST ACTIVITY",
    ]
    summary_rows: list[list[str]] = []
    for deployment in rows:
        # Rows come from build_rows, which sets last_activity_age iff
        # the deployment has any activity.
        last = deployment.get("last_activity_age") or STATE_ABSENT
        reachable = bool(deployment.get("reachable", True))
        summary_rows.append(
            [
                str(deployment.get("deployment", "")),
                str(deployment.get("executor", "")),
                str(deployment.get("api", "")),
                "ok" if reachable else "unreachable",
                str(deployment.get("dag_count", 0)),
                str(deployment.get("running_count", 0)),
                str(deployment.get("failed_count", 0)),
                str(last),
            ]
        )

    summary = _render_table(summary_headers, summary_rows)
    detail = _render_dag_list(rows) if layout == "list" else _render_matrix(rows)
    return summary + "\n\n" + detail


# ---------------------------------------------------------------------------
# HTTP layer (stdlib urllib only; proxies bypassed for loopback APIs)
# ---------------------------------------------------------------------------
_LOOPBACK_HOSTS = {"localhost", "127.0.0.1", "::1"}


def _url_origin(url: str) -> tuple[str, str, int | None]:
    """(scheme, host, port) of a URL, with the scheme's default port filled in."""
    parsed = urllib.parse.urlsplit(url)
    scheme = parsed.scheme.lower()
    port = parsed.port
    if port is None:
        port = {"http": 80, "https": 443}.get(scheme)
    return scheme, (parsed.hostname or "").lower(), port


def _strip_cross_origin_authorization(
    headers: MutableMapping[str, str], old_url: str, new_url: str
) -> None:
    """Remove Authorization from *headers* on a cross-origin redirect.

    An origin is (scheme, host, port) with default ports filled in, so
    an https->http downgrade or a port change on the same host counts
    as cross-origin.  Unparseable origins fail closed (strip).
    """
    try:
        cross_origin = _url_origin(old_url) != _url_origin(new_url)
    except ValueError:
        cross_origin = True
    if not cross_origin:
        return
    for key in [name for name in headers if name.lower() == "authorization"]:
        del headers[key]


class _NoCrossOriginAuthRedirect(urllib.request.HTTPRedirectHandler):
    # urllib's redirect handling copies headers (incl. Authorization) to
    # the new request; never forward credentials across origins (different
    # scheme, host or port — incl. https->http downgrades on the same host).
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        new = super().redirect_request(req, fp, code, msg, headers, newurl)
        if new is not None:
            _strip_cross_origin_authorization(
                new.headers, req.full_url, new.full_url
            )
            _strip_cross_origin_authorization(
                new.unredirected_hdrs, req.full_url, new.full_url
            )
        return new


_LOCAL_OPENER = urllib.request.build_opener(
    urllib.request.ProxyHandler({}), _NoCrossOriginAuthRedirect()
)
_DEFAULT_OPENER = urllib.request.build_opener(_NoCrossOriginAuthRedirect())


def _opener_for_url(url: str):
    """urllib opener for *url*: proxy-free for loopback, env proxies else."""
    host = (urllib.parse.urlsplit(url).hostname or "").lower()
    return _LOCAL_OPENER if host in _LOOPBACK_HOSTS else _DEFAULT_OPENER


# Pooled keep-alive transport for direct GETs only.  The fleet issues
# many GETs to the same origin (pagination + per-DAG run lookups), and
# opening a fresh TCP/TLS connection per request dominates on a cheap
# local API.  Connections are pooled per (scheme, host, port, "direct")
# key; the "direct" marker is part of the key so a pooled connection
# can never be a proxied one.  Origins that urllib would send through
# a proxy (and non-GET requests, incl. the token POST, URLs with
# userinfo and non-http(s) schemes) are never pooled: they fall back
# to the urllib openers above, honouring env proxies and CONNECT
# tunnelling exactly as before.
_POOL_MAX_IDLE_PER_ORIGIN = 16


def _make_http_connection(scheme: str, host: str, port: int, timeout: float):
    """Create one (not yet connected) http.client connection object."""
    if scheme == "https":
        return http.client.HTTPSConnection(
            host,
            port,
            timeout=timeout,
            context=ssl.create_default_context(),
        )
    return http.client.HTTPConnection(host, port, timeout=timeout)


class _BufferedResponse:
    """A fully-read pooled response.

    The pooled transport reads the body before handing this out (and
    has already returned the connection to the pool or discarded it),
    so ``close()`` only releases the in-memory buffer.
    """

    def __init__(
        self,
        body: bytes,
        url: str,
        code: int,
        headers: Any = None,
    ) -> None:
        self._buffer = io.BytesIO(body)
        self._url = url
        self._code = code
        self.headers = headers
        self.msg = headers

    def __enter__(self) -> _BufferedResponse:
        return self

    def __exit__(self, *args: Any) -> bool:
        self.close()
        return False

    def close(self) -> None:
        self._buffer.close()

    def read(self, size: int = -1) -> bytes:
        return self._buffer.read(size)

    def geturl(self) -> str:
        return self._url

    def getcode(self) -> int:
        return self._code

    def info(self) -> Any:
        return self.headers


class _HTTPConnectionPool:
    """Thread-safe pool of idle http.client connections.

    One connection is checked out to at most one thread at a time (no
    pipelining); concurrent workers may hold several connections to
    the same origin.  Connections are discarded on any transport
    error, incomplete body or ``Connection: close`` response.
    """

    def __init__(
        self,
        factory: Callable[..., Any] | None = None,
        max_idle_per_origin: int = _POOL_MAX_IDLE_PER_ORIGIN,
    ) -> None:
        self._factory = factory
        self._max_idle_per_origin = max_idle_per_origin
        self._lock = threading.Lock()
        self._idle: dict[tuple[Any, ...], list[Any]] = {}

    def checkout(
        self, key: tuple[Any, ...], timeout: float
    ) -> tuple[Any, bool]:
        """Return ``(connection, reused)`` for *key*."""
        with self._lock:
            stack = self._idle.get(key)
            conn = stack.pop() if stack else None
        if conn is not None:
            try:
                conn.timeout = timeout
            except Exception:
                pass
            sock = getattr(conn, "sock", None)
            if sock is not None:
                try:
                    sock.settimeout(timeout)
                except Exception:
                    pass
            return conn, True
        scheme, host, port, _mode = key
        # Resolve the default factory via globals at call time so tests
        # can stub ``_make_http_connection``.
        factory = self._factory or _make_http_connection
        return factory(scheme, host, port, timeout), False

    def checkin(self, key: tuple[Any, ...], conn: Any) -> None:
        """Return *conn* to the idle pool, closing it if the pool is full."""
        overflow = False
        with self._lock:
            stack = self._idle.setdefault(key, [])
            if len(stack) >= self._max_idle_per_origin:
                overflow = True
            else:
                stack.append(conn)
        if overflow:
            self.discard(conn)

    @staticmethod
    def discard(conn: Any) -> None:
        try:
            conn.close()
        except Exception:
            pass

    def close_all(self) -> None:
        with self._lock:
            idle = [conn for stack in self._idle.values() for conn in stack]
            self._idle.clear()
        for conn in idle:
            self.discard(conn)


_HTTP_POOL = _HTTPConnectionPool()


def _pool_key_for_url(url: str) -> tuple[Any, ...] | None:
    """Pool key for *url*, or ``None`` when pooling must not be used.

    Loopback hosts are always direct (proxy bypassed, as with
    ``_LOCAL_OPENER``).  Remote hosts are pooled only when urllib
    would not proxy them either; proxied origins return ``None`` and
    the caller falls back to the urllib openers (which handle proxy
    CONNECT tunnelling).  URLs with userinfo, invalid ports and
    non-http(s) schemes also return ``None``.
    """
    try:
        scheme, host, port = _url_origin(url)
    except ValueError:
        return None
    if scheme not in ("http", "https") or not host:
        return None
    parsed = urllib.parse.urlsplit(url)
    if parsed.username or parsed.password:
        return None
    if host not in _LOOPBACK_HOSTS:
        try:
            proxies = urllib.request.getproxies()
            # urllib's ProxyHandler falls back to the "all" proxy
            # (all_proxy) when no scheme-specific proxy is set.
            proxied = bool(
                proxies.get(scheme) or proxies.get("all")
            ) and not (urllib.request.proxy_bypass(host))
        except Exception:
            return None
        if proxied:
            return None
    return (scheme, host, port, "direct")


def _open_pooled_get(
    request: urllib.request.Request,
    timeout: float,
) -> _BufferedResponse:
    """Perform a GET over a pooled direct connection.

    Redirects mirror urllib's ``HTTPRedirectHandler`` for GET
    (301/302/303/307/308, at most 10 redirections / 4 repeats of one
    URL, Authorization stripped cross-origin via the shared helper).
    A hop whose origin is proxied (or otherwise unpoolable) delegates
    the rest of the chain to the urllib opener for that URL.
    Non-2xx final responses raise ``urllib.error.HTTPError`` with the
    fully-read body as ``fp``, exactly as the urllib path surfaces
    them; transport failures raise ``URLError``, as urllib open
    failures do.
    """
    headers: dict[str, str] = {
        str(key): str(value) for key, value in request.headers.items()
    }
    for key, value in getattr(request, "unredirected_hdrs", {}).items():
        headers.setdefault(str(key), str(value))
    current_url = request.full_url
    visited: dict[str, int] = {}
    while True:
        key = _pool_key_for_url(current_url)
        if key is None:
            delegate = urllib.request.Request(
                current_url, headers=headers, method="GET"
            )
            with _opener_for_url(current_url).open(
                delegate, timeout=timeout
            ) as response:
                body = response.read()
                final_url = (
                    response.geturl()
                    if hasattr(response, "geturl")
                    else current_url
                )
                code = (
                    response.getcode()
                    if hasattr(response, "getcode")
                    else 200
                )
            return _BufferedResponse(body, final_url, code or 200)
        parsed = urllib.parse.urlsplit(current_url)
        path = parsed.path or "/"
        if parsed.query:
            path = f"{path}?{parsed.query}"
        retried_stale = False
        while True:
            conn, reused = _HTTP_POOL.checkout(key, timeout)
            try:
                conn.request("GET", path, headers=headers)
                response = conn.getresponse()
                body = response.read()
            except (OSError, http.client.HTTPException) as exc:
                _HTTP_POOL.discard(conn)
                if reused and not retried_stale:
                    # A pooled idle connection the server has since
                    # closed: retry this idempotent GET once on a
                    # fresh connection instead of failing the request.
                    retried_stale = True
                    continue
                raise urllib.error.URLError(exc) from exc
            except Exception:
                _HTTP_POOL.discard(conn)
                raise
            break
        resp_headers = getattr(response, "msg", None)
        if resp_headers is None:
            resp_headers = getattr(response, "headers", None)
        if resp_headers is None:
            resp_headers = {}
        if not isinstance(resp_headers, email.message.Message):
            # HTTPError requires an email Message for headers; copy any
            # mapping-shaped headers (e.g. from stub transports) into one.
            message = email.message.Message()
            items = getattr(resp_headers, "items", None)
            if callable(items):
                for name, value in items():
                    message[str(name)] = str(value)
            resp_headers = message
        connection_tokens = ""
        if resp_headers is not None:
            try:
                connection_tokens = str(
                    resp_headers.get("Connection", "") or ""
                ).lower()
            except Exception:
                connection_tokens = ""
        if getattr(response, "will_close", True) or "close" in (
            token.strip() for token in connection_tokens.split(",")
        ):
            _HTTP_POOL.discard(conn)
        else:
            _HTTP_POOL.checkin(key, conn)
        status = int(getattr(response, "status", 0) or 0)
        reason = str(getattr(response, "reason", "") or "")
        if status in (301, 302, 303, 307, 308) and resp_headers is not None:
            location = resp_headers.get("Location") or resp_headers.get(
                "URI"
            )
            if location:
                new_url = urllib.parse.urljoin(
                    current_url, str(location).replace(" ", "%20")
                )
                handler = urllib.request.HTTPRedirectHandler
                if visited.get(new_url, 0) >= handler.max_repeats or len(
                    visited
                ) >= handler.max_redirections:
                    raise urllib.error.HTTPError(
                        current_url,
                        status,
                        handler().inf_msg + reason,
                        resp_headers,
                        io.BytesIO(body),
                    )
                visited[new_url] = visited.get(new_url, 0) + 1
                _strip_cross_origin_authorization(
                    headers, current_url, new_url
                )
                current_url = new_url
                continue
        if 200 <= status < 300:
            return _BufferedResponse(body, current_url, status, resp_headers)
        raise urllib.error.HTTPError(
            current_url, status, reason, resp_headers, io.BytesIO(body)
        )


def _open_request(
    request: urllib.request.Request,
    timeout: float,
):
    """Open a request, skipping proxy env vars for loopback hosts only.

    Deployments on other servers may sit behind a corporate proxy, so
    remote URLs use urllib's default opener and honour proxy settings.
    Bodyless GETs to direct (unproxied) origins reuse pooled keep-alive
    connections (see ``_open_pooled_get``); everything else — non-GET
    requests including the token POST, proxied origins, userinfo URLs
    and non-http(s) schemes — uses the urllib openers exactly as
    before.
    """
    if request.get_method() == "GET" and not getattr(request, "data", None):
        return _open_pooled_get(request, timeout)
    return _opener_for_url(request.full_url).open(request, timeout=timeout)


# Bounded retries for transient GET failures: 3 attempts, exponential
# backoff with jitter. POSTs (token exchange) are never retried here;
# a 401 mid-fetch is handled by one token refresh in fetch_deployment.
_HTTP_MAX_ATTEMPTS = 3
_HTTP_RETRY_BASE_DELAY = 0.25
_HTTP_RETRYABLE_STATUS = frozenset({429, 502, 503, 504})
# Global bound on in-flight HTTP requests across all nested worker pools
# (deployments x per-DAG lookups): protects large fleets and their APIs
# from unbounded request fan-out.
MAX_HTTP_CONCURRENCY = 16
_HTTP_SEMAPHORE = threading.BoundedSemaphore(MAX_HTTP_CONCURRENCY)


def _retry_delay(attempt: int) -> float:
    delay = _HTTP_RETRY_BASE_DELAY * (2**attempt)
    # Base delay plus uniform jitter in [0, delay]: desynchronises retries
    # after a shared outage without ever sleeping near-zero.
    return delay + random.uniform(0, delay)


def _retry_after_seconds(raw: Any) -> float | None:
    """Retry-After delay in seconds: delta-seconds or HTTP-date, else None."""
    try:
        return float(raw)
    except (TypeError, ValueError):
        pass
    try:
        parsed = email.utils.parsedate_to_datetime(str(raw))
    except (TypeError, ValueError):
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=UTC)
    return (parsed - datetime.now(UTC)).total_seconds()


def _http_json(
    method: str,
    url: str,
    *,
    payload: Mapping[str, Any] | None = None,
    token: str | None = None,
    timeout: float = DEFAULT_TIMEOUT_S,
) -> dict[str, Any]:
    """Perform one JSON HTTP request and return the decoded body.

    GETs retry transient failures (connection errors, timeouts and
    HTTP 429/502/503/504) up to ``_HTTP_MAX_ATTEMPTS`` total attempts
    with exponential backoff and jitter. Other methods and statuses
    (including 401) are not retried here. Bodyless GETs to direct
    (unproxied) origins reuse pooled keep-alive connections; proxied
    origins and non-GET requests use one-shot urllib opens.
    """
    data = None
    headers = {"Accept": "application/json"}
    if payload is not None:
        data = json.dumps(payload).encode("utf-8")
        headers["Content-Type"] = "application/json"
    if token:
        headers["Authorization"] = f"Bearer {token}"
    request = urllib.request.Request(url, data=data, headers=headers, method=method)
    attempts = _HTTP_MAX_ATTEMPTS if method.upper() == "GET" else 1
    body = ""
    for attempt in range(attempts):
        try:
            _HTTP_SEMAPHORE.acquire()
            try:
                with _open_request(request, timeout) as response:
                    body = response.read().decode("utf-8")
            finally:
                _HTTP_SEMAPHORE.release()
            break
        except urllib.error.HTTPError as exc:
            if exc.code not in _HTTP_RETRYABLE_STATUS or attempt == attempts - 1:
                raise
            delay = _retry_delay(attempt)
            if exc.code in (429, 503):
                # Retry-After (delta-seconds or HTTP-date), capped at 30s.
                seconds = _retry_after_seconds(exc.headers.get("Retry-After"))
                if seconds is not None:
                    delay = max(delay, min(max(0.0, seconds), 30.0))
            time.sleep(delay)
            continue
        except (
            urllib.error.URLError,
            http.client.HTTPException,
            TimeoutError,
            ConnectionError,
        ):
            if attempt == attempts - 1:
                raise
        time.sleep(_retry_delay(attempt))
    decoded = json.loads(body) if body.strip() else {}
    if not isinstance(decoded, dict):
        raise FleetStatusError("unexpected non-object JSON response")
    return decoded


def _request_token(
    base_url: str,
    username: str,
    password: str,
    timeout: float,
) -> str:
    """POST credentials to ``/auth/token`` and return the access token."""
    body = _http_json(
        "POST",
        f"{base_url}/auth/token",
        payload={"username": username, "password": password},
        timeout=timeout,
    )
    token = body.get("access_token")
    if not token:
        raise FleetStatusError("auth response did not contain an access_token")
    return str(token)


def _safe_error(
    exc: BaseException,
    *,
    secrets: tuple[str | None, ...] = (),
) -> str:
    """One-line error text with every known secret redacted.

    Longer values are replaced first so a secret that contains another
    cannot leave a fragment behind.
    """
    message = f"{type(exc).__name__}: {exc}"
    variants = set()
    for value in secrets:
        if not value:
            continue
        variants.add(value)
        # Servers may echo credentials URL-encoded; redact those forms too.
        variants.add(urllib.parse.quote(value, safe=""))
        variants.add(urllib.parse.quote_plus(value, safe=""))
    redactions = sorted(variants, key=len, reverse=True)
    for value in redactions:
        message = message.replace(value, "***")
    return " ".join(message.split())[:300]


def _dag_page(body: Mapping[str, Any]) -> tuple[list[Mapping[str, Any]], int]:
    """One /dags page: (mapping entries capped at page size, raw count)."""
    raw = body.get("dags") or []
    batch = [dag for dag in raw if isinstance(dag, Mapping)][:DAG_PAGE_SIZE]
    return batch, len(raw)


def fetch_all_dags(
    get_json: Callable[..., Mapping[str, Any]],
    base_url: str,
    token: str | None,
    timeout: float,
) -> list[Mapping[str, Any]]:
    """Return every DAG via ``/api/v2/dags``, following pagination.

    The API returns at most 100 entries per page, so stopping after the
    first response would silently hide DAGs on any real fleet.  When the
    first page reports ``total_entries``, the remaining pages are fetched
    in parallel (the global HTTP semaphore bounds in-flight requests);
    otherwise pages are followed sequentially until a short page arrives.
    The 10,000-DAG safety cap stops a server that ignores ``offset``.
    """

    def _page(offset: int) -> tuple[list[Mapping[str, Any]], int]:
        body = get_json(
            f"{base_url}/api/v2/dags?limit={DAG_PAGE_SIZE}&offset={offset}",
            token,
            timeout,
        )
        return _dag_page(body)

    first_body = get_json(
        f"{base_url}/api/v2/dags?limit={DAG_PAGE_SIZE}&offset=0", token, timeout
    )
    first, raw_first_len = _dag_page(first_body)
    dags: list[Mapping[str, Any]] = list(first)
    total = None
    raw_total = first_body.get("total_entries")
    if raw_total is not None:
        try:
            total = int(raw_total)
        except (TypeError, ValueError, OverflowError):
            total = None
    if raw_first_len < DAG_PAGE_SIZE and (total is None or total <= len(first)):
        return dags[:MAX_DAGS]
    if total is None or raw_first_len < DAG_PAGE_SIZE:
        offset = min(raw_first_len, DAG_PAGE_SIZE)
        while offset < MAX_DAGS:
            batch, raw_len = _page(offset)
            dags.extend(batch)
            offset += min(raw_len, DAG_PAGE_SIZE)
            if raw_len < DAG_PAGE_SIZE:
                break
        return dags[:MAX_DAGS]
    offsets = list(range(DAG_PAGE_SIZE, min(total, MAX_DAGS), DAG_PAGE_SIZE))
    if offsets:
        pool = ThreadPoolExecutor(max_workers=MAX_WORKERS)
        futures: dict[int, Any] = {}
        try:
            for offset in offsets:
                futures[offset] = pool.submit(_page, offset)
            for offset in offsets:
                batch, _raw_len = futures[offset].result()
                dags.extend(batch)
        except BaseException:
            # Already-known failure: don't start queued pages.
            for future in futures.values():
                future.cancel()
            raise
        finally:
            pool.shutdown(wait=False, cancel_futures=True)
    return dags[:MAX_DAGS]
def _select_dags(
    raw_dags: list[Mapping[str, Any]],
    include_tags: list[str] | tuple[str, ...],
    exclude_dags: list[str] | tuple[str, ...],
) -> list[tuple[str, Mapping[str, Any]]]:
    """Filter DAGs *before* any per-DAG run lookup is issued."""
    # Exact exclude patterns (no glob metacharacters) become a set lookup;
    # glob patterns keep fnmatchcase semantics.
    exact_excludes = {p for p in exclude_dags if not any(c in p for c in "*?[")}
    globs = [p for p in exclude_dags if any(c in p for c in "*?[")]
    lowered_include = {tag.lower() for tag in include_tags}
    selected: list[tuple[str, Mapping[str, Any]]] = []
    for dag in raw_dags:
        if not isinstance(dag, Mapping):
            continue
        dag_id = dag.get("dag_id")
        if not dag_id:
            continue
        dag_id = str(dag_id)
        if dag_id in exact_excludes:
            continue
        if any(fnmatch.fnmatchcase(dag_id, pat) for pat in globs):
            continue
        if lowered_include:
            lowered = {tag.lower() for tag in dag_tag_names(dag)}
            if not (lowered_include & lowered):
                continue
        selected.append((dag_id, dag))
    return selected


def _dag_error_detail(exc: Exception) -> str:
    """Compact, secret-free label for a per-DAG lookup failure.

    Type/status only — exception messages may embed URLs or server
    text, and per-DAG details end up in JSON output rows.
    """
    if isinstance(exc, urllib.error.HTTPError):
        return f"HTTPError {exc.code}"
    reason = getattr(exc, "reason", None)
    if reason is not None:
        return f"{type(exc).__name__}: {type(reason).__name__}"
    return type(exc).__name__


def _fetch_latest_runs(
    get_json: Callable[..., Mapping[str, Any]],
    base_url: str,
    token: str | None,
    timeout: float,
    selected: list[tuple[str, Mapping[str, Any]]],
) -> dict[str, Any]:
    """Fetch each selected DAG's latest run concurrently (8 workers).

    Results are collected in DAG order so the matrix stays
    deterministic.  A per-DAG failure marks only that DAG ``"?"``.
    """
    runs_by_dag: dict[str, Any] = {}
    if not selected:
        return runs_by_dag

    def latest(dag_id: str) -> tuple[str, Any]:
        quoted = urllib.parse.quote(dag_id, safe="")
        url = (
            f"{base_url}/api/v2/dags/{quoted}/dagRuns"
            "?limit=1&order_by=-run_after"
        )
        try:
            body = get_json(url, token, timeout)
            runs = body.get("dag_runs") or []
            return dag_id, (runs[0] if runs else None)
        except Exception as exc:
            return dag_id, (STATE_UNKNOWN, _dag_error_detail(exc))

    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as pool:
        futures = [pool.submit(latest, dag_id) for dag_id, _ in selected]
        for future in futures:
            dag_id, run = future.result()
            runs_by_dag[dag_id] = run
    return runs_by_dag


class _RefreshingGetJson:
    """GET callable that refreshes the bearer token once on 401/403.

    Wraps the injectable ``get_json(url, token, timeout)`` seam: the
    token argument callers pass is ignored in favour of the current
    token, refreshed exactly once (lock-guarded, shared by concurrent
    lookups) when a request is rejected with 401/403.  ``seen_tokens``
    accumulates every token used, for error redaction.
    """

    def __init__(self, get_json, acquire):
        self._get_json = get_json
        self._acquire = acquire
        self._lock = threading.Lock()
        self.current_token = acquire()
        self.seen_tokens = [self.current_token] if self.current_token else []

    def __call__(self, url, _ignored_token, timeout):
        attempted = self.current_token
        try:
            return self._get_json(url, attempted, timeout)
        except urllib.error.HTTPError as exc:
            # Airflow answers 401 with no/invalid credentials and 403
            # for a presented-but-rejected (e.g. expired) bearer token;
            # both mean "refresh once and retry" here.
            if exc.code not in (401, 403):
                raise
            with self._lock:
                if self.current_token == attempted:
                    refreshed = self._acquire()
                    if refreshed == attempted:
                        raise  # refreshed token unchanged: retrying cannot help
                    self.current_token = refreshed
                    self.seen_tokens.append(refreshed)
                else:
                    refreshed = self.current_token
            return self._get_json(url, refreshed, timeout)


def fetch_deployment(
    deployment: str,
    *,
    timeout: float = DEFAULT_TIMEOUT_S,
    token_provider: Callable[..., str],
    http_get_json: Callable[..., Mapping[str, Any]] | None = None,
    environ: Mapping[str, str] | None = None,
    now: datetime | str | None = None,
    include_tags: list[str] | tuple[str, ...] = (),
    exclude_dags: list[str] | tuple[str, ...] = (),
) -> dict[str, Any]:
    """Fetch one deployment and return its normalised row.

    ``token_provider`` is called as
    ``token_provider(deployment, base_url, timeout)`` and must return
    an access token.  ``http_get_json(url, token, timeout)`` performs
    authenticated GETs and is injectable so tests
    never touch the network.  ``include_tags`` and ``exclude_dags``
    filter DAGs before their run lookups are requested.  Any failure at
    the deployment level yields a ``reachable=False`` row (per-DAG run
    failures only mark that DAG ``"?"``); the token and password are
    never included in the result.
    """
    info = deployment_info(deployment, environ)
    get_json = http_get_json or (
        lambda url, token, timeout_: _http_json(
            "GET", url, token=token, timeout=timeout_
        )
    )
    token: str | None = None
    seen_tokens: list[str | None] = []
    base_url = ""
    try:
        base_url = deployment_api_url(deployment, environ)

        def acquire_token() -> str:
            # A provider's exception text may embed its own secrets
            # (its password/token), which this module cannot know to
            # redact — so never echo it into the row error. Our own
            # FleetStatusError messages carry var names/paths only.
            try:
                return token_provider(deployment, base_url, timeout)
            except FleetStatusError:
                raise
            except urllib.error.HTTPError as exc:
                raise FleetStatusError(
                    f"credential lookup failed with HTTP {exc.code}"
                ) from None
            except Exception as exc:
                raise FleetStatusError(
                    f"credential lookup failed ({type(exc).__name__})"
                ) from None

        # One-shot 401 recovery: if the token expires mid-fetch (long
        # pagination, slow server), the refreshing adapter refreshes it
        # once under lock and retries that request. Concurrent lookups
        # share the refreshed token; a second 401 propagates and marks
        # the deployment unreachable.
        refreshing_get_json = _RefreshingGetJson(get_json, acquire_token)
        token = refreshing_get_json.current_token
        seen_tokens = refreshing_get_json.seen_tokens

        raw_dags = fetch_all_dags(refreshing_get_json, base_url, token, timeout)
        selected = _select_dags(raw_dags, include_tags, exclude_dags)
        runs_by_dag = _fetch_latest_runs(
            refreshing_get_json, base_url, token, timeout, selected
        )

        payload = {
            "deployment": deployment,
            "executor": info["executor"],
            "api": base_url,
            "dags": [dag for _, dag in selected],
            "runs_by_dag": runs_by_dag,
            "reachable": True,
            "error": None,
        }
        return build_rows(
            [payload],
            now=now,
        )[0]
    except Exception as exc:  # deployment unreachable: report, don't raise
        # Also redact secrets configured via the environment even when the
        # failing path never surfaced them here (e.g. inside the token
        # provider): token/password variable values for this deployment.
        env_map = os.environ if environ is None else environ
        file_map = parse_env_file(DEFAULT_ENV_FILE)
        prefix = _env_prefix(deployment)
        configured_secrets = tuple(
            (env_map.get(key) or file_map.get(key) or "").strip() or None
            for key in (
                f"{prefix}_TOKEN",
                "AIRFLOW_API_TOKEN",
                f"{prefix}_PASSWORD",
                "AIRFLOW_ADMIN_PASSWORD",
            )
        )
        payload = {
            "deployment": deployment,
            "executor": info["executor"],
            "api": base_url,
            "dags": [],
            "runs_by_dag": {},
            "reachable": False,
            "error": _safe_error(
                exc, secrets=(*seen_tokens, *configured_secrets)
            ),
        }
        return build_rows(
            [payload],
            now=now,
        )[0]


def fetch_deployments(
    names: list[str],
    **kwargs: Any,
) -> list[dict[str, Any]]:
    """Fetch several deployments concurrently, preserving *names* order.

    ``fetch_deployment`` already reports deployment failures as rows
    instead of raising, so a slow or dead server does not block the
    others.  ``ThreadPoolExecutor.map`` yields results in submission
    order, which keeps the summary and matrix deterministic.
    """
    if not names:
        return []
    workers = min(MAX_WORKERS, len(names))
    with ThreadPoolExecutor(max_workers=workers) as pool:
        return list(
            pool.map(functools.partial(fetch_deployment, **kwargs), names)
        )


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------
def _positive_timeout(text: str) -> float:
    value = float(text)
    if value <= 0:
        raise argparse.ArgumentTypeError("--timeout must be greater than 0")
    return value


def _selection_arg(text: str) -> str:
    """Positional selection: 'all' or any well-formed deployment name.

    Membership in the currently configured fleet is deliberately not
    required: `make fleet ENV=team-b` must keep working after a user
    exports a different AIRFLOW_FLEET_DEPLOYMENTS for their own fleet.
    An unconfigured name fails later with a clear missing-URL error.
    """
    name = str(text).strip().lower()
    if name == "all" or _DEPLOYMENT_NAME_RE.match(name):
        return name
    raise argparse.ArgumentTypeError(
        f"invalid deployment name {text!r}: use 'all' or a name matching "
        "^[a-z0-9][a-z0-9_-]*$"
    )


def build_parser(
    deployments: list[str] | tuple[str, ...] | None = None,
    environ: Mapping[str, str] | None = None,
) -> argparse.ArgumentParser:
    if isinstance(deployments, (str, Mapping)):
        raise FleetStatusError(
            "deployments must be a list of deployment names or None "
            "(use environ=... for AIRFLOW_FLEET_DEPLOYMENTS)"
        )
    # Resolved (and thereby validated) for its error behaviour; the
    # positional selection itself accepts any well-formed name.
    resolved = (
        fleet_deployments(environ)
        if deployments is None
        else _validated_deployment_names(deployments)
    )
    _ = resolved
    parser = argparse.ArgumentParser(
        prog="fleet_status.py",
        description=(
            "Read-only fleet view of the configured Airflow deployments "
            "and the latest DagRun state of every DAG."
        ),
    )
    parser.add_argument(
        "selection",
        nargs="?",
        default="all",
        type=_selection_arg,
        metavar="selection",
        help=(
            "deployment to query (default: all configured, or the built-in "
            "team-a/team-b/team-c when unconfigured; any well-formed name "
            "is accepted)"
        ),
    )
    parser.add_argument(
        "--json",
        dest="json_output",
        action="store_true",
        help="emit machine-readable JSON instead of the human tables",
    )
    parser.add_argument(
        "--timeout",
        type=_positive_timeout,
        default=DEFAULT_TIMEOUT_S,
        metavar="SECONDS",
        help="per-request HTTP timeout in seconds (default: 5)",
    )
    parser.add_argument(
        "--tag",
        action="append",
        default=[],
        metavar="TAG",
        help=(
            "only show DAGs with this Airflow tag; repeatable, matches any "
            "(also AIRFLOW_FLEET_TAGS). Deployments with no matching DAG "
            "are hidden."
        ),
    )
    parser.add_argument(
        "--exclude-dag",
        action="append",
        default=[],
        metavar="DAG",
        help=(
            "hide a DAG id or glob such as 'scratch_*'; repeatable "
            "(also AIRFLOW_FLEET_EXCLUDE_DAGS). Deployments with no "
            "remaining DAG are hidden."
        ),
    )
    parser.add_argument(
        "--layout",
        choices=("matrix", "list"),
        default="matrix",
        help=(
            "per-DAG view: 'matrix' (horizontal, default) or 'list' "
            "(vertical DEPLOYMENT/DAG/STATE/AGE table for large fleets)"
        ),
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    try:
        env_values = runtime_env(DEFAULT_ENV_FILE)
        deployments = fleet_deployments(env_values)
        args = build_parser(deployments=deployments).parse_args(argv)
        # AIRFLOW_FLEET_TAGS keeps only DAGs carrying at least one listed
        # tag (case-insensitive); AIRFLOW_FLEET_EXCLUDE_DAGS hides DAGs by
        # exact id or shell-style pattern. Both comma-separated, optional.
        env_tags = [
            tag.lower() for tag in _csv_values(env_values.get("AIRFLOW_FLEET_TAGS"))
        ]
        env_exclude = _csv_values(env_values.get("AIRFLOW_FLEET_EXCLUDE_DAGS"))
        include_tags = env_tags + [
            tag.strip().lower() for tag in args.tag if tag.strip()
        ]
        exclude_dags = env_exclude + [
            dag.strip() for dag in args.exclude_dag if dag.strip()
        ]
        now = datetime.now(UTC)

        def token_provider(
            deployment: str, base_url: str, timeout: float
        ) -> str:
            # A bearer token (OIDC/SSO/managed servers) skips the
            # username/password exchange entirely.
            token = token_from(None, env_values, deployment=deployment)
            if token:
                return token
            username, password = credentials_from(
                None, env_values, deployment=deployment
            )
            return _request_token(base_url, username, password, timeout)

        rows = fetch_deployments(
            deployments if args.selection == "all" else [args.selection],
            timeout=args.timeout,
            token_provider=token_provider,
            environ=env_values,
            now=now,
            include_tags=include_tags,
            exclude_dags=exclude_dags,
        )

        if include_tags or exclude_dags:
            # Hide reachable deployments with no DAGs left after filtering,
            # but never hide a failure: unreachable deployments stay visible.
            rows = [row for row in rows if not row["reachable"] or row["dags"]]
            if not rows and not args.json_output:
                print("No DAGs matched the filter.", file=sys.stderr)
                return 0

        if args.json_output:
            envelope = {
                "generated_at": now.isoformat().replace("+00:00", "Z"),
                "deployments": rows,
            }
            print(json.dumps(envelope, indent=2))
        else:
            print(
                render_human(rows, layout=args.layout)
            )

        unreachable = [row for row in rows if not row["reachable"]]
        for row in unreachable:
            print(
                f"error: deployment '{row['deployment']}' unreachable: "
                f"{row.get('error') or 'unknown error'}",
                file=sys.stderr,
            )
        return 1 if unreachable else 0
    except FleetStatusError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
