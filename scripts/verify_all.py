#!/usr/bin/env python3
"""Pure helpers for ``scripts/verify-all.sh``, kept out of the bash heredocs
so they can be unit-tested (see ``tests/test_verify_all.py``).

Modes (JSON in on stdin, result/exit code out):

* ``runs-state <run_id>``      print the state of exactly that run (exit 3 if absent)
* ``health``                   exit 0 iff every health component is ``healthy``
* ``maple-services <name>``    exit 0 iff a service with exactly that name exists
* ``maple-pick <dag> <run_id> [...]``
    Print ``traceId<TAB>matched-count`` for the newest
    span whose dag_id *and* run_id match exactly, requiring every expected
    DAG/run pair.  Exit 3 when anything is missing.
* ``teams <path>``             Print the teams.yaml registry as TSV rows
    (team, port, service, dags, trace_dags, flower_port) for the bash driver.  This is
    the single parser the verifier uses; `scripts/fleet_status.py` carries
    its own copy for standalone use, kept honest by a cross-check test.

Exit codes: 0 = matched/ok, 2 = usage error, 3 = not (yet) matched or
unparseable input.  The bash driver polls on non-zero, so 3 doubles as
"not ready yet".

Identity rules for Maple spans (verified against Maple + Airflow 3.4.1):
``maple traces --span-name dag_run.`` returns individual spans carrying
``airflow.dag_id`` and ``airflow.dag_run.run_id`` attributes, and Airflow
names its root span ``dag_run.<dag_id>``.  Matching is exact equality on
those values only -- never substring -- so ``platform_smoke`` does not
match ``platform_smoke_v2``, a span that merely mentions the dag id in an
unrelated attribute, or a run of the right DAG with the wrong run_id.
A span without the run_id attribute never satisfies a specific run_id:
the root-span summaries Maple returns without ``--span-name`` (empty
attributes) therefore cannot pass, on purpose.
"""

from __future__ import annotations

import json
import re
import sys
from collections.abc import Iterable
from typing import Any

DAG_ID_ATTR = "airflow.dag_id"
RUN_ID_ATTR = "airflow.dag_run.run_id"
DAG_RUN_SPAN_PREFIX = "dag_run."
# Components that must be present *and* healthy.  Any other component the
# endpoint reports must also be healthy to pass.
REQUIRED_HEALTH_COMPONENTS = frozenset({"metadatabase", "scheduler"})

EXIT_USAGE = 2
EXIT_NOT_READY = 3


class InputError(ValueError):
    """Stdin did not contain the expected JSON shape."""


def _load_json(text: str) -> Any:
    """Decode the first JSON array/object in *text*.

    Airflow and Maple can emit log/warning lines on stdout, so scan for the
    first ``[``/``{`` that actually starts a decodable value instead of
    trusting the first byte.
    """
    decoder = json.JSONDecoder()
    candidates = 0
    for index, char in enumerate(text):
        if char not in "[{":
            continue
        candidates += 1
        if candidates > 32:
            break
        try:
            value, _ = decoder.raw_decode(text, index)
        except json.JSONDecodeError:
            continue
        if isinstance(value, (list, dict)):
            return value
    raise InputError("no JSON in input: " + text[:300].replace("\n", " "))


# --- Airflow DagRun helpers --------------------------------------------------


def parse_runs(text: str) -> list[dict]:
    """Parse `airflow dags list-runs -o json` output into run dicts."""
    value = _load_json(text)
    if not isinstance(value, list):
        raise InputError("expected a JSON array of runs")
    return [run for run in value if isinstance(run, dict)]


def find_run_state(runs: list[dict], wanted: str) -> str | None:
    """State of exactly *wanted* (no prefix/substring matching), else None."""
    for run in runs:
        if run.get("run_id") == wanted:
            return str(run.get("state", "")) or None
    return None


# --- Airflow health ----------------------------------------------------------


def health_ok(payload: Any) -> bool:
    """True iff every reported component is exactly ``healthy``.

    The /monitor/health body looks like
    ``{"scheduler": {"status": "healthy", ...}, ...}`` with no top-level
    status, and the HTTP layer can answer while a component is down, so the
    per-component status is what must be checked.
    """
    if not isinstance(payload, dict) or not payload:
        return False
    if not REQUIRED_HEALTH_COMPONENTS.issubset(payload):
        return False
    for component in payload.values():
        if not isinstance(component, dict):
            return False
        if component.get("status") != "healthy":
            return False
    return True


# --- Maple helpers -----------------------------------------------------------


def has_service(services: Any, wanted: str) -> bool:
    if not isinstance(services, list):
        return False
    return any(
        isinstance(service, dict) and service.get("name") == wanted
        for service in services
    )


def _span_attributes(span: Any) -> dict:
    if isinstance(span, dict):
        attributes = span.get("attributes")
        if isinstance(attributes, dict):
            return attributes
    return {}


def span_dag_id(span: Any) -> str | None:
    """Exact dag identity of a span: attribute value, else ``dag_run.<dag>`` name."""
    if not isinstance(span, dict):
        return None
    dag_id = _span_attributes(span).get(DAG_ID_ATTR)
    if dag_id:
        return str(dag_id)
    name = span.get("spanName")
    if isinstance(name, str) and name.startswith(DAG_RUN_SPAN_PREFIX):
        return name[len(DAG_RUN_SPAN_PREFIX) :] or None
    return None


def span_run_id(span: Any) -> str | None:
    run_id = _span_attributes(span).get(RUN_ID_ATTR)
    return str(run_id) if run_id else None


def pick_traces(payload: Any, expected: dict) -> tuple | None:
    """Return ``(newest matched span, matched count)`` or None.

    *expected* maps dag_id -> run_id.  Every pair must have at least one
    span matching both values exactly; spans for other DAGs/runs, spans
    that only mention the dag id, and spans without the run_id attribute
    are ignored.
    """
    spans = payload.get("spans") if isinstance(payload, dict) else None
    if not isinstance(spans, list) or not spans or not expected:
        return None
    matched: list = []
    found: set = set()
    for span in spans:
        dag_id = span_dag_id(span)
        if dag_id is None or dag_id not in expected:
            continue
        if span_run_id(span) != expected[dag_id]:
            continue
        if span.get("spanName") != f"{DAG_RUN_SPAN_PREFIX}{dag_id}" or not span.get("traceId"):
            continue
        matched.append(span)
        found.add(dag_id)
    if not set(expected).issubset(found):
        return None
    matched.sort(key=lambda span: str(span.get("timestamp") or ""), reverse=True)
    return matched[0], len(matched)


# --- CLI ---------------------------------------------------------------------


def parse_teams_registry(lines: Iterable[str]) -> dict[str, dict[str, Any]]:
    """Parse the ``deployments/teams.yaml`` subset (see that file).

    Returns ``{team: {...}}`` in file order.  This is the parser the bash
    verifier uses; `scripts/fleet_status.py` has its own copy (standalone
    script) and a test asserts both agree on the committed registry.
    """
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


def main(argv=None) -> int:
    args = list(sys.argv[1:] if argv is None else argv)
    if not args:
        print("Expected runs-state, health, maple-services, maple-pick or teams", file=sys.stderr)
        return EXIT_USAGE
    mode, rest = args[0], args[1:]
    try:
        if mode == "teams":
            if len(rest) != 1:
                return EXIT_USAGE
            try:
                with open(rest[0], encoding="utf-8") as handle:
                    lines = handle.read().splitlines()
            except OSError as exc:
                print(f"cannot read teams registry: {exc}", file=sys.stderr)
                return EXIT_USAGE
            # One TSV row per team: name, port, service, dags, trace_dags,
            # flower_port (consumed by verify-all.sh / airflow-up.sh).
            rows = []
            for name, info in parse_teams_registry(lines).items():
                rows.append(
                    "\t".join(
                        [
                            name,
                            str(info.get("port", "")),
                            str(info.get("service", "")),
                            " ".join(info.get("dags", [])),
                            " ".join(info.get("trace_dags", [])),
                            str(info.get("flower_port", "")),
                        ]
                    )
                )
            sys.stdout.write("\n".join(rows) + ("\n" if rows else ""))
            return 0

        if mode == "runs-state":
            if len(rest) != 1:
                return EXIT_USAGE
            state = find_run_state(parse_runs(sys.stdin.read()), rest[0])
            if state is None:
                return EXIT_NOT_READY
            print(state)
            return 0

        if mode == "health":
            if rest:
                return EXIT_USAGE
            return 0 if health_ok(_load_json(sys.stdin.read())) else EXIT_NOT_READY

        if mode == "maple-services":
            if len(rest) != 1:
                return EXIT_USAGE
            found = has_service(_load_json(sys.stdin.read()), rest[0])
            return 0 if found else EXIT_NOT_READY

        if mode == "maple-pick":
            if not rest or len(rest) % 2:
                return EXIT_USAGE
            expected = dict(zip(rest[0::2], rest[1::2], strict=True))
            picked = pick_traces(_load_json(sys.stdin.read()), expected)
            if picked is None:
                return EXIT_NOT_READY
            chosen, count = picked
            print(
                "\t".join(
                    [
                        str(chosen.get("traceId", "")),
                        str(count),
                    ]
                )
            )
            return 0

        print(f"unknown mode: {mode}", file=sys.stderr)
        return EXIT_USAGE
    except InputError as exc:
        print(str(exc), file=sys.stderr)
        return EXIT_NOT_READY


if __name__ == "__main__":
    sys.exit(main())
