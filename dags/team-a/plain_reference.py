"""Team A's plain reference DAG with no observability wiring.

Every other DAG in this repository initialises OTLP providers, opens spans,
records metrics and batches exports.  This DAG deliberately does none of that:
it imports only the Airflow SDK and the standard library, so it acts as a
baseline for comparing a plain Airflow run with the instrumented pipelines.

Trigger it manually:

    airflow dags trigger plain_reference
"""

from __future__ import annotations

import logging
from datetime import UTC, datetime, timedelta

from airflow.sdk import dag, task

log = logging.getLogger(__name__)


@dag(
    dag_id="plain_reference",
    description="Plain TaskFlow DAG with no telemetry; baseline for comparison.",
    schedule=None,
    start_date=datetime(2026, 1, 1, tzinfo=UTC),
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "team-a",
        "retries": 1,
        "retry_delay": timedelta(seconds=15),
    },
    tags=["team-a", "baseline", "reference"],
)
def plain_reference():
    """Run two ordinary tasks without any telemetry code."""

    @task
    def build_reference() -> dict:
        """Return a small deterministic payload."""
        payload = {
            "status": "ok",
            "source": "plain_reference",
            "built_at": datetime.now(UTC).isoformat(),
        }
        log.info("plain_reference built payload: %s", payload)
        return payload

    @task
    def summarise_reference(payload: dict) -> dict:
        """Summarise the payload using only standard Python."""
        summary = {
            "source": payload["source"],
            "status": payload["status"],
            "fields": sorted(payload),
        }
        log.info("plain_reference summary: %s", summary)
        return summary

    summarise_reference(build_reference())


plain_reference()
