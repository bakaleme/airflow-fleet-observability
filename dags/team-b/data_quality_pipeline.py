"""Team B's data quality checks for a synthetic events table.

All checks pass by default so every scheduled run stays green.  Failures would
be surfaced in the task return values and the report rather than by raising.

Each check runs inside ``task_span``, which opens its own ``dq.check.*`` span,
records failures and the check duration.  OTLP batches export on their
interval and flush at process exit; every check emits one ``dq.checks.run``
count plus a ``dq.check.duration`` sample, so Maple can chart per-check
outcomes without high-cardinality labels.
"""

from __future__ import annotations

import logging
import time
from datetime import UTC, datetime, timedelta

from airflow.sdk import dag, task
from airflow.sdk.observability import trace
from common.observability import task_span
from opentelemetry import metrics

log = logging.getLogger(__name__)

tracer = trace.get_tracer("airflow.dags.data_quality_pipeline")
meter = metrics.get_meter("airflow.dags.data_quality_pipeline")

dq_checks_run_counter = meter.create_counter(
    "dq.checks.run", unit="{check}", description="Quality checks executed, by type and outcome."
)
dq_check_duration_histogram = meter.create_histogram(
    "dq.check.duration", unit="ms", description="Wall-clock duration of one quality check."
)


@dag(
    dag_id="data_quality_pipeline",
    description="Freshness, schema and volume checks with a consolidated report.",
    schedule="@daily",
    start_date=datetime(2026, 1, 1, tzinfo=UTC),
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "team-b",
        "retries": 1,
        "retry_delay": timedelta(seconds=30),
    },
    tags=["maple", "team-b", "data-quality", "demo"],
)
def data_quality_pipeline():
    """Run independent quality checks, then build one report."""

    @task
    def check_freshness() -> dict:
        """Verify the newest event is inside the freshness SLA."""
        with task_span(
            "dq.check.freshness",
            tracer=tracer,
            duration_histogram=dq_check_duration_histogram,
            duration_labels={"check_type": "freshness"},
        ) as span:
            now = datetime.now(UTC)
            latest_event = now - timedelta(minutes=45)
            max_age_minutes = 120
            age_minutes = round((now - latest_event).total_seconds() / 60, 1)
            result = {
                "check": "freshness",
                "latest_event_at": latest_event.isoformat(),
                "age_minutes": age_minutes,
                "max_age_minutes": max_age_minutes,
                "status": "pass" if age_minutes <= max_age_minutes else "fail",
            }

            time.sleep(0.1)
            span.set_attribute("dq.check.type", "freshness")
            span.set_attribute("dq.check.outcome", result["status"])
            span.set_attribute("dq.freshness.age_minutes", age_minutes)
            log.info("Freshness check: %s", result)
            dq_checks_run_counter.add(
                1,
                {
                    "check_type": "freshness",
                    "outcome": result["status"],
                },
            )
            return result

    @task
    def check_schema() -> dict:
        """Compare observed columns with the expected contract."""
        with task_span(
            "dq.check.schema",
            tracer=tracer,
            duration_histogram=dq_check_duration_histogram,
            duration_labels={"check_type": "schema"},
        ) as span:
            expected = ["event_id", "event_type", "user_id", "payload", "occurred_at"]
            observed = [
                "event_id",
                "event_type",
                "user_id",
                "payload",
                "occurred_at",
                "ingested_at",
            ]
            missing = sorted(set(expected) - set(observed))
            unexpected = sorted(set(observed) - set(expected))
            result = {
                "check": "schema",
                "expected_columns": expected,
                "observed_columns": observed,
                "missing_columns": missing,
                "unexpected_columns": unexpected,
                "status": "pass" if not missing else "fail",
            }

            time.sleep(0.1)
            span.set_attribute("dq.check.type", "schema")
            span.set_attribute("dq.check.outcome", result["status"])
            span.set_attribute("dq.schema.missing_columns", len(missing))
            span.set_attribute("dq.schema.unexpected_columns", len(unexpected))
            log.info("Schema check: %s", result)
            dq_checks_run_counter.add(
                1,
                {
                    "check_type": "schema",
                    "outcome": result["status"],
                },
            )
            return result

    @task
    def check_volume() -> dict:
        """Verify the daily row count is inside the expected band."""
        with task_span(
            "dq.check.volume",
            tracer=tracer,
            duration_histogram=dq_check_duration_histogram,
            duration_labels={"check_type": "volume"},
        ) as span:
            row_count = 4_820
            minimum = 1_000
            maximum = 10_000
            result = {
                "check": "volume",
                "row_count": row_count,
                "min_expected": minimum,
                "max_expected": maximum,
                "status": "pass" if minimum <= row_count <= maximum else "fail",
            }

            time.sleep(0.1)
            span.set_attribute("dq.check.type", "volume")
            span.set_attribute("dq.check.outcome", result["status"])
            span.set_attribute("dq.volume.row_count", row_count)
            log.info("Volume check: %s", result)
            dq_checks_run_counter.add(
                1,
                {
                    "check_type": "volume",
                    "outcome": result["status"],
                },
            )
            return result

    @task
    def build_quality_report(freshness: dict, schema: dict, volume: dict) -> dict:
        """Consolidate the check results into one report."""
        with task_span(
            "dq.report.publish",
            tracer=tracer,
            duration_histogram=dq_check_duration_histogram,
            duration_labels={"check_type": "report"},
        ) as span:
            checks = [freshness, schema, volume]
            failed = [check["check"] for check in checks if check["status"] != "pass"]
            report = {
                "overall_status": "healthy" if not failed else "degraded",
                "checks_run": len(checks),
                "failed_checks": failed,
                "details": {check["check"]: check["status"] for check in checks},
                "generated_at": datetime.now(UTC).isoformat(),
            }

            time.sleep(0.1)
            span.set_attribute("dq.report.overall_status", report["overall_status"])
            span.set_attribute("dq.report.checks_run", report["checks_run"])
            span.set_attribute("dq.report.failed_checks", len(failed))
            log.info("Quality report: %s", report)
            return report

    freshness = check_freshness()
    schema = check_schema()
    volume = check_volume()
    build_quality_report(freshness, schema, volume)


data_quality_pipeline()
