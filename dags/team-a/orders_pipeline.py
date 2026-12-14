"""Team A's orders ETL demo DAG.

This DAG is intentionally dependency-free apart from the Airflow SDK.  The
synthetic data is seeded, so every run produces the same orders and the same
summary, which keeps traces and metrics comparable between deployments.

Every task runs inside ``task_span``, which initialises the OTLP pipeline,
opens a domain span, records failures and the stage duration.  Batches
export on their interval and flush at process exit (atexit in short-lived
task runners), so buffered records are not lost.
"""

from __future__ import annotations

import logging
import random
import time
from datetime import UTC, datetime, timedelta

from airflow.sdk import dag, task
from airflow.sdk.observability import trace
from common.observability import task_span
from opentelemetry import metrics

log = logging.getLogger(__name__)

SEED = 20260101
REGIONS = ["north", "south", "east", "west"]
STATUSES = ["completed", "completed", "completed", "pending", "refunded", "cancelled"]

tracer = trace.get_tracer("airflow.dags.orders_pipeline")
meter = metrics.get_meter("airflow.dags.orders_pipeline")

orders_extracted_counter = meter.create_counter(
    "orders.extracted", unit="{order}", description="Orders read from the source."
)
orders_validated_counter = meter.create_counter(
    "orders.validated", unit="{order}", description="Orders that passed validation."
)
orders_rejected_counter = meter.create_counter(
    "orders.rejected", unit="{order}", description="Orders rejected during validation."
)
orders_loaded_counter = meter.create_counter(
    "orders.loaded", unit="{order}", description="Orders written to the warehouse."
)
orders_batch_revenue_histogram = meter.create_histogram(
    "orders.batch.revenue", unit="USD", description="Revenue per loaded batch."
)
orders_stage_duration_histogram = meter.create_histogram(
    "orders.stage.duration", unit="ms", description="Wall-clock duration of one pipeline stage."
)


@dag(
    dag_id="orders_pipeline",
    description="Deterministic orders extract/validate/transform/load pipeline.",
    schedule="@daily",
    start_date=datetime(2026, 1, 1, tzinfo=UTC),
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "team-a",
        "retries": 1,
        "retry_delay": timedelta(seconds=30),
    },
    tags=["maple", "team-a", "orders", "demo"],
)
def orders_pipeline():
    """Run the four-stage orders pipeline."""

    @task
    def extract_orders() -> list[dict]:
        """Generate a deterministic batch of synthetic orders."""
        with task_span(
            "orders.extract",
            tracer=tracer,
            duration_histogram=orders_stage_duration_histogram,
            duration_labels={"stage": "extract"},
        ) as span:
            rng = random.Random(SEED)
            orders: list[dict] = []
            for index in range(240):
                order = {
                    "order_id": f"ORD-{index:05d}",
                    "customer_id": f"CUST-{rng.randint(1, 90):04d}",
                    "region": rng.choice(REGIONS),
                    "amount": round(rng.uniform(12.0, 480.0), 2),
                    "status": rng.choice(STATUSES),
                    "created_at": (
                        datetime(2026, 1, 1, tzinfo=UTC) + timedelta(minutes=index * 7)
                    ).isoformat(),
                }
                # A small number of intentionally malformed rows exercises validation.
                if index % 41 == 0:
                    order["amount"] = -1.0
                if index % 67 == 0:
                    order["region"] = ""
                orders.append(order)

            time.sleep(0.2)  # Simulate a remote source read.
            span.set_attribute("orders.count", len(orders))
            log.info("Extracted %d raw orders", len(orders))
            orders_extracted_counter.add(
                len(orders)
            )
            return orders

    @task
    def validate_orders(orders: list[dict]) -> list[dict]:
        """Reject rows with invalid amounts or missing regions."""
        with task_span(
            "orders.validate",
            tracer=tracer,
            duration_histogram=orders_stage_duration_histogram,
            duration_labels={"stage": "validate"},
        ) as span:
            span.set_attribute("orders.count", len(orders))
            valid: list[dict] = []
            rejected = 0
            for order in orders:
                if order["amount"] <= 0 or not order["region"]:
                    rejected += 1
                    continue
                valid.append(order)

            time.sleep(0.1)
            span.set_attribute("orders.validated_count", len(valid))
            span.set_attribute("orders.rejected_count", rejected)
            log.info("Validated %d orders, rejected %d", len(valid), rejected)
            orders_validated_counter.add(
                len(valid)
            )
            orders_rejected_counter.add(
                rejected
            )
            return valid

    @task
    def transform_orders(orders: list[dict]) -> list[dict]:
        """Add tax, total and a coarse amount bucket."""
        with task_span(
            "orders.transform",
            tracer=tracer,
            duration_histogram=orders_stage_duration_histogram,
            duration_labels={"stage": "transform"},
        ) as span:
            span.set_attribute("orders.count", len(orders))
            transformed: list[dict] = []
            for order in orders:
                tax_rate = 0.08 if order["region"] in {"north", "east"} else 0.06
                tax = round(order["amount"] * tax_rate, 2)
                total = round(order["amount"] + tax, 2)
                bucket = "high" if total >= 300 else "medium" if total >= 100 else "low"
                transformed.append(
                    {
                        **order,
                        "tax": tax,
                        "total": total,
                        "bucket": bucket,
                    }
                )

            time.sleep(0.2)  # Simulate enrichment / currency conversion.
            span.set_attribute("orders.transformed_count", len(transformed))
            log.info("Transformed %d orders", len(transformed))
            return transformed

    @task
    def load_orders(orders: list[dict]) -> dict:
        """Aggregate and 'load' the transformed orders."""
        with task_span(
            "orders.load",
            tracer=tracer,
            duration_histogram=orders_stage_duration_histogram,
            duration_labels={"stage": "load"},
        ) as span:
            span.set_attribute("orders.count", len(orders))
            total_revenue = round(sum(order["total"] for order in orders), 2)
            by_region: dict[str, float] = {}
            for order in orders:
                by_region[order["region"]] = round(
                    by_region.get(order["region"], 0.0) + order["total"], 2
                )

            summary = {
                "rows_loaded": len(orders),
                "total_revenue": total_revenue,
                "revenue_by_region": dict(sorted(by_region.items())),
                "high_value_orders": sum(
                    1 for order in orders if order["bucket"] == "high"
                ),
            }

            time.sleep(0.2)  # Simulate the warehouse write.
            span.set_attribute("orders.total_revenue", total_revenue)
            log.info("Loaded orders summary: %s", summary)
            orders_loaded_counter.add(
                len(orders)
            )
            orders_batch_revenue_histogram.record(
                total_revenue
            )
            return summary

    extracted = extract_orders()
    validated = validate_orders(extracted)
    transformed = transform_orders(validated)
    load_orders(transformed)


orders_pipeline()
