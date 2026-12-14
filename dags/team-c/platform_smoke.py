"""Team C's small manual DAG used to verify a deployment end to end.

Trigger this DAG after a stack is healthy:

    airflow dags trigger platform_smoke

The task opens one ``platform.smoke.verify`` span, logs a structured marker
inside it, increments ``platform.smoke.runs``, and returns a small
JSON-serialisable dict.  Use it to confirm that traces, logs and metrics
from a deployment are all reaching Maple.

To verify the failed-run path as well, opt in to a deliberate error:

    airflow dags trigger platform_smoke --conf '{"fail": true}'

The span then records the exception and ends with an error status before the
task fails.  ``fail`` defaults to ``false`` so a plain trigger always exercises
the recovery (success) path.
"""

from __future__ import annotations

import logging
import time
from datetime import UTC, datetime, timedelta

from airflow.sdk import Param, dag, get_current_context, task
from airflow.sdk.observability import trace
from common.observability import deployment_environment, service_name, task_span
from opentelemetry import metrics

log = logging.getLogger(__name__)

tracer = trace.get_tracer("airflow.dags.platform_smoke")
meter = metrics.get_meter("airflow.dags.platform_smoke")

platform_smoke_runs_counter = meter.create_counter(
    "platform.smoke.runs", unit="{run}", description="End-to-end smoke checks executed."
)


@dag(
    dag_id="platform_smoke",
    description="Manual smoke test for an Airflow 3 deployment.",
    schedule=None,
    start_date=datetime(2026, 1, 1, tzinfo=UTC),
    catchup=False,
    max_active_runs=1,
    params={
        "fail": Param(
            False,
            type="boolean",
            description=(
                "Raise a deliberate error to verify failed-run spans, logs and "
                "retries. Defaults to false (success/recovery path)."
            ),
        )
    },
    default_args={
        "owner": "team-c",
        "retries": 1,
        "retry_delay": timedelta(seconds=15),
    },
    tags=["maple", "team-c", "smoke", "demo"],
)
def platform_smoke():
    """Run one tiny task and return a structured marker."""

    @task
    def smoke_test() -> dict:
        """Verify OTLP traces, logs and metrics from this deployment."""
        context = get_current_context()
        should_fail = bool((context.get("params") or {}).get("fail", False))
        environment = deployment_environment()
        service_name_value = service_name()
        with task_span(
            "platform.smoke.verify",
            tracer=tracer,
            attributes={
                "smoke.service_name": service_name_value,
                "smoke.check": "otel_e2e",
                "smoke.fail_requested": should_fail,
            },
        ) as span:
            if should_fail:
                message = (
                    "platform_smoke fail=true requested: deliberate smoke failure "
                    f"for service={service_name_value} deployment={environment}. "
                    "Recovery: trigger again without fail (the default) to verify "
                    "the success path."
                )
                span.set_attribute("smoke.status", "failed_on_request")
                log.error(message)
                raise RuntimeError(message)

            payload = {
                "status": "ok",
                "dag_id": "platform_smoke",
                "service_name": service_name_value,
                "deployment": environment,
                "checked_at": datetime.now(UTC).isoformat(),
            }

            time.sleep(0.2)
            span.set_attribute("smoke.status", "ok")
            log.info(
                "platform_smoke check=otel_e2e status=ok service_name=%s deployment=%s",
                service_name_value,
                environment,
            )
            platform_smoke_runs_counter.add(
                1,
                {
                    "smoke.service_name": service_name_value,
                },
            )
        return payload

    smoke_test()


platform_smoke()
