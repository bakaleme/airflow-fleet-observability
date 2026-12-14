"""Team C's showcase of classic-operator hooks and W3C trace propagation.

This DAG demonstrates advanced operator patterns that the other showcase DAGs
do not cover:

* A classic :class:`BashOperator` whose ``pre_execute`` / ``post_execute``
  hooks bootstrap the OTLP log bridge, tag Airflow's active
  ``worker.<task_id>`` span, and flush every buffered signal.
* A classic :class:`PythonOperator` that opens a domain span, records a
  counter and a millisecond histogram, and injects the current W3C
  ``traceparent`` into the XCom payload.
* A TaskFlow consumer that verifies the propagated
  ``airflow/dagrun_parent_trace_context`` before recording the result.

Trigger it manually with forced sampling:

    airflow dags trigger operator_patterns_showcase \
        --conf '{"airflow/trace_sampled": true}'
"""

from __future__ import annotations

import logging
import re
from datetime import UTC, datetime, timedelta

from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import dag, task
from airflow.sdk.observability import trace
from common.observability import (
    deployment_environment,
    flush_observability,
    init_task_observability,
    task_span,
)
from opentelemetry import metrics
from opentelemetry.trace.propagation.tracecontext import (
    TraceContextTextMapPropagator,
)

log = logging.getLogger(__name__)

# W3C Trace Context Level 1 traceparent:
# version "-" 32-hex trace-id "-" 16-hex parent-id "-" 2-hex flags.
TRACEPARENT_RE = re.compile(r"^00-[0-9a-f]{32}-[0-9a-f]{16}-[0-9a-f]{2}$")

tracer = trace.get_tracer("airflow.dags.operator_patterns_showcase")
meter = metrics.get_meter("airflow.dags.operator_patterns_showcase")

showcase_operator_executions_counter = meter.create_counter(
    "showcase.operator.executions",
    unit="{execution}",
    description="Classic operator callables executed by the showcase.",
)
showcase_operator_duration_histogram = meter.create_histogram(
    "showcase.operator.duration",
    unit="ms",
    description="Wall-clock duration of one showcase operator callable.",
)


def otel_pre_execute(context: dict) -> None:
    """Attach the OTLP log bridge and tag Airflow's active worker span.

    Airflow opens ``worker.<task_id>`` before the operator body runs, so this
    hook never creates its own trace; it enriches the span Airflow owns.
    """
    init_task_observability()
    span = trace.get_current_span()
    ti = context.get("ti")
    operator_task = context.get("task")
    # Airflow 3's RuntimeTaskInstance has no ``operator`` attribute (Airflow 2
    # had it), so fall back to the operator instance in the task context.
    operator_name = getattr(ti, "operator", None) if ti is not None else None
    if not operator_name and operator_task is not None:
        operator_name = getattr(
            operator_task, "operator_name", type(operator_task).__name__
        )
    if span is not None and span.is_recording() and ti is not None:
        span.set_attributes(
            {
                "deployment.environment.name": deployment_environment(),
                "airflow.operator": operator_name or "unknown",
            }
        )


def otel_post_execute(context: dict, result: object = None) -> None:
    """Flush OTLP logs, metrics and spans before the worker process exits."""
    flush_observability()


def run_python_operator() -> dict:
    """Record showcase metrics and return the downstream ``traceparent`` conf."""
    with task_span(
        "showcase.python_operator.run",
        tracer=tracer,
        attributes={"airflow.operator": "PythonOperator"},
        duration_histogram=showcase_operator_duration_histogram,
        duration_labels={"airflow.operator": "PythonOperator"},
    ) as span:
        # The span established above is the parent for the injected context,
        # so downstream DAG runs join this trace.
        carrier: dict[str, str] = {}
        TraceContextTextMapPropagator().inject(carrier)
        traceparent = carrier.get("traceparent", "")

        showcase_operator_executions_counter.add(
            1, {"airflow.operator": "PythonOperator"}
        )

        span.set_attribute("showcase.traceparent.injected", bool(traceparent))
        log.info(
            "showcase operator run traceparent=%s deployment=%s",
            traceparent,
            deployment_environment(),
        )
        return {
            "airflow/trace_sampled": True,
            "airflow/dagrun_parent_trace_context": traceparent,
        }


@dag(
    dag_id="operator_patterns_showcase",
    description="Classic Bash/Python operators plus W3C traceparent propagation.",
    schedule=None,
    start_date=datetime(2026, 1, 1, tzinfo=UTC),
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "team-c",
        "retries": 1,
        "retry_delay": timedelta(seconds=15),
    },
    tags=["maple", "team-c", "operators", "showcase"],
)
def operator_patterns_showcase():
    """Run the classic-operator path and verify the propagated trace context."""

    verify_bash = BashOperator(
        task_id="verify_bash_hooks",
        bash_command=(
            "echo 'operator_patterns_showcase bash hook check' && date -u"
        ),
        pre_execute=otel_pre_execute,
        post_execute=otel_post_execute,
    )

    emit_trace_context = PythonOperator(
        task_id="emit_trace_context",
        python_callable=run_python_operator,
    )

    @task
    def verify_trace_propagation(propagated_conf: dict) -> dict:
        """Validate the W3C traceparent handed over by the PythonOperator."""
        conf = propagated_conf if isinstance(propagated_conf, dict) else {}
        traceparent = str(conf.get("airflow/dagrun_parent_trace_context") or "")
        verified = TRACEPARENT_RE.fullmatch(traceparent) is not None
        with task_span(
            "showcase.traceparent.verify",
            tracer=tracer,
            attributes={
                "airflow/trace_sampled": bool(conf.get("airflow/trace_sampled")),
                "showcase.traceparent": traceparent,
                "showcase.traceparent.verified": verified,
            },
        ):
            log.info(
                "showcase traceparent verified=%s traceparent=%s",
                verified,
                traceparent,
            )
            return {
                "verified": verified,
                "traceparent": traceparent,
            }

    verify_bash >> emit_trace_context
    verify_trace_propagation(emit_trace_context.output)


operator_patterns_showcase()
