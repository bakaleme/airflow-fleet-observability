"""Team B's ML training demo DAG with a promote/archive branch.

The dataset and model metrics are deterministic.  With the default seed the
model clears the quality gate and takes the ``promote_model`` branch; trigger
with ``{"force_archive": true}`` conf to exercise the archive branch instead.

Each stage runs inside ``task_span``, which opens a ``ml.*`` span and records
failures and duration.  OTLP batches export on their interval and flush at
process exit, so short-lived task processes still export before exiting.
"""

from __future__ import annotations

import logging
import random
import time
from datetime import UTC, datetime, timedelta

from airflow.sdk import Param, dag, get_current_context, task
from airflow.sdk.observability import trace
from common.observability import task_span
from opentelemetry import metrics

log = logging.getLogger(__name__)

SEED = 20260101
ALGORITHM = "gradient_boosting"
ACCURACY_GATE = 0.80

tracer = trace.get_tracer("airflow.dags.ml_training_pipeline")
meter = metrics.get_meter("airflow.dags.ml_training_pipeline")

ml_models_trained_counter = meter.create_counter(
    "ml.models.trained", unit="{model}", description="Models trained by the pipeline."
)
ml_models_promoted_counter = meter.create_counter(
    "ml.models.promoted", unit="{model}", description="Models promoted to production candidate."
)
ml_training_duration_histogram = meter.create_histogram(
    "ml.training.duration", unit="ms", description="Wall-clock duration of one training run."
)
ml_model_accuracy_histogram = meter.create_histogram(
    "ml.model.accuracy", unit="1", description="Holdout accuracy of an evaluated model."
)


@dag(
    dag_id="ml_training_pipeline",
    description="Deterministic dataset/train/evaluate/promote-or-archive pipeline.",
    schedule="@daily",
    start_date=datetime(2026, 1, 1, tzinfo=UTC),
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "team-b",
        "retries": 1,
        "retry_delay": timedelta(seconds=30),
    },
    tags=["maple", "team-b", "ml", "demo"],
    params={
        "force_archive": Param(
            False,
            type="boolean",
            description=(
                "Route to archive_model instead of promote_model, ignoring "
                "the quality gate (branch demo)."
            ),
        )
    },
)
def ml_training_pipeline():
    """Train, evaluate and route a synthetic risk model."""

    @task
    def generate_dataset() -> dict:
        """Create a deterministic synthetic training dataset description."""
        with task_span(
            "ml.dataset.generate",
            tracer=tracer,
        ) as span:
            rng = random.Random(SEED)
            rows = 1_500
            positives = sum(1 for _ in range(rows) if rng.random() < 0.18)
            dataset = {
                "rows": rows,
                "features": 24,
                "positive_class_ratio": round(positives / rows, 3),
                "seed": SEED,
                "snapshot": "2026-01-01T00:00:00+00:00",
            }

            time.sleep(0.2)  # Simulate feature-store extraction.
            span.set_attribute("ml.dataset.rows", rows)
            span.set_attribute("ml.dataset.features", dataset["features"])
            log.info("Generated dataset: %s", dataset)
            return dataset

    @task
    def train_model(dataset: dict) -> dict:
        """Simulate training and produce deterministic metrics."""
        with task_span(
            "ml.model.train",
            tracer=tracer,
            duration_histogram=ml_training_duration_histogram,
            duration_labels={"ml.model.algorithm": ALGORITHM},
        ) as span:
            epochs = 12
            # Deterministic pseudo-metric: seed 20260101 lands at 0.81.
            accuracy = round(0.80 + ((dataset["seed"] % 7) / 100), 3)
            f1_score = round(accuracy - 0.02, 3)
            model = {
                "model_version": f"risk-model-v1-{dataset['seed']}",
                "algorithm": ALGORITHM,
                "epochs": epochs,
                "rows_trained": dataset["rows"],
                "accuracy": accuracy,
                "f1_score": f1_score,
            }

            time.sleep(0.3)  # Simulate the actual training loop.
            span.set_attribute("ml.model.version", model["model_version"])
            span.set_attribute("ml.model.algorithm", model["algorithm"])
            span.set_attribute("ml.model.accuracy", accuracy)
            span.set_attribute("ml.dataset.rows", dataset["rows"])
            log.info("Trained model: %s", model)
            ml_models_trained_counter.add(
                1,
                {
                    "ml.model.algorithm": model["algorithm"],
                },
            )
            return model

    @task
    def evaluate_model(model: dict) -> dict:
        """Evaluate against the promotion gate."""
        with task_span(
            "ml.model.evaluate",
            tracer=tracer,
        ) as span:
            span.set_attribute("ml.model.version", model["model_version"])
            span.set_attribute("ml.model.algorithm", model["algorithm"])
            precision = round(model["accuracy"] + 0.01, 3)
            recall = round(model["accuracy"] - 0.04, 3)
            force_archive = bool(
                (get_current_context().get("params") or {}).get(
                    "force_archive", False
                )
            )
            quality_gate_passed = (
                model["accuracy"] >= ACCURACY_GATE and not force_archive
            )
            metrics_payload = {
                **model,
                "precision": precision,
                "recall": recall,
                "quality_gate": ACCURACY_GATE,
                "target_met": quality_gate_passed,
                "force_archive": force_archive,
            }

            time.sleep(0.2)  # Simulate holdout evaluation.
            span.set_attribute("ml.model.accuracy", model["accuracy"])
            span.set_attribute("ml.quality_gate.passed", quality_gate_passed)
            span.set_attribute("ml.model.precision", precision)
            span.set_attribute("ml.model.recall", recall)
            log.info("Evaluation metrics: %s", metrics_payload)
            ml_model_accuracy_histogram.record(
                model["accuracy"],
                {
                    "ml.model.algorithm": model["algorithm"],
                },
            )
            return metrics_payload

    @task.branch
    def promote_or_archive(metrics_payload: dict) -> str:
        """Choose the downstream task based on the evaluation gate."""
        with task_span(
            "ml.model.route",
            tracer=tracer,
        ) as span:
            span.set_attribute("ml.model.version", metrics_payload["model_version"])
            destination = (
                "promote_model" if metrics_payload["target_met"] else "archive_model"
            )
            span.set_attribute("ml.quality_gate.passed", metrics_payload["target_met"])
            span.set_attribute("ml.model.route.destination", destination)
            log.info(
                "Routing model %s to %s (accuracy=%s, gate=%s)",
                metrics_payload["model_version"],
                destination,
                metrics_payload["accuracy"],
                metrics_payload["quality_gate"],
            )
            return destination

    @task
    def promote_model(metrics_payload: dict) -> dict:
        """Register the model as the current production candidate."""
        with task_span(
            "ml.model.promote",
            tracer=tracer,
        ) as span:
            span.set_attribute("ml.model.version", metrics_payload["model_version"])
            span.set_attribute("ml.model.algorithm", metrics_payload["algorithm"])
            span.set_attribute("ml.model.accuracy", metrics_payload["accuracy"])
            time.sleep(0.1)
            result = {
                "model_version": metrics_payload["model_version"],
                "action": "promoted",
                "accuracy": metrics_payload["accuracy"],
                "stage": "production_candidate",
            }
            span.set_attribute("ml.model.stage", result["stage"])
            log.info("Promoted model: %s", result)
            ml_models_promoted_counter.add(
                1,
                {
                    "ml.model.algorithm": metrics_payload["algorithm"],
                },
            )
            return result

    @task
    def archive_model(metrics_payload: dict) -> dict:
        """Archive a model that did not clear the gate."""
        with task_span(
            "ml.model.archive",
            tracer=tracer,
        ) as span:
            span.set_attribute("ml.model.version", metrics_payload["model_version"])
            span.set_attribute("ml.model.accuracy", metrics_payload["accuracy"])
            span.set_attribute("ml.quality_gate.passed", metrics_payload["target_met"])
            time.sleep(0.1)
            result = {
                "model_version": metrics_payload["model_version"],
                "action": "archived",
                "accuracy": metrics_payload["accuracy"],
                "reason": (
                    "force_archive requested"
                    if metrics_payload.get("force_archive")
                    else f"accuracy below gate {ACCURACY_GATE}"
                ),
            }
            log.info("Archived model: %s", result)
            return result

    dataset = generate_dataset()
    model = train_model(dataset)
    metrics_payload = evaluate_model(model)
    branch = promote_or_archive(metrics_payload)
    promote = promote_model(metrics_payload)
    archive = archive_model(metrics_payload)
    branch >> [promote, archive]


ml_training_pipeline()
