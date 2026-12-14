"""Shared namespace for DAG helpers.

DAGs in this directory are deliberately self-contained so Airflow's DAG Bundle
loader does not need much from their siblings.  ``observability.py`` is the one
shared module: instrumented TaskFlow tasks run inside ``task_span()``, which
initialises observability, opens the span, records failures and duration,
and leaves export to the batch processors plus the atexit flush; classic-operator hooks call ``init_task_observability()`` /
``flush_observability()`` directly.  DAG modules acquire their tracer/meter at
module scope with::

    from airflow.sdk.observability import trace

    tracer = trace.get_tracer("airflow.dags.<dag_id>")
"""
