# Maple demo preview

A short walkthrough of the running demo, then the same views as stills.
Screenshots captured 2026-12-13 from the [demo](DEMO.md) after `make verify`
plus the DEMO Step 6 `fail=true`/recovery exercise; the walkthrough GIF is
rendered from them with `make media` (fframes team-demo). Maple views are
live, these images are not.

![Walkthrough: traces, a failed run, services and logs](media/team-demo.gif)

## Traces

Each sampled DAG run has a trace. Each row shows the service, duration, span
count and status. Team C's failed run and the successful run after it are
both visible.

![Trace list with team services, a failed smoke run and the recovery](screenshots/team-traces.png)

## Successful trace

A 13-span `orders_pipeline` trace in `airflow-team-a`: the DAG run, task
runs, worker spans and custom domain spans.

![Orders pipeline trace detail](screenshots/team-trace-detail.png)

## Failed trace

The deliberate `platform_smoke` failure in `airflow-team-c` (`fail=true`):
the root span and both attempts show `Error`.

![Failed platform smoke trace](screenshots/team-trace-error.png)

## Services

One Maple service per team. `airflow-team-c` shows the deliberate error from
the failure test.

![Services with per-team error rates](screenshots/team-services.png)

## Logs

The two `ERROR` records are the
deliberate failure and its retry.

![Logs filtered by severity](screenshots/team-logs.png)
