# Airflow Fleet Observability

See the latest run of every DAG across multiple Airflow deployments, even
when each team runs its own DAGs. Use one self-hosted Maple instance to
investigate slow or failed runs.

**[Connect existing servers](SETUP.md)** · [Try the demo](docs/DEMO.md) · [See test results](docs/VERIFICATION.md) · [Handoff](HANDOFF.md) · [GitHub](https://github.com/bakaleme/airflow-fleet-observability)

## Maple preview

![A walkthrough of the demo: traces, a failed run, services and logs](docs/media/team-demo.gif)

- More detail: [docs/preview.md](docs/preview.md) has the still views.

## What the fleet shows

The demo runs multiple Airflow deployments on one host, one per team.
Each deployment loads only its team's DAG folder. The layout comes from
`deployments/teams.yaml` (single registry) and `dags/team-*/`:

| Team | Owns | Executor | Maple service |
|---|---|---|---|
| Team A — Commerce | `orders_pipeline`, `plain_reference` | LocalExecutor | `airflow-team-a` |
| Team B — ML | `data_quality_pipeline`, `ml_training_pipeline` | CeleryExecutor | `airflow-team-b` |
| Team C — Platform | `operator_patterns_showcase`, `platform_smoke` | CeleryExecutor | `airflow-team-c` |

`make fleet` reads every Airflow API and prints the summary and DAG matrix:

```console
$ make fleet
DEPLOYMENT | EXECUTOR       | API                   | STATUS | DAGS | RUNNING | FAILED | LAST ACTIVITY
-----------+----------------+-----------------------+--------+------+---------+--------+--------------
team-a     | LocalExecutor  | http://localhost:8080 | ok     | 2    | 0       | 0      | 8m ago
team-b     | CeleryExecutor | http://localhost:8081 | ok     | 2    | 0       | 0      | 8m ago
team-c     | CeleryExecutor | http://localhost:8082 | ok     | 2    | 0       | 0      | 7m ago

DEPLOYMENT | orders_pipeline | plain_reference | data_quality_pipeline | ml_training_pipeline | operator_patterns_showcase | platform_smoke
-----------+-----------------+-----------------+-----------------------+----------------------+----------------------------+---------------
team-a     | success         | success         | -                     | -                    | -                          | -
team-b     | -               | -               | success               | success              | -                          | -
team-c     | -               | -               | -                     | -                    | success                    | success
```

In the matrix:

- `-` means the DAG is not in that deployment's DAG list.
- `none` means the DAG has no runs yet.
- `?` means the state is unknown. Check the API and deployment status.

The output above is a captured snapshot. `make fleet` renders the live version.

## How it works

- **Airflow** keeps its DAGs, workers and database. Set OpenTelemetry
  variables and restart the components to send traces and metrics.
- **Maple** groups telemetry by deployment. Each deployment gets a unique
  service name. Sending Python task logs in this demo uses the optional
  helper; SETUP.md describes a Collector path that needs no DAG edits.
- **The fleet CLI** reads the Airflow APIs directly. It shows the latest
  run even when that run has no trace in Maple.

## Check the fleet

After [setting up API access](SETUP.md#quick-start-fleet-monitoring-only), run these
from the repo root on your workstation. Only Python 3.12+ is required.

```bash
python3 scripts/fleet_status.py                         # Compare deployments
python3 scripts/fleet_status.py --layout list           # One row per DAG
python3 scripts/fleet_status.py --tag ml                # Only DAGs tagged ml
python3 scripts/fleet_status.py --exclude-dag 'scratch_*'
python3 scripts/fleet_status.py --json                  # Export a snapshot
```

Filters apply to DAGs, not deployments — see
[SETUP quick start](SETUP.md#quick-start-fleet-monitoring-only).

![The fleet CLI filtered to Team B, then Team C showing a failed platform smoke run, then every team with no flags (summary only; DAG matrix omitted)](docs/media/fleet-cli-team-bc.gif)

## What we tested

- Recorded results (native traces, the Team C failure/retry, span
  matching): [docs/VERIFICATION.md](docs/VERIFICATION.md).

This proof of concept includes a multi-server setup guide. We checked the
remote configuration and tested TLS locally. We have not run the full setup
on separate physical servers.

[MIT license](LICENSE)
