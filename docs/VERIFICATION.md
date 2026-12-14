# Verification results

We tested Airflow 3.4.1 and one Maple 0.6.4 instance with Kiri 0.3.2 on a
single Linux host. The live evidence below uses UTC on 2026-12-13.

## Each team loaded only its own DAGs

`python3 scripts/fleet_status.py` reported two DAGs per deployment. The
matrix showed each team's DAGs and `-` for every DAG the team does not own.
After the failure and recovery checks, all six latest runs showed `success`.

| Team | DAG | Latest run |
|---|---|---|
| team-a | `orders_pipeline` | success |
| team-a | `plain_reference` | success |
| team-b | `data_quality_pipeline` | success |
| team-b | `ml_training_pipeline` | success |
| team-c | `operator_patterns_showcase` | success |
| team-c | `platform_smoke` | success |

## End-to-end check

`make verify` created one run per DAG in batch
`425d114fc6784fdfb0feedcb8b764dc7`. Maple returned
a matching root span for each sampled DAG:

| Team | DAG | Run ID suffix | Maple trace ID |
|---|---|---|---|
| team-a | `orders_pipeline` | `team-a__orders_pipeline` | `2dab465a62f7dc2381ba46a8e64720e8` |
| team-b | `data_quality_pipeline` | `team-b__data_quality_pipeline` | `0ebca08edf956b077beeae77b6397430` |
| team-b | `ml_training_pipeline` | `team-b__ml_training_pipeline` | `bef72009e00a848c0e62739b83931d1a` |
| team-c | `operator_patterns_showcase` | `team-c__operator_patterns_showcase` | `290d44a841704689b4e85c511cbdf6f1` |
| team-c | `platform_smoke` | `team-c__platform_smoke` | `2e2f19340bbe69191dcad12feae38a34` |

Every run ID starts with `verify__425d114fc6784fdfb0feedcb8b764dc7__`.

`plain_reference` is the no-telemetry baseline, so `make verify` checks only
its run state. A separate sampled run produced a native Airflow trace with
five spans, without any helper code in the DAG:

- Run ID: `manual__2026-12-13T12:39:14.140264+00:00`
- Maple trace ID: `8079558201a05d3493c1acb09a9857df`

## Failure and recovery

On Team C, `platform_smoke` received `fail=true` and failed after one retry.
The root span and both attempts show `Error`. The next run used the default
settings and succeeded.

| Result | Airflow run ID | Maple trace ID |
|---|---|---|
| Failed | `manual__2026-12-13T12:30:33.619431+00:00` | `c06f089e0e5f80514a733fee052548d3` |
| Recovered | `manual__2026-12-13T12:31:36.766738+00:00` | `07c6f719e057d7d4a90d101143696a7f` |

The failed trace contains the DAG run, both task attempts, both workers and
both verify spans. The recovered trace has 4 spans and status `Ok`.

## Task logs

The failed run's two attempts each exported one `ERROR` log with the same
`traceId` and a `spanId`:

```bash
docker exec maple maple logs -s airflow-team-c \
  --trace-id c06f089e0e5f80514a733fee052548d3 --since 30m
```

Use a fresh trace ID and time window when repeating this check.

## Fleet CLI with different DAG sets

Local HTTPS mock APIs used separate bearer tokens. Each listed `orders` and
one unique DAG. The CLI returned this matrix:

| Deployment | `orders` | `analytics_only` | `etl_only` | `ml_only` |
|---|---|---|---|---|
| analytics | success | success | - | - |
| etl | failed | - | success | - |
| ml | success | - | - | success |

- With valid tokens, each API showed `ok`. Only ETL had `FAILED: 1`.
- With an invalid ETL token, that API returned `401`. The CLI marked ETL
  `unreachable`, kept the other two results and exited with code `1`.

## Network and runtime checks

| Check | Result |
|---|---|
| Remote Compose settings | Each stack file rendered `MAPLE_OTLP_ENDPOINT=https://maple.example.com` without a `/v1` suffix and `MAPLE_NETWORK_EXTERNAL=false`. |
| Local TLS proxy | A Python proxy forwarded the method, path, auth header, content type and body to a mock backend. Health, traces and logs returned `200`. A wrong key returned `401`. |
| Untrusted certificate | `curl` exited with code `60`. No request reached the backend. |
| Standalone Linux runtime | Maple and `libchdb.so` from the pinned x86-64 image ran on `127.0.0.1:47318`. Health, authenticated status, trace ingest and the CLI passed. Missing or invalid credentials returned `401`. |

We did not test nginx, separate physical servers, the Linux installer,
systemd, or production failover. Maple used one embedded store.
Stock Docker Engine and non-Kiri (Podman compat) runs are recorded below.

## Non-Kiri engine run (Podman compat API)

On 2026-12-13 the demo ran end to end without Kiri, driven by the repo's
own scripts against a Podman 6.2.1 system service socket (docker CLI
29.10.1, API 1.44) with `DOCKER_HOST` pointed at that socket:

| Step | Result |
|---|---|
| `make maple-up` | Maple healthy on `http://localhost:4318` |
| Image build | `docker build` via the compat API failed inside pip (no DNS/route to PyPI from the build container on this host); the native `podman build` succeeded and produced `airflow-maple:3.4.1` |
| `make up ENV=team-a` | team-a API healthy on `http://localhost:8080` |
| Sampled run | `orders_pipeline`, run `manual__2026-12-13T15:19:14.773101+00:00`, reached `success` in the fleet CLI |
| Maple trace | `6b9599e78c59aa5b5a3d41dde242b247`: `dag_run.orders_pipeline` (`Ok`) plus `task_run.*` and `worker.*` spans carrying the exact run ID |

Delta for Docker Engine users: on a stock daemon `make build` uses
`docker build` with normal build networking, so the PyPI step needs no
host-network workaround. (Verified in the next section.)

## Stock Docker Engine run

On 2026-12-13 the same pass ran on a stock Docker Engine daemon
(server 29.10.1, API 1.57; docker CLI 29.10.1; Compose 5.8.1) with
`DOCKER_HOST=unix:///var/run/docker.sock`, using only the repo scripts
(these are the versions observed during that run; package updates may
change them):

| Step | Result |
|---|---|
| `make maple-up` | Maple healthy on `http://localhost:4318` (host `/health` probe) |
| `make build` | `docker build` succeeded with default networking; `airflow-maple:3.4.1` built |
| `make up ENV=team-a` | team-a API healthy on `http://localhost:8080` |
| Sampled run | `orders_pipeline`, run `manual__2026-12-13T16:06:59.597117+00:00`, reached `success` in the fleet CLI |
| Maple trace | `9f7ec175420eb14ddd45c9cf8ad5871f`: `dag_run.orders_pipeline` (`Ok`) plus 4 `task_run.*`, 4 `worker.*` and 4 custom `orders.*` spans carrying the exact run ID |

## Repeat the checks

From the repo root, run `make check` for tests, compilation, shell syntax,
lint, type checks and Compose validation. For a live check, [start the demo](DEMO.md) first.

The `live-smoke` GitHub workflow (manual or weekly) reruns Maple + team-a
on a stock Docker Engine runner. It triggers with a deterministic
`dag_run_id`, polls that exact run by ID, and asserts its own Maple root
span. Dispatch run `49214076839` passed on 2026-12-14 with exact run
`smoke__49214076839__1`: the poll went `queued` → `success` and the
workflow matched the `airflow.dag_run.run_id` attribute on
`dag_run.orders_pipeline` in Maple. That run also exposed a stock-Docker
digest-pull tag gap, now fixed in `scripts/build-image.sh` and covered by
a regression test.

## Live-smoke exact-run pin

On 2026-12-14 the current workflow steps were rehearsed on the stock
Docker Engine host (Compose 5.8.1):

| Step | Result |
|---|---|
| Trigger | `orders_pipeline` created with deterministic run ID `smoke__local__1797221942` and an explicit UTC `logical_date` |
| Exact-run poll | `GET /api/v2/dags/orders_pipeline/dagRuns/smoke__local__1797221942` reported `success` |
| Exact Maple root span | trace `c38e156aebd9a685086d6b822a857fd9`, span `dag_run.orders_pipeline` with `airflow.dag_run.run_id=smoke__local__1797221942` |

Compose service sharing uses `extends:`. `docker compose config -q`
passed for all three deployments with Compose 2.24.4, 2.40.3 and 5.8.1
on 2026-12-14 (GitHub Actions' stock Compose previously rejected the
`include:` variant).

```bash
make verify
make fleet
```

Verifier behaviour and success message: see
[DEMO Step 7](DEMO.md#step-7-verify-end-to-end).
