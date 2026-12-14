# Demo: multiple Airflow teams on one host

Run two DAGs per team across multiple local Airflow deployments. Each
deployment loads only its team's DAG folder. Compare their status in one
table, inspect a trace and watch a failed run recover.

Already running Airflow? Use the [multi-server setup guide](../SETUP.md).

## What runs

| Team | Owns | Executor | Airflow UI | Flower | Maple service |
|---|---|---|---|---|---|
| Team A — Commerce | `orders_pipeline`, `plain_reference` | LocalExecutor | <http://localhost:8080> | — | `airflow-team-a` |
| Team B — ML | `data_quality_pipeline`, `ml_training_pipeline` | CeleryExecutor | <http://localhost:8081> | <http://localhost:5555> | `airflow-team-b` |
| Team C — Platform | `operator_patterns_showcase`, `platform_smoke` | CeleryExecutor | <http://localhost:8082> | <http://localhost:5556> | `airflow-team-c` |

- Each Compose file sets `AIRFLOW__CORE__DAGS_FOLDER` to `/opt/airflow/dags/team-X`.
- Shared helper code stays in `/opt/airflow/dags/common` on `PYTHONPATH`.
- Maple: <http://localhost:4318> (host-published on loopback).
- Airflow UI / Flower ports bind to `127.0.0.1` only.
- Deployments join the external `maple-obs` network and send OTLP/HTTP to
  `http://maple:4318` — plaintext on that private network only; real
  multi-host setups use HTTPS on `443` (see SETUP.md).
- Each deployment has its own `OTEL_SERVICE_NAME`.

## Prerequisites

| Requirement | Notes |
|---|---|
| Host OS | Linux with bash ≥4 and GNU coreutils (scripts use `readlink -f`, `date -d`); macOS/BSD is unverified |
| `git` | To clone the repo |
| Container engine | Docker Engine, Podman (compat socket), or Kiri 0.3.1+ (`unix:///run/kiri/docker.sock`); scripts auto-select Kiri only when `DOCKER_HOST` is unset (explicit `DOCKER_HOST=` opts out) |
| Docker CLI + Compose ≥2.24.4 | `docker` commands use `$DOCKER_HOST` or the active context; `maple-up`/`up` refuse a parseable older Compose |
| `curl`, `python3` ≥3.12, `make` | Health checks, secrets/registry parsing, commands |
| Network (first run) | Pulls from ghcr.io (Maple), Docker Hub (`apache/airflow`, `postgres`, `redis`), and PyPI (`pip install` during the image build) |
| Free host ports | 4318 (Maple), 8080–8082 (Airflow APIs), 5555–5556 (Flower) on loopback |
| Disk | Several GB free for images and volumes; each Airflow service is memory-limited to 1G in Compose |
| Maple image | `ghcr.io/mapletechlabs/maple:latest` must be pullable; `make maple-up` always pulls it (`pull_policy: always`) |

- We tested Kiri 0.3.1 and 0.3.2, a non-Kiri run against a Podman
  compat socket, and a stock Docker Engine daemon (29.10.1 during the
  recorded run; see
  [VERIFICATION](VERIFICATION.md#non-kiri-engine-run-podman-compat-api)).
  Without the Kiri socket, the scripts use the active Docker context.
- Optional, on the Omarchy/Arch demo host only: install Kiri and grant
  socket access:

```bash
yay -S kiri-bin
sudo kiri host-access "$USER"
# open a new shell so the group membership applies
```

## Get the repo

Every command in this guide runs from the repo root on the demo host:

```bash
git clone https://github.com/bakaleme/airflow-fleet-observability.git
cd airflow-fleet-observability
```

## Step 0: check the engine

```bash
# Kiri only — skip this line on Docker Engine/Podman:
[ -S /run/kiri/docker.sock ] && export DOCKER_HOST=unix:///run/kiri/docker.sock
docker version    # the server (Engine, Podman compat, or Kiri) should answer
make kiri-check   # Kiri hosts only
```

- On Kiri, expected: `kiri-check: PASS — Kiri is ready.` (read-only check).

## Step 1: write the secrets

```bash
bash helpers/setup.sh   # checks prerequisites; creates .env (mode 600) if missing, never overwrites
```


```bash
# Airflow: Fernet key, then JWT secret
python3 -c 'import base64,os; print(base64.urlsafe_b64encode(os.urandom(32)).decode())'
python3 -c 'import secrets; print(secrets.token_urlsafe(48))'
# Maple: run twice — ingest key, then access token
python3 -c 'import secrets; print(secrets.token_hex(32))'
python3 -c 'import secrets; print(secrets.token_hex(32))'
# Then open .env and save the four values (see mapping below):
${EDITOR:-vi} .env
```

- First output → `AIRFLOW_FERNET_KEY`; second → `AIRFLOW_JWT_SECRET`.
- Maple outputs → `MAPLE_INGEST_KEY` (write-only; used by exporters) and
  `MAPLE_ACCESS_TOKEN` (admin-level; dashboard + CLI). They must differ and
  be at least 16 characters.
- Default Airflow UI login: `admin` / `admin` — change it in `.env` before
  first start if you want different credentials.
- `.env` is gitignored. Never commit it.

## Step 2: start Maple

```bash
make maple-up
curl -sS --noproxy '*' http://localhost:4318/health
bash scripts/maple-verify.sh
```

- `make maple-up` creates the `maple-obs` network, `maple` container and
  `maple-data` volume, waits up to 180s for health, tightens `.env` to
  mode 600, and rejects placeholder or identical Maple secrets.
- It pulls `ghcr.io/mapletechlabs/maple:latest` on every run
  (`pull_policy: always`) and prints the resolved image ID. One
  self-hosted Maple per host: the project, container (`maple`), volume
  (`maple-data`) and network (`maple-obs`) names are global to the
  engine, by design — a second clone shares (and `--volumes` would wipe)
  the same store.

## Step 3: build the Airflow image

```bash
make build
```

- Produces `airflow-maple:3.4.1` from `docker/airflow/Dockerfile`
  (Airflow 3.4.1 + `opentelemetry-instrumentation-logging`).
- Uses `kiri build` on Kiri (Podman fallback if it fails); elsewhere
  Docker build. The Docker CLI is required in every path (base-image
  pull/import); with no Docker CLI the script exits up front saying so —
  podman-only and kiri-only builds are not supported. `make up` builds
  it if missing.
- Podman compat socket gotcha: `docker build` through the compat API can
  fail inside `pip` when build containers have no DNS/PyPI route (seen
  on this host; see [VERIFICATION](VERIFICATION.md#non-kiri-engine-run-podman-compat-api)).
  Workaround: build natively and re-tag for the compat API:
  `podman build -t airflow-maple:3.4.1 -f docker/airflow/Dockerfile docker/airflow`.

## Step 4: start the deployments

```bash
make up                   # every team
make up ENV=team-a        # one team
```

- `airflow-init` runs `airflow db migrate` and creates the admin user per
  deployment; the script waits for `/api/v2/monitor/health` on each API server.
- Team A names its Compose project `airflow-team-a`, and so on; each team
  gets its own project, database and ports.
- Log in with `AIRFLOW_ADMIN_USERNAME` / `_PASSWORD` from `.env`
  (`make up` never prints a customized admin password).

## Step 5: see the fleet

```bash
make fleet
make fleet ENV=team-b
FLEET_ARGS=--json make fleet
```

- Summary: deployment, executor, API URL, DAG count, running/failed, last
  activity. Matrix: latest DagRun state per DAG (cell legend:
  [README](../README.md#what-the-fleet-shows)).
- `plain_reference` shows `none` until first triggered.

## Step 6: run the DAGs

| DAG | Team | Schedule | Instrumentation |
|---|---|---|---|
| `orders_pipeline` | A | `@daily` | Helper: custom span, metrics, OTLP logs |
| `plain_reference` | A | manual | **None at DAG level** — baseline (see below) |
| `data_quality_pipeline` | B | `@daily` | Helper: custom span, metrics, OTLP logs |
| `ml_training_pipeline` | B | `@daily` | Helper: custom span, metrics, OTLP logs |
| `operator_patterns_showcase` | C | manual | Helper + classic-operator hooks, trace-context propagation |
| `platform_smoke` | C | manual | Helper: `platform.smoke.verify` span, metric, OTLP logs |

- DAGs start unpaused. Request sampling when you want to inspect a trace:
  `airflow/trace_sampled:true` in the run conf forces sampling for that
  run (the verifier sends it for the DAGs it checks in Maple).
- Steps 6–7 assume `make up` started **all** teams (Step 4 default). With
  `make up ENV=team-a`, trigger only Team A here and expect `make verify`
  to wait for the other teams' APIs.

```bash
make trigger ENV=team-a DAG=orders_pipeline CONF='{"airflow/trace_sampled":true}'
make trigger ENV=team-b DAG=ml_training_pipeline CONF='{"airflow/trace_sampled":true}'
make trigger ENV=team-c DAG=platform_smoke CONF='{"airflow/trace_sampled":true}'
make trigger ENV=team-c DAG=platform_smoke CONF='{"source":"manual","airflow/trace_sampled":true}'
```

The ML DAG always promotes on its default seed (accuracy 0.81 ≥ 0.80 gate);
trigger with `CONF='{"force_archive":true}'` to exercise its `archive_model`
branch instead.

- `ENV=all` skips deployments that do not declare the DAG. For example,
  `make trigger ENV=all DAG=orders_pipeline` triggers only Team A.

### Baseline: `plain_reference` (no instrumentation)

This DAG uses only the Airflow SDK and standard library. Compare its native
trace with the custom spans in `orders_pipeline`.

```bash
make trigger ENV=team-a DAG=plain_reference CONF='{"airflow/trace_sampled":true}'
```

### Failure path: `platform_smoke` with `fail=true`, then recover

- `fail` is a DAG param: with `true` the task logs an error, records the
  exception on its span, and raises (1 retry, then the run fails).
- `airflow/trace_sampled:true` is Airflow's reserved run conf that forces
  sampling for that run regardless of the configured sampler.

```bash
make trigger ENV=team-c DAG=platform_smoke CONF='{"fail":true,"airflow/trace_sampled":true}'
```

Wait for `make fleet ENV=team-c` to show `failed`. Then run it again without `fail`:

```bash
make trigger ENV=team-c DAG=platform_smoke CONF='{"airflow/trace_sampled":true}'
```

The latest state should return to `success`. Both traces stay in Maple.
See the [recorded results](VERIFICATION.md#failure-and-recovery).

## Step 7: verify end to end

```bash
make verify
```

- The verifier checks Maple and Airflow health. It unpauses and triggers
  every team's DAGs.
- It checks each run for success. Sampled DAGs must have a matching Maple
  root span; `plain_reference` is checked for success only.
- Creates one new run per DAG; takes several minutes. Ends with:

```text
[verify] all teams verified end to end
```

- It does not exercise the `fail=true` path.
- Inspect the same data with the Maple CLI:

```bash
docker exec maple maple services
docker exec maple maple traces -s airflow-team-a --since 15m
read -rp 'Trace ID: ' TRACE_ID
docker exec maple maple trace "$TRACE_ID"
docker exec maple maple logs -s airflow-team-a --trace-id "$TRACE_ID" --since 15m
```

- A `platform_smoke` trace: `dag_run.platform_smoke` →
  `task_run.smoke_test` → `worker.smoke_test` → `platform.smoke.verify`.

## Troubleshooting

| Symptom | Cause | Fix |
|---|---|---|
| `maple-obs` network not found | Maple not started, or network removed | `make maple-up` before `make up` |
| Airflow container unhealthy | Init not finished, or wrong health path | `make logs LOGS_ENV=team-a SERVICE=api-server`; path is `/api/v2/monitor/health` |
| Login fails | Admin values differ from the existing user | Confirm `.env`; changing the password later does not update the user |
| A team shows fewer DAGs | Compose picked up the wrong `DAGS_FOLDER` | `docker compose --env-file .env -f deployments/team-a/compose.yaml config \| grep DAGS_FOLDER` |
| DAGs do not appear | Import error in `dag-processor` | Check processor logs / UI import errors; `python3 -m py_compile dags/team-*/*.py dags/common/*.py` |
| Celery tasks stay queued | Redis, broker URL, or JWT mismatch | Check Redis health, `redis://redis:6379/0`, one shared `AIRFLOW__API_AUTH__JWT_SECRET` |
| Fernet key error | Missing or invalid key | 32-byte url-safe base64; do not rotate after encrypted connections exist |
| Port already in use | Another service holds the host port | Stop it, or change the host port in **both** `deployments/team-X/compose.yaml` and `deployments/teams.yaml` (`port:`/`flower_port:` — the scripts probe the registry ports, Compose publishes the other half; Maple's 4318 is likewise hardcoded in `scripts/maple-up.sh`) |
| Image build fails in pip (Podman compat) | Build container has no DNS/PyPI route through the compat API | Build natively: `podman build -t airflow-maple:3.4.1 -f docker/airflow/Dockerfile docker/airflow` (Step 3) |
| No trace for a manual run | Not sampled, or Maple was down during the run (dropped batches are **not** backfilled) | Re-trigger with `CONF='{"airflow/trace_sampled":true}'` after `make maple-up`; see [Operations](operations.md#if-maple-is-down-telemetry-gaps-are-not-recovered) |

## Teardown

```bash
make down                      # every team
make maple-down                # stops Maple, keeps data and network
```

- To stop only Team A, run `make down ENV=team-a`. To delete its stored data
  too, run `make down ENV=team-a DOWN_ARGS=--volumes` (the script passes
  `--profile celery`, so Team A's `redis-data` volume is removed too when
  that profile was ever enabled).
- Do not run plain `docker compose down` on Maple — it removes the
  `maple-obs` network. Use `make maple-down`.
- Pass `MAPLE_DOWN_ARGS=--volumes` only to wipe telemetry after stopping Airflow
  (`make down` first; `maple-down --volumes` refuses while Airflow
  containers are still attached to `maple-obs`).
- Teardown needs a valid `.env`: the stacks interpolate required secrets
  even on `down`. If `.env` was lost, recreate it from `.env.example`
  with the same Maple/Airflow values the running stacks were started
  with, then run the teardown above — `restart: unless-stopped`
  containers keep coming back until then.
- Volumes are daemon-managed: `airflow-init` runs as root once to chown
  the logs volume to `50000:0`, so expect root/`50000`-owned files
  inside `postgres-db-volume`/`airflow-logs`/`maple-data` if you inspect
  them from the host. Back up via the containers (`docker cp`), as in
  [Operations](operations.md#backup-upgrade-and-key-rotation).
