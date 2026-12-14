# Setup

**Start here: fleet monitoring.** It needs only Python and reachable
Airflow APIs — no Maple, Docker or OpenTelemetry. Two optional paths
follow for Maple integration and the full local demo.

## Quick start: fleet monitoring only

Needs: Python 3.12+, an Airflow API URL and token (or username/password)
per deployment.

```bash
git clone https://github.com/bakaleme/airflow-fleet-observability.git
cd airflow-fleet-observability
bash helpers/setup.sh   # checks Python; scaffolds a mode-600 .env (safe to re-run)
export AIRFLOW_FLEET_DEPLOYMENTS=analytics
export AIRFLOW_ANALYTICS_API_URL=https://analytics-airflow.example.com
export AIRFLOW_ANALYTICS_TOKEN=...        # or AIRFLOW_ANALYTICS_USERNAME/PASSWORD
python3 scripts/fleet_status.py
```

Write base URLs without `/api/v2`. The same variables can live in `.env`
instead of exports (exported values win).

**Expected result:** your deployment row with `STATUS ok` and one cell per
DAG (latest run state); exit 0. `unreachable` means that API could not be
read (others still appear); exit 1 if any deployment is unreachable, 2 on
configuration errors. Connection problems? Diagnose per deployment, or
check the whole setup:

```bash
bash helpers/check_connection.sh   # API + auth per deployment, with a hint
bash helpers/doctor.sh             # Python, .env, fleet, Docker/Maple (optional paths warn only)
```

```bash
python3 scripts/fleet_status.py --layout list
python3 scripts/fleet_status.py --tag ml --exclude-dag 'scratch_*'
python3 scripts/fleet_status.py --json
```

Matrix legend: [README](README.md#what-the-fleet-shows). More
deployments, authentication order, filters and proxies:
[Operations](docs/operations.md).

## Optional: connect Airflow to Maple

For traces, metrics and logs from your existing Airflow servers in Maple,
follow [Maple integration](docs/maple-integration.md): one env block on
every component, restart, trigger a sampled run, confirm the service in
Maple. Needs Airflow 3.2+ with the `otel` extra and a Maple instance
(hosted ingest URL, or self-hosted — the demo path below runs one).

**Expected result:** your service (e.g. `airflow-analytics`) listed in
Maple with `dag_run.<dag_id>` traces and `airflow.*` metrics.

## Optional: complete Docker demo

Needs Docker Compose ≥2.24.4, `curl`, `make`, Python 3.12+, and host
ports 4318/8080–8082/5555–5556 free. Full walkthrough:
[DEMO.md](docs/DEMO.md). Short version:

```bash
git clone https://github.com/bakaleme/airflow-fleet-observability.git
cd airflow-fleet-observability
bash helpers/setup.sh   # checks prerequisites; creates .env (mode 600) if missing
python3 -c 'import secrets; print(secrets.token_hex(32)); print(secrets.token_hex(32))'
${EDITOR:-vi} .env      # set MAPLE_INGEST_KEY / MAPLE_ACCESS_TOKEN to the two printed values (≥16 chars, different)
make maple-up && make up && make verify
```

`make maple-up` pulls the latest Maple image every run
(`pull_policy: always`); the first Airflow build takes a few minutes.
`make up` generates `AIRFLOW_FERNET_KEY` and `AIRFLOW_JWT_SECRET` when
they are still placeholders, so no extra step is needed for those.

**Expected result:** `[verify] all teams verified end to end`; Maple UI
at <http://localhost:4318>. Teardown: `make down && make maple-down`
(add `DOWN_ARGS=--volumes` / `MAPLE_DOWN_ARGS=--volumes` to wipe data).

## Reference

- [Maple integration](docs/maple-integration.md) — OTel env, per-platform
  apply (systemd/Compose/Kubernetes), TLS, dashboard views, task logs.
- [Operations](docs/operations.md) — credential precedence, custom
  fleets, backup, upgrade, key rotation, troubleshooting.
- [Maple's Airflow guide](https://maple.dev/docs/guides/instrumentation-airflow/)
  — the upstream documentation for the env block.
- `helpers/setup.sh` / `helpers/check_connection.sh` / `helpers/doctor.sh`
  — first-run scaffold, per-deployment auth check, full diagnostics.
