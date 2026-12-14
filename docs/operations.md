# Operations

Fleet authentication, custom fleets, backup/upgrade and troubleshooting
for the setup paths in [SETUP.md](../SETUP.md). Maple integration itself
is in [Maple integration](maple-integration.md).

## Fleet authentication precedence

Token files are checked first (`AIRFLOW_<NAME>_TOKEN_FILE`, then global
`AIRFLOW_API_TOKEN_FILE`), then static tokens (`AIRFLOW_<NAME>_TOKEN`,
then global `AIRFLOW_API_TOKEN`), then `AIRFLOW_<NAME>_USERNAME` and
`AIRFLOW_<NAME>_PASSWORD`, then shared `AIRFLOW_ADMIN_USERNAME` and
`AIRFLOW_ADMIN_PASSWORD`. Any token wins over username/password. The
script reads `.env`; exported values win. Token files are re-read on
each token acquisition (initial + refresh) — use one when an external
tool rotates OIDC tokens.

Standard `http_proxy`/`https_proxy` environment variables are honoured for
remote deployments; loopback deployments always bypass the proxy.

## Custom fleets

Several deployments, token prompts per server:

```bash
export AIRFLOW_FLEET_DEPLOYMENTS=analytics,etl,ml
export AIRFLOW_ANALYTICS_API_URL=https://analytics-airflow.example.com
export AIRFLOW_ETL_API_URL=https://etl-airflow.example.com
export AIRFLOW_ML_API_URL=https://ml-airflow.example.com
for name in ANALYTICS ETL ML; do
    read -rsp "$name API token: " token
    echo
    export "AIRFLOW_${name}_TOKEN=$token"
done
unset token
python3 scripts/fleet_status.py
```

Per-deployment credentials (when servers do not share one admin account):
set `AIRFLOW_<NAME>_USERNAME`/`AIRFLOW_<NAME>_PASSWORD` — a deployment uses
its pair only when both are set, otherwise the global pair. Deployment
display names upper-case with `-`→`_` (`team-a` → `AIRFLOW_TEAM_A_*`).

Optional env filters (CLI `--tag`/`--exclude-dag` add to these):

```bash
export AIRFLOW_FLEET_TAGS=team:data,ml
export AIRFLOW_FLEET_EXCLUDE_DAGS=scratch_*,backfill_*
```

`--tag` and `--exclude-dag` filter DAGs. A deployment with no matching DAG
is left out; an unreachable deployment stays visible.

- **`STATUS: ok`** means the DAG list was read. `unreachable` means it was
  not; other deployments still appear.
- **`FAILED`** counts DAGs whose latest run failed. It can be non-zero
  while `STATUS` is `ok`.
- **Matrix cells:** see [README legend](../README.md#what-the-fleet-shows).
- **Repeating view:** wrap any command in your shell's `watch` (for example
  `watch -n 30 make fleet`); each run re-reads config and tokens. There is
  no built-in watch mode.

## Backup, upgrade and key rotation

From the repo root on the Maple host:

```bash
mkdir -p backups
make maple-down
docker cp maple:/data "backups/maple-data-$(date +%Y%m%d)"
make maple-up
```

Stop Maple before copying. For the binary, back up `~/.maple/data` while it
is stopped. The demo stack tracks `ghcr.io/mapletechlabs/maple:latest`
with `pull_policy: always`, so every `make maple-up` pulls the newest
Maple and prints the resolved image ID — back up `/data` first (above)
before upgrading, and pin a specific tag/digest in
`compose/maple/compose.yaml` only to freeze a version. Rotate exposed
keys and restart affected services.

## If Maple is down: telemetry gaps are not recovered

Airflow itself is unaffected — OTLP export is asynchronous/batch, so
tasks run and succeed while Maple is unreachable (verified live: a
sampled run during a Maple stop reached `success`). What happens to the
telemetry exported in that window:

- Each exporter retries briefly, then drops the batch, logging
  `Failed to export spans/logs/metrics batch due to timeout, max retries
  or shutdown` in the task/scheduler logs. Those lines bound the gap.
- There is **no store-and-forward**: nothing is spooled to disk for
  later replay (only the SDKs' bounded in-memory batch queues, at
  framework defaults — this repo does not enlarge or persist them).
  Spans, logs and metric points from the outage are lost permanently;
  when Maple returns, only new telemetry flows. There is no backfill.
- Recover with `make maple-up`, then re-trigger a sampled run to mark
  the boundary. Data already in Maple's `maple-data` volume is
  unaffected by stop/start cycles (plain `make maple-down` stops the
  container and keeps the volume; only `--volumes` deletes it).

## Troubleshooting

| Symptom | Check |
|---|---|
| Timeout or TLS error | Test `/health` from the worker. Check DNS, port `443` and CA trust. |
| Ingest `401` | Update the key in the Bearer header and restart the exporters. |
| Dashboard `401` | Use the Maple access token, not the ingest key. |
| Fleet `401` or `404` | Check the Airflow token and base URL. |
| Missing trace | Wait for the run to finish. Check sampling and `otlp_proto_http`. |
| Gap in traces while Maple was down | Telemetry during the outage was dropped, not spooled (no backfill) | Restart Maple (`make maple-up`) and re-trigger a sampled run; bound the gap by the `Failed to export … batch` log lines — see [If Maple is down](#if-maple-is-down-telemetry-gaps-are-not-recovered) |
| Missing worker spans | Check the worker environment and packages, not just the scheduler. |
| Two deployments appear together | Give every component a distinct `OTEL_SERVICE_NAME`. |
| Task counters are zero | Set `...TEMPORALITY_PREFERENCE=delta` on workers too. |
