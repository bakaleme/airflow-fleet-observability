# Maple integration

Connect existing Airflow 3.2+ deployments (tested: 3.4.1) to self-hosted
Maple (the demo stack tracks `ghcr.io/mapletechlabs/maple:latest` and
pulls it on every `make maple-up`; verified against Maple 0.6.4) or
hosted Maple. Fleet-only monitoring needs none of this —
see [SETUP.md](../SETUP.md).

## Airflow prerequisites

Check the environment used by Airflow (and by the workers, if they use a
different image):

```bash
airflow version
python -m pip show opentelemetry-sdk opentelemetry-exporter-otlp-proto-http
```

If both packages are present, skip installation. Otherwise add the extra,
matching the constraint file to your Python minor version (3.12 shown):

```bash
python -m pip install "apache-airflow[otel]==3.4.1" \
  --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-3.4.1/constraints-3.12.txt"
```

Keep these credentials separate:

| Credential | Used by |
|---|---|
| Maple ingest key | Airflow sends telemetry with this write-only key. |
| Maple access token | The dashboard and CLI use this admin token. |
| Airflow API credentials | The fleet script reads DAGs and runs. |

## Self-hosted Maple behind HTTPS

Start Maple on one Linux host with Docker Compose ≥2.24.4 (the team
stacks share services via `extends:`):

```bash
git clone https://github.com/bakaleme/airflow-fleet-observability.git
cd airflow-fleet-observability
[ -f .env ] || cp .env.example .env
chmod 600 .env
python3 -c 'import secrets; print(secrets.token_hex(32)); print(secrets.token_hex(32))'
${EDITOR:-vi} .env
make maple-up
bash scripts/maple-verify.sh
```

Save the first value as `MAPLE_INGEST_KEY` and the second as
`MAPLE_ACCESS_TOKEN` in `.env`. For an existing instance, keep its keys.
Expect `maple-verify: all checks passed.`

Airflow servers need HTTPS. Keep `4318` on loopback and proxy `443` to it:

```nginx
server {
    listen 443 ssl;
    server_name maple.example.com;
    ssl_certificate     /etc/ssl/certs/maple.pem;
    ssl_certificate_key /etc/ssl/private/maple.key;
    location / { proxy_pass http://127.0.0.1:4318; }
}
```

Replace the hostname and certificate paths, then check from a worker:

```bash
sudo nginx -t && sudo systemctl reload nginx
curl -fsS https://maple.example.com/health
```

No Docker? Use [Maple's CLI installer](https://maple.dev/cli/install).
The demo uses the Docker path above.

## Connect one Airflow deployment

Set these on **every** component: API server, scheduler, DAG processor,
triggerer and all workers. Change `OTEL_SERVICE_NAME` for each deployment,
and `deployment.environment.name` if the environment differs.

```dotenv
OTEL_EXPORTER_OTLP_ENDPOINT=https://maple.example.com
OTEL_EXPORTER_OTLP_PROTOCOL=http/protobuf
OTEL_EXPORTER_OTLP_HEADERS=Authorization=Bearer%20YOUR_INGEST_KEY
OTEL_SERVICE_NAME=airflow-analytics
OTEL_RESOURCE_ATTRIBUTES=deployment.environment.name=production
OTEL_TRACES_EXPORTER=otlp_proto_http
OTEL_METRICS_EXPORTER=otlp
OTEL_METRIC_EXPORT_INTERVAL=5000
OTEL_EXPORTER_OTLP_METRICS_TEMPORALITY_PREFERENCE=delta
AIRFLOW__TRACES__OTEL_ON=True
AIRFLOW__METRICS__OTEL_ON=True
AIRFLOW__METRICS__LEGACY_NAMES_ON=False
```

| Setting | Why it matters |
|---|---|
| `OTEL_SERVICE_NAME` | One unique name per deployment. All of its components share it. |
| `OTEL_EXPORTER_OTLP_HEADERS` | Keep `%20`. It encodes the space after `Bearer`. |
| `OTEL_TRACES_EXPORTER` | Airflow defaults traces to gRPC. This forces HTTP. |
| `OTEL_EXPORTER_OTLP_METRICS_TEMPORALITY_PREFERENCE` | Without `delta`, short task counters chart as zero. |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | Base URL only. Exporters add `/v1/traces`, `/v1/metrics` and `/v1/logs`. |

Apply the file with your deployment tool, then restart:

| Platform | Apply |
|---|---|
| systemd | Add `EnvironmentFile=/etc/airflow/otel.env` to each unit drop-in, such as `/etc/systemd/system/airflow-scheduler.service.d/otel.conf`. Run `systemctl daemon-reload` and restart. |
| Compose | Add `env_file: /etc/airflow/otel.env` to each service. Run `docker compose up -d`. |
| Kubernetes | Use `envFrom.secretRef` in each pod template, then roll out. |

Trigger a sample run and wait for it to finish. On the Airflow host, the root
span is sent at the end.

```bash
read -rp 'DAG ID: ' DAG_ID
airflow dags trigger "$DAG_ID" --conf '{"airflow/trace_sampled":true}'
```

On the Maple host, confirm the service and its telemetry:

```bash
docker exec maple maple services
docker exec maple maple traces -s airflow-analytics --since 15m
docker exec maple maple metrics -s airflow-analytics -q airflow.
```

In the dashboard, `dag_run.<dag_id>` has a `task_run` and a `worker` span per
task. For the binary, replace `docker exec maple maple` with `maple`.

Repeat this step for each deployment.

## What appears in the dashboard

Maple builds its views from the telemetry it receives. There is no dashboard
file to edit and nothing to register by hand.

| Dashboard view | Comes from |
|---|---|
| Service list, service map, trace service column | `OTEL_SERVICE_NAME` → `service.name` |
| Environment filter | `OTEL_RESOURCE_ATTRIBUTES` → `deployment.environment.name` |
| Trace names and filters | `dag_run.<dag_id>`, `task_run.<task_id>`, `worker.<task_id>` spans |
| Logs | The helper (or Collector) sending logs with trace and span IDs |
| Metrics | Airflow's native OTel metrics |

- A service appears after its first sampled run exports data. Before that,
  `maple services` and the dashboard show nothing for it.

Useful filters after the first run:

- **Services:** filter by environment, then compare error rate and p95.
- **Traces:** tick **Has error**, or filter by root span `dag_run.<dag_id>`.
  For one exact run, use **Advanced filter** `attr.airflow.dag_run.run_id = "<run_id>"`.
- **Logs:** filter by service and severity; search a trace ID to follow one run.
- **Metrics:** filter by service, then query `airflow.ti.finish` with
  `attr.state = "failed"`. Also useful: `airflow.task.queued_duration` and
  `airflow.scheduler_heartbeat`.

Demo identity values live in `deployments/team-X/compose.yaml`; shared OTLP exporter settings live in `deployments/_common/compose.yaml` (see [DEMO.md](DEMO.md)).

## Task logs

- **Start here (no DAG edits):** use the
  [Collector file log receiver](https://maple.dev/docs/guides/instrumentation-airflow/#logs).
  This is the recommended path for new setups.
- **Logs linked to spans:** only if you also want custom spans, use
  [this helper](../dags/common/observability.py), as the demo does. Copy it
  into your DAG folder, then call it inside each task (or use its
  `task_span()` context manager):

```python
from common.observability import task_span

@task
def run_task():
    with task_span("my.task", tracer=tracer):
        do_the_work()
```

`task_span()` initialises OTLP once per process and flushes via the batch
processors + atexit hook — no per-task flush. Only the classic-operator
`post_execute` hook calls `flush_observability()` directly (see
`dags/team-c/operator_patterns_showcase.py`).
