# Handoff: Airflow Fleet Observability

For reviewers and maintainers taking over this repository. Everything below
is checkable against the current tree (14 Dec 2026):
run `make check`, `make verify`, or read the cited
files directly.

## 1. The biggest question, answered up front

**This is a demo/POC that proves Airflow fleet visibility plus Maple
observability — not a production-ready monitoring platform.** It was built
to answer one question well: *can one read-only CLI and one self-hosted
Maple instance cover several Airflow servers, each running different DAGs?*

See §7 for limitations and what production would still need.

## 2. Architecture

```mermaid
flowchart LR
    subgraph Host["One demo host (verified on Kiri, Podman compat and a stock Docker Engine)"]
        A["team-a Airflow :8080<br/>LocalExecutor<br/>orders_pipeline, plain_reference"]
        B["team-b Airflow :8081<br/>CeleryExecutor + Flower :5555<br/>data_quality_pipeline, ml_training_pipeline"]
        C["team-c Airflow :8082<br/>CeleryExecutor + Flower :5556<br/>operator_patterns_showcase, platform_smoke"]
        M["Maple :4318 (loopback)<br/>one embedded store<br/>service per team via OTEL_SERVICE_NAME"]
        A -->|"OTLP/HTTP traces+metrics+logs"| M
        B -->|"OTLP/HTTP traces+metrics+logs"| M
        C -->|"OTLP/HTTP traces+metrics+logs"| M
    end
    W["Workstation<br/>scripts/fleet_status.py<br/>read-only REST (GET + POST /auth/token when no bearer token is configured)"]
    W -->|"latest DagRun per DAG, per API"| A
    W --> B
    W --> C
    U["Engineer<br/>Maple UI / maple CLI"] --> M
```

Deployment facts:

- Each team is a Compose project (`airflow-team-a/b/c`) mounting the
  repo `dags/` read-only at `/opt/airflow/dags` but loading **only** its
  folder via `AIRFLOW__CORE__DAGS_FOLDER=/opt/airflow/dags/team-X`;
  `PYTHONPATH=/opt/airflow/dags` makes the shared `common` package
  (in `dags/common/`) importable.
- Identity in Maple comes from OTel resource attributes set once per team
  in `deployments/team-X/compose.yaml`:
  `OTEL_SERVICE_NAME=airflow-team-a` and
  `deployment.environment.name=team-a`. Nothing is registered by hand;
  a service appears after its first sampled run exports. Each Compose
  file also sets the same `service.name` inside `OTEL_RESOURCE_ATTRIBUTES`
  (plus `service.version`/`vcs.repository.url.full`); for helper-built
  resources `OTEL_SERVICE_NAME` wins over that attr, else
  `airflow-unknown`. `deployment_environment()` takes the first
  non-empty `deployment.environment.name`, while
  `_resource_attributes()` is last-wins.
- All published ports bind `127.0.0.1`. Inter-container OTLP is plaintext
  on the private `maple-obs` network only; real multi-host setups use
  HTTPS on 443 in front of Maple (see `SETUP.md`).

## 3. Function implementation highlights

### `fetch_deployments()` / `fetch_deployment()` — `scripts/fleet_status.py`

- `fetch_deployments(names)` preserves input order via `pool.map`, so
  output is deterministic regardless of which server answers first.
- `fetch_deployment()` resolves the base URL
  (`AIRFLOW_<NAME>_API_URL` from env/`.env`, else `http://localhost:<port>`
  from `deployments/teams.yaml` — static team-a/b/c ports if the registry
  is unreadable), obtains a token (see §4 Auth row), pages
  `GET /api/v2/dags`, filters by tag/exclude **before** run lookups, then
  fetches the latest run per selected DAG concurrently.
- Failure isolation is structural: any deployment-level failure becomes a
  `reachable=False` row (`?` cells, exit 1 overall); a per-DAG lookup
  failure marks only that DAG `?` (JSON rows carry a compact `error`
  label such as `HTTPError 503`). Known/used tokens and configured
  passwords are redacted from deployment error strings (other errors
  carry only var names, types or HTTP codes), and secrets never appear
  in row fields. Token refresh lives in `_RefreshingGetJson`: once,
  lock-guarded, per attempted token (the token argument callers pass is
  ignored in favour of its current token); if the refreshed token is
  unchanged the original error is re-raised without retry. Exit codes:
  0 if no deployment is unreachable (a per-DAG `?` alone still exits 0),
  1 if any row is unreachable, 2 on `FleetStatusError`/usage errors.
  `--json` prints `{"generated_at": …, "deployments": [rows]}`. With
  tag/exclude filters, reachable deployments left with no DAGs are
  dropped (unreachable kept); if none remain and not `--json`, prints
  `No DAGs matched the filter.` to stderr and returns 0. `build_rows`
  strips URL userinfo from the displayed `api` field.

### Step 5 polling — `scripts/verify-all.sh` (bash driver)

- `verify_all.py` modes: `runs-state`, `health`, `maple-services`,
  `maple-pick`, `teams`; exits 0 ok / 2 usage / 3 not-yet-matched-or-
  unparseable. `verify-all.sh` Steps 1–6: engine checks, Maple
  ingest/API, API health, unpause+trigger (parallel chunks ≤8, trigger
  single-attempt), run polling, Maple spans + summary.
- Polls every pending DagRun round-robin through per-DAG temp files
  (parallel chunks of ≤8) every `POLL_INTERVAL` (5s) until each exact
  run ID reports `success` or `failed`, or the overall `RUN_TIMEOUT`
  (900s) `SECONDS`-based deadline passes. Failures are tallied after
  the Step 5 loop, but the script continues through Step 6 and the
  summary and only fails at the very end if any run/trace failure was
  tallied; Step 6 (span checks) runs regardless of the Step 5 outcome.
  State comes from `scripts/verify_all.py runs-state`, which matches
  the run ID **exactly** — a newer run of the same DAG cannot satisfy it.
- After success, the verifier independently requires, per trace-expected
  DAG, a span with exact `airflow.dag_id` (or the equivalent
  `dag_run.<dag>` span-name) **and** exact `airflow.dag_run.run_id`,
  plus `spanName=dag_run.<dag>` and a `traceId`
  (`scripts/verify_all.py maple-pick`); `verify-all.sh` also passes
  `--start $MAPLE_TRACE_START` (default: 2 minutes before script start)
  to the `maple` CLI — the Python matcher itself is time-agnostic.
  `plain_reference` is the deliberate no-helper baseline: run-state
  only, no span expectation (its sampled run still yields a native
  Airflow trace — see below).

### `task_span()` — `dags/common/observability.py`

Context manager owning the whole custom-span lifecycle: initializes the
OTLP log pipeline once per PID *before* opening the span via the caller's
tracer (traces/metrics exporters remain Airflow's), sets attributes
(starting with `deployment.environment.name`),
records exceptions and marks the span failed on error (re-raising unchanged
so Airflow retries as usual), and records the task duration in its
`finally` when a histogram is passed. `duration_labels` without a
histogram raises `ValueError` before init; caller attributes/labels may
override `deployment.environment.name`. Duration is recorded in ms in
`finally` only if the span opened — even when the task failed. Export
is batched — `task_span` itself never flushes per task (the showcase
BashOperator `post_execute` hook calling `flush_observability()` is the
explicit exception); the atexit hook flushes at process exit.
Initialisation failure is retried at most once a minute per PID rather
than disabling logging for the process lifetime, and a successful
install logs one INFO line in the task log file so "never initialised"
is distinguishable from export failures (SDK queue-full drops and
export failures log warnings of their own).

### `_ensure_otlp_handlers()` — `dags/common/observability.py`

Attaches one `LoggingHandler` per logger (`""` and `airflow.task`) bound
to this PID's `LoggerProvider`, idempotently. It runs on every init call
where this PID's provider was built (`_LOGGER_PROVIDER is not None`),
because Airflow reapplies logging config per task (dropping earlier
handlers) and because handlers inherited across `fork()` still point at
the parent's provider, whose export thread does not survive the fork.
An emit-once filter prevents duplicate records when a record propagates
through both loggers.

Airflow's **native** traces/metrics need none of this: `plain_reference`
proves a helper-free DAG still produces a native trace. The helper adds
Python-log bridging to OTLP (with trace/span correlation) and custom spans.

## 4. Behaviour and gaps by area

| Area | Current behaviour | Gap |
|---|---|---|
| Auth: expiry/refresh | Token acquired per deployment fetch (precedence: per-deployment token-file > global token-file > per-deployment static token > global static token; only if none yields a token are credentials used as a pair—per-deployment only if both are set, else the global pair, never mixed—and exchanged at `POST /auth/token`). On HTTP 401/403 mid-fetch the token is refreshed once (thread-safe) and the request retried, unless the refreshed token is unchanged, in which case the original error surfaces (Airflow answers an expired bearer token with 403, a missing one with 401); `AIRFLOW_<NAME>_TOKEN_FILE` / `AIRFLOW_API_TOKEN_FILE` point at a file holding the current token (written by your IdP tooling), re-read on each acquisition (initial + refresh) — that is how external OIDC expiry is renewed | A second 401/403 on DAG-list fetch surfaces as `unreachable` (during per-DAG run lookups only that DAG is marked `?`); external OIDC tokens are only as good as their env source/file |
| API calls: retries/timeouts/pagination | Per-request `--timeout` (default 5s); transient GET failures (connection/timeout, HTTP 429/502/503/504) retry up to 3 attempts with exponential backoff + jitter (POST token exchange is not retried); `/api/v2/dags` paginated 100/page to 10,000; DAG run lookups concurrent (8-worker pool per deployment); in-flight HTTP bounded globally by a 16-request semaphore; remaining pages fetched in parallel (8-worker pool per deployment) when `total_entries` is parseable and the first page was full, sequentially otherwise; `Retry-After` honoured on 429/503 (delta-seconds or HTTP-date) as `max(backoff, min(value, 30s))`, unparseable values ignored; direct-origin GETs reuse pooled
keep-alive connections (proxied origins stay on one-shot urllib) | No per-host request-rate limiting (per-deployment concurrency ≤8 by pool design; 16 in flight globally; 429/`Retry-After` absorb overload) — a large fleet still scans each API once per invocation |
| Fleet polling isolation | A dead/slow deployment is isolated as `reachable=False` (others proceed subject to the 8-worker / 16-request bounds); order preserved; exit 1 if any unreachable | `make fleet` is one-shot polling-by-hand, no watch mode |
| DAG triggering idempotency | Verifier assigns a unique run ID per batch (`verify__<uuid>__…`) before triggering; verifier unpause retries ≤20× (3s) and its trigger call is single-attempt (parallel chunks of ≤8, failure reported after the chunk); manual `scripts/airflow-trigger.sh` retries trigger failures ≤20× (3s) (undeployed DAGs skipped under `all`) | No dedupe—no `--run-id` is supplied, so a server-side-success/client-error can duplicate on retry or manual re-run (harmless here) |
| Run monitoring states | `success`/`failed` terminal for that run; remaining runs keep polling to the 900s overall deadline; failures tallied at end | No stuck-run detection beyond timeout |
| Maple unavailable | Airflow tasks are unaffected (OTLP export is async/batch); exporter/Maple-side drops are invisible to DAGs | Telemetry loss is silent by design of OTLP batching; no local spool |
| OTLP export buffering/retries | Traces queue in Airflow's SDK batch provider (upstream—not configured here; the helper's log pipeline uses `BatchLogRecordProcessor`); `task_span` performs no per-task flush (atexit flush at exit; the classic-operator `post_execute` hook flushes explicitly); metric export 5s interval (demo) | Queue overflow drops spans; no disk buffer |
| Verification cleanup/recovery | Re-runnable: Airflow API health checked before unpause/trigger (after engine/Maple checks), unpause is idempotent, run IDs unique per batch, trace window start excludes stale spans | Old verify runs accumulate in Airflow/Maple (no cleanup); a failed verify leaves DAGs unpaused (their normal state here) |
| Scalability 20–50 deployments | Registry-driven (one `teams.yaml` entry per team); 8-worker pools per deployment, global 16-request in-flight bound, pagination to 10k DAGs/deployment; stub-benchmarked at 50 deployments × 10 DAGs (550 requests): 1.9s at 50ms stub latency, 7.2s at 200ms (semaphore-bound) | Untested against 20–50 real servers; output table width and API load at 50 servers are the first things to re-check |

Secret handling throughout: credentials come from env/`.env` (gitignored,
mode 600 in the demo), are never printed, and are redacted from errors;
Compose refuses to start without the Fernet/JWT/admin variables; Maple
ingest key (write-only, exporters) is distinct from the Maple access
token (dashboard/CLI).

## 5. Configuration and deployment setup

**Single source of truth:** `deployments/teams.yaml` — team name, API
port, Flower port, executor, Maple service (environment = team name, set in each Compose file), DAGs and
trace-expected DAGs. `scripts/verify-all.sh`, `scripts/fleet_status.py`
defaults and every shell entrypoint (`airflow-up/down/logs/trigger`)
consume it; `TeamsRegistryTests` pin it against the Compose files, DAG
folders and docs tables.

**Environment variables** (see `.env.example` for the annotated list):

| Group | Variables |
|---|---|
| Maple | `MAPLE_INGEST_KEY`, `MAPLE_ACCESS_TOKEN`, `MAPLE_OTLP_ENDPOINT`, `MAPLE_NETWORK_EXTERNAL` |
| Airflow secrets | `AIRFLOW_FERNET_KEY`, `AIRFLOW_JWT_SECRET`, `AIRFLOW_ADMIN_USERNAME/PASSWORD/EMAIL` (all required by Compose) |
| Fleet CLI per deployment | `AIRFLOW_<NAME>_API_URL`, `AIRFLOW_<NAME>_TOKEN`, `AIRFLOW_API_TOKEN` (global), `AIRFLOW_<NAME>_TOKEN_FILE`, `AIRFLOW_API_TOKEN_FILE` (global), `AIRFLOW_<NAME>_USERNAME/PASSWORD`, `AIRFLOW_<NAME>_EXECUTOR` (name uppercased, `-`→`_`) |
| Fleet selection/filters | `AIRFLOW_FLEET_DEPLOYMENTS`, `AIRFLOW_FLEET_TAGS`, `AIRFLOW_FLEET_EXCLUDE_DAGS` (CLI flags `--tag/--exclude-dag` are added to the env filters) |
| OTel (per deployment, in Compose) | `OTEL_SERVICE_NAME`, `OTEL_RESOURCE_ATTRIBUTES` (incl. `deployment.environment.name`), `OTEL_EXPORTER_OTLP_ENDPOINT/HEADERS`, `OTEL_TRACES_EXPORTER=otlp_proto_http` (Airflow defaults to gRPC; Maple speaks HTTP), `AIRFLOW__TRACES__OTEL_ON`, `AIRFLOW__METRICS__OTEL_ON`, `OTEL_EXPORTER_OTLP_PROTOCOL`, `OTEL_METRICS_EXPORTER`, `OTEL_METRIC_EXPORT_INTERVAL`, `OTEL_EXPORTER_OTLP_METRICS_TEMPORALITY_PREFERENCE`, `AIRFLOW__METRICS__LEGACY_NAMES_ON` |
| Verify shell knobs | `VERIFY_RUN_TIMEOUT` (900s), `VERIFY_TRACE_TIMEOUT` (300s), `VERIFY_HEALTH_TIMEOUT` (180s), `VERIFY_POLL_INTERVAL` (5s), `CHECK_TIMEOUT` (5s; `helpers/check_connection.sh` per-deployment timeout), plus path overrides `ENV_FILE` (default `.env`; relative values are repo-relative) and `TEAMS_FILE` (default `deployments/teams.yaml`; shell-only via `_lib.sh`—`fleet_status.py` ignores it and reads `deployments/teams.yaml`, falling back to built-in team-a/b/c defaults if unreadable), `MAPLE_DASHBOARD` (default `http://localhost:4318`; summary dashboard links) and `MAPLE_TRACE_START` (default: 2 minutes ago, ISO-8601 UTC; earliest accepted span time) — shell-side knobs, none read by Compose except `IMAGE` (local Airflow image tag; shell/make-level, see `.env.example`) (`ENV_FILE` is also honoured by `fleet_status.py`) |

**Run it:** `docs/DEMO.md` (one-host demo: `make maple-up && make up`,
then `make fleet` / `make trigger …`), `SETUP.md` (fleet-only quick start first; Maple and demo paths
link onward), `docs/maple-integration.md`, `docs/operations.md`.

**Proof built in:** `make check` (224 tests + compile/shell/Compose checks + ruff + ty + version-consistency asserts), `make verify`
(end-to-end on the demo host), `make media` (regenerates all GIFs in
`docs/media/` from `media-src/fframes/{team-demo,fleet-cli}/` via
`scripts/render-media.sh`; requires cargo and ffmpeg (nasm only when a
binary must be rebuilt from source); when a release
binary is missing or fails its timeline check, it cleans `ffmpeg-sys-fframes` and builds with
`FFMPEG_FORCE_BUILD=1` as a workaround for fframes#192; `FFRAMES_NASM_PREFIX`
(a prefix containing `nasm` or `bin/nasm`) and `RUSTFLAGS` override the nasm
location and cargo flags when needed, and a `-L native=<prefix>` in
`RUSTFLAGS` also derives `LD_LIBRARY_PATH` for the runtime runs), and the
weekly/manual `live-smoke` GitHub workflow on stock Docker Engine, which
pins the exact triggered run ID through API success to its Maple root span. Recorded evidence: `docs/VERIFICATION.md`.

## 6. Repository map

| Path | What |
|---|---|
| `scripts/fleet_status.py` | The fleet CLI (the product surface) |
| `scripts/verify_all.py` + `scripts/verify-all.sh` | Verification helpers + driver |
| `dags/common/observability.py` | Optional OTLP log/custom-span helper |
| `dags/team-{a,b,c}/` | Demo DAGs per owning team |
| `deployments/teams.yaml`, `deployments/team-*/`, `deployments/_common/` | Registry + Compose stacks (shared services in `_common/`, pulled in via `extends:` — verified with Compose 2.24.4, 2.40.3 and 5.8.1; team-a keeps the celery services behind the `celery` profile) |
| `compose/maple/` | Self-hosted Maple stack |
| `docker/airflow/` | Airflow image (digest-pinned base; hash-pinned `requirements.txt`) |
| `scripts/airflow-*.sh`, `scripts/maple-*.sh`, `scripts/build-image.sh`, `scripts/render-media.sh`, `scripts/kiri-check.sh` (+ shared `scripts/_lib.sh`) | Operator entrypoints |
| `helpers/` | First-run setup/diagnostics: `setup.sh` (prerequisite checks + `.env` scaffold), `check_connection.sh` (per-deployment API/auth), `doctor.sh` (aggregate diagnostics; Maple section delegates to `scripts/maple-verify.sh`) |
| `media-src/fframes/{team-demo,fleet-cli}/`, `docs/media/`, `docs/screenshots/` | fframes GIF projects + rendered GIFs + captured screenshots (regenerate with `make media`) |
| `tests/` | 224 tests (CLI 97, observability/DAG contracts 68, verifier 59) |
| `.github/workflows/`, `.github/dependabot.yml` | CI (`make check`) and weekly/manual `live-smoke` on stock Docker Engine; dependency-update config |
| `Makefile`, `.env.example`, `pyproject.toml`, `LICENSE` | Entrypoints for `check`/`verify`/`media`/`fleet` etc.; annotated env template; ruff gate config; MIT license |
| `README.md`, `SETUP.md`, `HANDOFF.md`, `docs/DEMO.md`, `docs/VERIFICATION.md`, `docs/preview.md`, `docs/maple-integration.md`, `docs/operations.md`, `media-src/README.md` | User/setup/handoff docs; demo walkthrough; dated recorded evidence; stills preview; Maple integration/operations references; media-regeneration notes |

## 7. Known limitations (accepted, documented)

- Log helper imports the public `…http.log_exporter` path (exporter-http
  ≥1.46); the private shim it replaces is slated for removal upstream
  (open-telemetry/opentelemetry-python#5995) — fallback retained.
- Collector is the recommended log path for new setups; the helper is for
  span-linked logs/custom spans.
- Lint gate is deliberately scoped (ruff `E4,E7,E9,F,I,UP,RUF,B`; `ty` only
  on the stdlib scripts).
- The Airflow base image is pinned by exact version tag **and digest**;
  Maple floats on `ghcr.io/mapletechlabs/maple:latest` with
  `pull_policy: always`, so every `make maple-up` refreshes it (and
  prints the resolved image ID);
  the postgres/redis datastores float on their major tag but are
  digest-pinned in `_common/compose.yaml` (refresh tag+digest together).
  A cached Airflow base image is reused until removed by hand
  or refreshed with `FORCE_PULL=1 make build`, which re-pulls by digest and,
  when `docker buildx imagetools` is available, verifies the pulled image's
  config digest against the registry manifest before building (otherwise
  warns and continues on tag presence alone; the pull itself is by digest
  ref). `IMAGE` overrides the built tag (default
  `airflow-maple:3.4.1`).
- Evidence decay is managed by process, not code: verification transcripts
  and snapshots are dated; refresh with `make verify` plus the DEMO Step 6
  `fail=true`/recovery exercise, re-capture `docs/screenshots/team-*.png`,
  then `make media` (monthly habit) and
  shrink the “not tested” list only by testing.
- One Maple instance with one embedded store and one access token: no HA,
  retention, alerting or per-user access.
- Entrypoints assume a Linux host with bash ≥4 and GNU coreutils
  (`readlink -f`, `date -d`); macOS/BSD behaviour is unverified (documented
  in DEMO prerequisites, not ported).
