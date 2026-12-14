#!/usr/bin/env bash
# End-to-end verification for Airflow on Kiri + self-hosted Maple.
#
#   1. Kiri engine checks          (scripts/kiri-check.sh)
#   2. Maple ingest/API checks     (scripts/maple-verify.sh)
#   3. API health on every team's configured port
#   4. Unpause + trigger every team's DAGs (each team owns a different set)
#   5. Poll each triggered DagRun until it reaches `success`
#   6. Wait for the exact dag_run spans of those run IDs in Maple
#      (airflow.dag_id + airflow.dag_run.run_id), then print tables
#      with run states, span counts, trace IDs and dashboard links.
#
# Safe to re-run.  Uses the Kiri socket by default; override DOCKER_HOST only
# when intentionally targeting another engine.
set -euo pipefail

source "$(cd -- "$(dirname -- "$(readlink -f "${BASH_SOURCE[0]}")")" && pwd)/_lib.sh"

usage() { echo "Usage: scripts/verify-all.sh  (end-to-end verification; no arguments)"; }
handle_help usage "$@"
for arg in "$@"; do
    echo "verify-all: unknown argument: $arg" >&2; usage >&2; exit 2
done
MAPLE_DASHBOARD="${MAPLE_DASHBOARD:-http://localhost:4318}"
# Traces are only accepted from this window onwards, so an old run cannot make
# verification pass.  A two-minute buffer absorbs clock/export jitter.
MAPLE_TRACE_START="${MAPLE_TRACE_START:-$(date -u -d '2 minutes ago' +%Y-%m-%dT%H:%M:%SZ)}"

# Team list, ports, Maple service names and DAG sets come from the single
# registry in deployments/teams.yaml (see load_teams call below,
# after the logging helpers are defined).  Each team's Airflow only loads
# its own folder, so verification triggers the DAGs that actually exist
# there.  plain_reference is the deliberate no-telemetry baseline: it is
# run for success, but has no Maple span (absent from trace_dags).
VERIFY_PY="$ROOT/scripts/verify_all.py"
declare -A TRACE_READY=()
declare -A SERVICE_SEEN=()


TRACE_CONF='{"airflow/trace_sampled": true}'

# Timeouts are generous because a cold Celery deployment can take a while.
# Shell-env overrides (seconds); read only by this script, not Compose.
RUN_TIMEOUT="${VERIFY_RUN_TIMEOUT:-900}"
TRACE_TIMEOUT="${VERIFY_TRACE_TIMEOUT:-300}"
HEALTH_TIMEOUT="${VERIFY_HEALTH_TIMEOUT:-180}"
POLL_INTERVAL="${VERIFY_POLL_INTERVAL:-5}"

declare -A RUN_ID=()
declare -A RUN_STATE=()
declare -A TRACE_ID=()
declare -A SPAN_COUNT=()

log()  { printf '[verify] %s\n' "$*"; }
warn() { printf '[verify] WARN: %s\n' "$*" >&2; }
fail() { printf '[verify] FAIL: %s\n' "$*" >&2; exit 1; }
section() { printf '\n== %s ==\n' "$*"; }

load_teams
for team in "${ALL_TEAMS[@]}"; do
    TRACE_READY["$team"]=0
    SERVICE_SEEN["$team"]=0
done

[ -f "$ENV_FILE" ] || fail "missing $ENV_FILE (copy .env.example and fill it in)"
[ -f "$ROOT/scripts/kiri-check.sh" ] || fail "missing scripts/kiri-check.sh"
[ -f "$ROOT/scripts/maple-verify.sh" ] || fail "missing scripts/maple-verify.sh"
[ -f "$VERIFY_PY" ] || fail "missing scripts/verify_all.py"

for cmd in docker curl python3; do
    command -v "$cmd" >/dev/null 2>&1 || fail "required command not found: $cmd"
done

tmpdir="$(mktemp -d)"
trap 'rm -rf "$tmpdir"' EXIT

# --- JSON helpers ----------------------------------------------------------
# Pure parsing/matching helpers live in scripts/verify_all.py (unit-tested
# in tests/test_verify_all.py); bash only orchestrates polling.
# (VERIFY_PY is defined above; TEAMS_FILE defaults inside load_teams.)

# --- Docker / Compose helpers ------------------------------------------------

declare -A DC_CID=()
dc_exec() {
    local deploy="$1"
    local service="$2"
    shift 2
    local key="$deploy/$service"
    local cid="${DC_CID[$key]:-}"
    if [[ -z "$cid" ]]; then
        cid="$(compose "$deploy" ps -q "$service" | head -1)"
        [[ -n "$cid" ]] && DC_CID["$key"]="$cid"
    fi
    if [[ -n "$cid" ]] && docker exec "$cid" "$@"; then
        return 0
    fi
    # Stale/missing container: refresh the cache and retry via compose.
    cid="$(compose "$deploy" ps -q "$service" | head -1)"
    [[ -n "$cid" ]] && DC_CID["$key"]="$cid"
    compose "$deploy" exec -T "$service" "$@"
}

fetch_runs() {
    local deploy="$1"
    local dag="$2"
    local dest="$3"
    # Prefer the scheduler (as documented), fall back to the API server when
    # the scheduler container is unavailable but the API server is not.
    if dc_exec "$deploy" scheduler airflow dags list-runs "$dag" -o json \
        >"$dest" 2>"${dest}.err"; then
        return 0
    fi
    dc_exec "$deploy" api-server airflow dags list-runs "$dag" -o json \
        >"$dest" 2>"${dest}.err"
}

# --- Step 1: container engine ------------------------------------------------
section "Container engine"
if [[ "$DOCKER_HOST" == *"kiri"* ]]; then
    bash "$ROOT/scripts/kiri-check.sh"
    log "Kiri checks passed"
else
    docker version --format 'client={{.Client.Version}} server={{.Server.Version}}' >/dev/null \
        || fail "docker engine is not reachable"
    log "Docker engine check passed"
fi

# --- Step 2: Maple ingest ----------------------------------------------------
section "Maple ingest and API"
bash "$ROOT/scripts/maple-verify.sh" &
maple_verify_pid=$!

# --- Step 3: Airflow API health ---------------------------------------------
section "Airflow API health"
# Round-robin like Step 5: probe every unready deployment once per tick so
# one slow-to-boot team cannot delay the others past a shared deadline.
health_deadline=$((SECONDS + HEALTH_TIMEOUT))
unready=("${ALL_TEAMS[@]}")
while ((SECONDS < health_deadline)) && (( ${#unready[@]} > 0 )); do
    remaining=()
    for deploy in "${unready[@]}"; do
        url="http://localhost:${API_PORT[$deploy]}/api/v2/monitor/health"
        # HTTP 200 alone is not enough: every component in the health body
        # (metadatabase, scheduler, ...) must report status=healthy.
        if body="$(curl -fsS --noproxy '*' --max-time 5 "$url" 2>/dev/null)" \
            && printf '%s' "$body" | python3 "$VERIFY_PY" health >/dev/null 2>&1; then
            log "$deploy healthy at $url (all components healthy; ${body:0:120})"
        else
            remaining+=("$deploy")
        fi
    done
    unready=("${remaining[@]+"${remaining[@]}"}")
    (( ${#unready[@]} == 0 )) && break
    if ((SECONDS < health_deadline)); then
        sleep 2
    fi
done
for deploy in "${unready[@]+"${unready[@]}"}"; do
    compose "$deploy" ps >&2 || true
    compose "$deploy" logs --tail=60 api-server >&2 || true
    fail "$deploy API did not become healthy at http://localhost:${API_PORT[$deploy]}/api/v2/monitor/health within ${HEALTH_TIMEOUT}s"
done

# Join the background Maple checks before triggering anything.
if ! wait "$maple_verify_pid"; then
    fail "Maple ingest and API checks failed"
fi
log "Maple checks passed"

# --- Step 4: unpause + trigger each team's DAGs ------------------------------
section "Triggering DAGs"

unpause_dag() {
    local deploy="$1" dag="$2" attempt out=""
    for ((attempt = 1; attempt <= 20; attempt++)); do
        if out="$(dc_exec "$deploy" api-server airflow dags unpause "$dag" 2>&1)"; then
            log "$deploy: $dag unpaused"
            return 0
        fi
        if grep -qiE 'does not exist|not found|no dag' <<<"$out"; then
            break
        fi
        sleep 3
    done
    printf '%s\n' "$out" >&2
    return 1
}

# Assign IDs before triggering. Concurrent manual runs cannot satisfy this check.
batch="$(python3 -c 'import uuid; print(uuid.uuid4().hex)')"
# Assign every run ID up front; workers below only unpause+trigger.
for deploy in "${ALL_TEAMS[@]}"; do
    for dag in ${DAGS[$deploy]}; do
        RUN_ID["$deploy/$dag"]="verify__${batch}__${deploy}__${dag}"
        RUN_STATE["$deploy/$dag"]="queued"
    done
done

# Pre-warm the container-id cache in this shell so background trigger
# subshells inherit it instead of resolving per dc_exec call.
for deploy in "${ALL_TEAMS[@]}"; do
    for svc in scheduler api-server; do
        cid="$(compose "$deploy" ps -q "$svc" | head -1)"
        [[ -n "$cid" ]] && DC_CID["$deploy/$svc"]="$cid"
    done
done

trigger_one_dag() {
    local deploy="$1" dag="$2" run_id="$3" rc_file="$4"
    log "$deploy: preparing $dag"
    if ! unpause_dag "$deploy" "$dag"; then
        echo unpause >"$rc_file"
        return 0
    fi
    if ! dc_exec "$deploy" api-server airflow dags trigger "$dag" \
        --run-id "$run_id" --conf "$TRACE_CONF" >/dev/null; then
        echo trigger >"$rc_file"
        return 0
    fi
    echo ok >"$rc_file"
    log "$deploy: $dag -> $run_id"
}

# Unpause+trigger each DAG in parallel chunks (bounded at 8), mirroring
# the Step 5 fetch pattern: ordering only matters within a DAG. The
# whole in-flight chunk is triggered before a failure is reported;
# run IDs are unique per batch, so re-running after a failure is safe.
trigger_keys=()
for deploy in "${ALL_TEAMS[@]}"; do
    for dag in ${DAGS[$deploy]}; do
        trigger_keys+=("$deploy/$dag")
    done
done
i=0
while (( i < ${#trigger_keys[@]} )); do
    chunk_end=$((i + 8))
    (( chunk_end > ${#trigger_keys[@]} )) && chunk_end=${#trigger_keys[@]}
    pids=()
    chunk_keys=()
    while (( i < chunk_end )); do
        key="${trigger_keys[i]}"
        chunk_keys+=("$key")
        trigger_one_dag "${key%%/*}" "${key#*/}" "${RUN_ID[$key]}" \
            "$tmpdir/trigger-${key%%/*}-${key#*/}.rc" &
        pids+=($!)
        i=$((i + 1))
    done
    for pid in "${pids[@]}"; do
        wait "$pid" || true
    done
    for key in "${chunk_keys[@]}"; do
        deploy="${key%%/*}"
        dag="${key#*/}"
        rc="$(cat "$tmpdir/trigger-${deploy}-${dag}.rc" 2>/dev/null || true)"
        case "$rc" in
            ok) ;;
            unpause) fail "$deploy: could not unpause $dag" ;;
            trigger) fail "$deploy: could not trigger $dag (${RUN_ID[$key]})" ;;
            *) fail "$deploy: trigger worker died before recording an outcome for $dag (${RUN_ID[$key]})" ;;
        esac
    done
done

# --- Step 5: wait for success ------------------------------------------------
section "Waiting for DagRuns"

# Poll all pending DagRuns round-robin — each round checks every unfinished
# run once, so the total wait is bounded by RUN_TIMEOUT overall (not per DAG).
# Container IDs were pre-warmed before Step 4, so background fetch
# subshells inherit the cache instead of resolving per fetch.
declare -A RUN_LAST_STATE=()
run_failures=0
step5_deadline=$((SECONDS + RUN_TIMEOUT))
pending=()
for deploy in "${ALL_TEAMS[@]}"; do
    for dag in ${DAGS[$deploy]}; do
        pending+=("$deploy/$dag")
    done
done
while ((SECONDS < step5_deadline)) && (( ${#pending[@]} > 0 )); do
    remaining=()
    i=0
    while (( i < ${#pending[@]} )); do
        if ((SECONDS >= step5_deadline)); then
            remaining+=("${pending[@]:i}")
            break
        fi
        # Fetch this chunk of pending runs in parallel (bounded at 8);
        # per-key tmpfiles keep results separate, parsing stays serial.
        chunk_end=$((i + 8))
        (( chunk_end > ${#pending[@]} )) && chunk_end=${#pending[@]}
        pids=()
        chunk_keys=()
        while (( i < chunk_end )); do
            key="${pending[i]}"
            chunk_keys+=("$key")
            fetch_runs "${key%%/*}" "${key#*/}" "$tmpdir/runs-${key%%/*}-${key#*/}.json" &
            pids+=($!)
            i=$((i + 1))
        done
        for pid in "${pids[@]}"; do
            wait "$pid" || true
        done
        for key in "${chunk_keys[@]}"; do
            deploy="${key%%/*}"
            dag="${key#*/}"
            runs="$tmpdir/runs-${deploy}-${dag}.json"
            state=""
            if [[ -s "$runs" ]]; then
                state="$(python3 "$VERIFY_PY" runs-state "${RUN_ID[$key]}" <"$runs" 2>/dev/null || true)"
            fi
            if [[ -n "$state" && "$state" != "${RUN_LAST_STATE[$key]:-}" ]]; then
                log "$deploy/$dag ${RUN_ID[$key]}: $state"
                RUN_LAST_STATE["$key"]="$state"
            fi
            case "$state" in
                success)
                    RUN_STATE["$key"]="success"
                    continue
                    ;;
                failed)
                    RUN_STATE["$key"]="failed"
                    continue
                    ;;
            esac
            remaining+=("$key")
        done
    done
    pending=("${remaining[@]+"${remaining[@]}"}")
    (( ${#pending[@]} == 0 )) && break
    if ((SECONDS < step5_deadline)); then
        sleep "$POLL_INTERVAL"
    fi
done
for key in "${pending[@]+"${pending[@]}"}"; do
    RUN_STATE["$key"]="timeout"
done
for deploy in "${ALL_TEAMS[@]}"; do
    for dag in ${DAGS[$deploy]}; do
        if [[ "${RUN_STATE["$deploy/$dag"]:-}" != "success" ]]; then
            warn "$deploy/$dag did not succeed (state=${RUN_LAST_STATE["$deploy/$dag"]:-${RUN_STATE["$deploy/$dag"]:-pending}})"
            run_failures=$((run_failures + 1))
        fi
    done
done

# --- Step 6: wait for Maple services and spans --------------------------------
section "Maple traces"

maple_has_service() {
    local svc="$1"
    docker exec maple maple --format json services 2>/dev/null \
        | python3 "$VERIFY_PY" maple-services "$svc" >/dev/null 2>&1
}

maple_latest_trace() {
    local deploy="$1"
    local svc="${MAPLE_SERVICE[$deploy]}"
    local dag
    local -a expected=()
    for dag in ${TRACE_DAGS[$deploy]}; do
        expected+=("$dag" "${RUN_ID["$deploy/$dag"]:-}")
    done
    # --span-name puts Maple in individual-span mode with full attributes
    # (airflow.dag_id / airflow.dag_run.run_id); its substring filter is only
    # a coarse pre-filter -- verify_all.py then requires exact dag_id AND
    # the specific run_id triggered above for every DAG.
    docker exec maple maple --format json traces \
        --service "$svc" --span-name 'dag_run.' --start "$MAPLE_TRACE_START" --limit 100 2>/dev/null \
        | python3 "$VERIFY_PY" maple-pick "${expected[@]}"
}

trace_failures=0
trace_deadline=$((SECONDS + TRACE_TIMEOUT))
while ((SECONDS < trace_deadline)); do
    all_ready=1
    for deploy in "${ALL_TEAMS[@]}"; do
        [[ "${TRACE_READY[$deploy]}" == "1" ]] && continue
        svc="${MAPLE_SERVICE[$deploy]}"
        if [[ "${SERVICE_SEEN[$deploy]:-0}" != "1" ]]; then
            if ! maple_has_service "$svc"; then
                all_ready=0
                continue
            fi
            SERVICE_SEEN["$deploy"]=1
        fi
        if line="$(maple_latest_trace "$deploy")" && [[ -n "$line" ]]; then
            IFS=$'\t' read -r trace_id span_count <<<"$line"
            TRACE_ID["$deploy"]="$trace_id"
            SPAN_COUNT["$deploy"]="$span_count"
            TRACE_READY["$deploy"]=1
            log "$deploy: $svc has spans (trace ${trace_id:0:12}…)"
        else
            all_ready=0
        fi
    done
    ((all_ready == 1)) && break
    sleep "$POLL_INTERVAL"
done

for deploy in "${ALL_TEAMS[@]}"; do
    if [[ "${TRACE_READY[$deploy]}" != "1" ]]; then
        warn "${MAPLE_SERVICE[$deploy]} is missing one or more expected DAG run spans"
        trace_failures=$((trace_failures + 1))
    fi
done
if ((trace_failures > 0)); then
    docker exec maple maple services >&2 2>&1 || true
fi

# --- Summary table -----------------------------------------------------------
section "Verification summary"
printf '%-8s %-24s %-10s %s\n' "TEAM" "DAG" "STATE" "RUN ID"
for deploy in "${ALL_TEAMS[@]}"; do
    for dag in ${DAGS[$deploy]}; do
        printf '%-8s %-24s %-10s %s\n' \
            "$deploy" "$dag" "${RUN_STATE["$deploy/$dag"]:-missing}" \
            "${RUN_ID["$deploy/$dag"]:-no-run}"
    done
done

echo
printf '%-8s %-21s %-14s %-6s %-34s %s\n' \
    "TEAM" "API" "MAPLE SVC" "ROOTS" "LATEST TRACE ID" "DASHBOARD"
for deploy in "${ALL_TEAMS[@]}"; do
    trace="${TRACE_ID[$deploy]:-none}"
    if [[ "$trace" == "none" ]]; then
        dashboard="n/a"
    else
        dashboard="${MAPLE_DASHBOARD}/#/traces/${trace}"
    fi
    printf '%-8s %-21s %-14s %-6s %-34s %s\n' \
        "$deploy" \
        "http://localhost:${API_PORT[$deploy]}" \
        "${MAPLE_SERVICE[$deploy]}" \
        "${SPAN_COUNT[$deploy]:-0}" \
        "$trace" \
        "$dashboard"
done

if ((run_failures > 0 || trace_failures > 0)); then
    fail "$run_failures DagRun failure(s), $trace_failures Maple trace failure(s)"
fi

log "all teams verified end to end"
