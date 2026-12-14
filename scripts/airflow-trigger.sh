#!/usr/bin/env bash
# Trigger a DAG in one or all Airflow deployments using `airflow dags trigger`.
set -euo pipefail

source "$(cd -- "$(dirname -- "$(readlink -f "${BASH_SOURCE[0]}")")" && pwd)/_lib.sh"

usage() {
    cat <<'EOF'
Usage: scripts/airflow-trigger.sh <team|all> <dag_id> [conf-json]   (teams: deployments/teams.yaml)

Each team owns different DAGs.  With ``all``, deployments that do not
declare the DAG are skipped.

Example:
  scripts/airflow-trigger.sh team-a orders_pipeline
  scripts/airflow-trigger.sh team-c platform_smoke '{"fail":false}'
  scripts/airflow-trigger.sh all orders_pipeline
EOF
}


trigger_one() {
    local env="$1"
    local dag_id="$2"
    local conf="${3:-}"
    local allow_missing="${4:-false}"
    local attempt output=""

    local -a trigger_args=(airflow dags trigger "$dag_id")
    [[ -n "$conf" ]] && trigger_args+=(--conf "$conf")
    for attempt in $(seq 1 20); do
        if output="$(compose "$env" exec -T api-server "${trigger_args[@]}" 2>&1)"; then
            printf '%s\n' "$output"
            return 0
        fi
        if [[ "$allow_missing" == "true" ]] && grep -qiE 'does not exist|not found|no dag' <<<"$output"; then
            echo "  $dag_id is not deployed in $env; skipping"
            return 2   # skipped-missing: caller distinguishes from triggered
        fi
        sleep 3
    done

    echo "ERROR: failed to trigger $dag_id in $env after 20 attempts:" >&2
    printf '%s\n' "$output" >&2
    return 1
}



main() {
    handle_help usage "$@"
    if (( $# > 3 )); then
        usage >&2; exit 2
    fi
    load_teams
    if [[ "$#" -lt 2 ]]; then
        usage >&2
        exit 2
    fi

    local target="$1"
    local dag_id="$2"
    [[ -n "$dag_id" ]] || { usage >&2; exit 2; }
    local conf="${3:-}"
    local targets=()

    resolve_targets "$target" || { usage >&2; exit 2; }
    targets=("${TARGETS[@]}")

    if [[ -n "$conf" ]]; then
        if ! python3 -m json.tool <<<"$conf" >/dev/null 2>&1; then
            echo "ERROR: conf is not valid JSON: $conf" >&2
            exit 2
        fi
    fi

    local env allow_missing=false
    [[ "$target" == "all" ]] && allow_missing=true
    local triggered=0 rc=0
    for env in "${targets[@]}"; do
        echo "Triggering $dag_id in $env"
        rc=0
        trigger_one "$env" "$dag_id" "$conf" "$allow_missing" || rc=$?
        case "$rc" in
            0) triggered=$((triggered + 1)) ;;
            2) ;;   # not deployed here; keep going
            *) exit "$rc" ;;
        esac
    done
    if (( triggered == 0 )); then
        echo "ERROR: $dag_id was not triggered in any deployment (check the DAG id and the teams in deployments/teams.yaml)" >&2
        exit 1
    fi
}

main "$@"
