#!/usr/bin/env bash
# Stop one or all Airflow deployments.  Volumes are kept unless --volumes is given.
set -euo pipefail

source "$(cd -- "$(dirname -- "$(readlink -f "${BASH_SOURCE[0]}")")" && pwd)/_lib.sh"

usage() {
    cat <<'EOF'
Usage: scripts/airflow-down.sh [<team>|all] [--volumes]   (teams: deployments/teams.yaml)

  --volumes   also remove named volumes (Postgres, Redis, Airflow logs)
EOF
}




main() {
    handle_help usage "$@"
    load_teams
    local target="all"
    local remove_volumes="false"
    local arg
    local target_count=0

    for arg in "$@"; do
        case "$arg" in
            all) target="$arg"; target_count=$((target_count + 1)) ;;
            --volumes) remove_volumes="true" ;;
                *) valid_team "$arg" && target="$arg" || { usage >&2; exit 2; }; target_count=$((target_count + 1)) ;;
        esac
    done
    if (( target_count > 1 )); then
        echo "airflow-down: give exactly one target (a team or 'all'), got $target_count" >&2
        usage >&2
        exit 2
    fi

    resolve_targets "$target" || { usage >&2; exit 2; }
    local targets=("${TARGETS[@]}")

    local env
    for env in "${targets[@]}"; do
        echo "Stopping Airflow deployment: $env"
        if [[ "$remove_volumes" == "true" ]]; then
            # --profile celery (a global flag, before the subcommand) so
            # team-a's redis-data volume (only declared under that
            # profile) is modeled and removed too.
            compose "$env" --profile celery down --remove-orphans --volumes
        else
            compose "$env" down --remove-orphans
        fi
    done

    if [[ "$remove_volumes" == "true" ]]; then
        echo "Named volumes for the selected deployments were removed."
    else
        echo "Named volumes were kept. Use --volumes to remove them."
    fi
}

main "$@"
