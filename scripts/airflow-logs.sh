#!/usr/bin/env bash
# Tail logs for one service in one Airflow deployment.
set -euo pipefail

source "$(cd -- "$(dirname -- "$(readlink -f "${BASH_SOURCE[0]}")")" && pwd)/_lib.sh"

usage() {
    cat <<'EOF'
Usage: scripts/airflow-logs.sh <team> [service]   (teams: deployments/teams.yaml)

Services: api-server, scheduler, dag-processor, triggerer, worker,
          worker-1, worker-2, flower, postgres, redis, airflow-init

Example:
  scripts/airflow-logs.sh team-a api-server
  scripts/airflow-logs.sh team-b worker
EOF
}




main() {
    handle_help usage "$@"
    if (( $# > 2 )); then
        usage >&2; exit 2
    fi
    local target="${1:-}"
    local service="${2:-scheduler}"

    load_teams
    case "$target" in
        "") usage >&2; exit 2 ;;
        *) valid_team "$target" || { usage >&2; exit 2; } ;;
    esac

    compose "$target" logs --tail=200 -f "$service"
}

main "$@"
