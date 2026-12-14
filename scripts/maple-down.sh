#!/usr/bin/env bash
# Stop the self-hosted Maple stack.
# Default: stop the container, keep the data volume and the maple-obs network.
# --volumes: run `compose down -v`, deleting the container, network and data volume.
set -euo pipefail

source "$(cd -- "$(dirname -- "$(readlink -f "${BASH_SOURCE[0]}")")" && pwd)/_lib.sh"
COMPOSE_FILE="$ROOT/compose/maple/compose.yaml"

usage() {
    cat <<'EOF'
Usage: scripts/maple-down.sh [--volumes]

  (no flag)   Stop the Maple container. Data volume and maple-obs network are kept.
  --volumes   Remove the container, the maple-obs network and the maple-data volume.
              This deletes all telemetry. Refuses to run while any non-Maple
              container is still attached to maple-obs: stop the Airflow
              stacks first (make down).
EOF
}

handle_help usage "$@"

REMOVE_VOLUMES=0
for arg in "$@"; do
    case "$arg" in
        --volumes) REMOVE_VOLUMES=1 ;;
        *) echo "maple-down: unknown argument: $arg" >&2; usage >&2; exit 2 ;;
    esac
done

[ -f "$COMPOSE_FILE" ] || { echo "maple-down: missing $COMPOSE_FILE" >&2; exit 1; }
[ -f "$ENV_FILE" ] || { echo "maple-down: missing $ENV_FILE (see SETUP.md)" >&2; exit 1; }

if [ "$REMOVE_VOLUMES" -eq 1 ]; then
    # The maple-obs network is owned by this project but shared with the
    # Airflow stacks; Docker cannot remove it while they are attached.
    attached="$(docker network inspect maple-obs --format '{{range .Containers}}{{.Name}} {{end}}' 2>/dev/null || true)"
    others=""
    for name in $attached; do
        [ "$name" = maple ] || others="$others $name"
    done
    if [ -n "$others" ]; then
        echo "ERROR: containers still attached to the maple-obs network:$others" >&2
        echo "Stop the Airflow stacks first (make down), then re-run: make maple-down MAPLE_DOWN_ARGS=--volumes" >&2
        exit 1
    fi
    echo "Removing Maple container, maple-obs network and maple-data volume..."
    maple_compose down --volumes --remove-orphans
    echo "Maple removed, including telemetry data."
else
    echo "Stopping Maple (data volume and maple-obs network are kept)..."
    maple_compose stop
    echo "Maple stopped. Start it again with scripts/maple-up.sh."
fi
