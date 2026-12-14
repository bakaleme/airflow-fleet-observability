#!/usr/bin/env bash
# Start the self-hosted Maple stack and wait for health.  The image
# floats on :latest with pull_policy: always, so every run pulls the
# newest Maple before starting; the resolved image ID is printed.
set -euo pipefail

source "$(cd -- "$(dirname -- "$(readlink -f "${BASH_SOURCE[0]}")")" && pwd)/_lib.sh"
COMPOSE_FILE="$ROOT/compose/maple/compose.yaml"
HEALTH_TIMEOUT=180
CONTAINER="maple"

die() { echo "maple-up: $*" >&2; exit 1; }

usage() {
    cat <<'EOF'
Usage: scripts/maple-up.sh

Starts the Maple stack (compose/maple) and waits for health.
EOF
}

handle_help usage "$@"
for arg in "$@"; do
    echo "maple-up: unknown argument: $arg" >&2; usage >&2; exit 2
done

[ -f "$ENV_FILE" ] || die "missing $ENV_FILE (see SETUP.md)"
[ -f "$COMPOSE_FILE" ] || die "missing $COMPOSE_FILE"
# The file holds the Maple admin token: tighten it like the other entrypoints.
chmod 600 "$ENV_FILE" || die "could not tighten $ENV_FILE to mode 600"

MAPLE_INGEST_KEY="${MAPLE_INGEST_KEY:-$(read_env MAPLE_INGEST_KEY)}"
MAPLE_ACCESS_TOKEN="${MAPLE_ACCESS_TOKEN:-$(read_env MAPLE_ACCESS_TOKEN)}"

[ -n "${MAPLE_INGEST_KEY:-}" ] || die "MAPLE_INGEST_KEY is not set in $ENV_FILE"
[ -n "${MAPLE_ACCESS_TOKEN:-}" ] || die "MAPLE_ACCESS_TOKEN is not set in $ENV_FILE"
case "$MAPLE_INGEST_KEY" in
    replace-*|CHANGE_ME*) die "MAPLE_INGEST_KEY is still a placeholder in $ENV_FILE" ;;
esac
case "$MAPLE_ACCESS_TOKEN" in
    replace-*|CHANGE_ME*) die "MAPLE_ACCESS_TOKEN is still a placeholder in $ENV_FILE" ;;
esac
[ "${#MAPLE_INGEST_KEY}" -ge 16 ] || die "MAPLE_INGEST_KEY must be at least 16 characters"
[ "${#MAPLE_ACCESS_TOKEN}" -ge 16 ] || die "MAPLE_ACCESS_TOKEN must be at least 16 characters"
[ "$MAPLE_INGEST_KEY" != "$MAPLE_ACCESS_TOKEN" ] || die "MAPLE_INGEST_KEY and MAPLE_ACCESS_TOKEN must differ (write-only ingest key vs admin token)"
command -v curl >/dev/null 2>&1 || die "curl is required to probe Maple health on the host"
require_compose_floor


maple_compose up -d

echo "Waiting up to ${HEALTH_TIMEOUT}s for $CONTAINER to become healthy..."
deadline=$((SECONDS + HEALTH_TIMEOUT))
status="unknown"
while [ "$SECONDS" -lt "$deadline" ]; do
    status="$(docker inspect --format '{{.State.Status}}' "$CONTAINER" 2>/dev/null || true)"
    case "$status" in
        exited|dead)
            echo "Maple entered state: $status" >&2
            docker logs --tail 80 "$CONTAINER" >&2 || true
            exit 1
            ;;
    esac
    # The image has no HTTP client, so probe the published port from the host.
    if curl -fsS --noproxy '*' --max-time 2 http://localhost:4318/health >/dev/null 2>&1; then
        echo "Maple is healthy."
        image_id="$(docker image inspect --format '{{.Id}}' ghcr.io/mapletechlabs/maple:latest 2>/dev/null || true)"
        [ -n "$image_id" ] && echo "  Image:      $image_id"
        echo "  Dashboard:  http://localhost:4318"
        echo "  OTLP (host): http://localhost:4318"
        echo "  OTLP (containers on maple-obs): http://maple:4318"
        exit 0
    fi
    sleep 2
done

echo "Timed out after ${HEALTH_TIMEOUT}s waiting for $CONTAINER (last container state: ${status:-unknown})" >&2
docker logs --tail 80 "$CONTAINER" >&2 || true
exit 1
