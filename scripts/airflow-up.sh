#!/usr/bin/env bash
# Bring up one or all Airflow deployments and wait for the API health endpoint.
# Remote-server mode: set MAPLE_NETWORK_EXTERNAL=false in .env so Compose
# creates a local maple-obs network instead of requiring the shared external
# network created by Maple, and point MAPLE_OTLP_ENDPOINT at the remote Maple.
set -euo pipefail

source "$(cd -- "$(dirname -- "$(readlink -f "${BASH_SOURCE[0]}")")" && pwd)/_lib.sh"
ENV_EXAMPLE="$ROOT/.env.example"
export IMAGE="${IMAGE:-airflow-maple:3.4.1}"

usage() {
    cat <<'EOF'
Usage: scripts/airflow-up.sh [<team>|all]   (teams: deployments/teams.yaml)

Ensures .env exists (never overwrites it), starts the selected Compose
deployment(s), and waits for each API server health endpoint.
EOF
}


# Validate one .env secret: mode "required" exits 1 with a generator
# hint when unset/placeholder; mode "warn" prints one WARNING line
# instead.  Extra arguments are additional placeholder literals.
validate_env_value() {
    local key="$1" mode="$2" detail="$3"
    shift 3
    local value is_placeholder=false extra
    value="$(read_env "$key")"
    case "$value" in
        replace-* | CHANGE_ME*) is_placeholder=true ;;
    esac
    for extra in "$@"; do
        if [[ "$value" == "$extra" ]]; then
            is_placeholder=true
        fi
    done
    if [[ "$mode" == "required" ]]; then
        if [[ -z "$value" ]]; then
            echo "ERROR: $key is not set in $ENV_FILE (required; Compose will refuse to start)." >&2
            echo "Generate one with:" >&2
            echo "  $detail" >&2
            exit 1
        fi
        if [[ "$is_placeholder" == true ]]; then
            echo "ERROR: $key is still a placeholder in $ENV_FILE." >&2
            echo "Generate one with:" >&2
            echo "  $detail" >&2
            exit 1
        fi
    elif [[ -z "$value" || "$is_placeholder" == true ]]; then
        echo "WARNING: $detail" >&2
    fi
}

ensure_env() {
    local created=false generated
    if [[ -e "$ENV_FILE" && ! -f "$ENV_FILE" ]]; then
        echo "ERROR: $ENV_FILE exists but is not a regular file." >&2
        exit 1
    fi
    if [[ ! -f "$ENV_FILE" ]]; then
        if [[ ! -f "$ENV_EXAMPLE" ]]; then
            echo "ERROR: neither $ENV_FILE nor $ENV_EXAMPLE exists." >&2
            exit 1
        fi
        cp "$ENV_EXAMPLE" "$ENV_FILE"
        created=true
    fi
    # Tighten a pre-existing loose .env too (it holds real secrets).
    chmod 600 "$ENV_FILE"

    # Generate Airflow secrets when unset or still placeholders.  This keeps
    # the documented flow working after `cp .env.example .env`, where only
    # the Maple values are filled in by hand.  Real keys are never touched.
    generated="$(python3 - "$ENV_FILE" <<'PY'
import base64
import os
import pathlib
import secrets
import sys

path = pathlib.Path(sys.argv[1])
lines = path.read_text().splitlines()
values = {
    "AIRFLOW_FERNET_KEY": base64.urlsafe_b64encode(os.urandom(32)).decode(),
    "AIRFLOW_JWT_SECRET": secrets.token_urlsafe(48),
}
generated = []
for key, value in values.items():
    prefix = key + "="
    for index, line in enumerate(lines):
        stripped = line.strip()
        if stripped.startswith("export "):
            stripped = stripped[7:]
        if not stripped.startswith(prefix):
            continue
        current = stripped[len(prefix):].strip().strip("'\"")
        if not current or current.startswith("replace-") or current == "CHANGE_ME":
            indent = line[: len(line) - len(line.lstrip())]
            lines[index] = f"{indent}{key}={value}"
            generated.append(key)
        break
    else:
        lines.append(f"{key}={value}")
        generated.append(key)
if generated:
    path.write_text("\n".join(lines) + "\n")
print(",".join(generated))
PY
)"
    if [[ "$created" == true ]]; then
        echo "Created $ENV_FILE from .env.example and generated Airflow secrets."
        echo "Set MAPLE_INGEST_KEY / MAPLE_ACCESS_TOKEN from the Maple stack before relying on telemetry."
    elif [[ -n "$generated" ]]; then
        echo "Generated missing Airflow secrets in $ENV_FILE: $generated"
    fi

    validate_env_value AIRFLOW_FERNET_KEY required "python3 -c 'import base64,os; print(base64.urlsafe_b64encode(os.urandom(32)).decode())'"
    validate_env_value AIRFLOW_JWT_SECRET required "python3 -c 'import secrets; print(secrets.token_urlsafe(48))'"
    validate_env_value MAPLE_INGEST_KEY warn "MAPLE_INGEST_KEY is missing or still a placeholder; OTLP exports will be rejected by Maple."
    validate_env_value AIRFLOW_ADMIN_PASSWORD warn "AIRFLOW_ADMIN_PASSWORD is unset or still the demo default; change it in $ENV_FILE before exposing the UI." admin
}


wait_for_api_healthy() {
    local port="$1" body
    # HTTP 200 alone is not enough: every component in the health body
    # (metadatabase, scheduler, ...) must report status=healthy, exactly
    # as verify-all.sh Step 3 checks.  Otherwise 'Airflow is up' could
    # declare success on an API whose scheduler is unhealthy.
    body="$(curl -fsS --max-time 5 --noproxy '*' "http://localhost:${port}/api/v2/monitor/health" 2>/dev/null)" || return 1
    printf '%s' "$body" | python3 "$ROOT/scripts/verify_all.py" health >/dev/null 2>&1
}

wait_for_apis() {
    # Round-robin like verify-all Step 3: probe every unready deployment
    # once per 2s tick (60 ticks) so one slow-to-boot team cannot delay
    # the others. Still-unready teams get ps/logs dumps and return 1.
    local -a unready=("$@")
    local attempt=0 env port
    local -a remaining=()
    while (( attempt < 60 )) && (( ${#unready[@]} > 0 )); do
        attempt=$((attempt + 1))
        remaining=()
        for env in "${unready[@]}"; do
            port="${API_PORT[$env]}"
            if wait_for_api_healthy "$port"; then
                echo "  $env API is healthy on http://localhost:${port}"
            else
                remaining+=("$env")
            fi
        done
        unready=("${remaining[@]+"${remaining[@]}"}")
        if (( ${#unready[@]} > 0 && attempt < 60 )); then
            sleep 2
        fi
    done
    if (( ${#unready[@]} > 0 )); then
        for env in "${unready[@]}"; do
            echo "ERROR: $env API did not become healthy on port ${API_PORT[$env]}." >&2
            compose "$env" ps >&2 || true
            compose "$env" logs --tail=80 api-server >&2 || true
        done
        return 1
    fi
}

ensure_image() {
    if docker image inspect "$IMAGE" >/dev/null 2>&1; then
        echo "Image $IMAGE already present (run 'make build' to rebuild it after Dockerfile or requirements.txt changes)."
        return 0
    fi
    echo "Image $IMAGE not found; building it..."
    IMAGE="$IMAGE" bash "$ROOT/scripts/build-image.sh"
}



main() {
    handle_help usage "$@"
    if (( $# > 1 )); then
        usage >&2; exit 2
    fi
    local target="${1:-all}"
    local targets=()

    load_teams
    resolve_targets "$target" || { usage >&2; exit 2; }
    targets=("${TARGETS[@]}")

    require_compose_floor
    ensure_env
    ensure_image

    # Shell environment wins over .env (the same precedence Compose
    # interpolation uses); read shell-first so this script's branching
    # and banner agree with what Compose actually renders.  The
    # normalized values are exported back so Compose sees exactly them.
    local maple_network_external maple_otlp_endpoint
    maple_network_external="${MAPLE_NETWORK_EXTERNAL:-$(read_env MAPLE_NETWORK_EXTERNAL)}"
    maple_network_external="${maple_network_external:-true}"
    maple_network_external="$(printf '%s' "$maple_network_external" | tr '[:upper:]' '[:lower:]')"
    case "$maple_network_external" in
        true | yes | 1) maple_network_external=true ;;
        false | no | 0) maple_network_external=false ;;
        *)
            echo "ERROR: MAPLE_NETWORK_EXTERNAL='$maple_network_external' is not a boolean (use true/false; yes/no also accepted)" >&2
            exit 1
            ;;
    esac
    export MAPLE_NETWORK_EXTERNAL="$maple_network_external"
    maple_otlp_endpoint="${MAPLE_OTLP_ENDPOINT:-$(read_env MAPLE_OTLP_ENDPOINT)}"
    maple_otlp_endpoint="${maple_otlp_endpoint:-http://maple:4318}"
    export MAPLE_OTLP_ENDPOINT="$maple_otlp_endpoint"

    if [[ "$maple_network_external" == "true" ]]; then
        if ! docker network inspect maple-obs >/dev/null 2>&1; then
            echo "ERROR: external network 'maple-obs' not found." >&2
            echo "Start the Maple stack first (make maple-up) so Airflow can reach $maple_otlp_endpoint." >&2
            exit 1
        fi
    else
        echo "MAPLE_NETWORK_EXTERNAL=false: Compose will create a local 'maple-obs' network."
        if (( ${#targets[@]} > 1 )); then
            echo "WARN: remote-network mode with ${#targets[@]} deployments on one host: they share the fixed-name 'maple-obs' network. Remote mode is intended for one deployment per server; prefer MAPLE_NETWORK_EXTERNAL=true with a self-hosted Maple here." >&2
        fi
    fi

    local env
    for env in "${targets[@]}"; do
        echo "Starting Airflow deployment: $env"
        compose "$env" up -d
    done

    wait_for_apis "${targets[@]}"

    local admin_user admin_password
    admin_user="$(read_env AIRFLOW_ADMIN_USERNAME)"
    admin_user="${admin_user:-admin}"
    admin_password="$(read_env AIRFLOW_ADMIN_PASSWORD)"
    admin_password="${admin_password:-admin}"

    echo
    echo "Airflow is up:"
    for env in "${targets[@]}"; do
        printf '  %-7s UI/API: http://localhost:%s\n' "$env" "${API_PORT[$env]}"
    done
    printf '  admin username: %s\n' "$admin_user"
    if [[ "$admin_password" == "admin" ]]; then
        echo "  admin password: admin (demo default — change in .env)"
    else
        echo "  admin password: (configured in .env)"
    fi
    for env in "${targets[@]}"; do
        if [[ -n "${FLOWER_PORT[$env]:-}" ]]; then
            printf '  %-7s Flower: http://localhost:%s\n' "$env" "${FLOWER_PORT[$env]}"
        fi
    done
    echo "  Maple OTLP:     $maple_otlp_endpoint"
    echo "  Note: the wait above covers API health only (scheduler/worker components must all report healthy in the API response); run 'make verify' for the full end-to-end check."
}

main "$@"
