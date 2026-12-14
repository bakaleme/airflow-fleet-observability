#!/usr/bin/env bash
# First-run scaffold: check prerequisites and create .env from the
# example when missing.  Safe to re-run: an existing .env is never
# overwritten (only tightened to mode 600), and no other files change.
# Fleet-only monitoring needs only the Python check to pass.
set -u

source "$(cd -- "$(dirname -- "$(readlink -f "${BASH_SOURCE[0]}")")" && pwd)/../scripts/_lib.sh"

usage() { echo "Usage: helpers/setup.sh  (prerequisite checks + .env scaffold; no arguments)"; }
handle_help usage "$@"
for arg in "$@"; do
    echo "setup: unknown argument: $arg" >&2
    usage >&2
    exit 2
done

fail=0

if python3_ok; then
    echo "OK python3 $(python3_version) (>= 3.12)"
else
    echo "FAIL python3 >= 3.12 not found (fleet CLI requirement)" >&2
    fail=1
fi

if command -v docker >/dev/null 2>&1; then
    compose_ver="$(compose_version)"
    if [ -z "$compose_ver" ]; then
        echo "WARN docker found but Docker Compose version unknown (Compose plugin missing?) — demo paths need Compose ≥2.24.4" >&2
    else
        echo "OK docker found ($compose_ver) — only needed for the demo/self-hosted Maple paths"
        version_at_least "$compose_ver" 2.24.4
        case $? in
            1) echo "WARN Docker Compose $compose_ver is older than 2.24.4 (demo team stacks require Compose 2.24.4+)" >&2 ;;
            2) echo "WARN Docker Compose version '$compose_ver' not parsed (demo paths need ≥2.24.4)" >&2 ;;
        esac
    fi
    if ! docker version >/dev/null 2>&1; then
        echo "WARN docker CLI found but no engine reachable (docker version failed) — demo paths need a running engine" >&2
    fi
else
    echo "SKIP docker not found — fine for fleet-only monitoring"
fi

# curl and make are only needed by the demo/Maple paths (health probes
# and the make targets the docs use); fleet-only monitoring does not.
command -v curl >/dev/null 2>&1 || echo "WARN curl not found — needed by the demo/Maple paths (host health probes)" >&2
command -v make >/dev/null 2>&1 || echo "WARN make not found — the docs drive the demo with make targets" >&2

if [ -e "$ENV_FILE" ] && [ ! -f "$ENV_FILE" ]; then
    echo "FAIL $ENV_FILE exists but is not a regular file — point ENV_FILE at a file path" >&2
    exit 1
fi
if [ -f "$ENV_FILE" ]; then
    echo "OK $ENV_FILE already exists (left untouched)"
else
    if [ ! -f "$ROOT/.env.example" ]; then
        echo "FAIL $ROOT/.env.example is missing — cannot scaffold $ENV_FILE" >&2
        exit 1
    fi
    if ! cp "$ROOT/.env.example" "$ENV_FILE"; then
        echo "FAIL could not create $ENV_FILE (does its parent directory exist and allow writes?)" >&2
        exit 1
    fi
    if ! chmod 600 "$ENV_FILE"; then
        echo "FAIL created $ENV_FILE but could not set mode 600" >&2
        exit 1
    fi
    echo "OK created $ENV_FILE from .env.example (mode 600) — fill in your values"
fi

mode="$(stat -c %a "$ENV_FILE" 2>/dev/null || stat -f %Lp "$ENV_FILE" 2>/dev/null || echo '?')"
if [ "$mode" != "600" ] && [ "$mode" != "?" ]; then
    if chmod 600 "$ENV_FILE"; then
        echo "OK tightened $ENV_FILE permissions to 600 (was $mode)"
    else
        echo "FAIL could not tighten $ENV_FILE permissions to 600 (was $mode)" >&2
        fail=1
    fi
fi

leftovers="$(grep -oE '^[A-Z][A-Z0-9_]*=replace-with-' "$ENV_FILE" 2>/dev/null | cut -d= -f1 | tr '\n' ' ')"
if [ -n "$leftovers" ]; then
    echo "WARN placeholders still to fill: $leftovers"
    echo "     (needed for Maple/demo paths; fleet-only with your own tokens does not need them)"
fi

cat <<'EOF'

Next steps:
  Fleet only:    set AIRFLOW_FLEET_DEPLOYMENTS + AIRFLOW_<NAME>_API_URL/TOKEN
                 in .env or exports, then: python3 scripts/fleet_status.py
                 diagnose auth: bash helpers/check_connection.sh
  Existing+Maple: see docs/maple-integration.md
  Demo:          fill the Maple secrets in .env, then:
                 make maple-up && make up && make verify
                 (make up generates the Airflow Fernet/JWT secrets when
                 they are still placeholders)
  Full checkup:  bash helpers/doctor.sh
EOF

exit "$fail"
