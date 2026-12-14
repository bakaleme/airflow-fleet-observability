#!/usr/bin/env bash
# Diagnose a first-time setup: Python, .env, fleet configuration and
# Airflow connectivity (required), Docker and Maple (optional paths —
# warnings/skips, so fleet-only users get a clean pass; the local Maple
# stack is verified only when its container is running).
# Reuses check_connection.sh and maple-verify.sh; prints no secrets.
set -u

SCRIPT_DIR="$(cd -- "$(dirname -- "$(readlink -f "${BASH_SOURCE[0]}")")" && pwd)"
source "$SCRIPT_DIR/../scripts/_lib.sh"

usage() { echo "Usage: helpers/doctor.sh  (diagnose setup; no arguments)"; }
handle_help usage "$@"
for arg in "$@"; do
    echo "doctor: unknown argument: $arg" >&2
    usage >&2
    exit 2
done

fail=0
ok()   { echo "[OK] $*"; }
warn() { echo "[WARN] $*"; }
bad()  { echo "[FAIL] $*"; fail=1; }

echo "== Python =="
if python3_ok; then
    ok "python3 $(python3_version) (>= 3.12)"
else
    bad "python3 >= 3.12 not found (fleet CLI requirement)"
fi

echo "== .env =="
if [ -f "$ENV_FILE" ]; then
    ok "$ENV_FILE present"
    mode="$(stat -c %a "$ENV_FILE" 2>/dev/null || stat -f %Lp "$ENV_FILE" 2>/dev/null || echo '?')"
    if [ "$mode" != "600" ] && [ "$mode" != "?" ]; then
        warn "$ENV_FILE mode is $mode (expected 600): chmod 600 $ENV_FILE"
    fi
    leftovers="$(grep -oE '^[A-Z][A-Z0-9_]*=replace-with-' "$ENV_FILE" 2>/dev/null | cut -d= -f1 | tr '\n' ' ')"
    if [ -n "$leftovers" ]; then
        warn "placeholders still to fill: $leftovers"
    fi
    if [ "$(read_env AIRFLOW_ADMIN_PASSWORD)" = "admin" ]; then
        warn "AIRFLOW_ADMIN_PASSWORD is the demo default 'admin' — change it before exposing Airflow beyond loopback"
    fi
else
    warn "no $ENV_FILE (fleet CLI can run on exported variables alone; bash helpers/setup.sh scaffolds one)"
fi

echo "== Fleet configuration =="
names=()
while IFS= read -r name; do
    [ -n "$name" ] && names+=("$name")
done < <(fleet_deployment_names)
# fleet_deployment_names falls back to the built-in demo teams; only call
# them "configured" when the user actually set the variable (mirroring
# its precedence: a set shell value wins over .env, even when blank).
fleet_configured=""
if [ "${AIRFLOW_FLEET_DEPLOYMENTS+x}" = x ]; then
    [ -n "${AIRFLOW_FLEET_DEPLOYMENTS//[[:space:]]/}" ] && fleet_configured=1
elif [ -n "$(read_env AIRFLOW_FLEET_DEPLOYMENTS)" ]; then
    fleet_configured=1
fi
if [ "${#names[@]}" -gt 0 ]; then
    if [ -n "$fleet_configured" ]; then
        ok "deployments: ${names[*]}"
    else
        warn "deployments: ${names[*]} (built-in demo defaults, not configured — set AIRFLOW_FLEET_DEPLOYMENTS for your fleet)"
    fi
else
    bad "no fleet deployments configured (set AIRFLOW_FLEET_DEPLOYMENTS)"
fi

echo "== Airflow API + authentication =="
if [ "${#names[@]}" -gt 0 ] && python3_ok; then
    if bash "$SCRIPT_DIR/check_connection.sh" "${names[@]}"; then
        ok "all configured deployments reachable and authenticated"
    else
        bad "one or more deployments unreachable/unauthenticated (see above)"
    fi
else
    warn "skipped (no deployments configured or no python3)"
fi

echo "== Docker (optional: demo/self-hosted Maple only) =="
if command -v docker >/dev/null 2>&1; then
    compose_ver="$(compose_version)"
    if [ -z "$compose_ver" ]; then
        warn "docker present but Compose version unknown (Compose plugin missing?; demo paths need ≥2.24.4)"
    else
        version_at_least "$compose_ver" 2.24.4
        case $? in
            0) ok "docker + Compose $compose_ver present" ;;
            1) warn "Docker Compose $compose_ver is older than 2.24.4 (demo team stacks require Compose 2.24.4+)" ;;
            *) warn "docker present (Compose $compose_ver not parsed; demo paths need ≥2.24.4)" ;;
        esac
    fi
    if ! docker version >/dev/null 2>&1; then
        warn "docker CLI found but no engine reachable (docker version failed) — demo paths need a running engine"
    fi
else
    warn "docker not found — fine for fleet-only monitoring"
fi
command -v curl >/dev/null 2>&1 || warn "curl not found — needed by the demo/Maple paths (host health probes)"
command -v make >/dev/null 2>&1 || warn "make not found — the docs drive the demo with make targets"

echo "== Maple (optional) =="
maple_token="${MAPLE_ACCESS_TOKEN:-$(read_env MAPLE_ACCESS_TOKEN)}"
case "$maple_token" in
    ""|*replace-with-*)
        echo "[SKIP] Maple not configured (fleet-only mode is unaffected)"
        ;;
    *)
        # maple-verify checks the local demo stack only (localhost + the
        # "maple" container); a remote/hosted Maple is a supported setup.
        if command -v docker >/dev/null 2>&1 && docker ps --format '{{.Names}}' 2>/dev/null | grep -qx maple; then
            if bash "$ROOT/scripts/maple-verify.sh"; then
                ok "Maple verified (health, API token, OTLP export)"
            else
                bad "Maple configured but maple-verify failed (see above)"
            fi
        else
            warn "Maple token configured but the local 'maple' container is not running — make maple-up, or ignore for a remote Maple"
        fi
        ;;
esac

echo
if [ "$fail" -eq 0 ]; then
    echo "doctor: no failures — review the [WARN] lines above before demo/exposure paths (fleet-only users may ignore demo-path warnings)"
else
    echo "doctor: FAILURES above — fix the [FAIL] lines and re-run"
fi
exit "$fail"
