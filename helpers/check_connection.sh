#!/usr/bin/env bash
# Verify Airflow API reachability + authentication per deployment by
# running the fleet CLI itself (one run per deployment).  Prints a
# PASS/FAIL line per deployment with a diagnosis hint; never prints
# secrets (the CLI's own output is already redacted).
#
# Usage: helpers/check_connection.sh [deployment ...]
# With no arguments, deployments come from AIRFLOW_FLEET_DEPLOYMENTS
# (env, then .env, then the built-in demo teams).
set -u

source "$(cd -- "$(dirname -- "$(readlink -f "${BASH_SOURCE[0]}")")" && pwd)/../scripts/_lib.sh"

usage() { echo "Usage: helpers/check_connection.sh [deployment ...]  (Airflow API + auth check per deployment)"; }
handle_help usage "$@"
for arg in "$@"; do
    case "$arg" in
        -*) echo "check_connection: unknown argument: $arg" >&2; usage >&2; exit 2 ;;
    esac
done

if ! python3_ok; then
    echo "FAIL python3 >= 3.12 not found (fleet CLI requirement)" >&2
    exit 1
fi

names=()
if [ $# -gt 0 ]; then
    names=("$@")
else
    while IFS= read -r name; do
        [ -n "$name" ] && names+=("$name")
    done < <(fleet_deployment_names)
fi
if [ "${#names[@]}" -eq 0 ]; then
    echo "FAIL no deployments configured (set AIRFLOW_FLEET_DEPLOYMENTS or pass names)" >&2
    exit 2
fi

overall=0
for name in "${names[@]}"; do
    # "--" keeps env-derived names from being parsed as CLI options.
    out="$(python3 "$ROOT/scripts/fleet_status.py" --timeout "${CHECK_TIMEOUT:-5}" -- "$name" 2>&1)"
    rc=$?
    if [ "$rc" -eq 0 ]; then
        echo "PASS $name — API reachable and authenticated"
        continue
    fi
    overall=1
    if [ "$rc" -eq 2 ]; then
        hint="configuration error — check the deployment name and env settings"
    elif printf '%s' "$out" | grep -qE 'HTTP (401|403)|HTTP Error (401|403)'; then
        hint="authentication failed — check the token/credentials for $name"
    elif printf '%s' "$out" | grep -qE 'HTTP 404|HTTP Error 404'; then
        hint="not found — check the API URL (base URL without /api/v2)"
    elif printf '%s' "$out" | grep -qiE 'timed out|TimeoutError'; then
        hint="timed out — check host, firewall or VPN reachability"
    elif printf '%s' "$out" | grep -qiE 'URLError|urlopen error|Name or service not known|Connection refused'; then
        hint="cannot connect — check the API URL and port for $name"
    else
        hint="see the error line below"
    fi
    echo "FAIL $name — $hint"
    printf '%s\n' "$out" | grep -m1 -iE 'error|unreachable' | cut -c1-200 | sed 's/^/     /'
done

exit "$overall"
