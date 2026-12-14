#!/usr/bin/env bash
# Non-privileged Kiri health check: systemd unit, API socket, and a real
# Docker API call through the `kiri` context. Read-only; starts nothing.
set -euo pipefail

CONTEXT="kiri"
SOCKET="/run/kiri/docker.sock"
UNIT="kiri.service"
fail=0

usage() { echo "Usage: scripts/kiri-check.sh  (read-only Kiri health check; no arguments)"; }
# Help wins anywhere (the _lib.sh handle_help policy); only a bare
# invocation with no arguments is otherwise supported.
for arg in "$@"; do
    case "$arg" in
        -h | --help) usage; exit 0 ;;
    esac
done
for arg in "$@"; do
    echo "kiri-check: unknown argument: $arg" >&2; usage >&2; exit 2
done

ok()   { echo "kiri-check: OK: $*"; }
warn() { echo "kiri-check: WARN: $*"; }
bad()  { echo "kiri-check: FAIL: $*" >&2; fail=1; }

# 1. systemd unit. `is-active` needs no privileges for system units.
if systemctl is-active --quiet "$UNIT" 2>/dev/null; then
    ok "$UNIT is active"
else
    bad "$UNIT is not active ($(systemctl is-active "$UNIT" 2>/dev/null || echo unknown))"
fi

# 2. Engine socket exists, is a socket, and this user can write to it.
if [ ! -e "$SOCKET" ]; then
    bad "socket $SOCKET is missing"
elif [ ! -S "$SOCKET" ]; then
    bad "$SOCKET exists but is not a socket"
elif [ ! -w "$SOCKET" ]; then
    bad "$SOCKET is not writable by $(id -un) (kiri group or ACL missing; run: sudo kiri host-access $USER)"
else
    ok "socket $SOCKET is writable"
fi

# 3. Real API call: client + server version through the context.
if version_out="$(docker --context "$CONTEXT" version --format \
        'client={{.Client.Version}} server={{.Server.Version}} kiri={{.Server.Platform.Name}}' 2>&1)"; then
    ok "docker --context $CONTEXT version -> $version_out"
else
    bad "docker --context $CONTEXT version failed: $version_out"
fi

# 4. Compose plugin is what the Airflow stacks will use; the demo
# requires Compose ≥2.24.4, so an older (parseable) version is a failure.
if compose_out="$(docker --context "$CONTEXT" compose version --short 2>&1)"; then
    compose_ver="${compose_out#v}"
    IFS=. read -r c_maj c_min c_pat _ <<<"$compose_ver"
    case "${c_maj:-x}${c_min:-x}${c_pat:-0}" in
        *[!0-9]*)
            warn "compose plugin $compose_out (version not parsed; demo stacks require Compose ≥2.24.4)"
            ;;
        *)
            if (( c_maj < 2 || (c_maj == 2 && c_min < 24) || (c_maj == 2 && c_min == 24 && c_pat < 4) )); then
                bad "compose plugin $compose_out is older than 2.24.4 (demo stacks require Compose ≥2.24.4)"
            else
                ok "compose plugin $compose_out"
            fi
            ;;
    esac
else
    bad "compose plugin unavailable: $compose_out"
fi

# 5. Report which context is currently selected, but do not change it.
current="$(docker context show 2>/dev/null || echo unknown)"
if [ "$current" = "$CONTEXT" ]; then
    ok "current docker context is $CONTEXT"
else
    warn "current docker context is '$current', not '$CONTEXT' (use --context $CONTEXT or: docker context use $CONTEXT)"
fi

if [ "$fail" -ne 0 ]; then
    echo "kiri-check: FAILED" >&2
    exit 1
fi
echo "kiri-check: PASS — Kiri is ready."
