#!/usr/bin/env bash
# Verify self-hosted Maple: health, access-token API, CLI access, and a real
# OTLP/HTTP trace export whose service must show up in Maple.
set -euo pipefail

source "$(cd -- "$(dirname -- "$(readlink -f "${BASH_SOURCE[0]}")")" && pwd)/_lib.sh"

usage() { echo "Usage: scripts/maple-verify.sh  (checks a running Maple stack; no arguments)"; }
handle_help usage "$@"
for arg in "$@"; do
    echo "maple-verify: unknown argument: $arg" >&2; usage >&2; exit 2
done
CONTAINER="maple"
BASE_URL="http://localhost:4318"
OTLP_SERVICE="maple-selfcheck"

die() { echo "maple-verify: FAIL: $*" >&2; exit 1; }
ok()  { echo "maple-verify: OK: $*"; }

command -v curl >/dev/null 2>&1 || die "curl is required to probe Maple on the host"
command -v python3 >/dev/null 2>&1 || die "python3 is required to validate Maple responses"


[ -f "$ENV_FILE" ] || die "missing $ENV_FILE"
MAPLE_ACCESS_TOKEN="${MAPLE_ACCESS_TOKEN:-$(read_env MAPLE_ACCESS_TOKEN)}"
MAPLE_INGEST_KEY="${MAPLE_INGEST_KEY:-$(read_env MAPLE_INGEST_KEY)}"
[ -n "${MAPLE_ACCESS_TOKEN:-}" ] || die "MAPLE_ACCESS_TOKEN is not set"
[ -n "${MAPLE_INGEST_KEY:-}" ] || die "MAPLE_INGEST_KEY is not set"


tmpdir="$(mktemp -d)"
trap 'rm -rf "$tmpdir"' EXIT

# 1. Public health endpoint, no credentials.
health_code="$(curl -sS --noproxy '*' --max-time 5 -o "$tmpdir/health" -w '%{http_code}' "$BASE_URL/health" || true)"
if [ "$health_code" != "200" ]; then
    die "/health returned HTTP ${health_code:-no response}"
fi
ok "/health returned 200: $(cat "$tmpdir/health")"

# 2. Access-token API.
status_code="$(curl -sS --noproxy '*' --max-time 10 -o "$tmpdir/status" -w '%{http_code}' \
    "$BASE_URL/local/status" -H @<(printf 'Authorization: Bearer %s\n' "$MAPLE_ACCESS_TOKEN") || true)"
if [ "$status_code" != "200" ]; then
    die "/local/status returned HTTP ${status_code:-no response} (access token rejected?)"
fi
# Print only whitelisted fields: the authenticated status payload may
# grow new members over time and must not leak into terminal/CI logs.
if python3 -c '
import json, sys
doc = json.load(sys.stdin)
fields = ("service", "version", "lastIngestAtMs")
print(" ".join(f"{k}={doc.get(k, chr(45))}" for k in fields))
' <"$tmpdir/status" >"$tmpdir/status.fields" 2>/dev/null; then
    ok "/local/status returned 200 (valid JSON): $(cat "$tmpdir/status.fields")"
else
    die "/local/status returned 200 but not JSON"
fi

# 3. CLI inside the container (already authenticated with the access token).
if ! docker exec "$CONTAINER" maple services >"$tmpdir/services-before" 2>"$tmpdir/services-before.err"; then
    die "docker exec $CONTAINER maple services failed: $(cat "$tmpdir/services-before.err")"
fi
ok "maple CLI reachable inside the container"
sed -n '1,20p' "$tmpdir/services-before"

# 4. Real OTLP/HTTP JSON trace export using the ingest key.
read -r trace_id span_id < <(python3 -c 'import secrets; print(secrets.token_hex(16), secrets.token_hex(8))')
payload="$(python3 - "$OTLP_SERVICE" "$trace_id" "$span_id" <<'PY'
import json, sys, time
svc, trace_id, span_id = sys.argv[1:4]
now_ns = time.time_ns()
print(json.dumps({
    "resourceSpans": [{
        "resource": {
            "attributes": [
                {"key": "service.name", "value": {"stringValue": svc}},
                {"key": "deployment.environment.name", "value": {"stringValue": "selfcheck"}},
            ]
        },
        "scopeSpans": [{
            "scope": {"name": "maple-selfcheck", "version": "1.0.0"},
            "spans": [{
                "traceId": trace_id,
                "spanId": span_id,
                "name": "maple-selfcheck-ping",
                "kind": 1,
                "startTimeUnixNano": str(now_ns),
                "endTimeUnixNano": str(now_ns + 1_000_000),
                "attributes": [{"key": "selfcheck", "value": {"boolValue": True}}],
                "status": {"code": 1},
            }],
        }],
    }]
}))
PY
)"

ingest_code="$(curl -sS --noproxy '*' --max-time 15 -o "$tmpdir/ingest" -w '%{http_code}' \
    -X POST "$BASE_URL/v1/traces" \
    -H "Content-Type: application/json" \
    -H @<(printf 'Authorization: Bearer %s\n' "$MAPLE_INGEST_KEY") \
    --data-binary "$payload" || true)"
case "$ingest_code" in
    2??) ok "OTLP/HTTP export accepted (HTTP $ingest_code, trace ${trace_id:0:8}…, span ${span_id:0:8}…)" ;;
    *)   die "OTLP/HTTP export rejected (HTTP ${ingest_code:-no response}): $(head -c 300 "$tmpdir/ingest" 2>/dev/null || true)" ;;
esac

# 5. Wait for the service to appear, then confirm with the CLI.
found=0
for _ in $(seq 1 30); do
    if docker exec "$CONTAINER" maple services 2>/dev/null | grep -qF "$OTLP_SERVICE"; then
        found=1
        break
    fi
    sleep 2
done

if [ "$found" -ne 1 ]; then
    echo "--- maple services (last) ---" >&2
    docker exec "$CONTAINER" maple services >&2 2>&1 || true
    die "service '$OTLP_SERVICE' did not appear within 60s"
fi
ok "service '$OTLP_SERVICE' appears in Maple"

echo "--- maple services ---"
docker exec "$CONTAINER" maple services
echo "--- recent traces for $OTLP_SERVICE ---"
docker exec "$CONTAINER" maple traces -s "$OTLP_SERVICE" 2>/dev/null | sed -n '1,15p' || true
echo "maple-verify: all checks passed."
