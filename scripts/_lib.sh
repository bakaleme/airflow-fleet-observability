# Shared helpers for scripts/*.sh — source, do not execute.
# ENV_FILE / TEAMS_FILE in the environment override the repo
# .env / deployments/teams.yaml paths.
ROOT="$(cd -- "$(dirname -- "$(readlink -f "${BASH_SOURCE[0]}")")/.." && pwd)"
ENV_FILE="${ENV_FILE:-$ROOT/.env}"
# A relative ENV_FILE is repo-relative, not caller-cwd-relative.
case "$ENV_FILE" in
    /*) ;;
    *) ENV_FILE="$ROOT/$ENV_FILE" ;;
esac

# Use the Kiri socket when present and DOCKER_HOST is unset.  An explicit
# empty DOCKER_HOST= opts out (Docker then uses its default context/socket).
if [[ -z "${DOCKER_HOST+x}" && -S /run/kiri/docker.sock ]]; then
    export DOCKER_HOST=unix:///run/kiri/docker.sock
else
    export DOCKER_HOST="${DOCKER_HOST:-}"
fi

# Print the first KEY=value from $ENV_FILE with CR/quotes stripped.
# Mirrors fleet_status.py: a leading "export " is tolerated, and a
# missing/unreadable file is simply empty (no awk diagnostics).
read_env() {
    local key="$1" line file="${ENV_FILE:-$ROOT/.env}"
    [ -f "$file" ] && [ -r "$file" ] || return 0
    line="$(awk -v k="$key" '
        {
            line = $0
            sub(/^[[:space:]]+/, "", line)
            sub(/\r$/, "", line)
            if (substr(line, 1, 7) == "export ") line = substr(line, 8)
            if (index(line, k "=") == 1) { print substr(line, length(k) + 2); exit }
        }' "$file")"
    line="${line#\"}" ; line="${line%\"}"
    line="${line#\'}" ; line="${line%\'}"
    printf '%s' "$line"
}

# Docker Compose version without the leading "v" (empty when unavailable).
compose_version() {
    command -v docker >/dev/null 2>&1 || return 0
    docker compose version --short 2>/dev/null | sed 's/^v//' | head -n1
}

# True when version $1 >= $2 (both X.Y[.Z]); 2 when $1 is unparseable.
version_at_least() {
    local have="$1" want="$2" hmaj hmin hpat wmaj wmin wpat
    local IFS=.
    read -r hmaj hmin hpat _ <<<"$have"
    read -r wmaj wmin wpat <<<"$want"
    hmaj=${hmaj:-0}; hmin=${hmin:-0}; hpat=${hpat:-0}
    case "$hmaj$hmin$hpat" in *[!0-9]*) return 2 ;; esac
    (( hmaj > wmaj )) && return 0
    (( hmaj < wmaj )) && return 1
    (( hmin > wmin )) && return 0
    (( hmin < wmin )) && return 1
    (( hpat >= wpat ))
}

# An explicitly configured ENV_FILE that exists but is not a regular file
# (e.g. a directory) must fail loudly instead of being silently dropped.
require_regular_env_file() {
    if [[ -n "${ENV_FILE:-}" && -e "$ENV_FILE" && ! -f "$ENV_FILE" ]]; then
        echo "ERROR: ENV_FILE is not a regular file: $ENV_FILE" >&2
        return 1
    fi
}

# Demo stacks require Docker Compose ≥2.24.4.  A parseable older version
# is fatal; an unknown/unparseable version only warns (older tooling and
# test stubs may not report one, and the compose call itself will fail
# clearly if the plugin is really missing).
require_compose_floor() {
    local ver rc=0
    ver="$(compose_version)"
    # Guarded with || so set -e callers do not exit before rc is captured.
    version_at_least "$ver" 2.24.4 || rc=$?
    case "$rc" in
        0) ;;
        1)
            echo "ERROR: Docker Compose $ver is older than 2.24.4 (the demo stacks require Compose ≥2.24.4)" >&2
            return 1
            ;;
        *)
            echo "WARN: could not parse Docker Compose version (${ver:-unknown}); the demo stacks require ≥2.24.4" >&2
            ;;
    esac
}

compose() {
    local env="$1"
    shift
    require_regular_env_file || return 1
    if [[ -f "$ENV_FILE" ]]; then
        docker compose --env-file "$ENV_FILE" -f "$ROOT/deployments/$env/compose.yaml" "$@"
    else
        docker compose -f "$ROOT/deployments/$env/compose.yaml" "$@"
    fi
}

maple_compose() {
    require_regular_env_file || return 1
    docker compose --env-file "$ENV_FILE" -f "$ROOT/compose/maple/compose.yaml" "$@"
}

# True when python3 exists and is >= 3.12 (fleet CLI floor).
python3_ok() {
    command -v python3 >/dev/null 2>&1 \
        && python3 -c 'import sys; raise SystemExit(0 if sys.version_info[:2] >= (3, 12) else 1)'
}

python3_version() {
    python3 --version 2>&1 | awk '{print $2}'
}

# Fleet deployment names, one per line: $AIRFLOW_FLEET_DEPLOYMENTS, else
# .env, else the built-in demo teams.  Mirrors fleet_status.py: a real
# environment value (even blank) wins over .env, names are trimmed,
# lowercased and deduped, and no glob expansion happens.
fleet_deployment_names() {
    local raw name
    local -a parts
    local -A seen=()
    if [ "${AIRFLOW_FLEET_DEPLOYMENTS+x}" = x ]; then
        raw="$AIRFLOW_FLEET_DEPLOYMENTS"
    else
        raw="$(read_env AIRFLOW_FLEET_DEPLOYMENTS)"
    fi
    [ -n "${raw//[[:space:]]/}" ] || raw="team-a,team-b,team-c"
    IFS=',' read -r -a parts <<<"$raw"
    for name in "${parts[@]}"; do
        name="${name#"${name%%[![:space:]]*}"}"
        name="${name%"${name##*[![:space:]]}"}"
        name="${name,,}"
        [ -n "$name" ] || continue
        [ -z "${seen[$name]:-}" ] || continue
        seen[$name]=1
        printf '%s\n' "$name"
    done
}

declare -A API_PORT=()
declare -A FLOWER_PORT=()
declare -A MAPLE_SERVICE=()
declare -A DAGS=()
declare -A TRACE_DAGS=()

load_teams() {
    local teams_file="${TEAMS_FILE:-$ROOT/deployments/teams.yaml}" team port service dags trace_dags flower
    command -v python3 >/dev/null 2>&1 \
        || { echo "ERROR: python3 (>= 3.12) is required but python3 was not found on PATH" >&2; exit 1; }
    [ -f "$teams_file" ] || { echo "ERROR: missing team registry: $teams_file" >&2; exit 1; }
    local teams_tsv
    teams_tsv="$(mktemp)"
    python3 "$ROOT/scripts/verify_all.py" teams "$teams_file" > "$teams_tsv" \
        || { echo "ERROR: could not parse team registry: $teams_file" >&2; rm -f "$teams_tsv"; exit 1; }
    ALL_TEAMS=()
    while IFS=$'\t' read -r team port service dags trace_dags flower; do
        [ -n "$team" ] || continue
        ALL_TEAMS+=("$team")
        API_PORT["$team"]="$port"
        FLOWER_PORT["$team"]="$flower"
        MAPLE_SERVICE["$team"]="$service"
        DAGS["$team"]="$dags"
        TRACE_DAGS["$team"]="$trace_dags"
    done < "$teams_tsv"
    rm -f "$teams_tsv"
    [ "${#ALL_TEAMS[@]}" -gt 0 ] || { echo "ERROR: no teams in $teams_file" >&2; exit 1; }
}

valid_team() {
    local candidate="$1" team
    for team in "${ALL_TEAMS[@]}"; do
        [[ "$team" == "$candidate" ]] && return 0
    done
    return 1
}

# Resolve a team-or-"all" argument (after load_teams) into TARGETS.
# Returns 1 for an unknown team; callers keep their usage/exit handling.
resolve_targets() {
    case "$1" in
        all) TARGETS=("${ALL_TEAMS[@]}") ;;
        *) valid_team "$1" || return 1; TARGETS=("$1") ;;
    esac
}

# Exit 0 with usage text when -h/--help appears anywhere in argv.
# Call it before any registry loading or other side effects.  Help wins
# over unknown-argument validation in every script using this helper
# (scripts/build-image.sh deliberately validates first instead).
handle_help() {
    local usage_fn="$1"
    shift
    local arg
    for arg in "$@"; do
        case "$arg" in
            -h | --help) "$usage_fn"; exit 0 ;;
        esac
    done
}
