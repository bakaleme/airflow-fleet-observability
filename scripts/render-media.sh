#!/usr/bin/env bash
# Regenerate the two GIFs in docs/media/ from the fframes projects in
# media-src/fframes/ (team-demo, fleet-cli).
#
# Requires: cargo and the ffmpeg CLI. nasm is additionally required only
# when a binary must be rebuilt from source (see below); if it lives in a
# non-PATH prefix, set FFRAMES_NASM_PREFIX to a directory containing nasm
# (or bin/nasm) and it is prepended to PATH.
#
# Upstream workaround for dmtrKovalenko/fframes#192 (the prebuilt FFmpeg
# archive is pinned to libx264 ABI 163 and fails to link on systems with
# x264 165): when a project's release binary is missing or cannot run its
# `timeline` command (e.g. a stale binary built against the prebuilt
# archive), the cached ffmpeg build is cleaned first and the build is
# forced from source against the system x264 via FFMPEG_FORCE_BUILD=1.
#
# RUSTFLAGS is passed through to cargo unchanged. When it carries
# -L native=<prefix>, the built binaries may need that prefix at runtime,
# so LD_LIBRARY_PATH is derived from it (<prefix> and <prefix>/lib) for
# the inspect/render runs. Without such a prefix, LD_LIBRARY_PATH is left
# alone. Intermediate MP4s go to a mktemp directory ($TMPDIR); no temp or
# library paths are hardcoded.
set -euo pipefail

ROOT="$(cd -- "$(dirname -- "$(readlink -f "${BASH_SOURCE[0]}")")/.." && pwd)"
OUT_DIR="$ROOT/docs/media"

usage() { echo "Usage: scripts/render-media.sh  (regenerates docs/media/*.gif; no arguments)"; }
# Help wins anywhere (the _lib.sh handle_help policy); no other
# arguments are supported.
for arg in "$@"; do
    case "$arg" in
        -h | --help) usage; exit 0 ;;
    esac
done
for arg in "$@"; do
    echo "render-media: unknown argument: $arg" >&2; usage >&2; exit 2
done

# Optional nasm location override (see header).
if [[ -n "${FFRAMES_NASM_PREFIX:-}" ]]; then
    if [[ -x "$FFRAMES_NASM_PREFIX/nasm" ]]; then
        export PATH="$FFRAMES_NASM_PREFIX:$PATH"
    elif [[ -x "$FFRAMES_NASM_PREFIX/bin/nasm" ]]; then
        export PATH="$FFRAMES_NASM_PREFIX/bin:$PATH"
    fi
fi

# RUSTFLAGS pass-through: derive the runtime loader path only when the
# caller pointed cargo at a native library prefix.
if [[ "${RUSTFLAGS:-}" =~ -L[[:space:]]*native=([^[:space:]]+) ]]; then
    NATIVE_LIB_DIR="${BASH_REMATCH[1]}"
    export LD_LIBRARY_PATH="$NATIVE_LIB_DIR:$NATIVE_LIB_DIR/lib${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
fi

command -v cargo >/dev/null 2>&1 || { echo "error: cargo is required (see https://rustup.rs)" >&2; exit 1; }
command -v ffmpeg >/dev/null 2>&1 || { echo "error: ffmpeg CLI is required for the GIF palette step" >&2; exit 1; }

# Canonical screenshots -> team-demo embedded media, cleaned first so a
# removed screenshot cannot linger in the walkthrough. Names are converted
# to the snake_case files the project embeds (team-trace-detail.png ->
# team_trace_detail.png).
TEAM_DEMO_MEDIA="$ROOT/media-src/fframes/team-demo/media"
# Validate the screenshot glob BEFORE deleting anything: a failed render
# must leave the previously copied media untouched.
shopt -s nullglob
shots=("$ROOT"/docs/screenshots/team-*.png)
shopt -u nullglob
if (( ${#shots[@]} == 0 )); then
    echo "error: no screenshots matched docs/screenshots/team-*.png" >&2
    exit 1
fi
mkdir -p "$TEAM_DEMO_MEDIA"
rm -f "$TEAM_DEMO_MEDIA"/team_*.png
for shot in "${shots[@]}"; do
    stem="$(basename "$shot" .png)"
    stem="${stem#team-}"
    cp "$shot" "$TEAM_DEMO_MEDIA/team_${stem//-/_}.png"
done

render_one() {
    local proj="$1" gif="$2" fps="$3" palette="$4" dither="$5"
    local dir="$ROOT/media-src/fframes/$proj"
    local tmp
    tmp="$(mktemp -d)"
    # Clean the temp dir even when a step below fails (set -e exit).
    trap "rm -rf '$tmp'" EXIT
    echo "==> $proj -> docs/media/$gif"
    if [[ ! -x "$dir/target/release/$proj" ]] || ! "$dir/target/release/$proj" timeline >/dev/null 2>&1; then
        if ! command -v nasm >/dev/null 2>&1; then
            echo "error: nasm is required for the ffmpeg source build (FFMPEG_FORCE_BUILD=1)" >&2
            echo "  install it (e.g. pacman -S nasm / brew install nasm), put it on PATH," >&2
            echo "  or set FFRAMES_NASM_PREFIX=<prefix containing nasm or bin/nasm>" >&2
            exit 1
        fi
        (cd "$dir" && cargo clean --release -p ffmpeg-sys-fframes >/dev/null 2>&1 || true)
        (cd "$dir" && FFMPEG_FORCE_BUILD=1 cargo build --release >/dev/null)
    else
        (cd "$dir" && cargo build --release >/dev/null)
    fi
    (cd "$dir" && "./target/release/$proj" inspect --fail-on error)
    (cd "$dir" && "./target/release/$proj" render -o "$tmp/out.mp4" >/dev/null)
    # Render to a temp GIF and move it into place only on success, so a
    # failed ffmpeg run cannot corrupt the previously committed GIF.
    ffmpeg -y -loglevel error -i "$tmp/out.mp4" \
        -vf "fps=$fps,scale=960:-2,split[s0][s1];[s0]palettegen=$palette[p];[s1][p]paletteuse=dither=$dither:diff_mode=rectangle" \
        -loop 0 "$tmp/$gif"
    mv "$tmp/$gif" "$OUT_DIR/$gif"
    rm -rf "$tmp"
    trap - EXIT
    ls -lh "$OUT_DIR/$gif"
}

mkdir -p "$OUT_DIR"
render_one team-demo team-demo.gif 15 "max_colors=128:stats_mode=diff" none
render_one fleet-cli fleet-cli-team-bc.gif 20 "max_colors=256:stats_mode=full" none
echo "media: all GIFs regenerated in docs/media/"
