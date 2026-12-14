#!/usr/bin/env bash
# Build the local Airflow image (airflow-maple:3.4.1) into Kiri.
#
# Two things make this host need a non-obvious path:
#   * Kiri's built-in Docker Hub downloader stalls on large multi-layer images
#     on this network, while `podman pull` downloads fast.  So base images are
#     pulled with podman when it is available, then imported into Kiri.
#   * `kiri build` (Forge) builds Dockerfiles natively on Kiri, which is faster
#     and more predictable than the plain `docker build` builder shim.
#
# On non-Kiri hosts it uses docker build (podman only as the Kiri-fail fallback).
#
# The Dockerfile FROM image is digest-pinned
# (apache/airflow:3.4.1-python3.12@sha256:...).  Pulls use that
# content-addressed ref, and on a fresh pull/import the local image's
# identity is verified against the pinned digest before building (see
# verify_base_identity).  Stock Docker can leave a digest-pinned pull
# untagged, so the image ID is re-tagged under the tag form before the
# by-tag checks.  FORCE_PULL=1 skips the cached-base early return and
# re-pulls + re-imports instead.
#
# Override with IMAGE / DOCKER_HOST if needed.
set -euo pipefail

source "$(cd -- "$(dirname -- "$(readlink -f "${BASH_SOURCE[0]}")")" && pwd)/_lib.sh"
IMAGE="${IMAGE:-airflow-maple:3.4.1}"
DOCKERFILE="$ROOT/docker/airflow/Dockerfile"
CONTEXT="$ROOT/docker/airflow"
USING_KIRI=0
if [[ "$DOCKER_HOST" == *"kiri"* ]] && command -v kiri >/dev/null 2>&1; then
    USING_KIRI=1
fi

log() { printf '==> %s\n' "$*"; }
die() { printf 'ERROR: %s\n' "$*" >&2; exit 1; }

# Presence checks are by TAG (digest suffix stripped), never by digest
# ref: after `podman save <ref> | docker load` into Kiri, RepoDigests
# comes back empty and `docker image inspect <tag>@<digest>` fails even
# though the image is present under its tag (measured on this host for
# the pinned Airflow base).  Tag-form inspection resolves normally.
has_image_tag() { docker image inspect "${1%%@*}" >/dev/null 2>&1; }
has_image() { has_image_tag "$1"; }

import_from_podman() {
    local ref="$1" target="${2:-$1}"
    target="${target%%@*}"
    log "Importing $ref into Kiri (podman save | docker load)"
    podman save "$ref" | docker load >/dev/null
    # podman keeps the fully qualified name; Docker/Kiri may expose the short
    # one.  Tag the short name so the Dockerfile FROM line resolves.  Both
    # checks are by stripped tag (see has_image_tag).
    if ! has_image_tag "$target" && has_image_tag "$ref"; then
        docker tag "${ref%%@*}" "$target"
    fi
}

warn_unverified() {
    printf 'WARNING: %s -- skipping base-image identity verification for %s (tag presence was already asserted)\n' "$1" "$2" >&2
}

# Verify that the image just pulled/imported under $tag really is the
# host-arch variant of the pinned digest in $base (<tag>@sha256:...).
#
# `docker image inspect --format {{.Id}}` yields the image CONFIG digest,
# not the arch manifest digest (measured on this host: podman's Digest
# is sha256:3279dee6... for linux/amd64 while docker .Id is
# sha256:71500faf..., the config digest inside that manifest).  So:
# resolve the host-arch manifest inside the pinned index with
# `docker buildx imagetools inspect --raw <base>`, read that manifest's
# config.digest, and require .Id of the local tag to equal it.  Passing
# the pinned digest ref to imagetools anchors the lookup to exactly the
# pinned index/manifest object.
#
# Degradation: if buildx/imagetools or the JSON parsing is unavailable,
# warn loudly and continue on tag presence alone.  The pull itself was
# still by digest ref, so this is defence in depth, not the only check.
verify_base_identity() {
    local base="$1" tag="${1%%@*}" arch raw manifest_digest expected_config actual_config uname_m
    uname_m="$(uname -m)"
    case "$uname_m" in
        x86_64 | amd64) arch=amd64 ;;
        aarch64 | arm64) arch=arm64 ;;
        *)
            warn_unverified "cannot map uname -m ($uname_m) to an OCI architecture" "$base"
            return 0
            ;;
    esac
    if ! command -v docker >/dev/null 2>&1; then
        warn_unverified "docker CLI not found" "$base"
        return 0
    fi
    raw="$(docker buildx imagetools inspect --raw "$base" 2>/dev/null)" || {
        warn_unverified "docker buildx imagetools inspect --raw $base failed" "$base"
        return 0
    }
    # `raw` is either an image index (resolve the linux/<arch> manifest)
    # or a single-arch manifest (report its config digest directly).
    manifest_digest="$(printf '%s' "$raw" | python3 -c '
import json, sys
arch = sys.argv[1]
doc = json.load(sys.stdin)
if "manifests" not in doc:
    print("config:" + doc["config"]["digest"])
else:
    for m in doc["manifests"]:
        p = m.get("platform") or {}
        if p.get("architecture") == arch and p.get("os") == "linux":
            print(m["digest"])
            break
' "$arch" 2>/dev/null)" || manifest_digest=""
    if [[ -z "$manifest_digest" ]]; then
        warn_unverified "no linux/$arch manifest found in $base" "$base"
        return 0
    fi
    if [[ "$manifest_digest" == config:* ]]; then
        expected_config="${manifest_digest#config:}"
    else
        raw="$(docker buildx imagetools inspect --raw "${tag}@${manifest_digest}" 2>/dev/null)" || {
            warn_unverified "docker buildx imagetools inspect --raw ${tag}@${manifest_digest} failed" "$base"
            return 0
        }
        expected_config="$(printf '%s' "$raw" | python3 -c 'import json, sys; print(json.load(sys.stdin)["config"]["digest"])' 2>/dev/null)" || expected_config=""
        if [[ -z "$expected_config" ]]; then
            warn_unverified "could not read config digest from manifest $manifest_digest" "$base"
            return 0
        fi
    fi
    actual_config="$(docker image inspect --format '{{.Id}}' "$tag" 2>/dev/null)" \
        || die "could not inspect $tag after pull/import"
    if [[ "$actual_config" != "$expected_config" ]]; then
        die "base image identity mismatch for $tag: local config digest $actual_config != expected $expected_config (from ${manifest_digest#config:} for linux/$arch in $base); refusing to build on an unverified base image"
    fi
    log "Verified base image $tag: config digest $expected_config matches linux/$arch manifest in $base"
}

# Make sure the Dockerfile's FROM image is already in Kiri; pull it with
# podman if not, because pulling through Kiri stalls on large layers here.
ensure_base_image() {
    local base tag
    base="$(awk 'toupper($1) == "FROM" { for (i = 2; i <= NF; i++) if ($i !~ /^--/) { print $i; exit } }' "$DOCKERFILE")"
    [[ -n "$base" ]] || die "could not read a FROM line from $DOCKERFILE"
    tag="${base%%@*}"

    if [[ "${FORCE_PULL:-0}" == "1" ]]; then
        log "FORCE_PULL=1: re-pulling base image $base even though $tag may be present locally"
    elif has_image_tag "$base"; then
        log "Base image $base already present (by tag $tag)"
        return 0
    fi

    # Registry normalisation.  The patterns key on the host part before
    # the first `/`; a `@sha256:...` digest suffix contains no `/`, so
    # classification is unaffected by digest pinning (the tag colon sits
    # after the last `/`, so it cannot satisfy `*:*/*`).  The digest stays
    # on $ref so the pull itself is content-addressed.
    local ref="$base"
    case "$base" in
        *.*/*|*:*/*|localhost/*) ;;              # already has a registry host
        */*) ref="docker.io/$base" ;;            # Docker Hub user image
        *) ref="docker.io/library/$base" ;;      # Docker Hub official image
    esac

    if [[ "$USING_KIRI" -eq 1 ]] && command -v podman >/dev/null 2>&1; then
        log "Pulling $ref with podman (Kiri's downloader stalls on large layers)"
        podman pull "$ref" >/dev/null
        # podman stores a digest-only pull untagged, and `podman save` by
        # digest exports RepoTags=[] (docker load then yields an untagged
        # image).  Tag it in podman under its tag-form name first so the
        # save by tag-form carries RepoTags (measured with podman 6.x).
        if [[ "$ref" != "${ref%%@*}" ]]; then
            podman tag "$ref" "${ref%%@*}"
        fi
        import_from_podman "${ref%%@*}" "$tag"
    else
        log "Pulling $base with docker"
        docker pull "$base"
        # A digest-pinned `docker pull` can leave the image untagged even
        # though the ref carries a tag; stock Docker does this on CI.
        # Tag the pulled image ID so the Dockerfile FROM and every
        # later by-tag presence check resolve.
        if ! has_image_tag "$base"; then
            local pulled_id
            pulled_id="$(docker image inspect --format '{{.Id}}' "$base" 2>/dev/null)" \
                || die "could not inspect $base after docker pull"
            docker tag "$pulled_id" "$tag"
        fi
    fi
    has_image_tag "$base" || die "base image $base still not present after pull/import (checked by tag $tag)"
    verify_base_identity "$base"
}

build_with_kiri() {
    kiri build --network host -t "$IMAGE" -f "$DOCKERFILE" "$CONTEXT"
}

build_with_podman() {
    podman build -t "$IMAGE" -f "$DOCKERFILE" "$CONTEXT"
    # Import into the Docker/Kiri engine only when that path is in play.
    # main() reaches this builder solely as the Kiri-fail fallback, so a
    # docker CLI is present on every path that gets here.
    if [[ "$USING_KIRI" -eq 1 ]] && command -v docker >/dev/null 2>&1; then
        import_from_podman "$IMAGE"
        # podman tags local builds as localhost/<name>; Kiri needs the bare tag.
        if ! has_image "$IMAGE" && has_image "localhost/$IMAGE"; then
            log "Retagging localhost/$IMAGE as $IMAGE"
            docker tag "localhost/$IMAGE" "$IMAGE"
        fi
    fi
}

build_with_docker() {
    docker build -t "$IMAGE" -f "$DOCKERFILE" "$CONTEXT"
}

usage() {
    cat <<EOF
Usage: scripts/build-image.sh
  Builds $IMAGE (override IMAGE / DOCKER_HOST as needed).
  FORCE_PULL=1    re-pull and re-import the digest-pinned FROM image even
                  when its tag is already present locally.
EOF
}

main() {
    # Reject unknown arguments BEFORE handle_help: `--bogus --help` must
    # exit 2, while a bare -h/--help still exits 0 via handle_help.
    for arg in "$@"; do
        case "$arg" in
            -h | --help) ;;
            *)
                echo "build-image: unknown argument: $arg" >&2
                usage >&2
                exit 2
                ;;
        esac
    done
    handle_help usage "$@"
    # Every path (pull, podman import, tag checks) drives the docker CLI,
    # so fail up front with that fact instead of 'docker: command not found'.
    command -v docker >/dev/null 2>&1 \
        || die "docker CLI not found (required to pull/import and inspect the base image; podman-only and kiri-only builds are not supported — see docs/DEMO.md)"
    ensure_base_image

    if [[ "$USING_KIRI" -eq 1 ]]; then
        log "Building $IMAGE with kiri build (Forge)"
        if ! build_with_kiri; then
            log "kiri build failed; falling back to podman build"
            command -v podman >/dev/null 2>&1 || die "kiri build failed and podman is not installed"
            build_with_podman
        fi
    elif command -v docker >/dev/null 2>&1; then
        log "Building $IMAGE with docker"
        build_with_docker
    else
        die "neither kiri nor docker is installed"
    fi

    # docker is guaranteed by the gate in main() before ensure_base_image.
    has_image "$IMAGE" || die "$IMAGE is not present after the build"
    log "Built $IMAGE"
    docker image inspect "$IMAGE" --format '    {{index .RepoTags 0}}  {{.Size}} bytes'
}

main "$@"
