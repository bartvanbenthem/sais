#!/usr/bin/env bash
# Sets new versions for the sais-operator, sais-mcp and sais-agent images in every file that
# names them (the list in README.md#release), runs the checks, and optionally builds and pushes
# the images.
#
#   hack/release.sh --operator v0.3.0 --mcp v0.1.2 --agent v0.1.1 [--build | --push]
#
# Give only the images you release. Versions are semver, with or without the leading "v".
# --build builds the released images, --push builds and pushes them. Without either, the script
# only edits the files and runs the checks, so you can review the diff first.
set -euo pipefail

readonly REGISTRY="ghcr.io/bartvanbenthem"
# A tag as it appears in the files: v, then semver with an optional pre-release suffix.
readonly TAG_PATTERN='v[0-9]+\.[0-9]+\.[0-9]+(-[0-9A-Za-z.-]+)?'

cd "$(dirname "$0")/.."

usage() {
    sed -n '2,10p' "$0" | sed 's/^# \{0,1\}//'
    exit "${1:-0}"
}

die() {
    echo "error: $*" >&2
    exit 1
}

# Prints the version as vX.Y.Z, or fails when it isn't semver.
normalize_version() {
    local version="v${1#v}"
    [[ "$version" =~ ^${TAG_PATTERN}$ ]] || die "not a version: $1 (expected e.g. v1.2.3)"
    echo "$version"
}

# Replaces every "sais-<image>:v..." tag in the given files and checks each file got the new one.
set_image_tag() {
    local image="$1" version="$2"
    shift 2
    local file
    for file in "$@"; do
        sed -E -i "s#sais-${image}:${TAG_PATTERN}#sais-${image}:${version}#g" "$file"
        grep -q "sais-${image}:${version}" "$file" || die "$file: no sais-${image} tag found"
    done
}

# Sets the [package] version of a crate (without the leading v).
set_crate_version() {
    local manifest="$1" version="$2"
    sed -E -i "0,/^version = \"[^\"]*\"/s//version = \"${version#v}\"/" "$manifest"
    grep -q "^version = \"${version#v}\"" "$manifest" || die "$manifest: no package version found"
}

# Replaces a pattern in one file and checks the result is there.
set_in_file() {
    local file="$1" pattern="$2" replacement="$3"
    sed -E -i "s#${pattern}#${replacement}#" "$file"
    grep -qF "$replacement" "$file" || die "$file: \"$pattern\" not found"
}

release_operator() {
    local version="$1"
    set_crate_version operator/Cargo.toml "$version"
    set_image_tag operator "$version" README.md deploy/operator.yaml deploy/operator-stacks-only.yaml
    set_in_file demo/agent/README.md "operator from ${TAG_PATTERN}" "operator from ${version}"
}

release_mcp() {
    local version="$1"
    set_crate_version mcp/Cargo.toml "$version"
    set_image_tag mcp "$version" README.md operator/src/stack/mcp.rs
    set_in_file mcp/Makefile "^VERSION \\?= ${TAG_PATTERN}" "VERSION ?= ${version}"
}

release_agent() {
    local version="$1"
    set_crate_version agent/Cargo.toml "$version"
    set_image_tag agent "$version" README.md agent/README.md operator/src/main.rs demo/agent/README.md
}

run_checks() {
    cargo build --workspace --all-targets
    cargo test --workspace
    cargo clippy --workspace --all-targets -- -D warnings
}

build_image() {
    local image="$1" version="$2"
    case "$image" in
        operator) docker build -t "${REGISTRY}/sais-operator:${version}" . ;;
        mcp) docker build --build-arg "VERSION=${version}" -f mcp/Dockerfile \
                 -t "${REGISTRY}/sais-mcp:${version}" . ;;
        agent) docker build -f agent/Dockerfile -t "${REGISTRY}/sais-agent:${version}" . ;;
    esac
}

main() {
    local operator_version="" mcp_version="" agent_version="" build=false push=false
    while [[ $# -gt 0 ]]; do
        case "$1" in
            --operator) operator_version="$(normalize_version "${2:?--operator needs a version}")"; shift 2 ;;
            --mcp) mcp_version="$(normalize_version "${2:?--mcp needs a version}")"; shift 2 ;;
            --agent) agent_version="$(normalize_version "${2:?--agent needs a version}")"; shift 2 ;;
            --build) build=true; shift ;;
            --push) build=true; push=true; shift ;;
            -h | --help) usage ;;
            *) echo "unknown argument: $1" >&2; usage 1 ;;
        esac
    done
    [[ -n "$operator_version$mcp_version$agent_version" ]] || usage 1

    # The operator names the default sais-mcp and sais-agent images, so they ship with it.
    if [[ -z "$operator_version" ]]; then
        echo "warning: the operator's default images change, but --operator isn't set;" \
             "the running operator keeps the old ones until you release it" >&2
    fi

    [[ -n "$operator_version" ]] && release_operator "$operator_version"
    [[ -n "$mcp_version" ]] && release_mcp "$mcp_version"
    [[ -n "$agent_version" ]] && release_agent "$agent_version"

    run_checks

    local -A released=([operator]="$operator_version" [mcp]="$mcp_version" [agent]="$agent_version")
    local image
    for image in operator mcp agent; do
        local version="${released[$image]}"
        [[ -n "$version" ]] || continue
        if $build; then build_image "$image" "$version"; fi
        if $push; then docker push "${REGISTRY}/sais-${image}:${version}"; fi
    done

    echo
    git status --short
    echo
    echo "Tags in the repository now:"
    grep -rnE "sais-(operator|mcp|agent):v" --exclude-dir=target --exclude-dir=.git . || true
}

main "$@"
