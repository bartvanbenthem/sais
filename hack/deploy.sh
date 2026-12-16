#!/usr/bin/env bash
# Deploys the released sais-operator, sais-mcp and sais-agent to a live cluster: the versions this
# checkout names (set them with hack/release.sh and push the images first).
#
#   hack/deploy.sh [--context NAME] [--stacks-only] [--dry-run] [--yes] [--timeout 10m]
#
#   --context      the kubeconfig context (default: the current one)
#   --stacks-only  deploy deploy/operator-stacks-only.yaml instead of deploy/operator.yaml
#                  (found from the running operator when there is one)
#   --dry-run      validate on the server (kubectl --dry-run=server), change nothing
#   --yes          don't ask before applying
#   --timeout      how long to wait for each rollout (default 10m)
#
# It applies the CRDs and the operator, waits for the operator's rollout, then for every MCP server
# to roll to the new default sais-mcp image (stacks that set spec.mcp.image keep theirs). New
# AIAgentRuns use the new sais-agent image; runs that already started keep the old one.
set -euo pipefail

readonly REGISTRY="ghcr.io/bartvanbenthem"
readonly NAMESPACE="sais-system"
readonly DEPLOYMENT="sais-operator"
readonly FULL_MANIFEST="deploy/operator.yaml"
readonly STACKS_ONLY_MANIFEST="deploy/operator-stacks-only.yaml"
# The manifest kinds an image tag can point at (single- and multi-platform, OCI and Docker).
readonly MANIFEST_TYPES="application/vnd.oci.image.index.v1+json, application/vnd.oci.image.manifest.v1+json, application/vnd.docker.distribution.manifest.v2+json, application/vnd.docker.distribution.manifest.list.v2+json"
# Seconds between checks while waiting for the MCP servers to pick up the new image.
readonly POLL_SECONDS=5

cd "$(dirname "$0")/.."

usage() {
    sed -n '2,16p' "$0" | sed 's/^# \{0,1\}//'
    exit "${1:-0}"
}

die() {
    echo "error: $*" >&2
    exit 1
}

warn() {
    echo "warning: $*" >&2
}

# kubectl against the chosen context, so a context switch mid-run can't redirect the deploy.
kube() {
    kubectl --context "$CONTEXT" "$@"
}

# Prints the first "sais-<image>:v..." reference in a file, with its registry.
image_in_file() {
    local image="$1" file="$2" reference
    reference="$(grep -oE "${REGISTRY}/sais-${image}:v[0-9A-Za-z.+-]+" "$file" | head -n1)"
    [[ -n "$reference" ]] || die "$file: no sais-${image} image found"
    echo "$reference"
}

# Converts a duration such as 10m, 90s or 1h into seconds.
duration_seconds() {
    local duration="$1"
    case "$duration" in
        *h) echo $(( ${duration%h} * 3600 )) ;;
        *m) echo $(( ${duration%m} * 60 )) ;;
        *s) echo "${duration%s}" ;;
        *) die "not a duration: $duration (expected e.g. 10m)" ;;
    esac
}

# Fails when an image can't be pulled anonymously, so the cluster never waits on an image it can't
# pull. Asks ghcr.io's registry API directly: podman's "docker manifest inspect" rejects
# single-platform images.
check_image_pushed() {
    local reference="$1"
    local path="${reference#ghcr.io/}"
    local repository="${path%%:*}" tag="${path#*:}"
    local token status
    token="$(curl -fsS "https://ghcr.io/token?scope=repository:${repository}:pull" \
        | sed -n 's/.*"token":"\([^"]*\)".*/\1/p')" || die "can't reach ghcr.io"
    status="$(curl -s -o /dev/null -w '%{http_code}' -I -H "Authorization: Bearer ${token}" \
        -H "Accept: ${MANIFEST_TYPES}" "https://ghcr.io/v2/${repository}/manifests/${tag}")"
    [[ "$status" == "200" ]] \
        || die "$reference can't be pulled (HTTP $status): push it with hack/release.sh --push and make the package public"
}

# Prints the controllers of the running operator, or nothing when it isn't installed.
running_controllers() {
    kube -n "$NAMESPACE" get deployment "$DEPLOYMENT" \
        -o jsonpath='{.spec.template.spec.containers[0].env[?(@.name=="SAIS_CONTROLLERS")].value}' \
        2>/dev/null || true
}

# Picks the manifest: the flag, else the one matching the running operator. Switching between the
# two would change the operator's permissions, so a mismatch stops the deploy.
choose_manifest() {
    local stacks_only="$1" controllers
    controllers="$(running_controllers)"
    if [[ -z "$controllers" ]]; then
        if $stacks_only; then echo "$STACKS_ONLY_MANIFEST"; else echo "$FULL_MANIFEST"; fi
        return
    fi
    local running_full=false
    [[ ",$controllers," == *",platform,"* ]] && running_full=true
    if $stacks_only && $running_full; then
        die "the running operator runs the platform controller ($controllers); --stacks-only would remove it"
    fi
    if $running_full; then echo "$FULL_MANIFEST"; else echo "$STACKS_ONLY_MANIFEST"; fi
}

# Warns about settings on the live Deployment that override the defaults, since kubectl apply
# keeps env vars it didn't set (e.g. from the agent demo's "kubectl set env").
warn_about_overrides() {
    local name value
    for name in SAIS_MCP_IMAGE SAIS_AGENT_IMAGE; do
        value="$(kube -n "$NAMESPACE" get deployment "$DEPLOYMENT" \
            -o jsonpath="{.spec.template.spec.containers[0].env[?(@.name==\"$name\")].value}" 2>/dev/null || true)"
        if [[ -n "$value" ]]; then
            warn "the operator sets $name=$value, which overrides the new default;" \
                 "remove it with: kubectl -n $NAMESPACE set env deploy/$DEPLOYMENT $name-"
        fi
    done
}

confirm() {
    local answer
    read -r -p "Deploy to context \"$CONTEXT\"? [y/N] " answer
    [[ "$answer" == "y" || "$answer" == "Y" ]] || die "cancelled"
}

apply_manifests() {
    local manifest="$1" dry_run="$2"
    local dry_run_flag=()
    $dry_run && dry_run_flag=(--dry-run=server)
    kube apply --server-side "${dry_run_flag[@]}" -f deploy/crds/
    kube apply "${dry_run_flag[@]}" -f "$manifest"
}

wait_for_operator() {
    local expected_image="$1" timeout="$2" image
    kube -n "$NAMESPACE" rollout status "deployment/$DEPLOYMENT" --timeout "$timeout"
    image="$(kube -n "$NAMESPACE" get deployment "$DEPLOYMENT" -o jsonpath='{.spec.template.spec.containers[0].image}')"
    [[ "$image" == "$expected_image" ]] || die "the operator runs $image, expected $expected_image"
}

# Prints "namespace stack deployment image" for every MCP server.
list_mcp_servers() {
    kube get deployments --all-namespaces -l app.kubernetes.io/name=sais-mcp \
        -o jsonpath='{range .items[*]}{.metadata.namespace} {.metadata.labels.sais\.cndev\.nl/stack} {.metadata.name} {.spec.template.spec.containers[0].image}{"\n"}{end}'
}

# Prints the image an AIStack pins in spec.mcp.image, or nothing.
pinned_mcp_image() {
    local namespace="$1" stack="$2"
    kube -n "$namespace" get aistack "$stack" -o jsonpath='{.spec.mcp.image}' 2>/dev/null || true
}

# Waits until every MCP server without a pinned image runs the new one and has rolled out.
wait_for_mcp_servers() {
    local expected_image="$1" timeout="$2"
    local deadline=$(( SECONDS + $(duration_seconds "$timeout") ))
    local namespace stack deployment image pending
    while true; do
        pending=0
        while read -r namespace stack deployment image; do
            [[ -n "$deployment" ]] || continue
            [[ -z "$(pinned_mcp_image "$namespace" "$stack")" ]] || continue
            [[ "$image" == "$expected_image" ]] || pending=$(( pending + 1 ))
        done < <(list_mcp_servers)
        [[ "$pending" -eq 0 ]] && break
        (( SECONDS < deadline )) || die "$pending MCP server(s) still not on $expected_image after $timeout"
        echo "waiting for $pending MCP server(s) to get $expected_image ..."
        sleep "$POLL_SECONDS"
    done

    while read -r namespace stack deployment image; do
        [[ -n "$deployment" ]] || continue
        if [[ -n "$(pinned_mcp_image "$namespace" "$stack")" ]]; then
            echo "$namespace/$deployment: pinned to $image by spec.mcp.image, left alone"
            continue
        fi
        kube -n "$namespace" rollout status "deployment/$deployment" --timeout "$timeout"
    done < <(list_mcp_servers)
}

main() {
    local stacks_only=false dry_run=false assume_yes=false timeout="10m"
    CONTEXT=""
    while [[ $# -gt 0 ]]; do
        case "$1" in
            --context) CONTEXT="${2:?--context needs a name}"; shift 2 ;;
            --stacks-only) stacks_only=true; shift ;;
            --dry-run) dry_run=true; shift ;;
            --yes) assume_yes=true; shift ;;
            --timeout) timeout="${2:?--timeout needs a duration}"; shift 2 ;;
            -h | --help) usage ;;
            *) echo "unknown argument: $1" >&2; usage 1 ;;
        esac
    done
    duration_seconds "$timeout" >/dev/null
    [[ -n "$CONTEXT" ]] || CONTEXT="$(kubectl config current-context)" || die "no kubeconfig context"
    readonly CONTEXT

    local manifest operator_image mcp_image agent_image
    manifest="$(choose_manifest "$stacks_only")"
    operator_image="$(image_in_file operator "$manifest")"
    mcp_image="$(image_in_file mcp operator/src/stack/mcp.rs)"
    agent_image="$(image_in_file agent operator/src/main.rs)"

    for image in "$operator_image" "$mcp_image" "$agent_image"; do
        check_image_pushed "$image"
    done

    echo "Context:   $CONTEXT"
    echo "Manifest:  $manifest"
    echo "Operator:  $operator_image"
    echo "MCP:       $mcp_image (default of every stack without spec.mcp.image)"
    echo "Agent:     $agent_image (default of new AIAgentRuns)"
    if ! git diff --quiet HEAD -- deploy/ operator/ mcp/ agent/; then
        warn "the checkout has uncommitted changes; you deploy what is on disk"
    fi
    warn_about_overrides

    if $dry_run; then
        apply_manifests "$manifest" true
        echo "Dry run: the server accepted the manifests; nothing changed."
        return
    fi
    $assume_yes || confirm

    apply_manifests "$manifest" false
    wait_for_operator "$operator_image" "$timeout"
    wait_for_mcp_servers "$mcp_image" "$timeout"
    echo "Deployed $operator_image, $mcp_image and $agent_image to $CONTEXT."
}

main "$@"
