#!/usr/bin/env bash
# Starts an AIAgentRun and follows it: why it waits (if it does), the
# harness's transcript while it works, then the run's status.
#
#   ./run.sh runs/fix-autoscaler.yaml
#
# A run is final, so starting one again deletes the earlier run of that name
# first (with its Job and logs).
#
# Environment: NAMESPACE (demo).
set -euo pipefail

FILE=${1:?usage: run.sh <AIAgentRun manifest>}
NS=${NAMESPACE:-demo}
NAME=$(kubectl apply --dry-run=client -f "$FILE" -o jsonpath='{.metadata.name}')
SELECTOR="sais.cndev.nl/agent-run=$NAME"

run_field() { # a jsonpath of the run's status
  kubectl -n "$NS" get airun "$NAME" -o jsonpath="{.status.$1}" 2>/dev/null || true
}

kubectl -n "$NS" delete airun "$NAME" --ignore-not-found --wait >/dev/null
kubectl apply -f "$FILE" >/dev/null
echo "run $NAME started"

# Until the harness runs: the run's message says what it waits for.
last=""
while true; do
  phase=$(run_field phase)
  case "$phase" in Succeeded|Failed) break ;; esac
  state=$(kubectl -n "$NS" get pod -l "$SELECTOR" \
    -o jsonpath='{.items[0].status.containerStatuses[?(@.name=="harness")].state}' 2>/dev/null || true)
  case "$state" in *running*|*terminated*) break ;; esac
  message="${phase:-Pending}: $(run_field message)"
  if [ "$message" != "$last" ]; then echo "  $message"; last=$message; fi
  sleep 2
done

pod=$(kubectl -n "$NS" get pod -l "$SELECTOR" -o name 2>/dev/null | head -1)
if [ -n "$pod" ]; then
  echo "--- transcript ($pod, container harness)"
  kubectl -n "$NS" logs -f "$pod" -c harness || true
fi

# The operator copies the outcome into the run within seconds.
until case "$(run_field phase)" in Succeeded|Failed) true ;; *) false ;; esac; do sleep 2; done
echo
kubectl -n "$NS" get airun "$NAME" -o wide
echo
echo "summary:"
run_field summary | sed 's/^/  /'
echo
