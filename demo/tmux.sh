#!/usr/bin/env bash
# Starts the demo's port-forwards in a tmux session, plus a window for the demo commands.
#
#   window dev-assistant-mcp  kubectl port-forward svc/dev-assistant-mcp 8765:80  (OpenCode's sais-kb)
#   window company-docs-mcp   kubectl port-forward svc/company-docs-mcp 8766:80   (company-kb, the RAG demo)
#   window demo               a shell in demo/rag with ~/.config/sais/env loaded
#
# A port-forward that drops (idle timeout, pod restart) restarts after 2 seconds.
# Running the script again attaches to the session. Stop it with: tmux kill-session -t sais-demo
#
# Environment: SESSION (sais-demo), NAMESPACE (demo), SAIS_ENV (~/.config/sais/env).
set -euo pipefail

SESSION=${SESSION:-sais-demo}
NAMESPACE=${NAMESPACE:-demo}
ENV_FILE=${SAIS_ENV:-$HOME/.config/sais/env}
DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)

attach() {
  if [ -n "${TMUX:-}" ]; then tmux switch-client -t "$SESSION"; else tmux attach -t "$SESSION"; fi
}

if tmux has-session -t "$SESSION" 2>/dev/null; then
  attach
  exit 0
fi

[ -f "$ENV_FILE" ] || { echo "missing $ENV_FILE: see demo/opencode/README.md, Setup" >&2; exit 1; }

forward() { # window and service name, local port
  local cmd="while true; do kubectl -n $NAMESPACE port-forward svc/$1 $2:80; echo 'port-forward ended, restarting in 2s (Ctrl-C twice to stop)'; sleep 2; done"
  tmux send-keys -t "$SESSION:$1" "$cmd" C-m
}

tmux new-session -d -s "$SESSION" -n dev-assistant-mcp -c "$DIR"
forward dev-assistant-mcp 8765

tmux new-window -d -t "$SESSION" -n company-docs-mcp -c "$DIR"
forward company-docs-mcp 8766

tmux new-window -t "$SESSION" -n demo -c "$DIR/rag"
tmux send-keys -t "$SESSION:demo" \
  ". '$ENV_FILE' && export COMPANY_KB_KEY=\$SAIS_COMPANY_KB_KEY && clear && echo 'kb as OpenCode (read-only). Try: cargo run -q -- ask qst_0386'" C-m

attach
