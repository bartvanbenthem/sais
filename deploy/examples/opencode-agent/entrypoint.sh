#!/bin/sh
# The contract of an AIAgent's own image, for OpenCode:
#   in:  SAIS_TASK, SAIS_INSTRUCTIONS, SAIS_MODEL, SAIS_WORKSPACE (the clone),
#        OPENAI_BASE_URL + OPENAI_API_KEY (the stack's gateway, as the agent's client),
#        MCP_URL + MCP_API_KEY (the first stack of spec.mcp, if any),
#        SAIS_PUSH_BRANCH + GIT_TOKEN (+ GIT_USERNAME) when repository.push is true
#   out: stdout is the transcript (kubectl logs job/<run> -c agent),
#        /dev/termination-log becomes the run's status.summary (at most 4096 bytes),
#        exit status non-zero fails the run.
#
# Unlike the built-in harness, OpenCode's shell runs in this same container,
# next to the gateway key, the MCP key and (with push) the git token.
set -eu

config=/tmp/opencode.json
transcript=/tmp/transcript

write_config() {
  mcp='{}'
  if [ -n "${MCP_URL:-}" ]; then
    mcp=$(cat <<EOF
{"stack": {"type": "remote", "url": "$MCP_URL", "enabled": true,
           "headers": {"Authorization": "Bearer {env:MCP_API_KEY}"}}}
EOF
)
  fi
  cat > "$config" <<EOF
{
  "\$schema": "https://opencode.ai/config.json",
  "provider": {
    "sais": {
      "npm": "@ai-sdk/openai-compatible",
      "name": "SAIS gateway",
      "options": {"baseURL": "$OPENAI_BASE_URL", "apiKey": "{env:OPENAI_API_KEY}"},
      "models": {"$SAIS_MODEL": {"name": "$SAIS_MODEL", "tool_call": true}}
    }
  },
  "model": "sais/$SAIS_MODEL",
  "mcp": $mcp,
  "permission": {"edit": "allow", "bash": "allow", "webfetch": "deny"},
  "share": "disabled",
  "autoupdate": false
}
EOF
}

prompt() {
  if [ -n "${SAIS_INSTRUCTIONS:-}" ]; then
    printf '%s\n\n' "$SAIS_INSTRUCTIONS"
  fi
  printf '%s\n' "$SAIS_TASK"
}

# Lines for the summary as well as the log.
say() {
  echo "$*" | tee -a "$transcript"
}

# Prints the workspace's changes and, with SAIS_PUSH_BRANCH, commits and
# pushes them as that branch, never with force. The token goes to git through
# a credential helper, not into the remote URL. A git error ends the script
# (set -e), so the run fails.
publish() {
  git -c core.hooksPath=/dev/null add -A
  if git diff --cached --quiet; then
    say "no changes"
    return
  fi
  echo "=== patch"
  git diff --cached --stat | tee -a "$transcript"
  git diff --cached
  if [ -z "${SAIS_PUSH_BRANCH:-}" ]; then
    say "not pushed (repository.push is false): the patch is in the log"
    return
  fi
  git -c core.hooksPath=/dev/null -c user.name=sais -c user.email=sais@localhost \
    commit --quiet --no-verify -m "sais: $SAIS_RUN"
  git -c core.hooksPath=/dev/null \
    -c credential.helper= \
    -c 'credential.helper=!f() { echo "username=${GIT_USERNAME:-x-access-token}"; echo "password=$GIT_TOKEN"; }; f' \
    push --quiet --no-verify origin "HEAD:refs/heads/$SAIS_PUSH_BRANCH"
  say "pushed $SAIS_PUSH_BRANCH"
}

# The end of the transcript becomes the summary (the operator keeps 4096
# bytes), also when the script fails.
trap 'tail -c 4000 "$transcript" > /dev/termination-log' EXIT

cd "$SAIS_WORKSPACE"
write_config
export OPENCODE_CONFIG="$config"
: > "$transcript"

# OpenCode's status survives the pipe through tee.
{ opencode run --model "sais/$SAIS_MODEL" "$(prompt)" || echo "$?" > /tmp/opencode-status; } 2>&1 | tee -a "$transcript"
if [ -s /tmp/opencode-status ]; then
  say "opencode failed with status $(cat /tmp/opencode-status)"
  exit 1
fi
publish
