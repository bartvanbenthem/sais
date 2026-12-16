# sais-agent

The built-in coding-agent harness of an `AIAgentRun`: the model loop through the stack's gateway,
the tools it gives the model, and the sandbox those tools run in. One static binary (musl, no TLS:
it only talks to the stack inside the cluster) in five roles:

| Role | Where | What |
|---|---|---|
| `install` | init container, sais-agent image | copies the binary into the pod's shared `bin` volume |
| `clone` | init container, sais-agent image | clones the branch (https, token from the environment) into the harness's private copy `/sais/repo`, then copies it to `/workspace` |
| `sandbox` | sidecar, **the tool image** | serves the workspace on `/sais/run/sandbox.sock`: read, write, edit, run commands, diff |
| `run` | main container, sais-agent image | the harness: model loop, MCP tools, then the result |
| `ping` | the sandbox's startup probe | |

## The boundary

```text
            harness container                         sandbox container (tool image)
   keys: gateway, MCP, git token              no keys, no token, no service account token
   /sais/repo: private copy                   /workspace: the agent's
        │                                          ▲
        │ model ◀── gateway                        │ read_file, write_file, edit_file,
        │ MCP tools ◀── stacks' sais-mcp           │ run_command (sh -c, process group killed after)
        └──────────── JSON lines over a Unix socket ┘
   result: git apply <the sandbox's diff> in /sais/repo, commit, push sais/<run>
```

What the model makes the sandbox do (a prompt injection in the repository or in a retrieved document
included) runs without any credential. The harness takes only data back: tool output (capped, for
the model) and a patch. It never runs git in the workspace, where a hook or config the agent wrote
would run. It applies the patch to its private copy, which `git apply` protects: no paths in `.git`,
none through symbolic links. It only pushes branches under `sais/`, never with force.

## The loop

The model (OpenAI chat completions with tools, `temperature 0`) gets the harness's instructions,
the agent's `instructions` and the task. It calls tools until it answers without one, which is its
summary, or until `maxSteps` model calls or `maxTokens` tokens. A run stopped by a limit still
publishes what it did, with ending `limitReached`.

| Tool | What |
|---|---|
| `read_file` | lines of a file, numbered (2000 by default, `offset`, `limit`) |
| `write_file` | creates or replaces a file |
| `edit_file` | replaces exactly one occurrence of `old_text` |
| `run_command` | `sh -c` in the workspace, stdout and stderr together, at most `commandTimeoutSeconds`; the start and the end of long output |
| `<stack>__<tool>` | the MCP tools of each stack in the agent's `mcp`, as its client there |

Build output and caches (`__pycache__/`, `node_modules/`, `.venv/`, ...) stay out of the result even
when the repository doesn't ignore them.

## Output

- **stdout**: the transcript. The model's text per step, each tool call and whether it worked,
  the patch, and the outcome. Read it with `kubectl logs job/<run> -c harness`.
- **stderr**: JSON audit lines (each model step with its tokens, each tool call with its arguments
  cut to 300 bytes, and the size of its result).
- **`/dev/termination-log`**: the outcome as JSON (`ending`, `summary`, `branch`, `commit`,
  `changedFiles`, `steps`, `tokens`, at most 4096 bytes), which sais-operator copies into the run's
  status.

## Develop

```sh
cargo test -p sais-agent                        # with real git and processes
cargo build --release -p sais-agent --target x86_64-unknown-linux-musl
docker build -f agent/Dockerfile -t ghcr.io/bartvanbenthem/sais-agent:v0.1.0 .
```

To try the harness without a cluster: run `sais-agent sandbox --socket <dir>/sandbox.sock
--workspace <checkout>` in a container of a tool image (`--network none`), and `sais-agent run
--config <config.json> --socket <dir>/sandbox.sock --repo <private clone>` with `OPENAI_BASE_URL`
and `OPENAI_API_KEY` of a stack's gateway (a port-forward of `<stack>-gateway`). The config is what
the operator writes, see `src/config.rs`.
