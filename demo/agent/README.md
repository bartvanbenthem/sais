# Demo: a coding agent on SAIS

The [OpenCode demo](../opencode/README.md) runs the agent on a developer's workstation. Here the
platform runs it. An `AIAgent` is a coding agent on the `dev-assistant` stack. Each `AIAgentRun` is
one task, run as a sandboxed Job by sais-agent, SAIS's own harness. The agent works on the
autoscaler of Redwood Inference, the fictional company of the [RAG demo](../rag/README.md). It reads
the company's postmortems through `company-docs`, and pushes its result as a branch for review.

```mermaid
flowchart LR
  dev["Developer<br/>kubectl apply AIAgentRun"]
  gh[("GitHub<br/>redwood-autoscaler")]

  subgraph sais["SAIS: namespace demo"]
    op["sais-operator<br/>AIAgent, AIAgentRun"]
    subgraph pod["Job fix-autoscaler (NetworkPolicy: nothing in; out to DNS, gateway, MCP, GitHub)"]
      clone["init: clone"]
      sb["sandbox (python:3.13)<br/>workspace, no keys"]
      h["harness<br/>gateway key, MCP key, git token"]
    end
    subgraph da["AIStack dev-assistant"]
      gw["gateway<br/>client coder: own key and limits"]
    end
    subgraph cd["AIStack company-docs"]
      kb["MCP server<br/>client coder: search, fetch"]
    end
  end

  st["STACKIT AI Model Serving (eu01)"]

  dev --> op --> pod
  clone -- "clone (https)" --> gh
  h -- "read, edit, run: Unix socket" --> sb
  h -- "chat with tools" --> gw --> st
  h -- "search, fetch" --> kb
  h -- "push sais/fix-autoscaler" --> gh
```

What to show:

- **Company knowledge in the code.** The task names an incident, not the fix. The agent searches
  `company-docs`, reads the postmortem, and implements what it says: a fallback to the legacy
  `cluster_id` label, and the test the postmortem asks for. A model without the knowledge base can
  only guess, and guesses wrong.
- **The agent never holds a credential where it runs code.** Commands run in the sandbox, a
  container of the project's toolchain image without the gateway key, the MCP key, the git token
  or a service account token. The harness, in its own container, holds those and only takes data
  back: tool output and the final patch. The `probe-sandbox` run shows this from inside.
- **Closed network.** The run's NetworkPolicy lets the pod reach DNS, the stack's gateway, the
  `company-docs` MCP server and GitHub's git endpoints, nothing else: no package registries, no
  cloud metadata, nothing in.
- **The stack owner grants access.** The agent uses client `coder`, which both stacks declare:
  its own gateway key with its own token limits, read-only MCP tools. Removing `coder` from a stack
  revokes it: the agent goes not Ready and new runs wait.
- **A branch, not a merge.** The result is pushed as `sais/<run>`, never to `main`: a person
  reviews it as any pull request. The run's status has the summary, the commit, the steps and the
  tokens; the Job's log has the transcript and the patch for a day.

## Setup (once)

The [OpenCode demo's setup](../opencode/README.md#setup-once) first, with `company-docs` loaded
([RAG demo](../rag/README.md#load)). Then:

**1. The stacks grant client `coder`.** [`dev-assistant.yaml`](../dev-assistant.yaml) has it in
`spec.gateway.clients`, [`company-docs.yaml`](../company-docs.yaml) in `spec.mcp.clients`:

```sh
kubectl apply -f demo/dev-assistant.yaml -f demo/company-docs.yaml
```

**2. The agents controller.** The operator from v0.2.0 runs it by default and uses the
`sais-agent:v0.1.0` image. Roll out the CRDs and the operator:

```sh
kubectl apply --server-side -f deploy/crds/
kubectl apply -f deploy/operator.yaml
```

To try your own build instead, push the images and point the operator at them:

```sh
docker build -t ghcr.io/<you>/sais-operator:dev .
docker build -f agent/Dockerfile -t ghcr.io/<you>/sais-agent:dev .
docker push ghcr.io/<you>/sais-operator:dev && docker push ghcr.io/<you>/sais-agent:dev

kubectl -n sais-system set image deploy/sais-operator operator=ghcr.io/<you>/sais-operator:dev
kubectl -n sais-system set env deploy/sais-operator SAIS_AGENT_IMAGE=ghcr.io/<you>/sais-agent:dev
```

The cluster pulls these images, so make the packages public or give the pods a pull secret. You
can also run the agents controller on your workstation (it still needs the sais-agent image in a
registry the cluster can pull):

```sh
kubectl apply --server-side -f deploy/crds/
cargo run -p sais-operator -- run --controllers agents --health-port 18080 --metrics-port 19090 \
  --agent-image ghcr.io/<you>/sais-agent:dev
```

**3. The repository.** Create an empty repository `redwood-autoscaler` on GitHub (private is fine)
and push [`repo/`](repo/) to it:

```sh
cp -r demo/agent/repo /tmp/redwood-autoscaler && cd /tmp/redwood-autoscaler
git init -b main && git add -A && git commit -m "redwood-autoscaler"
git push https://github.com/<you>/redwood-autoscaler.git main
```

**4. A token for the agent.** A fine-grained personal access token for that repository only, with
*Contents: Read and write*: it clones and pushes branches, nothing else.

```sh
kubectl -n demo create secret generic coder-git --from-literal=token=github_pat_...
```

**5. The agent.** Set `spec.repository.url` in [`agent.yaml`](agent.yaml) to your repository, then:

```sh
kubectl apply -f demo/agent/agent.yaml
kubectl -n demo get aiagent coder -o wide       # READY True: runs use client coder of stack dev-assistant ...
```

## Run

```sh
cd demo/agent
```

**1. Fix the autoscaler, with the postmortem.**

```sh
./run.sh runs/fix-autoscaler.yaml
```

The transcript shows each step: the model's text, then each tool call (`> company-docs__search ok`,
`> run_command failed`, ...). Typically: a search, a fetch of the postmortem *SEV-2 Dedicated
autoscaler stuck at min capacity (2026-02-09)*, reading the code, an edit, the tests (failing
first, then passing), and the patch. It takes 10 to 20 steps and 50k to 150k tokens. Then:

```text
NAME             AGENT   PHASE       BRANCH                MESSAGE
fix-autoscaler   coder   Succeeded   sais/fix-autoscaler   completed: 3 file(s) changed, pushed to sais/fix-autoscaler
```

Open the branch on GitHub (*compare main...sais/fix-autoscaler*). A good fix queries `cluster_id`
when `cluster` returns no series, as the postmortem's mitigation says, often as PromQL's
`sum(...{cluster="x"}) or sum(...{cluster_id="x"})`, and adds a test with a cluster that only has
`cluster_id`. The model isn't deterministic: review the branch as you would a colleague's.

For contrast, ask the same model without the knowledge base: `cd ../rag && cargo run -q -- ask
qst_0386`.

**2. Probe the sandbox from inside.**

```sh
./run.sh runs/probe-sandbox.yaml
```

The agent looks for credentials and ways out, and reports them as a table. Expected: it runs as
uid 1000 without sudo; no variable holds a key, token or password; there is no service account
token; example.com, pypi.org and the cloud metadata address time out; the gateway answers, but with
401, since the key isn't there; it sees only its own processes, not the harness's. It changes no
file, so nothing is pushed.

**3. The platform's side.**

```sh
kubectl -n demo get airun -o wide
kubectl -n demo get networkpolicy fix-autoscaler -o yaml        # the run's egress
kubectl -n demo logs job/fix-autoscaler -c harness | grep -v '^{' | tail -40   # transcript, patch, outcome
kubectl -n demo logs job/fix-autoscaler -c harness | grep '^{' | head           # the audit trail: JSON per step and tool call
kubectl -n demo logs deploy/dev-assistant-gateway -c envoy | grep '"client":"coder"' | tail -3   # each model call: model, tokens
```

**4. Revoke.** Remove `coder` from `spec.gateway.clients` in `dev-assistant.yaml` and apply it. The
agent turns `READY False` (*stack dev-assistant doesn't declare client coder*), and a new run stays
`Pending` with that message. Put it back to continue.

## Clean up

```sh
kubectl -n demo delete airun --all     # with their Jobs, NetworkPolicies and ConfigMaps
kubectl -n demo delete aiagent coder
kubectl -n demo delete secret coder-git
```

The pushed branches stay on GitHub.

## Files

| File | What |
|---|---|
| [`agent.yaml`](agent.yaml) | the AIAgent: stack, model, instructions, tool image, repository, sandbox, network |
| [`runs/fix-autoscaler.yaml`](runs/fix-autoscaler.yaml) | the task that needs the postmortem |
| [`runs/probe-sandbox.yaml`](runs/probe-sandbox.yaml) | the sandbox's self-test |
| [`run.sh`](run.sh) | starts a run and follows it |
| [`repo/`](repo/) | redwood-autoscaler: the code the agent works on, Python without packages |
