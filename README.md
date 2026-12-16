# SAIS
<strong>Sovereign AI Services</strong>

SAIS is a Kubernetes operator for the platform side of generative AI services and agents, on
infrastructure you own. One operator, built in Rust on [koprs](https://github.com/bartvanbenthem/koprs),
does two things:

- **It installs the AI platform**: the operators the stacks build on (CloudNativePG, the Valkey
  operator, Envoy Gateway, Agent Router, KServe, cert-manager, the Prometheus Operator), with Helm,
  or it uses the ones the cluster already runs for other solutions.
- **It runs AI stacks**: per AI service, a PostgreSQL with pgvector, a (semantic) cache,
  self-hosted models on vLLM, a model gateway with a key per client, and an MCP server for agents,
  wired together behind one connection Secret.
- **It runs coding agents on a stack**: one sandboxed Job per task, with a built-in harness or your
  own agent image, the stack's gateway and MCP tools, and the result pushed as a branch.

| API (`sais.cndev.nl/v1alpha1`) | Scope | What |
|---|---|---|
| `AIPlatform` | cluster | The operators the platform builds on: per operator, installed by SAIS or provided by the cluster |
| `AIStack` | namespace | One AI service's stack: `database`, `cache`, `models`, `gateway`, `mcp` |
| `AIAgent` | namespace | A coding agent on a stack: model, harness or image, repository, sandbox, network |
| `AIAgentRun` | namespace | One task of an agent: a Job, its outcome in the status |

```yaml
apiVersion: sais.cndev.nl/v1alpha1
kind: AIStack
metadata:
  name: support-bot
  namespace: demo
spec:
  cache:
    mode: semantic
  models:
    - name: qwen3-8b
      uri: hf://Qwen/Qwen3-8B
      gpus: 1
      fallbacks: [gpt-4o-mini]
  gateway:
    providers:
      - name: gpt-4o-mini
        endpoint: https://api.openai.com/v1
        apiKeySecretRef: {name: openai}
```

The app reads Secret `support-bot-connection`: `DATABASE_URL` (and `DATABASE_HOST`, `_USER`, ...),
`VALKEY_URL`, `OPENAI_BASE_URL` + `OPENAI_API_KEY` (the gateway, the app's own key) and `MCP_URL` +
`MCP_API_KEY`.

## What a stack is

```text
 app / agent ──▶ gateway  <stack>-gateway  (Envoy Gateway + Agent Router)
      │            key per client, retries, fallbacks, token caps, access log
      │              ├──▶ self-hosted models  <stack>-<model>  (vLLM on KServe, llm-d's InferencePool)
      │              └──▶ providers           (OpenAI, Anthropic, Azure OpenAI, any OpenAI-compatible)
      ├──▶ cache     <stack>-cache    (Valkey; semantic: valkey-search)
      ├──▶ database  <stack>-db       (CloudNativePG, database app with pgvector)
      └──▶ mcp       <stack>-mcp      (sais-mcp: knowledge base and agent memory as MCP tools)
                        └── database, and embeddings through the gateway
```

| Part | Runs on | Objects (in the stack's namespace, owned by the AIStack) | Ready when |
|---|---|---|---|
| `database` | CloudNativePG | `Cluster` `<stack>-db` (image from ClusterImageCatalog `postgresql-standard-trixie`, tuned to its CPU and memory), `Database` `<stack>-db-app` with `vector` and `spec.database.extensions` | the Cluster's Ready condition |
| `cache` | Valkey operator | Secret `<stack>-cache` (password, generated once), `ValkeyCluster` `<stack>-cache` | state Ready |
| `models` | KServe | `LLMInferenceService` `<stack>-<model>` (vLLM; tensor parallel over its GPUs; llm-d scheduler with `prefixCacheAware`), with `tokenSecretRef` a token Secret and ServiceAccount | each server's Ready condition |
| `gateway` | Envoy Gateway + Agent Router | `EnvoyProxy`, `Gateway`, `SecurityPolicy` (API keys, Secret `<stack>-gateway-keys`), `ClientTrafficPolicy`, `BackendTrafficPolicy` (retries, fallbacks), `AIGatewayRoute`, per provider `Backend` + `AIServiceBackend` (+ `BackendTLSPolicy`, + `BackendSecurityPolicy`); limits: a rate limit `BackendTrafficPolicy`; `expose`: a second Gateway on a LoadBalancer with a cert-manager `Certificate` | the Gateway is Programmed (and the external one has a certificate and address) |
| `mcp` | sais-mcp | Secret `<stack>-mcp-keys` (a key per agent), ConfigMap, Deployment, Service, PodDisruptionBudget | a replica is ready (it checks the database and its tables) |
| monitoring | Prometheus Operator | a `PodMonitor` per part (vLLM, Envoy and Agent Router's token metrics, Valkey, CNPG, sais-mcp) | |

Every part is optional (`enabled: false`, or no `models`). A part whose operator isn't installed
doesn't stop the others: its condition (`DatabaseReady`, `CacheReady`, `ModelsReady`,
`GatewayReady`, `McpReady`) says which AIPlatform dependency to enable. Keys and passwords are
generated once and kept. What the spec no longer asks for is deleted (koprs's garbage collection on
the `sais.cndev.nl/stack` label); deleting the AIStack deletes the stack, data included.

See [`deploy/examples/`](deploy/examples/) for a full stack, a minimal one, and both kinds of platform.

## The platform: operators SAIS installs or shares

Every dependency has a mode:

| Mode | What SAIS does |
|---|---|
| `Auto` (default) | Uses the operator when its CRDs are there and SAIS's Helm release isn't (it belongs to someone else); installs it otherwise |
| `Managed` | Installs and upgrades it with Helm: `helm upgrade --install`, waiting until it's ready, again whenever the chart, version or values change |
| `External` | Never installs, upgrades or uninstalls it: checks its CRDs, and its configuration where SAIS relies on it, and reports it |
| `Disabled` | Not used: the stack parts that need it say so in their status |

So SAIS fits clusters that already run some of these operators for other solutions: a shared
cert-manager, Prometheus Operator or CloudNativePG stays the platform team's (`Auto` finds them, or
say `External`), and SAIS installs only what's missing. `namespace` says where an External operator
runs (for the compatibility checks) or where a Managed one goes; `version` and `values` (merged over
SAIS's defaults) tune a Managed one; `repository` points at a chart mirror for air-gapped sites.

| Dependency | Charts (tested version) | Namespace | Requires | Needed for |
|---|---|---|---|---|
| `certManager` | cert-manager `v1.21.2` | cert-manager | | KServe's webhook certificate, exposed gateways |
| `prometheusOperator` | kube-prometheus-stack `89.2.0` (operator only) | prometheus-operator-system | | PodMonitors |
| `cnpg` | cloudnative-pg `0.29.1` (CNPG 1.30) | cnpg-system | | `database`, `mcp` |
| `valkeyOperator` | valkey-operator `0.7.0` | valkey-operator-system | | `cache` |
| `envoyGateway` | gateway-helm `v1.9.2` | envoy-gateway-system | | `gateway` |
| `agentRouter` | ai-gateway-crds-helm, ai-gateway-helm `v1.2.0` | envoy-ai-gateway-system | envoyGateway | `gateway` |
| `kserve` | kserve-llmisvc-crd, -resources, kserve-runtime-configs `v0.21.0` | kserve | certManager, envoyGateway | `models` |

The AIPlatform installs them in that order, each once what it requires is ready, and reports each
in `status.dependencies` (mode as resolved, phase, Helm releases with the hash of what was
installed, compatibility warnings). Once a dependency is ready, whoever runs it, SAIS adds the
platform-wide objects that go with it: the ClusterImageCatalog (CNPG), the GatewayClass `sais`
(Envoy Gateway; `spec.gatewayClass`), a private CA ClusterIssuer `sais` (cert-manager; `spec.issuer`,
or name your own ACME issuer). With a Managed Envoy Gateway it also runs `sais-ratelimit`, the
Valkey that counts the gateways' token caps.

Some things go together, and SAIS handles them:

- **Envoy Gateway and Agent Router**: Envoy Gateway gets Agent Router's extension manager in its
  values, pointed at Agent Router's namespace. An External Envoy Gateway must have it too: SAIS
  checks `envoy-gateway-config` and warns when the extension manager, the Backend API or the rate
  limit backend is missing.
- **Envoy Gateway and KServe**: once KServe's InferencePool CRD is there, Envoy Gateway's values
  gain InferencePool backends, and the changed values upgrade the release.
- **KServe's webhook certificate**: SAIS restarts KServe's controller once the certificate is
  issued, once per install or upgrade.

One AIPlatform runs the platform (the oldest); `uninstallOnDelete: true` uninstalls SAIS's releases
when it's deleted (never External ones, and only after the last AIStack is gone). The GPUs are the
cluster's: the NVIDIA (or AMD) GPU Operator, so nodes offer `nvidia.com/gpu`.

## Install

```sh
kubectl apply --server-side -f deploy/crds/
kubectl apply -f deploy/operator.yaml                # all controllers (cluster-admin: it installs operators)
kubectl apply -f deploy/examples/platform.yaml       # or platform-shared-cluster.yaml
kubectl wait aiplatform/sais --for=condition=Ready --timeout=30m
kubectl get aiplatform sais -o jsonpath='{range .status.dependencies[*]}{.name}{"\t"}{.resolved}{"\t"}{.phase}{"\t"}{.message}{"\n"}{end}'

kubectl -n demo create secret generic openai --from-literal=apiKey=sk-...
kubectl apply -f deploy/examples/stack.yaml
kubectl -n demo get aistack support-bot -o wide
```

For a full demo (OpenCode on a stack with STACKIT models, an agent knowledge base and RAG over a
fictional company's documents), see [`demo/opencode/README.md`](demo/opencode/README.md).
For coding agents the platform runs (a sandboxed run that fixes a bug from a postmortem in the
company's knowledge base and pushes a branch), see [`demo/agent/README.md`](demo/agent/README.md).

When the platform team installs the operators itself, run only the stacks and agents controllers,
without Helm and without cluster-admin: [`deploy/operator-stacks-only.yaml`](deploy/operator-stacks-only.yaml)
(`--controllers stacks,agents`). It reads the GatewayClass and issuer from an AIPlatform if there is one.

## Coding agents

An `AIAgent` is a template; each `AIAgentRun` is one task, run as a Job of its own. The agent uses a
client its stack declares (`spec.gateway.clients`, and `spec.mcp.clients` of each stack in its
`mcp`): the stack's owner grants the key, and the client's token limits apply to the agent.

```yaml
apiVersion: sais.cndev.nl/v1alpha1
kind: AIAgent
metadata: {name: coder, namespace: demo}
spec:
  stack: dev-assistant                 # declares client coder
  model: qwen3-vl-235b
  mcp: [company-docs]                  # MCP tools of these stacks, as client coder
  harness: {toolImage: docker.io/library/python:3.13}
  repository: {url: https://github.com/example/calc.git, credentialsSecretRef: {name: coder-git}}
  network: {egress: [{cidr: 140.82.112.0/20, ports: [443]}]}
---
apiVersion: sais.cndev.nl/v1alpha1
kind: AIAgentRun
metadata: {name: fix-average, namespace: demo}
spec:
  agent: coder
  task: The tests in test_calc.py fail. Fix calc.py so that all tests pass.
```

```text
 AIAgentRun ──▶ ConfigMap <run>-config, NetworkPolicy <run>, Job <run>   (owned by the run)
                 pod:  init install, init clone ──▶ sidecar sandbox (tool image) ◀─ socket ─▶ harness
 status: phase, ending, summary, branch sais/<run>, commit, changedFiles, steps, tokens
```

- **Harness (built in)**: [`agent/`](agent/README.md), sais-agent. The harness container holds the
  gateway key, the MCP keys and the git token. The sandbox, a sidecar in your tool image (the
  project's toolchain), holds none of them and is where every file operation and command the model
  asks for runs. The harness takes only output and the final patch back, applies the patch to its
  own clone, and pushes branch `sais/<run>`. Limits: `harness.maxSteps`, `maxTokens`,
  `commandTimeoutSeconds`, `maxOutputBytes`, and the run's `timeoutSeconds`.
- **Your own image** (`spec.image`): the clone, then your image in `/workspace` with `SAIS_TASK`,
  `SAIS_INSTRUCTIONS`, `SAIS_MODEL`, `OPENAI_BASE_URL`/`OPENAI_API_KEY`, `MCP_URL`/`MCP_API_KEY`
  (the first stack of `mcp`), and with `repository.push` `GIT_TOKEN` and `SAIS_PUSH_BRANCH`. Its
  termination message becomes the summary. One container: the agent's commands run next to the
  keys and the token (see below).
- **Isolation**: non-root containers without privileges, no service account token, a RuntimeClass
  when `sandbox.runtimeClassName` names one (gVisor, Kata), and a NetworkPolicy: nothing in; out only
  DNS, the stack's gateway, the `mcp` stacks' servers, `network.egress`, and with
  `network.internet` public addresses (never private, shared or link-local ranges).
- **Runs are final**: the Job is created once from the agent as it is then, never retried
  (`backoffLimit: 0`: a second attempt could push twice), and kept `ttlSecondsAfterFinished` with
  its logs (`kubectl logs job/<run> -c harness`: the transcript and the patch).

See [`deploy/examples/agent.yaml`](deploy/examples/agent.yaml).

### Built-in harness or an existing agent

Existing coding agents (OpenCode, Aider, OpenHands, Goose, Claude Code headless, ...) run the model
loop and the commands the model asks for in one process, next to its keys. That is fine on a
developer's workstation. On a platform that runs agents unattended, on repositories and documents
anyone may have written, a prompt injection is a matter of time. So SAIS has a harness of its own,
built around one boundary: **what the model makes happen runs without credentials.**

| | Built-in harness (`spec.harness`) | Your own image (`spec.image`) |
|---|---|---|
| Keys and git token | harness container only; the sandbox has none | in the container the agent's shell runs in |
| A prompt injection can | change files in the workspace, run commands in the sandbox | that, and use or leak the gateway key, MCP key and git token (within `network`) |
| The result | a patch, applied with `git apply` to a private clone (no `.git`, no symlinks), pushed as `sais/<run>` | what your image pushes |
| Toolchain | any image with `sh` and `git` (the static binary is copied in) | your image must hold both the agent and the toolchain |
| Limits | `maxSteps`, `maxTokens`, `commandTimeoutSeconds`, `maxOutputBytes`, `timeoutSeconds` | `timeoutSeconds` and the client's token limits at the gateway |
| Status | ending, summary, branch, commit, changed files, steps, tokens | summary (your termination message) |
| Agent quality | a plain loop: no context compaction, tools one at a time, a short system prompt | whatever the agent brings (planning, compaction, better edit tools) |
| Code to audit | ~2000 lines of Rust in [`agent/`](agent/README.md) | the agent and its dependencies |

Use the harness by default. Use an image when an existing agent does markedly better on your tasks,
and the repository and the documents it reads are trusted. Then keep the git token's scope small
(push to branches only), or set `repository.push: false` and take the patch from the log, and keep
`network.egress` as narrow as for the harness: the NetworkPolicy, non-root, no service account token
and the RuntimeClass apply to your image too.

**Example: OpenCode as your own image**, in [`deploy/examples/opencode-agent/`](deploy/examples/opencode-agent/).
Its [`entrypoint.sh`](deploy/examples/opencode-agent/entrypoint.sh) is the whole contract: it writes
an OpenCode config from the environment (the stack's gateway as an OpenAI-compatible provider, the
MCP server as a remote server), runs `opencode run` with the task, prints the patch, pushes
`sais/<run>` with a credential helper (never with force), and writes the end of the transcript to
`/dev/termination-log`.

```sh
docker build -t ghcr.io/<you>/sais-opencode:dev deploy/examples/opencode-agent
docker push ghcr.io/<you>/sais-opencode:dev
kubectl apply -f deploy/examples/opencode-agent/agent.yaml       # set spec.image first
kubectl -n demo logs job/fix-average-opencode -c agent           # the transcript and the patch
```

```yaml
apiVersion: sais.cndev.nl/v1alpha1
kind: AIAgent
metadata: {name: coder-opencode, namespace: demo}
spec:
  stack: dev-assistant
  client: coder                        # the same client, keys and token limits as the harness
  model: qwen3-vl-235b
  mcp: [company-docs]
  image: ghcr.io/<you>/sais-opencode:dev   # instead of harness
  repository: {url: https://github.com/example/calc.git, credentialsSecretRef: {name: coder-git}}
  sandbox: {cpu: "2", memory: 4Gi}
  network: {egress: [{cidr: 140.82.112.0/20, ports: [443]}]}
```

The same contract fits other agents: replace `opencode run` with `aider --message`, `goose run`, or
your own program.

## MCP server

[`mcp/`](mcp/README.md) is sais-mcp, the server every `spec.mcp` runs: the stack's database as a
knowledge base (`search`, `fetch`; `add_document`, `delete_document` with `retrieval.ingest`) and its
agents' memory (`remember`, `recall`, `forget`; per client, or `memory.scope: shared`), as MCP tools
over streamable HTTP at `http://<stack>-mcp.<namespace>.svc/mcp`, `Authorization: Bearer <key>` with
a key from `<stack>-mcp-keys`. Each client in `spec.mcp.clients` gets its own key and, with `tools`,
a subset of the tools. Search is hybrid (pgvector and full-text) when `mcp.embeddings.model` names a
model of the stack's gateway, which the server calls as its own client, `sais-mcp`.

## Repository

| Folder | What |
|---|---|
| [`operator/`](operator/) | sais-operator: the API ([`src/api/`](operator/src/api/)), the AIPlatform controller ([`src/platform/`](operator/src/platform/): the dependency catalog, Helm), the AIStack controller ([`src/stack/`](operator/src/stack/): one module per part), the AIAgent and AIAgentRun controllers ([`src/agent/`](operator/src/agent/)) |
| [`mcp/`](mcp/README.md) | sais-mcp, the MCP server |
| [`agent/`](agent/README.md) | sais-agent, the coding-agent harness and its sandbox |
| [`deploy/`](deploy/) | CRDs (generated), the operator's manifests, examples |
| [`demo/`](demo/opencode/README.md) | OpenCode on SAIS with STACKIT AI Model Serving, [RAG over company knowledge](demo/rag/README.md) (`kb`, a Rust CLI), and [a coding agent on SAIS](demo/agent/README.md) |

The operator uses koprs for everything it does with the API: its controllers (`ControllerBuilder`
with leader election, health and metrics endpoints, graceful shutdown), server-side apply
(`ensure_resource`), owner references, garbage collection, finalizers and status conditions. The
other operators' kinds are thin typed resources ([`operator/src/external.rs`](operator/src/external.rs)),
so SAIS doesn't depend on their crates.

## Develop

```sh
cargo test                                     # unit tests (operator, sais-agent, demo kb; sais-mcp without a database)
cargo clippy --all-targets
cargo run -p sais-operator -- crds > deploy/crds/crds.yaml   # after an API change
make -C mcp test-db                            # sais-mcp against PostgreSQL with pgvector (podman)

# against a cluster (your kubeconfig), with helm on the PATH:
cargo run -p sais-operator -- --health-port 18080 --metrics-port 19090

docker build -t ghcr.io/bartvanbenthem/sais-operator:v0.2.0 .
docker build -f mcp/Dockerfile -t ghcr.io/bartvanbenthem/sais-mcp:v0.1.1 .
docker build -f agent/Dockerfile -t ghcr.io/bartvanbenthem/sais-agent:v0.1.0 .
```

## Release

Each image has its own version. [`hack/release.sh`](hack/release.sh) sets new ones in every file
listed below and runs the checks; give only the images you release:

```sh
hack/release.sh --operator v0.3.0 --mcp v0.1.2 --agent v0.1.1           # edit files, run checks
hack/release.sh --operator v0.3.0 --mcp v0.1.2 --agent v0.1.1 --build   # and build the images
hack/release.sh --operator v0.3.0 --mcp v0.1.2 --agent v0.1.1 --push    # and build and push them
```

Push the images before anyone applies the manifests. When you add a file that names a version,
add it to the table and to the script.

[`hack/deploy.sh`](hack/deploy.sh) then deploys the versions this checkout names to a cluster: it
checks the images can be pulled, applies the CRDs and the operator manifest (the one matching the
running operator), and waits until the operator and every MCP server run the new images. Stacks
that set `spec.mcp.image` keep theirs; AIAgentRuns that already started keep the old sais-agent.

```sh
hack/deploy.sh --context my-cluster --dry-run   # validate on the server, change nothing
hack/deploy.sh --context my-cluster             # deploy (asks first; --yes doesn't)
```

| Image | File | What to change |
|---|---|---|
| sais-operator | [`operator/Cargo.toml`](operator/Cargo.toml) | `version` (without the `v`) |
| | [`deploy/operator.yaml`](deploy/operator.yaml) | `image:` of the Deployment |
| | [`deploy/operator-stacks-only.yaml`](deploy/operator-stacks-only.yaml) | `image:` of the Deployment |
| | [`demo/agent/README.md`](demo/agent/README.md) | the operator version in step 2 of the setup |
| | [`README.md`](#develop) | the `docker build` command under Develop |
| sais-mcp | [`mcp/Cargo.toml`](mcp/Cargo.toml) | `version` (without the `v`) |
| | [`mcp/Makefile`](mcp/Makefile) | `VERSION ?=`, the tag of `make image` |
| | [`operator/src/stack/mcp.rs`](operator/src/stack/mcp.rs) | `DEFAULT_IMAGE`, the image a stack runs when its spec sets none |
| | [`README.md`](#develop) | the `docker build` command under Develop |
| sais-agent | [`agent/Cargo.toml`](agent/Cargo.toml) | `version` (without the `v`) |
| | [`operator/src/main.rs`](operator/src/main.rs) | `DEFAULT_AGENT_IMAGE`, the image of an AIAgentRun's pod |
| | [`agent/README.md`](agent/README.md) | the `docker build` command |
| | [`demo/agent/README.md`](demo/agent/README.md) | the agent image in step 2 of the setup |
| | [`README.md`](#develop) | the `docker build` command under Develop |

A new sais-mcp or sais-agent default image changes the operator, so release a new sais-operator
along with it (the script warns when you don't). To release by hand, change the files in the
table, then check that no old tag is left:

```sh
grep -rn "sais-\(operator\|mcp\|agent\):v" --exclude-dir=target --exclude-dir=.git .
```

Then rebuild (`Cargo.lock` follows the crate versions), run the checks and push the images:

```sh
cargo build --workspace --all-targets && cargo test --workspace && cargo clippy --workspace --all-targets
docker push ghcr.io/bartvanbenthem/sais-operator:<version>   # and sais-mcp, sais-agent
```

## Roadmap

- Backups and point-in-time restore for the database (the Barman Cloud plugin as a dependency).
- PrometheusRules and Grafana dashboards per part (BASIS's alerts).
- A validating webhook (koprs-admission) for what the schema can't check, instead of the status.
- Shared gateways and model servers across stacks.
- A recovery site: a second cluster with a replica database and a standby gateway.
