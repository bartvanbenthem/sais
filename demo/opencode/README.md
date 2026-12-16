# Demo: OpenCode on SAIS, with STACKIT AI Model Serving

OpenCode runs on your workstation as the agentic harness. SAIS is the platform under it, on
Kubernetes. The models are STACKIT's, in eu01.

```mermaid
flowchart LR
  subgraph ws["Developer workstation"]
    oc["OpenCode"]
  end

  subgraph sais["SAIS: namespace demo"]
    subgraph da["AIStack dev-assistant"]
      gw["gateway (exposed)<br/>Agent Router, a key per client"]
      devkb["MCP server<br/>knowledge base + agent memory"]
      pg1[("PostgreSQL + pgvector")]
    end
    subgraph cd["AIStack company-docs"]
      ckb["MCP server<br/>company knowledge, read-only"]
      gw2["gateway (internal)<br/>embeddings only"]
      pg2[("PostgreSQL + pgvector")]
    end
    sec[/"Secret stackit-ai<br/>provider token"/]
  end

  subgraph stackit["STACKIT AI Model Serving (eu01)"]
    chat["Qwen3-VL 235B · gpt-oss 120B / 20B · Qwen3.8 27B"]
    emb["Qwen3-VL-Embedding 8B"]
  end

  oc -- "HTTPS, developer key" --> gw
  oc -- "MCP, agent key" --> devkb
  oc -- "MCP, read-only key<br/>search, fetch" --> ckb
  devkb --> pg1
  ckb --> pg2
  devkb -- "embeddings" --> gw
  ckb -- "embeddings" --> gw2
  sec -.- gw
  sec -.- gw2
  gw -- "chat, fallback to gpt-oss-120b" --> chat
  gw -- "embeddings" --> emb
  gw2 -- "embeddings" --> emb
```

What to show:

- **Provider keys stay in the platform.** The STACKIT token is Secret `demo/stackit-ai`. A developer
  only has their own gateway key. Removing the client from `spec.gateway.clients` revokes it.
- **Fallbacks.** If `qwen3-vl-235b` fails, the gateway retries on `gpt-oss-120b`. Both are STACKIT
  models in the EU.
- **Limits per client.** `opencode` may use 400k tokens a minute and 200M a month. The gateway
  enforces both with Envoy Gateway's global rate limits.
- **RAG and memory for the agent.** The agent fills and searches its knowledge base (hybrid search:
  pgvector plus full text) and keeps memories across sessions, all in `dev-assistant`'s PostgreSQL.
- **Company knowledge no model has.** `company-docs` serves the runbooks, postmortems and tickets of
  a fictional company (EnterpriseRAG-Bench), and OpenCode can only read them. The model alone can't
  answer the questions, but OpenCode with `company-kb` can. See [RAG over company knowledge](../rag/README.md).
- **Visible.** Every gateway request is a JSON line in the Envoy pods' logs (client, model, status,
  tokens), and every MCP tool call is a line in the MCP server's log. The PodMonitors put tokens per
  client, retries and `sais_mcp_tool_calls_total` in Prometheus.
- **Agents the platform runs.** The same stacks also serve a coding agent that runs in the cluster,
  sandboxed, one Job per task. See [a coding agent on SAIS](../agent/README.md).

## Setup (once)

The platform must be ready, with cert-manager for the exposed gateway's certificate: see
[Install](../../README.md#install). The stack is [`../dev-assistant.yaml`](../dev-assistant.yaml),
and the company knowledge base is [`../company-docs.yaml`](../company-docs.yaml).

```sh
kubectl create namespace demo
kubectl -n demo create secret generic stackit-ai --from-literal=apiKey="$STACKIT_AIMODEL_TOKEN"
kubectl apply -f demo/dev-assistant.yaml -f demo/company-docs.yaml
```

The exposed gateway's hostname is `llm.<its LoadBalancer IP>.nip.io`, which needs no DNS record.
The IP is known only once the LoadBalancer has one:

```sh
kubectl -n demo get gateway dev-assistant-gateway-external -o jsonpath='{.status.addresses[0].value}'
```

Put that IP in `spec.gateway.expose.hostname` in `dev-assistant.yaml` and in `baseURL` in
[`opencode.json`](opencode.json). Set `loadBalancerSourceRanges` to your public IP
(`curl ifconfig.me`) or office range, then apply again. Wait until both stacks are ready:

```sh
kubectl -n demo get aistack -o wide      # READY True
```

On the workstation, fetch your keys and the platform's CA. The certificate comes from SAIS's private
CA (ClusterIssuer `sais`, its CA in the cert-manager namespace):

```sh
mkdir -p ~/.config/sais && chmod 700 ~/.config/sais
kubectl -n cert-manager get secret sais-ca -o jsonpath='{.data.ca\.crt}' | base64 -d > ~/.config/sais/sais-ca.pem
cat > ~/.config/sais/env <<EOF
export SAIS_API_KEY=$(kubectl -n demo get secret dev-assistant-gateway-keys -o jsonpath='{.data.opencode}' | base64 -d)
export SAIS_MCP_KEY=$(kubectl -n demo get secret dev-assistant-mcp-keys -o jsonpath='{.data.opencode}' | base64 -d)
export SAIS_COMPANY_KB_KEY=$(kubectl -n demo get secret company-docs-mcp-keys -o jsonpath='{.data.opencode}' | base64 -d)
export NODE_EXTRA_CA_CERTS=$HOME/.config/sais/sais-ca.pem
export OPENCODE_CONFIG=$PWD/demo/opencode/opencode.json
EOF
chmod 600 ~/.config/sais/env
npm i -g opencode-ai
```

## Run

```sh
kubectl -n demo port-forward svc/dev-assistant-mcp 8765:80 &   # the MCP servers are internal to the cluster
kubectl -n demo port-forward svc/company-docs-mcp 8766:80 &
. ~/.config/sais/env
cd <a repository> && opencode
```

`/models` lists the SAIS models. `/mcp` shows `sais-kb` connected, and `company-kb` once it is
loaded ([RAG over company knowledge](../rag/README.md)). To leave `company-kb` out, set its `enabled`
to `false` in `opencode.json`. [`../tmux.sh`](../tmux.sh) starts both port-forwards in tmux, with a
window for the demo commands.

Prompts to try:

- *"Read this repository and add a document per component to the knowledge base."*
- *"Search the knowledge base: how is the gateway's rate limiting configured?"*
- *"Remember that I prefer table-driven tests in Go."* Then, in a new session: *"How do I like my
  tests?"*

Check the gateway without OpenCode:

```sh
. ~/.config/sais/env
curl -s --cacert ~/.config/sais/sais-ca.pem "$(jq -r .provider.sais.options.baseURL demo/opencode/opencode.json)/models" \
  -H "Authorization: Bearer $SAIS_API_KEY"
```

## Notes

- `limit.context` is 128000. gpt-oss-120b's limit is 130,976 tokens. STACKIT also limits the tokens
  per minute per token, so under heavy use the `429`s come from STACKIT, not the gateway.
- Every gateway request is in the Envoy access log:
  `kubectl -n demo logs -l gateway.envoyproxy.io/owning-gateway-name=dev-assistant-gateway-external -c envoy`.
- The MCP servers' audit lines (client, tool, outcome, never the query):
  `kubectl -n demo logs deploy/dev-assistant-mcp`.
