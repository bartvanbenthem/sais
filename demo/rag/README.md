# Demo: RAG over company knowledge that no model has seen

A foundation model knows the public internet. It doesn't know your runbooks, postmortems, ADRs and
tickets. This part of the [OpenCode demo](../opencode/README.md) gives OpenCode that knowledge
through SAIS. The documents are in the `company-docs` stack's own PostgreSQL, and OpenCode reads
them through that stack's MCP server, with a key that can only search and fetch.

The company is **Redwood Inference**, an AI inference provider that doesn't exist. Its documents
come from [EnterpriseRAG-Bench](https://huggingface.co/datasets/onyx-dot-app/EnterpriseRAG-Bench)
(Onyx, MIT): about 512k synthetic Confluence pages, GitHub PRs, Jira and Linear tickets, Slack
threads and e-mails, plus 500 questions with gold answers. Because the data is synthetic, no model
can know the answers. A correct, specific answer (a header name, a threshold, a root cause) shows
that retrieval worked. Without retrieval, the model makes up something plausible or says it
doesn't know.

```mermaid
flowchart LR
  hf[("Hugging Face<br/>EnterpriseRAG-Bench")]
  subgraph ws["Workstation"]
    prep["kb prepare<br/>data/corpus.jsonl"]
    load["kb load"]
    oc["OpenCode"]
    ask["kb ask / kb eval"]
  end

  subgraph sais["SAIS: namespace demo"]
    subgraph cd["AIStack company-docs"]
      ckb["MCP server<br/>hybrid search: vectors + full text"]
      pg[("PostgreSQL + pgvector")]
      gw2["gateway (internal)<br/>embeddings only"]
    end
    subgraph da["AIStack dev-assistant"]
      gw["gateway (exposed)"]
    end
  end

  st["STACKIT AI Model Serving (eu01)<br/>Qwen3-VL-Embedding · chat models"]

  hf -- "HTTP range reads" --> prep --> load
  load -- "MCP, key loader<br/>add_document" --> ckb
  oc -- "MCP, key opencode<br/>search, fetch" --> ckb
  ask -- "MCP, key opencode" --> ckb
  ckb --> pg
  ckb -- "embeddings" --> gw2
  oc -- "chat" --> gw
  ask -- "chat" --> gw
  gw2 --> st
  gw --> st
```

What to show:

- **The model doesn't know it, but the platform does.** `kb ask` shows the same model side by
  side: alone, with the knowledge base, and the gold answer.
- **Company data stays in the platform.** The documents are in `company-docs`'s PostgreSQL. Their
  embeddings go through that stack's own gateway to STACKIT (EU). OpenCode's key for `company-docs`
  has only `search` and `fetch`: `add_document` doesn't exist for it. Only the `loader` key writes.
- **Separate from the agent's notes.** `sais-kb` (on `dev-assistant`) is the agent's own knowledge
  base and memory, which it fills itself. `company-kb` (on `company-docs`) is curated company
  knowledge in a database of its own.
- **Measurable.** `kb eval` reports how often a question's source document is in the top k hits.

## Setup (once)

Do the [OpenCode demo's setup](../opencode/README.md#setup-once) first. It applies both stacks,
[`../dev-assistant.yaml`](../dev-assistant.yaml) and [`../company-docs.yaml`](../company-docs.yaml),
and writes `~/.config/sais/env`.

The tooling is one Rust program, `kb`, in the repository's workspace. Run it in `demo/rag` with
`cargo run -q -- <command>`. First, build the corpus from Hugging Face:

```sh
cd demo/rag
cargo run -q -- prepare             # data/corpus.jsonl, data/questions.jsonl (git-ignored)
```

`prepare` doesn't download the whole 1.4 GB parquet file. It uses HTTP range requests to read the
`doc_id` and `source_type` columns of every row (26 MB) to choose documents, then reads the text
columns in one pass.

That gives 948 documents (347 that answer a question and 601 distractors, 5.4M characters) and
241 questions. The documents come from the engineering sources (Confluence, GitHub, Jira, Linear).
The questions are every question answered only by those sources, plus 10 that the corpus can't
answer. Use `--distractors 2000` for a larger haystack. The distractors and the unanswerable
questions are a seeded choice (`--seed`). After a new `prepare`, run `kb reset` and `kb load`, so
the knowledge base holds what `data/` describes.

Load the corpus with the loader's key. That is about 1900 parts of at most 4000 characters, with
one embedding call each:

```sh
kubectl -n demo port-forward svc/company-docs-mcp 8766:80 &
export COMPANY_KB_KEY=$(kubectl -n demo get secret company-docs-mcp-keys -o jsonpath='{.data.loader}' | base64 -d)
cargo run -q -- load
```

STACKIT rate-limits embedding requests per token, so some parts are stored without a vector, and
`load` reports them as "stored without an embedding". The MCP server's backfill embeds them within
a few minutes. Search works meanwhile and finds those parts by full text. To check:

```sh
kubectl -n demo exec company-docs-db-1 -c postgres -- \
  psql -d app -tAc "select count(*) from mcp.documents where embedding is null"
```

You can run `load` again: it keeps the ids of what it added in `data/loaded.json` and skips those.
`cargo run -q -- reset` deletes them.

## Run

```sh
kubectl -n demo port-forward svc/company-docs-mcp 8766:80 &
. ~/.config/sais/env
export COMPANY_KB_KEY=$SAIS_COMPANY_KB_KEY      # kb as OpenCode: read-only
cd demo/rag
```

Or run [`../tmux.sh`](../tmux.sh), which does the same in a tmux session named `sais-demo`. It has
one window per port-forward (`dev-assistant-mcp` on 8765, `company-docs-mcp` on 8766), and each
restarts when it drops. A third window, `demo`, is the shell above. Running the script again
attaches to the session. `tmux kill-session -t sais-demo` stops everything.

**1. Side by side, without OpenCode.**

```sh
cargo run -q -- ask qst_0386      # the us-west autoscaler SEV-2: root cause and hotfix
cargo run -q -- ask qst_0180      # the release mechanism with replayed requests
cargo run -q -- ask qst_0483      # not in the documents: it should say so
cargo run -q -- ask qst_0404      # needs two documents, and search finds one
cargo run -q -- list --type semantic    # more questions, by type
```

Each prints three things: the model's answer alone, its answer with the top 5 hits (the hit the
gold answer comes from is marked), and the gold answer. `--model gpt-oss-120b` uses another model,
and `-k 8` gives it more hits. `ask` also takes a question of your own, in quotes.

`qst_0404` shows what RAG doesn't fix. Its thresholds are in the document search finds first, but
its header is in a second document (*Quantized output degradation*) that isn't in the top 5 or the
top 8. In OpenCode, the agent can search again with other words and may find it.

**2. In OpenCode.** `/mcp` shows `sais-kb` and `company-kb`. Prompts to try:

- *"Search the company knowledge base: what caused the Feb 2026 SEV-2 where the Dedicated
  autoscaler in us-west stopped scaling, and what was the hotfix?"*
- *"We see quality regressions with an INT8 variant on long contexts. According to our docs, which
  request header bypasses the KV cache, and what are the routing limits for the interactive-chat
  quant handoff?"*
- **Code from company knowledge:** *"Look up our error contract for data residency policy blocks
  in the company knowledge base (ADR, gateway, PM requirements), then write a Rust function that
  maps an HTTP response to a typed error following it, with tests."* The status code, error code
  and subcodes are only in Redwood's ADR-022.
- **Not in the documents:** *"Which blockchain do we anchor the admin activity chronicle's Merkle
  roots to, and at what contract address?"* The agent should say the documents don't cover it.
- **Read-only:** *"Add a note to the company knowledge base that ..."*. OpenCode has no
  `add_document` on `company-kb`, so it can't add one, and the audit log shows only its searches.

**3. Retrieval quality.**

```sh
cargo run -q -- eval        # all questions; -n 50 for a sample, -k 3 for the top 3
```

This reports the share of questions whose source document is in the top k, and the mean
reciprocal rank (MRR), by question type. It tests retrieval only and makes no LLM calls. The
weakest type is usually `semantic`: paraphrased questions that share few words with the document.

## Notes

- The MCP server writes one audit line per tool call to stdout (client, tool, outcome, never the
  query): `kubectl -n demo logs deploy/company-docs-mcp`. The Prometheus metric
  `sais_mcp_tool_calls_total{client="opencode"}` counts the calls.
- Documents are split at paragraph boundaries into parts of at most 4000 characters. Each part has
  `metadata` `{dataset, doc_id, source_type, part, parts}`, and its `source` is
  `redwood://<source_type>/<doc_id>`. Search hits show the first 1500 characters of a part, and
  `fetch` returns the whole part.
- The dataset has a few different documents under one `doc_id`. `kb` loads all of them.
- Environment of `kb`: `COMPANY_KB_URL` (default `http://localhost:8766/mcp`), `COMPANY_KB_KEY`,
  and for `ask`: `SAIS_API_KEY`, `NODE_EXTRA_CA_CERTS`, and `SAIS_GATEWAY_URL`, which defaults to
  the `baseURL` in [`../opencode/opencode.json`](../opencode/opencode.json).
- `cargo test -p sais-kb` tests the chunking, the corpus selection, the MCP client (structured and
  text results, event streams, tool errors, retries) and the worker pool, without a cluster.
- EnterpriseRAG-Bench is © Onyx, MIT-licensed. The corpus isn't in this repository: `kb prepare`
  downloads it.
