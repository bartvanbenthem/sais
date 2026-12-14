//! `kb`: the RAG demo's company knowledge base. Build it, load it into the
//! company-docs stack's MCP server, measure it, ask it. Run it in demo/rag
//! (`cargo run -q -- <command>`); see README.md there.
//!
//! Environment:
//!
//! - COMPANY_KB_URL: the MCP endpoint (http://localhost:8766/mcp, the port-forward)
//! - COMPANY_KB_KEY: a client key of company-docs: loader for load and reset, opencode for the rest
//! - SAIS_API_KEY: a client key of the dev-assistant gateway, for ask
//! - SAIS_GATEWAY_URL: the gateway's /v1; opencode.json's baseURL by default
//! - NODE_EXTRA_CA_CERTS: the platform's CA for the gateway's certificate (as for OpenCode)

mod commands;
mod data;
mod gateway;
mod http;
mod mcp;
mod parallel;
mod prepare;
mod remote;

use clap::{Parser, Subcommand};

/// Concurrent requests by default.
const DEFAULT_WORKERS: usize = 4;

#[derive(Parser)]
#[command(
    name = "kb",
    about = "The RAG demo's company knowledge base (demo/rag/README.md)"
)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Build data/corpus.jsonl and data/questions.jsonl from Hugging Face
    Prepare {
        /// Other engineering documents, for search to tell apart
        #[arg(long, default_value_t = 600)]
        distractors: usize,
        /// info_not_found questions
        #[arg(long, default_value_t = 10)]
        unanswerable: usize,
        /// Which distractors and unanswerable questions
        #[arg(long, default_value_t = 42)]
        seed: u64,
    },
    /// Load the corpus into company-docs (key: loader)
    Load {
        /// Concurrent requests
        #[arg(long, default_value_t = DEFAULT_WORKERS)]
        workers: usize,
    },
    /// Delete what load added (key: loader)
    Reset {
        /// Concurrent requests
        #[arg(long, default_value_t = DEFAULT_WORKERS)]
        workers: usize,
    },
    /// Retrieval: is a question's source among the top k hits?
    Eval {
        /// Hits per search
        #[arg(short, long, default_value_t = 8)]
        k: usize,
        /// A sample of n questions; all by default
        #[arg(short, long, default_value_t = 0)]
        n: usize,
        /// Which sample
        #[arg(long, default_value_t = 1)]
        seed: u64,
        /// Concurrent requests
        #[arg(long, default_value_t = DEFAULT_WORKERS)]
        workers: usize,
    },
    /// The questions, with their ids
    List {
        /// Only questions of this type, e.g. basic, semantic, info_not_found
        #[arg(long = "type")]
        kind: Option<String>,
    },
    /// The model alone, the model with the knowledge base, the gold answer
    Ask {
        /// A question id (qst_0042) or a question, in quotes
        question: String,
        /// A model of the dev-assistant gateway
        #[arg(long, default_value = "qwen3-vl-235b")]
        model: String,
        /// Documents for the model
        #[arg(short, long, default_value_t = 5)]
        k: usize,
    },
}

#[tokio::main]
async fn main() {
    if let Err(error) = run(Cli::parse().command).await {
        eprintln!("kb: {error:#}");
        std::process::exit(1);
    }
}

async fn run(command: Command) -> anyhow::Result<()> {
    match command {
        Command::Prepare {
            distractors,
            unanswerable,
            seed,
        } => {
            let options = prepare::Options {
                distractors,
                unanswerable,
                seed,
            };
            tokio::task::spawn_blocking(move || prepare::prepare(options)).await?
        }
        Command::Load { workers } => commands::load(workers).await,
        Command::Reset { workers } => commands::reset(workers).await,
        Command::Eval {
            k,
            n,
            seed,
            workers,
        } => commands::eval(k, n, seed, workers).await,
        Command::List { kind } => commands::list(kind),
        Command::Ask { question, model, k } => commands::ask(question, model, k).await,
    }
}
