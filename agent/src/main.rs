//! sais-agent: the built-in coding-agent harness of an AIAgentRun
//! (sais.cndev.nl/v1alpha1). One static binary, five roles in the run's pod:
//!
//! ```text
//!  init     install   copies this binary into the pod's shared bin volume
//!  init     clone     clones the repository: a private copy for the harness,
//!                     and the workspace the agent works in
//!  sidecar  sandbox   in the tool image (rust, node, ...): reads, writes and
//!                     runs commands in the workspace, over a Unix socket.
//!                     It holds no keys and no token.
//!  main     run       the harness: the model loop through the stack's gateway,
//!                     the stack's MCP tools, and at the end the diff, applied
//!                     to the private copy and pushed as branch sais/<run>
//!  probe    ping      the sandbox's startup probe
//! ```
//!
//! The split is the security boundary: whatever the model makes the sandbox
//! do (prompt injection through the repository or retrieved documents
//! included) runs without the gateway key, the MCP keys or the git token, and
//! the harness only ever takes data back (tool output and a patch), never
//! runs git or anything else on the workspace.

mod config;
mod git;
mod harness;
mod mcp;
mod model;
mod outcome;
mod output;
mod protocol;
mod sandbox;
mod tools;

use std::path::PathBuf;

use anyhow::Result;
use clap::{Parser, Subcommand};

#[derive(Parser)]
#[command(version, about = "The coding-agent harness of an AIAgentRun")]
struct Cli {
    #[command(subcommand)]
    command: Command,
    /// Debug logs.
    #[arg(long, global = true)]
    debug: bool,
}

#[derive(Subcommand)]
enum Command {
    /// Copy this binary to a directory (the pod's shared bin volume).
    Install {
        /// The directory.
        dir: PathBuf,
    },
    /// Clone the repository into a private copy and the workspace.
    Clone(git::CloneArgs),
    /// Serve the workspace on a Unix socket (in the tool image).
    Sandbox(sandbox::Args),
    /// Check that the sandbox answers (its startup probe).
    Ping {
        #[arg(long, default_value = protocol::DEFAULT_SOCKET)]
        socket: PathBuf,
    },
    /// Run the agent: the model loop, then publish the result.
    Run(harness::Args),
}

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();
    init_logs(cli.debug);
    match cli.command {
        Command::Install { dir } => install(dir),
        Command::Clone(args) => git::clone(args).await,
        Command::Sandbox(args) => sandbox::serve(args).await,
        Command::Ping { socket } => sandbox::ping(socket).await,
        Command::Run(args) => harness::run(args).await,
    }
}

/// JSON lines on stderr: stdout is the run's transcript.
fn init_logs(debug: bool) {
    let default = if debug { "debug" } else { "info" };
    let filter = tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| default.into());
    tracing_subscriber::fmt().json().with_env_filter(filter).with_writer(std::io::stderr).init();
}

/// Copies this binary to `dir`, executable by everyone.
fn install(dir: PathBuf) -> Result<()> {
    use std::os::unix::fs::PermissionsExt;
    let source = std::env::current_exe()?;
    let target = dir.join("sais-agent");
    std::fs::copy(&source, &target)?;
    std::fs::set_permissions(&target, std::fs::Permissions::from_mode(0o755))?;
    tracing::info!(target = %target.display(), "installed");
    Ok(())
}
