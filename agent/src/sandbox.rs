//! The sandbox: serves the workspace on a Unix socket, in the tool image.
//!
//! It runs as the sidecar of the run's pod, without the gateway key, the MCP
//! keys or the git token, with the workspace as its only shared data. It
//! confines nothing within its own container: the container is the boundary.
//! It does bound what it sends back (output, file sizes) and how long a
//! command runs, and kills a command's whole process group when it's done,
//! so a command left running in the background can't hold the run open.

use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;

use anyhow::{Context, Result, bail};
use clap::Parser;
use tokio::io::{AsyncRead, AsyncReadExt, BufReader};
use tokio::net::{UnixListener, UnixStream};
use tokio::process::Command;
use tokio::signal::unix::{SignalKind, signal};
use tracing::{info, warn};

use crate::output::Capped;
use crate::protocol::{self, MAX_REQUEST_BYTES, MAX_RESPONSE_BYTES, Request, Response};

/// The longest file read_file returns, in bytes, before its line range.
const MAX_FILE_BYTES: u64 = 4 * 1024 * 1024;
/// The lines read_file returns when the model names no limit.
const DEFAULT_READ_LINES: usize = 2000;
/// The longest a command may take, whatever the model asks.
const MAX_COMMAND_SECONDS: u64 = 3600;
/// How long a killed command's output may take to drain.
const DRAIN_TIMEOUT: Duration = Duration::from_secs(2);
/// git, with nothing from the repository's own config that runs programs.
const SAFE_GIT: [&str; 4] = ["-c", "core.hooksPath=/dev/null", "-c", "core.fsmonitor=false"];
/// Untracked files that are build output and caches, never the agent's
/// work, kept out of the result even when the repository doesn't ignore
/// them. Tracked files under these names are still in the diff.
const IGNORED_ARTIFACTS: [&str; 10] = [
    "__pycache__/", "*.pyc", ".pytest_cache/", ".mypy_cache/", ".ruff_cache/",
    ".tox/", ".venv/", "node_modules/", ".gradle/", ".cache/",
];

#[derive(Parser)]
pub struct Args {
    #[arg(long, default_value = protocol::DEFAULT_SOCKET)]
    socket: PathBuf,
    /// The workspace: relative paths and commands start here.
    #[arg(long, default_value = "/workspace")]
    workspace: PathBuf,
}

pub async fn serve(args: Args) -> Result<()> {
    // A socket left by an earlier start of this container.
    let _ = std::fs::remove_file(&args.socket);
    let listener = UnixListener::bind(&args.socket).with_context(|| args.socket.display().to_string())?;
    info!(socket = %args.socket.display(), workspace = %args.workspace.display(), "sandbox serving");
    // PID 1 of its container gets no default signal handling: without this,
    // Kubernetes would wait the grace period out when the harness is done.
    let mut terminate = signal(SignalKind::terminate())?;
    loop {
        let stream = tokio::select! {
            accepted = listener.accept() => accepted?.0,
            _ = terminate.recv() => {
                info!("sandbox stopping");
                return Ok(());
            }
        };
        let workspace = args.workspace.clone();
        tokio::spawn(async move {
            if let Err(error) = handle_connection(stream, workspace).await {
                warn!(%error, "sandbox connection failed");
            }
        });
    }
}

/// The startup probe: the sandbox answers a ping.
pub async fn ping(socket: PathBuf) -> Result<()> {
    let response = protocol::call(socket, Request::Ping).await?;
    if !response.ok {
        bail!("sandbox: {}", response.output);
    }
    Ok(())
}

async fn handle_connection(stream: UnixStream, workspace: PathBuf) -> Result<()> {
    let (read, mut write) = stream.into_split();
    let request: Request = protocol::read_message(&mut BufReader::new(read), MAX_REQUEST_BYTES).await?;
    let response = handle(request, workspace).await;
    protocol::write_message(&mut write, &response).await
}

async fn handle(request: Request, workspace: PathBuf) -> Response {
    let result = match request {
        Request::Ping => Ok(Response::ok("pong")),
        Request::ReadFile { path, offset, limit } => read_file(resolve(&workspace, &path), offset, limit).await,
        Request::WriteFile { path, content } => write_file(resolve(&workspace, &path), content).await,
        Request::EditFile { path, old_text, new_text } => edit_file(resolve(&workspace, &path), old_text, new_text).await,
        Request::Run { command, timeout_seconds, max_output_bytes } => {
            let timeout = Duration::from_secs(timeout_seconds.clamp(1, MAX_COMMAND_SECONDS));
            Ok(run(workspace, command, timeout, max_output_bytes).await)
        }
        Request::Diff => diff(workspace).await,
    };
    result.unwrap_or_else(|error| Response::error(format!("{error:#}")))
}

/// A path from the model: relative to the workspace, or absolute.
fn resolve(workspace: &Path, path: &str) -> PathBuf {
    workspace.join(path)
}

async fn read_file(path: PathBuf, offset: Option<usize>, limit: Option<usize>) -> Result<Response> {
    let file = tokio::fs::File::open(&path).await.with_context(|| path.display().to_string())?;
    let mut bytes = Vec::new();
    file.take(MAX_FILE_BYTES + 1).read_to_end(&mut bytes).await?;
    if bytes.len() as u64 > MAX_FILE_BYTES {
        bail!("{}: larger than {MAX_FILE_BYTES} bytes; read it with a command (head, sed -n)", path.display());
    }
    let text = String::from_utf8_lossy(&bytes);
    Ok(Response::ok(line_range(&text, offset.unwrap_or(1), limit.unwrap_or(DEFAULT_READ_LINES))))
}

/// Lines `offset..offset+limit` (1-based), each with its number, so the
/// model can say where it is.
fn line_range(text: &str, offset: usize, limit: usize) -> String {
    let first = offset.max(1);
    let mut out = String::new();
    let mut shown = 0;
    let mut total = 0;
    for (index, line) in text.lines().enumerate() {
        total = index + 1;
        if total < first || shown == limit {
            continue;
        }
        out.push_str(&format!("{total:>6}\t{line}\n"));
        shown += 1;
    }
    let last = first + shown;
    if shown > 0 && last <= total {
        out.push_str(&format!("[lines {first}-{} of {total}; read on with offset {last}]\n", last - 1));
    }
    if out.is_empty() {
        out = format!("[no lines from {first}: the file has {total}]\n");
    }
    out
}

async fn write_file(path: PathBuf, content: String) -> Result<Response> {
    if let Some(parent) = path.parent() {
        tokio::fs::create_dir_all(parent).await?;
    }
    let bytes = content.len();
    tokio::fs::write(&path, content).await.with_context(|| path.display().to_string())?;
    Ok(Response::ok(format!("wrote {bytes} bytes to {}", path.display())))
}

async fn edit_file(path: PathBuf, old_text: String, new_text: String) -> Result<Response> {
    let text = tokio::fs::read_to_string(&path).await.with_context(|| path.display().to_string())?;
    let edited = replace_once(&text, &old_text, &new_text)?;
    tokio::fs::write(&path, edited).await?;
    Ok(Response::ok(format!("edited {}", path.display())))
}

/// `text` with the one occurrence of `old` replaced by `new`. None or more
/// than one is an error: the model must say exactly where.
pub fn replace_once(text: &str, old: &str, new: &str) -> Result<String> {
    if old.is_empty() {
        bail!("old_text is empty");
    }
    match text.matches(old).count() {
        0 => bail!("old_text isn't in the file: read the file again and copy the text exactly"),
        1 => Ok(text.replacen(old, new, 1)),
        count => bail!("old_text is in the file {count} times: include more of the surrounding lines"),
    }
}

/// Runs `sh -c command` in its own process group, with stdout and stderr
/// together, for at most `timeout`; kills the group when it's done.
async fn run(workspace: PathBuf, command: String, timeout: Duration, max_output_bytes: usize) -> Response {
    let mut child = match Command::new("sh")
        .args(["-c", "exec 2>&1; eval \"$SAIS_COMMAND\""])
        .env("SAIS_COMMAND", &command)
        .current_dir(&workspace)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .process_group(0)
        .kill_on_drop(true)
        .spawn()
    {
        Ok(child) => child,
        Err(error) => return Response::error(format!("sh: {error}")),
    };
    let group = child.id();
    let stdout = child.stdout.take().expect("piped");
    let collector = tokio::spawn(collect(stdout, max_output_bytes));
    let status = tokio::time::timeout(timeout, child.wait()).await;
    kill_group(group);
    let output = match tokio::time::timeout(DRAIN_TIMEOUT, collector).await {
        Ok(Ok(output)) => output,
        _ => "[output unavailable]".to_string(),
    };
    match status {
        Ok(Ok(status)) => Response { ok: status.success(), output, exit_code: status.code() },
        Ok(Err(error)) => Response::error(format!("{output}\n[wait failed: {error}]")),
        Err(_) => Response::error(format!("{output}\n[timed out after {}s and killed]", timeout.as_secs())),
    }
}

async fn collect(mut stream: impl AsyncRead + Unpin, max: usize) -> String {
    let mut capped = Capped::new(max);
    let mut buffer = [0u8; 8192];
    loop {
        match stream.read(&mut buffer).await {
            Ok(0) | Err(_) => break,
            Ok(read) => capped.push(&buffer[..read]),
        }
    }
    capped.finish()
}

/// Kills the process group the command led, background jobs included.
fn kill_group(group: Option<u32>) {
    let Some(group) = group.and_then(|id| i32::try_from(id).ok()) else {
        return;
    };
    // SAFETY: killpg only sends a signal; a group that's gone returns ESRCH.
    unsafe {
        libc::killpg(group, libc::SIGKILL);
    }
}

/// Every change since the clone (untracked files too), as a binary patch:
/// what the harness applies to its own copy.
async fn diff(workspace: PathBuf) -> Result<Response> {
    ignore_artifacts(&workspace).await?;
    git(&workspace, &["add", "--all"]).await?;
    let patch = git(&workspace, &["diff", "--cached", "--binary", "--no-color", "--no-ext-diff", "HEAD"]).await?;
    Ok(Response::ok(patch))
}

/// Adds IGNORED_ARTIFACTS to the workspace's .git/info/exclude (local to
/// the workspace, never committed).
async fn ignore_artifacts(workspace: &Path) -> Result<()> {
    let info = workspace.join(".git/info");
    tokio::fs::create_dir_all(&info).await?;
    let exclude = info.join("exclude");
    let mut text = tokio::fs::read_to_string(&exclude).await.unwrap_or_default();
    for pattern in IGNORED_ARTIFACTS {
        if !text.lines().any(|line| line == pattern) {
            text.push_str(&format!("\n{pattern}"));
        }
    }
    text.push('\n');
    tokio::fs::write(&exclude, text).await?;
    Ok(())
}

async fn git(workspace: &Path, args: &[&str]) -> Result<String> {
    let output = Command::new("git")
        .args(SAFE_GIT)
        .args(args)
        .current_dir(workspace)
        .stdin(Stdio::null())
        .output()
        .await
        .context("git (the tool image needs git for the result)")?;
    if !output.status.success() {
        bail!("git {}: {}", args.join(" "), String::from_utf8_lossy(&output.stderr).trim());
    }
    if output.stdout.len() as u64 > MAX_RESPONSE_BYTES / 2 {
        bail!("the diff is larger than {} bytes", MAX_RESPONSE_BYTES / 2);
    }
    Ok(String::from_utf8_lossy(&output.stdout).into_owned())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn replaces_exactly_one_occurrence() {
        assert_eq!(replace_once("a b c", "b", "x").unwrap(), "a x c");
        assert!(replace_once("a b b", "b", "x").is_err());
        assert!(replace_once("a b c", "z", "x").is_err());
        assert!(replace_once("a b c", "", "x").is_err());
    }

    #[test]
    fn numbers_lines_and_says_where_to_go_on() {
        let text = "one\ntwo\nthree\n";
        assert_eq!(line_range(text, 2, 1), "     2\ttwo\n[lines 2-2 of 3; read on with offset 3]\n");
        assert_eq!(line_range(text, 1, 10), "     1\tone\n     2\ttwo\n     3\tthree\n");
        assert_eq!(line_range(text, 9, 10), "[no lines from 9: the file has 3]\n");
    }

    #[tokio::test]
    async fn runs_a_command_and_captures_both_streams() {
        let dir = tempfile::tempdir().unwrap();
        let response = run(dir.path().to_path_buf(), "echo out; echo err >&2; exit 3".into(), Duration::from_secs(5), 1000).await;
        assert_eq!(response.exit_code, Some(3));
        assert!(!response.ok);
        assert_eq!(response.output, "out\nerr\n");
    }

    #[tokio::test]
    async fn kills_a_command_that_runs_too_long_and_its_background_jobs() {
        let dir = tempfile::tempdir().unwrap();
        let started = std::time::Instant::now();
        let response = run(dir.path().to_path_buf(), "sleep 30 & echo started; sleep 30".into(), Duration::from_secs(1), 1000).await;
        assert!(started.elapsed() < Duration::from_secs(10), "the background sleep must not hold the output open");
        assert!(!response.ok);
        assert!(response.output.contains("started") && response.output.contains("timed out"), "{}", response.output);
    }

    #[tokio::test]
    async fn returns_when_a_background_job_outlives_the_command() {
        let dir = tempfile::tempdir().unwrap();
        let started = std::time::Instant::now();
        let response = run(dir.path().to_path_buf(), "sleep 30 & echo done".into(), Duration::from_secs(20), 1000).await;
        assert!(started.elapsed() < Duration::from_secs(10));
        assert!(response.ok, "{}", response.output);
    }

    #[tokio::test]
    async fn diffs_new_and_changed_files() {
        let dir = tempfile::tempdir().unwrap();
        let workspace = dir.path().to_path_buf();
        let sh = |command: &str| std::process::Command::new("sh").args(["-c", command]).current_dir(&workspace).status().unwrap();
        assert!(sh("git init -q && git -c user.name=t -c user.email=t@t commit -q --allow-empty -m base && echo hi > a.txt").success());
        assert!(sh("mkdir __pycache__ && echo x > __pycache__/a.pyc && echo y > b.pyc").success());
        let response = diff(workspace.clone()).await.unwrap();
        assert!(response.output.contains("+++ b/a.txt") && response.output.contains("+hi"), "{}", response.output);
        assert!(!response.output.contains("pyc"), "build output stays out: {}", response.output);
    }
}
