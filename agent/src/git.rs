//! The repository: cloned before the run, the result pushed after it.
//!
//! The clone init container clones once, from the remote, into the harness's
//! private copy, and copies that to the workspace. The workspace is the
//! sandbox's from then on, and untrusted: a hook or config the agent writes
//! there would run in whatever git touches it. So the harness never runs git
//! in the workspace. It applies the sandbox's patch, which is data, to its
//! private copy, and pushes from there. `git apply` refuses paths in `.git`
//! and through symbolic links, so a patch can't reach the copy's config.
//!
//! The token is only in the environment of the git processes of the clone
//! and the push, given through a credential helper, never in a URL or a
//! repository's config.

use std::path::{Path, PathBuf};
use std::process::Stdio;

use anyhow::{Context, Result, bail};
use clap::Parser;
use tokio::io::AsyncWriteExt;
use tokio::process::Command;
use tracing::info;

use crate::config::GitTarget;

/// The credential helper: the username and token from the environment.
const CREDENTIAL_HELPER: &str = "!f() { test \"$1\" = get || exit 0; echo username=\"$GIT_USERNAME\"; echo password=\"$GIT_TOKEN\"; }; f";
/// The username when the Secret has none: what GitHub and GitLab take with a token.
const DEFAULT_USERNAME: &str = "x-access-token";
/// The longest commit subject, from the task's first line.
const MAX_SUBJECT_CHARS: usize = 72;

#[derive(Parser)]
pub struct CloneArgs {
    /// The repository, https only.
    #[arg(long)]
    url: String,
    #[arg(long)]
    branch: String,
    /// The harness's private copy.
    #[arg(long, default_value = "/sais/repo")]
    repo: PathBuf,
    /// The sandbox's workspace.
    #[arg(long, default_value = "/workspace")]
    workspace: PathBuf,
}

/// Clones the branch (its last commit) into the private copy, then copies
/// it to the workspace.
pub async fn clone(args: CloneArgs) -> Result<()> {
    if !args.url.starts_with("https://") {
        bail!("repository {}: only https URLs are cloned", args.url);
    }
    let target = args.repo.to_string_lossy().into_owned();
    let clone = ["clone", "--quiet", "--depth", "1", "--single-branch", "--branch", &args.branch, "--", &args.url, &target];
    git(GitCall::authenticated(&clone, Path::new("/"))).await?;
    copy_tree(&args.repo, &args.workspace).await?;
    info!(url = %args.url, branch = %args.branch, "cloned");
    Ok(())
}

/// Copies the contents of `from` into `to`, links and modes as they are.
async fn copy_tree(from: &Path, to: &Path) -> Result<()> {
    let status = Command::new("cp").arg("-a").arg(from.join(".")).arg(to).status().await.context("cp")?;
    if !status.success() {
        bail!("cp -a {} {}: {status}", from.display(), to.display());
    }
    Ok(())
}

/// Where the run's result went.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Published {
    pub branch: Option<String>,
    pub commit: Option<String>,
    pub changed_files: usize,
}

/// What a commit of the run says.
pub struct CommitMessage {
    pub run: String,
    pub task: String,
    pub summary: String,
}

/// Applies `patch` to the private copy and commits it; pushes the commit as
/// the target's branch when it asks for that. An empty patch changes nothing.
pub async fn publish(repo: PathBuf, patch: String, target: GitTarget, message: CommitMessage) -> Result<Published> {
    if patch.trim().is_empty() {
        return Ok(Published::default());
    }
    apply(&repo, patch).await?;
    let changed = git(GitCall::new(&["diff", "--cached", "--name-only"], &repo)).await?;
    let changed_files = changed.lines().filter(|line| !line.is_empty()).count();
    let subject = commit_subject(&message.run, &message.task);
    let body = format!("{}\n\nAIAgentRun: {}", message.summary.trim(), message.run);
    let name = format!("user.name={}", target.author_name);
    let email = format!("user.email={}", target.author_email);
    git(GitCall::new(&["-c", &name, "-c", &email, "commit", "--quiet", "--no-verify", "-m", &subject, "-m", &body], &repo)).await?;
    let commit = git(GitCall::new(&["rev-parse", "HEAD"], &repo)).await?.trim().to_string();
    if !target.push {
        return Ok(Published { branch: None, commit: Some(commit), changed_files });
    }
    let refspec = format!("HEAD:refs/heads/{}", target.branch);
    git(GitCall::authenticated(&["push", "--quiet", "--no-verify", "origin", &refspec], &repo)).await?;
    info!(branch = %target.branch, %commit, changed_files, "pushed");
    Ok(Published { branch: Some(target.branch), commit: Some(commit), changed_files })
}

async fn apply(repo: &Path, patch: String) -> Result<()> {
    let mut child = base_command(&["apply", "--index", "--binary", "--whitespace=nowarn", "-"], repo, false)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .context("git apply")?;
    let mut stdin = child.stdin.take().expect("piped");
    stdin.write_all(patch.as_bytes()).await?;
    drop(stdin);
    let output = child.wait_with_output().await?;
    if !output.status.success() {
        bail!("git apply: {}", String::from_utf8_lossy(&output.stderr).trim());
    }
    Ok(())
}

/// The task's first line, prefixed with the run, as a commit subject.
fn commit_subject(run: &str, task: &str) -> String {
    let first_line = task.lines().find(|line| !line.trim().is_empty()).unwrap_or("").trim();
    let subject = format!("{run}: {first_line}");
    if subject.chars().count() <= MAX_SUBJECT_CHARS {
        return subject;
    }
    let cut: String = subject.chars().take(MAX_SUBJECT_CHARS - 3).collect();
    format!("{cut}...")
}

/// One git command, and whether it gets the token.
struct GitCall<'a> {
    args: &'a [&'a str],
    dir: &'a Path,
    authenticated: bool,
}

impl<'a> GitCall<'a> {
    fn new(args: &'a [&'a str], dir: &'a Path) -> Self {
        Self { args, dir, authenticated: false }
    }

    fn authenticated(args: &'a [&'a str], dir: &'a Path) -> Self {
        Self { args, dir, authenticated: true }
    }
}

/// Runs git; its stdout, or an error with its stderr.
async fn git(call: GitCall<'_>) -> Result<String> {
    let mut command = base_command(call.args, call.dir, call.authenticated);
    let output = command.stdin(Stdio::null()).output().await.context("git")?;
    if !output.status.success() {
        // The first word of the command only: a URL could carry a token.
        let verb = call.args.iter().find(|arg| !arg.starts_with('-') && !arg.contains('=')).unwrap_or(&"");
        bail!("git {verb}: {}", String::from_utf8_lossy(&output.stderr).trim());
    }
    Ok(String::from_utf8_lossy(&output.stdout).into_owned())
}

/// git without hooks, prompts or system and global config; with the
/// credential helper when `authenticated` and there's a token.
fn base_command(args: &[&str], dir: &Path, authenticated: bool) -> Command {
    let mut command = Command::new("git");
    command
        .args(["-c", "core.hooksPath=/dev/null", "-c", "core.fsmonitor=false"])
        .current_dir(dir)
        .env("GIT_TERMINAL_PROMPT", "0")
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .env_remove("GIT_USERNAME")
        .env_remove("GIT_TOKEN");
    if authenticated && let Some(credentials) = Credentials::from_env() {
        command
            .args(["-c", "credential.helper=", "-c", &format!("credential.helper={CREDENTIAL_HELPER}")])
            .env("GIT_USERNAME", credentials.username)
            .env("GIT_TOKEN", credentials.token);
    }
    command.args(args);
    command
}

/// The git username and token of this process's environment.
struct Credentials {
    username: String,
    token: String,
}

impl Credentials {
    /// GIT_TOKEN and GIT_USERNAME; none without a token.
    fn from_env() -> Option<Credentials> {
        let token = std::env::var("GIT_TOKEN").ok().filter(|token| !token.is_empty())?;
        let username = std::env::var("GIT_USERNAME").ok().filter(|name| !name.is_empty()).unwrap_or(DEFAULT_USERNAME.into());
        Some(Credentials { username, token })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn subjects_are_short() {
        assert_eq!(commit_subject("fix-1", "\n  Fix the parser\nmore"), "fix-1: Fix the parser");
        let long = commit_subject("r", &"x".repeat(200));
        assert_eq!(long.chars().count(), MAX_SUBJECT_CHARS);
        assert!(long.ends_with("..."));
    }

    fn sh(dir: &Path, command: &str) {
        let status = std::process::Command::new("sh").args(["-c", command]).current_dir(dir).status().unwrap();
        assert!(status.success(), "{command}");
    }

    fn target(push: bool) -> GitTarget {
        GitTarget { push, branch: "sais/run-1".into(), author_name: "sais-agent".into(), author_email: "agent@sais".into() }
    }

    fn message() -> CommitMessage {
        CommitMessage { run: "run-1".into(), task: "add b".into(), summary: "added b".into() }
    }

    /// A remote, the private copy cloned from it, and a workspace copy.
    fn setup() -> (tempfile::TempDir, PathBuf, PathBuf, PathBuf) {
        let dir = tempfile::tempdir().unwrap();
        let (remote, repo, workspace) = (dir.path().join("remote"), dir.path().join("repo"), dir.path().join("workspace"));
        std::fs::create_dir_all(&remote).unwrap();
        sh(&remote, "git init -q -b main && echo a > a.txt && git add . && git -c user.name=t -c user.email=t@t commit -q -m base");
        sh(dir.path(), "git clone -q remote repo && cp -a repo workspace");
        (dir, remote, repo, workspace)
    }

    #[tokio::test]
    async fn applies_the_patch_and_pushes_a_branch() {
        let (_dir, remote, repo, workspace) = setup();
        sh(&workspace, "echo b > b.txt && echo changed > a.txt && git add -A && git diff --cached --binary HEAD > ../patch");
        let patch = std::fs::read_to_string(workspace.join("../patch")).unwrap();
        let published = publish(repo, patch, target(true), message()).await.unwrap();
        assert_eq!(published.branch.as_deref(), Some("sais/run-1"));
        assert_eq!(published.changed_files, 2);
        let pushed = std::process::Command::new("git").args(["show", "sais/run-1:b.txt"]).current_dir(&remote).output().unwrap();
        assert_eq!(String::from_utf8_lossy(&pushed.stdout), "b\n");
    }

    #[tokio::test]
    async fn an_empty_patch_publishes_nothing() {
        let (_dir, _remote, repo, _workspace) = setup();
        assert_eq!(publish(repo, "\n".into(), target(true), message()).await.unwrap(), Published::default());
    }

    #[tokio::test]
    async fn a_patch_cannot_write_into_git() {
        let (_dir, _remote, repo, _workspace) = setup();
        let patch = "diff --git a/.git/hooks/pre-commit b/.git/hooks/pre-commit\nnew file mode 100755\n--- /dev/null\n+++ b/.git/hooks/pre-commit\n@@ -0,0 +1 @@\n+touch /tmp/pwned\n";
        assert!(publish(repo.clone(), patch.into(), target(false), message()).await.is_err());
        assert!(!repo.join(".git/hooks/pre-commit").exists());
    }
}
