//! The harness's config: the run's ConfigMap, written by sais-operator from
//! the AIAgent and the AIAgentRun. Keys and the git token are not in it:
//! they come from the environment, from the stack's Secrets.

use std::path::Path;

use anyhow::{Context, Result, bail};
use serde::Deserialize;

/// The longest task, in bytes (the AIAgentRun's spec.task).
const MAX_TASK_BYTES: usize = 64 * 1024;

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Config {
    /// The AIAgentRun's name.
    pub run: String,
    /// The AIAgent's name.
    pub agent: String,
    /// The model, as the stack's gateway serves it.
    pub model: String,
    /// The agent's own instructions, after the harness's.
    #[serde(default)]
    pub instructions: String,
    /// What this run is to do.
    pub task: String,
    pub limits: Limits,
    /// MCP servers whose tools the agent gets.
    #[serde(default)]
    pub mcp: Vec<McpServer>,
    /// Where the result goes; none: the run has no repository.
    #[serde(default)]
    pub git: Option<GitTarget>,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Limits {
    /// Model calls in one run.
    pub max_steps: u32,
    /// Tokens (prompt and completion, as the gateway counts them) in one run.
    pub max_tokens: u64,
    /// The longest a command the agent runs may take.
    pub command_timeout_seconds: u64,
    /// The most of a tool's output that goes back to the model.
    pub max_output_bytes: usize,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct McpServer {
    /// The prefix of its tools' names: a stack name.
    pub name: String,
    pub url: String,
    /// The environment variable holding the agent's key for it.
    pub key_env: String,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GitTarget {
    /// Push the result as `branch`; false: the patch only goes to the log.
    pub push: bool,
    /// The branch the result is pushed to (sais/<run>): never the base branch.
    pub branch: String,
    pub author_name: String,
    pub author_email: String,
}

impl Config {
    pub fn load(path: &Path) -> Result<Config> {
        let text = std::fs::read_to_string(path).with_context(|| path.display().to_string())?;
        let config: Config = serde_json::from_str(&text).with_context(|| path.display().to_string())?;
        config.validate()?;
        Ok(config)
    }

    /// What the JSON schema can't say. The operator checks this too; the
    /// harness fails closed on a config it didn't expect.
    fn validate(&self) -> Result<()> {
        if self.task.trim().is_empty() || self.task.len() > MAX_TASK_BYTES {
            bail!("the task is empty or longer than {MAX_TASK_BYTES} bytes");
        }
        if self.limits.max_steps == 0 || self.limits.max_tokens == 0 || self.limits.max_output_bytes == 0 {
            bail!("limits: maxSteps, maxTokens and maxOutputBytes must be more than 0");
        }
        if let Some(git) = &self.git
            && !git.branch.starts_with("sais/")
        {
            bail!("git.branch {}: the harness only pushes branches under sais/", git.branch);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn config(git_branch: &str) -> serde_json::Value {
        json!({
            "run": "fix-1", "agent": "coder", "model": "m", "task": "fix it",
            "limits": {"maxSteps": 3, "maxTokens": 100, "commandTimeoutSeconds": 10, "maxOutputBytes": 100},
            "git": {"push": true, "branch": git_branch, "authorName": "a", "authorEmail": "a@b"},
        })
    }

    #[test]
    fn pushes_only_sais_branches() {
        let ok: Config = serde_json::from_value(config("sais/fix-1")).unwrap();
        assert!(ok.validate().is_ok());
        let main: Config = serde_json::from_value(config("main")).unwrap();
        assert!(main.validate().is_err());
    }

    #[test]
    fn refuses_an_empty_task() {
        let mut value = config("sais/x");
        value["task"] = json!("  ");
        let empty: Config = serde_json::from_value(value).unwrap();
        assert!(empty.validate().is_err());
    }
}
