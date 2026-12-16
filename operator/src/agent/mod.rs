//! The AIAgent and AIAgentRun controllers: coding agents on a stack.
//!
//! - AIAgent: checks the agent's spec and that its stacks serve its client;
//!   its Ready condition says whether runs can start.
//! - AIAgentRun: one task. Once its agent can run, it creates the run's
//!   ConfigMap, NetworkPolicy and Job (owned by the run, from the agent as it
//!   is then), follows the Job, and copies the outcome into its status.
//!
//! See `pod` for the run's pod and its security boundary.

pub mod access;
pub mod pod;
pub mod run;

use std::net::IpAddr;
use std::sync::Arc;
use std::time::Duration;

use kube::ResourceExt;
use tracing::warn;

use koprs::controller::{Action, Context, Reconciler};
use koprs::status::patch_status_namespaced;

use crate::Shared;
use crate::api::{AIAgent, AIAgentSpec};
use crate::error::{Error, Result};
use crate::platform::FIELD_MANAGER;
use crate::util::set_condition;

/// How long a ready agent waits for its next check.
const READY_REQUEUE: Duration = Duration::from_secs(300);
/// How long an agent that can't run yet waits for its next check.
const WAITING_REQUEUE: Duration = Duration::from_secs(30);
/// How long an agent waits after a failed reconcile.
const ERROR_REQUEUE: Duration = Duration::from_secs(15);
/// The longest name of an agent or a client: a DNS label.
const MAX_NAME: usize = 63;
/// The most one tool's output may give the model.
const MAX_OUTPUT_BYTES: i64 = 1024 * 1024;
/// The longest a command may take (the sandbox's own limit).
const MAX_COMMAND_SECONDS: i64 = 3600;
/// The longest git branch name taken.
const MAX_BRANCH: usize = 200;
/// Environment variables the run's pod sets itself.
const RESERVED_ENV_PREFIXES: [&str; 4] = ["SAIS_", "OPENAI_", "MCP_", "GIT_"];

// The reasons of the Ready condition.
const REASON_AVAILABLE: &str = "Available";
const REASON_WAITING: &str = "Waiting";
const REASON_INVALID: &str = "Invalid";

pub struct AgentReconciler;

impl Reconciler<AIAgent, Shared> for AgentReconciler {
    type Error = Error;

    async fn reconcile(&self, cr: Arc<AIAgent>, ctx: Arc<Context<Shared>>) -> Result<Action> {
        let name = cr.name_any();
        let ns = cr.namespace().unwrap_or_default();
        let generation = cr.metadata.generation;
        let mut status = cr.status.clone().unwrap_or_default();
        status.observed_generation = generation;

        let (ready, reason, message) = match validate_agent(&name, &cr.spec) {
            Err(problem) => (false, REASON_INVALID, problem),
            Ok(()) => match access::resolve(ctx.client.clone(), ns.clone(), &cr).await? {
                Err(access::NoAccess(problem)) => (false, REASON_WAITING, problem),
                Ok(granted) => (true, REASON_AVAILABLE, ready_message(&cr.spec, &granted)),
            },
        };
        set_condition(&mut status.conditions, "Ready", ready, reason, &message, generation);
        patch_status_namespaced::<AIAgent, _>(ctx.client.clone(), &ns, &name, status, FIELD_MANAGER).await?;
        match (ready, reason) {
            (true, _) => Ok(Action::requeue(READY_REQUEUE)),
            (false, REASON_INVALID) => Ok(Action::await_change()),
            (false, _) => Ok(Action::requeue(WAITING_REQUEUE)),
        }
    }

    fn error_policy(&self, cr: Arc<AIAgent>, err: &Error, _ctx: Arc<Context<Shared>>) -> Action {
        warn!(agent = %cr.name_any(), namespace = ?cr.namespace(), error = %err, "reconcile failed");
        Action::requeue(ERROR_REQUEUE)
    }

    fn error_label(&self, err: &Error) -> &'static str {
        err.metric_label()
    }
}

fn ready_message(spec: &AIAgentSpec, granted: &access::StackAccess) -> String {
    let runtime = match &spec.image {
        Some(image) => format!("image {image}"),
        None => format!("the harness in {}", spec.harness.tool_image),
    };
    let mut message = format!("runs use client {} of stack {} with model {}, {runtime}", granted.client, granted.stack, spec.model);
    if !granted.mcp.is_empty() {
        let stacks: Vec<&str> = granted.mcp.iter().map(|server| server.stack.as_str()).collect();
        message.push_str(&format!("; MCP tools of {}", stacks.join(", ")));
    }
    message
}

fn dns_label(text: &str) -> bool {
    !text.is_empty()
        && text.len() <= MAX_NAME
        && text.bytes().all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-')
        && !text.starts_with('-')
        && !text.ends_with('-')
}

/// A branch name git takes and a shell can't misread: letters, digits and
/// . _ - /, no "..", no leading "-" or "/", no trailing "/" or ".lock".
pub fn valid_branch(branch: &str) -> bool {
    let allowed = |character: char| character.is_ascii_alphanumeric() || matches!(character, '.' | '_' | '-' | '/');
    !branch.is_empty()
        && branch.len() <= MAX_BRANCH
        && branch.chars().all(allowed)
        && !branch.starts_with(['-', '/', '.'])
        && !branch.ends_with(['/', '.'])
        && !branch.ends_with(".lock")
        && !branch.contains("..")
        && !branch.contains("//")
}

/// An IPv4 or IPv6 range: address/prefix.
fn valid_cidr(cidr: &str) -> bool {
    let Some((address, prefix)) = cidr.split_once('/') else {
        return false;
    };
    let (Ok(address), Ok(prefix)) = (address.parse::<IpAddr>(), prefix.parse::<u8>()) else {
        return false;
    };
    match address {
        IpAddr::V4(_) => prefix <= 32,
        IpAddr::V6(_) => prefix <= 128,
    }
}

/// An https URL without credentials in it (they belong in the Secret).
fn valid_repository_url(text: &str) -> Result<(), String> {
    let parsed = url::Url::parse(text).map_err(|error| format!("repository.url {text:?}: {error}"))?;
    if parsed.scheme() != "https" || parsed.host_str().is_none() {
        return Err(format!("repository.url {text:?}: only https URLs"));
    }
    if !parsed.username().is_empty() || parsed.password().is_some() {
        return Err("repository.url: no credentials in the URL; use repository.credentialsSecretRef".into());
    }
    Ok(())
}

/// What the API server's schema can't check of an agent.
pub fn validate_agent(name: &str, spec: &AIAgentSpec) -> Result<(), String> {
    if !dns_label(name) {
        return Err(format!("name {name}: a DNS label"));
    }
    if !dns_label(&spec.stack) {
        return Err(format!("stack {:?}: the name of an AIStack", spec.stack));
    }
    if let Some(client) = &spec.client
        && !dns_label(client)
    {
        return Err(format!("client {client:?}: a DNS label"));
    }
    for stack in &spec.mcp {
        if !dns_label(stack) {
            return Err(format!("mcp {stack:?}: the name of an AIStack"));
        }
    }
    if spec.model.trim().is_empty() {
        return Err("model: the name of a model the stack's gateway serves".into());
    }
    if let Some(image) = &spec.image
        && image.trim().is_empty()
    {
        return Err("image: empty".into());
    }
    validate_harness(spec)?;
    if let Some(repository) = &spec.repository {
        valid_repository_url(&repository.url)?;
        if !valid_branch(&repository.branch) {
            return Err(format!("repository.branch {:?}: not a branch name", repository.branch));
        }
    }
    validate_sandbox(spec)?;
    for rule in &spec.network.egress {
        if !valid_cidr(&rule.cidr) {
            return Err(format!("network.egress cidr {:?}: an address range like 140.82.112.0/20", rule.cidr));
        }
        if rule.ports.iter().any(|port| !(1..=65535).contains(port)) {
            return Err(format!("network.egress {}: ports from 1 to 65535", rule.cidr));
        }
    }
    if spec.timeout_seconds <= 0 || spec.ttl_seconds_after_finished < 0 {
        return Err("timeoutSeconds must be more than 0, ttlSecondsAfterFinished at least 0".into());
    }
    Ok(())
}

fn validate_harness(spec: &AIAgentSpec) -> Result<(), String> {
    let harness = &spec.harness;
    if harness.tool_image.trim().is_empty() {
        return Err("harness.toolImage: empty".into());
    }
    if harness.max_steps <= 0 || harness.max_tokens <= 0 {
        return Err("harness.maxSteps and harness.maxTokens must be more than 0".into());
    }
    if !(1..=MAX_COMMAND_SECONDS).contains(&harness.command_timeout_seconds) {
        return Err(format!("harness.commandTimeoutSeconds: from 1 to {MAX_COMMAND_SECONDS}"));
    }
    if !(1..=MAX_OUTPUT_BYTES).contains(&harness.max_output_bytes) {
        return Err(format!("harness.maxOutputBytes: from 1 to {MAX_OUTPUT_BYTES}"));
    }
    Ok(())
}

fn validate_sandbox(spec: &AIAgentSpec) -> Result<(), String> {
    let sandbox = &spec.sandbox;
    if sandbox.run_as_user <= 0 {
        return Err("sandbox.runAsUser: not root (0)".into());
    }
    for variable in &sandbox.env {
        let reserved = RESERVED_ENV_PREFIXES.iter().any(|prefix| variable.name.starts_with(prefix));
        let valid = !variable.name.is_empty()
            && !variable.name.starts_with(|character: char| character.is_ascii_digit())
            && variable.name.chars().all(|character| character.is_ascii_alphanumeric() || character == '_');
        if !valid || reserved || variable.name == "HOME" {
            return Err(format!("sandbox.env {:?}: a variable name, not HOME or {}*", variable.name, RESERVED_ENV_PREFIXES.join("*, ")));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn spec(extra: serde_json::Value) -> AIAgentSpec {
        let mut value = json!({"stack": "dev", "model": "qwen"});
        crate::util::merge(&mut value, &extra);
        serde_json::from_value(value).unwrap()
    }

    #[test]
    fn a_minimal_agent_is_valid() {
        assert!(validate_agent("coder", &spec(json!({}))).is_ok());
    }

    #[test]
    fn refuses_what_could_leak_or_escalate() {
        let token_in_url = spec(json!({"repository": {"url": "https://x:secret@git.example/r.git"}}));
        assert!(validate_agent("coder", &token_in_url).unwrap_err().contains("credentialsSecretRef"));
        let ssh = spec(json!({"repository": {"url": "ssh://git@git.example/r.git"}}));
        assert!(validate_agent("coder", &ssh).is_err());
        let root = spec(json!({"sandbox": {"runAsUser": 0}}));
        assert!(validate_agent("coder", &root).is_err());
        let overrides_key = spec(json!({"sandbox": {"env": [{"name": "OPENAI_API_KEY", "value": "x"}]}}));
        assert!(validate_agent("coder", &overrides_key).is_err());
    }

    #[test]
    fn checks_ranges_and_limits() {
        assert!(validate_agent("coder", &spec(json!({"network": {"egress": [{"cidr": "10.0.0.0/33"}]}}))).is_err());
        assert!(validate_agent("coder", &spec(json!({"network": {"egress": [{"cidr": "2001:db8::/32", "ports": [443]}]}}))).is_ok());
        assert!(validate_agent("coder", &spec(json!({"harness": {"maxOutputBytes": 0}}))).is_err());
        assert!(validate_agent("coder", &spec(json!({"harness": {"commandTimeoutSeconds": 99999}}))).is_err());
    }

    #[test]
    fn branches() {
        for good in ["main", "release/1.2", "feature_x-y"] {
            assert!(valid_branch(good), "{good}");
        }
        for bad in ["", "-x", "a..b", "a b", "x.lock", "/x", "x/", "a;rm -rf", ".hidden"] {
            assert!(!valid_branch(bad), "{bad}");
        }
    }
}
