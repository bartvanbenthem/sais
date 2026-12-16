//! `AIAgent` and `AIAgentRun`: coding agents on a stack, one sandboxed Job per task.
//!
//! ```text
//!  AIAgent (template)          AIAgentRun (one task)  ──▶  Job <run>, NetworkPolicy <run>, ConfigMap <run>-config
//!   stack + client ─────────────────────────────────────▶  the stack's gateway key and MCP keys of that client
//!   harness (built-in) or image (your own)                  pod:  harness ◀─ socket ─▶ sandbox (tool image)
//!   repository, sandbox, network                            result: branch sais/<run>, status.summary
//! ```
//!
//! The agent uses a client the stack declares (spec.gateway.clients and
//! spec.mcp.clients of the AIStack), so the stack's owner decides which
//! agents get a key, and the client's limits (tokens per minute, per month)
//! apply to the agent.

use std::collections::BTreeMap;

use kube::CustomResource;
use koprs::status::KoprsCondition;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::Value;

// ---------------------------------------------------------------------------
// AIAgent
// ---------------------------------------------------------------------------

#[derive(CustomResource, Clone, Debug, Serialize, Deserialize, JsonSchema)]
#[kube(
    group = "sais.cndev.nl",
    version = "v1alpha1",
    kind = "AIAgent",
    namespaced,
    status = "AIAgentStatus",
    shortname = "aiagent",
    printcolumn = r#"{"name":"Ready","type":"string","jsonPath":".status.conditions[?(@.type=='Ready')].status"}"#,
    printcolumn = r#"{"name":"Stack","type":"string","jsonPath":".spec.stack"}"#,
    printcolumn = r#"{"name":"Model","type":"string","jsonPath":".spec.model"}"#,
    printcolumn = r#"{"name":"Message","type":"string","jsonPath":".status.conditions[?(@.type=='Ready')].message","priority":1}"#,
    printcolumn = r#"{"name":"Age","type":"date","jsonPath":".metadata.creationTimestamp"}"#
)]
#[serde(rename_all = "camelCase")]
pub struct AIAgentSpec {
    /// The AIStack (in this namespace) whose gateway the agent's model calls go through.
    pub stack: String,
    /// The agent's client in the stack: a name in its spec.gateway.clients and,
    /// for MCP tools, spec.mcp.clients. Default: the agent's name.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub client: Option<String>,
    /// The model, as the stack's gateway serves it.
    pub model: String,
    /// The agent's own instructions, after the harness's.
    #[serde(default)]
    pub instructions: String,
    /// The built-in harness (sais-agent); ignored with `image`.
    #[serde(default)]
    pub harness: HarnessSpec,
    /// Your own agent instead of the harness: an image that reads SAIS_TASK,
    /// works in /workspace, and reaches the gateway and MCP through
    /// OPENAI_BASE_URL/OPENAI_API_KEY and MCP_URL/MCP_API_KEY.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub image: Option<String>,
    /// Stacks (in this namespace) whose MCP tools the agent gets, with its
    /// client's key there. Default: none.
    #[serde(default)]
    pub mcp: Vec<String>,
    /// The repository the agent works on; without one, an empty workspace.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub repository: Option<RepositorySpec>,
    #[serde(default)]
    pub sandbox: SandboxSpec,
    #[serde(default)]
    pub network: NetworkSpec,
    /// The longest a run may take (the Job's activeDeadlineSeconds).
    #[serde(default = "default_timeout_seconds")]
    pub timeout_seconds: i64,
    /// How long a finished run's Job (and its logs) is kept.
    #[serde(default = "default_ttl_seconds")]
    pub ttl_seconds_after_finished: i32,
}

fn default_timeout_seconds() -> i64 {
    3600
}
fn default_ttl_seconds() -> i32 {
    86400
}

/// The built-in harness: the model loop, with tools that read, edit and run
/// commands in the sandbox, and the MCP tools of `mcp`.
#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct HarnessSpec {
    /// The image commands run in: the project's toolchain. It needs sh, and
    /// git for the result.
    #[serde(default = "default_tool_image")]
    pub tool_image: String,
    /// Model calls in one run.
    #[serde(default = "default_max_steps")]
    pub max_steps: i32,
    /// Tokens in one run, as the gateway counts them.
    #[serde(default = "default_max_tokens")]
    pub max_tokens: i64,
    /// The longest one command may take.
    #[serde(default = "default_command_timeout")]
    pub command_timeout_seconds: i64,
    /// The most of one tool's output that goes back to the model.
    #[serde(default = "default_max_output_bytes")]
    pub max_output_bytes: i64,
}

impl Default for HarnessSpec {
    fn default() -> Self {
        serde_json::from_value(Value::Object(Default::default())).expect("defaults")
    }
}

fn default_tool_image() -> String {
    "docker.io/library/buildpack-deps:trixie".into()
}
fn default_max_steps() -> i32 {
    50
}
fn default_max_tokens() -> i64 {
    2_000_000
}
fn default_command_timeout() -> i64 {
    600
}
fn default_max_output_bytes() -> i64 {
    16_384
}

#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct RepositorySpec {
    /// An https URL.
    pub url: String,
    /// The branch the agent starts from (a run may name another).
    #[serde(default = "default_branch")]
    pub branch: String,
    /// A Secret in this namespace with `token` (and optionally `username`,
    /// default x-access-token), to clone a private repository and to push.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub credentials_secret_ref: Option<NameRef>,
    /// Push the result as branch sais/<run>. The base branch is never pushed to.
    #[serde(default = "yes")]
    pub push: bool,
}

fn default_branch() -> String {
    "main".into()
}
fn yes() -> bool {
    true
}

#[derive(Clone, Debug, Default, Serialize, Deserialize, JsonSchema, PartialEq)]
pub struct NameRef {
    pub name: String,
}

/// The run's pod: what it may use, and how it's isolated.
#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct SandboxSpec {
    /// A RuntimeClass that isolates the pod from the node (gVisor, Kata).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub runtime_class_name: Option<String>,
    /// The sandbox's (or your image's) CPU.
    #[serde(default = "default_sandbox_cpu")]
    pub cpu: String,
    #[serde(default = "default_sandbox_memory")]
    pub memory: String,
    /// The workspace's size limit (an emptyDir).
    #[serde(default = "default_workspace_size")]
    pub workspace_size: String,
    /// The user every container runs as; never root.
    #[serde(default = "default_run_as_user")]
    pub run_as_user: i64,
    /// Environment of the sandbox (or your image), e.g. CARGO_HOME.
    #[serde(default)]
    pub env: Vec<EnvVar>,
    #[serde(default)]
    pub node_selector: BTreeMap<String, String>,
    #[serde(default)]
    #[schemars(schema_with = "crate::api::preserve_object_list")]
    pub tolerations: Vec<Value>,
}

impl Default for SandboxSpec {
    fn default() -> Self {
        serde_json::from_value(Value::Object(Default::default())).expect("defaults")
    }
}

fn default_sandbox_cpu() -> String {
    "2".into()
}
fn default_sandbox_memory() -> String {
    "4Gi".into()
}
fn default_workspace_size() -> String {
    "10Gi".into()
}
fn default_run_as_user() -> i64 {
    1000
}

#[derive(Clone, Debug, Default, Serialize, Deserialize, JsonSchema, PartialEq)]
pub struct EnvVar {
    pub name: String,
    #[serde(default)]
    pub value: String,
}

/// Where the run's pod may connect. Always: DNS, the stack's gateway, and
/// the MCP servers of `mcp`. Nothing may connect to it.
#[derive(Clone, Debug, Default, Serialize, Deserialize, JsonSchema, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct NetworkSpec {
    /// Any public address (package registries, the git host); never the
    /// cluster's or the cloud's private ranges.
    #[serde(default)]
    pub internet: bool,
    /// Address ranges besides, e.g. the git host's.
    #[serde(default)]
    pub egress: Vec<EgressRule>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize, JsonSchema, PartialEq)]
pub struct EgressRule {
    /// An IPv4 or IPv6 range.
    pub cidr: String,
    /// TCP ports; empty: all.
    #[serde(default)]
    pub ports: Vec<i32>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct AIAgentStatus {
    /// Ready: the stack serves the agent's client, so runs can start.
    #[serde(default)]
    pub conditions: Vec<KoprsCondition>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub observed_generation: Option<i64>,
}

// ---------------------------------------------------------------------------
// AIAgentRun
// ---------------------------------------------------------------------------

#[derive(CustomResource, Clone, Debug, Serialize, Deserialize, JsonSchema)]
#[kube(
    group = "sais.cndev.nl",
    version = "v1alpha1",
    kind = "AIAgentRun",
    namespaced,
    status = "AIAgentRunStatus",
    shortname = "airun",
    printcolumn = r#"{"name":"Agent","type":"string","jsonPath":".spec.agent"}"#,
    printcolumn = r#"{"name":"Phase","type":"string","jsonPath":".status.phase"}"#,
    printcolumn = r#"{"name":"Branch","type":"string","jsonPath":".status.branch"}"#,
    printcolumn = r#"{"name":"Message","type":"string","jsonPath":".status.message","priority":1}"#,
    printcolumn = r#"{"name":"Age","type":"date","jsonPath":".metadata.creationTimestamp"}"#
)]
#[serde(rename_all = "camelCase")]
pub struct AIAgentRunSpec {
    /// The AIAgent (in this namespace).
    pub agent: String,
    /// What the agent is to do.
    pub task: String,
    /// The branch to start from, instead of the agent's repository.branch.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub branch: Option<String>,
}

#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize, JsonSchema, PartialEq, Eq)]
pub enum RunPhase {
    /// Waiting for the agent or its stack.
    #[default]
    Pending,
    Running,
    Succeeded,
    Failed,
}

impl RunPhase {
    pub fn is_finished(self) -> bool {
        matches!(self, RunPhase::Succeeded | RunPhase::Failed)
    }
}

#[derive(Clone, Debug, Default, Serialize, Deserialize, JsonSchema, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct AIAgentRunStatus {
    #[serde(default)]
    pub phase: RunPhase,
    /// Why it's pending, or how it ended.
    #[serde(default)]
    pub message: String,
    /// The run's Job (kept for the agent's ttlSecondsAfterFinished, with its logs).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub job: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub start_time: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub completion_time: Option<String>,
    /// The harness's ending: completed, limitReached or failed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ending: Option<String>,
    /// The agent's summary of what it did.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub summary: Option<String>,
    /// The branch the result was pushed to.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub branch: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub commit: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub changed_files: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub steps: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tokens: Option<i64>,
}
