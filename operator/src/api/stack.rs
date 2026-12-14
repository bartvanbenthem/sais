//! `AIStack`: the platform side of one AI service, in its namespace.
//!
//! ```text
//!  app / agent ──▶ gateway (Envoy Gateway + Agent Router) ──▶ models: self-hosted (vLLM on KServe)
//!       │                ▲  key per client, retries,             and providers (OpenAI, Anthropic, ...)
//!       │                │  fallbacks, token caps
//!       ├──▶ cache (Valkey, exact or semantic with valkey-search)
//!       ├──▶ database (CloudNativePG, pgvector)
//!       └──▶ mcp (sais-mcp: the database as a knowledge base and agent memory, as MCP tools)
//! ```
//!
//! Every part is optional; the app gets one Secret, `<name>-connection`.

use std::collections::BTreeMap;

use kube::CustomResource;
use koprs::status::KoprsCondition;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::SecretKeyRef;

#[derive(CustomResource, Clone, Debug, Default, Serialize, Deserialize, JsonSchema)]
#[kube(
    group = "sais.cndev.nl",
    version = "v1alpha1",
    kind = "AIStack",
    namespaced,
    status = "AIStackStatus",
    shortname = "aistack",
    printcolumn = r#"{"name":"Ready","type":"string","jsonPath":".status.conditions[?(@.type=='Ready')].status"}"#,
    printcolumn = r#"{"name":"Gateway","type":"string","jsonPath":".status.gateway.endpoint"}"#,
    printcolumn = r#"{"name":"Message","type":"string","jsonPath":".status.conditions[?(@.type=='Ready')].message","priority":1}"#,
    printcolumn = r#"{"name":"Age","type":"date","jsonPath":".metadata.creationTimestamp"}"#
)]
#[serde(rename_all = "camelCase")]
pub struct AIStackSpec {
    #[serde(default)]
    pub database: DatabaseSpec,
    #[serde(default)]
    pub cache: CacheSpec,
    /// Self-hosted models: vLLM on KServe, served through the gateway.
    #[serde(default)]
    pub models: Vec<ModelSpec>,
    #[serde(default)]
    pub gateway: GatewaySpec,
    #[serde(default)]
    pub mcp: McpSpec,
    #[serde(default)]
    pub monitoring: MonitoringSpec,
}

// ---------------------------------------------------------------------------
// database
// ---------------------------------------------------------------------------

/// PostgreSQL on CloudNativePG, with pgvector: cluster `<name>-db`, database
/// `app` owned by `app`.
#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct DatabaseSpec {
    #[serde(default = "yes")]
    pub enabled: bool,
    /// PostgreSQL instances: a primary and its standbys.
    #[serde(default = "two")]
    pub instances: i32,
    #[serde(default = "default_pg_version")]
    pub postgres_version: i32,
    #[serde(default = "default_db_cpu")]
    pub cpu: String,
    #[serde(default = "default_db_memory")]
    pub memory: String,
    #[serde(default = "default_db_storage")]
    pub storage: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub storage_class: Option<String>,
    /// Extensions created in the database; vector is always among them.
    #[serde(default)]
    pub extensions: Vec<String>,
    /// The ClusterImageCatalog the image comes from (the AIPlatform creates
    /// postgresql-standard-trixie, whose images ship pgvector).
    #[serde(default = "default_image_catalog")]
    pub image_catalog: String,
}

impl Default for DatabaseSpec {
    fn default() -> Self {
        serde_json::from_value(Value::Object(Default::default())).expect("defaults")
    }
}

fn default_pg_version() -> i32 {
    18
}
fn default_db_cpu() -> String {
    "1".into()
}
fn default_db_memory() -> String {
    "2Gi".into()
}
fn default_db_storage() -> String {
    "10Gi".into()
}
pub fn default_image_catalog() -> String {
    "postgresql-standard-trixie".into()
}

// ---------------------------------------------------------------------------
// cache
// ---------------------------------------------------------------------------

#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize, JsonSchema, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub enum CacheMode {
    /// Key/value.
    Exact,
    /// Vector similarity (valkey-search): a semantic cache of answers.
    #[default]
    Semantic,
}

/// Valkey on the Valkey operator: ValkeyCluster `<name>-cache`.
#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct CacheSpec {
    #[serde(default = "yes")]
    pub enabled: bool,
    #[serde(default)]
    pub mode: CacheMode,
    /// More than one makes it a cluster: clients need cluster mode (VALKEY_CLUSTER).
    #[serde(default = "one")]
    pub shards: i32,
    /// Replicas per shard.
    #[serde(default)]
    pub replicas: i32,
    #[serde(default = "default_cache_cpu")]
    pub cpu: String,
    #[serde(default = "default_cache_memory")]
    pub memory: String,
    /// maxmemory as a percentage of `memory`.
    #[serde(default = "default_max_memory_percent")]
    pub max_memory_percent: i32,
    #[serde(default = "default_eviction")]
    pub eviction_policy: String,
}

impl Default for CacheSpec {
    fn default() -> Self {
        serde_json::from_value(Value::Object(Default::default())).expect("defaults")
    }
}

fn default_cache_cpu() -> String {
    "500m".into()
}
fn default_cache_memory() -> String {
    "1Gi".into()
}
fn default_max_memory_percent() -> i32 {
    75
}
fn default_eviction() -> String {
    "allkeys-lru".into()
}

// ---------------------------------------------------------------------------
// models
// ---------------------------------------------------------------------------

/// A self-hosted model: LLMInferenceService `<stack>-<name>` (vLLM), with
/// llm-d's prefix-cache-aware routing. The gateway serves it as `name`.
#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct ModelSpec {
    /// The model name clients ask for; a DNS label.
    pub name: String,
    /// Where vLLM loads it from: hf://org/model, s3://, pvc://, oci://.
    pub uri: String,
    #[serde(default = "one")]
    pub replicas: i32,
    /// GPUs per replica (tensor parallel over more than one); 0 runs vLLM's CPU image.
    #[serde(default = "one")]
    pub gpus: i32,
    #[serde(default = "default_gpu_resource")]
    pub gpu_resource: String,
    #[serde(default = "default_model_cpu")]
    pub cpu: String,
    #[serde(default = "default_model_memory")]
    pub memory: String,
    /// Replaces KServe's vLLM image.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub image: Option<String>,
    /// Extra `vllm serve` flags.
    #[serde(default)]
    pub args: Vec<String>,
    /// llm-d's endpoint picker in front of the replicas (an InferencePool).
    #[serde(default = "yes")]
    pub prefix_cache_aware: bool,
    /// A Hugging Face token for gated models (key default HF_TOKEN).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub token_secret_ref: Option<SecretKeyRef>,
    #[serde(default)]
    pub node_selector: BTreeMap<String, String>,
    #[serde(default)]
    #[schemars(schema_with = "crate::api::preserve_object_list")]
    pub tolerations: Vec<Value>,
    /// Models the gateway falls back to when this one fails.
    #[serde(default)]
    pub fallbacks: Vec<String>,
}

fn default_gpu_resource() -> String {
    "nvidia.com/gpu".into()
}
fn default_model_cpu() -> String {
    "4".into()
}
fn default_model_memory() -> String {
    "16Gi".into()
}

// ---------------------------------------------------------------------------
// gateway
// ---------------------------------------------------------------------------

/// An OpenAI-compatible endpoint, `http://<name>-gateway.<namespace>.svc/v1`:
/// Agent Router on Envoy Gateway, with a key per client.
#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct GatewaySpec {
    #[serde(default = "yes")]
    pub enabled: bool,
    #[serde(default = "two")]
    pub replicas: i32,
    /// Hosted models: OpenAI, Anthropic or any OpenAI-compatible endpoint.
    #[serde(default)]
    pub providers: Vec<ProviderModel>,
    /// The gateway's clients, each with its own key in Secret
    /// `<name>-gateway-keys`. Default: one client, apps.
    #[serde(default = "default_gateway_clients")]
    pub clients: Vec<GatewayClient>,
    #[serde(default)]
    pub retry: RetrySpec,
    /// Per-minute limits of all clients together.
    #[serde(default)]
    pub rate_limit: PerMinute,
    /// Token cap per month of all clients together.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub monthly_tokens: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expose: Option<ExposeSpec>,
}

impl Default for GatewaySpec {
    fn default() -> Self {
        serde_json::from_value(Value::Object(Default::default())).expect("defaults")
    }
}

fn default_gateway_clients() -> Vec<GatewayClient> {
    vec![GatewayClient { name: "apps".into(), ..Default::default() }]
}

#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize, JsonSchema, PartialEq, Eq)]
pub enum ProviderSchema {
    #[default]
    OpenAI,
    Anthropic,
    AzureOpenAI,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize, JsonSchema, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct ProviderModel {
    /// The model name clients ask for.
    pub name: String,
    /// The provider's base URL, e.g. https://api.openai.com/v1.
    pub endpoint: String,
    #[serde(default)]
    pub schema: ProviderSchema,
    /// The model name at the provider, when it differs from `name`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub upstream_model: Option<String>,
    /// The provider's API key (key default apiKey). It stays in the platform.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub api_key_secret_ref: Option<SecretKeyRef>,
    #[serde(default)]
    pub fallbacks: Vec<String>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize, JsonSchema, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct GatewayClient {
    pub name: String,
    #[serde(flatten)]
    pub per_minute: PerMinute,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub monthly_tokens: Option<i64>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize, JsonSchema, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct PerMinute {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub requests_per_minute: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tokens_per_minute: Option<i64>,
}

#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct RetrySpec {
    /// Attempts per model (and per fallback); 1 disables retries.
    #[serde(default = "two")]
    pub attempts: i32,
    #[serde(default = "default_retry_on")]
    pub retry_on: Vec<i32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub per_try_timeout: Option<String>,
}

impl Default for RetrySpec {
    fn default() -> Self {
        Self { attempts: 2, retry_on: default_retry_on(), per_try_timeout: None }
    }
}

fn default_retry_on() -> Vec<i32> {
    vec![429, 500, 502, 503, 504]
}

/// A second gateway, `https://<hostname>/v1`, on a LoadBalancer.
#[derive(Clone, Debug, Default, Serialize, Deserialize, JsonSchema, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct ExposeSpec {
    pub hostname: String,
    /// The cert-manager ClusterIssuer; the AIPlatform's issuer by default.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub issuer: Option<String>,
    #[serde(default)]
    pub annotations: BTreeMap<String, String>,
    #[serde(default)]
    pub load_balancer_source_ranges: Vec<String>,
}

// ---------------------------------------------------------------------------
// mcp
// ---------------------------------------------------------------------------

/// sais-mcp: the stack's database as a knowledge base (search, fetch, ingest)
/// and agent memory (remember, recall, forget), as MCP tools at
/// `http://<name>-mcp.<namespace>.svc/mcp`. Needs the database.
#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct McpSpec {
    #[serde(default = "yes")]
    pub enabled: bool,
    #[serde(default = "two")]
    pub replicas: i32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub image: Option<String>,
    #[serde(default = "default_mcp_cpu")]
    pub cpu: String,
    #[serde(default = "default_mcp_memory")]
    pub memory: String,
    /// An embeddings model the gateway serves; without one, retrieval is
    /// full-text only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub embeddings: Option<EmbeddingsSpec>,
    #[serde(default)]
    pub retrieval: RetrievalSpec,
    #[serde(default)]
    pub memory_tools: MemorySpec,
    /// The agents, each with a key in `<name>-mcp-keys` and its tools (all by default).
    #[serde(default = "default_mcp_clients")]
    pub clients: Vec<McpClient>,
}

impl Default for McpSpec {
    fn default() -> Self {
        serde_json::from_value(Value::Object(Default::default())).expect("defaults")
    }
}

fn default_mcp_cpu() -> String {
    "250m".into()
}
fn default_mcp_memory() -> String {
    "256Mi".into()
}
fn default_mcp_clients() -> Vec<McpClient> {
    vec![McpClient { name: "agents".into(), tools: vec![] }]
}

#[derive(Clone, Debug, Default, Serialize, Deserialize, JsonSchema, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct EmbeddingsSpec {
    /// A model of the gateway (spec.models or spec.gateway.providers).
    pub model: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dimensions: Option<i32>,
}

#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct RetrievalSpec {
    #[serde(default = "yes")]
    pub enabled: bool,
    /// hybrid, vector or text; hybrid with embeddings, text without.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mode: Option<String>,
    #[serde(default = "default_top_k")]
    pub top_k: i32,
    #[serde(default = "default_text_search_config")]
    pub text_search_config: String,
    /// add_document and delete_document tools.
    #[serde(default)]
    pub ingest: bool,
}

impl Default for RetrievalSpec {
    fn default() -> Self {
        serde_json::from_value(Value::Object(Default::default())).expect("defaults")
    }
}

fn default_top_k() -> i32 {
    8
}
fn default_text_search_config() -> String {
    "simple".into()
}

#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct MemorySpec {
    #[serde(default = "yes")]
    pub enabled: bool,
    /// client (each agent its own memories) or shared.
    #[serde(default = "default_scope")]
    pub scope: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retention_days: Option<i32>,
}

impl Default for MemorySpec {
    fn default() -> Self {
        serde_json::from_value(Value::Object(Default::default())).expect("defaults")
    }
}

fn default_scope() -> String {
    "client".into()
}

#[derive(Clone, Debug, Default, Serialize, Deserialize, JsonSchema, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct McpClient {
    pub name: String,
    /// The tools it may call; empty: all.
    #[serde(default)]
    pub tools: Vec<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct MonitoringSpec {
    /// PodMonitors for every part (when the Prometheus Operator is there).
    #[serde(default = "yes")]
    pub enabled: bool,
    /// Extra labels on the PodMonitors, for a Prometheus's podMonitorSelector.
    #[serde(default)]
    pub pod_monitor_labels: BTreeMap<String, String>,
}

impl Default for MonitoringSpec {
    fn default() -> Self {
        Self { enabled: true, pod_monitor_labels: BTreeMap::new() }
    }
}

fn yes() -> bool {
    true
}
fn one() -> i32 {
    1
}
fn two() -> i32 {
    2
}

// ---------------------------------------------------------------------------
// status
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, Default, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct AIStackStatus {
    /// Ready, and one per part: DatabaseReady, CacheReady, ModelsReady,
    /// GatewayReady, McpReady.
    #[serde(default)]
    pub conditions: Vec<KoprsCondition>,
    /// The Secret the app reads: DATABASE_*, VALKEY_*, OPENAI_*, MCP_*.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub connection_secret: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub database: Option<EndpointStatus>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cache: Option<EndpointStatus>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gateway: Option<GatewayStatus>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mcp: Option<McpStatus>,
    #[serde(default)]
    pub models: Vec<ModelStatus>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub observed_generation: Option<i64>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize, JsonSchema, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct EndpointStatus {
    pub endpoint: String,
    pub secret: String,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize, JsonSchema, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct GatewayStatus {
    pub endpoint: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub external_endpoint: Option<String>,
    pub keys_secret: String,
    pub models: Vec<String>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize, JsonSchema, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct McpStatus {
    pub endpoint: String,
    pub keys_secret: String,
    pub tools: Vec<String>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize, JsonSchema, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct ModelStatus {
    pub name: String,
    pub ready: bool,
    #[serde(default)]
    pub message: String,
}
