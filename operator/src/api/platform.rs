//! `AIPlatform`: the operators an AI stack builds on.
//!
//! Each dependency has a mode:
//!
//! | Mode | What SAIS does |
//! |---|---|
//! | `Auto` (default) | Uses the operator when its CRDs are already there and SAIS didn't install it (another team's, or the platform's); installs it with Helm otherwise |
//! | `Managed` | Installs and upgrades it with Helm (release in `namespace`), whether or not the CRDs are there |
//! | `External` | Never touches it; checks that its CRDs are there and reports it |
//! | `Disabled` | Not used: the AIStack features that need it report so in their status |
//!
//! So SAIS can share a cluster with operators installed for other solutions
//! (an existing cert-manager, Prometheus Operator, CloudNativePG or Envoy
//! Gateway) without installing a second copy or upgrading theirs.

use kube::CustomResource;
use koprs::status::KoprsCondition;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(CustomResource, Clone, Debug, Default, Serialize, Deserialize, JsonSchema)]
#[kube(
    group = "sais.cndev.nl",
    version = "v1alpha1",
    kind = "AIPlatform",
    status = "AIPlatformStatus",
    shortname = "aiplatform",
    printcolumn = r#"{"name":"Ready","type":"string","jsonPath":".status.conditions[?(@.type=='Ready')].status"}"#,
    printcolumn = r#"{"name":"Message","type":"string","jsonPath":".status.conditions[?(@.type=='Ready')].message","priority":1}"#,
    printcolumn = r#"{"name":"Age","type":"date","jsonPath":".metadata.creationTimestamp"}"#
)]
#[serde(rename_all = "camelCase")]
pub struct AIPlatformSpec {
    /// The operators the platform builds on.
    #[serde(default)]
    pub dependencies: Dependencies,
    /// The GatewayClass every AIStack's gateway uses. SAIS creates it once
    /// Envoy Gateway is there, whoever installed Envoy Gateway.
    #[serde(default)]
    pub gateway_class: GatewayClassSpec,
    /// A ClusterIssuer for exposed gateways' certificates: a private CA.
    /// Leave it off and name your own (ACME) issuer in `spec.gateway.expose.issuer`.
    #[serde(default)]
    pub issuer: IssuerSpec,
    /// On deletion of the AIPlatform, uninstall the Helm releases SAIS
    /// installed (never External ones). Off by default: deleting the
    /// AIPlatform then leaves every operator, and every stack, running.
    #[serde(default)]
    pub uninstall_on_delete: bool,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct Dependencies {
    /// cert-manager: KServe's webhook certificates, exposed gateways' certificates.
    #[serde(default)]
    pub cert_manager: DependencySpec,
    /// Prometheus Operator (kube-prometheus-stack without its own Prometheus,
    /// Alertmanager and Grafana): the stacks' PodMonitors.
    #[serde(default)]
    pub prometheus_operator: DependencySpec,
    /// CloudNativePG: the stacks' PostgreSQL with pgvector.
    #[serde(default)]
    pub cnpg: DependencySpec,
    /// The Valkey operator (valkey-io): the stacks' (semantic) caches.
    #[serde(default)]
    pub valkey_operator: DependencySpec,
    /// Envoy Gateway: the Gateway API and the proxies of the stacks' gateways.
    #[serde(default)]
    pub envoy_gateway: DependencySpec,
    /// Agent Router (formerly Envoy AI Gateway): model routing, provider
    /// keys, token accounting on Envoy Gateway.
    #[serde(default)]
    pub agent_router: DependencySpec,
    /// KServe's LLMInferenceService controller (with llm-d's scheduler): the
    /// stacks' self-hosted models on vLLM.
    #[serde(default)]
    pub kserve: DependencySpec,
}

#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize, JsonSchema, PartialEq, Eq)]
pub enum DependencyMode {
    #[default]
    Auto,
    Managed,
    External,
    Disabled,
}

impl std::fmt::Display for DependencyMode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Debug::fmt(self, f)
    }
}

#[derive(Clone, Debug, Default, Serialize, Deserialize, JsonSchema, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct DependencySpec {
    #[serde(default)]
    pub mode: DependencyMode,
    /// The chart version of the dependency's main release (Managed); SAIS's
    /// tested version by default. Releases of one dependency that move
    /// together (KServe's, Agent Router's) follow it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version: Option<String>,
    /// Where the operator runs (Managed), or runs already (External: used by
    /// the compatibility checks). SAIS's default namespace otherwise.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub namespace: Option<String>,
    /// A mirror of the chart repository: an https Helm repository URL, or an
    /// `oci://` prefix the chart name is appended to. For air-gapped sites.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub repository: Option<String>,
    /// Helm values for the main release, merged over SAIS's defaults.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(schema_with = "crate::api::preserve_object")]
    pub values: Option<Value>,
}

#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct GatewayClassSpec {
    /// Name of the GatewayClass (default sais).
    #[serde(default = "default_gateway_class")]
    pub name: String,
    /// The Envoy Gateway controller that handles it. Change it only when an
    /// existing Envoy Gateway uses another controllerName.
    #[serde(default = "default_controller_name")]
    pub controller_name: String,
}

impl Default for GatewayClassSpec {
    fn default() -> Self {
        Self { name: default_gateway_class(), controller_name: default_controller_name() }
    }
}

pub fn default_gateway_class() -> String {
    "sais".into()
}
fn default_controller_name() -> String {
    "gateway.envoyproxy.io/gatewayclass-controller".into()
}

#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct IssuerSpec {
    /// Create the private CA ClusterIssuer (needs cert-manager).
    #[serde(default = "yes")]
    pub create: bool,
    /// Its name: what `spec.gateway.expose.issuer` defaults to.
    #[serde(default = "default_issuer")]
    pub name: String,
}

impl Default for IssuerSpec {
    fn default() -> Self {
        Self { create: true, name: default_issuer() }
    }
}

fn yes() -> bool {
    true
}
pub fn default_issuer() -> String {
    "sais".into()
}

#[derive(Clone, Debug, Default, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct AIPlatformStatus {
    #[serde(default)]
    pub conditions: Vec<KoprsCondition>,
    #[serde(default)]
    pub dependencies: Vec<DependencyStatus>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub observed_generation: Option<i64>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize, JsonSchema, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct DependencyStatus {
    /// As in spec.dependencies (certManager, cnpg, ...).
    pub name: String,
    /// The requested mode.
    pub mode: DependencyMode,
    /// Who runs it: Managed (SAIS's Helm releases), External, or Disabled.
    pub resolved: DependencyMode,
    /// Ready, Installing, Waiting (for another dependency), Missing (External
    /// without its CRDs), Failed or Disabled.
    pub phase: String,
    #[serde(default)]
    pub message: String,
    /// Namespace the operator runs in.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub namespace: Option<String>,
    /// Managed: SAIS's Helm releases of it.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub releases: Vec<ReleaseStatus>,
    /// Compatibility findings for an External operator (warnings, not errors).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub warnings: Vec<String>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize, JsonSchema, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct ReleaseStatus {
    pub name: String,
    pub namespace: String,
    pub chart: String,
    pub version: String,
    /// Hash of chart, version and values last installed: a change upgrades.
    pub applied_hash: String,
}
