//! The AIStack controller.
//!
//! Each reconcile applies every enabled part (database, cache, models,
//! gateway, MCP server), whose operator's CRDs are installed, writes the
//! connection Secret from what's ready, garbage-collects what the spec no
//! longer asks for, and reports each part as a condition. A part whose
//! operator is missing doesn't stop the others: its condition says which
//! AIPlatform dependency to enable.
//!
//! Everything is owned by the AIStack: deleting it deletes the stack, data included.

pub mod apply;
pub mod cache;
pub mod database;
pub mod gateway;
pub mod mcp;
pub mod models;

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

use kube::ResourceExt;
use tracing::warn;

use koprs::controller::{Action, Context, Reconciler};
use koprs::status::patch_status_namespaced;

use crate::Shared;
use crate::api::{AIStack, AIStackStatus, CacheMode, EndpointStatus, GatewayStatus, McpStatus, default_gateway_class, default_issuer};
use crate::error::{Error, Result};
use crate::platform::{FIELD_MANAGER, active};
use crate::util::{Crds, random_key, set_condition};
use apply::Applier;

/// How long a ready stack waits for its next reconcile.
const READY_REQUEUE: Duration = Duration::from_secs(300);
/// How long a stack that isn't ready yet waits for its next reconcile.
const WAITING_REQUEUE: Duration = Duration::from_secs(20);
/// How long a stack waits after a failed reconcile.
const ERROR_REQUEUE: Duration = Duration::from_secs(15);
/// The length of a generated client key.
const CLIENT_KEY_LENGTH: usize = 40;

// The reasons of a part's condition.
const REASON_AVAILABLE: &str = "Available";
const REASON_CREATING: &str = "Creating";
const REASON_INVALID: &str = "Invalid";
const REASON_DISABLED: &str = "Disabled";
const REASON_DEPENDENCY_MISSING: &str = "DependencyMissing";

/// How a part of the stack is doing.
#[derive(Clone, Debug, PartialEq)]
pub struct Part {
    pub ready: bool,
    pub reason: &'static str,
    pub message: String,
    /// Not asked for: doesn't count against Ready.
    pub disabled: bool,
}

impl Part {
    pub fn ready(message: impl Into<String>) -> Self {
        Self { ready: true, reason: REASON_AVAILABLE, message: message.into(), disabled: false }
    }
    pub fn waiting(message: impl Into<String>) -> Self {
        Self { ready: false, reason: REASON_CREATING, message: message.into(), disabled: false }
    }
    pub fn failed(message: impl Into<String>) -> Self {
        Self { ready: false, reason: REASON_INVALID, message: message.into(), disabled: false }
    }
    pub fn disabled() -> Self {
        Self { ready: true, reason: REASON_DISABLED, message: "not part of this stack".into(), disabled: true }
    }
    /// The operator behind the part isn't installed.
    pub fn missing(operator: &str, dependency: &str) -> Self {
        Self {
            ready: false,
            reason: REASON_DEPENDENCY_MISSING,
            message: format!("{operator} isn't installed: enable spec.dependencies.{dependency} in the AIPlatform"),
            disabled: false,
        }
    }

    pub fn is_missing(&self) -> bool {
        self.reason == REASON_DEPENDENCY_MISSING
    }

    /// Waiting won't help: the spec or the platform has to change.
    fn is_blocked(&self) -> bool {
        self.is_missing() || self.reason == REASON_INVALID
    }
}

/// A key for each client: the one it has in existing, else a new one, so
/// keys are generated once and kept.
pub fn client_keys(existing: &BTreeMap<String, String>, clients: impl IntoIterator<Item = String>) -> BTreeMap<String, String> {
    let mut keys = BTreeMap::new();
    for client in clients {
        let key = existing.get(&client).filter(|k| !k.is_empty()).cloned().unwrap_or_else(|| random_key(CLIENT_KEY_LENGTH));
        keys.insert(client, key);
    }
    keys
}

/// What each part of the stack reconciled to.
struct Parts {
    database: Part,
    cache: cache::Cache,
    models: models::Models,
    gateway: gateway::GatewayOut,
    mcp: mcp::Mcp,
}

impl Parts {
    /// Each part's condition type, and how the part is doing.
    fn conditions(&self) -> [(&'static str, &Part); 5] {
        [
            ("DatabaseReady", &self.database),
            ("CacheReady", &self.cache.part),
            ("ModelsReady", &self.models.part),
            ("GatewayReady", &self.gateway.part),
            ("McpReady", &self.mcp.part),
        ]
    }
}

/// The stack's Ready condition.
#[derive(Debug, PartialEq)]
struct Readiness {
    ready: bool,
    reason: &'static str,
    message: String,
}

pub struct StackReconciler;

impl Reconciler<AIStack, Shared> for StackReconciler {
    type Error = Error;

    async fn reconcile(&self, cr: Arc<AIStack>, ctx: Arc<Context<Shared>>) -> Result<Action> {
        let client = ctx.client.clone();
        let name = cr.name_any();
        let ns = cr.namespace().unwrap_or_default();
        let generation = cr.metadata.generation;
        let mut status = cr.status.clone().unwrap_or_default();
        status.observed_generation = generation;

        if let Err(problem) = validate(&cr) {
            set_condition(&mut status.conditions, "Ready", false, REASON_INVALID, &problem, generation);
            patch_status_namespaced::<AIStack, _>(client, &ns, &name, status, FIELD_MANAGER).await?;
            return Ok(Action::await_change());
        }

        let crds = Crds::load(&client).await?;
        let mut ap = Applier::new(client.clone(), &cr)?;
        let parts = reconcile_parts(&mut ap, &cr, &crds, &ctx).await?;

        let connection = format!("{name}-connection");
        let connection_data = connection_data(&ap, &cr, &parts).await?;
        ap.apply_secret(&connection, connection_data).await?;
        set_endpoints(&mut status, &ap, &cr, &parts);
        status.connection_secret = Some(connection.clone());
        status.models = parts.models.statuses.clone();

        ap.gc(&crds).await?;

        let conditions = parts.conditions();
        for (type_, part) in &conditions {
            set_condition(&mut status.conditions, type_, part.ready, part.reason, &part.message, generation);
        }
        let readiness = readiness(&conditions, &connection);
        set_condition(&mut status.conditions, "Ready", readiness.ready, readiness.reason, &readiness.message, generation);
        patch_status_namespaced::<AIStack, _>(client, &ns, &name, status, FIELD_MANAGER).await?;

        Ok(Action::requeue(if readiness.ready { READY_REQUEUE } else { WAITING_REQUEUE }))
    }

    fn error_policy(&self, cr: Arc<AIStack>, err: &Error, _ctx: Arc<Context<Shared>>) -> Action {
        warn!(stack = %cr.name_any(), namespace = ?cr.namespace(), error = %err, "reconcile failed");
        Action::requeue(ERROR_REQUEUE)
    }

    fn error_label(&self, err: &Error) -> &'static str {
        err.metric_label()
    }
}

/// Applies every part of the stack, in order: the gateway needs to know the
/// stack's own clients, the MCP server whether the database is ready.
async fn reconcile_parts(ap: &mut Applier, cr: &AIStack, crds: &Crds, ctx: &Context<Shared>) -> Result<Parts> {
    let spec = &cr.spec;
    let platform = active(&ctx.client).await?;
    let gateway_class = platform.as_ref().map(|p| p.spec.gateway_class.name.clone()).unwrap_or_else(default_gateway_class);
    let default_issuer = platform.as_ref().map(|p| p.spec.issuer.name.clone()).unwrap_or_else(default_issuer);

    let database = database::reconcile(ap, cr, crds).await?;
    let cache = cache::reconcile(ap, cr, crds).await?;
    let models = models::reconcile(ap, cr, crds).await?;
    let mut internal_clients = Vec::new();
    if spec.mcp.enabled && spec.mcp.embeddings.is_some() {
        internal_clients.push(mcp::GATEWAY_CLIENT.to_string());
    }
    let settings = gateway::Settings { gateway_class, default_issuer, internal_clients };
    let gateway = gateway::reconcile(ap, cr, crds, settings).await?;
    let inputs = mcp::Inputs {
        image: ctx.data.mcp_image.clone(),
        database_ready: database.ready,
        gateway_enabled: spec.gateway.enabled,
    };
    let mcp = mcp::reconcile(ap, cr, crds, inputs).await?;
    Ok(Parts { database, cache, models, gateway, mcp })
}

/// The app's connection Secret: how to reach what's there of the stack so far.
async fn connection_data(ap: &Applier, cr: &AIStack, parts: &Parts) -> Result<BTreeMap<String, String>> {
    let mut data = BTreeMap::new();
    if cr.spec.database.enabled {
        data.extend(database_connection(ap).await?);
    }
    if let Some(password) = &parts.cache.password {
        data.extend(cache_connection(ap, cr, password));
    }
    // The app is the first client of the gateway and of the MCP server.
    if let Some(client) = cr.spec.gateway.clients.first()
        && let Some(key) = parts.gateway.keys.get(&client.name)
    {
        data.insert("OPENAI_BASE_URL".into(), gateway::endpoint(&ap.stack, &ap.ns));
        data.insert("OPENAI_API_KEY".into(), key.clone());
    }
    if let Some((client, key)) = first_mcp_client(cr, parts) {
        data.insert("MCP_URL".into(), mcp::endpoint(&ap.stack, &ap.ns));
        data.insert("MCP_CLIENT".into(), client.to_string());
        data.insert("MCP_API_KEY".into(), key.to_string());
    }
    Ok(data)
}

/// The database's address and the app role's credentials, once
/// CloudNativePG has written them.
async fn database_connection(ap: &Applier) -> Result<BTreeMap<String, String>> {
    let app = ap.secret_data(&database::app_secret(&ap.stack)).await?;
    let (Some(user), Some(password)) = (app.get("username"), app.get("password")) else {
        return Ok(BTreeMap::new());
    };
    let host = database::host(&ap.stack, &ap.ns);
    let port = database::PORT;
    let name = database::APP;
    let url = app.get("uri").cloned().unwrap_or_else(|| format!("postgresql://{user}:{password}@{host}:{port}/{name}"));
    Ok(BTreeMap::from([
        ("DATABASE_HOST".into(), host),
        ("DATABASE_PORT".into(), port.to_string()),
        ("DATABASE_NAME".into(), name.into()),
        ("DATABASE_USER".into(), user.clone()),
        ("DATABASE_PASSWORD".into(), password.clone()),
        ("DATABASE_URL".into(), url),
    ]))
}

fn cache_connection(ap: &Applier, cr: &AIStack, password: &str) -> BTreeMap<String, String> {
    let spec = &cr.spec.cache;
    let host = cache::host(&ap.stack, &ap.ns);
    let port = cache::PORT;
    BTreeMap::from([
        ("VALKEY_HOST".into(), host.clone()),
        ("VALKEY_PORT".into(), port.to_string()),
        ("VALKEY_PASSWORD".into(), password.to_string()),
        ("VALKEY_URL".into(), format!("valkey://default:{password}@{host}:{port}")),
        ("VALKEY_CLUSTER".into(), (spec.shards > 1).to_string()),
        ("VALKEY_SEMANTIC".into(), (spec.mode == CacheMode::Semantic).to_string()),
    ])
}

/// The MCP server's first client and its key, once it has one: the app's.
fn first_mcp_client<'a>(cr: &'a AIStack, parts: &'a Parts) -> Option<(&'a str, &'a str)> {
    let client = cr.spec.mcp.clients.first()?;
    let key = parts.mcp.keys.get(&client.name)?;
    Some((&client.name, key))
}

/// The endpoints of the parts that serve, in the status.
fn set_endpoints(status: &mut AIStackStatus, ap: &Applier, cr: &AIStack, parts: &Parts) {
    let (stack, ns) = (ap.stack.as_str(), ap.ns.as_str());
    let spec = &cr.spec;
    status.database = spec.database.enabled.then(|| EndpointStatus {
        endpoint: format!("{}:{}", database::host(stack, ns), database::PORT),
        secret: database::app_secret(stack),
    });
    status.cache = parts.cache.password.as_ref().map(|_| EndpointStatus {
        endpoint: format!("{}:{}", cache::host(stack, ns), cache::PORT),
        secret: cache::name(stack),
    });
    status.gateway = (spec.gateway.enabled && !parts.gateway.part.is_missing()).then(|| GatewayStatus {
        endpoint: gateway::endpoint(stack, ns),
        external_endpoint: parts.gateway.external_endpoint.clone(),
        keys_secret: gateway::keys_secret(stack),
        models: parts.gateway.models.clone(),
    });
    status.mcp = first_mcp_client(cr, parts).map(|_| McpStatus {
        endpoint: mcp::endpoint(stack, ns),
        keys_secret: mcp::keys_secret(stack),
        tools: parts.mcp.tools.clone(),
    });
}

/// The stack is ready when every part is; it says which aren't, or which
/// parts it has when they all are.
fn readiness(conditions: &[(&'static str, &Part)], connection_secret: &str) -> Readiness {
    let part_name = |type_: &str| type_.trim_end_matches("Ready").to_lowercase();
    let mut waiting = Vec::new();
    for (type_, part) in conditions {
        if !part.ready {
            waiting.push(format!("{}: {}", part_name(type_), part.message));
        }
    }
    if !waiting.is_empty() {
        let blocked = conditions.iter().any(|(_, part)| part.is_blocked());
        let reason = if blocked { "Blocked" } else { REASON_CREATING };
        return Readiness { ready: false, reason, message: waiting.join("; ") };
    }
    let mut enabled = Vec::new();
    for (type_, part) in conditions {
        if !part.disabled {
            enabled.push(part_name(type_));
        }
    }
    let message = format!("stack ready ({}); the app reads Secret {connection_secret}", enabled.join(", "));
    Readiness { ready: true, reason: REASON_AVAILABLE, message }
}

/// The longest DNS label.
const MAX_DNS_LABEL: usize = 63;
/// The longest stack name. The longest child names:
/// <name>-<model>-kserve-workload-svc, <name>-gateway-model-xxxxxxxx-apikey.
const MAX_STACK_NAME: usize = 30;
/// The longest name of a self-hosted model, for the same child names.
const MAX_MODEL_NAME: usize = 20;

fn dns_label(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= MAX_DNS_LABEL
        && s.bytes().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
        && !s.starts_with('-')
        && !s.ends_with('-')
}

/// What the API server's schema can't check.
fn validate(cr: &AIStack) -> std::result::Result<(), String> {
    let name = cr.name_any();
    if name.len() > MAX_STACK_NAME {
        return Err(format!("name {name} is longer than {MAX_STACK_NAME} characters: the names of its objects wouldn't fit"));
    }
    let spec = &cr.spec;
    let mut names = BTreeSet::new();
    for m in &spec.models {
        if !dns_label(&m.name) || m.name.len() > MAX_MODEL_NAME {
            return Err(format!("model {}: names of self-hosted models are DNS labels of at most {MAX_MODEL_NAME} characters", m.name));
        }
        if !names.insert(m.name.clone()) {
            return Err(format!("model {} appears twice", m.name));
        }
    }
    for p in &spec.gateway.providers {
        if p.name.is_empty() || !names.insert(p.name.clone()) {
            return Err(format!("model {:?} appears twice (spec.models and spec.gateway.providers share names)", p.name));
        }
        if url::Url::parse(&p.endpoint).map(|u| u.host_str().is_none()).unwrap_or(true) {
            return Err(format!("provider {}: endpoint {:?} is not a URL", p.name, p.endpoint));
        }
    }
    let mut clients = BTreeSet::new();
    for c in &spec.gateway.clients {
        if !dns_label(&c.name) || c.name == mcp::GATEWAY_CLIENT || !clients.insert(&c.name) {
            return Err(format!("gateway client {:?}: a DNS label, unique, not {}", c.name, mcp::GATEWAY_CLIENT));
        }
    }
    let mut agents = BTreeSet::new();
    for c in &spec.mcp.clients {
        if !dns_label(&c.name) || !agents.insert(&c.name) {
            return Err(format!("mcp client {:?}: a DNS label, unique", c.name));
        }
    }
    if let Some(e) = &spec.mcp.embeddings
        && spec.mcp.enabled
        && !names.contains(&e.model)
    {
        return Err(format!("mcp.embeddings.model {}: not a model of the stack (spec.models or spec.gateway.providers)", e.model));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn stack(name: &str, v: serde_json::Value) -> AIStack {
        AIStack::new(name, serde_json::from_value(v).unwrap())
    }

    #[test]
    fn validates() {
        assert!(validate(&stack("bot", json!({}))).is_ok());
        assert!(validate(&stack("bot", json!({"models": [{"name": "Qwen", "uri": "hf://x"}]}))).is_err());
        assert!(validate(&stack("bot", json!({
            "models": [{"name": "a", "uri": "hf://x"}],
            "gateway": {"providers": [{"name": "a", "endpoint": "https://x/v1"}]},
        }))).is_err());
        assert!(validate(&stack("bot", json!({"mcp": {"embeddings": {"model": "nope"}}}))).is_err());
        assert!(validate(&stack("bot", json!({
            "gateway": {"providers": [{"name": "text-embedding-3-small", "endpoint": "https://api.openai.com/v1"}]},
            "mcp": {"embeddings": {"model": "text-embedding-3-small"}},
        }))).is_ok());
        assert!(validate(&stack("bot", json!({"gateway": {"clients": [{"name": "sais-mcp"}]}}))).is_err());
        assert!(validate(&stack(&"x".repeat(31), json!({}))).is_err());
    }

    #[test]
    fn ready_when_every_part_is() {
        let (ready, off) = (Part::ready("ok"), Part::disabled());
        let all = [("DatabaseReady", &ready), ("CacheReady", &off), ("McpReady", &ready)];
        assert_eq!(readiness(&all, "bot-connection"), Readiness {
            ready: true,
            reason: "Available",
            message: "stack ready (database, mcp); the app reads Secret bot-connection".into(),
        });
        let creating = Part::waiting("pods");
        let missing = Part::missing("KServe", "kserve");
        let waiting = readiness(&[("DatabaseReady", &creating), ("ModelsReady", &ready)], "c");
        assert_eq!((waiting.reason, waiting.message.as_str()), ("Creating", "database: pods"));
        assert_eq!(readiness(&[("DatabaseReady", &creating), ("ModelsReady", &missing)], "c").reason, "Blocked");
    }

    #[test]
    fn keys_are_kept() {
        let existing = BTreeMap::from([("a".to_string(), "kept".to_string()), ("b".to_string(), String::new())]);
        let keys = client_keys(&existing, ["a".to_string(), "b".to_string()]);
        assert_eq!(keys["a"], "kept");
        assert_eq!(keys["b"].len(), CLIENT_KEY_LENGTH, "an empty key is replaced");
    }

    #[test]
    fn defaults_are_a_full_stack() {
        let s = stack("bot", json!({}));
        assert!(s.spec.database.enabled && s.spec.cache.enabled && s.spec.gateway.enabled && s.spec.mcp.enabled);
        assert_eq!(s.spec.gateway.clients[0].name, "apps");
        assert_eq!(s.spec.mcp.clients[0].name, "agents");
        assert_eq!(s.spec.database.instances, 2);
    }
}

