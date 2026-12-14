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
use crate::api::{AIStack, EndpointStatus, GatewayStatus, McpStatus, default_gateway_class, default_issuer};
use crate::error::{Error, Result};
use crate::platform::{FIELD_MANAGER, active};
use crate::util::{Crds, set_condition};
use apply::Applier;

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
        Self { ready: true, reason: "Available", message: message.into(), disabled: false }
    }
    pub fn waiting(message: impl Into<String>) -> Self {
        Self { ready: false, reason: "Creating", message: message.into(), disabled: false }
    }
    pub fn failed(message: impl Into<String>) -> Self {
        Self { ready: false, reason: "Invalid", message: message.into(), disabled: false }
    }
    pub fn disabled() -> Self {
        Self { ready: true, reason: "Disabled", message: "not part of this stack".into(), disabled: true }
    }
    /// The operator behind the part isn't installed.
    pub fn missing(operator: &str, dependency: &str) -> Self {
        Self {
            ready: false,
            reason: "DependencyMissing",
            message: format!("{operator} isn't installed: enable spec.dependencies.{dependency} in the AIPlatform"),
            disabled: false,
        }
    }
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
            set_condition(&mut status.conditions, "Ready", false, "Invalid", &problem, generation);
            patch_status_namespaced::<AIStack, _>(client, &ns, &name, status, FIELD_MANAGER).await?;
            return Ok(Action::await_change());
        }

        let crds = Crds::load(&client).await?;
        let platform = active(&client).await?;
        let gateway_class = platform.as_ref().map(|p| p.spec.gateway_class.name.clone()).unwrap_or_else(default_gateway_class);
        let issuer = platform.as_ref().map(|p| p.spec.issuer.name.clone()).unwrap_or_else(default_issuer);

        let mut ap = Applier::new(client.clone(), &cr)?;
        let spec = &cr.spec;

        let db = database::reconcile(&mut ap, &cr, &crds).await?;
        let cache = cache::reconcile(&mut ap, &cr, &crds).await?;
        let models = models::reconcile(&mut ap, &cr, &crds).await?;
        let mut internal_clients = Vec::new();
        if spec.mcp.enabled && spec.mcp.embeddings.is_some() {
            internal_clients.push(mcp::GATEWAY_CLIENT.to_string());
        }
        let gw = gateway::reconcile(&mut ap, &cr, &crds, &gateway::Settings {
            gateway_class: &gateway_class,
            default_issuer: &issuer,
            internal_clients,
        })
        .await?;
        let mcp = mcp::reconcile(&mut ap, &cr, &crds, &mcp::Inputs {
            image: &ctx.data.mcp_image,
            database_ready: db.ready,
            gateway_enabled: spec.gateway.enabled,
        })
        .await?;

        // ---- the app's connection Secret: what's there so far
        let mut conn = BTreeMap::new();
        if spec.database.enabled {
            let app = ap.secret_data(&database::app_secret(&name)).await?;
            if let (Some(user), Some(password)) = (app.get("username"), app.get("password")) {
                let host = database::host(&name, &ns);
                conn.insert("DATABASE_HOST".into(), host.clone());
                conn.insert("DATABASE_PORT".into(), "5432".into());
                conn.insert("DATABASE_NAME".into(), "app".into());
                conn.insert("DATABASE_USER".into(), user.clone());
                conn.insert("DATABASE_PASSWORD".into(), password.clone());
                conn.insert("DATABASE_URL".into(), app.get("uri").cloned().unwrap_or_else(|| format!("postgresql://{user}:{password}@{host}:5432/app")));
            }
            status.database = Some(EndpointStatus { endpoint: format!("{}:5432", database::host(&name, &ns)), secret: database::app_secret(&name) });
        } else {
            status.database = None;
        }
        if let Some(pw) = &cache.password {
            let host = cache::host(&name, &ns);
            conn.insert("VALKEY_HOST".into(), host.clone());
            conn.insert("VALKEY_PORT".into(), cache::PORT.to_string());
            conn.insert("VALKEY_PASSWORD".into(), pw.clone());
            conn.insert("VALKEY_URL".into(), format!("valkey://default:{pw}@{host}:{}", cache::PORT));
            conn.insert("VALKEY_CLUSTER".into(), (spec.cache.shards > 1).to_string());
            conn.insert("VALKEY_SEMANTIC".into(), (spec.cache.mode == crate::api::CacheMode::Semantic).to_string());
            status.cache = Some(EndpointStatus { endpoint: format!("{host}:{}", cache::PORT), secret: cache::name(&name) });
        } else {
            status.cache = None;
        }
        // The app is the first client of the gateway and of the MCP server.
        if let Some(client_name) = spec.gateway.clients.first().map(|c| &c.name)
            && let Some(key) = gw.keys.get(client_name)
        {
            conn.insert("OPENAI_BASE_URL".into(), gateway::endpoint(&name, &ns));
            conn.insert("OPENAI_API_KEY".into(), key.clone());
        }
        if spec.gateway.enabled && !gw.part.reason.eq("DependencyMissing") {
            status.gateway = Some(GatewayStatus {
                endpoint: gateway::endpoint(&name, &ns),
                external_endpoint: gw.external_endpoint.clone(),
                keys_secret: gateway::keys_secret(&name),
                models: gw.models.clone(),
            });
        } else {
            status.gateway = None;
        }
        if let Some((client_name, key)) = spec.mcp.clients.first().and_then(|c| mcp.keys.get(&c.name).map(|k| (&c.name, k))) {
            conn.insert("MCP_URL".into(), mcp::endpoint(&name, &ns));
            conn.insert("MCP_CLIENT".into(), client_name.clone());
            conn.insert("MCP_API_KEY".into(), key.clone());
            status.mcp = Some(McpStatus { endpoint: mcp::endpoint(&name, &ns), keys_secret: mcp::keys_secret(&name), tools: mcp.tools.clone() });
        } else {
            status.mcp = None;
        }
        let connection = format!("{name}-connection");
        ap.apply_secret(&connection, conn).await?;
        status.connection_secret = Some(connection);
        status.models = models.statuses.clone();

        ap.gc(&crds).await?;

        // ---- conditions
        let parts = [("DatabaseReady", &db), ("CacheReady", &cache.part), ("ModelsReady", &models.part),
            ("GatewayReady", &gw.part), ("McpReady", &mcp.part)];
        for (t, p) in &parts {
            set_condition(&mut status.conditions, t, p.ready, p.reason, &p.message, generation);
        }
        let waiting: Vec<String> = parts
            .iter()
            .filter(|(_, p)| !p.ready)
            .map(|(t, p)| format!("{}: {}", t.trim_end_matches("Ready").to_lowercase(), p.message))
            .collect();
        let ready = waiting.is_empty();
        let message = if ready {
            let on: Vec<&str> = parts.iter().filter(|(_, p)| !p.disabled).map(|(t, _)| t.trim_end_matches("Ready")).collect();
            format!("stack ready ({}); the app reads Secret {name}-connection", on.join(", ").to_lowercase())
        } else {
            waiting.join("; ")
        };
        let reason = if ready {
            "Available"
        } else if parts.iter().any(|(_, p)| p.reason == "DependencyMissing" || p.reason == "Invalid") {
            "Blocked"
        } else {
            "Creating"
        };
        set_condition(&mut status.conditions, "Ready", ready, reason, &message, generation);
        patch_status_namespaced::<AIStack, _>(client, &ns, &name, status, FIELD_MANAGER).await?;

        Ok(Action::requeue(if ready { Duration::from_secs(300) } else { Duration::from_secs(20) }))
    }

    fn error_policy(&self, cr: Arc<AIStack>, err: &Error, _ctx: Arc<Context<Shared>>) -> Action {
        warn!(stack = %cr.name_any(), namespace = ?cr.namespace(), error = %err, "reconcile failed");
        Action::requeue(Duration::from_secs(15))
    }

    fn error_label(&self, err: &Error) -> &'static str {
        err.metric_label()
    }
}

fn dns_label(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 63
        && s.bytes().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
        && !s.starts_with('-')
        && !s.ends_with('-')
}

/// What the API server's schema can't check.
fn validate(cr: &AIStack) -> std::result::Result<(), String> {
    let name = cr.name_any();
    // The longest child name: <name>-<model>-kserve-workload-svc, <name>-gateway-model-xxxxxxxx-apikey.
    if name.len() > 30 {
        return Err(format!("name {name} is longer than 30 characters: the names of its objects wouldn't fit"));
    }
    let spec = &cr.spec;
    let mut names = BTreeSet::new();
    for m in &spec.models {
        if !dns_label(&m.name) || m.name.len() > 20 {
            return Err(format!("model {}: names of self-hosted models are DNS labels of at most 20 characters", m.name));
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
    fn defaults_are_a_full_stack() {
        let s = stack("bot", json!({}));
        assert!(s.spec.database.enabled && s.spec.cache.enabled && s.spec.gateway.enabled && s.spec.mcp.enabled);
        assert_eq!(s.spec.gateway.clients[0].name, "apps");
        assert_eq!(s.spec.mcp.clients[0].name, "agents");
        assert_eq!(s.spec.database.instances, 2);
    }
}
