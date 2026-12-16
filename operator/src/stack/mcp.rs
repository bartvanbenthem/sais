//! The stack's MCP server, sais-mcp, `<stack>-mcp`: the stack's database as a
//! knowledge base (search, fetch; add_document, delete_document with ingest)
//! and agent memory (remember, recall, forget), as MCP tools over streamable
//! HTTP at `http://<stack>-mcp.<ns>.svc/mcp`, a key per agent.
//!
//! It reads the database from CloudNativePG's app Secret, and embeds through
//! the stack's gateway as its own client, `sais-mcp`.

use std::collections::BTreeMap;

use k8s_openapi::api::apps::v1::{Deployment, DeploymentSpec};
use k8s_openapi::api::core::v1::{ConfigMap, Service};
use k8s_openapi::api::policy::v1::{PodDisruptionBudget, PodDisruptionBudgetSpec};
use k8s_openapi::apimachinery::pkg::apis::meta::v1::LabelSelector;
use k8s_openapi::apimachinery::pkg::util::intstr::IntOrString;
use serde_json::{Value, json};

use super::apply::{Applier, STACK_LABEL};
use super::{Part, client_keys, database, gateway};
use crate::api::AIStack;
use crate::error::Result;
use crate::external::{External, PodMonitor};
use crate::util::{Crds, sha256_hex};

pub const DEFAULT_IMAGE: &str = "ghcr.io/bartvanbenthem/sais-mcp:v0.1.1";
/// The MCP server's client of the gateway, for embeddings.
pub const GATEWAY_CLIENT: &str = "sais-mcp";
const HTTP_PORT: i32 = 8080;
const METRICS_PORT: i32 = 9090;

pub fn name(stack: &str) -> String {
    format!("{stack}-mcp")
}

pub fn keys_secret(stack: &str) -> String {
    format!("{}-keys", name(stack))
}

pub fn endpoint(stack: &str, ns: &str) -> String {
    format!("http://{}.{ns}.svc/mcp", name(stack))
}

pub struct Mcp {
    pub part: Part,
    pub keys: BTreeMap<String, String>,
    pub tools: Vec<String>,
}

pub struct Inputs {
    /// The sais-mcp image, unless the stack names another.
    pub image: String,
    pub database_ready: bool,
    /// The gateway serves (the embeddings model's requests go there).
    pub gateway_enabled: bool,
}

impl Mcp {
    fn without_server(part: Part) -> Self {
        Mcp { part, keys: BTreeMap::new(), tools: vec![] }
    }
}

pub async fn reconcile(ap: &mut Applier, cr: &AIStack, crds: &Crds, inputs: Inputs) -> Result<Mcp> {
    let spec = &cr.spec.mcp;
    if !spec.enabled {
        return Ok(Mcp::without_server(Part::disabled()));
    }
    if !cr.spec.database.enabled {
        return Ok(Mcp::without_server(Part::failed("the MCP server needs the database (spec.database.enabled)")));
    }
    if spec.embeddings.is_some() && !inputs.gateway_enabled {
        return Ok(Mcp::without_server(Part::failed("embeddings go through the gateway (spec.gateway.enabled)")));
    }
    let name = name(&ap.stack);
    let tools = tools(cr);

    let existing = ap.secret_data(&keys_secret(&ap.stack)).await?;
    let keys = client_keys(&existing, spec.clients.iter().map(|c| c.name.clone()));
    ap.apply_secret(&keys_secret(&ap.stack), keys.clone()).await?;

    let cfg = serde_json::to_string_pretty(&config(cr, &ap.stack, &ap.ns))?;
    ap.apply(ConfigMap {
        metadata: ap.meta(&format!("{name}-config")),
        data: Some(BTreeMap::from([("config.json".to_string(), cfg.clone())])),
        ..Default::default()
    })
    .await?;

    let selector = BTreeMap::from([
        ("app.kubernetes.io/name".to_string(), "sais-mcp".to_string()),
        (STACK_LABEL.to_string(), ap.stack.clone()),
    ]);
    let image = spec.image.clone().unwrap_or(inputs.image);
    let deployment = deployment(cr, ap, &name, &selector, &image, &cfg)?;
    let applied = ap.apply(deployment).await?;
    apply_service(ap, &name, &selector).await?;
    if spec.replicas > 1 {
        apply_disruption_budget(ap, &name, &selector).await?;
    }
    if cr.spec.monitoring.enabled && crds.has(PodMonitor::CRD) {
        ap.apply(PodMonitor::new(ap.meta_with(&name, &cr.spec.monitoring.pod_monitor_labels), pod_monitor(&name, &selector))).await?;
    }

    let ready_replicas = applied.status.and_then(|s| s.ready_replicas).unwrap_or(0);
    let part = if spec.replicas == 0 {
        Part::ready("stopped (no replicas)")
    } else if ready_replicas >= 1 {
        Part::ready(format!("{} tool(s), {ready_replicas}/{} replica(s) ready", tools.len(), spec.replicas))
    } else if !inputs.database_ready {
        Part::waiting("waiting for the database")
    } else {
        Part::waiting("waiting for the server's pods (database and tables)")
    };
    Ok(Mcp { part, keys, tools })
}

async fn apply_service(ap: &mut Applier, name: &str, selector: &BTreeMap<String, String>) -> Result<()> {
    ap.apply(Service {
        metadata: ap.meta(name),
        spec: Some(serde_json::from_value(json!({
            "type": "ClusterIP", "selector": selector,
            "ports": [{"name": "http", "port": 80, "targetPort": "http", "appProtocol": "http"}],
        }))?),
        ..Default::default()
    })
    .await?;
    Ok(())
}

/// Keeps one replica up through voluntary disruptions (node drains).
async fn apply_disruption_budget(ap: &mut Applier, name: &str, selector: &BTreeMap<String, String>) -> Result<()> {
    ap.apply(PodDisruptionBudget {
        metadata: ap.meta(name),
        spec: Some(PodDisruptionBudgetSpec {
            min_available: Some(IntOrString::Int(1)),
            selector: Some(LabelSelector { match_labels: Some(selector.clone()), ..Default::default() }),
            ..Default::default()
        }),
        ..Default::default()
    })
    .await?;
    Ok(())
}

/// The server's own metrics (sais_mcp_*), labelled with its name.
fn pod_monitor(name: &str, selector: &BTreeMap<String, String>) -> Value {
    json!({
        "selector": {"matchLabels": selector},
        "podMetricsEndpoints": [{
            "port": "metrics", "path": "/metrics", "interval": "30s",
            "relabelings": [{"targetLabel": "server", "replacement": name}],
            "metricRelabelings": [{"sourceLabels": ["__name__"], "regex": "sais_mcp_.*", "action": "keep"}],
        }],
    })
}

fn deployment(cr: &AIStack, ap: &Applier, name: &str, selector: &BTreeMap<String, String>, image: &str, cfg: &str) -> Result<Deployment> {
    let spec = &cr.spec.mcp;
    let secret_env = |env: &str, secret: String, key: &str| json!({"name": env, "valueFrom": {"secretKeyRef": {"name": secret, "key": key}}});
    let mut env = vec![secret_env("DATABASE_URL", database::app_secret(&ap.stack), "uri")];
    if spec.embeddings.is_some() {
        env.push(json!({"name": "OPENAI_BASE_URL", "value": gateway::endpoint(&ap.stack, &ap.ns)}));
        env.push(secret_env("OPENAI_API_KEY", gateway::keys_secret(&ap.stack), GATEWAY_CLIENT));
    }
    let probe = |path: &str, period: i32| json!({"httpGet": {"path": path, "port": "http"}, "periodSeconds": period, "timeoutSeconds": 3});
    let mut pod_labels = selector.clone();
    pod_labels.insert("app.kubernetes.io/part-of".into(), "sais".into());
    let template = json!({
        "metadata": {
            "labels": pod_labels,
            // A new config or image rolls the pods.
            "annotations": {"sais.cndev.nl/config-hash": &sha256_hex(&format!("{cfg}{image}"))[..16]},
        },
        "spec": {
            "automountServiceAccountToken": false,
            "securityContext": {"runAsNonRoot": true, "runAsUser": 65532, "runAsGroup": 65532, "fsGroup": 65532,
                "seccompProfile": {"type": "RuntimeDefault"}},
            "topologySpreadConstraints": [{"maxSkew": 1, "topologyKey": "kubernetes.io/hostname",
                "whenUnsatisfiable": "ScheduleAnyway", "labelSelector": {"matchLabels": selector}}],
            "containers": [{
                "name": "server", "image": image,
                "args": ["--config=/etc/sais-mcp/config/config.json", "--keys=/etc/sais-mcp/keys"],
                "ports": [{"name": "http", "containerPort": HTTP_PORT}, {"name": "metrics", "containerPort": METRICS_PORT}],
                "env": env,
                "readinessProbe": probe("/readyz", 10),
                "livenessProbe": probe("/healthz", 20),
                "resources": {"requests": {"cpu": spec.cpu, "memory": spec.memory}, "limits": {"memory": spec.memory}},
                "securityContext": {"allowPrivilegeEscalation": false, "readOnlyRootFilesystem": true, "capabilities": {"drop": ["ALL"]}},
                "volumeMounts": [
                    {"name": "config", "mountPath": "/etc/sais-mcp/config", "readOnly": true},
                    {"name": "keys", "mountPath": "/etc/sais-mcp/keys", "readOnly": true},
                ],
            }],
            "volumes": [
                {"name": "config", "configMap": {"name": format!("{name}-config")}},
                {"name": "keys", "secret": {"secretName": keys_secret(&ap.stack), "defaultMode": 0o440}},
            ],
        },
    });
    Ok(Deployment {
        metadata: ap.meta(name),
        spec: Some(DeploymentSpec {
            replicas: Some(spec.replicas),
            selector: LabelSelector { match_labels: Some(selector.clone()), ..Default::default() },
            template: serde_json::from_value(template)?,
            ..Default::default()
        }),
        ..Default::default()
    })
}

/// The tools the server offers (each client may get a subset).
pub fn tools(cr: &AIStack) -> Vec<String> {
    let spec = &cr.spec.mcp;
    let mut out = Vec::new();
    if spec.retrieval.enabled {
        out.extend(["search", "fetch"].map(String::from));
        if spec.retrieval.ingest {
            out.extend(["add_document", "delete_document"].map(String::from));
        }
    }
    if spec.memory_tools.enabled {
        out.extend(["remember", "recall", "forget"].map(String::from));
    }
    out
}

/// sais-mcp's config.json.
fn config(cr: &AIStack, stack: &str, ns: &str) -> Value {
    let spec = &cr.spec.mcp;
    let r = &spec.retrieval;
    let mode = r.mode.clone().unwrap_or_else(|| if spec.embeddings.is_some() { "hybrid" } else { "text" }.into());
    let mut memory = json!({"enabled": spec.memory_tools.enabled, "table": "mcp.memories", "scope": spec.memory_tools.scope});
    if let Some(d) = spec.memory_tools.retention_days {
        memory["retentionDays"] = json!(d);
    }
    let mut embeddings = json!({});
    if let Some(e) = &spec.embeddings {
        embeddings["model"] = json!(e.model);
        if let Some(d) = e.dimensions {
            embeddings["dimensions"] = json!(d);
        }
    }
    let clients: serde_json::Map<String, Value> =
        spec.clients.iter().map(|c| (c.name.clone(), json!({"tools": c.tools}))).collect();
    json!({
        "server": name(stack), "namespace": ns, "site": "primary",
        "retrieval": {
            "enabled": r.enabled, "mode": mode, "topK": r.top_k, "textSearchConfig": r.text_search_config,
            "ingest": r.ingest, "table": "mcp.documents", "own": true,
        },
        "memory": memory,
        "embeddings": embeddings,
        "clients": clients,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn config_follows_embeddings() {
        let cr = AIStack::new("kb", serde_json::from_value(json!({"mcp": {"retrieval": {"ingest": true}}})).unwrap());
        let c = config(&cr, "kb", "ns");
        assert_eq!(c["retrieval"]["mode"], "text");
        assert_eq!(c["clients"]["agents"]["tools"], json!([]));
        assert_eq!(tools(&cr).len(), 7);
        let cr = AIStack::new("kb", serde_json::from_value(json!({"mcp": {"embeddings": {"model": "e5", "dimensions": 1024}}})).unwrap());
        let c = config(&cr, "kb", "ns");
        assert_eq!(c["retrieval"]["mode"], "hybrid");
        assert_eq!(c["embeddings"]["dimensions"], 1024);
    }
}
