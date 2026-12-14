//! The stack's cache: a ValkeyCluster `<stack>-cache` on the Valkey operator,
//! exact (key/value) or semantic (valkey-search, from the valkey-bundle image,
//! for vector similarity). Its password is generated once and kept in Secret
//! `<stack>-cache`.

use std::collections::BTreeMap;

use serde_json::{Value, json};

use super::Part;
use super::apply::Applier;
use crate::api::{AIStack, CacheMode};
use crate::error::Result;
use crate::external::{External, PodMonitor, ValkeyCluster};
use crate::util::{Crds, cores_ceil, mebibytes, random_key};

pub const IMAGE: &str = "valkey/valkey:9.1.2";
pub const BUNDLE_IMAGE: &str = "valkey/valkey-bundle:9.1.2";
const SEARCH_MODULE: &str = "/usr/lib/valkey/libsearch.so";
pub const PORT: u16 = 6379;

pub fn name(stack: &str) -> String {
    format!("{stack}-cache")
}

/// The Service the Valkey operator puts in front of the cluster.
pub fn host(stack: &str, ns: &str) -> String {
    format!("valkey-{}.{ns}.svc", name(stack))
}

pub struct Cache {
    pub part: Part,
    pub password: Option<String>,
}

pub async fn reconcile(ap: &mut Applier, cr: &AIStack, crds: &Crds) -> Result<Cache> {
    let spec = &cr.spec.cache;
    if !spec.enabled {
        return Ok(Cache { part: Part::disabled(), password: None });
    }
    if !crds.has(ValkeyCluster::CRD) {
        return Ok(Cache { part: Part::missing("the Valkey operator", "valkeyOperator"), password: None });
    }
    let name = name(&ap.stack);
    let host = host(&ap.stack, &ap.ns);

    let existing = ap.secret_data(&name).await?;
    let password = existing.get("password").filter(|p| !p.is_empty()).cloned().unwrap_or_else(|| random_key(32));
    ap.apply_secret(&name, BTreeMap::from([
        ("username".into(), "default".into()),
        ("password".into(), password.clone()),
        ("host".into(), host.clone()),
        ("port".into(), PORT.to_string()),
        ("uri".into(), format!("valkey://default:{password}@{host}:{PORT}")),
    ]))
    .await?;

    let monitoring = cr.spec.monitoring.enabled && crds.has(PodMonitor::CRD);
    let applied = ap.apply(ValkeyCluster::new(ap.meta(&name), cluster_spec(cr, &name, monitoring))).await?;

    if monitoring {
        let relabel = |label: &str, target: &str| json!({"sourceLabels": [format!("__meta_kubernetes_pod_label_{label}")], "targetLabel": target});
        let monitor = json!({
            "selector": {"matchLabels": {"valkey.io/cluster": name}},
            "podMetricsEndpoints": [{"port": "metrics", "relabelings": [
                relabel("valkey_io_cluster", "cluster"),
                relabel("valkey_io_shard_index", "shard"),
                relabel("valkey_io_node_index", "node"),
            ]}],
        });
        ap.apply(PodMonitor::new(ap.meta_with(&name, &cr.spec.monitoring.pod_monitor_labels), monitor)).await?;
    }

    let status = &applied.status;
    let part = match status["state"].as_str() {
        Some("Ready") => Part::ready(format!("{} cache ready", mode_name(spec.mode))),
        state => Part::waiting(
            status["message"].as_str().filter(|m| !m.is_empty()).map(str::to_string)
                .unwrap_or_else(|| format!("Valkey: {}", state.unwrap_or("creating"))),
        ),
    };
    Ok(Cache { part, password: Some(password) })
}

fn mode_name(m: CacheMode) -> &'static str {
    match m {
        CacheMode::Exact => "exact",
        CacheMode::Semantic => "semantic",
    }
}

fn cluster_spec(cr: &AIStack, secret: &str, monitoring: bool) -> Value {
    let spec = &cr.spec.cache;
    let max_memory = mebibytes(&spec.memory).unwrap_or(1024) * spec.max_memory_percent.clamp(10, 95) as i64 / 100;
    let mut s = json!({
        "image": IMAGE,
        "shards": spec.shards,
        "replicas": spec.replicas,
        "resources": {"requests": {"cpu": spec.cpu, "memory": spec.memory}, "limits": {"memory": spec.memory}},
        "config": {"maxmemory": format!("{max_memory}mb"), "maxmemory-policy": spec.eviction_policy},
        "users": [{
            "name": "default",
            "passwordSecret": {"name": secret, "keys": ["password"]},
            "commands": {"allow": ["@all"], "deny": ["@admin"]},
            "keys": {"readWrite": ["*"]},
            "channels": {"patterns": ["*"]},
        }],
        "scheduling": {"node": {"spread": {"shard": {"mode": "Preferred"}}}},
        "exporter": {"enabled": monitoring},
    });
    if spec.mode == CacheMode::Semantic {
        let threads = cores_ceil(&spec.cpu).to_string();
        s["image"] = json!(BUNDLE_IMAGE);
        s["containers"] = json!([{"name": "server", "args": [
            "--loadmodule", SEARCH_MODULE,
            "--search.reader-threads", threads,
            "--search.writer-threads", threads,
        ]}]);
        if monitoring {
            s["exporter"] = json!({"enabled": true, "args": ["--include-modules-metrics"]});
        }
    }
    s
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn semantic_loads_search() {
        let cr = AIStack::new("bot", Default::default());
        let s = cluster_spec(&cr, "bot-cache", true);
        assert_eq!(s["image"], BUNDLE_IMAGE);
        assert_eq!(s["containers"][0]["args"][1], SEARCH_MODULE);
        assert_eq!(s["config"]["maxmemory"], "768mb");
        assert_eq!(s["users"][0]["passwordSecret"]["name"], "bot-cache");
    }

    #[test]
    fn exact_is_plain_valkey() {
        let mut cr = AIStack::new("bot", Default::default());
        cr.spec.cache.mode = CacheMode::Exact;
        let s = cluster_spec(&cr, "bot-cache", false);
        assert_eq!(s["image"], IMAGE);
        assert!(s.get("containers").is_none());
    }
}
