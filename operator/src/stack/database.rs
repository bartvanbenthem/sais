//! The stack's PostgreSQL: a CloudNativePG Cluster `<stack>-db` with the
//! database `app` (owner `app`) and pgvector created in it.
//!
//! CloudNativePG keeps the credentials in Secret `<stack>-db-app` (username,
//! password, host, uri, ...), and serves the primary at `<stack>-db-rw`.

use std::collections::BTreeMap;

use serde_json::{Value, json};

use super::Part;
use super::apply::{Applier, STACK_LABEL};
use crate::api::AIStack;
use crate::error::Result;
use crate::external::{External, PgCluster, PgDatabase, PodMonitor};
use crate::util::{Crds, condition_true, cores_ceil, first_problem, mebibytes};

/// The port PostgreSQL serves on.
pub const PORT: u16 = 5432;
/// The application's database, and its owner role.
pub const APP: &str = "app";

pub fn cluster(stack: &str) -> String {
    format!("{stack}-db")
}

/// CloudNativePG's Secret of the app role.
pub fn app_secret(stack: &str) -> String {
    format!("{stack}-db-app")
}

pub fn host(stack: &str, ns: &str) -> String {
    format!("{}-rw.{ns}.svc", cluster(stack))
}

pub async fn reconcile(ap: &mut Applier, cr: &AIStack, crds: &Crds) -> Result<Part> {
    let spec = &cr.spec.database;
    if !spec.enabled {
        return Ok(Part::disabled());
    }
    if !crds.has_all(&[PgCluster::CRD, PgDatabase::CRD]) {
        return Ok(Part::missing("CloudNativePG", "cnpg"));
    }
    let name = cluster(&ap.stack);
    let applied = ap.apply(PgCluster::new(ap.meta(&name), cluster_spec(cr, &ap.stack))).await?;

    let mut extensions = vec!["vector".to_string()];
    for e in &spec.extensions {
        if !extensions.contains(e) {
            extensions.push(e.clone());
        }
    }
    let db = json!({
        "cluster": {"name": name},
        "name": APP,
        "owner": APP,
        "ensure": "present",
        // Deleting the stack deletes the Cluster, and its data, anyway; the
        // database itself is never dropped from under a running cluster.
        "databaseReclaimPolicy": "retain",
        "extensions": extensions.iter().map(|e| json!({"name": e, "ensure": "present"})).collect::<Vec<_>>(),
    });
    ap.apply(PgDatabase::new(ap.meta(&format!("{name}-app")), db)).await?;

    if cr.spec.monitoring.enabled && crds.has(PodMonitor::CRD) {
        let monitor = json!({
            "selector": {"matchLabels": {"cnpg.io/cluster": name}},
            "podMetricsEndpoints": [{"port": "metrics", "interval": "30s"}],
        });
        ap.apply(PodMonitor::new(ap.meta_with(&name, &cr.spec.monitoring.pod_monitor_labels), monitor)).await?;
    }

    Ok(cluster_part(&applied.status, spec.instances))
}

fn cluster_part(status: &Value, instances: i32) -> Part {
    let ready = status["readyInstances"].as_i64().unwrap_or(0);
    if condition_true(status, "Ready") {
        return Part::ready(format!("PostgreSQL ready, {ready}/{instances} instance(s)"));
    }
    let phase = status["phase"].as_str().unwrap_or("creating");
    Part::waiting(first_problem(status, "Ready").unwrap_or_else(|| format!("PostgreSQL: {phase}")))
}

fn cluster_spec(cr: &AIStack, stack: &str) -> Value {
    let spec = &cr.spec.database;
    let mem = mebibytes(&spec.memory).unwrap_or(2048);
    let mut storage = json!({"size": spec.storage});
    if let Some(class) = &spec.storage_class {
        storage["storageClass"] = json!(class);
    }
    // Tuned to the memory and CPU: a quarter of the memory for shared
    // buffers, and room for building HNSW indexes (maintenance_work_mem,
    // parallel maintenance workers).
    let parameters = BTreeMap::from([
        ("shared_buffers", format!("{}MB", mem / 4)),
        ("effective_cache_size", format!("{}MB", mem * 3 / 4)),
        ("maintenance_work_mem", format!("{}MB", (mem / 8).clamp(64, 2048))),
        ("max_parallel_maintenance_workers", cores_ceil(&spec.cpu).to_string()),
        ("work_mem", format!("{}MB", (mem / 64).clamp(4, 64))),
    ]);
    json!({
        "instances": spec.instances,
        "imageCatalogRef": {
            "apiGroup": "postgresql.cnpg.io", "kind": "ClusterImageCatalog",
            "name": spec.image_catalog, "major": spec.postgres_version,
        },
        "enableSuperuserAccess": false,
        "primaryUpdateStrategy": "unsupervised",
        "primaryUpdateMethod": "switchover",
        "inheritedMetadata": {"labels": {STACK_LABEL: stack}},
        "storage": storage,
        "resources": {
            "requests": {"cpu": spec.cpu, "memory": spec.memory},
            "limits": {"memory": spec.memory},
        },
        "affinity": {
            "enablePodAntiAffinity": true, "podAntiAffinityType": "preferred",
            "topologyKey": "kubernetes.io/hostname",
        },
        "postgresql": {"parameters": parameters},
        "bootstrap": {"initdb": {"database": APP, "owner": APP}},
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tuned_to_memory() {
        let mut cr = AIStack::new("kb", Default::default());
        cr.spec.database.memory = "4Gi".into();
        cr.spec.database.cpu = "2".into();
        let s = cluster_spec(&cr, "kb");
        assert_eq!(s["postgresql"]["parameters"]["shared_buffers"], "1024MB");
        assert_eq!(s["postgresql"]["parameters"]["max_parallel_maintenance_workers"], "2");
        assert_eq!(s["imageCatalogRef"]["major"], 18);
        assert!(s["storage"].get("storageClass").is_none());
    }

    #[test]
    fn readiness() {
        assert!(!cluster_part(&json!({"phase": "Setting up primary"}), 2).ready);
        assert!(cluster_part(&json!({"conditions": [{"type": "Ready", "status": "True"}], "readyInstances": 2}), 2).ready);
    }
}
