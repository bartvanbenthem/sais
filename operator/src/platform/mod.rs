//! The AIPlatform controller: the operators the stacks build on.
//!
//! For each dependency, in catalog order:
//!
//! 1. Resolve its mode. Auto becomes External when the dependency's CRDs are
//!    there and SAIS's Helm release isn't (someone else runs it), Managed
//!    otherwise.
//! 2. Managed: wait for what it requires, then `helm upgrade --install` each
//!    of its releases whose chart, version or values changed since the last
//!    install (status.dependencies[].releases[].appliedHash).
//!    External: check its CRDs, and its configuration where SAIS depends on
//!    it (Envoy Gateway's extension manager for Agent Router).
//! 3. Once ready, whoever runs it: the platform-wide objects that go with it
//!    (the PostgreSQL image catalog, the GatewayClass, the CA issuer).
//!
//! One AIPlatform runs the platform: the oldest. Others report that and do nothing.

pub mod catalog;
pub mod helm;

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::Duration;

use k8s_openapi::api::apps::v1::{Deployment, StatefulSet};
use k8s_openapi::api::core::v1::{ConfigMap, Service};
use k8s_openapi::apimachinery::pkg::apis::meta::v1::ObjectMeta;
use kube::api::{ListParams, Patch, PatchParams};
use kube::{Api, ResourceExt};
use serde_json::json;
use tracing::{info, warn};

use koprs::controller::{Action, Context, Reconciler};
use koprs::finalizers::{add_finalizer, remove_finalizer};
use koprs::is_being_deleted;
use koprs::resources::{delete_resource, ensure_namespace, ensure_resource, get_resource, list_resources_scoped};
use koprs::scope::{AllNamespaces, Cluster, Namespaced};
use koprs::status::patch_status_cluster;

use crate::Shared;
use crate::api::{AIPlatform, DependencyMode, DependencySpec, DependencyStatus, ReleaseStatus};
use crate::error::{Error, Result};
use crate::external::{Certificate, ClusterImageCatalog, ClusterIssuer, External, GatewayClass};
use crate::util::{Crds, set_condition, sha256_hex};
use catalog::{CATALOG, DepId, Dependency, Environment, INFERENCE_POOL_CRD, Planned};

pub const FIELD_MANAGER: &str = "sais-operator";
const FINALIZER: &str = "sais.cndev.nl/platform";
/// The Valkey that counts Envoy Gateway's global rate limits.
pub const RATELIMIT_STORE: &str = "sais-ratelimit";

const RATELIMIT_YAML: &str = include_str!("../../assets/ratelimit-store.yaml");
const IMAGE_CATALOG_YAML: &str = include_str!("../../assets/catalog-standard-trixie.yaml");

pub struct PlatformReconciler;

impl Reconciler<AIPlatform, Shared> for PlatformReconciler {
    type Error = Error;

    async fn reconcile(&self, cr: Arc<AIPlatform>, ctx: Arc<Context<Shared>>) -> Result<Action> {
        let client = ctx.client.clone();
        let name = cr.name_any();

        if is_being_deleted(&*cr) {
            if cr.spec.uninstall_on_delete && in_charge(&ctx, &cr).await? {
                uninstall(&ctx, &cr).await?;
            }
            remove_finalizer::<AIPlatform, _>(client, Cluster, &*cr, FINALIZER).await?;
            return Ok(Action::await_change());
        }
        if !cr.finalizers().iter().any(|f| f == FINALIZER) {
            add_finalizer::<AIPlatform, _>(client.clone(), Cluster, &*cr, FINALIZER).await?;
        }

        let generation = cr.metadata.generation;
        let mut status = cr.status.clone().unwrap_or_default();
        status.observed_generation = generation;

        if !in_charge(&ctx, &cr).await? {
            set_condition(&mut status.conditions, "Ready", false, "NotInCharge",
                "another, older AIPlatform runs the platform; delete this one", generation);
            patch_status_cluster::<AIPlatform, _>(client, &name, status, FIELD_MANAGER).await?;
            return Ok(Action::await_change());
        }

        let mut run = Run { ctx: &ctx, cr: &cr, crds: Crds::load(&client).await?, ready: HashMap::new() };
        let previous: HashMap<String, DependencyStatus> =
            status.dependencies.iter().map(|d| (d.name.clone(), d.clone())).collect();

        let mut out = Vec::new();
        for dep in CATALOG {
            let st = run.dependency(dep, previous.get(dep.key)).await;
            run.ready.insert(dep.id, st.phase == "Ready");
            // Show progress while the next releases install.
            out.push(st);
            let mut progress = status.clone();
            progress.dependencies = out.iter().cloned().chain(
                CATALOG.iter().skip(out.len()).filter_map(|d| previous.get(d.key).cloned())).collect();
            if progress.dependencies != status.dependencies {
                patch_status_cluster::<AIPlatform, _>(client.clone(), &name, &progress, FIELD_MANAGER).await?;
                status = progress;
            }
        }

        let not_ready: Vec<String> = out
            .iter()
            .filter(|d| d.phase != "Ready" && d.phase != "Disabled")
            .map(|d| format!("{} ({}: {})", d.name, d.phase, d.message))
            .collect();
        let ready = not_ready.is_empty();
        let message = if ready {
            let managed = out.iter().filter(|d| d.resolved == DependencyMode::Managed).count();
            let external = out.iter().filter(|d| d.resolved == DependencyMode::External).count();
            format!("platform ready: {managed} operator(s) managed by SAIS, {external} external")
        } else {
            format!("waiting for {}", not_ready.join("; "))
        };
        set_condition(&mut status.conditions, "Ready", ready, if ready { "Available" } else { "Installing" }, &message, generation);
        status.dependencies = out;
        patch_status_cluster::<AIPlatform, _>(client, &name, status, FIELD_MANAGER).await?;

        Ok(Action::requeue(if ready { Duration::from_secs(600) } else { Duration::from_secs(30) }))
    }

    fn error_policy(&self, cr: Arc<AIPlatform>, err: &Error, _ctx: Arc<Context<Shared>>) -> Action {
        warn!(platform = %cr.name_any(), error = %err, "reconcile failed");
        Action::requeue(Duration::from_secs(30))
    }

    fn error_label(&self, err: &Error) -> &'static str {
        err.metric_label()
    }
}

/// The oldest AIPlatform (by creation, then name) runs the platform.
async fn in_charge(ctx: &Context<Shared>, cr: &AIPlatform) -> Result<bool> {
    let all = list_resources_scoped::<AIPlatform, _>(ctx.client.clone(), Cluster, ListParams::default()).await?;
    let oldest = all
        .items
        .iter()
        .filter(|p| !is_being_deleted(*p) || p.name_any() == cr.name_any())
        .min_by_key(|p| (p.creation_timestamp().map(|t| t.0), p.name_any()));
    Ok(oldest.is_none_or(|p| p.name_any() == cr.name_any()))
}

/// The AIPlatform that runs the platform, if any: what the stacks read their
/// GatewayClass and issuer from.
pub async fn active(client: &kube::Client) -> Result<Option<AIPlatform>> {
    let all = list_resources_scoped::<AIPlatform, _>(client.clone(), Cluster, ListParams::default()).await?;
    Ok(all.items.into_iter().min_by_key(|p| (p.creation_timestamp().map(|t| t.0), p.name_any())))
}

struct Run<'a> {
    ctx: &'a Context<Shared>,
    cr: &'a AIPlatform,
    crds: Crds,
    ready: HashMap<DepId, bool>,
}

impl Run<'_> {
    async fn dependency(&mut self, dep: &Dependency, previous: Option<&DependencyStatus>) -> DependencyStatus {
        let spec = self.cr.spec.dependencies.spec(dep.id).clone();
        let ns = catalog::namespace(dep, &spec);
        let mut st = DependencyStatus {
            name: dep.key.to_string(),
            mode: spec.mode,
            resolved: spec.mode,
            phase: String::new(),
            message: String::new(),
            namespace: Some(ns.clone()),
            releases: previous.map(|p| p.releases.clone()).unwrap_or_default(),
            warnings: vec![],
        };
        if spec.mode == DependencyMode::Disabled {
            st.phase = "Disabled".into();
            st.message = "not used: AIStack features that need it are unavailable".into();
            st.releases.clear();
            return st;
        }
        let result = self.reconcile_dependency(dep, &spec, &ns, &mut st).await;
        if let Err(e) = result {
            warn!(dependency = dep.key, error = %e, "dependency failed");
            st.phase = "Failed".into();
            st.message = e.to_string();
        }
        st
    }

    async fn reconcile_dependency(&mut self, dep: &Dependency, spec: &DependencySpec, ns: &str, st: &mut DependencyStatus) -> Result<()> {
        let helm = &self.ctx.data.helm;
        let main = dep.releases.iter().find(|r| r.main).expect("a main release");

        st.resolved = match spec.mode {
            DependencyMode::Auto if self.crds.has_all(dep.crds) => {
                if helm.get(main.name, ns).await?.is_some() { DependencyMode::Managed } else { DependencyMode::External }
            }
            DependencyMode::Auto => DependencyMode::Managed,
            m => m,
        };

        if st.resolved == DependencyMode::External {
            st.releases.clear();
            let missing = self.crds.missing(dep.crds);
            if !missing.is_empty() {
                st.phase = "Missing".into();
                st.message = format!("CRDs not found: {}; install the operator, or set mode Managed or Auto", missing.join(", "));
                return Ok(());
            }
            st.warnings = self.compatibility(dep, ns).await;
            st.message = "provided by the cluster; SAIS doesn't install or upgrade it".into();
        } else {
            let waiting: Vec<&str> = dep
                .requires
                .iter()
                .filter(|r| !self.ready.get(r).copied().unwrap_or(false))
                .map(|r| catalog::get(*r).key)
                .collect();
            if !waiting.is_empty() {
                st.phase = "Waiting".into();
                st.message = format!("waiting for {}", waiting.join(", "));
                return Ok(());
            }
            self.pre_install(dep, ns).await?;
            let env = Environment { crds: &self.crds, deps: &self.cr.spec.dependencies };
            let plan = catalog::plan(dep, spec, &env);
            let mut releases = Vec::new();
            for p in &plan {
                let hash = release_hash(p);
                let listed = helm.get(&p.name, &p.namespace).await?;
                let current = st.releases.iter().any(|r| r.name == p.name && r.applied_hash == hash);
                if !(current && listed.is_some_and(|l| l.status == "deployed")) {
                    helm.upgrade_install(p).await?;
                    // A release can bring CRDs the next one's values look at.
                    self.crds = Crds::load(&self.ctx.client).await?;
                }
                releases.push(ReleaseStatus {
                    name: p.name.clone(),
                    namespace: p.namespace.clone(),
                    chart: p.chart.clone(),
                    version: p.version.clone(),
                    applied_hash: hash,
                });
                st.releases = merge_releases(&st.releases, &releases);
            }
            st.releases = releases;
            self.post_install(dep, ns, st).await?;
            let missing = self.crds.missing(dep.crds);
            if !missing.is_empty() {
                st.phase = "Installing".into();
                st.message = format!("installed, waiting for CRDs {}", missing.join(", "));
                return Ok(());
            }
            st.message = format!("managed by SAIS: {}", plan.iter().map(|p| format!("{} {}", p.chart, p.version)).collect::<Vec<_>>().join(", "));
        }

        self.platform_objects(dep, ns).await?;
        st.phase = "Ready".into();
        Ok(())
    }

    /// Before the releases of a Managed dependency.
    async fn pre_install(&self, dep: &Dependency, ns: &str) -> Result<()> {
        if dep.id != DepId::EnvoyGateway {
            return Ok(());
        }
        // The rate limit counters Envoy Gateway's values point at.
        let client = self.ctx.client.clone();
        ensure_namespace(client.clone(), ns, FIELD_MANAGER).await?;
        for v in yaml_documents(&RATELIMIT_YAML.replace("NAMESPACE", ns))? {
            match v["kind"].as_str() {
                Some("Service") => {
                    let svc: Service = serde_json::from_value(v)?;
                    ensure_resource(client.clone(), Namespaced(ns), &svc, FIELD_MANAGER).await?;
                }
                Some("StatefulSet") => {
                    let sts: StatefulSet = serde_json::from_value(v)?;
                    ensure_resource(client.clone(), Namespaced(ns), &sts, FIELD_MANAGER).await?;
                }
                _ => {}
            }
        }
        Ok(())
    }

    /// After the releases of a Managed dependency.
    async fn post_install(&self, dep: &Dependency, ns: &str, st: &DependencyStatus) -> Result<()> {
        if dep.id != DepId::Kserve {
            return Ok(());
        }
        // KServe's controller mounts its webhook certificate at start: restart
        // it once the certificate is issued, once per install or upgrade.
        let client = self.ctx.client.clone();
        let cert = get_resource::<Certificate, _>(client.clone(), Namespaced(ns), "llmisvc-serving-cert").await?;
        if !cert.is_some_and(|c| crate::util::condition_true(&c.status, "Ready")) {
            return Ok(());
        }
        let marker = st.releases.iter().map(|r| r.applied_hash.as_str()).collect::<Vec<_>>().join(",");
        let marker = sha256_hex(&marker)[..16].to_string();
        let api: Api<Deployment> = Api::namespaced(client, ns);
        let Some(deploy) = api.get_opt("llmisvc-controller-manager").await? else { return Ok(()) };
        let annotations = deploy.spec.and_then(|s| s.template.metadata).and_then(|m| m.annotations).unwrap_or_default();
        if annotations.get("sais.cndev.nl/restarted-for").map(String::as_str) != Some(marker.as_str()) {
            info!(namespace = %ns, "restarting llmisvc-controller-manager for its webhook certificate");
            let patch = json!({"spec": {"template": {"metadata": {"annotations": {"sais.cndev.nl/restarted-for": marker}}}}});
            api.patch("llmisvc-controller-manager", &PatchParams::default(), &Patch::Merge(&patch)).await?;
        }
        Ok(())
    }

    /// The platform-wide objects that go with a ready dependency.
    async fn platform_objects(&self, dep: &Dependency, ns: &str) -> Result<()> {
        let client = self.ctx.client.clone();
        let spec = &self.cr.spec;
        match dep.id {
            DepId::Cnpg => {
                let mut catalog: ClusterImageCatalog = serde_yaml::from_str(IMAGE_CATALOG_YAML).map_err(|e| Error::Invalid(e.to_string()))?;
                catalog.metadata.labels.get_or_insert_with(BTreeMap::new).extend(managed_labels());
                ensure_resource(client, Cluster, &catalog, FIELD_MANAGER).await?;
            }
            DepId::EnvoyGateway => {
                let gc = GatewayClass::new(
                    meta(&spec.gateway_class.name, None),
                    json!({"controllerName": spec.gateway_class.controller_name}),
                );
                ensure_resource(client, Cluster, &gc, FIELD_MANAGER).await?;
            }
            DepId::CertManager if spec.issuer.create => {
                // A private CA: a self-signed issuer signs the CA certificate,
                // whose key the CA issuer signs with.
                let name = &spec.issuer.name;
                let selfsigned = format!("{name}-selfsigned");
                let ca = format!("{name}-ca");
                ensure_resource(client.clone(), Cluster, &ClusterIssuer::new(meta(&selfsigned, None), json!({"selfSigned": {}})), FIELD_MANAGER).await?;
                let cert = Certificate::new(meta(&ca, Some(ns)), json!({
                    "isCA": true, "commonName": ca, "secretName": ca, "duration": "87600h",
                    "privateKey": {"algorithm": "ECDSA", "size": 256},
                    "issuerRef": {"group": "cert-manager.io", "kind": "ClusterIssuer", "name": selfsigned},
                }));
                ensure_resource(client.clone(), Namespaced(ns), &cert, FIELD_MANAGER).await?;
                ensure_resource(client, Cluster, &ClusterIssuer::new(meta(name, None), json!({"ca": {"secretName": ca}})), FIELD_MANAGER).await?;
            }
            _ => {}
        }
        Ok(())
    }

    /// Warnings about an External operator SAIS relies on in a particular way.
    async fn compatibility(&self, dep: &Dependency, ns: &str) -> Vec<String> {
        let mut warnings = Vec::new();
        if dep.id == DepId::EnvoyGateway {
            let cm = get_resource::<ConfigMap, _>(self.ctx.client.clone(), Namespaced(ns), "envoy-gateway-config").await;
            let config = match cm {
                Ok(Some(cm)) => cm.data.unwrap_or_default().into_values().collect::<Vec<_>>().join("\n"),
                Ok(None) => {
                    warnings.push(format!("no ConfigMap envoy-gateway-config in {ns}: can't check Envoy Gateway's configuration (set spec.dependencies.envoyGateway.namespace)"));
                    return warnings;
                }
                Err(e) => {
                    warnings.push(format!("can't read envoy-gateway-config in {ns}: {e}"));
                    return warnings;
                }
            };
            if !config.contains("ai-gateway-controller") {
                warnings.push("Envoy Gateway has no extension manager for Agent Router (its Helm values need Agent Router's, see the README): AIStack gateways won't route models".into());
            }
            if !config.contains("enableBackend: true") {
                warnings.push("Envoy Gateway's extensionApis.enableBackend is off: provider models (Backend) won't work".into());
            }
            if self.crds.has(INFERENCE_POOL_CRD) && !config.contains("InferencePool") {
                warnings.push("Envoy Gateway doesn't route to InferencePools (extensionManager.backendResources): set prefixCacheAware: false on self-hosted models".into());
            }
            if !config.contains("rateLimit") {
                warnings.push("Envoy Gateway has no global rate limit backend: gateway token caps and rate limits aren't enforced".into());
            }
        }
        if dep.id == DepId::Cnpg && !self.crds.has(crate::external::PgDatabase::CRD) {
            warnings.push("CloudNativePG has no Database CRD (older than 1.25?): the vector extension isn't created declaratively".into());
        }
        warnings
    }
}

fn yaml_documents(yaml: &str) -> Result<Vec<serde_json::Value>> {
    serde_yaml::Deserializer::from_str(yaml)
        .map(|doc| serde::Deserialize::deserialize(doc).map_err(|e: serde_yaml::Error| Error::Invalid(e.to_string())))
        .collect()
}

fn merge_releases(old: &[ReleaseStatus], new: &[ReleaseStatus]) -> Vec<ReleaseStatus> {
    let mut out: Vec<ReleaseStatus> = new.to_vec();
    out.extend(old.iter().filter(|o| !new.iter().any(|n| n.name == o.name)).cloned());
    out
}

fn release_hash(p: &Planned) -> String {
    let key = json!([p.chart_ref, p.repo, p.version, p.namespace, p.values]);
    sha256_hex(&key.to_string())[..16].to_string()
}

pub fn managed_labels() -> BTreeMap<String, String> {
    BTreeMap::from([
        ("app.kubernetes.io/managed-by".to_string(), "sais-operator".to_string()),
        ("app.kubernetes.io/part-of".to_string(), "sais".to_string()),
    ])
}

fn meta(name: &str, namespace: Option<&str>) -> ObjectMeta {
    ObjectMeta {
        name: Some(name.to_string()),
        namespace: namespace.map(str::to_string),
        labels: Some(managed_labels()),
        ..Default::default()
    }
}

/// Uninstall what SAIS installed, last first. External operators stay.
async fn uninstall(ctx: &Context<Shared>, cr: &AIPlatform) -> Result<()> {
    let stacks = list_resources_scoped::<crate::api::AIStack, _>(ctx.client.clone(), AllNamespaces, ListParams::default()).await?;
    if !stacks.items.is_empty() {
        return Err(Error::Invalid(format!(
            "uninstallOnDelete: {} AIStack(s) still exist; delete them first", stacks.items.len())));
    }
    let client = ctx.client.clone();
    let spec = &cr.spec;
    delete_resource::<GatewayClass, _>(client.clone(), Cluster, &spec.gateway_class.name).await.ok();
    if spec.issuer.create {
        delete_resource::<ClusterIssuer, _>(client.clone(), Cluster, &spec.issuer.name).await.ok();
        delete_resource::<ClusterIssuer, _>(client.clone(), Cluster, &format!("{}-selfsigned", spec.issuer.name)).await.ok();
    }
    let status = cr.status.clone().unwrap_or_default();
    for dep in status.dependencies.iter().rev().filter(|d| d.resolved == DependencyMode::Managed) {
        for r in dep.releases.iter().rev() {
            ctx.data.helm.uninstall(&r.name, &r.namespace).await?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn assets_parse() {
        let catalog: ClusterImageCatalog = serde_yaml::from_str(IMAGE_CATALOG_YAML).unwrap();
        assert_eq!(catalog.metadata.name.as_deref(), Some(crate::api::default_image_catalog().as_str()));
        let docs = yaml_documents(RATELIMIT_YAML).unwrap();
        assert_eq!(docs.len(), 2);
        let _: Service = serde_json::from_value(docs[0].clone()).unwrap();
        let _: StatefulSet = serde_json::from_value(docs[1].clone()).unwrap();
    }

    #[test]
    fn hash_follows_values() {
        let mut p = Planned {
            name: "eg".into(), namespace: "x".into(), chart_ref: "c".into(), repo: None,
            chart: "c".into(), version: "1".into(), values: json!({"a": 1}),
        };
        let h = release_hash(&p);
        p.values = json!({"a": 2});
        assert_ne!(h, release_hash(&p));
    }
}
