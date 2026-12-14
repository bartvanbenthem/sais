//! Applies a stack's objects with koprs (server-side apply, owned by the
//! AIStack, labelled with it), remembers what it applied, and garbage-collects
//! the stack's objects it no longer wants.

use std::collections::{BTreeMap, HashMap, HashSet};

use k8s_openapi::ByteString;
use k8s_openapi::api::apps::v1::Deployment;
use k8s_openapi::api::core::v1::{ConfigMap, Secret, Service, ServiceAccount};
use k8s_openapi::api::policy::v1::PodDisruptionBudget;
use k8s_openapi::apimachinery::pkg::apis::meta::v1::{ObjectMeta, OwnerReference};
use kube::{Client, Resource, ResourceExt};

use koprs::gc::gc_resources;
use koprs::owners::controller_ref;
use koprs::resources::{ensure_resource, get_resource};
use koprs::scope::Namespaced;
use koprs::traits::NamespacedResource;

use crate::api::AIStack;
use crate::error::Result;
use crate::external::*;
use crate::platform::FIELD_MANAGER;
use crate::util::Crds;

/// The label that ties an object to its stack.
pub const STACK_LABEL: &str = "sais.cndev.nl/stack";

pub struct Applier {
    pub client: Client,
    pub ns: String,
    pub stack: String,
    owner: OwnerReference,
    kept: HashMap<String, HashSet<String>>,
}

impl Applier {
    pub fn new(client: Client, cr: &AIStack) -> Result<Self> {
        Ok(Self {
            client,
            ns: cr.namespace().unwrap_or_default(),
            stack: cr.name_any(),
            owner: controller_ref(cr)?,
            kept: HashMap::new(),
        })
    }

    pub fn labels(&self) -> BTreeMap<String, String> {
        BTreeMap::from([
            ("app.kubernetes.io/managed-by".into(), "sais-operator".into()),
            ("app.kubernetes.io/part-of".into(), "sais".into()),
            (STACK_LABEL.into(), self.stack.clone()),
        ])
    }

    /// Metadata of a stack object: in its namespace, labelled, owned.
    pub fn meta(&self, name: &str) -> ObjectMeta {
        self.meta_with(name, &BTreeMap::new())
    }

    pub fn meta_with(&self, name: &str, extra: &BTreeMap<String, String>) -> ObjectMeta {
        let mut labels = self.labels();
        labels.extend(extra.clone());
        ObjectMeta {
            name: Some(name.to_string()),
            namespace: Some(self.ns.clone()),
            labels: Some(labels),
            owner_references: Some(vec![self.owner.clone()]),
            ..Default::default()
        }
    }

    /// Server-side apply `obj`, and keep it from garbage collection.
    pub async fn apply<K>(&mut self, obj: K) -> Result<K>
    where
        K: NamespacedResource,
    {
        self.kept.entry(kind_key::<K>()).or_default().insert(obj.name_any());
        let out = ensure_resource(self.client.clone(), Namespaced(&self.ns), &obj, FIELD_MANAGER).await?;
        Ok(out.into_resource())
    }

    /// A Secret of the stack with `data`.
    pub async fn apply_secret(&mut self, name: &str, data: BTreeMap<String, String>) -> Result<Secret> {
        let secret = Secret {
            metadata: self.meta(name),
            type_: Some("Opaque".into()),
            data: Some(data.into_iter().map(|(k, v)| (k, ByteString(v.into_bytes()))).collect()),
            ..Default::default()
        };
        self.apply(secret).await
    }

    /// The decoded data of a Secret in the stack's namespace (empty if there's none).
    pub async fn secret_data(&self, name: &str) -> Result<BTreeMap<String, String>> {
        let secret = get_resource::<Secret, _>(self.client.clone(), Namespaced(&self.ns), name).await?;
        Ok(secret
            .and_then(|s| s.data)
            .unwrap_or_default()
            .into_iter()
            .filter_map(|(k, v)| String::from_utf8(v.0).ok().map(|v| (k, v)))
            .collect())
    }

    /// Delete the stack's objects it didn't apply this time, kind by kind
    /// (third-party kinds only when their CRD is installed).
    pub async fn gc(&self, crds: &Crds) -> Result<()> {
        self.gc_kind::<Secret>().await?;
        self.gc_kind::<ConfigMap>().await?;
        self.gc_kind::<Service>().await?;
        self.gc_kind::<ServiceAccount>().await?;
        self.gc_kind::<Deployment>().await?;
        self.gc_kind::<PodDisruptionBudget>().await?;
        self.gc_external::<PgCluster>(crds).await?;
        self.gc_external::<PgDatabase>(crds).await?;
        self.gc_external::<ValkeyCluster>(crds).await?;
        self.gc_external::<LLMInferenceService>(crds).await?;
        self.gc_external::<Gateway>(crds).await?;
        self.gc_external::<BackendTLSPolicy>(crds).await?;
        self.gc_external::<EnvoyProxy>(crds).await?;
        self.gc_external::<ClientTrafficPolicy>(crds).await?;
        self.gc_external::<BackendTrafficPolicy>(crds).await?;
        self.gc_external::<SecurityPolicy>(crds).await?;
        self.gc_external::<EgBackend>(crds).await?;
        self.gc_external::<AIGatewayRoute>(crds).await?;
        self.gc_external::<AIServiceBackend>(crds).await?;
        self.gc_external::<BackendSecurityPolicy>(crds).await?;
        self.gc_external::<Certificate>(crds).await?;
        self.gc_external::<PodMonitor>(crds).await?;
        Ok(())
    }

    /// gc_kind for a third-party kind, when its CRD is installed.
    async fn gc_external<K: NamespacedResource + External>(&self, crds: &Crds) -> Result<()> {
        if crds.has(K::CRD) {
            self.gc_kind::<K>().await?;
        }
        Ok(())
    }

    async fn gc_kind<K: NamespacedResource>(&self) -> Result<()> {
        let keep = self.kept.get(&kind_key::<K>()).cloned().unwrap_or_default();
        let selector = format!("app.kubernetes.io/managed-by=sais-operator,{STACK_LABEL}={}", self.stack);
        gc_resources::<K, _>(self.client.clone(), Namespaced(&self.ns), &selector, |o| keep.contains(&o.name_any())).await?;
        Ok(())
    }
}

fn kind_key<K: Resource<DynamicType = ()>>() -> String {
    format!("{}/{}", K::api_version(&()), K::kind(&()))
}
