//! The kinds of the operators SAIS builds on, as typed resources.
//!
//! koprs works on types with a static `Resource` (`DynamicType = ()`), so each
//! third-party kind gets a thin type here: its metadata, its spec as JSON, and
//! its status (read only) as JSON. That keeps SAIS independent of those
//! operators' crates, while `ensure_resource`, `gc_resources` and the owner
//! references of koprs work on them as on any other kind.

use std::borrow::Cow;

use k8s_openapi::apimachinery::pkg::apis::meta::v1::ObjectMeta;
use kube::core::{ClusterResourceScope, NamespaceResourceScope};
use serde::{Deserialize, Serialize};
use serde_json::Value;

/// A third-party kind: the CRD that must be installed before SAIS uses it.
pub trait External {
    /// `<plural>.<group>`, the CustomResourceDefinition's name.
    const CRD: &'static str;
}

macro_rules! external_kind {
    ($(#[$doc:meta])* $ty:ident, $group:literal, $version:literal, $kind:literal, $plural:literal, $scope:ty) => {
        $(#[$doc])*
        #[allow(dead_code)] // not every kind's status or constructor is used
        #[derive(Clone, Debug, Serialize, Deserialize)]
        pub struct $ty {
            #[serde(rename = "apiVersion")]
            pub api_version: String,
            pub kind: String,
            #[serde(default)]
            pub metadata: ObjectMeta,
            #[serde(default, skip_serializing_if = "Value::is_null")]
            pub spec: Value,
            /// As the operator reports it; never written.
            #[serde(default, skip_serializing)]
            pub status: Value,
        }

        #[allow(dead_code)]
        impl $ty {
            pub fn new(metadata: ObjectMeta, spec: Value) -> Self {
                Self {
                    api_version: concat!($group, "/", $version).to_string(),
                    kind: $kind.to_string(),
                    metadata,
                    spec,
                    status: Value::Null,
                }
            }
        }

        impl kube::Resource for $ty {
            type DynamicType = ();
            type Scope = $scope;
            fn kind(_: &()) -> Cow<'_, str> {
                $kind.into()
            }
            fn group(_: &()) -> Cow<'_, str> {
                $group.into()
            }
            fn version(_: &()) -> Cow<'_, str> {
                $version.into()
            }
            fn plural(_: &()) -> Cow<'_, str> {
                $plural.into()
            }
            fn meta(&self) -> &ObjectMeta {
                &self.metadata
            }
            fn meta_mut(&mut self) -> &mut ObjectMeta {
                &mut self.metadata
            }
        }

        impl External for $ty {
            const CRD: &'static str = concat!($plural, ".", $group);
        }
    };
}

// CloudNativePG
external_kind!(PgCluster, "postgresql.cnpg.io", "v1", "Cluster", "clusters", NamespaceResourceScope);
external_kind!(PgDatabase, "postgresql.cnpg.io", "v1", "Database", "databases", NamespaceResourceScope);
external_kind!(
    ClusterImageCatalog,
    "postgresql.cnpg.io",
    "v1",
    "ClusterImageCatalog",
    "clusterimagecatalogs",
    ClusterResourceScope
);

// Valkey operator
external_kind!(ValkeyCluster, "valkey.io", "v1alpha1", "ValkeyCluster", "valkeyclusters", NamespaceResourceScope);

// KServe
external_kind!(
    LLMInferenceService,
    "serving.kserve.io",
    "v1alpha2",
    "LLMInferenceService",
    "llminferenceservices",
    NamespaceResourceScope
);

// Gateway API (Envoy Gateway brings the CRDs)
external_kind!(GatewayClass, "gateway.networking.k8s.io", "v1", "GatewayClass", "gatewayclasses", ClusterResourceScope);
external_kind!(Gateway, "gateway.networking.k8s.io", "v1", "Gateway", "gateways", NamespaceResourceScope);
external_kind!(
    BackendTLSPolicy,
    "gateway.networking.k8s.io",
    "v1",
    "BackendTLSPolicy",
    "backendtlspolicies",
    NamespaceResourceScope
);

// Envoy Gateway
external_kind!(EnvoyProxy, "gateway.envoyproxy.io", "v1alpha1", "EnvoyProxy", "envoyproxies", NamespaceResourceScope);
external_kind!(
    ClientTrafficPolicy,
    "gateway.envoyproxy.io",
    "v1alpha1",
    "ClientTrafficPolicy",
    "clienttrafficpolicies",
    NamespaceResourceScope
);
external_kind!(
    BackendTrafficPolicy,
    "gateway.envoyproxy.io",
    "v1alpha1",
    "BackendTrafficPolicy",
    "backendtrafficpolicies",
    NamespaceResourceScope
);
external_kind!(
    SecurityPolicy,
    "gateway.envoyproxy.io",
    "v1alpha1",
    "SecurityPolicy",
    "securitypolicies",
    NamespaceResourceScope
);
external_kind!(EgBackend, "gateway.envoyproxy.io", "v1alpha1", "Backend", "backends", NamespaceResourceScope);

// Agent Router
external_kind!(
    AIGatewayRoute,
    "aigateway.envoyproxy.io",
    "v1beta1",
    "AIGatewayRoute",
    "aigatewayroutes",
    NamespaceResourceScope
);
external_kind!(
    AIServiceBackend,
    "aigateway.envoyproxy.io",
    "v1beta1",
    "AIServiceBackend",
    "aiservicebackends",
    NamespaceResourceScope
);
external_kind!(
    BackendSecurityPolicy,
    "aigateway.envoyproxy.io",
    "v1beta1",
    "BackendSecurityPolicy",
    "backendsecuritypolicies",
    NamespaceResourceScope
);

// cert-manager
external_kind!(Certificate, "cert-manager.io", "v1", "Certificate", "certificates", NamespaceResourceScope);
external_kind!(ClusterIssuer, "cert-manager.io", "v1", "ClusterIssuer", "clusterissuers", ClusterResourceScope);

// Prometheus Operator
external_kind!(PodMonitor, "monitoring.coreos.com", "v1", "PodMonitor", "podmonitors", NamespaceResourceScope);

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn serializes_as_a_manifest_without_status() {
        let mut g = Gateway::new(ObjectMeta { name: Some("g".into()), ..Default::default() }, json!({"a": 1}));
        g.status = json!({"x": 1});
        let v = serde_json::to_value(&g).unwrap();
        assert_eq!(v["apiVersion"], "gateway.networking.k8s.io/v1");
        assert_eq!(v["kind"], "Gateway");
        assert!(v.get("status").is_none());
        assert_eq!(Gateway::CRD, "gateways.gateway.networking.k8s.io");
    }

    #[test]
    fn reads_status() {
        let g: ValkeyCluster = serde_json::from_value(json!({
            "apiVersion": "valkey.io/v1alpha1", "kind": "ValkeyCluster",
            "metadata": {"name": "c"}, "spec": {}, "status": {"state": "Ready"}
        }))
        .unwrap();
        assert_eq!(g.status["state"], "Ready");
    }
}
