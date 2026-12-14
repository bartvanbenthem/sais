//! The operators SAIS builds on: their charts, tested versions, default
//! values, the CRDs that show they're installed, and the order to install them.
//!
//! Release names and namespaces are those of the BASIS install guide, so a
//! cluster set up that way is adopted (Auto finds SAIS's release names there
//! and manages them from then on).

use serde_json::{Value, json};

use crate::api::{DependencySpec, Dependencies};
use crate::external::{
    AIGatewayRoute, AIServiceBackend, BackendSecurityPolicy, BackendTLSPolicy, BackendTrafficPolicy, Certificate,
    ClientTrafficPolicy, ClusterImageCatalog, ClusterIssuer, EgBackend, EnvoyProxy, External, Gateway,
    GatewayClass, LLMInferenceService, PgCluster, PgDatabase, PodMonitor, SecurityPolicy, ValkeyCluster,
};
use crate::util::{Crds, merge};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum DepId {
    CertManager,
    PrometheusOperator,
    Cnpg,
    ValkeyOperator,
    EnvoyGateway,
    AgentRouter,
    Kserve,
}

#[derive(Clone, Copy, Debug)]
pub enum Repo {
    /// A classic Helm repository: `--repo <url>`.
    Https(&'static str),
    /// An OCI registry path; the chart is `<prefix>/<chart>`.
    Oci(&'static str),
}

#[derive(Clone, Copy, Debug)]
pub struct Release {
    pub name: &'static str,
    pub chart: &'static str,
    pub repo: Repo,
    pub version: &'static str,
    /// Gets the user's `values` (one release per dependency).
    pub main: bool,
}

#[derive(Debug)]
pub struct Dependency {
    pub id: DepId,
    /// The key under spec.dependencies.
    pub key: &'static str,
    pub namespace: &'static str,
    /// Present when the operator is installed (whoever installed it).
    pub crds: &'static [&'static str],
    /// Installed (Managed) only once these are ready.
    pub requires: &'static [DepId],
    /// Installed in this order.
    pub releases: &'static [Release],
}

const PROMETHEUS_RULES: &str = "prometheusrules.monitoring.coreos.com";
pub const INFERENCE_POOL_CRD: &str = "inferencepools.inference.networking.k8s.io";

/// Install order: a dependency comes after what it requires.
pub static CATALOG: &[Dependency] = &[
    Dependency {
        id: DepId::CertManager,
        key: "certManager",
        namespace: "cert-manager",
        crds: &[Certificate::CRD, ClusterIssuer::CRD],
        requires: &[],
        releases: &[Release {
            name: "cert-manager",
            chart: "cert-manager",
            repo: Repo::Https("https://charts.jetstack.io"),
            version: "v1.21.2",
            main: true,
        }],
    },
    Dependency {
        id: DepId::PrometheusOperator,
        key: "prometheusOperator",
        namespace: "prometheus-operator-system",
        crds: &[PodMonitor::CRD, PROMETHEUS_RULES],
        requires: &[],
        releases: &[Release {
            name: "prometheus-operator",
            chart: "kube-prometheus-stack",
            repo: Repo::Https("https://prometheus-community.github.io/helm-charts"),
            version: "89.2.0",
            main: true,
        }],
    },
    Dependency {
        id: DepId::Cnpg,
        key: "cnpg",
        namespace: "cnpg-system",
        crds: &[PgCluster::CRD, PgDatabase::CRD, ClusterImageCatalog::CRD],
        requires: &[],
        releases: &[Release {
            name: "cnpg",
            chart: "cloudnative-pg",
            repo: Repo::Https("https://cloudnative-pg.github.io/charts"),
            version: "0.29.1",
            main: true,
        }],
    },
    Dependency {
        id: DepId::ValkeyOperator,
        key: "valkeyOperator",
        namespace: "valkey-operator-system",
        crds: &[ValkeyCluster::CRD],
        requires: &[],
        releases: &[Release {
            name: "valkey-operator",
            chart: "valkey-operator",
            repo: Repo::Https("https://valkey.io/valkey-helm"),
            version: "0.7.0",
            main: true,
        }],
    },
    Dependency {
        id: DepId::EnvoyGateway,
        key: "envoyGateway",
        namespace: "envoy-gateway-system",
        crds: &[
            GatewayClass::CRD,
            Gateway::CRD,
            BackendTLSPolicy::CRD,
            EnvoyProxy::CRD,
            ClientTrafficPolicy::CRD,
            BackendTrafficPolicy::CRD,
            SecurityPolicy::CRD,
            EgBackend::CRD,
        ],
        requires: &[],
        releases: &[Release {
            name: "eg",
            chart: "gateway-helm",
            repo: Repo::Oci("oci://docker.io/envoyproxy"),
            version: "v1.9.2",
            main: true,
        }],
    },
    Dependency {
        id: DepId::AgentRouter,
        key: "agentRouter",
        namespace: "envoy-ai-gateway-system",
        crds: &[AIGatewayRoute::CRD, AIServiceBackend::CRD, BackendSecurityPolicy::CRD],
        requires: &[DepId::EnvoyGateway],
        releases: &[
            Release {
                name: "aieg-crd",
                chart: "ai-gateway-crds-helm",
                repo: Repo::Oci("oci://docker.io/envoyproxy"),
                version: "v1.2.0",
                main: false,
            },
            Release {
                name: "aieg",
                chart: "ai-gateway-helm",
                repo: Repo::Oci("oci://docker.io/envoyproxy"),
                version: "v1.2.0",
                main: true,
            },
        ],
    },
    Dependency {
        id: DepId::Kserve,
        key: "kserve",
        namespace: "kserve",
        crds: &[LLMInferenceService::CRD, INFERENCE_POOL_CRD],
        // cert-manager: the controller's webhook certificate. Envoy Gateway:
        // the Gateway API CRDs the controller watches.
        requires: &[DepId::CertManager, DepId::EnvoyGateway],
        releases: &[
            Release {
                name: "kserve-llmisvc-crd",
                chart: "kserve-llmisvc-crd",
                repo: Repo::Oci("oci://ghcr.io/kserve/charts"),
                version: "v0.21.0",
                main: false,
            },
            Release {
                name: "kserve-llmisvc-resources",
                chart: "kserve-llmisvc-resources",
                repo: Repo::Oci("oci://ghcr.io/kserve/charts"),
                version: "v0.21.0",
                main: true,
            },
            Release {
                name: "kserve-runtime-configs",
                chart: "kserve-runtime-configs",
                repo: Repo::Oci("oci://ghcr.io/kserve/charts"),
                version: "v0.21.0",
                main: false,
            },
        ],
    },
];

pub fn get(id: DepId) -> &'static Dependency {
    CATALOG.iter().find(|d| d.id == id).expect("every DepId is in the catalog")
}

impl Dependencies {
    pub fn spec(&self, id: DepId) -> &DependencySpec {
        match id {
            DepId::CertManager => &self.cert_manager,
            DepId::PrometheusOperator => &self.prometheus_operator,
            DepId::Cnpg => &self.cnpg,
            DepId::ValkeyOperator => &self.valkey_operator,
            DepId::EnvoyGateway => &self.envoy_gateway,
            DepId::AgentRouter => &self.agent_router,
            DepId::Kserve => &self.kserve,
        }
    }
}

/// A release as it will be installed.
#[derive(Clone, Debug, PartialEq)]
pub struct Planned {
    pub name: String,
    pub namespace: String,
    /// The chart reference for helm: a name with `repo`, or an oci:// URL.
    pub chart_ref: String,
    pub repo: Option<String>,
    pub chart: String,
    pub version: String,
    pub values: Value,
}

/// What the values of one dependency's releases depend on, besides its spec.
pub struct Environment<'a> {
    pub crds: &'a Crds,
    pub deps: &'a Dependencies,
}

pub fn namespace(dep: &Dependency, spec: &DependencySpec) -> String {
    spec.namespace.clone().unwrap_or_else(|| dep.namespace.to_string())
}

/// The releases of `dep`, in install order, with their values.
pub fn plan(dep: &Dependency, spec: &DependencySpec, env: &Environment) -> Vec<Planned> {
    let ns = namespace(dep, spec);
    dep.releases
        .iter()
        .map(|r| {
            // A version override moves every release of the dependency: they're
            // released together.
            let version = spec.version.clone().unwrap_or_else(|| r.version.to_string());
            let (chart_ref, repo) = match (r.repo, spec.repository.as_deref()) {
                (Repo::Https(url), mirror) => (r.chart.to_string(), Some(mirror.unwrap_or(url).to_string())),
                (Repo::Oci(prefix), mirror) => {
                    (format!("{}/{}", mirror.unwrap_or(prefix).trim_end_matches('/'), r.chart), None)
                }
            };
            let mut values = default_values(dep.id, r.name, &version, env);
            if r.main
                && let Some(user) = &spec.values
            {
                merge(&mut values, user);
            }
            Planned {
                name: r.name.to_string(),
                namespace: ns.clone(),
                chart_ref,
                repo,
                chart: r.chart.to_string(),
                version,
                values,
            }
        })
        .collect()
}

fn default_values(id: DepId, release: &str, version: &str, env: &Environment) -> Value {
    let monitoring = env.crds.has(PodMonitor::CRD);
    match (id, release) {
        (DepId::CertManager, _) => json!({
            "crds": {"enabled": true},
            "prometheus": {"enabled": true, "servicemonitor": {"enabled": monitoring}},
        }),
        // The operator only: no Prometheus, Alertmanager or Grafana of its
        // own. kube-state-metrics and node-exporter stay (dashboards).
        (DepId::PrometheusOperator, _) => json!({
            "prometheus": {"enabled": false},
            "alertmanager": {"enabled": false},
            "grafana": {"enabled": false},
            "kube-state-metrics": {"metricLabelsAllowlist": ["nodes=[topology.kubernetes.io/zone]"]},
        }),
        (DepId::Cnpg, _) => json!({
            "replicaCount": 2,
            "topologySpreadConstraints": [{
                "maxSkew": 1, "topologyKey": "kubernetes.io/hostname", "whenUnsatisfiable": "ScheduleAnyway",
                "labelSelector": {"matchLabels": {"app.kubernetes.io/name": "cloudnative-pg"}},
            }],
            "resources": {"requests": {"cpu": "100m", "memory": "256Mi"}, "limits": {"memory": "512Mi"}},
            "config": {"clusterWide": true},
            "monitoring": {"podMonitorEnabled": monitoring, "grafanaDashboard": {"create": false}},
        }),
        (DepId::ValkeyOperator, _) => json!({}),
        (DepId::EnvoyGateway, _) => envoy_gateway_values(env),
        (DepId::AgentRouter, _) => json!({}),
        (DepId::Kserve, "kserve-llmisvc-resources") => json!({"kserve": {"version": version}}),
        (DepId::Kserve, "kserve-runtime-configs") => json!({"kserve": {
            "version": version,
            "servingruntime": {"enabled": false},
            "llmisvcConfigs": {"enabled": true},
        }}),
        (DepId::Kserve, _) => json!({}),
    }
}

/// Envoy Gateway with Agent Router's extension manager (upstream's
/// envoy-gateway-values.yaml of Agent Router v1.2), GatewayNamespace mode (each
/// stack's Envoy runs in the stack's namespace), global rate limits in
/// sais-ratelimit, and InferencePool backends once KServe's CRD is there.
fn envoy_gateway_values(env: &Environment) -> Value {
    let eg_ns = namespace(get(DepId::EnvoyGateway), env.deps.spec(DepId::EnvoyGateway));
    let ar_ns = namespace(get(DepId::AgentRouter), env.deps.spec(DepId::AgentRouter));
    let mut extension = json!({
        "hooks": {"xdsTranslator": {
            "translation": {
                "listener": {"includeAll": true}, "route": {"includeAll": true},
                "cluster": {"includeAll": true}, "secret": {"includeAll": true},
            },
            "post": ["Translation", "Cluster", "Route"],
        }},
        "service": {"fqdn": {"hostname": format!("ai-gateway-controller.{ar_ns}.svc.cluster.local"), "port": 1063}},
    });
    if env.crds.has(INFERENCE_POOL_CRD) {
        extension["backendResources"] =
            json!([{"group": "inference.networking.k8s.io", "kind": "InferencePool", "version": "v1"}]);
    }
    json!({"config": {"envoyGateway": {
        "gateway": {"controllerName": "gateway.envoyproxy.io/gatewayclass-controller"},
        "logging": {"level": {"default": "info"}},
        "provider": {"type": "Kubernetes", "kubernetes": {"deploy": {"type": "GatewayNamespace"}}},
        "rateLimit": {"backend": {"type": "Redis", "redis": {
            "url": format!("{}.{eg_ns}.svc.cluster.local:6379", super::RATELIMIT_STORE),
        }}},
        "extensionApis": {"enableEnvoyPatchPolicy": true, "enableBackend": true},
        "extensionManager": extension,
    }}})
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn requirements_come_first() {
        for (i, dep) in CATALOG.iter().enumerate() {
            for r in dep.requires {
                let j = CATALOG.iter().position(|d| d.id == *r).unwrap();
                assert!(j < i, "{} requires {:?}, listed after it", dep.key, r);
            }
            assert_eq!(dep.releases.iter().filter(|r| r.main).count(), 1, "{}: one main release", dep.key);
        }
    }

    #[test]
    fn plans_overrides() {
        let deps = Dependencies {
            kserve: DependencySpec {
                version: Some("v0.22.0".into()),
                repository: Some("oci://mirror.local/kserve/".into()),
                values: Some(json!({"kserve": {"controller": {"replicas": 2}}})),
                ..Default::default()
            },
            ..Default::default()
        };
        let crds = Crds::default();
        let env = Environment { crds: &crds, deps: &deps };
        let plan = plan(get(DepId::Kserve), deps.spec(DepId::Kserve), &env);
        assert_eq!(plan.len(), 3);
        assert!(plan.iter().all(|p| p.version == "v0.22.0"));
        assert_eq!(plan[1].chart_ref, "oci://mirror.local/kserve/kserve-llmisvc-resources");
        assert_eq!(plan[1].values["kserve"]["version"], "v0.22.0");
        assert_eq!(plan[1].values["kserve"]["controller"]["replicas"], 2);
        assert!(plan[2].values["kserve"].get("controller").is_none(), "user values go to the main release only");
    }

    #[test]
    fn envoy_gateway_follows_kserve_and_namespaces() {
        let deps = Dependencies {
            agent_router: DependencySpec { namespace: Some("ar".into()), ..Default::default() },
            ..Default::default()
        };
        let without = Crds::default();
        let v = envoy_gateway_values(&Environment { crds: &without, deps: &deps });
        let em = &v["config"]["envoyGateway"]["extensionManager"];
        assert_eq!(em["service"]["fqdn"]["hostname"], "ai-gateway-controller.ar.svc.cluster.local");
        assert!(em.get("backendResources").is_none());
        let with = Crds::from_names(&[INFERENCE_POOL_CRD]);
        let v = envoy_gateway_values(&Environment { crds: &with, deps: &deps });
        assert_eq!(v["config"]["envoyGateway"]["extensionManager"]["backendResources"][0]["kind"], "InferencePool");
    }
}
