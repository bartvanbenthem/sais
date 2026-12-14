//! The stack's self-hosted models: an LLMInferenceService `<stack>-<model>`
//! each, vLLM run by KServe, with llm-d's endpoint picker (InferencePool
//! `<stack>-<model>-inference-pool`) for prefix-cache-aware routing.
//!
//! KServe names what it creates after the LLMInferenceService: Service
//! `<object>-kserve-workload-svc` on port 8000 (plain HTTP: the gateway, in the
//! same namespace, is the way in) and the InferencePool.

use std::collections::BTreeMap;

use k8s_openapi::api::core::v1::{LocalObjectReference, ObjectReference, ServiceAccount};
use serde_json::{Value, json};

use super::Part;
use super::apply::{Applier, STACK_LABEL};
use crate::api::{AIStack, ModelSpec, ModelStatus};
use crate::error::Result;
use crate::external::{External, LLMInferenceService, PodMonitor};
use crate::util::{Crds, condition_true, first_problem};

pub const PORT: u16 = 8000;

pub fn object(stack: &str, model: &str) -> String {
    format!("{stack}-{model}")
}

pub fn inference_pool(stack: &str, model: &str) -> String {
    format!("{}-inference-pool", object(stack, model))
}

/// The OpenAI base URL of a model's replicas.
pub fn endpoint(stack: &str, model: &str, ns: &str) -> String {
    format!("http://{}-kserve-workload-svc.{ns}.svc:{PORT}/v1", object(stack, model))
}

pub struct Models {
    pub part: Part,
    pub statuses: Vec<ModelStatus>,
}

pub async fn reconcile(ap: &mut Applier, cr: &AIStack, crds: &Crds) -> Result<Models> {
    let models = &cr.spec.models;
    if models.is_empty() {
        return Ok(Models { part: Part::disabled(), statuses: vec![] });
    }
    if !crds.has(LLMInferenceService::CRD) {
        return Ok(Models { part: Part::missing("KServe", "kserve"), statuses: vec![] });
    }
    let monitoring = cr.spec.monitoring.enabled && crds.has(PodMonitor::CRD);
    let mut statuses = Vec::new();
    for m in models {
        statuses.push(reconcile_model(ap, cr, m, monitoring).await?);
    }
    let waiting: Vec<String> = statuses.iter().filter(|s| !s.ready).map(|s| format!("{}: {}", s.name, s.message)).collect();
    let part = if waiting.is_empty() {
        Part::ready(format!("{} model(s) serving", statuses.len()))
    } else {
        Part::waiting(waiting.join("; "))
    };
    Ok(Models { part, statuses })
}

/// What a model's download token comes to.
enum Token {
    /// The model needs none.
    None,
    /// The server's ServiceAccount, listing the token's Secret.
    ServiceAccount(String),
    /// The token isn't where tokenSecretRef says.
    Missing(String),
}

/// One model's server, and how it is doing.
async fn reconcile_model(ap: &mut Applier, cr: &AIStack, m: &ModelSpec, monitoring: bool) -> Result<ModelStatus> {
    let obj = object(&ap.stack, &m.name);
    let service_account = match model_token(ap, m, &obj).await? {
        Token::None => None,
        Token::ServiceAccount(name) => Some(name),
        Token::Missing(message) => return Ok(ModelStatus { name: m.name.clone(), ready: false, message }),
    };
    let applied = ap.apply(LLMInferenceService::new(ap.meta(&obj), server_spec(m, &ap.stack, service_account.as_deref()))).await?;
    if monitoring {
        ap.apply(PodMonitor::new(ap.meta_with(&format!("{obj}-vllm"), &cr.spec.monitoring.pod_monitor_labels), monitor(&obj))).await?;
    }
    let ready = condition_true(&applied.status, "Ready") || (m.replicas == 0 && !applied.status.is_null());
    let message = if ready {
        if m.replicas == 0 { "stopped (no replicas)".into() } else { format!("serving {}", m.uri) }
    } else {
        first_problem(&applied.status, "Ready").unwrap_or_else(|| "waiting for KServe (downloading and loading the model)".into())
    };
    Ok(ModelStatus { name: m.name.clone(), ready, message })
}

/// KServe hands the model download the HF_TOKEN of the Secrets the
/// server's ServiceAccount lists: a copy of the token under that key, and
/// the ServiceAccount.
async fn model_token(ap: &mut Applier, m: &ModelSpec, obj: &str) -> Result<Token> {
    let Some(r) = &m.token_secret_ref else { return Ok(Token::None) };
    let source = ap.secret_data(&r.name).await?;
    let key = r.key.clone().unwrap_or_else(|| "HF_TOKEN".into());
    let Some(token) = source.get(&key) else {
        return Ok(Token::Missing(format!("Secret {} has no key {key} (tokenSecretRef)", r.name)));
    };
    let token_secret = format!("{obj}-model-token");
    ap.apply_secret(&token_secret, BTreeMap::from([("HF_TOKEN".into(), token.clone())])).await?;
    let sa = ServiceAccount {
        metadata: ap.meta(&format!("{obj}-model")),
        secrets: Some(vec![ObjectReference { name: Some(token_secret), ..Default::default() }]),
        image_pull_secrets: None::<Vec<LocalObjectReference>>,
        ..Default::default()
    };
    let applied = ap.apply(sa).await?;
    Ok(applied.metadata.name.map_or(Token::None, Token::ServiceAccount))
}

fn server_spec(m: &ModelSpec, stack: &str, service_account: Option<&str>) -> Value {
    let mut requests = json!({"cpu": m.cpu, "memory": m.memory});
    let mut limits = json!({"memory": m.memory});
    if m.gpus > 0 {
        requests[&m.gpu_resource] = json!(m.gpus.to_string());
        limits[&m.gpu_resource] = json!(m.gpus.to_string());
    }
    let mut main = json!({"name": "main", "resources": {"requests": requests, "limits": limits}});
    if let Some(image) = &m.image {
        main["image"] = json!(image);
    }
    if m.gpus == 0 {
        // vLLM's CPU image runs as root (as KServe's own CPU sample allows).
        main["securityContext"] = json!({"runAsNonRoot": false});
    }
    if !m.args.is_empty() {
        main["args"] = json!(m.args);
    }
    let mut template = json!({"containers": [main]});
    if !m.node_selector.is_empty() {
        template["nodeSelector"] = json!(m.node_selector);
    }
    if !m.tolerations.is_empty() {
        template["tolerations"] = json!(m.tolerations);
    }
    if let Some(sa) = service_account {
        template["serviceAccountName"] = json!(sa);
    }
    let mut spec = json!({
        "model": {"uri": m.uri, "name": m.name},
        "replicas": m.replicas,
        "template": template,
        // Onto everything KServe creates, next to its own labels.
        "labels": {STACK_LABEL: stack},
    });
    if m.gpus > 1 {
        spec["parallelism"] = json!({"tensor": m.gpus});
    }
    if m.prefix_cache_aware {
        // llm-d's endpoint picker with KServe's defaults: prefix-cache
        // affinity, then the replicas' load.
        spec["router"] = json!({"scheduler": {}});
    }
    spec
}

fn monitor(obj: &str) -> Value {
    json!({
        "selector": {"matchLabels": {
            "app.kubernetes.io/name": obj,
            "app.kubernetes.io/part-of": "llminferenceservice",
            "kserve.io/component": "workload",
        }},
        "podMetricsEndpoints": [{
            // vLLM's API port: KServe's container has no named port.
            "targetPort": PORT, "path": "/metrics", "interval": "30s",
            "relabelings": [{"targetLabel": "server", "replacement": obj}],
            "metricRelabelings": [{"sourceLabels": ["__name__"], "regex": "vllm:.*", "action": "keep"}],
        }],
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn model() -> ModelSpec {
        serde_json::from_value(json!({"name": "qwen", "uri": "hf://Qwen/Qwen3-8B"})).unwrap()
    }

    #[test]
    fn gpu_server_with_scheduler() {
        let mut m = model();
        m.gpus = 2;
        let s = server_spec(&m, "bot", None);
        assert_eq!(s["template"]["containers"][0]["resources"]["limits"]["nvidia.com/gpu"], "2");
        assert_eq!(s["parallelism"]["tensor"], 2);
        assert!(s["router"]["scheduler"].is_object());
        assert_eq!(s["model"]["name"], "qwen");
    }

    #[test]
    fn cpu_server_without_scheduler() {
        let mut m = model();
        m.gpus = 0;
        m.prefix_cache_aware = false;
        let s = server_spec(&m, "bot", Some("bot-qwen-model"));
        assert_eq!(s["template"]["containers"][0]["securityContext"]["runAsNonRoot"], false);
        assert!(s.get("router").is_none());
        assert_eq!(s["template"]["serviceAccountName"], "bot-qwen-model");
        assert_eq!(endpoint("bot", "qwen", "ns"), "http://bot-qwen-kserve-workload-svc.ns.svc:8000/v1");
    }
}
