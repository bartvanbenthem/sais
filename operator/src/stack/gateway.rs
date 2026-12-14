//! The stack's model gateway, `<stack>-gateway`: an OpenAI-compatible
//! endpoint at `http://<stack>-gateway.<ns>.svc/v1`, Agent Router on Envoy
//! Gateway.
//!
//! - EnvoyProxy + Gateway (GatewayClass of the AIPlatform): the proxies, in
//!   the stack's namespace; with `expose`, a second pair on a LoadBalancer
//!   with a cert-manager Certificate (HTTPS).
//! - SecurityPolicy: a key per client (Secret `<stack>-gateway-keys`), the
//!   client's name forwarded in x-sais-client for logs and limits.
//! - AIGatewayRoute: a rule per model on the x-ai-eg-model header. A
//!   self-hosted model goes to its InferencePool (llm-d picks the replica);
//!   a provider model, or a self-hosted one in a fallback chain, to a Backend
//!   and AIServiceBackend (and a BackendTLSPolicy for https, a
//!   BackendSecurityPolicy with the provider's key).
//! - BackendTrafficPolicy: retries over attempts and fallback priorities;
//!   with limits, a second one with Envoy Gateway's global rate limits
//!   (requests and tokens per minute, tokens per month).

use std::collections::{BTreeMap, BTreeSet};

use serde_json::{Value, json};
use url::Url;

use super::Part;
use super::apply::Applier;
use super::models;
use crate::api::{AIStack, GatewayClient, PerMinute, ProviderSchema};
use crate::error::{Error, Result};
use crate::external::*;
use crate::platform::catalog::INFERENCE_POOL_CRD;
use crate::util::{Crds, condition_true, random_key, sha256_hex};

pub const CLIENT_HEADER: &str = "x-sais-client";
const EXT_PROC_METRICS_PORT: u16 = 1064;

pub fn name(stack: &str) -> String {
    format!("{stack}-gateway")
}

pub fn keys_secret(stack: &str) -> String {
    format!("{}-keys", name(stack))
}

pub fn endpoint(stack: &str, ns: &str) -> String {
    format!("http://{}.{ns}.svc/v1", name(stack))
}

pub struct Settings<'a> {
    pub gateway_class: &'a str,
    pub default_issuer: &'a str,
    /// Clients the stack itself needs (the MCP server's embeddings).
    pub internal_clients: Vec<String>,
}

pub struct GatewayOut {
    pub part: Part,
    /// Client name to key.
    pub keys: BTreeMap<String, String>,
    pub models: Vec<String>,
    pub external_endpoint: Option<String>,
}

/// Where a model's requests go.
#[derive(Clone, Debug, PartialEq)]
enum Target {
    Pool(String),
    Endpoint { url: String, schema: ProviderSchema, upstream: Option<String>, key: Option<(String, String)> },
}

#[derive(Clone, Debug)]
struct Route {
    name: String,
    target: Target,
    fallbacks: Vec<String>,
}

pub async fn reconcile(ap: &mut Applier, cr: &AIStack, crds: &Crds, settings: &Settings<'_>) -> Result<GatewayOut> {
    let spec = &cr.spec.gateway;
    let empty = |part| GatewayOut { part, keys: BTreeMap::new(), models: vec![], external_endpoint: None };
    if !spec.enabled {
        return Ok(empty(Part::disabled()));
    }
    if !crds.has_all(&[Gateway::CRD, EnvoyProxy::CRD, SecurityPolicy::CRD, EgBackend::CRD]) {
        return Ok(empty(Part::missing("Envoy Gateway", "envoyGateway")));
    }
    if !crds.has_all(&[AIGatewayRoute::CRD, AIServiceBackend::CRD]) {
        return Ok(empty(Part::missing("Agent Router", "agentRouter")));
    }
    let gw = name(&ap.stack);
    let routes = routes(cr, &ap.stack, &ap.ns, crds.has(INFERENCE_POOL_CRD));

    // ---- keys: one per client, generated once and kept
    let existing = ap.secret_data(&keys_secret(&ap.stack)).await?;
    let mut keys = BTreeMap::new();
    for c in spec.clients.iter().map(|c| c.name.clone()).chain(settings.internal_clients.iter().cloned()) {
        let key = existing.get(&c).filter(|k| !k.is_empty()).cloned().unwrap_or_else(|| random_key(40));
        keys.insert(c, key);
    }
    ap.apply_secret(&keys_secret(&ap.stack), keys.clone()).await?;

    // ---- proxies and gateways
    let ep_spec = |service: Value| json!({
        "provider": {"type": "Kubernetes", "kubernetes": {
            "envoyService": service,
            "envoyDeployment": {"replicas": spec.replicas},
        }},
        "telemetry": telemetry(),
    });
    ap.apply(EnvoyProxy::new(ap.meta(&gw), ep_spec(json!({"name": gw, "type": "ClusterIP"})))).await?;
    let gateway = ap.apply(Gateway::new(ap.meta(&gw), json!({
        "gatewayClassName": settings.gateway_class,
        "listeners": [{"name": "http", "protocol": "HTTP", "port": 80}],
        "infrastructure": {"parametersRef": {"group": "gateway.envoyproxy.io", "kind": "EnvoyProxy", "name": gw}},
    }))).await?;
    let mut gateway_refs = vec![json!({"group": "gateway.networking.k8s.io", "kind": "Gateway", "name": gw})];
    let mut gateways = vec![gw.clone()];

    let mut external_waiting = Vec::new();
    let mut external_endpoint = None;
    if let Some(e) = &spec.expose {
        let external = format!("{gw}-external");
        let mut service = json!({"name": external, "type": "LoadBalancer", "loadBalancerSourceRanges": e.load_balancer_source_ranges});
        if !e.annotations.is_empty() {
            service["annotations"] = json!(e.annotations);
        }
        ap.apply(EnvoyProxy::new(ap.meta(&external), ep_spec(service))).await?;
        let issuer = e.issuer.clone().unwrap_or_else(|| settings.default_issuer.to_string());
        let tls = format!("{gw}-tls");
        if crds.has(Certificate::CRD) {
            let cert = ap.apply(Certificate::new(ap.meta(&tls), json!({
                "secretName": tls,
                "dnsNames": [e.hostname],
                "issuerRef": {"group": "cert-manager.io", "kind": "ClusterIssuer", "name": issuer},
            }))).await?;
            if !condition_true(&cert.status, "Ready") {
                external_waiting.push(format!("certificate {tls} (ClusterIssuer {issuer})"));
            }
        } else {
            external_waiting.push("cert-manager, for the certificate (spec.dependencies.certManager)".into());
        }
        let ext = ap.apply(Gateway::new(ap.meta(&external), json!({
            "gatewayClassName": settings.gateway_class,
            "listeners": [{"name": "https", "protocol": "HTTPS", "port": 443, "hostname": e.hostname,
                "tls": {"mode": "Terminate", "certificateRefs": [{"kind": "Secret", "name": tls}]}}],
            "infrastructure": {"parametersRef": {"group": "gateway.envoyproxy.io", "kind": "EnvoyProxy", "name": external}},
        }))).await?;
        if ext.status["addresses"].as_array().is_none_or(|a| a.is_empty()) {
            external_waiting.push("a LoadBalancer address".into());
        }
        gateway_refs.push(json!({"group": "gateway.networking.k8s.io", "kind": "Gateway", "name": external}));
        gateways.push(external);
        external_endpoint = Some(format!("https://{}/v1", e.hostname));
    }

    // ---- traffic and security policies
    ap.apply(ClientTrafficPolicy::new(ap.meta(&gw), json!({
        "targetRefs": gateway_refs,
        "connection": {"bufferLimit": "50Mi"},
        "http2": {"initialStreamWindowSize": "50Mi", "initialConnectionWindowSize": "50Mi"},
    }))).await?;
    let mut backend_traffic = json!({"targetRefs": gateway_refs, "connection": {"bufferLimit": "50Mi"}});
    if let Some(retry) = retry_policy(cr, &routes) {
        backend_traffic["retry"] = retry;
    }
    ap.apply(BackendTrafficPolicy::new(ap.meta(&gw), backend_traffic)).await?;
    ap.apply(SecurityPolicy::new(ap.meta(&gw), json!({
        "targetRefs": gateway_refs,
        "apiKeyAuth": {
            "credentialRefs": [{"name": keys_secret(&ap.stack)}],
            "extractFrom": [{"headers": ["Authorization"]}],
            "sanitize": true,
            "forwardClientIDHeader": CLIENT_HEADER,
        },
    }))).await?;

    // ---- models
    let mut rules = Vec::new();
    let mut problems = Vec::new();
    for r in &routes {
        let matches = json!([{"headers": [{"type": "Exact", "name": "x-ai-eg-model", "value": r.name}]}]);
        match &r.target {
            Target::Pool(pool) => rules.push(json!({
                "matches": matches,
                "backendRefs": [{"group": "inference.networking.k8s.io", "kind": "InferencePool", "name": pool}],
            })),
            Target::Endpoint { .. } => {
                if let Err(e) = model_backend(ap, crds, r).await {
                    problems.push(e.to_string());
                    continue;
                }
                rules.push(json!({"matches": matches, "backendRefs": backend_refs(&gw, r, &routes)}));
            }
        }
    }
    if !rules.is_empty() {
        ap.apply(AIGatewayRoute::new(ap.meta(&gw), json!({
            "parentRefs": gateway_refs,
            "rules": rules,
            "llmRequestCosts": [
                {"metadataKey": "llm_input_token", "type": "InputToken"},
                {"metadataKey": "llm_output_token", "type": "OutputToken"},
                {"metadataKey": "llm_total_token", "type": "TotalToken"},
            ],
        }))).await?;
        if let Some(limits) = token_limits(cr) {
            ap.apply(BackendTrafficPolicy::new(ap.meta(&format!("{gw}-limits")), json!({
                "targetRefs": [{"group": "gateway.networking.k8s.io", "kind": "HTTPRoute", "name": gw}],
                "mergeType": "StrategicMerge",
                "rateLimit": {"type": "Global", "global": {"rules": limits}},
            }))).await?;
        }
    }

    if cr.spec.monitoring.enabled && crds.has(PodMonitor::CRD) {
        ap.apply(PodMonitor::new(
            ap.meta_with(&format!("{gw}-tokens"), &cr.spec.monitoring.pod_monitor_labels),
            pod_monitor(&gateways),
        )).await?;
    }

    let model_names: Vec<String> = routes.iter().map(|r| r.name.clone()).collect();
    let part = if !problems.is_empty() {
        Part::failed(problems.join("; "))
    } else if !condition_true(&gateway.status, "Programmed") {
        Part::waiting("waiting for Envoy Gateway to program the gateway")
    } else if !external_waiting.is_empty() {
        Part::waiting(format!("waiting for the external endpoint: {}", external_waiting.join(", ")))
    } else if model_names.is_empty() {
        Part::ready("gateway ready, without models: add spec.models or spec.gateway.providers")
    } else {
        Part::ready(format!("gateway ready with {} model(s), {} client(s)", model_names.len(), keys.len()))
    };
    Ok(GatewayOut { part, keys, models: model_names, external_endpoint })
}

fn model_object(gw: &str, model: &str) -> String {
    format!("{gw}-model-{}", &sha256_hex(model)[..8])
}

/// The routes of every model: self-hosted ones first, then providers.
fn routes(cr: &AIStack, stack: &str, ns: &str, pools: bool) -> Vec<Route> {
    let mut all: Vec<Route> = Vec::new();
    for m in &cr.spec.models {
        all.push(Route {
            name: m.name.clone(),
            target: if m.prefix_cache_aware && pools {
                Target::Pool(models::inference_pool(stack, &m.name))
            } else {
                Target::Endpoint { url: models::endpoint(stack, &m.name, ns), schema: ProviderSchema::OpenAI, upstream: None, key: None }
            },
            fallbacks: m.fallbacks.clone(),
        });
    }
    for p in &cr.spec.gateway.providers {
        let key = p.api_key_secret_ref.as_ref().map(|r| (r.name.clone(), r.key.clone().unwrap_or_else(|| "apiKey".into())));
        all.push(Route {
            name: p.name.clone(),
            target: Target::Endpoint { url: p.endpoint.clone(), schema: p.schema, upstream: p.upstream_model.clone(), key },
            fallbacks: p.fallbacks.clone(),
        });
    }
    // Fallbacks: known models only, no repeats, not itself.
    let known: BTreeSet<String> = all.iter().map(|r| r.name.clone()).collect();
    for r in &mut all {
        let mut seen = BTreeSet::from([r.name.clone()]);
        r.fallbacks.retain(|f| known.contains(f) && seen.insert(f.clone()));
    }
    // An InferencePool can't be one priority of a chain: a model with
    // fallbacks, or one that is a fallback, goes to its Service instead.
    let chained: BTreeSet<String> = all.iter().flat_map(|r| r.fallbacks.clone()).collect();
    for r in &mut all {
        if matches!(r.target, Target::Pool(_)) && (!r.fallbacks.is_empty() || chained.contains(&r.name)) {
            r.target = Target::Endpoint { url: models::endpoint(stack, &r.name, ns), schema: ProviderSchema::OpenAI, upstream: None, key: None };
        }
    }
    all
}

/// Backend, AIServiceBackend and, as the endpoint needs them, BackendTLSPolicy,
/// the provider's key and BackendSecurityPolicy.
async fn model_backend(ap: &mut Applier, crds: &Crds, r: &Route) -> Result<()> {
    let Target::Endpoint { url, schema, key, .. } = &r.target else { return Ok(()) };
    let gw = name(&ap.stack);
    let obj = model_object(&gw, &r.name);
    let u = Url::parse(url).map_err(|e| Error::Invalid(format!("model {}: endpoint {url}: {e}", r.name)))?;
    let host = u.host_str().ok_or_else(|| Error::Invalid(format!("model {}: endpoint {url} has no host", r.name)))?;
    let tls = u.scheme() == "https";
    let port = u.port().unwrap_or(if tls { 443 } else { 80 });
    ap.apply(EgBackend::new(ap.meta(&obj), json!({"endpoints": [{"fqdn": {"hostname": host, "port": port}}]}))).await?;
    let mut schema_json = json!({"name": schema_name(*schema)});
    let prefix = u.path().trim_end_matches('/');
    if !prefix.is_empty() {
        schema_json["prefix"] = json!(prefix);
    }
    ap.apply(AIServiceBackend::new(ap.meta(&obj), json!({
        "schema": schema_json,
        "backendRef": {"group": "gateway.envoyproxy.io", "kind": "Backend", "name": obj},
    }))).await?;
    if tls && crds.has(BackendTLSPolicy::CRD) {
        ap.apply(BackendTLSPolicy::new(ap.meta(&obj), json!({
            "targetRefs": [{"group": "gateway.envoyproxy.io", "kind": "Backend", "name": obj}],
            "validation": {"wellKnownCACertificates": "System", "hostname": host},
        }))).await?;
    }
    if let Some((secret, field)) = key {
        let source = ap.secret_data(secret).await?;
        let value = source
            .get(field)
            .ok_or_else(|| Error::Invalid(format!("model {}: Secret {secret} has no key {field} (apiKeySecretRef)", r.name)))?;
        let key_secret = format!("{obj}-apikey");
        ap.apply_secret(&key_secret, BTreeMap::from([("apiKey".into(), value.clone())])).await?;
        let target = json!([{"group": "aigateway.envoyproxy.io", "kind": "AIServiceBackend", "name": obj}]);
        let secret_ref = json!({"secretRef": {"name": key_secret}});
        let policy = match schema {
            ProviderSchema::Anthropic => json!({"targetRefs": target, "type": "AnthropicAPIKey", "anthropicAPIKey": secret_ref}),
            ProviderSchema::AzureOpenAI => json!({"targetRefs": target, "type": "AzureAPIKey", "azureAPIKey": secret_ref}),
            ProviderSchema::OpenAI => json!({"targetRefs": target, "type": "APIKey", "apiKey": secret_ref}),
        };
        ap.apply(BackendSecurityPolicy::new(ap.meta(&obj), policy)).await?;
    }
    Ok(())
}

fn schema_name(s: ProviderSchema) -> &'static str {
    match s {
        ProviderSchema::OpenAI => "OpenAI",
        ProviderSchema::Anthropic => "Anthropic",
        ProviderSchema::AzureOpenAI => "AzureOpenAI",
    }
}

/// The model's backend, then its fallbacks one priority lower each.
fn backend_refs(gw: &str, r: &Route, routes: &[Route]) -> Vec<Value> {
    let reference = |route: &Route, priority: usize| {
        let mut v = json!({"name": model_object(gw, &route.name)});
        let upstream = match &route.target {
            Target::Endpoint { upstream, .. } => upstream.clone(),
            Target::Pool(_) => None,
        };
        if let Some(u) = upstream {
            v["modelNameOverride"] = json!(u);
        } else if priority > 0 {
            // A fallback answers to its own model name, not the one asked for.
            v["modelNameOverride"] = json!(route.name);
        }
        if priority > 0 {
            v["priority"] = json!(priority);
        }
        v
    };
    let mut refs = vec![reference(r, 0)];
    for f in &r.fallbacks {
        if let Some(fb) = routes.iter().find(|x| &x.name == f) {
            refs.push(reference(fb, refs.len()));
        }
    }
    refs
}

/// Retries: `attempts` on each priority (the model, then each fallback).
fn retry_policy(cr: &AIStack, routes: &[Route]) -> Option<Value> {
    let retry = &cr.spec.gateway.retry;
    let attempts = retry.attempts.max(1) as usize;
    let priorities = 1 + routes.iter().map(|r| r.fallbacks.len()).max().unwrap_or(0);
    let retries = attempts * priorities - 1;
    if retries == 0 {
        return None;
    }
    let mut per_retry = json!({"backOff": {"baseInterval": "250ms", "maxInterval": "5s"}});
    if let Some(t) = &retry.per_try_timeout {
        per_retry["timeout"] = json!(t);
    }
    let mut v = json!({
        "numRetries": retries,
        "retryOn": {"triggers": ["connect-failure", "reset", "retriable-status-codes"], "httpStatusCodes": retry.retry_on},
        "perRetry": per_retry,
    });
    if priorities > 1 {
        v["numAttemptsPerPriority"] = json!(attempts);
    }
    Some(v)
}

/// Global rate limit rules, or None without limits.
fn token_limits(cr: &AIStack) -> Option<Vec<Value>> {
    let spec = &cr.spec.gateway;
    let cost = json!({
        "request": {"from": "Number", "number": 0},
        "response": {"from": "Metadata", "metadata": {"namespace": "io.envoy.ai_gateway", "key": "llm_total_token"}},
    });
    let client_selector = |c: &GatewayClient| json!([{"headers": [{"name": CLIENT_HEADER, "type": "Exact", "value": c.name}]}]);
    let mut rules = Vec::new();
    let per_minute = |rules: &mut Vec<Value>, selectors: Option<Value>, p: &PerMinute| {
        let mut add = |limit: i64, cost: Option<&Value>| {
            let mut r = json!({"limit": {"requests": limit, "unit": "Minute"}, "shared": true});
            if let Some(c) = cost {
                r["cost"] = c.clone();
            }
            if let Some(s) = &selectors {
                r["clientSelectors"] = s.clone();
            }
            rules.push(r);
        };
        if let Some(n) = p.requests_per_minute.filter(|n| *n > 0) {
            add(n, None);
        }
        if let Some(n) = p.tokens_per_minute.filter(|n| *n > 0) {
            add(n, Some(&cost));
        }
    };
    for c in &spec.clients {
        if let Some(n) = c.monthly_tokens.filter(|n| *n > 0) {
            rules.push(json!({"clientSelectors": client_selector(c), "limit": {"requests": n, "unit": "Month"}, "cost": cost, "shared": true}));
        }
    }
    if let Some(n) = spec.monthly_tokens.filter(|n| *n > 0) {
        rules.push(json!({"limit": {"requests": n, "unit": "Month"}, "cost": cost, "shared": true}));
    }
    for c in &spec.clients {
        per_minute(&mut rules, Some(client_selector(c)), &c.per_minute);
    }
    per_minute(&mut rules, None, &spec.rate_limit);
    (!rules.is_empty()).then_some(rules)
}

/// An access log line per request: client, model, status, tokens.
fn telemetry() -> Value {
    json!({"accessLog": {"settings": [{
        "format": {"type": "JSON", "json": {
            "sais": "gateway",
            "time": "%START_TIME%",
            "client": format!("%REQ({})%", CLIENT_HEADER.to_uppercase()),
            "model": "%REQ(X-AI-EG-MODEL)%",
            "method": "%REQ(:METHOD)%",
            "path": "%REQ(X-ENVOY-ORIGINAL-PATH?:PATH)%",
            "status": "%RESPONSE_CODE%",
            "details": "%RESPONSE_CODE_DETAILS%",
            "duration_ms": "%DURATION%",
            "input_tokens": "%DYNAMIC_METADATA(io.envoy.ai_gateway:llm_input_token)%",
            "output_tokens": "%DYNAMIC_METADATA(io.envoy.ai_gateway:llm_output_token)%",
            "total_tokens": "%DYNAMIC_METADATA(io.envoy.ai_gateway:llm_total_token)%",
            "request_id": "%REQ(X-REQUEST-ID)%",
            "source": "%DOWNSTREAM_REMOTE_ADDRESS_WITHOUT_PORT%",
        }},
        "sinks": [{"type": "File", "file": {"path": "/dev/stdout"}}],
    }]}})
}

const ENVOY_METRICS: &str = "envoy_cluster_upstream_rq_(retry|retry_success|retry_overflow|xx|timeout)|envoy_http_downstream_rq_xx|envoy_cluster_ratelimit_over_limit";

/// Agent Router's token metrics (its ext_proc sidecar) and Envoy's retries,
/// errors and rate limiting.
fn pod_monitor(gateways: &[String]) -> Value {
    let gateway = json!({
        "sourceLabels": ["__meta_kubernetes_pod_label_gateway_envoyproxy_io_owning_gateway_name"],
        "regex": "(.+?)(-external)?", "targetLabel": "gateway", "replacement": "$1",
    });
    json!({
        "selector": {"matchExpressions": [{"key": "gateway.envoyproxy.io/owning-gateway-name", "operator": "In", "values": gateways}]},
        "podMetricsEndpoints": [
            {"targetPort": EXT_PROC_METRICS_PORT, "path": "/metrics", "interval": "30s", "relabelings": [gateway]},
            {"port": "metrics", "path": "/stats/prometheus", "interval": "30s", "relabelings": [gateway],
                "metricRelabelings": [{"sourceLabels": ["__name__"], "regex": ENVOY_METRICS, "action": "keep"}]},
        ],
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn stack(v: Value) -> AIStack {
        AIStack::new("bot", serde_json::from_value(v).unwrap())
    }

    #[test]
    fn pools_unless_chained() {
        let cr = stack(json!({
            "models": [{"name": "a", "uri": "hf://a"}, {"name": "b", "uri": "hf://b"}],
            "gateway": {"providers": [{"name": "gpt", "endpoint": "https://api.openai.com/v1", "fallbacks": ["b", "nope", "gpt"]}]},
        }));
        let r = routes(&cr, "bot", "ns", true);
        assert_eq!(r[0].target, Target::Pool("bot-a-inference-pool".into()));
        assert!(matches!(r[1].target, Target::Endpoint { .. }), "b is a fallback: its Service");
        assert_eq!(r[2].fallbacks, vec!["b".to_string()]);
        let refs = backend_refs("bot-gateway", &r[2], &r);
        assert_eq!(refs.len(), 2);
        assert_eq!(refs[1]["priority"], 1);
        assert_eq!(refs[1]["modelNameOverride"], "b");
        let retry = retry_policy(&cr, &r).unwrap();
        assert_eq!(retry["numRetries"], 3);
        assert_eq!(retry["numAttemptsPerPriority"], 2);
    }

    #[test]
    fn no_pools_without_the_crd() {
        let cr = stack(json!({"models": [{"name": "a", "uri": "hf://a"}]}));
        assert!(matches!(routes(&cr, "bot", "ns", false)[0].target, Target::Endpoint { .. }));
    }

    #[test]
    fn limits() {
        let none = stack(json!({}));
        assert!(token_limits(&none).is_none());
        let cr = stack(json!({"gateway": {
            "monthlyTokens": 1000000,
            "clients": [{"name": "apps", "tokensPerMinute": 5000, "monthlyTokens": 100}],
            "rateLimit": {"requestsPerMinute": 60},
        }}));
        let rules = token_limits(&cr).unwrap();
        assert_eq!(rules.len(), 4);
        assert_eq!(rules[0]["clientSelectors"][0]["headers"][0]["value"], "apps");
        assert_eq!(rules[1]["limit"]["unit"], "Month");
        assert_eq!(rules[3]["limit"]["requests"], 60);
        assert!(rules[3].get("clientSelectors").is_none());
    }
}
