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

use super::apply::Applier;
use super::{Part, client_keys, models};
use crate::api::{AIStack, ExposeSpec, GatewayClient, PerMinute, ProviderSchema};
use crate::error::{Error, Result};
use crate::external::*;
use crate::platform::catalog::INFERENCE_POOL_CRD;
use crate::util::{Crds, condition_true, sha256_hex};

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

pub struct Settings {
    pub gateway_class: String,
    pub default_issuer: String,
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

impl GatewayOut {
    fn without_gateway(part: Part) -> Self {
        GatewayOut { part, keys: BTreeMap::new(), models: vec![], external_endpoint: None }
    }
}

/// A provider's API key: a key of a Secret in the stack's namespace.
#[derive(Clone, Debug, PartialEq)]
struct ProviderKey {
    secret: String,
    key: String,
}

/// Where a model's requests go.
#[derive(Clone, Debug, PartialEq)]
enum Target {
    Pool(String),
    Endpoint { url: String, schema: ProviderSchema, upstream: Option<String>, key: Option<ProviderKey> },
}

#[derive(Clone, Debug)]
struct Route {
    name: String,
    target: Target,
    fallbacks: Vec<String>,
}

/// The gateways the stack's clients reach: the internal one, and with
/// expose the external one.
struct Gateways {
    /// The internal Gateway as applied, with its status.
    internal: Gateway,
    /// A reference to each gateway, for the policies and the route.
    refs: Vec<Value>,
    /// Each gateway's name.
    names: Vec<String>,
    external_endpoint: Option<String>,
    /// What the external endpoint still waits for.
    external_waiting: Vec<String>,
}

pub async fn reconcile(ap: &mut Applier, cr: &AIStack, crds: &Crds, settings: Settings) -> Result<GatewayOut> {
    let spec = &cr.spec.gateway;
    if !spec.enabled {
        return Ok(GatewayOut::without_gateway(Part::disabled()));
    }
    if !crds.has_all(&[Gateway::CRD, EnvoyProxy::CRD, SecurityPolicy::CRD, EgBackend::CRD]) {
        return Ok(GatewayOut::without_gateway(Part::missing("Envoy Gateway", "envoyGateway")));
    }
    if !crds.has_all(&[AIGatewayRoute::CRD, AIServiceBackend::CRD]) {
        return Ok(GatewayOut::without_gateway(Part::missing("Agent Router", "agentRouter")));
    }
    let routes = routes(cr, &ap.stack, &ap.ns, crds.has(INFERENCE_POOL_CRD));

    let existing = ap.secret_data(&keys_secret(&ap.stack)).await?;
    let clients = spec.clients.iter().map(|c| c.name.clone()).chain(settings.internal_clients.iter().cloned());
    let keys = client_keys(&existing, clients);
    ap.apply_secret(&keys_secret(&ap.stack), keys.clone()).await?;

    let gateways = apply_gateways(ap, cr, crds, settings).await?;
    apply_policies(ap, cr, &routes, &gateways.refs).await?;
    let problems = apply_routes(ap, cr, crds, &routes, &gateways.refs).await?;
    if cr.spec.monitoring.enabled && crds.has(PodMonitor::CRD) {
        let monitor = format!("{}-tokens", name(&ap.stack));
        ap.apply(PodMonitor::new(ap.meta_with(&monitor, &cr.spec.monitoring.pod_monitor_labels), pod_monitor(&gateways.names))).await?;
    }

    let models: Vec<String> = routes.iter().map(|r| r.name.clone()).collect();
    let part = gateway_part(&problems, &gateways, models.len(), keys.len());
    Ok(GatewayOut { part, keys, models, external_endpoint: gateways.external_endpoint })
}

fn gateway_part(problems: &[String], gateways: &Gateways, models: usize, clients: usize) -> Part {
    if !problems.is_empty() {
        Part::failed(problems.join("; "))
    } else if !condition_true(&gateways.internal.status, "Programmed") {
        Part::waiting("waiting for Envoy Gateway to program the gateway")
    } else if !gateways.external_waiting.is_empty() {
        Part::waiting(format!("waiting for the external endpoint: {}", gateways.external_waiting.join(", ")))
    } else if models == 0 {
        Part::ready("gateway ready, without models: add spec.models or spec.gateway.providers")
    } else {
        Part::ready(format!("gateway ready with {models} model(s), {clients} client(s)"))
    }
}

fn gateway_ref(name: &str) -> Value {
    json!({"group": "gateway.networking.k8s.io", "kind": "Gateway", "name": name})
}

/// An EnvoyProxy: replicas proxies behind service, logging each request.
fn envoy_proxy_spec(replicas: i32, service: Value) -> Value {
    json!({
        "provider": {"type": "Kubernetes", "kubernetes": {
            "envoyService": service,
            "envoyDeployment": {"replicas": replicas},
        }},
        "telemetry": telemetry(),
    })
}

/// A Gateway with one listener, run by the EnvoyProxy proxy.
fn gateway_spec(gateway_class: &str, proxy: &str, listener: Value) -> Value {
    json!({
        "gatewayClassName": gateway_class,
        "listeners": [listener],
        "infrastructure": {"parametersRef": {"group": "gateway.envoyproxy.io", "kind": "EnvoyProxy", "name": proxy}},
    })
}

/// The proxies and gateways: an internal one, and with expose an external one.
async fn apply_gateways(ap: &mut Applier, cr: &AIStack, crds: &Crds, settings: Settings) -> Result<Gateways> {
    let gw = name(&ap.stack);
    let service = json!({"name": gw, "type": "ClusterIP"});
    ap.apply(EnvoyProxy::new(ap.meta(&gw), envoy_proxy_spec(cr.spec.gateway.replicas, service))).await?;
    let listener = json!({"name": "http", "protocol": "HTTP", "port": 80});
    let internal = ap.apply(Gateway::new(ap.meta(&gw), gateway_spec(&settings.gateway_class, &gw, listener))).await?;
    let mut gateways = Gateways {
        internal,
        refs: vec![gateway_ref(&gw)],
        names: vec![gw],
        external_endpoint: None,
        external_waiting: vec![],
    };
    if let Some(expose) = &cr.spec.gateway.expose {
        apply_external_gateway(ap, cr, crds, expose, &settings, &mut gateways).await?;
    }
    Ok(gateways)
}

/// The external gateway: proxies of its own on a LoadBalancer, HTTPS with a
/// cert-manager certificate.
async fn apply_external_gateway(ap: &mut Applier, cr: &AIStack, crds: &Crds, expose: &ExposeSpec, settings: &Settings,
    gateways: &mut Gateways) -> Result<()> {
    let gw = name(&ap.stack);
    let external = format!("{gw}-external");
    let mut service = json!({"name": external, "type": "LoadBalancer", "loadBalancerSourceRanges": expose.load_balancer_source_ranges});
    if !expose.annotations.is_empty() {
        service["annotations"] = json!(expose.annotations);
    }
    ap.apply(EnvoyProxy::new(ap.meta(&external), envoy_proxy_spec(cr.spec.gateway.replicas, service))).await?;
    let issuer = expose.issuer.clone().unwrap_or_else(|| settings.default_issuer.clone());
    let tls = format!("{gw}-tls");
    if crds.has(Certificate::CRD) {
        let cert = ap.apply(Certificate::new(ap.meta(&tls), json!({
            "secretName": tls,
            "dnsNames": [expose.hostname],
            "issuerRef": {"group": "cert-manager.io", "kind": "ClusterIssuer", "name": issuer},
        }))).await?;
        if !condition_true(&cert.status, "Ready") {
            gateways.external_waiting.push(format!("certificate {tls} (ClusterIssuer {issuer})"));
        }
    } else {
        gateways.external_waiting.push("cert-manager, for the certificate (spec.dependencies.certManager)".into());
    }
    let listener = json!({"name": "https", "protocol": "HTTPS", "port": 443, "hostname": expose.hostname,
        "tls": {"mode": "Terminate", "certificateRefs": [{"kind": "Secret", "name": tls}]}});
    let applied = ap.apply(Gateway::new(ap.meta(&external), gateway_spec(&settings.gateway_class, &external, listener))).await?;
    if applied.status["addresses"].as_array().is_none_or(|a| a.is_empty()) {
        gateways.external_waiting.push("a LoadBalancer address".into());
    }
    gateways.refs.push(gateway_ref(&external));
    gateways.names.push(external);
    gateways.external_endpoint = Some(format!("https://{}/v1", expose.hostname));
    Ok(())
}

/// The gateways' traffic and security policies: buffers, retries, and a key per client.
async fn apply_policies(ap: &mut Applier, cr: &AIStack, routes: &[Route], gateway_refs: &[Value]) -> Result<()> {
    let gw = name(&ap.stack);
    ap.apply(ClientTrafficPolicy::new(ap.meta(&gw), json!({
        "targetRefs": gateway_refs,
        "connection": {"bufferLimit": "50Mi"},
        "http2": {"initialStreamWindowSize": "50Mi", "initialConnectionWindowSize": "50Mi"},
    }))).await?;
    let mut backend_traffic = json!({"targetRefs": gateway_refs, "connection": {"bufferLimit": "50Mi"}});
    if let Some(retry) = retry_policy(cr, routes) {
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
    Ok(())
}

/// The models' backends, the route with a rule per model, and the rate
/// limits. It returns why models it couldn't route failed.
async fn apply_routes(ap: &mut Applier, cr: &AIStack, crds: &Crds, routes: &[Route], gateway_refs: &[Value]) -> Result<Vec<String>> {
    let gw = name(&ap.stack);
    let mut rules = Vec::new();
    let mut problems = Vec::new();
    for route in routes {
        match model_rule(ap, crds, route, routes).await {
            Ok(rule) => rules.push(rule),
            Err(e) => problems.push(e.to_string()),
        }
    }
    if rules.is_empty() {
        return Ok(problems);
    }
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
    Ok(problems)
}

/// The route's rule for one model, after applying the model's backend.
async fn model_rule(ap: &mut Applier, crds: &Crds, route: &Route, routes: &[Route]) -> Result<Value> {
    let matches = json!([{"headers": [{"type": "Exact", "name": "x-ai-eg-model", "value": route.name}]}]);
    let backend_refs = match &route.target {
        Target::Pool(pool) => json!([{"group": "inference.networking.k8s.io", "kind": "InferencePool", "name": pool}]),
        Target::Endpoint { .. } => {
            model_backend(ap, crds, route).await?;
            json!(backend_refs(&name(&ap.stack), route, routes))
        }
    };
    Ok(json!({"matches": matches, "backendRefs": backend_refs}))
}

fn model_object(gw: &str, model: &str) -> String {
    format!("{gw}-model-{}", &sha256_hex(model)[..8])
}

/// A self-hosted model's Service: its replicas, without llm-d's picker.
fn service_target(stack: &str, model: &str, ns: &str) -> Target {
    Target::Endpoint { url: models::endpoint(stack, model, ns), schema: ProviderSchema::OpenAI, upstream: None, key: None }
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
                service_target(stack, &m.name, ns)
            },
            fallbacks: m.fallbacks.clone(),
        });
    }
    for p in &cr.spec.gateway.providers {
        let key = p.api_key_secret_ref.as_ref().map(|r| ProviderKey {
            secret: r.name.clone(),
            key: r.key.clone().unwrap_or_else(|| "apiKey".into()),
        });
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
            r.target = service_target(stack, &r.name, ns);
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
    if let Some(key) = key {
        apply_provider_key(ap, &r.name, &obj, *schema, key).await?;
    }
    Ok(())
}

/// A copy of the provider's key, and the policy that sends it upstream.
async fn apply_provider_key(ap: &mut Applier, model: &str, obj: &str, schema: ProviderSchema, provider_key: &ProviderKey) -> Result<()> {
    let ProviderKey { secret, key } = provider_key;
    let source = ap.secret_data(secret).await?;
    let value = source
        .get(key)
        .ok_or_else(|| Error::Invalid(format!("model {model}: Secret {secret} has no key {key} (apiKeySecretRef)")))?;
    let key_secret = format!("{obj}-apikey");
    ap.apply_secret(&key_secret, BTreeMap::from([("apiKey".into(), value.clone())])).await?;
    let target = json!([{"group": "aigateway.envoyproxy.io", "kind": "AIServiceBackend", "name": obj}]);
    let secret_ref = json!({"secretRef": {"name": key_secret}});
    let policy = match schema {
        ProviderSchema::Anthropic => json!({"targetRefs": target, "type": "AnthropicAPIKey", "anthropicAPIKey": secret_ref}),
        ProviderSchema::AzureOpenAI => json!({"targetRefs": target, "type": "AzureAPIKey", "azureAPIKey": secret_ref}),
        ProviderSchema::OpenAI => json!({"targetRefs": target, "type": "APIKey", "apiKey": secret_ref}),
    };
    ap.apply(BackendSecurityPolicy::new(ap.meta(obj), policy)).await?;
    Ok(())
}

fn schema_name(s: ProviderSchema) -> &'static str {
    match s {
        ProviderSchema::OpenAI => "OpenAI",
        ProviderSchema::Anthropic => "Anthropic",
        ProviderSchema::AzureOpenAI => "AzureOpenAI",
    }
}

/// A reference to route's backend at priority, 0 for the model asked for.
fn backend_ref(gw: &str, route: &Route, priority: usize) -> Value {
    let mut reference = json!({"name": model_object(gw, &route.name)});
    let upstream = match &route.target {
        Target::Endpoint { upstream, .. } => upstream.clone(),
        Target::Pool(_) => None,
    };
    if let Some(upstream) = upstream {
        reference["modelNameOverride"] = json!(upstream);
    } else if priority > 0 {
        // A fallback answers to its own model name, not the one asked for.
        reference["modelNameOverride"] = json!(route.name);
    }
    if priority > 0 {
        reference["priority"] = json!(priority);
    }
    reference
}

/// The model's backend, then its fallbacks one priority lower each.
fn backend_refs(gw: &str, route: &Route, routes: &[Route]) -> Vec<Value> {
    let mut refs = vec![backend_ref(gw, route, 0)];
    for fallback in &route.fallbacks {
        if let Some(fallback_route) = routes.iter().find(|r| &r.name == fallback) {
            refs.push(backend_ref(gw, fallback_route, refs.len()));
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

/// The cost of a request against a token limit: the tokens it used, known
/// once the response is in.
fn token_cost() -> Value {
    json!({
        "request": {"from": "Number", "number": 0},
        "response": {"from": "Metadata", "metadata": {"namespace": "io.envoy.ai_gateway", "key": "llm_total_token"}},
    })
}

/// Picks a client's requests, by the header with its name.
fn client_selectors(client: &GatewayClient) -> Value {
    json!([{"headers": [{"name": CLIENT_HEADER, "type": "Exact", "value": client.name}]}])
}

/// A global rate limit rule: limit per unit, counting cost (a request
/// without), for the requests selectors pick (all without).
fn limit_rule(limit: i64, unit: &str, cost: Option<Value>, selectors: Option<Value>) -> Value {
    let mut rule = json!({"limit": {"requests": limit, "unit": unit}, "shared": true});
    if let Some(cost) = cost {
        rule["cost"] = cost;
    }
    if let Some(selectors) = selectors {
        rule["clientSelectors"] = selectors;
    }
    rule
}

/// The requests and tokens per minute in limits, for the requests selectors pick.
fn per_minute_rules(limits: &PerMinute, selectors: Option<Value>) -> Vec<Value> {
    let mut rules = Vec::new();
    if let Some(n) = limits.requests_per_minute.filter(|n| *n > 0) {
        rules.push(limit_rule(n, "Minute", None, selectors.clone()));
    }
    if let Some(n) = limits.tokens_per_minute.filter(|n| *n > 0) {
        rules.push(limit_rule(n, "Minute", Some(token_cost()), selectors));
    }
    rules
}

/// Global rate limit rules, or None without limits: monthly tokens per
/// client and in all, then per-minute limits per client and in all.
fn token_limits(cr: &AIStack) -> Option<Vec<Value>> {
    let spec = &cr.spec.gateway;
    let mut rules = Vec::new();
    for client in &spec.clients {
        if let Some(n) = client.monthly_tokens.filter(|n| *n > 0) {
            rules.push(limit_rule(n, "Month", Some(token_cost()), Some(client_selectors(client))));
        }
    }
    if let Some(n) = spec.monthly_tokens.filter(|n| *n > 0) {
        rules.push(limit_rule(n, "Month", Some(token_cost()), None));
    }
    for client in &spec.clients {
        rules.extend(per_minute_rules(&client.per_minute, Some(client_selectors(client))));
    }
    rules.extend(per_minute_rules(&spec.rate_limit, None));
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

