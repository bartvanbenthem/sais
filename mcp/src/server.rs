//! The HTTP side: /mcp for clients with a key, the health checks, /metrics,
//! and the loop that keeps the store ready.

use axum::Router;
use axum::body::Body;
use axum::extract::{Request, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::{any, get};
use rmcp::transport::streamable_http_server::session::never::NeverSessionManager;
use rmcp::transport::streamable_http_server::{StreamableHttpServerConfig, StreamableHttpService};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::time::{Interval, MissedTickBehavior};
use tokio_util::sync::CancellationToken;

use crate::keys::Keys;
use crate::metrics::Metrics;
use crate::store::Store;
use crate::tools::{ClientServer, Tools};

/// The path the MCP endpoint is served at.
pub const PATH: &str = "/mcp";

/// The content type of /metrics.
const OPENMETRICS: &str = "application/openmetrics-text; version=1.0.0; charset=utf-8";

/// How often the store's readiness is checked (and it's prepared again).
const PREPARE_INTERVAL: Duration = Duration::from_secs(10);
/// How often rows stored without an embedding are embedded.
const BACKFILL_INTERVAL: Duration = Duration::from_secs(30);
/// Rows embedded per table per backfill.
const BACKFILL_BATCH: i64 = 64;
/// How often memories past their retention are deleted.
const EXPIRE_INTERVAL: Duration = Duration::from_secs(3600);

type Service = StreamableHttpService<ClientServer, NeverSessionManager>;

struct Api {
    tools: Arc<Tools>,
    keys: Arc<Keys>,
    ready: Box<dyn Fn() -> String + Send + Sync>,
    /// client -> its MCP service.
    servers: Mutex<HashMap<String, Service>>,
    stop: CancellationToken,
}

impl Api {
    fn service(&self, client: &str) -> Service {
        let mut servers = self.servers.lock().unwrap();
        servers.entry(client.to_string()).or_insert_with(|| self.new_service(client)).clone()
    }

    fn new_service(&self, client: &str) -> Service {
        let server = self.tools.server(client);
        // Stateless: any replica answers any request, no session
        // affinity needed. Clients reach it by the Service's name, so
        // no Host allowlist.
        let config = StreamableHttpServerConfig::default()
            .with_legacy_session_mode(false)
            .with_json_response(true)
            .disable_allowed_hosts()
            .with_cancellation_token(self.stop.child_token());
        StreamableHttpService::new(move || Ok(server.clone()), Arc::new(NeverSessionManager::default()), config)
    }
}

/// Serves /mcp to clients with a key (Authorization: Bearer <key>), each
/// with an MCP server of its own tools, plus /healthz and /readyz.
pub fn handler(tools: Arc<Tools>, keys: Arc<Keys>, ready: impl Fn() -> String + Send + Sync + 'static, stop: CancellationToken) -> Router {
    let api = Arc::new(Api { tools, keys, ready: Box::new(ready), servers: Mutex::default(), stop });
    Router::new()
        .route(PATH, any(mcp))
        .route("/healthz", get(|| async { StatusCode::OK }))
        .route("/readyz", get(readyz))
        .with_state(api)
}

/// The key in an Authorization: Bearer header, None without one.
fn bearer_token(headers: &HeaderMap) -> Option<&str> {
    let value = headers.get(header::AUTHORIZATION)?.to_str().ok()?;
    let token = value.strip_prefix("Bearer ").or_else(|| value.strip_prefix("bearer "))?.trim();
    (!token.is_empty()).then_some(token)
}

async fn mcp(State(api): State<Arc<Api>>, req: Request) -> Response {
    // Keys don't expire by themselves: the composition revokes them.
    let Some(client) = bearer_token(req.headers()).and_then(|token| api.keys.client(token)) else {
        return (StatusCode::UNAUTHORIZED, [(header::WWW_AUTHENTICATE, "Bearer")], "invalid token\n").into_response();
    };
    api.service(&client).handle(req).await.map(Body::new)
}

async fn readyz(State(api): State<Arc<Api>>) -> Response {
    let problem = (api.ready)();
    if !problem.is_empty() {
        return (StatusCode::SERVICE_UNAVAILABLE, format!("{problem}\n")).into_response();
    }
    "ok".into_response()
}

/// Serves /metrics.
pub fn metrics_handler(metrics: Arc<Metrics>) -> Router {
    Router::new().route("/metrics", get(serve_metrics)).with_state(metrics)
}

async fn serve_metrics(State(metrics): State<Arc<Metrics>>) -> Response {
    ([(header::CONTENT_TYPE, OPENMETRICS)], metrics.encode()).into_response()
}

/// Keeps the store ready until stop: prepares it until that works (and
/// again when the database stops answering), embeds what was stored without
/// an embedding, and expires old memories.
pub async fn maintain(store: Arc<Store>, metrics: Arc<Metrics>, stop: CancellationToken) {
    let mut prepare = ticker(PREPARE_INTERVAL);
    let mut backfill = ticker(BACKFILL_INTERVAL);
    let mut expire = ticker(EXPIRE_INTERVAL);
    let mut last_problem = "not prepared yet".to_string();
    try_prepare(&store, &metrics, &mut last_problem).await;
    loop {
        tokio::select! {
            _ = stop.cancelled() => return,
            _ = prepare.tick() => keep_prepared(&store, &metrics, &mut last_problem).await,
            _ = backfill.tick() => backfill_embeddings(&store, &metrics).await,
            _ = expire.tick() => expire_memories(&store, &metrics).await,
        }
    }
}

/// Ticks every period, the first one period from now; a late tick delays
/// the next ones rather than bunching them.
fn ticker(period: Duration) -> Interval {
    let mut ticker = tokio::time::interval_at(tokio::time::Instant::now() + period, period);
    ticker.set_missed_tick_behavior(MissedTickBehavior::Delay);
    ticker
}

/// Prepares the store again when it isn't ready or the database stopped answering.
async fn keep_prepared(store: &Store, metrics: &Metrics, last_problem: &mut String) {
    if !store.problem().is_empty() || store.ping().await.is_err() {
        try_prepare(store, metrics, last_problem).await;
    }
}

/// Prepares the store, logging when its problem changes.
async fn try_prepare(store: &Store, metrics: &Metrics, last_problem: &mut String) {
    let problem = match store.prepare().await {
        Ok(()) => String::new(),
        Err(e) => format!("{e:#}"),
    };
    if problem != *last_problem {
        if problem.is_empty() {
            tracing::info!(dims = store.dims(), "ready");
        } else {
            tracing::warn!(problem, "not ready");
        }
        *last_problem = problem.clone();
    }
    metrics.ready.set(problem.is_empty() as i64);
}

/// Embeds rows stored without an embedding, once the store is ready.
async fn backfill_embeddings(store: &Store, metrics: &Metrics) {
    if !store.problem().is_empty() {
        return;
    }
    match store.backfill(BACKFILL_BATCH).await {
        Err(e) => tracing::warn!(error = format!("{e:#}"), "backfilling embeddings"),
        Ok(0) => {}
        Ok(rows) => {
            metrics.backfilled.inc_by(rows as u64);
            tracing::info!(rows, "backfilled embeddings");
        }
    }
}

/// Deletes memories past their retention, once the store is ready.
async fn expire_memories(store: &Store, metrics: &Metrics) {
    if !store.problem().is_empty() {
        return;
    }
    match store.expire().await {
        Err(e) => tracing::warn!(error = format!("{e:#}"), "expiring memories"),
        Ok(0) => {}
        Ok(rows) => {
            metrics.expired.inc_by(rows);
            tracing::info!(rows, "expired memories");
        }
    }
}

#[cfg(test)]
#[path = "server_tests.rs"]
mod tests;
