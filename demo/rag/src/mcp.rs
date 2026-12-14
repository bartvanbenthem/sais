//! The MCP server's tools, called as one client: JSON-RPC `tools/call` over
//! streamable HTTP. sais-mcp is stateless, so there is no `initialize` first.

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use anyhow::{Context, Result, anyhow, bail};
use bytes::Bytes;
use reqwest::header::{ACCEPT, AUTHORIZATION, HeaderMap, HeaderValue};
use serde::Deserialize;
use serde::de::DeserializeOwned;
use serde_json::{Value, json};

use crate::http::{self, Post, env_or, required_env, truncate};

/// The port-forward of the company-docs stack's MCP Service (README.md).
const DEFAULT_URL: &str = "http://localhost:8766/mcp";
/// How long one tool call may take, an embedding included.
const TIMEOUT: Duration = Duration::from_secs(300);
/// The MCP protocol version sent with every request.
const PROTOCOL_VERSION: &str = "2025-06-18";
/// How much of an undecodable reply goes into the error.
const MAX_ERROR_REPLY: usize = 300;

pub struct McpClient {
    url: String,
    headers: HeaderMap,
    http: reqwest::Client,
    next_id: AtomicU64,
}

/// A JSON-RPC response to `tools/call`.
#[derive(Deserialize)]
struct RpcResponse {
    error: Option<RpcError>,
    result: Option<ToolResult>,
}

#[derive(Deserialize)]
struct RpcError {
    message: String,
}

#[derive(Deserialize)]
struct ToolResult {
    #[serde(default, rename = "isError")]
    is_error: bool,
    #[serde(rename = "structuredContent")]
    structured_content: Option<Value>,
    #[serde(default)]
    content: Vec<TextContent>,
}

#[derive(Deserialize)]
struct TextContent {
    #[serde(default)]
    text: String,
}

impl McpClient {
    /// The client of COMPANY_KB_URL with key COMPANY_KB_KEY.
    pub fn from_env() -> Result<McpClient> {
        let key = required_env("COMPANY_KB_KEY")?;
        let url = env_or("COMPANY_KB_URL", DEFAULT_URL);
        let http = reqwest::Client::builder().timeout(TIMEOUT).build()?;
        McpClient::new(url, key, http)
    }

    pub fn new(url: String, key: String, http: reqwest::Client) -> Result<McpClient> {
        let mut headers = HeaderMap::new();
        headers.insert(
            AUTHORIZATION,
            HeaderValue::from_str(&format!("Bearer {key}"))?,
        );
        headers.insert(
            ACCEPT,
            HeaderValue::from_static("application/json, text/event-stream"),
        );
        headers.insert(
            "mcp-protocol-version",
            HeaderValue::from_static(PROTOCOL_VERSION),
        );
        Ok(McpClient {
            url,
            headers,
            http,
            next_id: AtomicU64::new(1),
        })
    }

    /// Calls `tool` with `arguments` and decodes its structured result.
    pub async fn call<T: DeserializeOwned>(
        &self,
        tool: &'static str,
        arguments: Value,
    ) -> Result<T> {
        let request = json!({
            "jsonrpc": "2.0",
            "id": self.next_id.fetch_add(1, Ordering::Relaxed),
            "method": "tools/call",
            "params": { "name": tool, "arguments": arguments },
        });
        let post = Post {
            url: self.url.clone(),
            headers: self.headers.clone(),
            body: Bytes::from(serde_json::to_vec(&request)?),
        };
        let reply = http::send(self.http.clone(), post).await?;
        let message = rpc_message(&reply.content_type, &reply.body);
        let result = tool_result(tool, message)?;
        serde_json::from_value(result).with_context(|| format!("{tool}: the result"))
    }
}

/// The JSON-RPC message of a reply: the body, or the first `data:` line of
/// an event stream, in case the server streams after all.
fn rpc_message(content_type: &str, body: &[u8]) -> Vec<u8> {
    if !content_type.contains("text/event-stream") {
        return body.to_vec();
    }
    let text = String::from_utf8_lossy(body);
    for line in text.lines() {
        if let Some(data) = line.strip_prefix("data:") {
            return data.as_bytes().to_vec();
        }
    }
    Vec::new()
}

/// The tool's structured result; else its first text, which servers fill
/// with the same JSON.
fn tool_result(tool: &str, message: Vec<u8>) -> Result<Value> {
    let response: RpcResponse = serde_json::from_slice(&message).map_err(|error| {
        let reply = truncate(&String::from_utf8_lossy(&message), MAX_ERROR_REPLY);
        anyhow!("{tool}: {error}: {reply}")
    })?;
    if let Some(error) = response.error {
        bail!("{tool}: {}", error.message);
    }
    let Some(result) = response.result else {
        bail!("{tool}: no result");
    };
    let texts: Vec<String> = result
        .content
        .into_iter()
        .map(|content| content.text)
        .collect();
    if result.is_error {
        bail!("{tool}: {}", texts.join(" "));
    }
    if let Some(structured) = result.structured_content {
        return Ok(structured);
    }
    let Some(first) = texts.first() else {
        bail!("{tool}: an empty result");
    };
    serde_json::from_str(first).with_context(|| format!("{tool}: the result"))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::AtomicUsize;

    use axum::http::{HeaderMap as AxumHeaders, StatusCode, header};
    use axum::response::{IntoResponse, Response};
    use axum::routing::post;
    use axum::{Json, Router};

    use super::*;

    /// A JSON-RPC reply of the fake server.
    #[derive(Clone)]
    struct Canned {
        content_type: &'static str,
        body: String,
        /// 429s before the reply.
        throttled: usize,
    }

    const ADDED: &str =
        r#"{"jsonrpc":"2.0","id":1,"result":{"structuredContent":{"id":"7","embedded":true}}}"#;

    /// An MCP server that answers `add_document` of content "c" with `canned`.
    async fn fake_server(canned: Canned) -> String {
        let calls = Arc::new(AtomicUsize::new(0));
        let handler = move |headers: AxumHeaders, Json(request): Json<Value>| {
            let canned = canned.clone();
            let calls = calls.clone();
            async move { answer(headers, request, canned, calls) }
        };
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/mcp", listener.local_addr().unwrap());
        let router = Router::new().route("/mcp", post(handler));
        tokio::spawn(async move { axum::serve(listener, router).await });
        url
    }

    fn answer(
        headers: AxumHeaders,
        request: Value,
        canned: Canned,
        calls: Arc<AtomicUsize>,
    ) -> Response {
        let authorized = headers
            .get(header::AUTHORIZATION)
            .is_some_and(|value| value == "Bearer k");
        if !authorized {
            return (StatusCode::UNAUTHORIZED, "unauthorized").into_response();
        }
        if calls.fetch_add(1, Ordering::Relaxed) < canned.throttled {
            return (StatusCode::TOO_MANY_REQUESTS, "slow down").into_response();
        }
        assert_eq!(request["method"], "tools/call");
        assert_eq!(request["params"]["name"], "add_document");
        assert_eq!(request["params"]["arguments"]["content"], "c");
        ([(header::CONTENT_TYPE, canned.content_type)], canned.body).into_response()
    }

    #[derive(Deserialize)]
    struct Added {
        id: String,
    }

    async fn add(canned: Canned, key: &str) -> Result<Added> {
        let url = fake_server(canned).await;
        let client = McpClient::new(url, key.to_string(), reqwest::Client::new()).unwrap();
        client.call("add_document", json!({ "content": "c" })).await
    }

    fn json_reply(body: &str) -> Canned {
        Canned {
            content_type: "application/json",
            body: body.to_string(),
            throttled: 0,
        }
    }

    #[tokio::test]
    async fn the_structured_result_is_decoded() {
        assert_eq!(add(json_reply(ADDED), "k").await.unwrap().id, "7");
    }

    #[tokio::test]
    async fn a_text_result_is_decoded_too() {
        let body = r#"{"jsonrpc":"2.0","id":1,"result":{"content":[{"type":"text","text":"{\"id\":\"8\"}"}]}}"#;
        assert_eq!(add(json_reply(body), "k").await.unwrap().id, "8");
    }

    #[tokio::test]
    async fn an_event_stream_is_read() {
        let body = format!("event: message\ndata: {ADDED}\n\n");
        let canned = Canned {
            content_type: "text/event-stream",
            body,
            throttled: 0,
        };
        assert_eq!(add(canned, "k").await.unwrap().id, "7");
    }

    #[tokio::test]
    async fn a_429_is_retried() {
        let canned = Canned {
            throttled: 1,
            ..json_reply(ADDED)
        };
        assert_eq!(add(canned, "k").await.unwrap().id, "7");
    }

    #[tokio::test]
    async fn a_tool_error_is_an_error() {
        let body = r#"{"jsonrpc":"2.0","id":1,"result":{"isError":true,"content":[{"type":"text","text":"unknown tool"}]}}"#;
        let error = add(json_reply(body), "k").await.err().unwrap();
        assert!(error.to_string().contains("unknown tool"), "{error}");
    }

    #[tokio::test]
    async fn a_json_rpc_error_is_an_error() {
        let body = r#"{"jsonrpc":"2.0","id":1,"error":{"code":-32602,"message":"bad params"}}"#;
        let error = add(json_reply(body), "k").await.err().unwrap();
        assert!(error.to_string().contains("bad params"), "{error}");
    }

    #[tokio::test]
    async fn a_401_is_not_retried() {
        let started = std::time::Instant::now();
        let error = add(json_reply(ADDED), "wrong").await.err().unwrap();
        assert!(error.to_string().contains("HTTP 401"), "{error}");
        assert!(started.elapsed() < Duration::from_secs(1), "retried");
    }
}
