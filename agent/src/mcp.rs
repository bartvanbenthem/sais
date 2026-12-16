//! MCP servers of SAIS stacks (sais-mcp), as one client with the agent's
//! key: JSON-RPC `tools/list` and `tools/call` over streamable HTTP.
//! sais-mcp is stateless, so there is no `initialize` first.

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use anyhow::{Context, Result, anyhow, bail};
use reqwest::header::{ACCEPT, AUTHORIZATION, CONTENT_TYPE, HeaderMap, HeaderValue};
use serde::Deserialize;
use serde_json::{Value, json};

use crate::config::McpServer;
use crate::model::required_env;
use crate::output::truncate;

/// How long one call may take, an embedding included.
const TIMEOUT: Duration = Duration::from_secs(120);
/// The MCP protocol version sent with every request.
const PROTOCOL_VERSION: &str = "2025-06-18";
/// The longest reply read from a server.
const MAX_REPLY_BYTES: usize = 4 * 1024 * 1024;
/// How much of an error reply goes into the error.
const MAX_ERROR_REPLY: usize = 300;

pub struct McpClient {
    /// The prefix of its tools' names.
    pub name: String,
    url: String,
    headers: HeaderMap,
    http: reqwest::Client,
    next_id: AtomicU64,
}

/// A tool a server offers.
#[derive(Clone, Debug, Deserialize)]
pub struct Tool {
    pub name: String,
    #[serde(default)]
    pub description: String,
    #[serde(rename = "inputSchema", default = "empty_schema")]
    pub input_schema: Value,
}

fn empty_schema() -> Value {
    json!({"type": "object", "properties": {}})
}

#[derive(Deserialize)]
struct RpcResponse {
    error: Option<RpcError>,
    result: Option<Value>,
}

#[derive(Deserialize)]
struct RpcError {
    message: String,
}

#[derive(Deserialize)]
struct ToolList {
    #[serde(default)]
    tools: Vec<Tool>,
}

#[derive(Deserialize)]
struct ToolResult {
    #[serde(default, rename = "isError")]
    is_error: bool,
    #[serde(default)]
    content: Vec<Content>,
    #[serde(rename = "structuredContent")]
    structured_content: Option<Value>,
}

#[derive(Deserialize)]
struct Content {
    #[serde(default)]
    text: String,
}

impl McpClient {
    pub fn new(server: &McpServer) -> Result<McpClient> {
        let key = required_env(&server.key_env)?;
        let mut headers = HeaderMap::new();
        headers.insert(AUTHORIZATION, HeaderValue::from_str(&format!("Bearer {key}"))?);
        headers.insert(ACCEPT, HeaderValue::from_static("application/json, text/event-stream"));
        headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
        headers.insert("mcp-protocol-version", HeaderValue::from_static(PROTOCOL_VERSION));
        Ok(McpClient {
            name: server.name.clone(),
            url: server.url.clone(),
            headers,
            http: reqwest::Client::builder().timeout(TIMEOUT).build()?,
            next_id: AtomicU64::new(1),
        })
    }

    /// The tools this client may call.
    pub async fn list_tools(&self) -> Result<Vec<Tool>> {
        let result = self.rpc("tools/list", json!({})).await?;
        let list: ToolList = serde_json::from_value(result).context("tools/list")?;
        Ok(list.tools)
    }

    /// Calls `tool`; its text for the model. A tool's own error is text too,
    /// for the model to read; a failed request is an error.
    pub async fn call(&self, tool: &str, arguments: Value) -> Result<String> {
        let result = self.rpc("tools/call", json!({"name": tool, "arguments": arguments})).await?;
        let result: ToolResult = serde_json::from_value(result).with_context(|| format!("{tool}: the result"))?;
        let mut text = match result.structured_content {
            Some(structured) => serde_json::to_string_pretty(&structured)?,
            None => result.content.into_iter().map(|content| content.text).collect::<Vec<_>>().join("\n"),
        };
        if result.is_error {
            text = format!("error: {text}");
        }
        Ok(text)
    }

    async fn rpc(&self, method: &str, params: Value) -> Result<Value> {
        let request = json!({
            "jsonrpc": "2.0",
            "id": self.next_id.fetch_add(1, Ordering::Relaxed),
            "method": method,
            "params": params,
        });
        let response = self.http.post(&self.url).headers(self.headers.clone()).json(&request).send().await?;
        let status = response.status();
        let content_type = response.headers().get(CONTENT_TYPE).and_then(|value| value.to_str().ok()).unwrap_or("").to_string();
        let body = response.bytes().await?;
        if body.len() > MAX_REPLY_BYTES {
            bail!("{}: {method}: a reply of more than {MAX_REPLY_BYTES} bytes", self.name);
        }
        if !status.is_success() {
            bail!("{}: {method}: HTTP {}: {}", self.name, status.as_u16(), truncate(&String::from_utf8_lossy(&body), MAX_ERROR_REPLY));
        }
        let message = rpc_message(&content_type, &body);
        let response: RpcResponse = serde_json::from_slice(&message)
            .with_context(|| format!("{}: {method}: {}", self.name, truncate(&String::from_utf8_lossy(&message), MAX_ERROR_REPLY)))?;
        if let Some(error) = response.error {
            bail!("{}: {method}: {}", self.name, error.message);
        }
        response.result.ok_or_else(|| anyhow!("{}: {method}: no result", self.name))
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
            return data.trim().as_bytes().to_vec();
        }
    }
    Vec::new()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_the_message_of_an_event_stream() {
        let body = b"event: message\ndata: {\"result\":{}}\n\n";
        assert_eq!(rpc_message("text/event-stream", body), b"{\"result\":{}}");
        assert_eq!(rpc_message("application/json", b"{}"), b"{}");
    }

    #[test]
    fn a_tool_without_a_schema_takes_an_object() {
        let tool: Tool = serde_json::from_value(json!({"name": "search"})).unwrap();
        assert_eq!(tool.input_schema["type"], "object");
    }
}
