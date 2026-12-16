//! The model, through the stack's gateway: OpenAI chat completions with
//! tool calls, at OPENAI_BASE_URL with the agent's key OPENAI_API_KEY.

use std::time::Duration;

use anyhow::{Context, Result, bail};
use rand::Rng;
use reqwest::header::{AUTHORIZATION, CONTENT_TYPE, HeaderMap, HeaderValue};
use serde::Deserialize;
use serde_json::{Value, json};

use crate::output::truncate;

/// How long one model call may take.
const TIMEOUT: Duration = Duration::from_secs(600);
/// The longest answer of one call, in tokens.
const MAX_COMPLETION_TOKENS: u32 = 8192;
/// How often a call is sent before its error is returned.
const MAX_TRIES: u32 = 5;
/// The longest wait between two tries.
const MAX_BACKOFF: Duration = Duration::from_secs(60);
/// How much of an error response goes into the error.
const MAX_ERROR_BODY: usize = 500;

pub struct Model {
    url: String,
    model: String,
    headers: HeaderMap,
    http: reqwest::Client,
}

/// One answer: text, tool calls, or both.
#[derive(Clone, Debug, Default, Deserialize)]
pub struct Answer {
    #[serde(default)]
    pub content: Option<String>,
    #[serde(default)]
    pub tool_calls: Vec<ToolCall>,
}

#[derive(Clone, Debug, Deserialize)]
pub struct ToolCall {
    pub id: String,
    pub function: FunctionCall,
}

#[derive(Clone, Debug, Deserialize)]
pub struct FunctionCall {
    pub name: String,
    /// JSON, as the model wrote it: possibly not valid.
    #[serde(default)]
    pub arguments: String,
}

#[derive(Deserialize)]
struct Completion {
    #[serde(default)]
    choices: Vec<Choice>,
    #[serde(default)]
    usage: Usage,
}

#[derive(Deserialize)]
struct Choice {
    message: Answer,
}

#[derive(Default, Deserialize)]
struct Usage {
    #[serde(default)]
    total_tokens: u64,
}

/// An answer and what it cost.
pub struct Turn {
    pub answer: Answer,
    pub tokens: u64,
}

impl Model {
    /// The gateway at OPENAI_BASE_URL with key OPENAI_API_KEY.
    pub fn from_env(model: String) -> Result<Model> {
        let base_url = required_env("OPENAI_BASE_URL")?;
        let key = required_env("OPENAI_API_KEY")?;
        let mut headers = HeaderMap::new();
        headers.insert(AUTHORIZATION, HeaderValue::from_str(&format!("Bearer {key}"))?);
        headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
        Ok(Model {
            url: format!("{}/chat/completions", base_url.trim_end_matches('/')),
            model,
            headers,
            http: reqwest::Client::builder().timeout(TIMEOUT).build()?,
        })
    }

    /// The model's next turn after `messages`, offered `tools`.
    pub async fn complete(&self, messages: &[Value], tools: &[Value]) -> Result<Turn> {
        let request = json!({
            "model": self.model,
            "messages": messages,
            "tools": tools,
            "tool_choice": "auto",
            "temperature": 0,
            "max_tokens": MAX_COMPLETION_TOKENS,
        });
        let body = serde_json::to_vec(&request)?;
        let reply = self.send(body).await?;
        let completion: Completion = serde_json::from_slice(&reply).context("the model's answer")?;
        let Some(choice) = completion.choices.into_iter().next() else {
            bail!("no choices: {}", truncate(&String::from_utf8_lossy(&reply), MAX_ERROR_BODY));
        };
        Ok(Turn { answer: choice.message, tokens: completion.usage.total_tokens })
    }

    /// Sends the request, again after a 429, a 5xx or a connection error,
    /// with backoff; other errors are returned at once.
    async fn send(&self, body: Vec<u8>) -> Result<bytes::Bytes> {
        let mut attempt = 0;
        loop {
            let error = match self.try_once(body.clone()).await {
                Attempt::Done(reply) => return Ok(reply),
                Attempt::Fatal(error) => return Err(error),
                Attempt::Retry(error) => error,
            };
            attempt += 1;
            if attempt == MAX_TRIES {
                return Err(error);
            }
            tracing::warn!(attempt, %error, "model call failed, trying again");
            tokio::time::sleep(backoff(attempt - 1)).await;
        }
    }

    async fn try_once(&self, body: Vec<u8>) -> Attempt {
        let request = self.http.post(&self.url).headers(self.headers.clone()).body(body);
        let response = match request.send().await {
            Ok(response) => response,
            Err(error) if error.is_connect() || error.is_timeout() || error.is_request() => return Attempt::Retry(error.into()),
            Err(error) => return Attempt::Fatal(error.into()),
        };
        let status = response.status();
        let body = match response.bytes().await {
            Ok(body) => body,
            Err(error) => return Attempt::Retry(error.into()),
        };
        if status.is_success() {
            return Attempt::Done(body);
        }
        let error = anyhow::anyhow!("gateway: HTTP {}: {}", status.as_u16(), truncate(&String::from_utf8_lossy(&body), MAX_ERROR_BODY));
        if status.as_u16() == 429 || status.is_server_error() { Attempt::Retry(error) } else { Attempt::Fatal(error) }
    }
}

enum Attempt {
    Done(bytes::Bytes),
    Retry(anyhow::Error),
    Fatal(anyhow::Error),
}

/// The wait before try `attempt + 1`: 2^attempt seconds and up to one more.
fn backoff(attempt: u32) -> Duration {
    let exponential = Duration::from_secs(1 << attempt.min(6));
    let jitter = Duration::from_millis(rand::rng().random_range(0..1000));
    (exponential + jitter).min(MAX_BACKOFF)
}

/// The value of environment variable `name`, which must be set.
pub fn required_env(name: &str) -> Result<String> {
    match std::env::var(name) {
        Ok(value) if !value.is_empty() => Ok(value),
        _ => bail!("{name} is not set"),
    }
}

/// The assistant message that goes back into the conversation.
pub fn assistant_message(answer: &Answer) -> Value {
    let mut message = json!({"role": "assistant", "content": answer.content.clone().unwrap_or_default()});
    if !answer.tool_calls.is_empty() {
        let calls: Vec<Value> = answer
            .tool_calls
            .iter()
            .map(|call| json!({"id": call.id, "type": "function", "function": {"name": call.function.name, "arguments": call.function.arguments}}))
            .collect();
        message["tool_calls"] = json!(calls);
    }
    message
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decodes_a_tool_call_answer() {
        let reply = r#"{"choices":[{"message":{"role":"assistant","content":null,"tool_calls":[{"id":"c1","type":"function","function":{"name":"read_file","arguments":"{\"path\": \"README.md\"}"}}]}}],"usage":{"total_tokens":170}}"#;
        let completion: Completion = serde_json::from_str(reply).unwrap();
        assert_eq!(completion.usage.total_tokens, 170);
        let answer = &completion.choices[0].message;
        assert_eq!(answer.tool_calls[0].function.name, "read_file");
        let message = assistant_message(answer);
        assert_eq!(message["tool_calls"][0]["id"], "c1");
        assert_eq!(message["content"], "");
    }

    #[test]
    fn backs_off_up_to_a_limit() {
        assert!(backoff(0) < Duration::from_secs(3));
        assert_eq!(backoff(20), MAX_BACKOFF);
    }
}
