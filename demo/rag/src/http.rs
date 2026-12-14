//! JSON over HTTP with retries: what the MCP server and the gateway share.

use std::time::Duration;

use anyhow::{Result, bail};
use bytes::Bytes;
use rand::Rng;
use reqwest::header::{CONTENT_TYPE, HeaderMap};

/// How often a request is sent before its error is returned.
const MAX_TRIES: u32 = 5;
/// The longest wait between two tries.
const MAX_BACKOFF: Duration = Duration::from_secs(30);
/// How much of an error response's body goes into the error.
const MAX_ERROR_BODY: usize = 500;

/// A JSON POST, owned so it can be sent again.
pub struct Post {
    pub url: String,
    pub headers: HeaderMap,
    pub body: Bytes,
}

/// A successful response.
pub struct Reply {
    pub content_type: String,
    pub body: Bytes,
}

/// Sends `post`, again after a 429, a 5xx or a connection error, with backoff;
/// other 4xx are returned at once.
pub async fn send(http: reqwest::Client, post: Post) -> Result<Reply> {
    let mut attempt = 0;
    loop {
        let error = match try_once(&http, &post).await {
            Attempt::Done(reply) => return Ok(reply),
            Attempt::Fatal(error) => return Err(error),
            Attempt::Retry(error) => error,
        };
        attempt += 1;
        if attempt == MAX_TRIES {
            return Err(error);
        }
        tokio::time::sleep(backoff(attempt - 1)).await;
    }
}

enum Attempt {
    Done(Reply),
    Retry(anyhow::Error),
    Fatal(anyhow::Error),
}

async fn try_once(http: &reqwest::Client, post: &Post) -> Attempt {
    let request = http
        .post(&post.url)
        .headers(post.headers.clone())
        .header(CONTENT_TYPE, "application/json")
        .body(post.body.clone());
    let response = match request.send().await {
        Ok(response) => response,
        Err(error) if retryable(&error) => return Attempt::Retry(error.into()),
        Err(error) => return Attempt::Fatal(error.into()),
    };
    let status = response.status();
    let content_type = header_text(response.headers(), CONTENT_TYPE);
    let body = match response.bytes().await {
        Ok(body) => body,
        Err(error) => return Attempt::Retry(error.into()),
    };
    if status.is_success() {
        return Attempt::Done(Reply { content_type, body });
    }
    let error = anyhow::anyhow!(
        "{}: HTTP {}: {}",
        post.url,
        status.as_u16(),
        truncate(&String::from_utf8_lossy(&body), MAX_ERROR_BODY)
    );
    if status.as_u16() == 429 || status.is_server_error() {
        Attempt::Retry(error)
    } else {
        Attempt::Fatal(error)
    }
}

/// Whether a request that failed without a response is worth sending again:
/// connection errors and timeouts, not a URL or redirect that is wrong.
fn retryable(error: &reqwest::Error) -> bool {
    error.is_connect() || error.is_timeout() || error.is_request() || error.is_body()
}

/// The wait before try `attempt + 1`: 2^attempt seconds and up to one more,
/// so concurrent workers don't retry in step.
pub fn backoff(attempt: u32) -> Duration {
    let exponential = Duration::from_secs(1 << attempt.min(5));
    let jitter = Duration::from_millis(rand::rng().random_range(0..1000));
    (exponential + jitter).min(MAX_BACKOFF)
}

pub fn header_text(headers: &HeaderMap, name: reqwest::header::HeaderName) -> String {
    let Some(value) = headers.get(name) else {
        return String::new();
    };
    value.to_str().unwrap_or_default().to_string()
}

/// The first `max` bytes of `text` (at a character boundary), with "..." if cut.
pub fn truncate(text: &str, max: usize) -> String {
    if text.len() <= max {
        return text.to_string();
    }
    let mut end = max;
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}...", &text[..end])
}

/// The value of environment variable `name`, which must be set.
pub fn required_env(name: &str) -> Result<String> {
    match std::env::var(name) {
        Ok(value) if !value.is_empty() => Ok(value),
        _ => bail!("{name} is not set (README.md, Setup)"),
    }
}

/// The value of environment variable `name`, or `default`.
pub fn env_or(name: &str, default: &str) -> String {
    match std::env::var(name) {
        Ok(value) if !value.is_empty() => value,
        _ => default.to_string(),
    }
}
