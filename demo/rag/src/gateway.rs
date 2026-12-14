//! The stack's AI gateway: its OpenAI-compatible chat API, as OpenCode uses it.

use std::time::Duration;

use anyhow::{Context, Result, bail};
use bytes::Bytes;
use reqwest::header::{AUTHORIZATION, HeaderMap, HeaderValue};
use serde::Deserialize;
use serde_json::json;

use crate::http::{self, Post, required_env, truncate};

/// OpenCode's configuration: its `sais` provider's baseURL is the gateway's
/// URL when SAIS_GATEWAY_URL is not set, so there is one place to change it.
const OPENCODE_CONFIG: &str = "../opencode/opencode.json";
/// How long one answer may take.
const TIMEOUT: Duration = Duration::from_secs(300);
/// The longest answer, in tokens.
const MAX_TOKENS: u32 = 1024;
/// How much of an answer without choices goes into the error.
const MAX_ERROR_REPLY: usize = 300;

pub struct Gateway {
    chat_url: String,
    headers: HeaderMap,
    http: reqwest::Client,
}

#[derive(Deserialize)]
struct Completion {
    #[serde(default)]
    choices: Vec<Choice>,
}

#[derive(Deserialize)]
struct Choice {
    message: Message,
}

#[derive(Deserialize)]
struct Message {
    #[serde(default)]
    content: Option<String>,
}

/// The part of opencode.json that names the gateway.
#[derive(Deserialize)]
struct OpencodeConfig {
    provider: Providers,
}

#[derive(Deserialize)]
struct Providers {
    sais: Provider,
}

#[derive(Deserialize)]
struct Provider {
    options: ProviderOptions,
}

#[derive(Deserialize)]
struct ProviderOptions {
    #[serde(rename = "baseURL")]
    base_url: String,
}

impl Gateway {
    /// The gateway at SAIS_GATEWAY_URL (or opencode.json's), with key
    /// SAIS_API_KEY, trusting NODE_EXTRA_CA_CERTS as OpenCode does.
    pub fn from_env() -> Result<Gateway> {
        let key = required_env("SAIS_API_KEY")?;
        let base_url = match std::env::var("SAIS_GATEWAY_URL") {
            Ok(url) if !url.is_empty() => url,
            _ => opencode_base_url()?,
        };
        let mut builder = reqwest::Client::builder().timeout(TIMEOUT);
        if let Ok(ca_file) = std::env::var("NODE_EXTRA_CA_CERTS")
            && !ca_file.is_empty()
        {
            builder = builder.tls_certs_merge(platform_ca(&ca_file)?);
        }
        let mut headers = HeaderMap::new();
        headers.insert(
            AUTHORIZATION,
            HeaderValue::from_str(&format!("Bearer {key}"))?,
        );
        Ok(Gateway {
            chat_url: format!("{}/chat/completions", base_url.trim_end_matches('/')),
            headers,
            http: builder.build()?,
        })
    }

    /// The model's answer to `user`, told `system`.
    pub async fn chat(&self, model: String, system: String, user: String) -> Result<String> {
        let request = json!({
            "model": model,
            "temperature": 0,
            "max_tokens": MAX_TOKENS,
            "messages": [
                { "role": "system", "content": system },
                { "role": "user", "content": user },
            ],
        });
        let post = Post {
            url: self.chat_url.clone(),
            headers: self.headers.clone(),
            body: Bytes::from(serde_json::to_vec(&request)?),
        };
        let reply = http::send(self.http.clone(), post).await?;
        let completion: Completion = serde_json::from_slice(&reply.body)?;
        let Some(choice) = completion.choices.into_iter().next() else {
            let body = String::from_utf8_lossy(&reply.body);
            bail!("no choices: {}", truncate(&body, MAX_ERROR_REPLY));
        };
        Ok(choice
            .message
            .content
            .unwrap_or_default()
            .trim()
            .to_string())
    }
}

fn opencode_base_url() -> Result<String> {
    let text = std::fs::read_to_string(OPENCODE_CONFIG)
        .context("the gateway's URL: set SAIS_GATEWAY_URL or run in demo/rag")?;
    let config: OpencodeConfig =
        serde_json::from_str(&text).with_context(|| OPENCODE_CONFIG.to_string())?;
    Ok(config.provider.sais.options.base_url)
}

/// The certificates of the platform's CA, which signs the gateway's.
fn platform_ca(ca_file: &str) -> Result<Vec<reqwest::Certificate>> {
    let pem = std::fs::read(ca_file).with_context(|| ca_file.to_string())?;
    let certificates = reqwest::Certificate::from_pem_bundle(&pem)?;
    if certificates.is_empty() {
        bail!("{ca_file}: no certificates");
    }
    Ok(certificates)
}
