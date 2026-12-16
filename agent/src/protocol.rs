//! The sandbox protocol: one JSON request line, one JSON response line, per
//! connection on a Unix socket in a volume the two containers share.
//!
//! The harness treats every response as untrusted: the sandbox runs whatever
//! the model asked for, so a response is read with a size limit and parsed
//! as data, never acted on beyond passing it to the model or `git apply`.

use std::path::PathBuf;

use anyhow::{Context, Result, bail};
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncBufRead, AsyncBufReadExt, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufReader};
use tokio::net::UnixStream;

/// The socket in the pod's shared run volume.
pub const DEFAULT_SOCKET: &str = "/sais/run/sandbox.sock";
/// The longest request line: a write_file of a large file.
pub const MAX_REQUEST_BYTES: u64 = 8 * 1024 * 1024;
/// The longest response line: a diff of the whole run.
pub const MAX_RESPONSE_BYTES: u64 = 16 * 1024 * 1024;

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum Request {
    /// Lines `offset..offset+limit` (1-based) of a file.
    ReadFile { path: String, offset: Option<usize>, limit: Option<usize> },
    /// Creates or replaces a file (and its directories).
    WriteFile { path: String, content: String },
    /// Replaces the one occurrence of `old_text`.
    EditFile { path: String, old_text: String, new_text: String },
    /// `sh -c command` in the workspace, stdout and stderr together.
    Run { command: String, timeout_seconds: u64, max_output_bytes: usize },
    /// Every change since the clone, as a binary git patch.
    Diff,
    Ping,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq)]
pub struct Response {
    pub ok: bool,
    /// The result, or what went wrong.
    pub output: String,
    /// A command's exit code (none: killed or timed out).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exit_code: Option<i32>,
}

impl Response {
    pub fn ok(output: impl Into<String>) -> Self {
        Self { ok: true, output: output.into(), exit_code: None }
    }

    pub fn error(output: impl Into<String>) -> Self {
        Self { ok: false, output: output.into(), exit_code: None }
    }
}

/// Sends `request` to the sandbox at `socket`; its response.
pub async fn call(socket: PathBuf, request: Request) -> Result<Response> {
    let stream = UnixStream::connect(&socket).await.with_context(|| format!("the sandbox at {}", socket.display()))?;
    let (read, mut write) = stream.into_split();
    write_message(&mut write, &request).await?;
    read_message(&mut BufReader::new(read), MAX_RESPONSE_BYTES).await
}

/// Reads one line of at most `max` bytes and decodes it.
pub async fn read_message<R, T>(reader: &mut R, max: u64) -> Result<T>
where
    R: AsyncBufRead + Unpin,
    T: for<'de> Deserialize<'de>,
{
    let mut line = Vec::new();
    let mut limited = reader.take(max + 1);
    limited.read_until(b'\n', &mut line).await?;
    if line.len() as u64 > max {
        bail!("message longer than {max} bytes");
    }
    if line.is_empty() {
        bail!("connection closed before a message");
    }
    Ok(serde_json::from_slice(&line)?)
}

/// Writes `message` as one line.
pub async fn write_message<W, T>(writer: &mut W, message: &T) -> Result<()>
where
    W: AsyncWrite + Unpin,
    T: Serialize,
{
    let mut line = serde_json::to_vec(message)?;
    line.push(b'\n');
    writer.write_all(&line).await?;
    writer.flush().await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::BufReader;

    #[tokio::test]
    async fn round_trips_a_request() {
        let request = Request::EditFile { path: "a.rs".into(), old_text: "x".into(), new_text: "y\n".into() };
        let mut buffer = Vec::new();
        write_message(&mut buffer, &request).await.unwrap();
        let decoded: Request = read_message(&mut BufReader::new(&buffer[..]), MAX_REQUEST_BYTES).await.unwrap();
        assert_eq!(decoded, request);
    }

    #[tokio::test]
    async fn refuses_a_message_over_the_limit() {
        let mut buffer = Vec::new();
        write_message(&mut buffer, &Response::ok("x".repeat(100))).await.unwrap();
        let result: Result<Response> = read_message(&mut BufReader::new(&buffer[..]), 50).await;
        assert!(result.is_err());
    }
}
