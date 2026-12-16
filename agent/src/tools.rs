//! The agent's tools: the workspace's, served by the sandbox, and the MCP
//! tools of the stacks it may use, named `<stack>__<tool>`.
//!
//! A tool's output is for the model: errors are output too (the model reads
//! them and tries something else), and everything is capped to the run's
//! maxOutputBytes, since it all goes back into the conversation.

use std::path::PathBuf;

use anyhow::Result;
use serde::Deserialize;
use serde_json::{Value, json};
use tracing::info;

use crate::config::Limits;
use crate::mcp::McpClient;
use crate::output::{cap, truncate};
use crate::protocol::{self, Request};

/// The longest name a model API takes for a tool.
const MAX_TOOL_NAME: usize = 64;
/// How much of a call's arguments goes into the audit log.
const MAX_LOGGED_ARGUMENTS: usize = 300;
/// What separates a stack from its tool in an MCP tool's name.
const MCP_SEPARATOR: &str = "__";

/// What a tool call produced, for the model.
pub struct ToolOutput {
    pub ok: bool,
    pub text: String,
}

impl ToolOutput {
    fn error(text: impl Into<String>) -> Self {
        Self { ok: false, text: text.into() }
    }
}

/// An MCP tool as the model knows it.
struct McpTool {
    /// The name the model calls: `<stack>__<tool>`.
    exposed: String,
    /// The index of its server in `Toolbox::servers`.
    server: usize,
    /// Its name on the server.
    name: String,
}

pub struct Toolbox {
    socket: PathBuf,
    limits: Limits,
    servers: Vec<McpClient>,
    mcp_tools: Vec<McpTool>,
    definitions: Vec<Value>,
}

impl Toolbox {
    /// The workspace's tools, and those of every MCP server in `servers`.
    pub async fn new(socket: PathBuf, limits: Limits, servers: Vec<McpClient>) -> Result<Toolbox> {
        let mut definitions = workspace_tools();
        let mut mcp_tools = Vec::new();
        for (index, server) in servers.iter().enumerate() {
            for tool in server.list_tools().await? {
                let exposed = mcp_tool_name(&server.name, &tool.name);
                definitions.push(function(&exposed, &format!("[{}] {}", server.name, tool.description), tool.input_schema));
                mcp_tools.push(McpTool { exposed, server: index, name: tool.name });
            }
        }
        Ok(Toolbox { socket, limits, servers, mcp_tools, definitions })
    }

    /// The tools, as the model API describes them.
    pub fn definitions(&self) -> &[Value] {
        &self.definitions
    }

    /// Calls tool `name` with the model's `arguments` (JSON text).
    pub async fn call(&self, name: &str, arguments: &str) -> ToolOutput {
        info!(tool = name, arguments = %truncate(arguments, MAX_LOGGED_ARGUMENTS), "tool call");
        let parsed: Value = match serde_json::from_str(if arguments.trim().is_empty() { "{}" } else { arguments }) {
            Ok(parsed) => parsed,
            Err(error) => return ToolOutput::error(format!("the arguments aren't JSON: {error}")),
        };
        let output = match self.mcp_tools.iter().find(|tool| tool.exposed == name) {
            Some(tool) => self.call_mcp(tool, parsed).await,
            None => self.call_workspace(name, parsed).await,
        };
        info!(tool = name, ok = output.ok, bytes = output.text.len(), "tool result");
        ToolOutput { ok: output.ok, text: cap(&output.text, self.limits.max_output_bytes) }
    }

    async fn call_mcp(&self, tool: &McpTool, arguments: Value) -> ToolOutput {
        match self.servers[tool.server].call(&tool.name, arguments).await {
            Ok(text) => ToolOutput { ok: !text.starts_with("error: "), text },
            Err(error) => ToolOutput::error(format!("{error:#}")),
        }
    }

    async fn call_workspace(&self, name: &str, arguments: Value) -> ToolOutput {
        let request = match workspace_request(name, arguments, &self.limits) {
            Ok(request) => request,
            Err(error) => return ToolOutput::error(error),
        };
        match protocol::call(self.socket.clone(), request).await {
            Ok(response) => ToolOutput { ok: response.ok, text: with_exit_code(response.output, response.exit_code) },
            Err(error) => ToolOutput::error(format!("the sandbox didn't answer: {error:#}")),
        }
    }
}

#[derive(Deserialize)]
struct ReadFileArgs {
    path: String,
    offset: Option<usize>,
    limit: Option<usize>,
}

#[derive(Deserialize)]
struct WriteFileArgs {
    path: String,
    content: String,
}

#[derive(Deserialize)]
struct EditFileArgs {
    path: String,
    old_text: String,
    new_text: String,
}

#[derive(Deserialize)]
struct RunCommandArgs {
    command: String,
    timeout_seconds: Option<u64>,
}

/// The sandbox request for workspace tool `name`.
fn workspace_request(name: &str, arguments: Value, limits: &Limits) -> Result<Request, String> {
    let request = match name {
        "read_file" => {
            let args: ReadFileArgs = decode(arguments)?;
            Request::ReadFile { path: args.path, offset: args.offset, limit: args.limit }
        }
        "write_file" => {
            let args: WriteFileArgs = decode(arguments)?;
            Request::WriteFile { path: args.path, content: args.content }
        }
        "edit_file" => {
            let args: EditFileArgs = decode(arguments)?;
            Request::EditFile { path: args.path, old_text: args.old_text, new_text: args.new_text }
        }
        "run_command" => {
            let args: RunCommandArgs = decode(arguments)?;
            let timeout = args.timeout_seconds.unwrap_or(limits.command_timeout_seconds).min(limits.command_timeout_seconds);
            Request::Run { command: args.command, timeout_seconds: timeout, max_output_bytes: limits.max_output_bytes }
        }
        other => return Err(format!("there is no tool {other}")),
    };
    Ok(request)
}

fn decode<T: for<'de> Deserialize<'de>>(arguments: Value) -> Result<T, String> {
    serde_json::from_value(arguments).map_err(|error| format!("the arguments don't fit the tool: {error}"))
}

fn with_exit_code(output: String, exit_code: Option<i32>) -> String {
    match exit_code {
        Some(code) => format!("{output}\n[exit code {code}]"),
        None => output,
    }
}

/// `<stack>__<tool>`, in the characters and length model APIs take.
fn mcp_tool_name(server: &str, tool: &str) -> String {
    let mut name = String::new();
    for character in format!("{server}{MCP_SEPARATOR}{tool}").chars() {
        let allowed = character.is_ascii_alphanumeric() || character == '_' || character == '-';
        name.push(if allowed { character } else { '_' });
    }
    name.chars().take(MAX_TOOL_NAME).collect()
}

fn function(name: &str, description: &str, parameters: Value) -> Value {
    json!({"type": "function", "function": {"name": name, "description": description, "parameters": parameters}})
}

/// The workspace's tools.
fn workspace_tools() -> Vec<Value> {
    vec![
        function(
            "read_file",
            "Read a text file of the workspace, with line numbers. Paths are relative to the workspace.",
            json!({"type": "object", "properties": {
                "path": {"type": "string"},
                "offset": {"type": "integer", "description": "The first line, from 1"},
                "limit": {"type": "integer", "description": "How many lines (default 2000)"},
            }, "required": ["path"]}),
        ),
        function(
            "write_file",
            "Create or replace a file of the workspace with the content given.",
            json!({"type": "object", "properties": {
                "path": {"type": "string"},
                "content": {"type": "string"},
            }, "required": ["path", "content"]}),
        ),
        function(
            "edit_file",
            "Replace one exact occurrence of old_text in a file with new_text. old_text must occur exactly once: include enough surrounding lines.",
            json!({"type": "object", "properties": {
                "path": {"type": "string"},
                "old_text": {"type": "string"},
                "new_text": {"type": "string"},
            }, "required": ["path", "old_text", "new_text"]}),
        ),
        function(
            "run_command",
            "Run a shell command (sh -c) in the workspace: build, test, search (grep, find), git status and diff. Output is stdout and stderr together, cut when long. Nothing runs in the background after it returns.",
            json!({"type": "object", "properties": {
                "command": {"type": "string"},
                "timeout_seconds": {"type": "integer", "description": "At most the run's command timeout"},
            }, "required": ["command"]}),
        ),
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

    fn limits() -> Limits {
        Limits { max_steps: 1, max_tokens: 1, command_timeout_seconds: 60, max_output_bytes: 100 }
    }

    #[test]
    fn names_mcp_tools_as_model_apis_take_them() {
        assert_eq!(mcp_tool_name("company-docs", "search"), "company-docs__search");
        assert_eq!(mcp_tool_name("a.b", "c d"), "a_b__c_d");
        assert_eq!(mcp_tool_name(&"x".repeat(80), "y").len(), MAX_TOOL_NAME);
    }

    #[test]
    fn caps_the_command_timeout_at_the_runs() {
        let request = workspace_request("run_command", json!({"command": "make", "timeout_seconds": 9999}), &limits()).unwrap();
        assert_eq!(request, Request::Run { command: "make".into(), timeout_seconds: 60, max_output_bytes: 100 });
    }

    #[test]
    fn explains_bad_arguments_to_the_model() {
        assert!(workspace_request("read_file", json!({}), &limits()).unwrap_err().contains("don't fit"));
        assert!(workspace_request("rm_rf", json!({}), &limits()).unwrap_err().contains("no tool"));
    }
}
