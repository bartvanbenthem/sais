//! The MCP tools, and an MCP server per client holding only the tools it
//! may call.

use anyhow::{Result, anyhow, bail};
use rmcp::handler::server::common::{schema_for_output, schema_for_type};
use rmcp::model::{
    CallToolRequestParams, CallToolResponse, CallToolResult, ContentBlock, Implementation, InitializeResult,
    ListToolsResult, PaginatedRequestParams, ServerCapabilities, Tool, ToolAnnotations,
};
use rmcp::service::RequestContext;
use rmcp::{ErrorData as McpError, RoleServer, ServerHandler};
use schemars::JsonSchema;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use std::future::Future;
use std::sync::Arc;
use std::time::{Duration, Instant};

use crate::config::*;
use crate::embed::{BoxFuture, truncate};
use crate::metrics::{Audit, AuditRecord, Metrics};
use crate::store::{Document, MemoryItem, Ranked, SNIPPET, Store, Stored};

/// What the tools need from the store (a fake in tests).
pub trait Backend: Send + Sync {
    fn problem(&self) -> String;
    fn search(&self, query: String, k: i64, filter: Map<String, Value>) -> BoxFuture<'_, Result<Ranked<Document>>>;
    fn fetch(&self, id: String) -> BoxFuture<'_, Result<Option<Document>>>;
    fn add_document(&self, document: Document) -> BoxFuture<'_, Result<Stored<String>>>;
    fn delete_document(&self, id: String) -> BoxFuture<'_, Result<bool>>;
    fn remember(&self, client: String, content: String, tags: Vec<String>) -> BoxFuture<'_, Result<Stored<i64>>>;
    fn recall(&self, client: String, query: String, k: i64, tags: Vec<String>) -> BoxFuture<'_, Result<Ranked<MemoryItem>>>;
    fn forget(&self, client: String, id: i64) -> BoxFuture<'_, Result<bool>>;
}

impl Backend for Store {
    fn problem(&self) -> String {
        Store::problem(self)
    }
    fn search(&self, query: String, k: i64, filter: Map<String, Value>) -> BoxFuture<'_, Result<Ranked<Document>>> {
        Box::pin(Store::search(self, query, k, filter))
    }
    fn fetch(&self, id: String) -> BoxFuture<'_, Result<Option<Document>>> {
        Box::pin(Store::fetch(self, id))
    }
    fn add_document(&self, document: Document) -> BoxFuture<'_, Result<Stored<String>>> {
        Box::pin(Store::add_document(self, document))
    }
    fn delete_document(&self, id: String) -> BoxFuture<'_, Result<bool>> {
        Box::pin(Store::delete_document(self, id))
    }
    fn remember(&self, client: String, content: String, tags: Vec<String>) -> BoxFuture<'_, Result<Stored<i64>>> {
        Box::pin(Store::remember(self, client, content, tags))
    }
    fn recall(&self, client: String, query: String, k: i64, tags: Vec<String>) -> BoxFuture<'_, Result<Ranked<MemoryItem>>> {
        Box::pin(Store::recall(self, client, query, k, tags))
    }
    fn forget(&self, client: String, id: i64) -> BoxFuture<'_, Result<bool>> {
        Box::pin(Store::forget(self, client, id))
    }
}

// Limits on what a call may send.
/// Bytes in a search or recall query.
const MAX_QUERY: usize = 4000;
/// Bytes in a document's content.
const MAX_DOCUMENT: usize = 200_000;
/// Bytes in a memory.
const MAX_MEMORY: usize = 20_000;
/// Tags on a memory, or in a recall.
const MAX_TAGS: usize = 20;
/// Bytes in one tag.
const MAX_TAG_LEN: usize = 100;
/// Hits a call may ask for.
pub const MAX_LIMIT: i64 = MAX_TOP_K;
/// Memories a recall returns unless it asks for another number.
const DEFAULT_RECALL_LIMIT: i64 = 10;
/// Bytes of a failed call's error in its audit line.
const MAX_AUDIT_ERROR: usize = 300;

#[derive(Debug, Deserialize, JsonSchema)]
pub struct SearchIn {
    /// What to look for, in natural language or keywords
    pub query: String,
    /// How many hits, 1 to 50; the server's topK by default
    #[serde(default)]
    pub limit: i64,
    /// Only documents whose metadata contains this JSON object, e.g. {"team": "support"}
    #[serde(default)]
    pub filter: Map<String, Value>,
}

#[derive(Debug, Serialize, Deserialize, JsonSchema)]
pub struct SearchOut {
    pub results: Vec<Document>,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub warning: String,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct FetchIn {
    /// A document id from search
    pub id: String,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct AddDocumentIn {
    /// The document's text
    pub content: String,
    /// A title, searched along with the content
    #[serde(default)]
    pub title: String,
    /// Where it comes from, e.g. a URL or file path
    #[serde(default)]
    pub source: String,
    /// JSON object to filter searches on
    #[serde(default)]
    pub metadata: Map<String, Value>,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct AddOut {
    pub id: String,
    /// false when the embeddings model was down; it is embedded later.
    pub embedded: bool,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct DeleteDocumentIn {
    /// The document's id
    pub id: String,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct DeletedOut {
    pub deleted: bool,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct RememberIn {
    /// What to remember: a fact, preference, decision or outcome, self-contained
    pub content: String,
    /// Labels to recall it by, e.g. ["preference", "customer:acme"]
    #[serde(default)]
    pub tags: Vec<String>,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct RememberOut {
    pub id: i64,
    pub embedded: bool,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct RecallIn {
    /// What to recall; empty for the most recent memories
    #[serde(default)]
    pub query: String,
    /// How many, 1 to 50 (default 10)
    #[serde(default)]
    pub limit: i64,
    /// Only memories with any of these tags
    #[serde(default)]
    pub tags: Vec<String>,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct RecallOut {
    pub memories: Vec<MemoryItem>,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub warning: String,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct ForgetIn {
    /// The memory's id, from recall
    pub id: i64,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct ForgetOut {
    pub forgotten: bool,
}

/// Builds the MCP server of each client: the tools it may call.
pub struct Tools {
    cfg: Config,
    backend: Arc<dyn Backend>,
    metrics: Arc<Metrics>,
    audit: Audit,
    version: String,
}

/// A tool's output, and what its audit line records: hits returned or
/// rows changed, and the document or memory it concerns.
struct Outcome<Out> {
    output: Out,
    results: Option<i64>,
    id: String,
}

/// What a tool's work failed with, and the audit's id for it.
struct Failed {
    err: anyhow::Error,
    id: String,
}

impl Failed {
    /// A failure concerning the document or memory id.
    fn about(id: &str, err: anyhow::Error) -> Self {
        Failed { err, id: id.to_string() }
    }
}

impl From<anyhow::Error> for Failed {
    fn from(err: anyhow::Error) -> Self {
        Failed { err, id: String::new() }
    }
}

type ToolResult<Out> = std::result::Result<Outcome<Out>, Failed>;

fn limit(n: i64, def: i64) -> i64 {
    if n <= 0 { def } else { n.min(MAX_LIMIT) }
}

fn check_not_empty(field: &str, s: &str) -> Result<()> {
    if s.trim().is_empty() {
        bail!("{field} is empty");
    }
    Ok(())
}

fn check_len(field: &str, s: &str, max: usize) -> Result<()> {
    if s.len() > max {
        bail!("{field} is {} bytes; at most {max}", s.len());
    }
    Ok(())
}

fn check_tags(tags: &[String]) -> Result<()> {
    if tags.len() > MAX_TAGS {
        bail!("{} tags; at most {MAX_TAGS}", tags.len());
    }
    if tags.iter().any(|t| t.is_empty() || t.len() > MAX_TAG_LEN) {
        bail!("a tag is 1 to {MAX_TAG_LEN} characters");
    }
    Ok(())
}

fn id_string(id: i64) -> String {
    if id == 0 { String::new() } else { id.to_string() }
}

/// A tool's definition: its input and output schemas from In and Out.
fn definition<In: JsonSchema + 'static, Out: JsonSchema + 'static>(name: &'static str, title: &str, description: String,
    annotations: ToolAnnotations) -> Tool {
    Tool::new(name, description, schema_for_type::<In>())
        .with_title(title)
        .with_raw_output_schema(schema_for_output::<Out>())
        .with_annotations(annotations)
}

/// The tool's result for the client, recording how it went in record.
fn respond<Out: Serialize>(result: ToolResult<Out>, record: &mut AuditRecord) -> CallToolResult {
    match result {
        Ok(Outcome { output, results, id }) => {
            record.results = results;
            record.id = id;
            record.outcome = "ok".into();
            CallToolResult::structured(serde_json::to_value(output).unwrap_or_default())
        }
        Err(Failed { err, id }) => {
            let msg = format!("{err:#}");
            record.id = id;
            record.outcome = "error".into();
            record.error = truncate(&msg, MAX_AUDIT_ERROR);
            CallToolResult::error(vec![ContentBlock::text(msg)])
        }
    }
}

impl Tools {
    pub fn new(cfg: Config, backend: Arc<dyn Backend>, metrics: Arc<Metrics>, audit: Audit, version: &str) -> Tools {
        Tools { cfg, backend, metrics, audit, version: version.into() }
    }

    /// The MCP server for client: its tools, and nothing else.
    pub fn server(self: &Arc<Self>, client: &str) -> ClientServer {
        ClientServer { tools: self.clone(), client: client.into(), allowed: self.cfg.client_tools(client) }
    }

    fn instructions(&self, allowed: &[&str]) -> String {
        let mut text = format!("MCP server {} of SAIS project {}.", self.cfg.server, self.cfg.namespace);
        if allowed.contains(&TOOL_SEARCH) {
            text.push_str(" Search the project's knowledge base before answering from general knowledge, and cite the source of what you use.");
        }
        if allowed.contains(&TOOL_RECALL) {
            text.push_str(" Recall memories at the start of a task; remember what will matter in later conversations (preferences, decisions, outcomes), never secrets.");
        }
        if allowed.is_empty() {
            text.push_str(" This client may call no tools.");
        }
        text
    }

    /// The definitions of the tools in allowed, in the order of ALL_TOOLS.
    fn definitions(&self, allowed: &[&str]) -> Vec<Tool> {
        let mode = &self.cfg.retrieval.mode;
        let scope = if self.cfg.memory.scope == SCOPE_SHARED {
            "shared by every client of this server"
        } else {
            "your own: other clients don't see them"
        };
        let read_only = ToolAnnotations::new().read_only(true).open_world(false);
        let writes = ToolAnnotations::new().destructive(false).open_world(false);
        let deletes = ToolAnnotations::new().destructive(true).idempotent(true).open_world(false);
        let all = [
            definition::<SearchIn, SearchOut>(TOOL_SEARCH, "Search the knowledge base", format!(
                "Searches the project's documents ({mode} search) and returns the best hits, best first, each with an id, \
                title, source and the first {SNIPPET} characters of its content. Use fetch for a whole document."),
                read_only.clone()),
            definition::<FetchIn, Document>(TOOL_FETCH, "Fetch a document", "Returns a whole document by the id search gave.".into(),
                read_only.clone()),
            definition::<AddDocumentIn, AddOut>(TOOL_ADD_DOCUMENT, "Add a document",
                "Adds a document to the knowledge base, searchable right away. Split long texts into sections of a few \
                paragraphs, one document each, with the same source.".into(), writes.clone()),
            definition::<DeleteDocumentIn, DeletedOut>(TOOL_DELETE_DOCUMENT, "Delete a document",
                "Removes a document from the knowledge base.".into(), deletes.clone()),
            definition::<RememberIn, RememberOut>(TOOL_REMEMBER, "Remember", format!(
                "Stores a memory for later conversations: one self-contained fact, preference, decision or outcome per call. \
                Memories are {scope}."), writes),
            definition::<RecallIn, RecallOut>(TOOL_RECALL, "Recall", format!(
                "Returns the memories most relevant to a query, best first, or the most recent ones without a query. \
                Memories are {scope}."), read_only),
            definition::<ForgetIn, ForgetOut>(TOOL_FORGET, "Forget",
                "Deletes a memory by its id (from recall), e.g. when it is wrong or outdated.".into(), deletes),
        ];
        all.into_iter().filter(|t| allowed.contains(&t.name.as_ref())).collect()
    }

    /// Runs a tool's work with what every call gets: readiness, metrics and
    /// the audit line.
    async fn call<In, Out, F, Fut>(&self, tool: &str, client: &str, args: Map<String, Value>, work: F) -> CallToolResult
    where
        In: DeserializeOwned,
        Out: Serialize,
        F: FnOnce(In) -> Fut,
        Fut: Future<Output = ToolResult<Out>>,
    {
        let started = Instant::now();
        let time = chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::AutoSi, true);
        let result = self.run(args, work).await;
        let mut record = AuditRecord { time, client: client.into(), tool: tool.into(), ..Default::default() };
        let response = respond(result, &mut record);
        self.record(record, started.elapsed());
        response
    }

    /// Runs work on the call's arguments, once the store is ready.
    async fn run<In, Out, F, Fut>(&self, args: Map<String, Value>, work: F) -> ToolResult<Out>
    where
        In: DeserializeOwned,
        F: FnOnce(In) -> Fut,
        Fut: Future<Output = ToolResult<Out>>,
    {
        let problem = self.backend.problem();
        if !problem.is_empty() {
            return Err(anyhow!("the server isn't ready: {problem}").into());
        }
        let input = serde_json::from_value::<In>(Value::Object(args)).map_err(|e| anyhow!("invalid arguments: {e}"))?;
        work(input).await
    }

    /// Counts a finished call and writes its audit line.
    fn record(&self, mut record: AuditRecord, elapsed: Duration) {
        let tool = record.tool.as_str();
        record.duration_ms = elapsed.as_millis() as i64;
        self.metrics.call(tool, &record.client, &record.outcome).inc();
        Metrics::tool(&self.metrics.duration, tool).observe(elapsed.as_secs_f64());
        if let Some(hits) = record.results.filter(|_| tool == TOOL_SEARCH || tool == TOOL_RECALL) {
            Metrics::tool(&self.metrics.results, tool).observe(hits as f64);
        }
        self.audit.write(record);
    }

    async fn dispatch(&self, client: &str, tool: &str, args: Map<String, Value>) -> CallToolResult {
        match tool {
            TOOL_SEARCH => self.call(tool, client, args, |input| self.search(input)).await,
            TOOL_FETCH => self.call(tool, client, args, |input| self.fetch(input)).await,
            TOOL_ADD_DOCUMENT => self.call(tool, client, args, |input| self.add_document(input)).await,
            TOOL_DELETE_DOCUMENT => self.call(tool, client, args, |input| self.delete_document(input)).await,
            TOOL_REMEMBER => self.call(tool, client, args, |input| self.remember(client.to_string(), input)).await,
            TOOL_RECALL => self.call(tool, client, args, |input| self.recall(client.to_string(), input)).await,
            TOOL_FORGET => self.call(tool, client, args, |input| self.forget(client.to_string(), input)).await,
            _ => unreachable!("dispatch of an unknown tool {tool}"),
        }
    }

    async fn search(&self, input: SearchIn) -> ToolResult<SearchOut> {
        check_not_empty("query", &input.query)?;
        check_len("query", &input.query, MAX_QUERY)?;
        let k = limit(input.limit, self.cfg.retrieval.top_k);
        let filtered = !input.filter.is_empty();
        let Ranked { hits, warning } = self.backend.search(input.query, k, input.filter).await?;
        let results = Some(hits.len() as i64);
        let warning = search_warning(warning, filtered, hits.len());
        Ok(Outcome { output: SearchOut { results: hits, warning }, results, id: String::new() })
    }

    async fn fetch(&self, input: FetchIn) -> ToolResult<Document> {
        let id = input.id;
        let found = self.backend.fetch(id.clone()).await.map_err(|err| Failed::about(&id, err))?;
        let Some(document) = found else {
            return Err(Failed::about(&id, anyhow!("no document {id:?}")));
        };
        Ok(Outcome { output: document, results: Some(1), id })
    }

    async fn add_document(&self, input: AddDocumentIn) -> ToolResult<AddOut> {
        check_not_empty("content", &input.content)?;
        check_len("content", &input.content, MAX_DOCUMENT)?;
        let document = Document {
            content: input.content,
            title: input.title,
            source: input.source,
            metadata: input.metadata,
            ..Default::default()
        };
        let Stored { id, embedded } = self.backend.add_document(document).await?;
        Ok(Outcome { output: AddOut { id: id.clone(), embedded }, results: Some(1), id })
    }

    async fn delete_document(&self, input: DeleteDocumentIn) -> ToolResult<DeletedOut> {
        let id = input.id;
        let deleted = self.backend.delete_document(id.clone()).await.map_err(|err| Failed::about(&id, err))?;
        Ok(Outcome { output: DeletedOut { deleted }, results: Some(deleted as i64), id })
    }

    async fn remember(&self, client: String, input: RememberIn) -> ToolResult<RememberOut> {
        check_not_empty("content", &input.content)?;
        check_len("content", &input.content, MAX_MEMORY)?;
        check_tags(&input.tags)?;
        let Stored { id, embedded } = self.backend.remember(client, input.content, input.tags).await?;
        Ok(Outcome { output: RememberOut { id, embedded }, results: Some(1), id: id_string(id) })
    }

    async fn recall(&self, client: String, input: RecallIn) -> ToolResult<RecallOut> {
        check_len("query", &input.query, MAX_QUERY)?;
        check_tags(&input.tags)?;
        let k = limit(input.limit, DEFAULT_RECALL_LIMIT);
        let Ranked { hits, warning } = self.backend.recall(client, input.query, k, input.tags).await?;
        let results = Some(hits.len() as i64);
        Ok(Outcome { output: RecallOut { memories: hits, warning }, results, id: String::new() })
    }

    async fn forget(&self, client: String, input: ForgetIn) -> ToolResult<ForgetOut> {
        let id = id_string(input.id);
        let forgotten = self.backend.forget(client, input.id).await.map_err(|err| Failed::about(&id, err))?;
        Ok(Outcome { output: ForgetOut { forgotten }, results: Some(forgotten as i64), id })
    }
}

/// One client's MCP server.
#[derive(Clone)]
pub struct ClientServer {
    tools: Arc<Tools>,
    client: String,
    allowed: Vec<&'static str>,
}

impl ServerHandler for ClientServer {
    fn get_info(&self) -> InitializeResult {
        let t = &self.tools;
        InitializeResult::new(ServerCapabilities::builder().enable_tools().build())
            .with_server_info(Implementation::new("sais-mcp", &t.version).with_title(format!("SAIS: {}", t.cfg.server)))
            .with_instructions(t.instructions(&self.allowed))
    }

    async fn list_tools(
        &self,
        _request: Option<PaginatedRequestParams>,
        _context: RequestContext<RoleServer>,
    ) -> std::result::Result<ListToolsResult, McpError> {
        Ok(ListToolsResult { tools: self.tools.definitions(&self.allowed), ..Default::default() })
    }

    async fn call_tool(
        &self,
        request: CallToolRequestParams,
        _context: RequestContext<RoleServer>,
    ) -> std::result::Result<CallToolResponse, McpError> {
        // A tool it may not call doesn't exist for it.
        let Some(tool) = self.allowed.iter().find(|t| **t == request.name) else {
            return Err(McpError::invalid_params(format!("unknown tool {:?}", request.name), None));
        };
        let args = request.arguments.unwrap_or_default();
        Ok(self.tools.dispatch(&self.client, tool, args).await.into())
    }
}

/// A search's warning, and why a filtered search found nothing: an agent
/// that guessed a metadata key otherwise reads "no documents" as the answer.
fn search_warning(warning: String, filtered: bool, hits: usize) -> String {
    if !filtered || hits > 0 {
        return warning;
    }
    let hint = "no documents match the filter: documents may not have that metadata; search again without a filter";
    if warning.is_empty() { hint.to_string() } else { format!("{warning}; {hint}") }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_empty_filtered_search_says_to_drop_the_filter() {
        assert!(search_warning(String::new(), true, 0).contains("without a filter"));
        assert_eq!(search_warning(String::new(), true, 3), "");
        assert_eq!(search_warning(String::new(), false, 0), "");
        assert!(search_warning("full-text only".into(), true, 0).starts_with("full-text only; "));
    }
}
