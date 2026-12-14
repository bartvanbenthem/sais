//! The documents and memories in PostgreSQL.

use anyhow::{Context, Result, anyhow, bail};
use regex::Regex;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use sqlx::postgres::{PgArguments, PgConnectOptions, PgPool, PgPoolOptions, PgRow};
use sqlx::types::Json;
use sqlx::{Arguments, Row};
use std::str::FromStr;
use std::sync::{Arc, LazyLock, Mutex};
use std::time::{Duration, Instant};

use crate::config::{Columns, Config, MODE_TEXT, MODE_VECTOR, SCOPE_CLIENT, SCOPE_SHARED};
use crate::embed::Embedder;

/// One search hit or fetched document.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct Document {
    pub id: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub title: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub source: String,
    pub content: String,
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub metadata: Map<String, Value>,
    /// Higher is better (reciprocal rank fusion, or one ranking's).
    #[serde(default, skip_serializing_if = "is_zero")]
    pub score: f64,
    /// Content was cut for the hit list; fetch has all of it.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub truncated: bool,
}

/// One memory.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct MemoryItem {
    pub id: i64,
    pub content: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tags: Vec<String>,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub client: String,
    pub created_at: chrono::DateTime<chrono::Utc>,
    #[serde(default, skip_serializing_if = "is_zero")]
    pub score: f64,
}

fn is_zero(f: &f64) -> bool {
    *f == 0.0
}

/// Ranked hits, best first, and why a ranking was left out ("" when none was).
#[derive(Debug)]
pub struct Ranked<T> {
    pub hits: Vec<T>,
    pub warning: String,
}

/// What a write stored: its id, and whether it has its embedding yet (false
/// when the model couldn't be reached: the backfill embeds it later).
#[derive(Debug)]
pub struct Stored<Id> {
    pub id: Id,
    pub embedded: bool,
}

/// The database here is a replica (a standby site's).
#[derive(Debug)]
pub struct ReadOnly;

impl std::fmt::Display for ReadOnly {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("this site's database is a read-only replica (the standby site); writes go to the active site")
    }
}

impl std::error::Error for ReadOnly {}

/// How much of a document's content a search hit carries.
pub const SNIPPET: i64 = 1500;

/// How many rows each ranking contributes before fusion, per hit wanted.
const CANDIDATES: i64 = 4;

/// Reciprocal rank fusion's constant: a hit's score is the sum over
/// rankings of 1/(RRF_K + rank).
const RRF_K: i64 = 60;

/// Serializes the replicas' DDL (pg_advisory_lock): "sais".
const LOCK_ID: i64 = 0x6261736973;

/// Connections the server keeps to the database at most.
const MAX_CONNECTIONS: u32 = 10;

/// How long a query waits for a free connection.
const ACQUIRE_TIMEOUT: Duration = Duration::from_secs(10);

/// How long whether the database is a replica is taken as known.
const RECOVERY_CHECK: Duration = Duration::from_secs(10);

/// A documents or memories table as the SQL refers to it, its identifiers
/// quoted, its columns prefixed with the alias d.
#[derive(Debug, Clone, Default)]
pub(crate) struct Table {
    /// Quoted schema.table.
    pub name: String,
    /// d."col", or "" for none.
    pub id: String,
    pub content: String,
    pub title: String,
    pub source: String,
    pub metadata: String,
    pub embed: String,
    /// regconfig literal.
    pub text_config: String,
    // Unquoted, for the catalog and index names.
    pub schema_name: String,
    pub table_name: String,
    pub embed_col: String,
    pub cfg_id: String,
    pub title_col: String,
    pub content_col: String,
}

pub(crate) fn quote(id: &str) -> String {
    format!("\"{}\"", id.replace('"', "\"\""))
}

impl Table {
    fn new(qualified: &str, cols: &Columns, text_config: &str) -> Table {
        let (schema, name) = qualified.split_once('.').unwrap_or((qualified, ""));
        let col = |c: &str| if c.is_empty() { String::new() } else { format!("d.{}", quote(c)) };
        Table {
            name: format!("{}.{}", quote(schema), quote(name)),
            id: col(&cols.id),
            content: col(&cols.content),
            title: col(&cols.title),
            source: col(&cols.source),
            metadata: col(&cols.metadata),
            embed: col(&cols.embedding),
            text_config: format!("'{text_config}'::regconfig"),
            schema_name: schema.into(),
            table_name: name.into(),
            embed_col: cols.embedding.clone(),
            cfg_id: text_config.into(),
            title_col: cols.title.clone(),
            content_col: cols.content.clone(),
        }
    }

    /// The full-text vector of a row (alias d): title and content.
    pub fn fts(&self) -> String {
        self.fts_of("d.")
    }

    /// fts with the columns qualified by prefix: "" for an index
    /// expression, which the planner matches to the query's whatever the alias.
    fn fts_of(&self, prefix: &str) -> String {
        let content = format!("{prefix}{}", quote(&self.content_col));
        if !self.title_col.is_empty() {
            return format!("to_tsvector({}, coalesce({prefix}{}, '') || ' ' || coalesce({content}, ''))",
                self.text_config, quote(&self.title_col));
        }
        format!("to_tsvector({}, coalesce({content}, ''))", self.text_config)
    }
}

#[derive(Default)]
struct State {
    /// Why the store isn't ready, "" when it is.
    problem: String,
    /// Dimensions of the vectors in the tables; 0 without embeddings.
    dims: usize,
    /// The documents' id column type, for $n::type (fetch).
    doc_id: String,
    recovery_at: Option<Instant>,
    in_recovery: bool,
}

pub struct Store {
    pub(crate) pool: PgPool,
    pub(crate) cfg: Config,
    pub(crate) embed: Arc<dyn Embedder>,
    pub(crate) docs: Table,
    pub(crate) mems: Table,
    state: Mutex<State>,
}

/// Numbered query parameters: add returns the placeholder ($n) that goes
/// into the SQL.
#[derive(Default)]
struct Args {
    args: PgArguments,
    count: usize,
}

impl Args {
    fn add<'q, T>(&mut self, value: T) -> String
    where
        T: sqlx::Encode<'q, sqlx::Postgres> + sqlx::Type<sqlx::Postgres> + Send + 'q,
    {
        self.args.add(value).expect("encoding a query parameter");
        self.count += 1;
        format!("${}", self.count)
    }
}

pub(crate) fn vector_literal(v: &[f32]) -> String {
    let parts: Vec<String> = v.iter().map(f32::to_string).collect();
    format!("[{}]", parts.join(","))
}

/// The CTE "h" (id, score) of table's rows matching where_, best first: by
/// vector distance to vector, by full-text rank of query, or both fused by
/// reciprocal rank. vector None leaves the vector ranking out, query "" the
/// text one; with neither it returns "".
fn ranked(table: &Table, args: &mut Args, query: &str, vector: Option<&[f32]>, limit: i64, where_: &str) -> String {
    let where_ = if where_.is_empty() { "true" } else { where_ };
    let mut ctes = vec![];
    let mut rankings = vec![];
    let limit = args.add(limit);
    if let Some(vector) = vector.filter(|_| !table.embed.is_empty()) {
        ctes.push(format!(
            "v AS (SELECT id, row_number() OVER (ORDER BY dist) AS r FROM (\n  SELECT {} AS id, {} <=> {}::vector AS dist FROM {} d WHERE {} IS NOT NULL AND {where_} ORDER BY dist LIMIT {limit}) s)",
            table.id, table.embed, args.add(vector_literal(vector)), table.name, table.embed));
        rankings.push("v");
    }
    if !query.trim().is_empty() {
        ctes.push(format!(
            "f AS (SELECT id, row_number() OVER (ORDER BY rank DESC) AS r FROM (\n  SELECT {} AS id, ts_rank_cd({}, q) AS rank FROM {} d, websearch_to_tsquery({}, {}) q WHERE {} @@ q AND {where_} ORDER BY rank DESC LIMIT {limit}) s)",
            table.id, table.fts(), table.name, table.text_config, args.add(query.to_string()), table.fts()));
        rankings.push("f");
    }
    let fused = match rankings.len() {
        0 => return String::new(),
        1 => format!("h AS (SELECT id, 1.0 / ({RRF_K} + r) AS score FROM {})", rankings[0]),
        _ => format!("h AS (SELECT coalesce(v.id, f.id) AS id, coalesce(1.0 / ({RRF_K} + v.r), 0) + coalesce(1.0 / ({RRF_K} + f.r), 0) AS score\n  FROM v FULL JOIN f ON v.id = f.id)"),
    };
    ctes.push(fused);
    format!("WITH {}", ctes.join(",\n"))
}

/// The columns recall selects, before the score.
const MEMORY_COLUMNS: &str = "d.id, d.content, d.tags, d.client, d.created_at";

/// The most recent memories matching where_.
fn recent_memories_sql(table: &Table, args: &mut Args, where_: &str, k: i64) -> String {
    let where_ = if where_.is_empty() { "true" } else { where_ };
    format!("SELECT {MEMORY_COLUMNS}, 0::float8 FROM {} d WHERE {where_} ORDER BY d.created_at DESC LIMIT {}", table.name, args.add(k))
}

/// The memories matching where_ that rank best for query (and vector).
fn ranked_memories_sql(table: &Table, args: &mut Args, query: &str, vector: Option<&[f32]>, where_: &str, k: i64) -> String {
    let with = ranked(table, args, query, vector, k * CANDIDATES, where_);
    format!("{with}\nSELECT {MEMORY_COLUMNS}, h.score::float8 FROM h JOIN {} d ON d.id = h.id ORDER BY h.score DESC LIMIT {}", table.name, args.add(k))
}

/// HNSW indexes vectors up to this many dimensions; bigger ones are
/// searched without an index.
const MAX_HNSW_DIMENSIONS: usize = 2000;

/// The embedding column of a CREATE TABLE, "" without embeddings.
fn vector_column(table: &Table, dims: usize) -> String {
    if table.embed.is_empty() { String::new() } else { format!(",\n  {} vector({dims})", quote(&table.embed_col)) }
}

/// The full-text index, and the embedding column and its index.
fn search_indexes(table: &Table, dims: usize) -> Vec<String> {
    let mut stmts = vec![format!("CREATE INDEX IF NOT EXISTS {} ON {} USING gin (({}))",
        quote(&format!("{}_fts_{}", table.table_name, table.cfg_id)), table.name, table.fts_of(""))];
    if table.embed.is_empty() {
        return stmts;
    }
    // A vector column takes the embedding later, too (embeddings.model set afterwards).
    stmts.push(format!("ALTER TABLE {} ADD COLUMN IF NOT EXISTS {} vector({dims})", table.name, quote(&table.embed_col)));
    if dims <= MAX_HNSW_DIMENSIONS {
        stmts.push(format!("CREATE INDEX IF NOT EXISTS {} ON {} USING hnsw ({} vector_cosine_ops)",
            quote(&format!("{}_embedding", table.table_name)), table.name, quote(&table.embed_col)));
    }
    stmts
}

/// The documents table the server owns, and its indexes.
fn documents_ddl(table: &Table, dims: usize) -> Vec<String> {
    let mut stmts = vec![
        format!("CREATE SCHEMA IF NOT EXISTS {}", quote(&table.schema_name)),
        format!("CREATE TABLE IF NOT EXISTS {} (
  id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  title text,
  source text,
  content text NOT NULL,
  metadata jsonb NOT NULL DEFAULT '{{}}',
  created_at timestamptz NOT NULL DEFAULT now(){}
)", table.name, vector_column(table, dims)),
    ];
    stmts.extend(search_indexes(table, dims));
    stmts.push(format!("CREATE INDEX IF NOT EXISTS {} ON {} USING gin (metadata jsonb_path_ops)",
        quote(&format!("{}_metadata", table.table_name)), table.name));
    stmts
}

/// The memories table, and its indexes.
fn memories_ddl(table: &Table, dims: usize) -> Vec<String> {
    let mut stmts = vec![
        format!("CREATE SCHEMA IF NOT EXISTS {}", quote(&table.schema_name)),
        format!("CREATE TABLE IF NOT EXISTS {} (
  id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  client text NOT NULL,
  content text NOT NULL,
  tags text[] NOT NULL DEFAULT '{{}}',
  created_at timestamptz NOT NULL DEFAULT now(){}
)", table.name, vector_column(table, dims)),
    ];
    stmts.extend(search_indexes(table, dims));
    stmts.push(format!("CREATE INDEX IF NOT EXISTS {} ON {} (client, created_at DESC)",
        quote(&format!("{}_client", table.table_name)), table.name));
    stmts
}

static SQL_TYPE: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"^[a-z][a-z0-9 _]*(\([0-9, ]+\))?$").unwrap());

fn or_null(expr: &str, typ: &str) -> String {
    if expr.is_empty() { format!("NULL::{typ}") } else { expr.to_string() }
}

fn jsonb_of(expr: &str) -> String {
    if expr.is_empty() { String::new() } else { format!("{expr}::jsonb") }
}

fn nullable(s: &str) -> Option<String> {
    (!s.is_empty()).then(|| s.to_string())
}

fn metadata(row: &PgRow, i: usize) -> Result<Map<String, Value>> {
    let m: Option<Json<Value>> = row.try_get(i)?;
    Ok(match m {
        Some(Json(Value::Object(m))) => m,
        _ => Map::new(),
    })
}

/// A search hit, from the columns search selects.
fn search_hit(row: &PgRow) -> Result<Document> {
    Ok(Document {
        id: row.try_get(0)?,
        title: row.try_get::<Option<String>, _>(1)?.unwrap_or_default(),
        source: row.try_get::<Option<String>, _>(2)?.unwrap_or_default(),
        content: row.try_get(3)?,
        truncated: row.try_get(4)?,
        metadata: metadata(row, 5)?,
        score: row.try_get(6)?,
    })
}

/// A whole document, from the columns fetch selects.
fn fetched_document(row: &PgRow) -> Result<Document> {
    Ok(Document {
        id: row.try_get(0)?,
        title: row.try_get::<Option<String>, _>(1)?.unwrap_or_default(),
        source: row.try_get::<Option<String>, _>(2)?.unwrap_or_default(),
        content: row.try_get(3)?,
        metadata: metadata(row, 4)?,
        ..Default::default()
    })
}

/// A memory, from MEMORY_COLUMNS and the score.
fn memory_item(row: &PgRow) -> Result<MemoryItem> {
    Ok(MemoryItem {
        id: row.try_get(0)?,
        content: row.try_get(1)?,
        tags: row.try_get(2)?,
        client: row.try_get(3)?,
        created_at: row.try_get(4)?,
        score: row.try_get(5)?,
    })
}

/// A query's vector for the vector ranking, None when it's left out, and
/// why when the model couldn't be reached.
struct QueryVector {
    vector: Option<Vec<f32>>,
    warning: String,
}

impl QueryVector {
    fn none() -> Self {
        QueryVector { vector: None, warning: String::new() }
    }

    fn text_only(error: &str) -> Self {
        QueryVector { vector: None, warning: format!("embeddings unavailable, full-text results only: {error}") }
    }
}

impl Store {
    /// Connects (lazily); prepare readies the tables.
    pub fn new(url: &str, cfg: Config, embed: Arc<dyn Embedder>) -> Result<Store> {
        let opts = PgConnectOptions::from_str(url).context("DATABASE_URL")?.application_name("sais-mcp");
        let pool = PgPoolOptions::new()
            .max_connections(MAX_CONNECTIONS)
            .acquire_timeout(ACQUIRE_TIMEOUT)
            .connect_lazy_with(opts);
        let mut docs = Table::new(&cfg.retrieval.table, &cfg.retrieval.columns, &cfg.retrieval.text_search_config);
        let mut mems = Table::new(&cfg.memory.table,
            &Columns { id: "id".into(), content: "content".into(), embedding: "embedding".into(), ..Default::default() },
            &cfg.retrieval.text_search_config);
        if !cfg.embeds() {
            mems.embed.clear();
            mems.embed_col.clear();
            if cfg.retrieval.own {
                docs.embed.clear();
                docs.embed_col.clear();
            }
        }
        let state = State { problem: "not prepared yet".into(), ..Default::default() };
        Ok(Store { pool, cfg, embed, docs, mems, state: Mutex::new(state) })
    }

    pub async fn close(&self) {
        self.pool.close().await;
    }

    /// Why the store can't serve yet, "" once it can.
    pub fn problem(&self) -> String {
        self.state.lock().unwrap().problem.clone()
    }

    /// The embeddings' dimensions, 0 without.
    pub fn dims(&self) -> usize {
        self.state.lock().unwrap().dims
    }

    /// The database answers.
    pub async fn ping(&self) -> Result<()> {
        sqlx::query("SELECT 1").execute(&self.pool).await?;
        Ok(())
    }

    /// Checks the database and creates the server's own tables and indexes
    /// (on the primary; a replica gets them through replication). Called
    /// until it succeeds; its error is also problem.
    pub async fn prepare(&self) -> Result<()> {
        let out = self.try_prepare().await;
        self.state.lock().unwrap().problem = match &out {
            Ok(()) => String::new(),
            Err(e) => format!("{e:#}"),
        };
        out
    }

    async fn try_prepare(&self) -> Result<()> {
        self.ping().await.context("can't reach the database")?;
        let cfg = &self.cfg;
        let needs_vector = cfg.embeds() && (cfg.memory.enabled || (cfg.retrieval.enabled && !self.docs.embed.is_empty()));
        if needs_vector {
            self.check_vector_extension().await?;
        }
        let replica = self.read_only().await?;
        let dims = if needs_vector { self.vector_dims().await? } else { 0 };
        if !replica {
            self.create_tables(dims).await?;
        }
        if cfg.retrieval.enabled {
            self.check_documents(replica).await?;
        }
        if cfg.memory.enabled && replica {
            self.exists(&self.mems).await.map_err(|e| anyhow!("{e} (waiting for the primary to create it)"))?;
        }
        self.state.lock().unwrap().dims = dims;
        Ok(())
    }

    async fn check_vector_extension(&self) -> Result<()> {
        let installed: bool = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM pg_extension WHERE extname = 'vector')")
            .fetch_one(&self.pool).await?;
        if !installed {
            bail!("the database has no vector extension: the AIStack's database creates it (spec.database.extensions)");
        }
        Ok(())
    }

    /// The vectors' dimensions: the existing columns', else the model's.
    /// Every table and the model must agree.
    async fn vector_dims(&self) -> Result<usize> {
        let mut dims = 0;
        for table in self.vector_tables() {
            let column = self.column_dims(&table).await?;
            if column > 0 && dims > 0 && column != dims {
                bail!("{}.{} has {column} dimensions, another table {dims}: one embeddings model per server", table.schema_name, table.table_name);
            }
            if column > 0 {
                dims = column;
            }
        }
        let model = &self.cfg.embeddings.model;
        let probe = self.embed.embed(vec!["dimensions".into()]).await
            .map_err(|e| anyhow!("embeddings model {model}: {e}"))?;
        let got = probe.first().map_or(0, Vec::len);
        if dims == 0 {
            return Ok(got);
        }
        if got != dims {
            bail!("embeddings model {model} returns {got} dimensions, the tables hold {dims}: keep the model, or let the server re-embed into new tables (another retrieval.table / memory.table)");
        }
        Ok(dims)
    }

    /// The tables with an embedding column the server writes or reads.
    fn vector_tables(&self) -> Vec<Table> {
        let mut out = vec![];
        if self.cfg.retrieval.enabled && !self.docs.embed.is_empty() {
            out.push(self.docs.clone());
        }
        if self.cfg.memory.enabled {
            out.push(self.mems.clone());
        }
        out
    }

    /// The dimensions of table's embedding column, 0 if it (or the table)
    /// doesn't exist yet.
    async fn column_dims(&self, table: &Table) -> Result<usize> {
        let typmod: Option<i32> = sqlx::query_scalar(
            "SELECT a.atttypmod FROM pg_attribute a
            JOIN pg_class c ON c.oid = a.attrelid JOIN pg_namespace n ON n.oid = c.relnamespace
            WHERE n.nspname = $1 AND c.relname = $2 AND a.attname = $3 AND NOT a.attisdropped")
            .bind(&table.schema_name).bind(&table.table_name).bind(&table.embed_col)
            .fetch_optional(&self.pool).await?;
        match typmod {
            None => Ok(0),
            // vector(n) keeps n as its type modifier; a vector without one can't be indexed.
            Some(m) if m <= 0 => bail!("{}.{}.{} is a vector without dimensions; declare it vector(n)",
                table.schema_name, table.table_name, table.embed_col),
            Some(m) => Ok(m as usize),
        }
    }

    async fn create_tables(&self, dims: usize) -> Result<()> {
        let stmts = self.table_statements(dims);
        // The lock is the session's, taken before the DDL's transaction: a
        // transaction that waited for it inside would check IF NOT EXISTS
        // against a catalog from before the previous holder committed.
        let mut conn = self.pool.acquire().await?;
        sqlx::query("SELECT pg_advisory_lock($1)").bind(LOCK_ID).execute(&mut *conn).await?;
        let created = Self::run_ddl(&mut conn, &stmts).await;
        if sqlx::query("SELECT pg_advisory_unlock($1)").bind(LOCK_ID).execute(&mut *conn).await.is_err() {
            // Closing the connection releases the lock.
            conn.close_on_drop();
        }
        created
    }

    async fn run_ddl(conn: &mut sqlx::pool::PoolConnection<sqlx::Postgres>, stmts: &[String]) -> Result<()> {
        let mut tx = sqlx::Connection::begin(&mut **conn).await?;
        for stmt in stmts {
            sqlx::query(stmt).persistent(false).execute(&mut *tx).await.context("creating the server's tables")?;
        }
        tx.commit().await?;
        Ok(())
    }

    /// The DDL of the server's own tables and indexes.
    fn table_statements(&self, dims: usize) -> Vec<String> {
        let mut stmts = vec![];
        if self.cfg.retrieval.enabled && self.cfg.retrieval.own {
            stmts.extend(documents_ddl(&self.docs, dims));
        }
        if self.cfg.memory.enabled {
            stmts.extend(memories_ddl(&self.mems, dims));
        }
        stmts
    }

    async fn exists(&self, table: &Table) -> Result<()> {
        let found: bool = sqlx::query_scalar("SELECT to_regclass($1) IS NOT NULL")
            .bind(format!("{}.{}", table.schema_name, table.table_name))
            .fetch_one(&self.pool).await?;
        if !found {
            bail!("no table {}.{}", table.schema_name, table.table_name);
        }
        Ok(())
    }

    /// The documents table is there with the columns it's read through, and
    /// the id column's type is known (fetch casts to it).
    async fn check_documents(&self, replica: bool) -> Result<()> {
        let table = &self.docs;
        if let Err(e) = self.exists(table).await {
            if replica && self.cfg.retrieval.own {
                bail!("{e} (waiting for the primary to create it)");
            }
            return Err(e);
        }
        let rows: Vec<(String, String)> = sqlx::query_as(
            "SELECT a.attname::text, format_type(a.atttypid, a.atttypmod) FROM pg_attribute a
            JOIN pg_class c ON c.oid = a.attrelid JOIN pg_namespace n ON n.oid = c.relnamespace
            WHERE n.nspname = $1 AND c.relname = $2 AND a.attnum > 0 AND NOT a.attisdropped")
            .bind(&table.schema_name).bind(&table.table_name)
            .fetch_all(&self.pool).await?;
        let types: std::collections::HashMap<String, String> = rows.into_iter().collect();
        let type_of = |column: &str| types.get(column).map(String::as_str).unwrap_or("");
        let cols = &self.cfg.retrieval.columns;
        for (field, column) in [("id", &cols.id), ("content", &cols.content), ("title", &cols.title),
            ("source", &cols.source), ("metadata", &cols.metadata), ("embedding", &table.embed_col)]
        {
            if !column.is_empty() && type_of(column).is_empty() {
                bail!("{}.{} has no column {column} (retrieval.columns.{field})", table.schema_name, table.table_name);
            }
        }
        let meta = &cols.metadata;
        if !meta.is_empty() && type_of(meta) != "jsonb" && type_of(meta) != "json" {
            bail!("{}.{}.{meta} is {}; metadata must be jsonb or json", table.schema_name, table.table_name, type_of(meta));
        }
        let id_type = type_of(&cols.id);
        let id_type = if SQL_TYPE.is_match(id_type) { id_type } else { "text" };
        self.state.lock().unwrap().doc_id = id_type.into();
        Ok(())
    }

    /// The database is a replica, checked at most every RECOVERY_CHECK.
    async fn read_only(&self) -> Result<bool> {
        {
            let state = self.state.lock().unwrap();
            if state.recovery_at.is_some_and(|at| at.elapsed() < RECOVERY_CHECK) {
                return Ok(state.in_recovery);
            }
        }
        let in_recovery: bool = sqlx::query_scalar("SELECT pg_is_in_recovery()").fetch_one(&self.pool).await?;
        let mut state = self.state.lock().unwrap();
        state.recovery_at = Some(Instant::now());
        state.in_recovery = in_recovery;
        Ok(in_recovery)
    }

    /// Pretends the database is (or isn't) a replica for a while, as a
    /// standby site's reports itself.
    #[cfg(test)]
    pub(crate) fn set_read_only(&self, read_only: bool) {
        let mut state = self.state.lock().unwrap();
        state.recovery_at = Some(Instant::now() + Duration::from_secs(3600));
        state.in_recovery = read_only;
    }

    async fn writable(&self) -> Result<()> {
        if self.read_only().await? {
            return Err(ReadOnly.into());
        }
        Ok(())
    }

    /// Embeds a search query for the vector ranking. None (and a warning)
    /// when the mode leaves it out or the model can't be reached: then text
    /// alone ranks. In vector mode, an unreachable model is an error.
    async fn query_vector(&self, table: &Table, query: &str) -> Result<QueryVector> {
        let mode = &self.cfg.retrieval.mode;
        if mode == MODE_TEXT || table.embed.is_empty() || query.trim().is_empty() {
            return Ok(QueryVector::none());
        }
        match self.embed.embed(vec![query.to_string()]).await {
            Err(e) if mode == MODE_VECTOR => Err(anyhow!(e)),
            Err(e) => Ok(QueryVector::text_only(&e)),
            Ok(mut vectors) => {
                let vector = vectors.swap_remove(0);
                let dims = self.dims();
                if dims > 0 && vector.len() != dims {
                    bail!("the embeddings model returns {} dimensions, the table holds {dims}", vector.len());
                }
                Ok(QueryVector { vector: Some(vector), warning: String::new() })
            }
        }
    }

    /// Embeds a recall query. Memories are short: always both rankings when
    /// there are embeddings, and text alone when the model can't be reached.
    async fn memory_query_vector(&self, query: &str) -> QueryVector {
        if self.mems.embed.is_empty() {
            return QueryVector::none();
        }
        match self.embed.embed(vec![query.to_string()]).await {
            Err(e) => QueryVector::text_only(&e),
            Ok(mut vectors) => QueryVector { vector: Some(vectors.swap_remove(0)), warning: String::new() },
        }
    }

    fn text_query<'a>(&self, query: &'a str) -> &'a str {
        if self.cfg.retrieval.mode == MODE_VECTOR { "" } else { query }
    }

    /// Ranks documents for query, those whose metadata contains filter.
    pub async fn search(&self, query: String, k: i64, filter: Map<String, Value>) -> Result<Ranked<Document>> {
        let table = &self.docs;
        let QueryVector { vector, warning } = self.query_vector(table, &query).await?;
        let mut args = Args::default();
        let mut where_ = String::new();
        if !filter.is_empty() {
            if table.metadata.is_empty() {
                bail!("this documents table has no metadata column to filter on");
            }
            where_ = format!("{}::jsonb @> {}::jsonb", table.metadata, args.add(Value::Object(filter).to_string()));
        }
        let with = ranked(table, &mut args, self.text_query(&query), vector.as_deref(), k * CANDIDATES, &where_);
        if with.is_empty() {
            return Ok(Ranked { hits: vec![], warning });
        }
        let sql = format!(
            "{with}\nSELECT {}::text, {}, {}, left({}, {SNIPPET}), length({}) > {SNIPPET}, {}, h.score::float8 FROM h JOIN {} d ON {} = h.id ORDER BY h.score DESC LIMIT {}",
            table.id, or_null(&table.title, "text"), or_null(&table.source, "text"), table.content, table.content,
            or_null(&jsonb_of(&table.metadata), "jsonb"), table.name, table.id, args.add(k));
        let rows = sqlx::query_with(&sql, args.args).fetch_all(&self.pool).await?;
        let mut hits = Vec::with_capacity(rows.len());
        for row in &rows {
            hits.push(search_hit(row)?);
        }
        Ok(Ranked { hits, warning })
    }

    /// One document, all of it; None if there is none.
    pub async fn fetch(&self, id: String) -> Result<Option<Document>> {
        let table = &self.docs;
        let id_type = {
            let state = self.state.lock().unwrap();
            if state.doc_id.is_empty() { "bigint".to_string() } else { state.doc_id.clone() }
        };
        let sql = format!("SELECT {}::text, {}, {}, {}, {} FROM {} d WHERE {} = $1::{id_type}",
            table.id, or_null(&table.title, "text"), or_null(&table.source, "text"), table.content,
            or_null(&jsonb_of(&table.metadata), "jsonb"), table.name, table.id);
        let row = match sqlx::query(&sql).bind(id).fetch_optional(&self.pool).await {
            Ok(row) => row,
            // Not an id of the column's type: there's no such document.
            Err(e) if e.to_string().contains("invalid input syntax") => return Ok(None),
            Err(e) => return Err(e.into()),
        };
        let Some(row) = row else { return Ok(None) };
        Ok(Some(fetched_document(&row)?))
    }

    /// Stores a document with its embedding.
    pub async fn add_document(&self, document: Document) -> Result<Stored<String>> {
        self.writable().await?;
        let text = format!("{}\n{}", document.title, document.content);
        let vector = self.try_embed(&self.docs, text.trim()).await;
        let mut args = Args::default();
        let mut cols = vec!["title".to_string(), "source".into(), "content".into(), "metadata".into()];
        let mut vals = vec![args.add(nullable(&document.title)), args.add(nullable(&document.source)), args.add(document.content),
            format!("{}::jsonb", args.add(Json(Value::Object(document.metadata))))];
        if let Some(vector) = &vector {
            cols.push(quote(&self.docs.embed_col));
            vals.push(format!("{}::vector", args.add(vector_literal(vector))));
        }
        let sql = format!("INSERT INTO {} ({}) VALUES ({}) RETURNING id", self.docs.name, cols.join(", "), vals.join(", "));
        let id: i64 = sqlx::query_scalar_with(&sql, args.args).fetch_one(&self.pool).await?;
        Ok(Stored { id: id.to_string(), embedded: vector.is_some() })
    }

    /// Removes a document; false if there was none.
    pub async fn delete_document(&self, id: String) -> Result<bool> {
        self.writable().await?;
        let Ok(id) = id.parse::<i64>() else { return Ok(false) };
        let res = sqlx::query(&format!("DELETE FROM {} WHERE id = $1", self.docs.name)).bind(id).execute(&self.pool).await?;
        Ok(res.rows_affected() > 0)
    }

    /// The where clause limiting memories to client's, "" with shared memory.
    fn memory_scope(&self, args: &mut Args, client: &str) -> String {
        if self.cfg.memory.scope == SCOPE_SHARED {
            return String::new();
        }
        format!("d.client = {}", args.add(client.to_string()))
    }

    /// The where clause of recall: memories in client's scope, with any of tags.
    fn memory_filter(&self, args: &mut Args, client: &str, tags: Vec<String>) -> String {
        let mut conds = vec![];
        let scope = self.memory_scope(args, client);
        if !scope.is_empty() {
            conds.push(scope);
        }
        if !tags.is_empty() {
            conds.push(format!("d.tags && {}::text[]", args.add(tags)));
        }
        conds.join(" AND ")
    }

    /// Stores a memory of client's.
    pub async fn remember(&self, client: String, content: String, tags: Vec<String>) -> Result<Stored<i64>> {
        self.writable().await?;
        let vector = self.try_embed(&self.mems, &content).await;
        let mut args = Args::default();
        let mut cols = vec!["client", "content", "tags"];
        let mut vals = vec![args.add(client), args.add(content), args.add(tags)];
        if let Some(vector) = &vector {
            cols.push("embedding");
            vals.push(format!("{}::vector", args.add(vector_literal(vector))));
        }
        let sql = format!("INSERT INTO {} ({}) VALUES ({}) RETURNING id", self.mems.name, cols.join(", "), vals.join(", "));
        let id: i64 = sqlx::query_scalar_with(&sql, args.args).fetch_one(&self.pool).await?;
        Ok(Stored { id, embedded: vector.is_some() })
    }

    /// client's memories most like query, those with any of tags; with no
    /// query the most recent.
    pub async fn recall(&self, client: String, query: String, k: i64, tags: Vec<String>) -> Result<Ranked<MemoryItem>> {
        let table = &self.mems;
        let mut args = Args::default();
        let where_ = self.memory_filter(&mut args, &client, tags);
        let mut warning = String::new();
        let sql = if query.trim().is_empty() {
            recent_memories_sql(table, &mut args, &where_, k)
        } else {
            let query_vector = self.memory_query_vector(&query).await;
            warning = query_vector.warning;
            ranked_memories_sql(table, &mut args, &query, query_vector.vector.as_deref(), &where_, k)
        };
        let rows = sqlx::query_with(&sql, args.args).fetch_all(&self.pool).await?;
        let mut hits = Vec::with_capacity(rows.len());
        for row in &rows {
            let mut item = memory_item(row)?;
            // Each client sees only its own: who wrote it goes without saying.
            if self.cfg.memory.scope == SCOPE_CLIENT {
                item.client.clear();
            }
            hits.push(item);
        }
        Ok(Ranked { hits, warning })
    }

    /// Removes a memory of client's (any, with shared memory); false if there was none.
    pub async fn forget(&self, client: String, id: i64) -> Result<bool> {
        self.writable().await?;
        let mut args = Args::default();
        let mut where_ = format!("d.id = {}", args.add(id));
        let scope = self.memory_scope(&mut args, &client);
        if !scope.is_empty() {
            where_ = format!("{where_} AND {scope}");
        }
        let res = sqlx::query_with(&format!("DELETE FROM {} d WHERE {where_}", self.mems.name), args.args).execute(&self.pool).await?;
        Ok(res.rows_affected() > 0)
    }

    /// text's vector for table, None without embeddings or when the model fails.
    async fn try_embed(&self, table: &Table, text: &str) -> Option<Vec<f32>> {
        if table.embed.is_empty() {
            return None;
        }
        let vector = self.embed.embed(vec![text.to_string()]).await.ok()?.into_iter().next()?;
        let dims = self.dims();
        (dims == 0 || vector.len() == dims).then_some(vector)
    }

    /// Embeds up to batch rows of each of the server's own tables that have
    /// no embedding yet (stored while the model was down, or before
    /// embeddings.model was set). It returns how many it embedded.
    pub async fn backfill(&self, batch: i64) -> Result<usize> {
        if self.read_only().await? {
            return Ok(0);
        }
        let mut done = 0;
        for table in self.backfill_tables() {
            done += self.backfill_table(&table, batch).await?;
        }
        Ok(done)
    }

    /// The server's own tables that take embeddings.
    fn backfill_tables(&self) -> Vec<Table> {
        let mut tables = vec![];
        if self.cfg.retrieval.enabled && self.cfg.retrieval.own && !self.docs.embed.is_empty() {
            tables.push(self.docs.clone());
        }
        if self.cfg.memory.enabled && !self.mems.embed.is_empty() {
            tables.push(self.mems.clone());
        }
        tables
    }

    /// Embeds up to batch rows of table without an embedding; it returns how many.
    async fn backfill_table(&self, table: &Table, batch: i64) -> Result<usize> {
        let text = if table.title.is_empty() { "d.content" } else { r"concat_ws(E'\n', d.title, d.content)" };
        let pending: Vec<(i64, String)> = sqlx::query_as(&format!(
            "SELECT d.id, {text} FROM {} d WHERE d.{} IS NULL ORDER BY d.id LIMIT $1", table.name, quote(&table.embed_col)))
            .bind(batch).fetch_all(&self.pool).await?;
        if pending.is_empty() {
            return Ok(0);
        }
        let (ids, texts): (Vec<i64>, Vec<String>) = pending.into_iter().unzip();
        let vectors = self.embed.embed(texts).await.map_err(|e| anyhow!(e))?;
        if vectors.len() != ids.len() {
            bail!("embeddings: {} vectors for {} rows", vectors.len(), ids.len());
        }
        let mut tx = self.pool.begin().await?;
        let sql = format!("UPDATE {} SET {} = $1::vector WHERE id = $2", table.name, quote(&table.embed_col));
        for (id, vector) in ids.iter().zip(&vectors) {
            sqlx::query(&sql).bind(vector_literal(vector)).bind(id).execute(&mut *tx).await?;
        }
        tx.commit().await?;
        Ok(ids.len())
    }

    /// Deletes memories past memory.retentionDays; it returns how many.
    pub async fn expire(&self) -> Result<u64> {
        let days = self.cfg.memory.retention_days;
        if !self.cfg.memory.enabled || days <= 0 {
            return Ok(0);
        }
        if self.read_only().await? {
            return Ok(0);
        }
        let res = sqlx::query(&format!("DELETE FROM {} WHERE created_at < now() - make_interval(days => $1)", self.mems.name))
            .bind(days as i32).execute(&self.pool).await?;
        Ok(res.rows_affected())
    }
}

#[cfg(test)]
#[path = "store_tests.rs"]
mod tests;

