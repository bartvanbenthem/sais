//! The SAIS API, group `sais.cndev.nl`:
//!
//! - [`AIPlatform`] (cluster-scoped): which operators the platform builds on,
//!   and whether SAIS installs them or uses the ones already in the cluster.
//! - [`AIStack`] (namespaced): one AI service's stack: a PostgreSQL with
//!   pgvector, a (semantic) cache, self-hosted models, a model gateway and an
//!   MCP server, wired together behind one connection Secret.
//! - [`AIAgent`] and [`AIAgentRun`] (namespaced): a coding agent on a stack,
//!   and one task of it, run as a sandboxed Job.

pub mod agent;
pub mod platform;
pub mod stack;

pub use agent::*;
pub use platform::*;
pub use stack::*;

use schemars::{JsonSchema, Schema, SchemaGenerator, json_schema};
use serde::{Deserialize, Serialize};

/// Free-form object (Helm values, tolerations): kept as the user wrote it.
pub fn preserve_object(_: &mut SchemaGenerator) -> Schema {
    json_schema!({"type": "object", "x-kubernetes-preserve-unknown-fields": true})
}

/// A list of free-form objects.
pub fn preserve_object_list(_: &mut SchemaGenerator) -> Schema {
    json_schema!({"type": "array", "items": {"type": "object", "x-kubernetes-preserve-unknown-fields": true}})
}

/// A key of a Secret in the stack's namespace.
#[derive(Clone, Debug, Default, Serialize, Deserialize, JsonSchema, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct SecretKeyRef {
    pub name: String,
    /// Defaults per field (see the field's documentation).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key: Option<String>,
}
