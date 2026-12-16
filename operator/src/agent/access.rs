//! What an agent may use of its stacks: the gateway with its client's key,
//! and the MCP servers of `spec.mcp` with that client's key there.
//!
//! The client must be one the stack declares: the stack's owner grants the
//! key, the operator never adds clients to a stack on an agent's behalf.

use kube::Client;

use koprs::resources::get_resource;
use koprs::scope::Namespaced;
use koprs::status::KoprsCondition;

use crate::api::{AIAgent, AIStack};
use crate::error::Result;
use crate::stack::{gateway, mcp};

/// The stack's gateway, and the MCP servers, as the agent's client.
#[derive(Clone, Debug, PartialEq)]
pub struct StackAccess {
    pub stack: String,
    pub client: String,
    pub gateway_url: String,
    /// The Secret with the client's gateway key, under the client's name.
    pub gateway_keys_secret: String,
    pub mcp: Vec<McpAccess>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct McpAccess {
    pub stack: String,
    pub url: String,
    /// The Secret with the client's MCP key, under the client's name.
    pub keys_secret: String,
}

/// Why the agent can't run yet: what to wait for or to change.
#[derive(Clone, Debug, PartialEq)]
pub struct NoAccess(pub String);

/// The agent's client name: spec.client, or the agent's name.
pub fn client_name(agent: &AIAgent) -> String {
    agent.spec.client.clone().unwrap_or_else(|| kube::ResourceExt::name_any(agent))
}

/// The agent's access to its stacks, or why there's none yet.
pub async fn resolve(client: Client, ns: String, agent: &AIAgent) -> Result<std::result::Result<StackAccess, NoAccess>> {
    let client_name = client_name(agent);
    let stack_name = agent.spec.stack.clone();
    let Some(stack) = get_resource::<AIStack, _>(client.clone(), Namespaced(&ns), &stack_name).await? else {
        return Ok(Err(NoAccess(format!("AIStack {stack_name} doesn't exist in namespace {ns}"))));
    };
    if let Err(problem) = gateway_access(&stack, &client_name) {
        return Ok(Err(problem));
    }
    if !has_key(client.clone(), &ns, &gateway::keys_secret(&stack_name), &client_name).await? {
        return Ok(Err(NoAccess(format!("stack {stack_name} has no gateway key for client {client_name} yet"))));
    }
    let mut mcp_access = Vec::new();
    for mcp_stack in &agent.spec.mcp {
        let Some(other) = get_resource::<AIStack, _>(client.clone(), Namespaced(&ns), mcp_stack).await? else {
            return Ok(Err(NoAccess(format!("AIStack {mcp_stack} (spec.mcp) doesn't exist in namespace {ns}"))));
        };
        if let Err(problem) = mcp_server_access(&other, &client_name) {
            return Ok(Err(problem));
        }
        if !has_key(client.clone(), &ns, &mcp::keys_secret(mcp_stack), &client_name).await? {
            return Ok(Err(NoAccess(format!("stack {mcp_stack} has no MCP key for client {client_name} yet"))));
        }
        mcp_access.push(McpAccess { stack: mcp_stack.clone(), url: mcp::endpoint(mcp_stack, &ns), keys_secret: mcp::keys_secret(mcp_stack) });
    }
    Ok(Ok(StackAccess {
        stack: stack_name.clone(),
        client: client_name,
        gateway_url: gateway::endpoint(&stack_name, &ns),
        gateway_keys_secret: gateway::keys_secret(&stack_name),
        mcp: mcp_access,
    }))
}

/// The stack's gateway serves and declares the client.
fn gateway_access(stack: &AIStack, client: &str) -> std::result::Result<(), NoAccess> {
    let name = kube::ResourceExt::name_any(stack);
    let spec = &stack.spec.gateway;
    if !spec.enabled {
        return Err(NoAccess(format!("stack {name} has no gateway (spec.gateway.enabled)")));
    }
    if !spec.clients.iter().any(|declared| declared.name == client) {
        return Err(NoAccess(format!("stack {name} doesn't declare client {client}: add it to the stack's spec.gateway.clients")));
    }
    if !condition_true(stack, "GatewayReady") {
        return Err(NoAccess(format!("stack {name}'s gateway isn't ready")));
    }
    Ok(())
}

/// The stack's MCP server serves and declares the client.
fn mcp_server_access(stack: &AIStack, client: &str) -> std::result::Result<(), NoAccess> {
    let name = kube::ResourceExt::name_any(stack);
    let spec = &stack.spec.mcp;
    if !spec.enabled {
        return Err(NoAccess(format!("stack {name} has no MCP server (spec.mcp.enabled)")));
    }
    if !spec.clients.iter().any(|declared| declared.name == client) {
        return Err(NoAccess(format!("stack {name} doesn't declare client {client}: add it to the stack's spec.mcp.clients")));
    }
    if !condition_true(stack, "McpReady") {
        return Err(NoAccess(format!("stack {name}'s MCP server isn't ready")));
    }
    Ok(())
}

fn condition_true(stack: &AIStack, type_: &str) -> bool {
    let conditions: &[KoprsCondition] = stack.status.as_ref().map(|status| status.conditions.as_slice()).unwrap_or_default();
    conditions.iter().any(|condition| condition.type_ == type_ && condition.status == "True")
}

/// The Secret has a non-empty key `key`.
async fn has_key(client: Client, ns: &str, secret: &str, key: &str) -> Result<bool> {
    let secret = get_resource::<k8s_openapi::api::core::v1::Secret, _>(client, Namespaced(ns), secret).await?;
    let data = secret.and_then(|secret| secret.data).unwrap_or_default();
    Ok(data.get(key).is_some_and(|value| !value.0.is_empty()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use koprs::status::make_condition;
    use serde_json::json;

    fn stack(spec: serde_json::Value, ready: &[&str]) -> AIStack {
        let mut stack = AIStack::new("dev", serde_json::from_value(spec).unwrap());
        let mut status = crate::api::AIStackStatus::default();
        for type_ in ready {
            status.conditions.push(make_condition(*type_, "True", "Available", "", None));
        }
        stack.status = Some(status);
        stack
    }

    #[test]
    fn the_stack_must_declare_the_client() {
        let declared = stack(json!({"gateway": {"clients": [{"name": "apps"}, {"name": "coder"}]}}), &["GatewayReady"]);
        assert!(gateway_access(&declared, "coder").is_ok());
        let not_declared = gateway_access(&declared, "intruder").unwrap_err();
        assert!(not_declared.0.contains("spec.gateway.clients"));
    }

    #[test]
    fn the_gateway_must_be_ready() {
        let waiting = stack(json!({"gateway": {"clients": [{"name": "coder"}]}}), &[]);
        assert!(gateway_access(&waiting, "coder").unwrap_err().0.contains("isn't ready"));
    }

    #[test]
    fn mcp_needs_the_client_too() {
        let kb = stack(json!({"mcp": {"clients": [{"name": "agents"}]}}), &["McpReady"]);
        assert!(mcp_server_access(&kb, "coder").unwrap_err().0.contains("spec.mcp.clients"));
        let kb = stack(json!({"mcp": {"clients": [{"name": "coder"}]}}), &["McpReady"]);
        assert!(mcp_server_access(&kb, "coder").is_ok());
    }
}
