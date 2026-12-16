//! The objects of one run, built from the agent, the run and the stack
//! access: pure functions, no I/O.
//!
//! The built-in harness's pod:
//!
//! ```text
//!  init     install   sais-agent image: copies sais-agent into the bin volume
//!  init     clone     sais-agent image: repository → repo (private) and workspace;  git token
//!  sidecar  sandbox   tool image: sais-agent sandbox on run/sandbox.sock;            workspace, no keys
//!  main     harness   sais-agent image: model loop, MCP, git apply + push;           keys, git token, repo
//! ```
//!
//! Your own image's pod: the clone init container, then your image in the
//! workspace with the gateway, MCP and git environment.
//!
//! Every container runs as a non-root user without privileges, the pod has no
//! service account token, and the NetworkPolicy lets it reach DNS, the
//! stack's gateway and the MCP servers only, unless the agent allows more.

use std::collections::BTreeMap;

use k8s_openapi::api::batch::v1::Job;
use k8s_openapi::api::networking::v1::NetworkPolicy;
use k8s_openapi::apimachinery::pkg::apis::meta::v1::ObjectMeta;
use serde_json::{Value, json};

use super::access::StackAccess;
use crate::api::{AIAgentSpec, RepositorySpec};
use crate::error::Result;
use crate::stack::apply::STACK_LABEL;
use crate::stack::gateway;

/// The label that ties an object (and the pod) to its run.
pub const RUN_LABEL: &str = "sais.cndev.nl/agent-run";
/// The label that ties a run's objects to the agent.
pub const AGENT_LABEL: &str = "sais.cndev.nl/agent";
/// The harness container: its termination message is the outcome.
pub const HARNESS_CONTAINER: &str = "harness";
/// Your own image's container.
pub const AGENT_CONTAINER: &str = "agent";

/// Where things are in the pod.
const BIN_DIR: &str = "/sais/bin";
const RUN_DIR: &str = "/sais/run";
const SOCKET: &str = "/sais/run/sandbox.sock";
const CONFIG_DIR: &str = "/sais/config";
const REPO_DIR: &str = "/sais/repo";
const HOME_DIR: &str = "/sais/home";
const WORKSPACE: &str = "/workspace";
/// The harness's own resources: it waits for the model most of the time.
const HARNESS_CPU: &str = "100m";
const HARNESS_MEMORY: &str = "256Mi";
const HARNESS_MEMORY_LIMIT: &str = "512Mi";
/// How long the sandbox may take to start (pulling a large tool image doesn't count).
const SANDBOX_STARTUP_SECONDS: i32 = 120;
/// The address ranges `network.internet` never opens: private, shared
/// (CGNAT, the cluster's on many clouds) and link-local (cloud metadata).
const PRIVATE_RANGES_V4: [&str; 5] = ["10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16", "100.64.0.0/10", "169.254.0.0/16"];
const PRIVATE_RANGES_V6: [&str; 2] = ["fc00::/7", "fe80::/10"];

/// Everything one run's objects are made of.
#[derive(Clone, Debug)]
pub struct RunPlan {
    pub run: String,
    pub ns: String,
    pub agent: String,
    pub spec: AIAgentSpec,
    pub task: String,
    /// The branch to start from (the run's, or the repository's).
    pub base_branch: String,
    pub access: StackAccess,
    /// The sais-agent image.
    pub agent_image: String,
}

impl RunPlan {
    pub fn job_name(&self) -> String {
        self.run.clone()
    }

    pub fn config_name(&self) -> String {
        format!("{}-config", self.run)
    }

    /// The branch the result is pushed to.
    pub fn result_branch(&self) -> String {
        format!("sais/{}", self.run)
    }

    fn pushes(&self) -> bool {
        self.spec.repository.as_ref().is_some_and(|repository| repository.push)
    }

    fn uses_own_image(&self) -> bool {
        self.spec.image.is_some()
    }
}

/// The labels of a run's objects and its pod.
pub fn run_labels(plan: &RunPlan) -> BTreeMap<String, String> {
    BTreeMap::from([
        ("app.kubernetes.io/managed-by".into(), "sais-operator".into()),
        ("app.kubernetes.io/part-of".into(), "sais".into()),
        ("app.kubernetes.io/name".into(), "sais-agent".into()),
        (AGENT_LABEL.into(), plan.agent.clone()),
        (RUN_LABEL.into(), plan.run.clone()),
    ])
}

/// The harness's config.json (sais-agent's config.rs reads it).
pub fn harness_config(plan: &RunPlan) -> Value {
    let harness = &plan.spec.harness;
    let mut mcp = Vec::new();
    for (index, server) in plan.access.mcp.iter().enumerate() {
        mcp.push(json!({"name": server.stack, "url": server.url, "keyEnv": mcp_key_env(index)}));
    }
    let git = plan.spec.repository.as_ref().map(|repository| {
        json!({
            "push": repository.push,
            "branch": plan.result_branch(),
            "authorName": format!("sais-agent ({})", plan.agent),
            "authorEmail": format!("{}@sais-agent.invalid", plan.agent),
        })
    });
    json!({
        "run": plan.run,
        "agent": plan.agent,
        "model": plan.spec.model,
        "instructions": plan.spec.instructions,
        "task": plan.task,
        "limits": {
            "maxSteps": harness.max_steps,
            "maxTokens": harness.max_tokens,
            "commandTimeoutSeconds": harness.command_timeout_seconds,
            "maxOutputBytes": harness.max_output_bytes,
        },
        "mcp": mcp,
        "git": git,
    })
}

fn mcp_key_env(index: usize) -> String {
    format!("SAIS_MCP_KEY_{index}")
}

/// The run's Job: one pod, never retried (a second attempt could push twice).
pub fn job(plan: &RunPlan, metadata: ObjectMeta) -> Result<Job> {
    let pod = if plan.uses_own_image() { own_image_pod(plan) } else { harness_pod(plan) };
    let job = json!({
        "apiVersion": "batch/v1",
        "kind": "Job",
        "metadata": metadata,
        "spec": {
            "backoffLimit": 0,
            "activeDeadlineSeconds": plan.spec.timeout_seconds,
            "ttlSecondsAfterFinished": plan.spec.ttl_seconds_after_finished,
            "template": {"metadata": {"labels": run_labels(plan)}, "spec": pod},
        },
    });
    Ok(serde_json::from_value(job)?)
}

/// What every run's pod has: no token, no service links, no root, the
/// agent's placement, and its RuntimeClass.
fn pod_base(plan: &RunPlan) -> Value {
    let sandbox = &plan.spec.sandbox;
    let mut pod = json!({
        "restartPolicy": "Never",
        "automountServiceAccountToken": false,
        "enableServiceLinks": false,
        "securityContext": {
            "runAsNonRoot": true,
            "runAsUser": sandbox.run_as_user,
            "runAsGroup": sandbox.run_as_user,
            "fsGroup": sandbox.run_as_user,
            "seccompProfile": {"type": "RuntimeDefault"},
        },
        "nodeSelector": sandbox.node_selector,
        "tolerations": sandbox.tolerations,
    });
    if let Some(runtime_class) = &sandbox.runtime_class_name {
        pod["runtimeClassName"] = json!(runtime_class);
    }
    pod
}

fn harness_pod(plan: &RunPlan) -> Value {
    let mut init_containers = vec![install_container(plan)];
    if let Some(repository) = &plan.spec.repository {
        init_containers.push(clone_container(plan, repository));
    }
    init_containers.push(sandbox_container(plan));
    let mut pod = pod_base(plan);
    pod["initContainers"] = json!(init_containers);
    pod["containers"] = json!([harness_container(plan)]);
    pod["volumes"] = json!(harness_volumes(plan));
    pod
}

fn own_image_pod(plan: &RunPlan) -> Value {
    let mut init_containers = Vec::new();
    if let Some(repository) = &plan.spec.repository {
        init_containers.push(clone_container(plan, repository));
    }
    let mut pod = pod_base(plan);
    pod["initContainers"] = json!(init_containers);
    pod["containers"] = json!([own_image_container(plan)]);
    pod["volumes"] = json!([
        empty_dir("workspace", Some(&plan.spec.sandbox.workspace_size)),
        empty_dir("repo", Some(&plan.spec.sandbox.workspace_size)),
        empty_dir("tmp", None),
    ]);
    pod
}

/// Read-only root, no privileges: the trusted containers.
fn locked_down() -> Value {
    json!({"allowPrivilegeEscalation": false, "readOnlyRootFilesystem": true, "capabilities": {"drop": ["ALL"]}})
}

/// No privileges, a writable root (toolchains write their caches there):
/// the sandbox and your own image.
fn unprivileged() -> Value {
    json!({"allowPrivilegeEscalation": false, "capabilities": {"drop": ["ALL"]}})
}

fn mount(volume: &str, path: &str) -> Value {
    json!({"name": volume, "mountPath": path})
}

fn read_only_mount(volume: &str, path: &str) -> Value {
    json!({"name": volume, "mountPath": path, "readOnly": true})
}

fn empty_dir(name: &str, size_limit: Option<&str>) -> Value {
    match size_limit {
        Some(limit) => json!({"name": name, "emptyDir": {"sizeLimit": limit}}),
        None => json!({"name": name, "emptyDir": {}}),
    }
}

fn plain_env(name: &str, value: &str) -> Value {
    json!({"name": name, "value": value})
}

fn secret_env(name: &str, secret: &str, key: &str, optional: bool) -> Value {
    json!({"name": name, "valueFrom": {"secretKeyRef": {"name": secret, "key": key, "optional": optional}}})
}

/// GIT_TOKEN and GIT_USERNAME from the repository's credentials, if any.
fn git_env(repository: &RepositorySpec) -> Vec<Value> {
    let Some(secret) = &repository.credentials_secret_ref else {
        return Vec::new();
    };
    vec![secret_env("GIT_TOKEN", &secret.name, "token", false), secret_env("GIT_USERNAME", &secret.name, "username", true)]
}

fn install_container(plan: &RunPlan) -> Value {
    json!({
        "name": "install",
        "image": plan.agent_image,
        "args": ["install", BIN_DIR],
        "securityContext": locked_down(),
        "volumeMounts": [mount("bin", BIN_DIR)],
    })
}

fn clone_container(plan: &RunPlan, repository: &RepositorySpec) -> Value {
    let mut env = git_env(repository);
    env.push(plain_env("HOME", "/tmp"));
    json!({
        "name": "clone",
        "image": plan.agent_image,
        "args": ["clone", "--url", repository.url, "--branch", plan.base_branch, "--repo", REPO_DIR, "--workspace", WORKSPACE],
        "env": env,
        "securityContext": locked_down(),
        "volumeMounts": [mount("repo", REPO_DIR), mount("workspace", WORKSPACE), mount("tmp", "/tmp")],
    })
}

/// The sandbox: a native sidecar in the tool image, with the workspace and
/// nothing secret. Kubernetes stops it when the harness ends.
fn sandbox_container(plan: &RunPlan) -> Value {
    let sandbox = &plan.spec.sandbox;
    let binary = format!("{BIN_DIR}/sais-agent");
    let mut env = vec![plain_env("HOME", HOME_DIR)];
    for variable in &sandbox.env {
        env.push(plain_env(&variable.name, &variable.value));
    }
    json!({
        "name": "sandbox",
        "image": plan.spec.harness.tool_image,
        "restartPolicy": "Always",
        "command": [binary, "sandbox", "--socket", SOCKET, "--workspace", WORKSPACE],
        "workingDir": WORKSPACE,
        "env": env,
        "startupProbe": {
            "exec": {"command": [binary, "ping", "--socket", SOCKET]},
            "periodSeconds": 1,
            "failureThreshold": SANDBOX_STARTUP_SECONDS,
        },
        "resources": {
            "requests": {"cpu": sandbox.cpu, "memory": sandbox.memory},
            "limits": {"memory": sandbox.memory},
        },
        "securityContext": unprivileged(),
        "volumeMounts": [
            mount("workspace", WORKSPACE),
            read_only_mount("bin", BIN_DIR),
            mount("run", RUN_DIR),
            mount("home", HOME_DIR),
            mount("sandbox-tmp", "/tmp"),
        ],
    })
}

/// The harness: the only container with the keys (and the git token when it
/// pushes). It doesn't mount the workspace.
fn harness_container(plan: &RunPlan) -> Value {
    let access = &plan.access;
    let mut env = vec![
        plain_env("HOME", "/tmp"),
        plain_env("OPENAI_BASE_URL", &access.gateway_url),
        secret_env("OPENAI_API_KEY", &access.gateway_keys_secret, &access.client, false),
    ];
    for (index, server) in access.mcp.iter().enumerate() {
        env.push(secret_env(&mcp_key_env(index), &server.keys_secret, &access.client, false));
    }
    if plan.pushes()
        && let Some(repository) = &plan.spec.repository
    {
        env.extend(git_env(repository));
    }
    json!({
        "name": HARNESS_CONTAINER,
        "image": plan.agent_image,
        "args": ["run", "--config", format!("{CONFIG_DIR}/config.json"), "--socket", SOCKET, "--repo", REPO_DIR],
        "env": env,
        "resources": {
            "requests": {"cpu": HARNESS_CPU, "memory": HARNESS_MEMORY},
            "limits": {"memory": HARNESS_MEMORY_LIMIT},
        },
        "securityContext": locked_down(),
        "volumeMounts": [
            read_only_mount("config", CONFIG_DIR),
            mount("run", RUN_DIR),
            mount("repo", REPO_DIR),
            mount("tmp", "/tmp"),
        ],
    })
}

fn harness_volumes(plan: &RunPlan) -> Vec<Value> {
    let size = &plan.spec.sandbox.workspace_size;
    vec![
        empty_dir("bin", None),
        empty_dir("run", None),
        empty_dir("workspace", Some(size)),
        empty_dir("repo", Some(size)),
        empty_dir("home", None),
        empty_dir("tmp", None),
        empty_dir("sandbox-tmp", None),
        json!({"name": "config", "configMap": {"name": plan.config_name()}}),
    ]
}

/// Your own image: the task and the stack in its environment. It holds the
/// keys (and the git token when the agent pushes): it's your code.
fn own_image_container(plan: &RunPlan) -> Value {
    let access = &plan.access;
    let sandbox = &plan.spec.sandbox;
    let mut env = vec![
        plain_env("HOME", "/tmp"),
        plain_env("SAIS_RUN", &plan.run),
        plain_env("SAIS_AGENT", &plan.agent),
        plain_env("SAIS_TASK", &plan.task),
        plain_env("SAIS_MODEL", &plan.spec.model),
        plain_env("SAIS_INSTRUCTIONS", &plan.spec.instructions),
        plain_env("SAIS_WORKSPACE", WORKSPACE),
        plain_env("OPENAI_BASE_URL", &access.gateway_url),
        secret_env("OPENAI_API_KEY", &access.gateway_keys_secret, &access.client, false),
    ];
    if let Some(server) = access.mcp.first() {
        env.push(plain_env("MCP_URL", &server.url));
        env.push(plain_env("MCP_CLIENT", &access.client));
        env.push(secret_env("MCP_API_KEY", &server.keys_secret, &access.client, false));
    }
    if plan.pushes()
        && let Some(repository) = &plan.spec.repository
    {
        env.push(plain_env("SAIS_PUSH_BRANCH", &plan.result_branch()));
        env.extend(git_env(repository));
    }
    for variable in &sandbox.env {
        env.push(plain_env(&variable.name, &variable.value));
    }
    json!({
        "name": AGENT_CONTAINER,
        "image": plan.spec.image,
        "workingDir": WORKSPACE,
        "env": env,
        "resources": {
            "requests": {"cpu": sandbox.cpu, "memory": sandbox.memory},
            "limits": {"memory": sandbox.memory},
        },
        "securityContext": unprivileged(),
        "volumeMounts": [mount("workspace", WORKSPACE), mount("tmp", "/tmp")],
    })
}

/// The run pod's network: nothing in; out only to DNS, the stack's gateway,
/// the MCP servers, and what the agent allows.
pub fn network_policy(plan: &RunPlan, metadata: ObjectMeta) -> Result<NetworkPolicy> {
    let access = &plan.access;
    let mut egress = vec![
        // CoreDNS's pods; no port: some clusters' CoreDNS listens on another
        // port than the Service's 53.
        json!({"to": [{
            "namespaceSelector": {"matchLabels": {"kubernetes.io/metadata.name": "kube-system"}},
            "podSelector": {"matchLabels": {"k8s-app": "kube-dns"}},
        }]}),
        // The stack's gateway proxies, wherever Envoy Gateway runs them.
        json!({"to": [{
            "namespaceSelector": {},
            "podSelector": {"matchLabels": {
                "gateway.envoyproxy.io/owning-gateway-name": gateway::name(&access.stack),
                "gateway.envoyproxy.io/owning-gateway-namespace": plan.ns,
            }},
        }]}),
    ];
    for server in &access.mcp {
        egress.push(json!({"to": [{"podSelector": {"matchLabels": {
            "app.kubernetes.io/name": "sais-mcp",
            STACK_LABEL: server.stack,
        }}}]}));
    }
    for rule in &plan.spec.network.egress {
        let mut allowed = json!({"to": [{"ipBlock": {"cidr": rule.cidr}}]});
        if !rule.ports.is_empty() {
            let ports: Vec<Value> = rule.ports.iter().map(|port| json!({"protocol": "TCP", "port": port})).collect();
            allowed["ports"] = json!(ports);
        }
        egress.push(allowed);
    }
    if plan.spec.network.internet {
        egress.push(json!({"to": [
            {"ipBlock": {"cidr": "0.0.0.0/0", "except": PRIVATE_RANGES_V4}},
            {"ipBlock": {"cidr": "::/0", "except": PRIVATE_RANGES_V6}},
        ]}));
    }
    let policy = json!({
        "apiVersion": "networking.k8s.io/v1",
        "kind": "NetworkPolicy",
        "metadata": metadata,
        "spec": {
            "podSelector": {"matchLabels": {RUN_LABEL: plan.run}},
            "policyTypes": ["Ingress", "Egress"],
            "ingress": [],
            "egress": egress,
        },
    });
    Ok(serde_json::from_value(policy)?)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::agent::access::McpAccess;

    fn plan(spec: Value) -> RunPlan {
        let mut full = json!({"stack": "dev", "model": "qwen", "repository": {"url": "https://git.example/r.git", "credentialsSecretRef": {"name": "git"}}});
        crate::util::merge(&mut full, &spec);
        RunPlan {
            run: "fix-1".into(),
            ns: "demo".into(),
            agent: "coder".into(),
            spec: serde_json::from_value(full).unwrap(),
            task: "fix the bug".into(),
            base_branch: "main".into(),
            access: StackAccess {
                stack: "dev".into(),
                client: "coder".into(),
                gateway_url: "http://dev-gateway.demo.svc/v1".into(),
                gateway_keys_secret: "dev-gateway-keys".into(),
                mcp: vec![McpAccess { stack: "docs".into(), url: "http://docs-mcp.demo.svc/mcp".into(), keys_secret: "docs-mcp-keys".into() }],
            },
            agent_image: "sais-agent:test".into(),
        }
    }

    fn pod_of(plan: &RunPlan) -> Value {
        let job = job(plan, ObjectMeta::default()).unwrap();
        serde_json::to_value(job.spec.unwrap().template.spec.unwrap()).unwrap()
    }

    fn container<'a>(pod: &'a Value, list: &str, name: &str) -> &'a Value {
        pod[list].as_array().unwrap().iter().find(|container| container["name"] == name).unwrap()
    }

    fn env_names(container: &Value) -> Vec<String> {
        container["env"].as_array().unwrap().iter().map(|variable| variable["name"].as_str().unwrap().to_string()).collect()
    }

    #[test]
    fn only_the_harness_holds_keys_and_the_token() {
        let pod = pod_of(&plan(json!({})));
        let harness = container(&pod, "containers", HARNESS_CONTAINER);
        assert!(env_names(harness).contains(&"OPENAI_API_KEY".to_string()));
        assert!(env_names(harness).contains(&"SAIS_MCP_KEY_0".to_string()));
        assert!(env_names(harness).contains(&"GIT_TOKEN".to_string()));
        let sandbox = container(&pod, "initContainers", "sandbox");
        for name in env_names(sandbox) {
            assert!(!name.contains("KEY") && !name.contains("TOKEN"), "the sandbox has {name}");
        }
        let sandbox_volumes: Vec<&str> = sandbox["volumeMounts"].as_array().unwrap().iter().map(|mount| mount["name"].as_str().unwrap()).collect();
        assert!(!sandbox_volumes.contains(&"repo") && !sandbox_volumes.contains(&"config"));
    }

    #[test]
    fn the_harness_never_mounts_the_workspace() {
        let pod = pod_of(&plan(json!({})));
        let harness = container(&pod, "containers", HARNESS_CONTAINER);
        assert!(harness["volumeMounts"].as_array().unwrap().iter().all(|mount| mount["name"] != "workspace"));
    }

    #[test]
    fn no_token_without_push() {
        let pod = pod_of(&plan(json!({"repository": {"push": false}})));
        assert!(!env_names(container(&pod, "containers", HARNESS_CONTAINER)).contains(&"GIT_TOKEN".to_string()));
        assert!(env_names(container(&pod, "initContainers", "clone")).contains(&"GIT_TOKEN".to_string()), "the clone still needs it");
    }

    #[test]
    fn the_pod_is_locked_down() {
        let pod = pod_of(&plan(json!({"sandbox": {"runtimeClassName": "gvisor"}})));
        assert_eq!(pod["automountServiceAccountToken"], false);
        assert_eq!(pod["securityContext"]["runAsNonRoot"], true);
        assert_eq!(pod["runtimeClassName"], "gvisor");
        assert_eq!(container(&pod, "initContainers", "sandbox")["restartPolicy"], "Always");
        let job = job(&plan(json!({})), ObjectMeta::default()).unwrap();
        assert_eq!(job.spec.unwrap().backoff_limit, Some(0));
    }

    #[test]
    fn the_harness_config_pushes_only_the_runs_branch() {
        let config = harness_config(&plan(json!({})));
        assert_eq!(config["git"]["branch"], "sais/fix-1");
        assert_eq!(config["mcp"][0]["keyEnv"], "SAIS_MCP_KEY_0");
        assert_eq!(config["limits"]["maxSteps"], 50);
        assert_eq!(harness_config(&plan(json!({"repository": null})))["git"], Value::Null);
    }

    #[test]
    fn an_own_image_gets_the_task_and_the_stack() {
        let pod = pod_of(&plan(json!({"image": "ghcr.io/me/agent:1"})));
        let agent = container(&pod, "containers", AGENT_CONTAINER);
        let names = env_names(agent);
        for expected in ["SAIS_TASK", "OPENAI_BASE_URL", "OPENAI_API_KEY", "MCP_URL", "MCP_API_KEY", "SAIS_PUSH_BRANCH", "GIT_TOKEN"] {
            assert!(names.contains(&expected.to_string()), "{expected}");
        }
        assert_eq!(pod["initContainers"][0]["name"], "clone");
    }

    #[test]
    fn the_network_is_closed_by_default() {
        let policy = serde_json::to_value(network_policy(&plan(json!({})), ObjectMeta::default()).unwrap()).unwrap();
        let egress = policy["spec"]["egress"].as_array().unwrap();
        assert_eq!(egress.len(), 3, "DNS, the gateway, one MCP server");
        assert_eq!(policy["spec"]["ingress"], json!([]));
        assert!(!policy.to_string().contains("0.0.0.0/0"));
    }

    #[test]
    fn the_internet_never_includes_private_ranges() {
        let spec = json!({"network": {"internet": true, "egress": [{"cidr": "140.82.112.0/20", "ports": [443]}]}});
        let policy = serde_json::to_value(network_policy(&plan(spec), ObjectMeta::default()).unwrap()).unwrap();
        let egress = policy["spec"]["egress"].as_array().unwrap();
        assert_eq!(egress[3]["ports"][0]["port"], 443);
        let internet = &egress[4]["to"][0]["ipBlock"];
        assert_eq!(internet["cidr"], "0.0.0.0/0");
        assert!(internet["except"].as_array().unwrap().contains(&json!("169.254.0.0/16")));
    }
}
