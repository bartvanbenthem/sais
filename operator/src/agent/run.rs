//! The AIAgentRun controller: one task, one Job.
//!
//! ```text
//!  Pending ──(agent ready, stack serves its client)──▶ Running ──(Job done)──▶ Succeeded / Failed
//! ```
//!
//! The Job is created once, from the agent as it is then; a run never
//! changes or restarts it. A finished run keeps its status after the Job's
//! TTL removes the Job.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use k8s_openapi::api::batch::v1::Job;
use k8s_openapi::api::core::v1::{ConfigMap, Pod};
use k8s_openapi::api::networking::v1::NetworkPolicy;
use k8s_openapi::apimachinery::pkg::apis::meta::v1::ObjectMeta;
use kube::api::ListParams;
use kube::{Client, ResourceExt};
use serde::Deserialize;
use tracing::{info, warn};

use koprs::controller::{Action, Context, Reconciler};
use koprs::owners::controller_ref;
use koprs::resources::{ensure_resource, get_resource, list_resources_scoped};
use koprs::scope::Namespaced;
use koprs::status::patch_status_namespaced;

use super::pod::{self, AGENT_CONTAINER, HARNESS_CONTAINER, RunPlan};
use super::{access, valid_branch, validate_agent};
use crate::Shared;
use crate::api::{AIAgent, AIAgentRun, AIAgentRunStatus, RunPhase};
use crate::error::{Error, Result};
use crate::platform::FIELD_MANAGER;

/// How long a pending run waits for its next check.
const PENDING_REQUEUE: Duration = Duration::from_secs(20);
/// How long a running run waits for its next check: the Job's changes come
/// sooner, the pod's (an image it can't pull) only with this.
const RUNNING_REQUEUE: Duration = Duration::from_secs(20);
/// How long a run waits after a failed reconcile.
const ERROR_REQUEUE: Duration = Duration::from_secs(15);
/// The longest run name: its objects are `<run>` and `<run>-config`, and the
/// pushed branch `sais/<run>`.
const MAX_RUN_NAME: usize = 52;
/// The longest task, in bytes (sais-agent takes no more).
const MAX_TASK_BYTES: usize = 64 * 1024;
/// How much of your own image's termination message becomes the summary.
const MAX_SUMMARY_BYTES: usize = 4096;

pub struct RunReconciler;

impl Reconciler<AIAgentRun, Shared> for RunReconciler {
    type Error = Error;

    async fn reconcile(&self, cr: Arc<AIAgentRun>, ctx: Arc<Context<Shared>>) -> Result<Action> {
        let status = cr.status.clone().unwrap_or_default();
        if status.phase.is_finished() {
            return Ok(Action::await_change());
        }
        let ns = cr.namespace().unwrap_or_default();
        let next = match status.job.clone() {
            None => start(ctx.client.clone(), &cr, &ctx.data.agent_image, status).await?,
            Some(job) => follow(ctx.client.clone(), ns.clone(), job, status).await?,
        };
        let phase = next.phase;
        patch_status_namespaced::<AIAgentRun, _>(ctx.client.clone(), &ns, &cr.name_any(), next, FIELD_MANAGER).await?;
        Ok(match phase {
            RunPhase::Pending => Action::requeue(PENDING_REQUEUE),
            RunPhase::Running => Action::requeue(RUNNING_REQUEUE),
            RunPhase::Succeeded | RunPhase::Failed => Action::await_change(),
        })
    }

    fn error_policy(&self, cr: Arc<AIAgentRun>, err: &Error, _ctx: Arc<Context<Shared>>) -> Action {
        warn!(run = %cr.name_any(), namespace = ?cr.namespace(), error = %err, "reconcile failed");
        Action::requeue(ERROR_REQUEUE)
    }

    fn error_label(&self, err: &Error) -> &'static str {
        err.metric_label()
    }
}

fn pending(mut status: AIAgentRunStatus, message: String) -> AIAgentRunStatus {
    status.phase = RunPhase::Pending;
    status.message = message;
    status
}

fn failed(mut status: AIAgentRunStatus, message: String) -> AIAgentRunStatus {
    status.phase = RunPhase::Failed;
    status.message = message;
    status
}

/// What the API server's schema can't check of a run.
pub fn validate_run(name: &str, task: &str, branch: Option<&str>) -> Result<(), String> {
    if name.len() > MAX_RUN_NAME || !super::dns_label(name) {
        return Err(format!("name {name}: a DNS label of at most {MAX_RUN_NAME} characters"));
    }
    if task.trim().is_empty() || task.len() > MAX_TASK_BYTES {
        return Err(format!("task: not empty, at most {MAX_TASK_BYTES} bytes"));
    }
    if let Some(branch) = branch
        && !valid_branch(branch)
    {
        return Err(format!("branch {branch:?}: not a branch name"));
    }
    Ok(())
}

/// Starts the run once its agent can run: the ConfigMap, the NetworkPolicy
/// (before the pod exists), then the Job.
async fn start(client: Client, cr: &AIAgentRun, agent_image: &str, status: AIAgentRunStatus) -> Result<AIAgentRunStatus> {
    let name = cr.name_any();
    let ns = cr.namespace().unwrap_or_default();
    if let Err(problem) = validate_run(&name, &cr.spec.task, cr.spec.branch.as_deref()) {
        return Ok(failed(status, problem));
    }
    let Some(agent) = get_resource::<AIAgent, _>(client.clone(), Namespaced(&ns), &cr.spec.agent).await? else {
        return Ok(pending(status, format!("AIAgent {} doesn't exist", cr.spec.agent)));
    };
    if let Err(problem) = validate_agent(&agent.name_any(), &agent.spec) {
        return Ok(pending(status, format!("AIAgent {}: {problem}", cr.spec.agent)));
    }
    let granted = match access::resolve(client.clone(), ns.clone(), &agent).await? {
        Ok(granted) => granted,
        Err(access::NoAccess(problem)) => return Ok(pending(status, problem)),
    };
    let base_branch = match (&cr.spec.branch, &agent.spec.repository) {
        (Some(branch), _) => branch.clone(),
        (None, Some(repository)) => repository.branch.clone(),
        (None, None) => String::new(),
    };
    let plan = RunPlan {
        run: name.clone(),
        ns: ns.clone(),
        agent: agent.name_any(),
        spec: agent.spec.clone(),
        task: cr.spec.task.clone(),
        base_branch,
        access: granted,
        agent_image: agent_image.to_string(),
    };
    create_objects(client, cr, &plan).await?;
    info!(run = %name, namespace = %ns, agent = %plan.agent, "run started");
    let mut next = status;
    next.phase = RunPhase::Running;
    next.message = format!("Job {} started", plan.job_name());
    next.job = Some(plan.job_name());
    Ok(next)
}

async fn create_objects(client: Client, cr: &AIAgentRun, plan: &RunPlan) -> Result<()> {
    let ns = plan.ns.clone();
    let owner = controller_ref(cr)?;
    let meta = |name: String| ObjectMeta {
        name: Some(name),
        namespace: Some(ns.clone()),
        labels: Some(pod::run_labels(plan)),
        owner_references: Some(vec![owner.clone()]),
        ..Default::default()
    };
    if plan.spec.image.is_none() {
        let config = serde_json::to_string_pretty(&pod::harness_config(plan))?;
        let map = ConfigMap {
            metadata: meta(plan.config_name()),
            data: Some(BTreeMap::from([("config.json".to_string(), config)])),
            ..Default::default()
        };
        ensure_resource(client.clone(), Namespaced(&ns), &map, FIELD_MANAGER).await?;
    }
    let policy: NetworkPolicy = pod::network_policy(plan, meta(plan.run.clone()))?;
    ensure_resource(client.clone(), Namespaced(&ns), &policy, FIELD_MANAGER).await?;
    // A Job's pod template can't change: one that exists (a status patch
    // that failed after it was created) is the run's.
    if get_resource::<Job, _>(client.clone(), Namespaced(&ns), &plan.job_name()).await?.is_none() {
        let job = pod::job(plan, meta(plan.job_name()))?;
        ensure_resource(client, Namespaced(&ns), &job, FIELD_MANAGER).await?;
    }
    Ok(())
}

/// Follows the run's Job: running, or finished with the outcome.
async fn follow(client: Client, ns: String, job_name: String, status: AIAgentRunStatus) -> Result<AIAgentRunStatus> {
    let Some(job) = get_resource::<Job, _>(client.clone(), Namespaced(&ns), &job_name).await? else {
        return Ok(failed(status, format!("Job {job_name} is gone before the run finished")));
    };
    let mut next = status;
    let job_status = job.status.clone().unwrap_or_default();
    next.start_time = job_status.start_time.as_ref().and_then(|time| serde_json::to_value(time).ok()).and_then(|value| value.as_str().map(String::from));
    let Some(ending) = job_ending(&job) else {
        next.phase = RunPhase::Running;
        next.message = match pod_problem(client, &ns, &job_name).await? {
            Some(problem) => format!("running; {problem}"),
            None => "running".into(),
        };
        return Ok(next);
    };
    next.completion_time = job_status.completion_time.as_ref().and_then(|time| serde_json::to_value(time).ok()).and_then(|value| value.as_str().map(String::from));
    let termination = termination_message(client, &ns, &job_name).await?;
    apply_outcome(&mut next, ending, termination);
    info!(run = %job_name, namespace = %ns, phase = ?next.phase, "run finished");
    Ok(next)
}

/// How a Job ended: succeeded, or failed with why. None: still running.
#[derive(Clone, Debug, PartialEq)]
enum JobEnding {
    Succeeded,
    Failed(String),
}

fn job_ending(job: &Job) -> Option<JobEnding> {
    let conditions = job.status.as_ref()?.conditions.as_ref()?;
    for condition in conditions {
        if condition.status != "True" {
            continue;
        }
        match condition.type_.as_str() {
            "Complete" => return Some(JobEnding::Succeeded),
            "Failed" => {
                let reason = condition.reason.clone().unwrap_or_default();
                let message = condition.message.clone().unwrap_or_default();
                return Some(JobEnding::Failed(format!("{reason}: {message}").trim_matches([':', ' ']).to_string()));
            }
            _ => {}
        }
    }
    None
}

/// The termination message of the harness, or of your own image.
#[derive(Clone, Debug, PartialEq)]
enum Termination {
    Harness(HarnessOutcome),
    Text(String),
    None,
}

/// The harness's outcome (sais-agent's outcome.rs writes it).
#[derive(Clone, Debug, Default, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
struct HarnessOutcome {
    ending: String,
    #[serde(default)]
    summary: String,
    branch: Option<String>,
    commit: Option<String>,
    #[serde(default)]
    changed_files: i64,
    #[serde(default)]
    steps: i64,
    #[serde(default)]
    tokens: i64,
}

/// The run's status from the Job's ending and the termination message.
fn apply_outcome(status: &mut AIAgentRunStatus, ending: JobEnding, termination: Termination) {
    status.phase = match &ending {
        JobEnding::Succeeded => RunPhase::Succeeded,
        JobEnding::Failed(_) => RunPhase::Failed,
    };
    let job_message = match &ending {
        JobEnding::Succeeded => String::new(),
        JobEnding::Failed(why) => why.clone(),
    };
    match termination {
        Termination::Harness(outcome) => {
            status.message = match (&ending, outcome.branch.as_deref()) {
                (JobEnding::Succeeded, Some(branch)) => format!("{}: {} file(s) changed, pushed to {branch}", outcome.ending, outcome.changed_files),
                (JobEnding::Succeeded, None) => format!("{}: {} file(s) changed", outcome.ending, outcome.changed_files),
                (JobEnding::Failed(_), _) => format!("{}: {}", outcome.ending, first_line(&outcome.summary)),
            };
            status.ending = Some(outcome.ending);
            status.summary = Some(outcome.summary);
            status.branch = outcome.branch;
            status.commit = outcome.commit;
            status.changed_files = Some(outcome.changed_files);
            status.steps = Some(outcome.steps);
            status.tokens = Some(outcome.tokens);
        }
        Termination::Text(text) => {
            status.message = if job_message.is_empty() { "finished".into() } else { job_message };
            status.summary = Some(truncate(&text, MAX_SUMMARY_BYTES));
        }
        Termination::None => {
            status.message = if job_message.is_empty() { "finished without an outcome".into() } else { job_message };
        }
    }
}

fn first_line(text: &str) -> &str {
    text.lines().next().unwrap_or("")
}

fn truncate(text: &str, max: usize) -> String {
    if text.len() <= max {
        return text.to_string();
    }
    let mut end = max;
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}...", &text[..end])
}

async fn job_pods(client: Client, ns: &str, job_name: &str) -> Result<Vec<Pod>> {
    let params = ListParams::default().labels(&format!("batch.kubernetes.io/job-name={job_name}"));
    Ok(list_resources_scoped::<Pod, _>(client, Namespaced(ns), params).await?.items)
}

/// The termination message of the run's main container.
async fn termination_message(client: Client, ns: &str, job_name: &str) -> Result<Termination> {
    for pod in job_pods(client, ns, job_name).await? {
        let statuses = pod.status.and_then(|status| status.container_statuses).unwrap_or_default();
        for container in statuses {
            let Some(message) = container.state.and_then(|state| state.terminated).and_then(|terminated| terminated.message) else {
                continue;
            };
            if container.name == HARNESS_CONTAINER {
                return Ok(parse_harness_outcome(&message));
            }
            if container.name == AGENT_CONTAINER {
                return Ok(Termination::Text(message));
            }
        }
    }
    Ok(Termination::None)
}

fn parse_harness_outcome(message: &str) -> Termination {
    match serde_json::from_str::<HarnessOutcome>(message) {
        Ok(outcome) => Termination::Harness(outcome),
        Err(_) => Termination::Text(message.to_string()),
    }
}

/// Why the run's pod isn't getting on, if it waits on something it won't
/// get past alone (no node with room, an image it can't pull, a Secret
/// that's missing).
async fn pod_problem(client: Client, ns: &str, job_name: &str) -> Result<Option<String>> {
    for pod in job_pods(client, ns, job_name).await? {
        let status = pod.status.unwrap_or_default();
        for condition in status.conditions.clone().unwrap_or_default() {
            if condition.type_ == "PodScheduled" && condition.status == "False" && condition.reason.as_deref() == Some("Unschedulable") {
                return Ok(Some(format!("not scheduled: {}", condition.message.unwrap_or_default())));
            }
        }
        let mut statuses = status.init_container_statuses.unwrap_or_default();
        statuses.extend(status.container_statuses.unwrap_or_default());
        for container in statuses {
            let Some(waiting) = container.state.and_then(|state| state.waiting) else {
                continue;
            };
            let reason = waiting.reason.unwrap_or_default();
            if matches!(reason.as_str(), "ImagePullBackOff" | "ErrImagePull" | "CreateContainerConfigError" | "InvalidImageName" | "CrashLoopBackOff") {
                return Ok(Some(format!("container {}: {reason}: {}", container.name, waiting.message.unwrap_or_default())));
            }
        }
    }
    Ok(None)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn validates_runs() {
        assert!(validate_run("fix-1", "fix it", None).is_ok());
        assert!(validate_run(&"x".repeat(53), "fix it", None).is_err());
        assert!(validate_run("fix-1", "  ", None).is_err());
        assert!(validate_run("fix-1", "fix it", Some("a..b")).is_err());
    }

    fn job(conditions: serde_json::Value) -> Job {
        serde_json::from_value(json!({"status": {"conditions": conditions}})).unwrap()
    }

    #[test]
    fn reads_how_a_job_ended() {
        assert_eq!(job_ending(&job(json!([]))), None);
        assert_eq!(job_ending(&job(json!([{"type": "Complete", "status": "True"}]))), Some(JobEnding::Succeeded));
        let deadline = job(json!([{"type": "Failed", "status": "True", "reason": "DeadlineExceeded", "message": "too long"}]));
        assert_eq!(job_ending(&deadline), Some(JobEnding::Failed("DeadlineExceeded: too long".into())));
    }

    #[test]
    fn copies_the_harness_outcome() {
        let message = r#"{"ending":"completed","summary":"Fixed it.\nTests pass.","branch":"sais/fix-1","commit":"abc","changedFiles":2,"steps":7,"tokens":9000}"#;
        let mut status = AIAgentRunStatus::default();
        apply_outcome(&mut status, JobEnding::Succeeded, parse_harness_outcome(message));
        assert_eq!(status.phase, RunPhase::Succeeded);
        assert_eq!(status.message, "completed: 2 file(s) changed, pushed to sais/fix-1");
        assert_eq!(status.branch.as_deref(), Some("sais/fix-1"));
        assert_eq!(status.tokens, Some(9000));
    }

    #[test]
    fn a_failed_harness_says_why() {
        let message = r#"{"ending":"failed","summary":"gateway: HTTP 401\nmore","changedFiles":0,"steps":0,"tokens":0}"#;
        let mut status = AIAgentRunStatus::default();
        apply_outcome(&mut status, JobEnding::Failed("BackoffLimitExceeded".into()), parse_harness_outcome(message));
        assert_eq!(status.phase, RunPhase::Failed);
        assert_eq!(status.message, "failed: gateway: HTTP 401");
    }

    #[test]
    fn an_own_image_reports_text() {
        let mut status = AIAgentRunStatus::default();
        apply_outcome(&mut status, JobEnding::Succeeded, parse_harness_outcome("opened PR 42"));
        assert_eq!(status.summary.as_deref(), Some("opened PR 42"));
        let mut status = AIAgentRunStatus::default();
        apply_outcome(&mut status, JobEnding::Failed("DeadlineExceeded".into()), Termination::None);
        assert_eq!(status.message, "DeadlineExceeded");
    }
}
