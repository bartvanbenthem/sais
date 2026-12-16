//! sais-operator: SAIS (Sovereign AI Services) on Kubernetes, built on koprs.
//!
//! Three controllers, in one binary or split over deployments
//! (`--controllers`):
//!
//! - `platform`: AIPlatform, the operators the stacks build on, installed with
//!   Helm or taken from the cluster (needs cluster-admin when it installs).
//! - `stacks`: AIStack, one AI service's stack in its namespace.
//! - `agents`: AIAgent and AIAgentRun, coding agents on a stack: one
//!   sandboxed Job per task.
//!
//! `sais-operator crds` prints the CustomResourceDefinitions.

mod agent;
mod api;
mod error;
mod external;
mod platform;
mod stack;
mod util;

use std::sync::Arc;
use std::time::Duration;

use clap::{Parser, Subcommand, ValueEnum};
use k8s_openapi::api::apps::v1::Deployment;
use k8s_openapi::api::batch::v1::Job;
use k8s_openapi::api::core::v1::{ConfigMap, Secret, Service};
use kube::{Api, Client, CustomResourceExt};
use tracing::info;

use koprs::controller::{Context, ControllerBuilder, watcher};

use crate::api::{AIAgent, AIAgentRun, AIPlatform, AIStack};
use crate::platform::helm::Helm;

/// What both controllers share.
pub struct Shared {
    pub helm: Helm,
    /// The sais-mcp image MCP servers run, unless a stack names another.
    pub mcp_image: String,
    /// The sais-agent image of agent runs: the harness, and the clone.
    pub agent_image: String,
}

#[derive(Parser)]
#[command(version, about = "SAIS (Sovereign AI Services): the AI platform operator")]
struct Cli {
    #[command(subcommand)]
    command: Option<Command>,
    #[command(flatten)]
    run: RunArgs,
}

#[derive(Subcommand)]
enum Command {
    /// Run the controllers (the default).
    Run(RunArgs),
    /// Print the CRDs (YAML) for kubectl apply.
    Crds,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
enum Controller {
    Platform,
    Stacks,
    Agents,
}

#[derive(clap::Args, Clone)]
struct RunArgs {
    /// The controllers to run.
    #[arg(long, value_delimiter = ',', default_value = "platform,stacks,agents", env = "SAIS_CONTROLLERS")]
    controllers: Vec<Controller>,
    /// The helm binary (Helm 3 or 4).
    #[arg(long, default_value = "helm", env = "SAIS_HELM")]
    helm: String,
    /// How long one Helm release may take to install.
    #[arg(long, default_value = "600", env = "SAIS_HELM_TIMEOUT_SECONDS")]
    helm_timeout_seconds: u64,
    #[arg(long, default_value = stack::mcp::DEFAULT_IMAGE, env = "SAIS_MCP_IMAGE")]
    mcp_image: String,
    #[arg(long, default_value = DEFAULT_AGENT_IMAGE, env = "SAIS_AGENT_IMAGE")]
    agent_image: String,
    /// Namespace of the leader election leases; none: no leader election.
    #[arg(long, env = "SAIS_LEADER_ELECTION_NAMESPACE")]
    leader_election_namespace: Option<String>,
    #[arg(long, default_value = "8080", env = "SAIS_HEALTH_PORT")]
    health_port: u16,
    #[arg(long, default_value = "9090", env = "SAIS_METRICS_PORT")]
    metrics_port: u16,
    /// Log as JSON lines.
    #[arg(long, env = "SAIS_LOG_JSON")]
    log_json: bool,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let cli = Cli::parse();
    match cli.command {
        Some(Command::Crds) => {
            for crd in [AIPlatform::crd(), AIStack::crd(), AIAgent::crd(), AIAgentRun::crd()] {
                println!("---\n{}", serde_yaml::to_string(&crd)?);
            }
            Ok(())
        }
        Some(Command::Run(args)) => run(args).await,
        None => run(cli.run).await,
    }
}

/// How long one AIPlatform reconcile may take: Helm installs take minutes.
const PLATFORM_RECONCILE_TIMEOUT: Duration = Duration::from_secs(3600);
/// How long one AIStack reconcile may take.
const STACK_RECONCILE_TIMEOUT: Duration = Duration::from_secs(300);
/// How long one AIAgent or AIAgentRun reconcile may take.
const AGENT_RECONCILE_TIMEOUT: Duration = Duration::from_secs(120);
/// The sais-agent image, unless --agent-image names another.
const DEFAULT_AGENT_IMAGE: &str = "ghcr.io/bartvanbenthem/sais-agent:v0.1.0";
/// The label on every object the operator creates.
const MANAGED_SELECTOR: &str = "app.kubernetes.io/managed-by=sais-operator";

impl RunArgs {
    fn runs(&self, controller: Controller) -> bool {
        self.controllers.contains(&controller)
    }

    /// The controller that serves health and metrics: stacks, else platform,
    /// else agents (one port each, one server).
    fn serves_health(&self, controller: Controller) -> bool {
        let host = [Controller::Stacks, Controller::Platform, Controller::Agents].into_iter().find(|candidate| self.runs(*candidate));
        host == Some(controller)
    }
}

async fn run(args: RunArgs) -> anyhow::Result<()> {
    let filter = tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info,kube=warn".into());
    if args.log_json {
        tracing_subscriber::fmt().json().with_env_filter(filter).init();
    } else {
        tracing_subscriber::fmt().with_env_filter(filter).init();
    }
    info!(controllers = ?args.controllers, version = env!("CARGO_PKG_VERSION"), "starting sais-operator");

    let client = Client::try_default().await?;
    let ctx = Context::with_data(client.clone(), Shared {
        helm: Helm::new(args.helm.clone(), Duration::from_secs(args.helm_timeout_seconds)),
        mcp_image: args.mcp_image.clone(),
        agent_image: args.agent_image.clone(),
    });
    if args.controllers.is_empty() {
        anyhow::bail!("--controllers: name platform, stacks, agents or several");
    }
    tokio::try_join!(
        run_platform(args.clone(), client.clone(), ctx.clone()),
        run_stacks(args.clone(), client.clone(), ctx.clone()),
        run_agents(args.clone(), client.clone(), ctx.clone()),
        run_agent_runs(args.clone(), client.clone(), ctx.clone()),
    )?;
    Ok(())
}

/// The AIPlatform controller, when asked for, with the health and metrics
/// servers when the stacks controller doesn't run.
async fn run_platform(args: RunArgs, client: Client, ctx: Arc<Context<Shared>>) -> anyhow::Result<()> {
    if !args.runs(Controller::Platform) {
        return Ok(());
    }
    let mut builder = ControllerBuilder::new(Api::<AIPlatform>::all(client))
        .graceful_shutdown()
        // One Helm operation at a time, and installs take minutes.
        .concurrency(1)
        .reconcile_timeout(PLATFORM_RECONCILE_TIMEOUT);
    if args.serves_health(Controller::Platform) {
        builder = builder.health_port(args.health_port).metrics_port(args.metrics_port);
    }
    if let Some(ns) = &args.leader_election_namespace {
        builder = builder.leader_election(ns.clone(), "sais-operator-platform");
    }
    builder.run(platform::PlatformReconciler, ctx).await?;
    Ok(())
}

/// The AIStack controller, when asked for, with the health and metrics servers.
async fn run_stacks(args: RunArgs, client: Client, ctx: Arc<Context<Shared>>) -> anyhow::Result<()> {
    if !args.runs(Controller::Stacks) {
        return Ok(());
    }
    let owned = || watcher::Config::default().labels(MANAGED_SELECTOR);
    let mut builder = ControllerBuilder::new(Api::<AIStack>::all(client.clone()))
        .graceful_shutdown()
        .health_port(args.health_port)
        .metrics_port(args.metrics_port)
        .reconcile_timeout(STACK_RECONCILE_TIMEOUT)
        // Core kinds only: watching a third-party kind whose CRD isn't
        // installed fails. Those are polled through the requeue.
        .owns(Api::<Secret>::all(client.clone()), owned())
        .owns(Api::<ConfigMap>::all(client.clone()), owned())
        .owns(Api::<Service>::all(client.clone()), owned())
        .owns(Api::<Deployment>::all(client), owned());
    if let Some(ns) = &args.leader_election_namespace {
        builder = builder.leader_election(ns.clone(), "sais-operator-stacks");
    }
    builder.run(stack::StackReconciler, ctx).await?;
    Ok(())
}

/// The AIAgent controller, when asked for.
async fn run_agents(args: RunArgs, client: Client, ctx: Arc<Context<Shared>>) -> anyhow::Result<()> {
    if !args.runs(Controller::Agents) {
        return Ok(());
    }
    let mut builder = ControllerBuilder::new(Api::<AIAgent>::all(client))
        .graceful_shutdown()
        .reconcile_timeout(AGENT_RECONCILE_TIMEOUT);
    if let Some(ns) = &args.leader_election_namespace {
        builder = builder.leader_election(ns.clone(), "sais-operator-agents");
    }
    builder.run(agent::AgentReconciler, ctx).await?;
    Ok(())
}

/// The AIAgentRun controller, when asked for: it follows its Jobs, and
/// serves health and metrics when it's the only controller.
async fn run_agent_runs(args: RunArgs, client: Client, ctx: Arc<Context<Shared>>) -> anyhow::Result<()> {
    if !args.runs(Controller::Agents) {
        return Ok(());
    }
    let owned = watcher::Config::default().labels(MANAGED_SELECTOR);
    let mut builder = ControllerBuilder::new(Api::<AIAgentRun>::all(client.clone()))
        .graceful_shutdown()
        .reconcile_timeout(AGENT_RECONCILE_TIMEOUT)
        .owns(Api::<Job>::all(client), owned);
    if args.serves_health(Controller::Agents) {
        builder = builder.health_port(args.health_port).metrics_port(args.metrics_port);
    }
    if let Some(ns) = &args.leader_election_namespace {
        builder = builder.leader_election(ns.clone(), "sais-operator-agent-runs");
    }
    builder.run(agent::run::RunReconciler, ctx).await?;
    Ok(())
}
