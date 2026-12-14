//! Installs and upgrades the operators SAIS manages with the helm CLI (Helm 3
//! or 4), shipped in the operator's image.

use std::io::Write;
use std::time::Duration;

use serde::Deserialize;
use tokio::process::Command;
use tracing::{debug, info};

use super::catalog::Planned;
use crate::error::{Error, Result};

/// How much of helm's stderr goes into an error.
const MAX_ERROR_LEN: usize = 1000;

#[derive(Clone, Debug)]
pub struct Helm {
    bin: String,
    timeout: Duration,
}

/// A release as `helm status` reports it.
#[derive(Clone, Debug)]
pub struct Listed {
    /// deployed, failed, pending-install, ...
    pub status: String,
}

#[derive(Deserialize)]
struct StatusJson {
    info: StatusInfo,
}

#[derive(Deserialize)]
struct StatusInfo {
    status: String,
}

impl Helm {
    pub fn new(bin: impl Into<String>, timeout: Duration) -> Self {
        Self { bin: bin.into(), timeout }
    }

    /// The release `name` in `namespace`, if there is one.
    pub async fn get(&self, name: &str, namespace: &str) -> Result<Option<Listed>> {
        // helm status: the same in Helm 3 and 4, whatever the release's state.
        match self.run(&["status", name, "-n", namespace, "-o", "json"]).await {
            Ok(out) => {
                let s: StatusJson = serde_json::from_str(out.trim()).map_err(|e| Error::Helm(format!("helm status: {e}")))?;
                Ok(Some(Listed { status: s.info.status }))
            }
            Err(Error::Helm(msg)) if msg.contains("not found") => Ok(None),
            Err(e) => Err(e),
        }
    }

    /// `helm upgrade --install`, waiting until the release's resources are ready.
    pub async fn upgrade_install(&self, p: &Planned) -> Result<()> {
        let mut file = tempfile::Builder::new().prefix("sais-values-").suffix(".json").tempfile()?;
        // JSON is YAML: helm reads it as a values file.
        file.write_all(serde_json::to_string(&p.values)?.as_bytes())?;
        let values = file.path().to_string_lossy().into_owned();
        let timeout = format!("{}s", self.timeout.as_secs());
        let mut args = vec![
            "upgrade", "--install", &p.name, &p.chart_ref, "--version", &p.version, "-n", &p.namespace,
            "--create-namespace", "--wait", "--timeout", &timeout, "-f", &values,
        ];
        if let Some(repo) = &p.repo {
            args.extend(["--repo", repo.as_str()]);
        }
        info!(release = %p.name, namespace = %p.namespace, chart = %p.chart_ref, version = %p.version, "helm upgrade --install");
        self.run(&args).await.map(|_| ())
    }

    pub async fn uninstall(&self, name: &str, namespace: &str) -> Result<()> {
        info!(release = %name, %namespace, "helm uninstall");
        self.run(&["uninstall", name, "-n", namespace, "--wait", "--ignore-not-found"]).await.map(|_| ())
    }

    async fn run(&self, args: &[&str]) -> Result<String> {
        debug!(bin = %self.bin, ?args, "running helm");
        let out = Command::new(&self.bin)
            .args(args)
            .kill_on_drop(true)
            .output()
            .await
            .map_err(|e| Error::Helm(format!("can't run {}: {e}", self.bin)))?;
        if out.status.success() {
            return Ok(String::from_utf8_lossy(&out.stdout).into_owned());
        }
        let stderr = String::from_utf8_lossy(&out.stderr);
        let mut msg = stderr.trim().to_string();
        if msg.len() > MAX_ERROR_LEN {
            msg = format!("{}…", &msg[..msg.floor_char_boundary(MAX_ERROR_LEN)]);
        }
        Err(Error::Helm(format!("helm {}: {msg}", args.first().unwrap_or(&""))))
    }
}
