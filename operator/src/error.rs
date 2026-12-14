use koprs::error::KubeGenericError;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error(transparent)]
    Koprs(#[from] KubeGenericError),

    #[error(transparent)]
    Kube(#[from] kube::Error),

    #[error("helm: {0}")]
    Helm(String),

    #[error("invalid spec: {0}")]
    Invalid(String),

    #[error(transparent)]
    Json(#[from] serde_json::Error),

    #[error(transparent)]
    Io(#[from] std::io::Error),
}

impl Error {
    /// The `error` label of koprs's reconcile_errors_total: a small fixed set.
    pub fn metric_label(&self) -> &'static str {
        match self {
            Error::Koprs(e) => e.metric_label(),
            Error::Kube(_) => "kube",
            Error::Helm(_) => "helm",
            Error::Invalid(_) => "invalid_spec",
            Error::Json(_) => "serialization",
            Error::Io(_) => "io",
        }
    }
}

pub type Result<T, E = Error> = std::result::Result<T, E>;
