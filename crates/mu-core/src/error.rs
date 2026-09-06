use thiserror::Error;

pub type Result<T> = std::result::Result<T, Error>;

#[derive(Debug, Error)]
pub enum Error {
    #[error("invalid input: {0}")]
    Invalid(String),
    #[error("unsupported: {0}")]
    Unsupported(String),
    #[error("unavailable: {0}")]
    Unavailable(String),
    #[error("permission denied: {0}")]
    Denied(String),
    #[error("conflict: {0}")]
    Conflict(String),
    #[error("not found: {0}")]
    NotFound(String),
    #[error("deadline exceeded: {0}")]
    Timeout(String),
    #[error("operation cancelled")]
    Cancelled,
    #[error("storage: {0}")]
    Storage(#[from] sqlx::Error),
    #[error("serialization: {0}")]
    Json(#[from] serde_json::Error),
    #[error("file access: {0}")]
    Io(#[from] std::io::Error),
    #[error("execution backend: {0}")]
    Backend(String),
}

impl Error {
    pub fn code(&self) -> &'static str {
        match self {
            Self::Invalid(_) | Self::Json(_) => "invalid_input",
            Self::Unsupported(_) => "unsupported",
            Self::Unavailable(_) => "unavailable",
            Self::Denied(_) => "denied",
            Self::Conflict(_) => "conflict",
            Self::NotFound(_) => "not_found",
            Self::Timeout(_) => "timeout",
            Self::Cancelled => "cancelled",
            Self::Storage(_) | Self::Io(_) | Self::Backend(_) => "internal",
        }
    }
}
