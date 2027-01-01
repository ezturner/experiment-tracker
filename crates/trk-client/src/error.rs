//! Error types for `trk-client`.

use std::time::Duration;

/// Errors returned by [`crate::RunHandle`] and [`crate::sync_spool`].
#[derive(Debug, thiserror::Error)]
pub enum ClientError {
    #[error("invalid argument: {0}")]
    Invalid(String),

    #[error("spool directory locked: {0}")]
    Locked(String),

    #[error("corrupt WAL spool: {0}")]
    Corrupt(String),

    #[error("spool I/O error: {0}")]
    Io(#[from] std::io::Error),

    #[error("spool metadata serialization error: {0}")]
    Json(#[from] serde_json::Error),

    #[error("core error: {0}")]
    Core(#[from] trk_core::Error),

    #[error("HTTP transport error: {0}")]
    Http(#[from] reqwest::Error),

    #[error("server returned HTTP {status} ({code}): {message}")]
    Server { status: u16, code: String, message: String, retry_after: Option<Duration> },

    #[error("background uploader unavailable: {0}")]
    Uploader(String),
}

impl ClientError {
    /// True when the error represents a transient network or server overload condition
    /// that may succeed on retry.
    pub fn is_retryable(&self) -> bool {
        match self {
            // Request-building errors (e.g. invalid header/token characters) and response
            // decoding errors are deterministic and must fail promptly rather than retrying.
            Self::Http(e) => !e.is_builder() && !e.is_decode(),
            Self::Server { status, .. } => matches!(*status, 408 | 429 | 500 | 502 | 503 | 504),
            _ => false,
        }
    }

    /// Server-requested retry delay, if any (`Retry-After` header or JSON `retry_after_ms`).
    pub fn retry_after(&self) -> Option<Duration> {
        match self {
            Self::Server { retry_after, .. } => *retry_after,
            _ => None,
        }
    }
}

pub type Result<T, E = ClientError> = std::result::Result<T, E>;
