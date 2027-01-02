//! One normalized error type. Raw driver, SQL and I/O errors are logged where they happen and never
//! reach a caller.

#[derive(Debug, Clone, thiserror::Error)]
pub enum Error {
    #[error("not found: {0}")]
    NotFound(String),
    #[error("conflict: {0}")]
    Conflict(String),
    #[error("invalid: {0}")]
    Invalid(String),
    /// Understood, but not allowed for anybody.
    #[error("forbidden: {0}")]
    Forbidden(String),
    #[error("too large: {0}")]
    TooLarge(String),
    #[error("snapshot {requested} has expired; the oldest readable snapshot is {floor}")]
    SnapshotExpired { requested: i64, floor: i64 },
    #[error("busy: {0}")]
    Busy(String),
    #[error("unavailable: {0}")]
    Unavailable(String),
    #[error("unsupported: {0}")]
    Unsupported(String),
    #[error("corrupt: {0}")]
    Corrupt(String),
}

pub type Result<T, E = Error> = std::result::Result<T, E>;

impl Error {
    pub fn invalid(msg: impl Into<String>) -> Self {
        Self::Invalid(msg.into())
    }

    /// Stable machine-readable name used in JSON error bodies.
    pub fn code(&self) -> &'static str {
        match self {
            Self::NotFound(_) => "NotFound",
            Self::Conflict(_) => "Conflict",
            Self::Invalid(_) => "Invalid",
            Self::Forbidden(_) => "Forbidden",
            Self::TooLarge(_) => "TooLarge",
            Self::SnapshotExpired { .. } => "SnapshotExpired",
            Self::Busy(_) => "Busy",
            Self::Unavailable(_) => "Unavailable",
            Self::Unsupported(_) => "Unsupported",
            Self::Corrupt(_) => "Corrupt",
        }
    }

    /// The message without the kind of error in front, for a place that already names it.
    pub fn plain(message: &str) -> &str {
        const KINDS: [&str; 9] = [
            "not found: ",
            "conflict: ",
            "invalid: ",
            "forbidden: ",
            "too large: ",
            "busy: ",
            "unavailable: ",
            "unsupported: ",
            "corrupt: ",
        ];
        KINDS.iter().find_map(|k| message.strip_prefix(k)).unwrap_or(message)
    }

    pub fn http_status(&self) -> u16 {
        match self {
            Self::NotFound(_) => 404,
            Self::Conflict(_) => 409,
            Self::Invalid(_) => 400,
            Self::Forbidden(_) => 403,
            Self::TooLarge(_) => 413,
            Self::SnapshotExpired { .. } => 410,
            Self::Busy(_) => 429,
            Self::Unavailable(_) => 503,
            Self::Unsupported(_) => 501,
            Self::Corrupt(_) => 500,
        }
    }
}

#[cfg(feature = "arrow")]
impl From<arrow_schema::ArrowError> for Error {
    fn from(e: arrow_schema::ArrowError) -> Self {
        Self::Invalid(format!("arrow: {e}"))
    }
}
