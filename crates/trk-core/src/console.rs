//! Append-only, secret-redacted console log chunks (`POST/GET /v1/projects/{p}/runs/{r}/logs`).

use crate::{Error, Result, check_text, redact};
use serde::{Deserialize, Serialize};

/// Maximum uncompressed payload size per uploaded console log chunk (1 MiB).
pub const MAX_CONSOLE_CHUNK_BYTES: usize = 1 << 20;
/// Maximum lines in a single uploaded console log chunk.
pub const MAX_CONSOLE_LINES_PER_CHUNK: usize = 16_384;
/// Default number of tail lines returned by `GET .../logs` when `tail` is omitted.
pub const DEFAULT_CONSOLE_TAIL: usize = 200;
/// Maximum lines returned in a single `GET .../logs` response.
pub const MAX_CONSOLE_TAIL: usize = 5_000;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ConsoleStream {
    Stdout,
    Stderr,
    #[default]
    Combined,
}

impl ConsoleStream {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Stdout => "stdout",
            Self::Stderr => "stderr",
            Self::Combined => "combined",
        }
    }

    pub fn parse(s: &str) -> Result<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "stdout" | "out" => Ok(Self::Stdout),
            "stderr" | "err" => Ok(Self::Stderr),
            "combined" | "all" | "" => Ok(Self::Combined),
            other => {
                Err(Error::Invalid(format!("unknown console stream '{other}'; expected stdout, stderr or combined")))
            }
        }
    }
}

/// Request body for `POST /v1/projects/{project}/runs/{run}/logs`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct ConsoleChunkUpload {
    /// Target attempt id; defaults to the newest non-deleted attempt when omitted.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub attempt: Option<i32>,
    /// Target writer id; defaults to `0` or registered `writer_label` when omitted.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub writer: Option<i32>,
    /// Optional human-readable writer label (e.g. `rank-0`, `compat/history`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub writer_label: Option<String>,
    /// 0-based idempotent chunk sequence per `(attempt, writer, stream)`.
    #[serde(default)]
    pub chunk_seq: i64,
    #[serde(default)]
    pub stream: ConsoleStream,
    /// Optional wall-clock timestamp in ms; server fills current time if omitted.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub time_ms: Option<i64>,
    #[serde(default)]
    pub lines: Vec<String>,
}

impl ConsoleChunkUpload {
    /// Validates bounds, strips NUL characters, and redacts credentials from every line.
    pub fn validate_and_redact(&mut self) -> Result<usize> {
        if self.chunk_seq < 0 {
            return Err(Error::invalid("chunk_seq must be >= 0"));
        }
        if let Some(label) = &self.writer_label {
            check_text("writer_label", label, 256)?;
        }
        if self.lines.is_empty() {
            return Err(Error::invalid("console log chunk must contain at least one line"));
        }
        if self.lines.len() > MAX_CONSOLE_LINES_PER_CHUNK {
            return Err(Error::TooLarge(format!(
                "console log chunk has {} lines, exceeding max {MAX_CONSOLE_LINES_PER_CHUNK}",
                self.lines.len()
            )));
        }
        let mut total_bytes = 0usize;
        for line in &mut self.lines {
            if line.contains('\0') {
                *line = line.replace('\0', "");
            }
            let clean = redact::text(line);
            if clean != *line {
                *line = clean;
            }
            // Count newline separator too.
            total_bytes = total_bytes.saturating_add(line.len() + 1);
            if total_bytes > MAX_CONSOLE_CHUNK_BYTES {
                return Err(Error::TooLarge(format!(
                    "console log chunk exceeds {} KiB limit",
                    MAX_CONSOLE_CHUNK_BYTES >> 10
                )));
            }
        }
        Ok(total_bytes)
    }
}

/// Receipt returned by `POST /v1/projects/{project}/runs/{run}/logs`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConsoleChunkInfo {
    pub attempt: i32,
    pub writer: i32,
    pub writer_label: String,
    pub chunk_seq: i64,
    pub stream: ConsoleStream,
    pub lines: usize,
    pub bytes: usize,
    pub duplicate: bool,
}

/// Query parameters for `GET /v1/projects/{project}/runs/{run}/logs`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConsoleLogQuery {
    #[serde(default)]
    pub attempt: Option<i32>,
    #[serde(default)]
    pub writer: Option<String>,
    #[serde(default)]
    pub stream: Option<String>,
    /// Return only chunks with `chunk_seq > after_seq`.
    #[serde(default)]
    pub after_seq: Option<i64>,
    /// Return at most the last `tail` matching lines (default 200, max 5000).
    #[serde(default)]
    pub tail: Option<usize>,
    /// Optional case-insensitive substring filter.
    #[serde(default)]
    pub q: Option<String>,
}

/// One console log line returned to the UI, CLI, or MCP.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConsoleLine {
    pub attempt: i32,
    pub writer: String,
    pub stream: ConsoleStream,
    pub chunk_seq: i64,
    pub line_no: i64,
    pub time_ms: i64,
    pub text: String,
}

/// Response body for `GET /v1/projects/{project}/runs/{run}/logs`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConsoleLogPage {
    pub lines: Vec<ConsoleLine>,
    pub total_chunks: usize,
    pub total_lines: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_seq: Option<i64>,
    #[serde(default)]
    pub truncated: bool,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn redacts_secrets_and_strips_nuls_in_console_chunks() {
        let mut up = ConsoleChunkUpload {
            chunk_seq: 0,
            stream: ConsoleStream::Stderr,
            lines: vec![
                "step 10 loss=2.41".into(),
                "auth header: Bearer sk-abcdefghijklmnopqrstuvwxyz012345".into(),
                "HF_TOKEN=hf_1234567890abcdefghij\0ok".into(),
            ],
            ..ConsoleChunkUpload::default()
        };
        let bytes = up.validate_and_redact().unwrap();
        assert!(bytes > 0);
        assert_eq!(up.lines[0], "step 10 loss=2.41");
        assert!(!up.lines[1].contains("sk-abcdef"), "{}", up.lines[1]);
        assert!(up.lines[1].contains(redact::MASK));
        assert!(!up.lines[2].contains("hf_123456") && !up.lines[2].contains('\0'), "{}", up.lines[2]);
    }

    #[test]
    fn rejects_empty_negative_and_oversized_chunks() {
        let mut empty = ConsoleChunkUpload::default();
        assert!(empty.validate_and_redact().is_err());

        let mut neg = ConsoleChunkUpload { chunk_seq: -1, lines: vec!["hi".into()], ..ConsoleChunkUpload::default() };
        assert!(neg.validate_and_redact().is_err());

        let mut huge = ConsoleChunkUpload {
            chunk_seq: 0,
            lines: vec!["x".repeat(MAX_CONSOLE_CHUNK_BYTES + 1)],
            ..ConsoleChunkUpload::default()
        };
        assert!(matches!(huge.validate_and_redact(), Err(Error::TooLarge(_))));
    }
}
