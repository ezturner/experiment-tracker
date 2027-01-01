//! Live watch control-plane types and incremental SSE parser shared by server, CLI, desktop and WASM.

use crate::{Error, Result, RunState, Watermarks, check_slug};
use serde::{Deserialize, Serialize};

/// Maximum runs a single `POST /v1/watch` stream may subscribe to at once.
pub const MAX_WATCH_RUNS: usize = 64;
/// Default minimum interval between coalesced events per topic, in milliseconds.
pub const DEFAULT_MIN_INTERVAL_MS: u64 = 150;
/// Bounds enforced by the server on `min_interval_ms`.
pub const MIN_INTERVAL_MS: u64 = 50;
pub const MAX_INTERVAL_MS: u64 = 5_000;

/// What parts of a run changed since the previous tick.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Dirty {
    #[serde(default, skip_serializing_if = "is_false")]
    pub scalars: bool,
    #[serde(default, skip_serializing_if = "is_false")]
    pub detail: bool,
    #[serde(default, skip_serializing_if = "is_false")]
    pub heartbeat: bool,
    #[serde(default, skip_serializing_if = "is_false")]
    pub events: bool,
    #[serde(default, skip_serializing_if = "is_false")]
    pub tables: bool,
}

fn is_false(b: &bool) -> bool {
    !*b
}

impl Dirty {
    pub const SCALARS: Self = Self { scalars: true, detail: false, heartbeat: false, events: false, tables: false };
    pub const DETAIL: Self = Self { scalars: false, detail: true, heartbeat: false, events: false, tables: false };
    pub const HEARTBEAT: Self = Self { scalars: false, detail: false, heartbeat: true, events: false, tables: false };
    pub const EVENTS: Self = Self { scalars: false, detail: false, heartbeat: false, events: true, tables: false };
    pub const TABLES: Self = Self { scalars: false, detail: false, heartbeat: false, events: false, tables: true };
    pub const ALL: Self = Self { scalars: true, detail: true, heartbeat: true, events: true, tables: true };

    pub fn is_empty(self) -> bool {
        !(self.scalars || self.detail || self.heartbeat || self.events || self.tables)
    }

    pub fn merge(&mut self, other: Self) {
        self.scalars |= other.scalars;
        self.detail |= other.detail;
        self.heartbeat |= other.heartbeat;
        self.events |= other.events;
        self.tables |= other.tables;
    }
}

/// Control-plane invalidation tick for one run. Clients react by pulling snapshot-pinned
/// `POST /query` deltas (Data Plane) only when their active viewport actually needs them.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunTick {
    pub project: String,
    pub run: String,
    pub run_id: i64,
    pub snapshot: i64,
    pub lineage_epoch: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub truncate_from_step: Option<i64>,
    pub state: RunState,
    pub watermarks: Watermarks,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_visible_ms: Option<i64>,
    #[serde(default)]
    pub dirty: Dirty,
    #[serde(default, skip_serializing_if = "is_false")]
    pub deleted: bool,
}

/// Compact in-place patch for one active run row in Screen 1's `RunsTable`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct RunRowPatch {
    pub run_id: i64,
    pub name: String,
    pub state: RunState,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub step: Option<i64>,
    pub spike_count: i32,
    pub nan_count: i32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_visible_ms: Option<i64>,
    pub updated_at: i64,
    #[serde(default, skip_serializing_if = "Option::is_none", with = "crate::float::opt")]
    pub loss_lst: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none", with = "crate::float::opt")]
    pub bpb_ckpt: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none", with = "crate::float::opt")]
    pub grad_max: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none", with = "crate::float::opt")]
    pub mfu: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none", with = "crate::float::opt")]
    pub mfu_max: Option<f64>,
}

/// Coalesced project-level fleet diff. Only active runs that changed are listed.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct FleetPatch {
    pub project: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub upserts: Vec<RunRowPatch>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub deleted: Vec<i64>,
    #[serde(default, skip_serializing_if = "is_false")]
    pub resync_required: bool,
}

/// Emitted when a run in the project uploads a new trace or rollout step.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TablesTick {
    pub project: String,
    pub run: String,
    pub kind: String,
    pub step: i64,
}

/// `POST /v1/watch` subscription body.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WatchRequest {
    pub project: String,
    #[serde(default)]
    pub fleet: bool,
    #[serde(default)]
    pub tables: bool,
    #[serde(default)]
    pub runs: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min_interval_ms: Option<u64>,
}

impl WatchRequest {
    pub fn check(&self) -> Result<()> {
        check_slug("project", &self.project)?;
        if !self.fleet && !self.tables && self.runs.is_empty() {
            return Err(Error::invalid("watch request must subscribe to fleet, tables, or at least one run"));
        }
        if self.runs.len() > MAX_WATCH_RUNS {
            return Err(Error::Invalid(format!("at most {MAX_WATCH_RUNS} runs may be watched on one stream")));
        }
        for r in &self.runs {
            check_slug("run", r)?;
        }
        Ok(())
    }

    pub fn interval_ms(&self) -> u64 {
        self.min_interval_ms.unwrap_or(DEFAULT_MIN_INTERVAL_MS).clamp(MIN_INTERVAL_MS, MAX_INTERVAL_MS)
    }
}

/// One event delivered over `text/event-stream` (`POST /v1/watch` or `GET .../runs/{run}/stream`)
/// or emitted locally by `trk-store` tailing in `--dir` mode.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum WatchEvent {
    Hello { store_id: String, instance: String, mode: String, server_time_ms: i64 },
    RunTick(RunTick),
    FleetPatch(FleetPatch),
    TablesChanged(TablesTick),
    Draining { retry_after_ms: u64 },
}

impl WatchEvent {
    pub fn event_name(&self) -> &'static str {
        match self {
            Self::Hello { .. } => "hello",
            Self::RunTick(_) => "run_tick",
            Self::FleetPatch(_) => "fleet_patch",
            Self::TablesChanged(_) => "tables_changed",
            Self::Draining { .. } => "draining",
        }
    }
}

/// Incremental UTF-8 Server-Sent Events parser safe across arbitrary TCP/fetch chunk boundaries.
#[derive(Default, Debug)]
pub struct SseParser {
    buf: Vec<u8>,
    event: Option<String>,
    data: Vec<String>,
    data_bytes: usize,
    /// True if the previous chunk ended with `\r` so a leading `\n` is skipped.
    last_cr: bool,
}

/// One parsed SSE message (`event` + joined `data`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SseMessage {
    pub event: Option<String>,
    pub data: String,
}

/// Cap on buffered incomplete SSE line/event bytes to defend against malformed streams.
const MAX_SSE_BUFFER: usize = 4 << 20;

impl SseParser {
    pub fn new() -> Self {
        Self::default()
    }

    /// Feeds arbitrary bytes and pushes any complete SSE messages into `out`.
    pub fn push(&mut self, mut chunk: &[u8], out: &mut Vec<SseMessage>) -> Result<()> {
        if self.last_cr {
            self.last_cr = false;
            if chunk.first() == Some(&b'\n') {
                chunk = &chunk[1..];
            }
        }
        if self.buf.len().saturating_add(chunk.len()) > MAX_SSE_BUFFER {
            return Err(Error::TooLarge("SSE frame exceeded 4 MiB limit".into()));
        }
        self.buf.extend_from_slice(chunk);

        let mut start = 0;
        let len = self.buf.len();
        let mut i = 0;
        while i < len {
            let b = self.buf[i];
            if b == b'\n' || b == b'\r' {
                let line = std::str::from_utf8(&self.buf[start..i])
                    .map_err(|e| Error::Corrupt(format!("invalid UTF-8 in SSE stream: {e}")))?;
                Self::feed_line(&mut self.event, &mut self.data, &mut self.data_bytes, line, out)?;
                if b == b'\r' {
                    if i + 1 < len {
                        if self.buf[i + 1] == b'\n' {
                            i += 1;
                        }
                    } else {
                        self.last_cr = true;
                    }
                }
                i += 1;
                start = i;
            } else {
                i += 1;
            }
        }
        if start > 0 {
            self.buf.drain(..start);
        }
        Ok(())
    }

    fn feed_line(
        event: &mut Option<String>,
        data: &mut Vec<String>,
        data_bytes: &mut usize,
        line: &str,
        out: &mut Vec<SseMessage>,
    ) -> Result<()> {
        if line.is_empty() {
            if !data.is_empty() {
                let joined = data.join("\n");
                data.clear();
                *data_bytes = 0;
                let ev = event.take();
                out.push(SseMessage { event: ev, data: joined });
            } else {
                *event = None;
                *data_bytes = 0;
            }
            return Ok(());
        }
        // Comments (such as `: keepalive`) are ignored.
        if line.starts_with(':') {
            return Ok(());
        }
        let (field, value) = match line.split_once(':') {
            Some((f, v)) => (f, v.strip_prefix(' ').unwrap_or(v)),
            None => (line, ""),
        };
        match field {
            "event" => {
                if value.len() > 256 {
                    return Err(Error::TooLarge("SSE event name exceeded 256 bytes".into()));
                }
                *event = Some(value.to_owned());
            }
            "data" => {
                let added = value.len().saturating_add(1);
                if data_bytes.saturating_add(added) > MAX_SSE_BUFFER {
                    return Err(Error::TooLarge("SSE event data exceeded 4 MiB limit".into()));
                }
                *data_bytes += added;
                data.push(value.to_owned());
            }
            _ => {}
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sse_parser_handles_chunk_splits_crlf_and_comments() {
        let mut p = SseParser::new();
        let mut out = vec![];
        let payload = concat!(
            ": keepalive\r\n\r\n",
            "event: run_tick\r\n",
            "data: {\"type\":\"draining\",\r\n",
            "data: \"retry_after_ms\":250}\r\n\r\n",
            "data: second\n\n"
        );
        // Feed 1 byte at a time to stress every boundary including `\r` / `\n`.
        for b in payload.as_bytes() {
            p.push(&[*b], &mut out).unwrap();
        }
        assert_eq!(out.len(), 2);
        assert_eq!(out[0].event.as_deref(), Some("run_tick"));
        let ev: WatchEvent = serde_json::from_str(&out[0].data).unwrap();
        assert_eq!(ev, WatchEvent::Draining { retry_after_ms: 250 });
        assert_eq!(out[1], SseMessage { event: None, data: "second".into() });
    }

    #[test]
    fn watch_request_validates_and_clamps() {
        assert!(WatchRequest { project: "east".into(), ..Default::default() }.check().is_err());
        let r = WatchRequest { project: "east".into(), fleet: true, min_interval_ms: Some(10), ..Default::default() };
        r.check().unwrap();
        assert_eq!(r.interval_ms(), MIN_INTERVAL_MS);

        let patch = RunRowPatch {
            run_id: 1,
            name: "r".into(),
            state: RunState::Running,
            step: Some(10),
            spike_count: 1,
            nan_count: 2,
            last_visible_ms: Some(1000),
            updated_at: 1000,
            loss_lst: Some(f64::NAN),
            bpb_ckpt: None,
            grad_max: Some(f64::INFINITY),
            mfu: Some(0.45),
            mfu_max: None,
        };
        let json = serde_json::to_string(&patch).unwrap();
        let back: RunRowPatch = serde_json::from_str(&json).unwrap();
        assert!(back.loss_lst.unwrap().is_nan());
        assert!(back.grad_max.unwrap().is_infinite());
        assert_eq!(back.mfu, Some(0.45));
    }

    #[test]
    fn sse_parser_rejects_oversized_multiline_data() {
        let mut p = SseParser::new();
        let mut out = vec![];
        let line = format!("data: {}\n", "x".repeat(65_536));
        let mut errored = false;
        for _ in 0..80 {
            if p.push(line.as_bytes(), &mut out).is_err() {
                errored = true;
                break;
            }
        }
        assert!(errored, "multi-line data exceeding 4 MiB must return TooLarge");
    }
}
