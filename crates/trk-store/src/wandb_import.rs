//! Streaming importer for W&B Parquet exports (`wandb-history`, `wandb-events`), run metadata
//! JSON, `mtracker` lifecycle events, and paginated W&B project catalogs (JSONL).
//!
//! Designed for very wide (4,000+ columns), multi-gigabyte Parquet files:
//! - Pass 1 projects only `_step` and `_timestamp` to detect attempts/rewinds and build the row
//!   timeline.
//! - Pass 2 streams scalar columns in bounded column windows via Parquet `ProjectionMask` directly
//!   into [`write_scalars`] and `wandb.Histogram` struct columns into [`write_counts`], keeping
//!   peak memory bounded regardless of file size.

use crate::{
    blocking,
    catalog::{LineageRef, Op, RunHead},
    engine::{
        counts::{CountRow, CountSource, write_counts},
        publish,
        rows::Rows,
        segment_path, sync_parts,
        write::{SeriesSource, SeriesSpec, write_scalars},
    },
    io_err, now_ms,
    store::Store,
    traits::{IdKind, PartKind, SegmentPart},
};
use arrow_array::{
    Array, BooleanArray, Float32Array, Float64Array, Int8Array, Int16Array, Int32Array, Int64Array, ListArray,
    RecordBatch, StructArray, UInt8Array, UInt16Array, UInt32Array, UInt64Array,
};
use arrow_schema::{DataType, Schema};
use bytes::Bytes;
use parking_lot::Mutex;
use parquet::arrow::{ProjectionMask, arrow_reader::ParquetRecordBatchReaderBuilder};
use rayon::prelude::*;
use rustc_hash::FxHashMap;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value as Json, json};
use std::{
    collections::{BTreeMap, HashMap, HashSet},
    fs::File,
    io::{BufRead, BufReader},
    ops::Range,
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering::Relaxed},
    },
    time::Instant,
};
use trk_core::{
    AttemptRecord, CheckpointInput, CheckpointRole, Clock, Error, Event, GlobalAttemptId, HistoryParent, MAX_STEP,
    MetricSpec, NULL, ProjectId, Result, RunId, RunRecordV4, RunState, SchemaOrPlacementSpec, Summary, SummaryValues,
    WriterId, WriterRecord, WriterRole, WriterSpec, check_slug,
};

/// Built-in parent hints for the early Marin 535B hero segments logged before
/// `config.hero_wandb_fork_from` was added to the launcher.
///
/// Format: `(child_run_name, parent_run_name, optional_explicit_fork_step)`.
/// When `fork_step` is `None`, the importer derives `child_first_step - 1`.
pub const MARIN_HERO_LINEAGE: &[(&str, &str, Option<i64>)] = &[
    ("hero-wd-gate-router-p02-step58k", "hero-12d8b6f0-dee637", None),
    ("hero-ragged_a2a-ep-step81k", "hero-wd-gate-router-p02-step58k", Some(81_715)),
    ("hero-ragged_a2a-nccl2307-ep-step81k", "hero-wd-gate-router-p02-step58k", Some(81_715)),
    ("hero-mix-996f4891-step108k", "hero-ragged_a2a-nccl2307-ep-step81k", Some(107_999)),
    ("hero-nopdl-step108k", "hero-mix-996f4891-step108k", Some(108_777)),
    ("hero-main-step121638", "hero-nopdl-step108k", Some(121_637)),
    ("hero-fa4sm100-nomask-step146k", "hero-main-step121638", Some(146_138)),
    ("hero-mfu30-step231k", "hero-fa4sm100-nomask-step146k", Some(231_463)),
    ("hero-ctx16k-step257k", "hero-mfu30-step231k", Some(257_552)),
    ("hero-gradclip-step356k", "hero-ctx16k-step257k", Some(356_530)),
    ("hero-ctx65k-step372k", "hero-gradclip-step356k", Some(371_999)),
    ("hero-lce-global184-step390k", "hero-ctx65k-step372k", Some(390_250)),
    ("hero-lce-log65536sq-step390k", "hero-ctx65k-step372k", Some(390_250)),
];

/// Maximum distinct histogram schemas registered per metric before falling back to a canonical
/// uniform-edges schema.
const MAX_SCHEMAS_PER_METRIC: usize = 16;

/// Input specification for importing a single W&B Parquet run.
#[derive(Clone, Debug)]
pub struct WandbRunInput {
    pub run_name: String,
    pub history_parquet: PathBuf,
    pub events_parquet: Option<PathBuf>,
    pub meta_json: Option<PathBuf>,
    pub mtracker_events: Vec<MtrackerEvent>,
    pub parent_run: Option<String>,
    pub fork_step: Option<i64>,
    pub recount: bool,
}

/// Summary of one imported run.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct ImportRunReport {
    pub project: String,
    pub run_name: String,
    pub run_id: i64,
    pub attempts: usize,
    pub scalar_metrics: usize,
    pub count_metrics: usize,
    pub hardware_metrics: usize,
    pub scalar_rows: u64,
    pub count_rows: u64,
    pub hardware_rows: u64,
    pub nan_rows: u64,
    pub histogram_fallbacks: u64,
    pub raw_bytes: u64,
    pub trk_parquet_bytes: u64,
    pub trk_sidecar_bytes: u64,
    pub first_step: Option<i64>,
    pub last_step: Option<i64>,
    pub parent_run: Option<String>,
    pub fork_step: Option<i64>,
    pub events_imported: usize,
    pub took_ms: u64,
}

impl ImportRunReport {
    pub fn trk_total_bytes(&self) -> u64 {
        self.trk_parquet_bytes + self.trk_sidecar_bytes
    }
    pub fn total_rows(&self) -> u64 {
        self.scalar_rows + self.count_rows + self.hardware_rows
    }
}

/// Summary of a bulk catalog JSONL import.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct CatalogImportReport {
    pub project: String,
    pub runs_imported: usize,
    pub runs_skipped: usize,
    pub took_ms: u64,
}

/// Lifecycle event parsed from `mtracker.oa.dev/api/pages/hero-run-535b/events`.
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct MtrackerEvent {
    #[serde(default)]
    pub date: Option<String>,
    #[serde(default)]
    pub step: Option<i64>,
    #[serde(rename = "type", default)]
    pub kind: Option<String>,
    #[serde(default)]
    pub label: Option<String>,
    #[serde(default)]
    pub text: Option<String>,
    #[serde(default)]
    pub url: Option<String>,
    #[serde(default)]
    pub manual: Option<bool>,
}

impl MtrackerEvent {
    /// Extracts the W&B run name from `url` when it points to `.../runs/<name>`.
    pub fn referenced_run(&self) -> Option<&str> {
        let url = self.url.as_deref()?;
        let (_, tail) = url.split_once("/runs/")?;
        let name = tail.split(['?', '#', '/']).next()?;
        (!name.is_empty()).then_some(name)
    }
}

/// Loads an `mtracker` events JSON array from disk.
pub fn load_mtracker_events(path: &Path) -> Result<Vec<MtrackerEvent>> {
    let raw = std::fs::read(path).map_err(io_err("read mtracker events"))?;
    serde_json::from_slice(&raw)
        .map_err(|e| Error::Invalid(format!("invalid mtracker events JSON {}: {e}", path.display())))
}

// ------------------------------------------------------------------------------------- metadata

/// Raw W&B run metadata JSON (from GraphQL `meta.json` or catalog JSONL).
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
struct WandbMeta {
    #[serde(default)]
    name: Option<String>,
    #[serde(default)]
    display_name: Option<String>,
    #[serde(default)]
    state: Option<String>,
    #[serde(default)]
    created_at: Option<String>,
    #[serde(default)]
    heartbeat_at: Option<String>,
    #[serde(default)]
    group: Option<String>,
    #[serde(default)]
    tags: Vec<String>,
    #[serde(default)]
    notes: Option<String>,
    #[serde(default)]
    commit: Option<String>,
    #[serde(default)]
    host: Option<String>,
    #[serde(default)]
    run_info: Option<WandbRunInfo>,
    #[serde(default)]
    config: Option<Json>,
    #[serde(default)]
    summary_metrics: Option<Json>,
}

#[derive(Clone, Debug, Default, Deserialize)]
struct WandbRunInfo {
    #[serde(default)]
    program: Option<String>,
    #[serde(default)]
    args: Vec<String>,
    #[serde(default)]
    git: Option<WandbGit>,
}

#[derive(Clone, Debug, Default, Deserialize)]
struct WandbGit {
    #[serde(default)]
    commit: Option<String>,
}

/// Unwraps W&B's `{"desc": null, "value": X}` top-level config entries and drops `_wandb`.
fn unwrap_wandb_config(raw: &Json) -> Json {
    let parsed = match raw {
        Json::String(s) => serde_json::from_str::<Json>(s).unwrap_or(Json::Null),
        other => other.clone(),
    };
    let Json::Object(map) = parsed else {
        return json!({});
    };
    let mut out = Map::new();
    for (k, v) in map {
        if k == "_wandb" {
            continue;
        }
        let unwrapped = match v {
            Json::Object(mut obj) if obj.contains_key("value") && obj.len() <= 2 => {
                obj.remove("value").unwrap_or(Json::Null)
            }
            other => other,
        };
        out.insert(k, unwrapped);
    }
    Json::Object(out)
}

/// Compacts a catalog run's config for 127k-scale memory efficiency while keeping all scalar/nested
/// hyperparameters filterable in `SummaryCache`.
fn compact_catalog_config(raw: &Json) -> Json {
    let unwrapped = unwrap_wandb_config(raw);
    fn prune(v: Json, depth: usize) -> Option<Json> {
        match v {
            Json::Null | Json::Array(_) => None,
            Json::Bool(_) | Json::Number(_) => Some(v),
            Json::String(s) => (s.len() <= 160).then_some(Json::String(s)),
            Json::Object(map) => {
                if depth >= 3 {
                    return None;
                }
                let mut out = Map::new();
                for (k, val) in map {
                    // Drop huge per-shard / data mixture tables in bulk catalog runs.
                    if matches!(k.as_str(), "components" | "mixture_weights" | "weights" | "eval_harness") {
                        continue;
                    }
                    if let Some(kept) = prune(val, depth + 1) {
                        out.insert(k, kept);
                    }
                }
                (!out.is_empty()).then_some(Json::Object(out))
            }
        }
    }
    prune(unwrapped, 0).unwrap_or_else(|| json!({}))
}

fn parse_summary_json(raw: &Json) -> Option<Map<String, Json>> {
    match raw {
        Json::Object(m) => Some(m.clone()),
        Json::String(s) => serde_json::from_str::<Json>(s).ok().and_then(|v| match v {
            Json::Object(m) => Some(m),
            _ => None,
        }),
        _ => None,
    }
}

fn parse_wandb_state(s: Option<&str>) -> RunState {
    match s.unwrap_or("finished").to_ascii_lowercase().as_str() {
        "running" => RunState::Running,
        "finished" => RunState::Finished,
        "failed" => RunState::Failed,
        "crashed" => RunState::Crashed,
        "killed" | "canceled" | "cancelled" => RunState::Killed,
        "preempted" => RunState::Preempted,
        "created" | "queued" => RunState::Created,
        _ => RunState::Finished,
    }
}

/// Parses an RFC-3339 UTC timestamp (`YYYY-MM-DDTHH:MM:SS[.fff]Z`) into epoch milliseconds.
pub fn parse_iso8601_ms(s: &str) -> Option<i64> {
    let s = s.trim().strip_suffix('Z').or_else(|| s.trim().strip_suffix("+00:00"))?;
    let (date, time) = s.split_once('T')?;
    let mut d = date.split('-');
    let year: i64 = d.next()?.parse().ok()?;
    let month: i64 = d.next()?.parse().ok()?;
    let day: i64 = d.next()?.parse().ok()?;
    if !(1..=12).contains(&month) || !(1..=31).contains(&day) {
        return None;
    }
    let (hms, frac) = match time.split_once('.') {
        Some((a, b)) => (a, Some(b)),
        None => (time, None),
    };
    let mut t = hms.split(':');
    let hour: i64 = t.next()?.parse().ok()?;
    let min: i64 = t.next()?.parse().ok()?;
    let sec: i64 = t.next()?.parse().ok()?;
    let ms: i64 = match frac {
        Some(f) => {
            let digits: String = f.chars().take_while(char::is_ascii_digit).take(3).collect();
            let mut val: i64 = digits.parse().unwrap_or(0);
            for _ in digits.len()..3 {
                val *= 10;
            }
            val
        }
        None => 0,
    };
    // Howard Hinnant's civil-from-days inverse algorithm (Gregorian calendar).
    let y = year - i64::from(month <= 2);
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let m = month + if month > 2 { -3 } else { 9 };
    let doy = (153 * m + 2) / 5 + day - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    let days = era * 146_097 + doe - 719_468;
    Some(((days * 86_400 + hour * 3600 + min * 60 + sec) * 1000) + ms)
}

/// Sanitizes an arbitrary W&B run name to a valid trk slug `[A-Za-z0-9._-]{1,128}`.
pub fn sanitize_slug(raw: &str) -> String {
    let mut s: String = raw
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-') { c } else { '_' })
        .take(128)
        .collect();
    if s.is_empty() || s == "." || s == ".." {
        s = format!("run_{}", &blake3::hash(raw.as_bytes()).to_hex()[..12]);
    }
    s
}

/// Parses `hero_wandb_fork_from` strings like `"hero-ctx65k-step372k?_step=390250"`.
pub fn parse_fork_from(val: &str) -> Option<(String, Option<i64>)> {
    let s = val.trim();
    if s.is_empty() {
        return None;
    }
    if let Some((parent, query)) = s.split_once('?') {
        let mut step = None;
        for part in query.split('&') {
            if let Some((k, v)) = part.split_once('=')
                && (k == "_step" || k == "step")
            {
                step = v.parse::<i64>().ok();
            }
        }
        Some((parent.to_owned(), step))
    } else {
        Some((s.to_owned(), None))
    }
}

fn extract_fork_from_config(config: &Json) -> Option<(String, Option<i64>)> {
    config.get("hero_wandb_fork_from").and_then(Json::as_str).and_then(parse_fork_from)
}

fn extract_handoff_checkpoint(config: &Json) -> Option<CheckpointInput> {
    let uri = config.get("hero_handoff_checkpoint").and_then(Json::as_str)?;
    if uri.is_empty() {
        return None;
    }
    let source_step = uri
        .rsplit_once("step-")
        .and_then(|(_, rest)| rest.chars().take_while(char::is_ascii_digit).collect::<String>().parse::<i64>().ok());
    Some(CheckpointInput { uri: uri.to_owned(), role: CheckpointRole::Weights, weight: None, source_step })
}

// ------------------------------------------------------------------------------------- schema inspection

#[derive(Clone, Debug)]
struct ScalarColPlan {
    metric_name: String,
    /// Top-level column index in the Parquet Arrow schema.
    root_col: usize,
    /// Field path inside a nested Struct (empty for top-level numeric columns).
    struct_path: Vec<usize>,
    clock: Clock,
    from_events: bool,
}

#[derive(Clone, Debug)]
struct HistColPlan {
    metric_name: String,
    root_col: usize,
    is_routing: bool,
}

fn is_numeric_or_bool(dt: &DataType) -> bool {
    matches!(
        dt,
        DataType::Float64
            | DataType::Float32
            | DataType::Int64
            | DataType::Int32
            | DataType::Int16
            | DataType::Int8
            | DataType::UInt64
            | DataType::UInt32
            | DataType::UInt16
            | DataType::UInt8
            | DataType::Boolean
    )
}

fn is_wandb_histogram(dt: &DataType) -> bool {
    let DataType::Struct(fields) = dt else { return false };
    let has_values = fields.iter().any(|f| f.name() == "values" && matches!(f.data_type(), DataType::List(_)));
    let has_bins = fields.iter().any(|f| f.name() == "bins" || f.name() == "packedBins");
    has_values && has_bins
}

fn normalize_metric_name(name: &str, force_hardware: bool) -> (String, Clock) {
    if force_hardware {
        let norm = if let Some(rest) = name.strip_prefix("system.") {
            format!("system/{rest}")
        } else if name.starts_with("system/") {
            name.to_owned()
        } else {
            format!("system/{name}")
        };
        (norm, Clock::WallTime)
    } else if let Some(rest) = name.strip_prefix("system.") {
        (format!("system/{rest}"), Clock::WallTime)
    } else if name.starts_with("system/") {
        (name.to_owned(), Clock::WallTime)
    } else {
        (name.to_owned(), Clock::Step)
    }
}

fn flatten_struct_fields(
    prefix: &str,
    root_col: usize,
    path: &mut Vec<usize>,
    dt: &DataType,
    force_hardware: bool,
    out: &mut Vec<ScalarColPlan>,
) {
    let DataType::Struct(fields) = dt else { return };
    for (idx, f) in fields.iter().enumerate() {
        let name = format!("{prefix}.{}", f.name());
        path.push(idx);
        if is_numeric_or_bool(f.data_type()) {
            let (metric_name, clock) = normalize_metric_name(&name, force_hardware);
            out.push(ScalarColPlan {
                metric_name,
                root_col,
                struct_path: path.clone(),
                clock,
                from_events: force_hardware,
            });
        } else if matches!(f.data_type(), DataType::Struct(_)) && !is_wandb_histogram(f.data_type()) {
            flatten_struct_fields(&name, root_col, path, f.data_type(), force_hardware, out);
        }
        path.pop();
    }
}

fn classify_history_schema(schema: &Schema) -> (Vec<ScalarColPlan>, Vec<HistColPlan>) {
    let mut scalars = vec![];
    let mut hists = vec![];
    for (idx, field) in schema.fields().iter().enumerate() {
        let name = field.name().as_str();
        if matches!(name, "_step" | "_timestamp" | "_runtime" | "_wandb") {
            continue;
        }
        let dt = field.data_type();
        if is_numeric_or_bool(dt) {
            let (metric_name, clock) = normalize_metric_name(name, false);
            scalars.push(ScalarColPlan { metric_name, root_col: idx, struct_path: vec![], clock, from_events: false });
        } else if is_wandb_histogram(dt) {
            let lower = name.to_ascii_lowercase();
            let is_routing = lower.contains("router") || lower.contains("routing") || lower.contains("expert");
            hists.push(HistColPlan { metric_name: name.to_owned(), root_col: idx, is_routing });
        } else if matches!(dt, DataType::Struct(_)) {
            let mut path = vec![];
            flatten_struct_fields(name, idx, &mut path, dt, false, &mut scalars);
        }
    }
    (scalars, hists)
}

fn classify_events_schema(schema: &Schema) -> Vec<ScalarColPlan> {
    let mut out = vec![];
    for (idx, field) in schema.fields().iter().enumerate() {
        let name = field.name().as_str();
        if matches!(name, "_step" | "_timestamp" | "_runtime" | "_wandb") {
            continue;
        }
        let dt = field.data_type();
        if is_numeric_or_bool(dt) {
            let (metric_name, clock) = normalize_metric_name(name, true);
            out.push(ScalarColPlan { metric_name, root_col: idx, struct_path: vec![], clock, from_events: true });
        } else if matches!(dt, DataType::Struct(_)) {
            let mut path = vec![];
            flatten_struct_fields(name, idx, &mut path, dt, true, &mut out);
        }
    }
    out
}

// ------------------------------------------------------------------------------------- timeline & attempts

#[derive(Clone, Debug)]
struct RowGroupSpan {
    index: usize,
    start: usize,
    end: usize,
}

#[derive(Clone, Debug)]
struct AttemptPlan {
    number: i32,
    id: GlobalAttemptId,
    created_rev: i64,
    data_rev: i64,
    row_range: Range<usize>,
    first_step: i64,
    last_step: i64,
    resume_step: Option<i64>,
    started_at_ms: i64,
    ended_at_ms: i64,
    events_row_range: Range<usize>,
}

struct TimelineScan {
    row_steps: Vec<Option<i64>>,
    row_time_ms: Vec<i64>,
    row_groups: Vec<RowGroupSpan>,
    attempts: Vec<AttemptPlan>,
}

fn array_to_f64(arr: &dyn Array, idx: usize) -> Option<f64> {
    if arr.is_null(idx) {
        return None;
    }
    Some(match arr.data_type() {
        DataType::Float64 => arr.as_any().downcast_ref::<Float64Array>()?.value(idx),
        DataType::Float32 => f64::from(arr.as_any().downcast_ref::<Float32Array>()?.value(idx)),
        DataType::Int64 => arr.as_any().downcast_ref::<Int64Array>()?.value(idx) as f64,
        DataType::Int32 => f64::from(arr.as_any().downcast_ref::<Int32Array>()?.value(idx)),
        DataType::Int16 => f64::from(arr.as_any().downcast_ref::<Int16Array>()?.value(idx)),
        DataType::Int8 => f64::from(arr.as_any().downcast_ref::<Int8Array>()?.value(idx)),
        DataType::UInt64 => arr.as_any().downcast_ref::<UInt64Array>()?.value(idx) as f64,
        DataType::UInt32 => f64::from(arr.as_any().downcast_ref::<UInt32Array>()?.value(idx)),
        DataType::UInt16 => f64::from(arr.as_any().downcast_ref::<UInt16Array>()?.value(idx)),
        DataType::UInt8 => f64::from(arr.as_any().downcast_ref::<UInt8Array>()?.value(idx)),
        DataType::Boolean => f64::from(u8::from(arr.as_any().downcast_ref::<BooleanArray>()?.value(idx))),
        _ => return None,
    })
}

fn array_to_step(arr: &dyn Array, idx: usize) -> Option<i64> {
    let v = array_to_f64(arr, idx)?;
    if !v.is_finite() || v < 0.0 || v >= MAX_STEP as f64 {
        return None;
    }
    Some(v.round() as i64)
}

fn array_to_time_ms(arr: &dyn Array, idx: usize) -> i64 {
    let Some(v) = array_to_f64(arr, idx) else { return NULL };
    if !v.is_finite() || v <= 0.0 {
        return NULL;
    }
    // W&B `_timestamp` is Unix seconds (f64); handle already-ms values defensively.
    if v >= 1e11 { v.round() as i64 } else { (v * 1000.0).round() as i64 }
}

fn row_group_spans(path: &Path) -> Result<(Arc<Schema>, Vec<RowGroupSpan>, usize)> {
    let file = File::open(path).map_err(io_err("open wandb parquet"))?;
    let builder = ParquetRecordBatchReaderBuilder::try_new(file)
        .map_err(|e| Error::Invalid(format!("invalid parquet {}: {e}", path.display())))?;
    let schema = builder.schema().clone();
    let mut spans = Vec::with_capacity(builder.metadata().num_row_groups());
    let mut off = 0usize;
    for (i, rg) in builder.metadata().row_groups().iter().enumerate() {
        let n = rg.num_rows() as usize;
        spans.push(RowGroupSpan { index: i, start: off, end: off + n });
        off += n;
    }
    Ok((schema, spans, off))
}

fn scan_history_timeline(path: &Path, default_started_ms: i64) -> Result<TimelineScan> {
    let file = File::open(path).map_err(io_err("open history parquet"))?;
    let builder = ParquetRecordBatchReaderBuilder::try_new(file)
        .map_err(|e| Error::Invalid(format!("invalid history parquet {}: {e}", path.display())))?;
    let schema = builder.schema().clone();
    let mut row_groups = Vec::with_capacity(builder.metadata().num_row_groups());
    let mut total_rows = 0usize;
    for (i, rg) in builder.metadata().row_groups().iter().enumerate() {
        let n = rg.num_rows() as usize;
        row_groups.push(RowGroupSpan { index: i, start: total_rows, end: total_rows + n });
        total_rows += n;
    }

    let step_idx = schema.index_of("_step").or_else(|_| schema.index_of("step")).ok();
    let ts_idx = schema.index_of("_timestamp").ok();

    let mut roots = vec![];
    if let Some(i) = step_idx {
        roots.push(i);
    }
    if let Some(i) = ts_idx {
        roots.push(i);
    }
    roots.sort_unstable();
    roots.dedup();

    let mut row_steps = Vec::with_capacity(total_rows);
    let mut row_time_ms = Vec::with_capacity(total_rows);

    if roots.is_empty() {
        for r in 0..total_rows {
            row_steps.push(Some(r as i64));
            row_time_ms.push(default_started_ms);
        }
    } else {
        let mask = ProjectionMask::roots(builder.parquet_schema(), roots.iter().copied());
        let reader = builder
            .with_projection(mask)
            .with_batch_size(65_536)
            .build()
            .map_err(|e| Error::Invalid(format!("read history timeline {}: {e}", path.display())))?;
        let step_pos = step_idx.and_then(|i| roots.iter().position(|r| *r == i));
        let ts_pos = ts_idx.and_then(|i| roots.iter().position(|r| *r == i));
        let mut global_row = 0usize;
        for batch in reader {
            let batch = batch.map_err(|e| Error::Invalid(format!("decode history timeline: {e}")))?;
            let step_col = step_pos.map(|p| batch.column(p));
            let ts_col = ts_pos.map(|p| batch.column(p));
            for i in 0..batch.num_rows() {
                let s = match step_col {
                    Some(c) => array_to_step(c.as_ref(), i),
                    None => Some(global_row as i64),
                };
                let t = match ts_col {
                    Some(c) => array_to_time_ms(c.as_ref(), i),
                    None => NULL,
                };
                row_steps.push(s);
                row_time_ms.push(t);
                global_row += 1;
            }
        }
    }

    // Split into attempts whenever `_step` strictly decreases (checkpoint rewind).
    let mut attempts = vec![];
    let mut cur_start: Option<usize> = None;
    let mut cur_first_step = 0i64;
    let mut cur_last_step = 0i64;
    let mut cur_min_ts = i64::MAX;
    let mut cur_max_ts = i64::MIN;
    let mut prev_step: Option<i64> = None;

    let close_attempt = |attempts: &mut Vec<AttemptPlan>,
                         start: usize,
                         end: usize,
                         first_step: i64,
                         last_step: i64,
                         min_ts: i64,
                         max_ts: i64| {
        let number = attempts.len() as i32 + 1;
        let started = if min_ts == i64::MAX { default_started_ms } else { min_ts };
        let ended = if max_ts == i64::MIN { started } else { max_ts };
        attempts.push(AttemptPlan {
            number,
            id: GlobalAttemptId(0),
            created_rev: (attempts.len() as i64) * 2 + 1,
            data_rev: (attempts.len() as i64) * 2 + 2,
            row_range: start..end,
            first_step,
            last_step,
            resume_step: (number > 1).then_some(first_step),
            started_at_ms: started,
            ended_at_ms: ended,
            events_row_range: 0..0,
        });
    };

    for (i, step_opt) in row_steps.iter().enumerate() {
        let Some(step) = *step_opt else { continue };
        let ts = row_time_ms[i];
        if let Some(prev) = prev_step
            && step < prev
            && let Some(start) = cur_start
        {
            close_attempt(&mut attempts, start, i, cur_first_step, cur_last_step, cur_min_ts, cur_max_ts);
            cur_start = Some(i);
            cur_first_step = step;
            cur_last_step = step;
            cur_min_ts = if ts != NULL { ts } else { i64::MAX };
            cur_max_ts = if ts != NULL { ts } else { i64::MIN };
            prev_step = Some(step);
            continue;
        }
        if cur_start.is_none() {
            cur_start = Some(i);
            cur_first_step = step;
        }
        cur_last_step = step;
        if ts != NULL {
            cur_min_ts = cur_min_ts.min(ts);
            cur_max_ts = cur_max_ts.max(ts);
        }
        prev_step = Some(step);
    }
    if let Some(start) = cur_start {
        close_attempt(&mut attempts, start, row_steps.len(), cur_first_step, cur_last_step, cur_min_ts, cur_max_ts);
    }

    Ok(TimelineScan { row_steps, row_time_ms, row_groups, attempts })
}

struct EventsScan {
    row_time_ms: Vec<i64>,
    row_groups: Vec<RowGroupSpan>,
}

fn scan_events_timeline(path: &Path) -> Result<EventsScan> {
    let file = File::open(path).map_err(io_err("open events parquet"))?;
    let builder = ParquetRecordBatchReaderBuilder::try_new(file)
        .map_err(|e| Error::Invalid(format!("invalid events parquet {}: {e}", path.display())))?;
    let schema = builder.schema().clone();
    let mut row_groups = Vec::with_capacity(builder.metadata().num_row_groups());
    let mut total_rows = 0usize;
    for (i, rg) in builder.metadata().row_groups().iter().enumerate() {
        let n = rg.num_rows() as usize;
        row_groups.push(RowGroupSpan { index: i, start: total_rows, end: total_rows + n });
        total_rows += n;
    }
    let Some(ts_idx) = schema.index_of("_timestamp").ok() else {
        return Ok(EventsScan { row_time_ms: vec![NULL; total_rows], row_groups });
    };
    let mask = ProjectionMask::roots(builder.parquet_schema(), [ts_idx]);
    let reader = builder
        .with_projection(mask)
        .with_batch_size(65_536)
        .build()
        .map_err(|e| Error::Invalid(format!("read events timeline {}: {e}", path.display())))?;
    let mut row_time_ms = Vec::with_capacity(total_rows);
    for batch in reader {
        let batch = batch.map_err(|e| Error::Invalid(format!("decode events timeline: {e}")))?;
        let col = batch.column(0);
        for i in 0..batch.num_rows() {
            row_time_ms.push(array_to_time_ms(col.as_ref(), i));
        }
    }
    Ok(EventsScan { row_time_ms, row_groups })
}

fn overlapping_row_groups(spans: &[RowGroupSpan], range: &Range<usize>) -> (Vec<usize>, usize) {
    let rgs: Vec<usize> =
        spans.iter().filter(|s| s.end > range.start && s.start < range.end).map(|s| s.index).collect();
    let start_row = rgs.first().map_or(0, |&i| spans[i].start);
    (rgs, start_row)
}

// ------------------------------------------------------------------------------------- SeriesSource & CountSource

#[derive(Clone)]
struct BoundScalar {
    spec: SeriesSpec,
    plan: ScalarColPlan,
}

struct ParquetScalarSource {
    history_path: PathBuf,
    events_path: Option<PathBuf>,
    attempt: AttemptPlan,
    row_steps: Arc<Vec<Option<i64>>>,
    row_time_ms: Arc<Vec<i64>>,
    history_rgs: Arc<Vec<RowGroupSpan>>,
    events_time_ms: Arc<Vec<i64>>,
    events_rgs: Arc<Vec<RowGroupSpan>>,
    bound: Vec<BoundScalar>,
    specs: Vec<SeriesSpec>,
    nan_counter: Arc<AtomicU64>,
    scalar_counter: Arc<AtomicU64>,
    hardware_counter: Arc<AtomicU64>,
    /// Optional collector for headline metric summary values (latest/min/max) on the final attempt.
    headline_metrics: Arc<FxHashMap<i32, String>>,
    headline_summary: Arc<Mutex<HashMap<String, SummaryValues>>>,
    collect_summary: bool,
}

fn descend_struct<'a>(mut arr: &'a dyn Array, path: &[usize]) -> Option<&'a dyn Array> {
    for &idx in path {
        let s = arr.as_any().downcast_ref::<StructArray>()?;
        arr = s.column(idx).as_ref();
    }
    Some(arr)
}

/// Upper bound on Parquet root columns projected per reader pass so even short rewind attempts
/// stay bounded in memory.
const MAX_ROOT_COLS_PER_PASS: usize = 256;

fn extract_scalar_rows_from_file(
    path: &Path,
    items: &[(usize, &BoundScalar)],
    row_range: &Range<usize>,
    rg_spans: &[RowGroupSpan],
    steps: Option<&[Option<i64>]>,
    times_ms: &[i64],
    data_rev: i64,
) -> Result<Vec<(usize, Rows)>> {
    if items.is_empty() || row_range.is_empty() {
        return Ok(items.iter().map(|(pos, _)| (*pos, Rows::default())).collect());
    }
    if items.len() > MAX_ROOT_COLS_PER_PASS {
        let mut merged = Vec::with_capacity(items.len());
        for chunk in items.chunks(MAX_ROOT_COLS_PER_PASS) {
            merged.extend(extract_scalar_rows_from_file(path, chunk, row_range, rg_spans, steps, times_ms, data_rev)?);
        }
        return Ok(merged);
    }
    let (rgs, first_global_row) = overlapping_row_groups(rg_spans, row_range);
    if rgs.is_empty() {
        return Ok(items.iter().map(|(pos, _)| (*pos, Rows::default())).collect());
    }

    let mut roots: Vec<usize> = items.iter().map(|(_, b)| b.plan.root_col).collect();
    roots.sort_unstable();
    roots.dedup();
    let root_to_batch_col: FxHashMap<usize, usize> = roots.iter().enumerate().map(|(pos, &r)| (r, pos)).collect();

    let file = File::open(path).map_err(io_err("open parquet for scalar window"))?;
    let builder = ParquetRecordBatchReaderBuilder::try_new(file)
        .map_err(|e| Error::Invalid(format!("open parquet {}: {e}", path.display())))?;
    let mask = ProjectionMask::roots(builder.parquet_schema(), roots.iter().copied());
    let reader = builder
        .with_projection(mask)
        .with_row_groups(rgs)
        .with_batch_size(16_384)
        .build()
        .map_err(|e| Error::Invalid(format!("build parquet reader {}: {e}", path.display())))?;

    let mut out: Vec<Rows> = vec![Rows::default(); items.len()];
    let mut global_row = first_global_row;

    for batch in reader {
        let batch = batch.map_err(|e| Error::Invalid(format!("decode scalar batch: {e}")))?;
        let batch_len = batch.num_rows();
        let batch_start = global_row;
        let batch_end = global_row + batch_len;
        global_row = batch_end;

        if batch_start >= row_range.end {
            break;
        }
        let lo = row_range.start.max(batch_start) - batch_start;
        let hi = row_range.end.min(batch_end).saturating_sub(batch_start);
        if lo >= hi {
            continue;
        }

        // Extract every column in this batch in parallel across items when there are many columns.
        let extract_one = |((_, bound), rows): (&(usize, &BoundScalar), &mut Rows)| {
            let batch_col = root_to_batch_col[&bound.plan.root_col];
            let root_arr = batch.column(batch_col).as_ref();
            let Some(leaf) = descend_struct(root_arr, &bound.plan.struct_path) else { return };
            let clock = bound.spec.clock;
            // Fast path for Float64Array (99%+ of W&B Parquet columns).
            if let Some(f64a) = leaf.as_any().downcast_ref::<Float64Array>() {
                for local_i in lo..hi {
                    if f64a.is_null(local_i) {
                        continue;
                    }
                    let g = batch_start + local_i;
                    let (at, other) = match clock {
                        Clock::Step => {
                            let Some(st) = steps.and_then(|s| s[g]) else { continue };
                            (st, times_ms[g])
                        }
                        Clock::WallTime => {
                            let t = times_ms[g];
                            if t == NULL {
                                continue;
                            }
                            (t, NULL)
                        }
                    };
                    rows.at.push(at);
                    rows.other.push(other);
                    rows.seq.push((g + 1) as i64);
                    rows.rev.push(data_rev);
                    rows.val.push(f64a.value(local_i));
                }
            } else {
                for local_i in lo..hi {
                    let Some(v) = array_to_f64(leaf, local_i) else { continue };
                    let g = batch_start + local_i;
                    let (at, other) = match clock {
                        Clock::Step => {
                            let Some(st) = steps.and_then(|s| s[g]) else { continue };
                            (st, times_ms[g])
                        }
                        Clock::WallTime => {
                            let t = times_ms[g];
                            if t == NULL {
                                continue;
                            }
                            (t, NULL)
                        }
                    };
                    rows.at.push(at);
                    rows.other.push(other);
                    rows.seq.push((g + 1) as i64);
                    rows.rev.push(data_rev);
                    rows.val.push(v);
                }
            }
        };

        if items.len() >= 16 {
            items.par_iter().zip(out.par_iter_mut()).for_each(extract_one);
        } else {
            items.iter().zip(out.iter_mut()).for_each(extract_one);
        }
    }

    Ok(items
        .iter()
        .zip(out)
        .map(|((pos, _), mut rows)| {
            rows.sort();
            (*pos, rows)
        })
        .collect())
}

impl SeriesSource for ParquetScalarSource {
    fn specs(&self) -> &[SeriesSpec] {
        &self.specs
    }

    fn load(&self, range: Range<usize>) -> Result<Vec<Rows>> {
        let len = range.len();
        let mut hist_items = vec![];
        let mut ev_items = vec![];
        for (rel, bound) in self.bound[range.clone()].iter().enumerate() {
            if bound.plan.from_events {
                ev_items.push((rel, bound));
            } else {
                hist_items.push((rel, bound));
            }
        }
        let mut results = vec![Rows::default(); len];
        let hist_loaded = extract_scalar_rows_from_file(
            &self.history_path,
            &hist_items,
            &self.attempt.row_range,
            &self.history_rgs,
            Some(&self.row_steps),
            &self.row_time_ms,
            self.attempt.data_rev,
        )?;
        for (pos, rows) in hist_loaded {
            results[pos] = rows;
        }
        if let Some(ev_path) = &self.events_path
            && !ev_items.is_empty()
        {
            let ev_loaded = extract_scalar_rows_from_file(
                ev_path,
                &ev_items,
                &self.attempt.events_row_range,
                &self.events_rgs,
                None,
                &self.events_time_ms,
                self.attempt.data_rev,
            )?;
            for (pos, rows) in ev_loaded {
                results[pos] = rows;
            }
        }

        // Update counters and headline summaries.
        let mut nans = 0u64;
        let mut scalars = 0u64;
        let mut hw = 0u64;
        let mut summaries = vec![];
        for (bound, rows) in self.bound[range].iter().zip(&results) {
            if rows.is_empty() {
                continue;
            }
            let n = rows.len() as u64;
            if bound.spec.clock == Clock::WallTime {
                hw += n;
            } else {
                scalars += n;
            }
            nans += rows.val.iter().filter(|v| v.is_nan()).count() as u64;
            if self.collect_summary
                && let Some(name) = self.headline_metrics.get(&bound.spec.metric)
            {
                let lst = rows.val.last().copied();
                let mut mn = f64::INFINITY;
                let mut mx = f64::NEG_INFINITY;
                let mut any_finite = false;
                for &v in &rows.val {
                    if !v.is_nan() {
                        mn = mn.min(v);
                        mx = mx.max(v);
                        any_finite = true;
                    }
                }
                let ckpt = if name == "eval_dropless/bpb" || name == "eval/bpb" { lst } else { None };
                summaries.push((
                    name.clone(),
                    SummaryValues {
                        lst,
                        ckpt,
                        min: any_finite.then_some(mn),
                        max: any_finite.then_some(mx),
                        ..SummaryValues::default()
                    },
                ));
            }
        }
        self.nan_counter.fetch_add(nans, Relaxed);
        self.scalar_counter.fetch_add(scalars, Relaxed);
        self.hardware_counter.fetch_add(hw, Relaxed);
        if !summaries.is_empty() {
            let mut lock = self.headline_summary.lock();
            for (k, v) in summaries {
                lock.entry(k).and_modify(|cur| cur.merge(&v)).or_insert(v);
            }
        }
        Ok(results)
    }

    fn single(&self) -> bool {
        // Exact f64 preservation: real Marin runs mix f32-exact metrics with true f64 columns
        // (mixture weights, throughput/tokens_per_second, drop fractions).
        false
    }

    fn has_source_steps(&self) -> bool {
        false
    }
}

/// Deduplicated schema registry for `FixedCounts` histograms/routing tables during a run import.
#[derive(Default)]
struct SchemaRegistry {
    next_id: u32,
    specs: Vec<(u32, SchemaOrPlacementSpec)>,
    /// Keyed by canonical JSON serialization of the spec so identical layouts share one schema_id.
    by_key: HashMap<String, u32>,
    /// Number of distinct schemas seen per metric to trigger clean fallback on varying bins.
    per_metric: HashMap<i32, HashSet<u32>>,
}

impl SchemaRegistry {
    fn new() -> Self {
        Self { next_id: 1, ..Self::default() }
    }

    fn intern(&mut self, metric: i32, spec: SchemaOrPlacementSpec, width: u32) -> (u32, bool) {
        let key = serde_json::to_string(&spec).unwrap_or_default();
        if let Some(&id) = self.by_key.get(&key) {
            self.per_metric.entry(metric).or_default().insert(id);
            return (id, false);
        }
        let distinct = self.per_metric.entry(metric).or_default().len();
        if distinct >= MAX_SCHEMAS_PER_METRIC {
            // Clean fallback when a histogram varies its bin edges continuously across steps.
            let fallback = SchemaOrPlacementSpec::Histogram { edges: (0..=width).map(f64::from).collect() };
            let fkey = serde_json::to_string(&fallback).unwrap_or_default();
            let id = *self.by_key.entry(fkey).or_insert_with(|| {
                let id = self.next_id;
                self.next_id += 1;
                self.specs.push((id, fallback));
                id
            });
            return (id, true);
        }
        let id = self.next_id;
        self.next_id += 1;
        self.specs.push((id, spec));
        self.by_key.insert(key, id);
        self.per_metric.entry(metric).or_default().insert(id);
        (id, false)
    }
}

#[derive(Clone)]
struct BoundHist {
    metric: i32,
    writer: i32,
    plan: HistColPlan,
}

struct ParquetCountSource {
    history_path: PathBuf,
    attempt: AttemptPlan,
    row_steps: Arc<Vec<Option<i64>>>,
    row_time_ms: Arc<Vec<i64>>,
    history_rgs: Arc<Vec<RowGroupSpan>>,
    bound: Vec<BoundHist>,
    specs: Vec<(i32, i32, usize)>,
    registry: Arc<Mutex<SchemaRegistry>>,
    count_counter: Arc<AtomicU64>,
    fallback_counter: Arc<AtomicU64>,
}

fn extract_f64_list(list_arr: &ListArray, idx: usize) -> Option<Vec<f64>> {
    if list_arr.is_null(idx) {
        return None;
    }
    let values = list_arr.value(idx);
    let mut out = Vec::with_capacity(values.len());
    for i in 0..values.len() {
        out.push(array_to_f64(values.as_ref(), i).unwrap_or(0.0));
    }
    Some(out)
}

fn decode_histogram_row(
    struct_arr: &StructArray,
    local_i: usize,
    metric: i32,
    is_routing: bool,
    registry: &Mutex<SchemaRegistry>,
) -> Option<(u32, u32, Bytes, bool)> {
    if struct_arr.is_null(local_i) {
        return None;
    }
    let values_col = struct_arr.column_by_name("values")?.as_any().downcast_ref::<ListArray>()?;
    let vals = extract_f64_list(values_col, local_i)?;
    if vals.is_empty() {
        return None;
    }
    let width = vals.len() as u32;

    // Extract explicit bin edges or packedBins (count, min, size).
    let explicit_bins = struct_arr
        .column_by_name("bins")
        .and_then(|c| c.as_any().downcast_ref::<ListArray>())
        .and_then(|l| extract_f64_list(l, local_i));

    let packed =
        struct_arr.column_by_name("packedBins").and_then(|c| c.as_any().downcast_ref::<StructArray>()).and_then(|pb| {
            if pb.is_null(local_i) {
                return None;
            }
            let count = pb.column_by_name("count").and_then(|c| array_to_f64(c.as_ref(), local_i))?;
            let min = pb.column_by_name("min").and_then(|c| array_to_f64(c.as_ref(), local_i))?;
            let size = pb.column_by_name("size").and_then(|c| array_to_f64(c.as_ref(), local_i))?;
            Some((count, min, size))
        });

    let mut fallback = false;
    let spec = if explicit_bins.is_none()
        && is_routing
        && packed
            .is_some_and(|(cnt, mn, sz)| cnt.is_finite() && (cnt.round() as u32) == width && mn == 0.0 && sz == 1.0)
    {
        SchemaOrPlacementSpec::Routing { experts: width }
    } else if let Some(edges) = explicit_bins
        && edges.len() == vals.len() + 1
        && edges.iter().all(|e| e.is_finite())
        && edges.windows(2).all(|w| w[0] < w[1])
    {
        SchemaOrPlacementSpec::Histogram { edges }
    } else if let Some((cnt, mn, sz)) = packed
        && cnt.is_finite()
        && mn.is_finite()
        && sz.is_finite()
        && sz > 0.0
        && (cnt.round() as u32) == width
    {
        let edges: Vec<f64> = (0..=width).map(|k| mn + f64::from(k) * sz).collect();
        SchemaOrPlacementSpec::Histogram { edges }
    } else {
        fallback = true;
        SchemaOrPlacementSpec::Histogram { edges: (0..=width).map(f64::from).collect() }
    };

    let (schema_id, schema_fallback) = registry.lock().intern(metric, spec, width);
    fallback |= schema_fallback;

    // Encode counts as little-endian u32 if all fit u32, else u64.
    let fits_u32 = vals.iter().all(|&v| v.is_finite() && v >= 0.0 && v <= f64::from(u32::MAX));
    let data = if fits_u32 {
        let mut buf = Vec::with_capacity(vals.len() * 4);
        for v in vals {
            buf.extend_from_slice(&(v.round() as u32).to_le_bytes());
        }
        Bytes::from(buf)
    } else {
        let mut buf = Vec::with_capacity(vals.len() * 8);
        for v in vals {
            let clamped = if v.is_finite() && v >= 0.0 { v.min(u64::MAX as f64).round() as u64 } else { 0 };
            buf.extend_from_slice(&clamped.to_le_bytes());
        }
        Bytes::from(buf)
    };
    Some((schema_id, width, data, fallback))
}

impl CountSource for ParquetCountSource {
    fn specs(&self) -> &[(i32, i32, usize)] {
        &self.specs
    }

    fn load(&self, range: Range<usize>) -> Result<Vec<Vec<CountRow>>> {
        let items = &self.bound[range];
        if items.is_empty() || self.attempt.row_range.is_empty() {
            return Ok(vec![vec![]; items.len()]);
        }
        let (rgs, first_global_row) = overlapping_row_groups(&self.history_rgs, &self.attempt.row_range);
        if rgs.is_empty() {
            return Ok(vec![vec![]; items.len()]);
        }

        let mut roots: Vec<usize> = items.iter().map(|b| b.plan.root_col).collect();
        roots.sort_unstable();
        roots.dedup();
        let root_to_batch_col: FxHashMap<usize, usize> = roots.iter().enumerate().map(|(pos, &r)| (r, pos)).collect();

        let file = File::open(&self.history_path).map_err(io_err("open parquet for histogram window"))?;
        let builder = ParquetRecordBatchReaderBuilder::try_new(file)
            .map_err(|e| Error::Invalid(format!("open parquet {}: {e}", self.history_path.display())))?;
        let mask = ProjectionMask::roots(builder.parquet_schema(), roots.iter().copied());
        let reader = builder
            .with_projection(mask)
            .with_row_groups(rgs)
            .with_batch_size(4096)
            .build()
            .map_err(|e| Error::Invalid(format!("build histogram reader: {e}")))?;

        let mut out: Vec<Vec<CountRow>> = vec![vec![]; items.len()];
        let mut global_row = first_global_row;
        let mut fallbacks = 0u64;

        for batch in reader {
            let batch: RecordBatch = batch.map_err(|e| Error::Invalid(format!("decode histogram batch: {e}")))?;
            let batch_start = global_row;
            let batch_end = global_row + batch.num_rows();
            global_row = batch_end;

            if batch_start >= self.attempt.row_range.end {
                break;
            }
            let lo = self.attempt.row_range.start.max(batch_start) - batch_start;
            let hi = self.attempt.row_range.end.min(batch_end).saturating_sub(batch_start);
            if lo >= hi {
                continue;
            }

            let per_col_fb: Vec<u64> = items
                .par_iter()
                .zip(out.par_iter_mut())
                .map(|(bound, rows)| {
                    let batch_col = root_to_batch_col[&bound.plan.root_col];
                    let Some(sarr) = batch.column(batch_col).as_any().downcast_ref::<StructArray>() else {
                        return 0;
                    };
                    let mut local_fb = 0u64;
                    for local_i in lo..hi {
                        let g = batch_start + local_i;
                        let Some(step) = self.row_steps[g] else { continue };
                        let Some((schema_id, width, data, fb)) =
                            decode_histogram_row(sarr, local_i, bound.metric, bound.plan.is_routing, &self.registry)
                        else {
                            continue;
                        };
                        if fb {
                            local_fb += 1;
                        }
                        rows.push(CountRow {
                            at: step,
                            time_ms: self.row_time_ms[g],
                            seq: (g + 1) as i64,
                            rev: self.attempt.data_rev,
                            schema_id,
                            placement_id: 0,
                            width,
                            data,
                        });
                    }
                    local_fb
                })
                .collect();
            fallbacks += per_col_fb.into_iter().sum::<u64>();
        }

        let mut total_rows = 0u64;
        for rows in &mut out {
            rows.sort_by_key(|r| (r.at, r.seq));
            total_rows += rows.len() as u64;
        }
        self.count_counter.fetch_add(total_rows, Relaxed);
        self.fallback_counter.fetch_add(fallbacks, Relaxed);
        Ok(out)
    }
}

// ------------------------------------------------------------------------------------- public API

/// Imports one W&B run (`history.parquet`, optional `events.parquet`, optional `meta.json`,
/// optional `mtracker` events) directly into `store` via `write_scalars`, `write_counts`, and
/// atomic catalog `import`.
pub async fn import_wandb_run(store: &Arc<Store>, project_slug: &str, input: WandbRunInput) -> Result<ImportRunReport> {
    let start = Instant::now();
    check_slug("project", project_slug)?;
    let slug = sanitize_slug(&input.run_name);
    check_slug("run", &slug)?;

    let project = store.runs.ensure_project("marin", project_slug).await?.id;
    match store.runs.get_run(project, &slug).await {
        Ok((existing, _)) => {
            return Err(Error::Conflict(format!(
                "run '{project_slug}/{slug}' already exists (run_id={}); refusing to overwrite or duplicate it",
                existing.id.0
            )));
        }
        Err(Error::NotFound(_)) => {}
        Err(e) => return Err(e),
    }

    // 1. Parse optional meta.json
    let meta: Option<WandbMeta> = match &input.meta_json {
        Some(p) => {
            let raw = std::fs::read(p).map_err(io_err("read wandb meta json"))?;
            Some(
                serde_json::from_slice(&raw)
                    .map_err(|e| Error::Invalid(format!("invalid meta.json {}: {e}", p.display())))?,
            )
        }
        None => None,
    };

    let config = meta.as_ref().and_then(|m| m.config.as_ref()).map(unwrap_wandb_config).unwrap_or_else(|| json!({}));
    let default_started_ms =
        meta.as_ref().and_then(|m| m.created_at.as_deref()).and_then(parse_iso8601_ms).unwrap_or_else(now_ms);

    // 2. Inspect schemas & scan timelines (Pass 1)
    let raw_history_bytes = std::fs::metadata(&input.history_parquet).map_err(io_err("stat history parquet"))?.len();
    let raw_events_bytes = match &input.events_parquet {
        Some(p) => std::fs::metadata(p).map_err(io_err("stat events parquet"))?.len(),
        None => 0,
    };

    let hist_path_clone = input.history_parquet.clone();
    let ev_path_clone = input.events_parquet.clone();
    let (hist_schema, mut timeline, ev_schema, ev_scan) = blocking(move || {
        let (hschema, _, _) = row_group_spans(&hist_path_clone)?;
        let tl = scan_history_timeline(&hist_path_clone, default_started_ms)?;
        let (eschema, escan) = match &ev_path_clone {
            Some(ep) => {
                let (es, _, _) = row_group_spans(ep)?;
                let scan = scan_events_timeline(ep)?;
                (Some(es), Some(scan))
            }
            None => (None, None),
        };
        Ok((hschema, tl, eschema, escan))
    })
    .await?;

    let (mut scalar_plans, hist_plans) = classify_history_schema(&hist_schema);
    let ev_plans = ev_schema.as_ref().map(|s| classify_events_schema(s)).unwrap_or_default();
    let has_hardware = scalar_plans.iter().any(|s| s.clock == Clock::WallTime) || !ev_plans.is_empty();
    // Avoid duplicate metric names if a system metric appears in both history and events.
    let mut seen_names: HashSet<String> = scalar_plans.iter().map(|s| s.metric_name.clone()).collect();
    for ep in ev_plans {
        if seen_names.insert(ep.metric_name.clone()) {
            scalar_plans.push(ep);
        }
    }

    // Partition events.parquet rows across attempts by timestamp so Lineage wall-time pieces see them all.
    if let Some(escan) = &ev_scan {
        let total_ev = escan.row_time_ms.len();
        if timeline.attempts.len() <= 1 {
            if let Some(a) = timeline.attempts.first_mut() {
                a.events_row_range = 0..total_ev;
                if let Some(&first_t) = escan.row_time_ms.iter().find(|&&t| t != NULL) {
                    a.started_at_ms = a.started_at_ms.min(first_t);
                }
                if let Some(&last_t) = escan.row_time_ms.iter().rev().find(|&&t| t != NULL) {
                    a.ended_at_ms = a.ended_at_ms.max(last_t);
                }
            }
        } else {
            let mut cursor = 0usize;
            for i in 0..timeline.attempts.len() {
                let end = if i + 1 == timeline.attempts.len() {
                    total_ev
                } else {
                    let cutoff = timeline.attempts[i + 1].started_at_ms;
                    let mut p = cursor;
                    while p < total_ev && (escan.row_time_ms[p] == NULL || escan.row_time_ms[p] < cutoff) {
                        p += 1;
                    }
                    p
                };
                timeline.attempts[i].events_row_range = cursor..end;
                cursor = end;
            }
        }
    }

    // 3. Intern all metrics in the project dictionary
    let mut metric_specs: Vec<MetricSpec> = Vec::with_capacity(scalar_plans.len() + hist_plans.len());
    for s in &scalar_plans {
        metric_specs.push(match s.clock {
            Clock::Step => MetricSpec::scalar(s.metric_name.clone()),
            Clock::WallTime => MetricSpec::wall_time(s.metric_name.clone()),
        });
    }
    for h in &hist_plans {
        metric_specs.push(MetricSpec::fixed_counts(h.metric_name.clone()));
    }
    let interned = store.runs.intern_metrics(project, &metric_specs).await?;
    let scalar_ids: Vec<i32> = interned[..scalar_plans.len()].iter().map(|m| m.id.0).collect();
    let hist_ids: Vec<i32> = interned[scalar_plans.len()..].iter().map(|m| m.id.0).collect();

    // Build headline metric lookup for exact summary population
    let headline_set = crate::summary::headline_metrics();
    let headline_metrics: Arc<FxHashMap<i32, String>> = Arc::new(
        scalar_plans
            .iter()
            .zip(&scalar_ids)
            .filter(|(p, _)| {
                headline_set.contains(p.metric_name.as_str())
                    || p.metric_name == "optim/learning_rate"
                    || p.metric_name == "moe/drop_fraction"
            })
            .map(|(p, &id)| (id, p.metric_name.clone()))
            .collect(),
    );

    // 4. Resolve parent fork lineage (explicit input > meta.json hero_wandb_fork_from)
    let auto_fork = extract_fork_from_config(&config);
    let desired_parent = input.parent_run.clone().or_else(|| auto_fork.as_ref().map(|(p, _)| p.clone()));
    let mut resolved_parent: Option<(String, HistoryParent)> = None;
    if let Some(parent_name) = desired_parent {
        let parent_slug = sanitize_slug(&parent_name);
        if let Ok((parent_rec, _)) = store.runs.get_run(project, &parent_slug).await {
            let pinned_snapshot = store.metrics.head(parent_rec.id).await?;
            let child_first = timeline.attempts.first().map(|a| a.first_step);
            let fork_step = input
                .fork_step
                .or_else(|| auto_fork.as_ref().and_then(|(_, s)| *s))
                .or_else(|| child_first.map(|s| (s - 1).max(0)))
                .or(parent_rec.last_step)
                .unwrap_or(0);
            resolved_parent =
                Some((parent_slug, HistoryParent { parent_run: parent_rec.id, fork_step, pinned_snapshot }));
        }
    }

    // 5. Reserve RunId, AttemptIds, WriterIds
    let num_attempts = timeline.attempts.len().max(1) as i32;
    let num_writers = 1 + i32::from(has_hardware);
    let run_id = RunId(store.runs.reserve(IdKind::Run, 1).await?);
    let first_attempt_id = store.runs.reserve(IdKind::Attempt, num_attempts).await? as i32;
    let first_writer_id = store.runs.reserve(IdKind::Writer, num_writers).await? as i32;
    let trainer_writer_id = first_writer_id;
    let hardware_writer_id = if has_hardware { Some(first_writer_id + 1) } else { None };

    for (i, att) in timeline.attempts.iter_mut().enumerate() {
        att.id = GlobalAttemptId(first_attempt_id + i as i32);
    }

    // 6. Stream scalar & count segments to disk (Pass 2)
    let io = store.engine().io().clone();
    let row_steps = Arc::new(timeline.row_steps);
    let row_time_ms = Arc::new(timeline.row_time_ms);
    let history_rgs = Arc::new(timeline.row_groups);
    let events_time_ms = Arc::new(ev_scan.as_ref().map(|e| e.row_time_ms.clone()).unwrap_or_default());
    let events_rgs = Arc::new(ev_scan.as_ref().map(|e| e.row_groups.clone()).unwrap_or_default());

    let nan_counter = Arc::new(AtomicU64::new(0));
    let scalar_counter = Arc::new(AtomicU64::new(0));
    let hardware_counter = Arc::new(AtomicU64::new(0));
    let count_counter = Arc::new(AtomicU64::new(0));
    let fallback_counter = Arc::new(AtomicU64::new(0));
    let headline_summary = Arc::new(Mutex::new(HashMap::<String, SummaryValues>::new()));
    let schema_registry = Arc::new(Mutex::new(SchemaRegistry::new()));

    let attempts_for_write = timeline.attempts.clone();
    let history_path_w = input.history_parquet.clone();
    let events_path_w = input.events_parquet.clone();
    let scalar_plans_w = scalar_plans.clone();
    let hist_plans_w = hist_plans.clone();
    let nan_c = nan_counter.clone();
    let scalar_c = scalar_counter.clone();
    let hw_c = hardware_counter.clone();
    let cnt_c = count_counter.clone();
    let fb_c = fallback_counter.clone();
    let hl_m = headline_metrics.clone();
    let hl_s = headline_summary.clone();
    let reg_w = schema_registry.clone();

    let parts: Vec<SegmentPart> = blocking(move || {
        let mut all_parts = vec![];
        let last_idx = attempts_for_write.len().saturating_sub(1);
        for (att_idx, att) in attempts_for_write.iter().enumerate() {
            // Prepare bound scalar specs sorted by (metric, writer)
            let mut bound_scalars: Vec<BoundScalar> = scalar_plans_w
                .iter()
                .zip(&scalar_ids)
                .map(|(plan, &metric)| {
                    let writer = if plan.clock == Clock::WallTime {
                        hardware_writer_id.unwrap_or(trainer_writer_id)
                    } else {
                        trainer_writer_id
                    };
                    let est_rows = if plan.from_events { att.events_row_range.len() } else { att.row_range.len() };
                    BoundScalar {
                        spec: SeriesSpec { metric, writer, clock: plan.clock, rows: est_rows.max(1) },
                        plan: plan.clone(),
                    }
                })
                .collect();
            bound_scalars.sort_by_key(|b| (b.spec.metric, b.spec.writer));
            let specs: Vec<SeriesSpec> = bound_scalars.iter().map(|b| b.spec).collect();

            if !specs.is_empty() {
                let source = ParquetScalarSource {
                    history_path: history_path_w.clone(),
                    events_path: events_path_w.clone(),
                    attempt: att.clone(),
                    row_steps: row_steps.clone(),
                    row_time_ms: row_time_ms.clone(),
                    history_rgs: history_rgs.clone(),
                    events_time_ms: events_time_ms.clone(),
                    events_rgs: events_rgs.clone(),
                    bound: bound_scalars,
                    specs,
                    nan_counter: nan_c.clone(),
                    scalar_counter: scalar_c.clone(),
                    hardware_counter: hw_c.clone(),
                    headline_metrics: hl_m.clone(),
                    headline_summary: hl_s.clone(),
                    collect_summary: att_idx == last_idx,
                };
                let path = segment_path(run_id, att.id.0, 2, att.data_rev, 0, "scalars");
                let staged = io.staging(&path)?;
                let w = write_scalars(&staged, &source, true)?;
                if w.rows > 0 {
                    all_parts.push(publish(&*io, &staged, path, run_id, att.id.0, PartKind::Scalars, 2, false, w)?);
                } else {
                    let _ = std::fs::remove_file(&staged);
                }
            }

            // Prepare bound histogram/count specs sorted by (metric, writer)
            if !hist_plans_w.is_empty() && !att.row_range.is_empty() {
                let mut bound_hists: Vec<BoundHist> = hist_plans_w
                    .iter()
                    .zip(&hist_ids)
                    .map(|(plan, &metric)| BoundHist { metric, writer: trainer_writer_id, plan: plan.clone() })
                    .collect();
                bound_hists.sort_by_key(|b| (b.metric, b.writer));
                let est_bytes = att.row_range.len() * (384 * 4 + size_of::<CountRow>());
                let specs: Vec<(i32, i32, usize)> =
                    bound_hists.iter().map(|b| (b.metric, b.writer, est_bytes.max(1024))).collect();
                let source = ParquetCountSource {
                    history_path: history_path_w.clone(),
                    attempt: att.clone(),
                    row_steps: row_steps.clone(),
                    row_time_ms: row_time_ms.clone(),
                    history_rgs: history_rgs.clone(),
                    bound: bound_hists,
                    specs,
                    registry: reg_w.clone(),
                    count_counter: cnt_c.clone(),
                    fallback_counter: fb_c.clone(),
                };
                let path = segment_path(run_id, att.id.0, 2, att.data_rev, 0, "counts");
                let staged = io.staging(&path)?;
                let w = write_counts(&staged, &source, true)?;
                if w.rows > 0 {
                    all_parts.push(publish(&*io, &staged, path, run_id, att.id.0, PartKind::FixedCounts, 2, false, w)?);
                } else {
                    let _ = std::fs::remove_file(&staged);
                }
            }
        }
        if !all_parts.is_empty() {
            sync_parts(&*io, &all_parts)?;
        }
        Ok(all_parts)
    })
    .await?;

    // 7. Build RunRecordV4 + catalog Ops and commit atomically
    let mut summary: Summary = BTreeMap::new();
    // Seed explicit summaries from meta.json first, then overlay exact headline summaries from Parquet.
    if let Some(sm) = meta.as_ref().and_then(|m| m.summary_metrics.as_ref()).and_then(parse_summary_json) {
        for (k, v) in sm {
            if k.starts_with('_') {
                continue;
            }
            if let Some(num) = v.as_f64() {
                let ckpt = (k == "eval_dropless/bpb" || k == "eval/bpb").then_some(num);
                summary.insert(k, SummaryValues { lst: Some(num), sum: Some(num), ckpt, ..SummaryValues::default() });
            }
        }
    }
    for (k, v) in std::mem::take(&mut *headline_summary.lock()) {
        summary.entry(k).and_modify(|cur| cur.merge(&v)).or_insert(v);
    }

    let first_step = timeline.attempts.first().map(|a| a.first_step);
    let last_step = timeline.attempts.last().map(|a| a.last_step);
    let created_at = timeline.attempts.first().map(|a| a.started_at_ms).unwrap_or(default_started_ms);
    let ended_at = timeline
        .attempts
        .last()
        .map(|a| a.ended_at_ms)
        .or_else(|| meta.as_ref().and_then(|m| m.heartbeat_at.as_deref()).and_then(parse_iso8601_ms))
        .unwrap_or(created_at);
    let state = parse_wandb_state(meta.as_ref().and_then(|m| m.state.as_deref()));

    let git_sha = meta
        .as_ref()
        .and_then(|m| {
            m.commit
                .clone()
                .or_else(|| m.run_info.as_ref().and_then(|ri| ri.git.as_ref()).and_then(|g| g.commit.clone()))
        })
        .or_else(|| config.get("git_commit").and_then(Json::as_str).map(ToOwned::to_owned));
    let git_dirty = config.get("git_dirty").and_then(Json::as_bool).unwrap_or(false);
    let command = meta.as_ref().and_then(|m| m.run_info.as_ref()).and_then(|ri| {
        let prog = ri.program.as_deref()?;
        if ri.args.is_empty() { Some(prog.to_owned()) } else { Some(format!("{prog} {}", ri.args.join(" "))) }
    });
    let host_meta =
        meta.as_ref().and_then(|m| m.host.as_ref()).map(|h| json!({ "host": h })).unwrap_or_else(|| json!({}));

    let mut checkpoint_inputs = vec![];
    if let Some(cp) = extract_handoff_checkpoint(&config) {
        checkpoint_inputs.push(cp);
    }

    let record = RunRecordV4 {
        id: run_id,
        project,
        name: slug.clone(),
        external_name: (slug != input.run_name).then(|| input.run_name.clone()),
        display_name: meta.as_ref().and_then(|m| m.display_name.clone()),
        group: meta.as_ref().and_then(|m| m.group.clone()),
        tags: meta.as_ref().map(|m| m.tags.clone()).unwrap_or_default(),
        notes: meta.as_ref().and_then(|m| m.notes.clone()),
        state,
        version: 1,
        config,
        git_sha,
        git_dirty,
        command,
        host_meta,
        history_parent: resolved_parent.as_ref().map(|(_, link)| *link),
        checkpoint_inputs: checkpoint_inputs.clone(),
        summary,
        last_step,
        created_at,
        updated_at: ended_at,
        last_visible_ms: Some(ended_at),
        finished_at: state.is_terminal().then_some(ended_at),
        ..RunRecordV4::default()
    };

    let mut ops = vec![Op::Run(Box::new(record))];
    if let Some((parent_name, link)) = &resolved_parent {
        ops.push(Op::LineageRef(LineageRef {
            parent: link.parent_run,
            child: run_id,
            pinned_snapshot: link.pinned_snapshot,
        }));
        ops.push(Op::Event {
            run: run_id,
            event: Event {
                id: 0,
                attempt: None,
                time_ms: created_at,
                step: Some(link.fork_step),
                kind: "fork".into(),
                detail: json!({
                    "parent_run": parent_name,
                    "fork_step": link.fork_step,
                    "pinned_snapshot": link.pinned_snapshot,
                }),
            },
        });
    }

    if timeline.attempts.is_empty() {
        ops.push(Op::Attempt(AttemptRecord {
            id: GlobalAttemptId(first_attempt_id),
            run: run_id,
            number: 1,
            created_rev: 1,
            started_at: created_at,
            ended_at: state.is_terminal().then_some(ended_at),
            checkpoint_inputs,
            ..AttemptRecord::default()
        }));
    } else {
        for (i, att) in timeline.attempts.iter().enumerate() {
            let is_last = i + 1 == timeline.attempts.len();
            ops.push(Op::Attempt(AttemptRecord {
                id: att.id,
                run: run_id,
                number: att.number,
                client_token: Some(format!("{slug}-att-{}", att.number)),
                resume_step: att.resume_step,
                created_rev: att.created_rev,
                started_at: att.started_at_ms,
                ended_at: (!is_last || state.is_terminal()).then_some(att.ended_at_ms),
                exit_reason: (!is_last).then(|| "rewind".into()),
                checkpoint_inputs: if i == 0 { checkpoint_inputs.clone() } else { vec![] },
                deleted: false,
            }));
            if i > 0 {
                let prev_last = timeline.attempts[i - 1].last_step;
                ops.push(Op::Event {
                    run: run_id,
                    event: Event {
                        id: 0,
                        attempt: Some(att.id),
                        time_ms: att.started_at_ms,
                        step: Some(att.first_step),
                        kind: "rewind".into(),
                        detail: json!({ "attempt_number": att.number, "abandoned_to": prev_last }),
                    },
                });
            }
        }
    }

    // Writers: canonical rank 0 trainer + optional hardware writer (matching logical_slots across forks!)
    let trainer_spec =
        WriterSpec { label: "wandb/rank0".into(), rank: Some(0), role: WriterRole::Trainer, ..WriterSpec::default() };
    ops.push(Op::Writer(WriterRecord {
        id: WriterId(trainer_writer_id),
        run: run_id,
        logical_slot: trainer_spec.logical_slot(),
        spec: trainer_spec,
        last_heartbeat_at: Some(ended_at),
        step_finalized: last_step,
    }));
    if let Some(hw_id) = hardware_writer_id {
        let hw_spec =
            WriterSpec { label: "wandb/hardware".into(), role: WriterRole::Hardware, ..WriterSpec::default() };
        ops.push(Op::Writer(WriterRecord {
            id: WriterId(hw_id),
            run: run_id,
            logical_slot: hw_spec.logical_slot(),
            spec: hw_spec,
            last_heartbeat_at: Some(ended_at),
            step_finalized: last_step,
        }));
    }

    for (schema_id, spec) in std::mem::take(&mut schema_registry.lock().specs) {
        ops.push(Op::Schema { run: run_id, id: schema_id, spec });
    }

    let events_imported = input.mtracker_events.len();
    for ev in &input.mtracker_events {
        let time_ms = ev.date.as_deref().and_then(parse_iso8601_ms).unwrap_or(created_at);
        let kind = ev.kind.clone().unwrap_or_else(|| "note".into());
        ops.push(Op::Event {
            run: run_id,
            event: Event {
                id: 0,
                attempt: None,
                time_ms,
                step: ev.step,
                kind,
                detail: json!({
                    "text": ev.text,
                    "label": ev.label,
                    "url": ev.url,
                    "manual": ev.manual,
                }),
            },
        });
    }

    let mut trk_parquet_bytes = 0u64;
    let mut trk_sidecar_bytes = 0u64;
    for p in &parts {
        trk_parquet_bytes += p.bytes as u64;
        trk_sidecar_bytes += p.sidecar_bytes as u64;
    }
    ops.extend(parts.into_iter().map(Op::Part));

    let head_rev = timeline.attempts.last().map_or(1, |a| a.data_rev);
    ops.push(Op::Head { run: run_id, head: RunHead { head: head_rev, covered_rev: head_rev, ..RunHead::default() } });

    store.runs.import(ops).await?;
    if input.recount {
        store.recount(run_id).await?;
    }

    let hardware_metrics = scalar_plans.iter().filter(|s| s.clock == Clock::WallTime).count();
    let scalar_metrics = scalar_plans.len() - hardware_metrics;

    Ok(ImportRunReport {
        project: project_slug.to_owned(),
        run_name: slug,
        run_id: run_id.0,
        attempts: timeline.attempts.len().max(1),
        scalar_metrics,
        count_metrics: hist_plans.len(),
        hardware_metrics,
        scalar_rows: scalar_counter.load(Relaxed),
        count_rows: count_counter.load(Relaxed),
        hardware_rows: hardware_counter.load(Relaxed),
        nan_rows: nan_counter.load(Relaxed),
        histogram_fallbacks: fallback_counter.load(Relaxed),
        raw_bytes: raw_history_bytes + raw_events_bytes,
        trk_parquet_bytes,
        trk_sidecar_bytes,
        first_step,
        last_step,
        parent_run: resolved_parent.as_ref().map(|(n, _)| n.clone()),
        fork_step: resolved_parent.as_ref().map(|(_, l)| l.fork_step),
        events_imported,
        took_ms: start.elapsed().as_millis() as u64,
    })
}

/// Prepared compact metadata for one catalog run, ready to be assigned IDs and committed.
struct PreparedCatalogRun {
    raw_name: String,
    slug: String,
    display_name: Option<String>,
    group: Option<String>,
    tags: Vec<String>,
    notes: Option<String>,
    state: RunState,
    config: Json,
    git_sha: Option<String>,
    git_dirty: bool,
    summary: Summary,
    last_step: Option<i64>,
    created_at: i64,
    updated_at: i64,
}

fn prepare_catalog_line(line: &str, fallback_now: i64) -> Option<PreparedCatalogRun> {
    let trimmed = line.trim();
    if trimmed.is_empty() {
        return None;
    }
    let m: WandbMeta = serde_json::from_str(trimmed).ok()?;
    let raw_name = m.name?;
    if raw_name.is_empty() {
        return None;
    }
    let slug = sanitize_slug(&raw_name);
    let config = m.config.as_ref().map(compact_catalog_config).unwrap_or_else(|| json!({}));
    let mut summary: Summary = BTreeMap::new();
    let mut last_step = None;
    if let Some(sm) = m.summary_metrics.as_ref().and_then(parse_summary_json) {
        if let Some(st) = sm.get("_step").and_then(Json::as_f64)
            && st.is_finite()
            && st >= 0.0
            && st < MAX_STEP as f64
        {
            last_step = Some(st.round() as i64);
        }
        for (k, v) in sm {
            if k.starts_with('_') {
                continue;
            }
            let Some(num) = v.as_f64() else { continue };
            let keep = matches!(k.as_str(), "loss" | "lr" | "mfu" | "grad_norm" | "bpb" | "reward" | "step" | "tokens")
                || k.starts_with("train/")
                || k.starts_with("eval/")
                || k.starts_with("eval_dropless/")
                || k.starts_with("optim/")
                || k.starts_with("throughput/")
                || k.starts_with("moe/");
            if !keep {
                continue;
            }
            let ckpt = (k == "eval_dropless/bpb" || k == "eval/bpb").then_some(num);
            summary.insert(k, SummaryValues { lst: Some(num), ckpt, ..SummaryValues::default() });
        }
    }
    let created_at = m.created_at.as_deref().and_then(parse_iso8601_ms).unwrap_or(fallback_now);
    let updated_at = m.heartbeat_at.as_deref().and_then(parse_iso8601_ms).unwrap_or(created_at);
    let state = parse_wandb_state(m.state.as_deref());
    let git_sha = m.commit.or_else(|| config.get("git_commit").and_then(Json::as_str).map(ToOwned::to_owned));
    let git_dirty = config.get("git_dirty").and_then(Json::as_bool).unwrap_or(false);
    Some(PreparedCatalogRun {
        raw_name,
        slug,
        display_name: m.display_name,
        group: m.group,
        tags: m.tags,
        notes: m.notes,
        state,
        config,
        git_sha,
        git_dirty,
        summary,
        last_step,
        created_at,
        updated_at,
    })
}

/// Imports a paginated W&B catalog JSONL file (e.g., 10k–127k+ runs from `marin_runs.jsonl`)
/// directly into `store`'s catalog in bounded parallel batches.
pub async fn import_wandb_catalog_jsonl(
    store: &Arc<Store>,
    project_slug: &str,
    jsonl_path: &Path,
    limit: Option<usize>,
) -> Result<CatalogImportReport> {
    let start = Instant::now();
    check_slug("project", project_slug)?;
    let project = store.runs.ensure_project("marin", project_slug).await?.id;
    let existing: HashSet<String> = store.runs.all_runs(project).await?.into_iter().map(|r| r.name).collect();

    let file = File::open(jsonl_path).map_err(io_err("open catalog jsonl"))?;
    let mut reader = BufReader::with_capacity(4 << 20, file);

    let mut seen = existing;
    let mut ready: Vec<PreparedCatalogRun> = Vec::with_capacity(4096);
    let mut imported = 0usize;
    let mut skipped = 0usize;
    let fallback_now = now_ms();

    let flush = |store: Arc<Store>, project: ProjectId, items: Vec<PreparedCatalogRun>| async move {
        if items.is_empty() {
            return Ok::<usize, Error>(0);
        }
        let n = items.len() as i32;
        let first_run = store.runs.reserve(IdKind::Run, n).await?;
        let first_attempt = store.runs.reserve(IdKind::Attempt, n).await? as i32;
        let first_writer = store.runs.reserve(IdKind::Writer, n).await? as i32;
        let writer_spec = WriterSpec {
            label: "wandb/rank0".into(),
            rank: Some(0),
            role: WriterRole::Trainer,
            ..WriterSpec::default()
        };
        let logical_slot = writer_spec.logical_slot();

        let mut ops = Vec::with_capacity(items.len() * 4);
        for (i, p) in items.into_iter().enumerate() {
            let run_id = RunId(first_run + i as i64);
            let record = RunRecordV4 {
                id: run_id,
                project,
                name: p.slug.clone(),
                external_name: (p.slug != p.raw_name).then_some(p.raw_name),
                display_name: p.display_name,
                group: p.group,
                tags: p.tags,
                notes: p.notes,
                state: p.state,
                version: 1,
                config: p.config,
                git_sha: p.git_sha,
                git_dirty: p.git_dirty,
                summary: p.summary,
                last_step: p.last_step,
                created_at: p.created_at,
                updated_at: p.updated_at,
                last_visible_ms: Some(p.updated_at),
                finished_at: p.state.is_terminal().then_some(p.updated_at),
                ..RunRecordV4::default()
            };
            ops.push(Op::Run(Box::new(record)));
            ops.push(Op::Attempt(AttemptRecord {
                id: GlobalAttemptId(first_attempt + i as i32),
                run: run_id,
                number: 1,
                created_rev: 1,
                started_at: p.created_at,
                ended_at: p.state.is_terminal().then_some(p.updated_at),
                ..AttemptRecord::default()
            }));
            ops.push(Op::Writer(WriterRecord {
                id: WriterId(first_writer + i as i32),
                run: run_id,
                logical_slot,
                spec: writer_spec.clone(),
                last_heartbeat_at: Some(p.updated_at),
                step_finalized: p.last_step,
            }));
            ops.push(Op::Head { run: run_id, head: RunHead { head: 1, covered_rev: 1, ..RunHead::default() } });
        }
        store.runs.import(ops).await?;
        Ok(n as usize)
    };

    const CHUNK_LINES: usize = 512;
    let mut eof = false;
    while !eof {
        if let Some(max) = limit
            && imported + ready.len() >= max
        {
            break;
        }
        let mut raw_lines = Vec::with_capacity(CHUNK_LINES);
        while raw_lines.len() < CHUNK_LINES {
            let mut line = String::new();
            let n = reader.read_line(&mut line).map_err(io_err("read catalog jsonl line"))?;
            if n == 0 {
                eof = true;
                break;
            }
            raw_lines.push(line);
        }
        if raw_lines.is_empty() {
            break;
        }
        let parsed: Vec<Option<PreparedCatalogRun>> =
            raw_lines.into_par_iter().map(|ln| prepare_catalog_line(&ln, fallback_now)).collect();
        for opt in parsed {
            if let Some(max) = limit
                && imported + ready.len() >= max
            {
                break;
            }
            match opt {
                Some(p) if seen.insert(p.slug.clone()) => ready.push(p),
                _ => skipped += 1,
            }
        }
        if ready.len() >= 4096 {
            let chunk = std::mem::replace(&mut ready, Vec::with_capacity(4096));
            imported += flush(store.clone(), project, chunk).await?;
        }
    }
    if !ready.is_empty() {
        imported += flush(store.clone(), project, ready).await?;
    }

    Ok(CatalogImportReport {
        project: project_slug.to_owned(),
        runs_imported: imported,
        runs_skipped: skipped,
        took_ms: start.elapsed().as_millis() as u64,
    })
}

/// Discovers and imports all cached Marin hero runs under `marin_cache_dir/hero_runs/*` that have
/// a `history.parquet`, topologically ordered parent-first so `HistoryParent` fork stitching works
/// across every available segment (including sibling forks at step 390,250).
pub async fn import_marin_dir(
    store: &Arc<Store>,
    project_slug: &str,
    marin_cache_dir: &Path,
    recount: bool,
) -> Result<Vec<ImportRunReport>> {
    let hero_dir = marin_cache_dir.join("hero_runs");
    if !hero_dir.is_dir() {
        return Err(Error::NotFound(format!("no hero_runs directory at {}", hero_dir.display())));
    }

    let mtracker_path = marin_cache_dir.join("mtracker/events.json");
    let all_events = if mtracker_path.exists() { load_mtracker_events(&mtracker_path)? } else { vec![] };

    // Discover runs with history.parquet
    let mut discovered: BTreeMap<String, PathBuf> = BTreeMap::new();
    for entry in std::fs::read_dir(&hero_dir).map_err(io_err("list hero_runs"))? {
        let entry = entry.map_err(io_err("read hero_runs entry"))?;
        let path = entry.path();
        if path.is_dir() && path.join("history.parquet").exists() {
            let name = entry.file_name().to_string_lossy().into_owned();
            discovered.insert(name, path);
        }
    }

    // Determine parent map from MARIN_HERO_LINEAGE + meta.json hero_wandb_fork_from
    let mut lineage_map: HashMap<String, (String, Option<i64>)> = HashMap::new();
    for &(child, parent, fork_step) in MARIN_HERO_LINEAGE {
        lineage_map.insert(child.to_owned(), (parent.to_owned(), fork_step));
    }
    for (name, dir) in &discovered {
        let meta_path = dir.join("meta.json");
        if meta_path.exists()
            && let Ok(raw) = std::fs::read(&meta_path)
            && let Ok(meta) = serde_json::from_slice::<WandbMeta>(&raw)
            && let Some(cfg) = meta.config.as_ref().map(unwrap_wandb_config)
            && let Some((parent, step)) = extract_fork_from_config(&cfg)
        {
            lineage_map.insert(name.clone(), (parent, step));
        }
    }

    // Topological order: parents before children (breaking cycles or missing parents cleanly).
    let mut ordered: Vec<String> = Vec::with_capacity(discovered.len());
    let mut visited: HashSet<String> = HashSet::new();
    fn visit(
        name: &str,
        discovered: &BTreeMap<String, PathBuf>,
        lineage: &HashMap<String, (String, Option<i64>)>,
        visited: &mut HashSet<String>,
        visiting: &mut HashSet<String>,
        ordered: &mut Vec<String>,
    ) {
        if visited.contains(name) || !visiting.insert(name.to_owned()) {
            return;
        }
        if let Some((parent, _)) = lineage.get(name)
            && discovered.contains_key(parent)
        {
            visit(parent, discovered, lineage, visited, visiting, ordered);
        }
        visiting.remove(name);
        visited.insert(name.to_owned());
        ordered.push(name.to_owned());
    }
    let mut visiting = HashSet::new();
    for name in discovered.keys() {
        visit(name, &discovered, &lineage_map, &mut visited, &mut visiting, &mut ordered);
    }

    // Partition mtracker events to runs by explicit URL reference.
    let mut events_by_run: HashMap<String, Vec<MtrackerEvent>> = HashMap::new();
    let mut unassigned_events: Vec<MtrackerEvent> = vec![];
    for ev in all_events {
        if let Some(target) = ev.referenced_run()
            && discovered.contains_key(target)
        {
            events_by_run.entry(target.to_owned()).or_default().push(ev);
        } else {
            unassigned_events.push(ev);
        }
    }

    let project = store.runs.ensure_project("marin", project_slug).await?.id;
    let mut reports = Vec::with_capacity(ordered.len());
    for name in ordered {
        let slug = sanitize_slug(&name);
        match store.runs.get_run(project, &slug).await {
            Ok((existing, _)) => {
                // Skip already-imported runs cleanly (idempotent Tier S -> M -> L re-runs),
                // leaving them in place to serve as `HistoryParent` for newly added children.
                tracing::info!("skipping already-imported run '{project_slug}/{slug}' (run_id={})", existing.id.0);
                let _ = events_by_run.remove(&name);
                continue;
            }
            Err(Error::NotFound(_)) => {}
            Err(e) => return Err(e),
        }
        let dir = &discovered[&name];
        let meta_path = dir.join("meta.json");
        let events_path = dir.join("events.parquet");
        let (parent_run, fork_step) = match lineage_map.get(&name) {
            Some((p, s)) => (Some(p.clone()), *s),
            None => (None, None),
        };
        let mut run_events = events_by_run.remove(&name).unwrap_or_default();
        let mut report = import_wandb_run(
            store,
            project_slug,
            WandbRunInput {
                run_name: name.clone(),
                history_parquet: dir.join("history.parquet"),
                events_parquet: events_path.exists().then_some(events_path),
                meta_json: meta_path.exists().then_some(meta_path),
                mtracker_events: std::mem::take(&mut run_events),
                parent_run,
                fork_step,
                recount,
            },
        )
        .await?;
        // Attach unassigned phase/general events whose step falls inside this run's step range.
        if let (Some(lo), Some(hi)) = (report.first_step, report.last_step) {
            let mut matched = vec![];
            let mut rest = vec![];
            for ev in unassigned_events {
                if ev.step.is_some_and(|s| s >= lo && s <= hi) {
                    matched.push(ev);
                } else {
                    rest.push(ev);
                }
            }
            unassigned_events = rest;
            for ev in &matched {
                let time_ms = ev.date.as_deref().and_then(parse_iso8601_ms).unwrap_or_else(now_ms);
                store
                    .runs
                    .add_event(
                        RunId(report.run_id),
                        &Event {
                            id: 0,
                            attempt: None,
                            time_ms,
                            step: ev.step,
                            kind: ev.kind.clone().unwrap_or_else(|| "note".into()),
                            detail: json!({
                                "text": ev.text,
                                "label": ev.label,
                                "url": ev.url,
                                "manual": ev.manual,
                            }),
                        },
                    )
                    .await?;
            }
            report.events_imported += matched.len();
        }
        reports.push(report);
    }

    Ok(reports)
}
