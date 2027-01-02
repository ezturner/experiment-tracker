//! Importers turning real GPU profiler outputs into [`TraceUpload`] / [`RankTrace`].
//!
//! Supported formats:
//! - **Kineto / Chrome Trace Event JSON** (`torch.profiler`, Perfetto JSON) with
//!   `correlationId` / `ac2g` flow joins from CPU operators to CUDA kernels and per-step slicing.
//! - **JAX / XLA XProf** (`xplane` JSON or multi-device JAX TraceViewer JSON) selecting one
//!   authoritative device line (`XLA Ops`) to avoid multi-line double-counting.
//! - **TraceML** step-phase timing JSON (`phases`, nested `subphases`, multi-rank `ranks[]`, `steps[]`).
//! - **NVIDIA Nsight Systems (`nsys stats --format json`)** GPU kernel and GPU memory-time summaries.

use crate::{
    Error, Result,
    trace::{Category, RankTrace, Span, TraceUpload},
};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

/// Maximum spans kept per rank during import so pathological traces cannot OOM the client or server.
const MAX_IMPORT_SPANS: usize = 200_000;
/// Maximum total synthetic spans generated from an `nsys` summary table per rank.
const MAX_NSYS_SPANS: usize = 16_384;

/// Supported external profiler formats.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ImportFormat {
    #[default]
    Auto,
    /// PyTorch Profiler (`libkineto`) / Chrome Trace Event JSON.
    Kineto,
    /// JAX / XLA XProf (`xplane` JSON or JAX TraceViewer JSON).
    Xprof,
    /// TraceML step-phase timing JSON.
    TraceMl,
    /// NVIDIA Nsight Systems `nsys stats --format json`.
    Nsys,
}

impl ImportFormat {
    pub fn parse(s: &str) -> Result<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "auto" => Ok(Self::Auto),
            "kineto" | "chrome" | "torch" | "pytorch" | "perfetto" => Ok(Self::Kineto),
            "xprof" | "xplane" | "jax" | "xla" => Ok(Self::Xprof),
            "traceml" | "trace_ml" | "trace-ml" => Ok(Self::TraceMl),
            "nsys" | "nsight" => Ok(Self::Nsys),
            _ => Err(Error::Invalid(format!(
                "unknown trace format '{s}'; expected auto, kineto, xprof, traceml or nsys"
            ))),
        }
    }
}

/// Optional metadata supplied by the caller or inferred from a filename.
///
/// Rank resolution precedence is strictly:
/// 1. `rank_override` (explicit CLI `--rank` or caller override)
/// 2. Embedded rank inside the trace file (`distributedInfo.rank`, `otherData.rank`, XPlane ordinal)
/// 3. `filename_rank` (inferred from filename like `rank_07.json.gz`)
/// 4. File index fallback (only when none of 1–3 exist)
#[derive(Clone, Debug, Default, PartialEq)]
pub struct RankHint {
    /// Explicit rank override (beats embedded rank and filename).
    pub rank_override: Option<i32>,
    /// Rank inferred heuristically from filename (loses to embedded rank).
    pub filename_rank: Option<i32>,
    /// Source file label for error diagnostics.
    pub source: Option<String>,
    pub node: Option<String>,
    pub temp_c: Option<f32>,
    pub clock_mhz: Option<f32>,
    pub throttled: bool,
}

/// Parsed single-file result before combining multi-file imports.
#[derive(Clone, Debug)]
pub struct ParsedFile {
    pub format: ImportFormat,
    pub step: Option<i64>,
    pub ranks: Vec<ParsedRank>,
    /// Number of events truncated when a rank exceeded [`MAX_IMPORT_SPANS`].
    pub dropped_events: usize,
}

/// One rank extracted from a file, keeping "rank unknown" distinct from rank `0`.
#[derive(Clone, Debug)]
pub struct ParsedRank {
    pub embedded_rank: Option<i32>,
    pub filename_rank: Option<i32>,
    pub rank_override: Option<i32>,
    pub source: Option<String>,
    pub trace: RankTrace,
}

impl ParsedRank {
    fn resolve_rank(&self, fallback: i32) -> i32 {
        self.rank_override.or(self.embedded_rank).or(self.filename_rank).unwrap_or(fallback)
    }
}

/// Splits an identifier into lowercase whole tokens on non-alphanumeric boundaries,
/// also yielding hyphenated multi-word tokens such as `all-reduce` and `host-to-device`.
fn tokens(s: &str) -> Vec<String> {
    let lower = s.to_ascii_lowercase();
    let mut out: Vec<String> =
        lower.split(|c: char| !c.is_ascii_alphanumeric()).filter(|t| !t.is_empty()).map(str::to_owned).collect();
    for part in lower.split(|c: char| !(c.is_ascii_alphanumeric() || c == '-' || c == '_')) {
        if (part.contains('-') || part.contains('_')) && !part.is_empty() {
            out.push(part.to_owned());
        }
    }
    out
}

/// Maps a kernel, operator, category, or CUDA stream name to one of `trk`'s four categories.
/// Uses whole-token matching so identifiers like `command_buffer` or local HLO `broadcast.5`
/// are never misclassified as distributed collectives.
pub fn classify_category(name: &str, cat: &str, track: &str) -> Category {
    let mut toks = tokens(name);
    toks.extend(tokens(cat));
    toks.extend(tokens(track));
    let has = |w: &str| toks.iter().any(|t| t == w);
    let has_prefix = |p: &str| toks.iter().any(|t| t.starts_with(p));

    let has_comm_ctx = has("nccl")
        || has("rccl")
        || has("c10d")
        || has("collective")
        || has("comm")
        || has_prefix("nccl")
        || has_prefix("rccl");
    let is_comm = has_comm_ctx
        || [
            "allreduce",
            "all_reduce",
            "all-reduce",
            "allgather",
            "all_gather",
            "all-gather",
            "reducescatter",
            "reduce_scatter",
            "reduce-scatter",
            "alltoall",
            "all_to_all",
            "all-to-all",
            "collective-permute",
            "collective_permute",
            "sendrecv",
            "p2p",
        ]
        .iter()
        .any(|k| toks.iter().any(|t| t == k || t.contains(k)));
    if is_comm || (has("broadcast") && has_comm_ctx) {
        return Category::Comm;
    }

    let is_io = [
        "memcpy",
        "htod",
        "dtoh",
        "h2d",
        "d2h",
        "dataloader",
        "data_loader",
        "prefetch",
        "pin_memory",
        "host_to_device",
        "host-to-device",
        "device_to_host",
        "device-to-host",
        "infeed",
        "outfeed",
        "gpu_memcpy",
        "cudamemcpy",
        "d2d",
        "copy_to_device",
        "copy-start",
        "io",
    ]
    .iter()
    .any(|k| toks.iter().any(|t| t == k || (k.len() >= 4 && t.contains(k))));
    if is_io {
        return Category::Io;
    }

    let is_ckpt = [
        "checkpoint",
        "ckpt",
        "safetensors",
        "dcp",
        "barrier",
        "synchronize",
        "cudadevicesynchronize",
        "cudastreamsynchronize",
        "idle",
        "wait",
        "stall",
        "gc_collect",
    ]
    .iter()
    .any(|k| toks.iter().any(|t| t == k || (k.len() >= 5 && t.contains(k))));
    if is_ckpt {
        return Category::Ckpt;
    }

    Category::Compute
}

/// Extracts a GPU/rank number from common filenames such as `rank_07.json.gz`, `gpu03.json`,
/// or `worker-12.pt.trace.json`.
pub fn infer_rank_from_name(filename: &str) -> Option<i32> {
    let base = filename.rsplit(['/', '\\']).next().unwrap_or(filename);
    let lower = base.to_ascii_lowercase();
    for prefix in ["rank_", "rank-", "rank", "gpu_", "gpu-", "gpu", "worker_", "worker-", "worker"] {
        for (pos, _) in lower.match_indices(prefix) {
            // Require a token boundary before the prefix so `mygpu12` or `host-gpu12` won't match mid-word.
            let boundary = pos == 0 || !lower.as_bytes()[pos - 1].is_ascii_alphanumeric();
            if !boundary {
                continue;
            }
            let after = &lower[pos + prefix.len()..];
            let digits: String = after.chars().take_while(char::is_ascii_digit).collect();
            let end_ok = after.as_bytes().get(digits.len()).is_none_or(|b| !b.is_ascii_alphanumeric());
            if !digits.is_empty()
                && end_ok
                && let Ok(r) = digits.parse::<i32>()
                && r >= 0
            {
                return Some(r);
            }
        }
    }
    None
}

/// Detects the profiler format of a JSON payload.
pub fn detect_format(bytes: &[u8]) -> Result<ImportFormat> {
    let v: Value = serde_json::from_slice(bytes).map_err(|e| Error::Invalid(format!("invalid trace JSON: {e}")))?;
    detect_format_value(&v)
}

fn detect_format_value(v: &Value) -> Result<ImportFormat> {
    if let Some(obj) = v.as_object() {
        if obj.get("planes").and_then(Value::as_array).is_some()
            || obj.get("xspace").and_then(Value::as_object).is_some()
        {
            return Ok(ImportFormat::Xprof);
        }
        if let Some(evs) = obj.get("traceEvents").and_then(Value::as_array) {
            if obj.get("xprof").is_some() || looks_like_jax_traceviewer(evs) {
                return Ok(ImportFormat::Xprof);
            }
            return Ok(ImportFormat::Kineto);
        }
        if obj.contains_key("phases")
            || obj
                .get("steps")
                .and_then(Value::as_array)
                .is_some_and(|st| st.first().is_some_and(looks_like_traceml_obj))
            || obj
                .get("ranks")
                .and_then(Value::as_array)
                .is_some_and(|rs| rs.first().is_some_and(looks_like_traceml_obj))
            || looks_like_traceml_obj(v)
        {
            return Ok(ImportFormat::TraceMl);
        }
        if obj.keys().any(|k| is_nsys_report_key(k))
            || obj.get("data").and_then(Value::as_array).is_some_and(|a| looks_like_nsys_rows(a))
        {
            return Ok(ImportFormat::Nsys);
        }
    }
    if let Some(arr) = v.as_array() {
        if looks_like_nsys_rows(arr) {
            return Ok(ImportFormat::Nsys);
        }
        if arr.first().and_then(Value::as_object).is_some_and(|e| e.contains_key("ph") && e.contains_key("name")) {
            if looks_like_jax_traceviewer(arr) {
                return Ok(ImportFormat::Xprof);
            }
            return Ok(ImportFormat::Kineto);
        }
        if arr.first().is_some_and(looks_like_traceml_obj) {
            return Ok(ImportFormat::TraceMl);
        }
    }
    Err(Error::invalid("could not detect trace format; pass --format kineto, xprof, traceml or nsys"))
}

fn looks_like_jax_traceviewer(evs: &[Value]) -> bool {
    evs.iter().take(64).any(|e| {
        let s = e
            .get("args")
            .and_then(|a| a.get("name"))
            .and_then(Value::as_str)
            .or_else(|| e.get("name").and_then(Value::as_str))
            .unwrap_or("");
        s.contains("/device:TPU") || s.contains("/device:GPU") || s.contains("XLA Ops") || s.contains("XLA Modules")
    })
}

const KNOWN_PHASE_KEYS: [&str; 12] = [
    "forward",
    "backward",
    "optimizer",
    "dataloader",
    "data_loader",
    "comm",
    "nccl",
    "checkpoint",
    "ckpt",
    "idle",
    "compute",
    "io",
];

fn is_traceml_phase_key(k: &str) -> bool {
    let lower = k.to_ascii_lowercase();
    if matches!(
        lower.as_str(),
        "step"
            | "rank"
            | "node"
            | "unit"
            | "temp_c"
            | "clock_mhz"
            | "throttled"
            | "iteration"
            | "iter"
            | "epoch"
            | "version"
            | "mfu"
            | "loss"
            | "lr"
            | "grad_norm"
    ) || lower.ends_with("_per_s")
        || lower.ends_with("_per_sec")
        || lower.starts_with("step_time")
        || lower.starts_with("total_")
        || lower.starts_with("wall_")
        || lower.starts_with("elapsed_")
        || lower.starts_with("throughput")
        || lower.starts_with("tokens_")
        || lower.starts_with("samples_")
        || lower.starts_with("timestamp")
        || lower.starts_with("duration")
    {
        return false;
    }
    if lower.ends_with("_ms") || lower.ends_with("_us") || lower.ends_with("_ns") || lower.ends_with("_s") {
        let stem = lower.rsplit_once('_').map_or("", |(s, _)| s);
        return !stem.is_empty()
            && !matches!(stem, "step" | "time" | "total" | "wall" | "elapsed" | "duration" | "timestamp")
            && !stem.ends_with("_per");
    }
    let toks: Vec<&str> = lower.split(|c: char| !c.is_ascii_alphanumeric()).filter(|s| !s.is_empty()).collect();
    KNOWN_PHASE_KEYS.iter().any(|p| lower == *p || toks.contains(p))
}

fn looks_like_traceml_obj(v: &Value) -> bool {
    let Some(obj) = v.as_object() else { return false };
    obj.contains_key("phases")
        || obj.contains_key("step_ms")
        || obj.get("ranks").and_then(Value::as_array).is_some_and(|rs| rs.first().is_some_and(looks_like_traceml_obj))
        || obj.iter().any(|(k, val)| (val.is_number() || val.is_object()) && is_traceml_phase_key(k))
}

fn is_nsys_kern_key(k: &str) -> bool {
    let lower = k.to_ascii_lowercase();
    lower.contains("cuda_gpu_kern") || lower.contains("gpu_kern_sum") || lower.contains("gpukernsum")
}

fn is_nsys_mem_key(k: &str) -> bool {
    let lower = k.to_ascii_lowercase();
    lower.contains("cuda_gpu_mem") || lower.contains("gpu_mem_time_sum") || lower.contains("gpumemtimesum")
}

fn is_nsys_report_key(k: &str) -> bool {
    is_nsys_kern_key(k) || is_nsys_mem_key(k)
}

fn is_nsys_host_api_row(row: &serde_json::Map<String, Value>) -> bool {
    // `nsys stats --report osrt_sum` and `cuda_api_sum` emit `"Num Calls"` (whereas GPU kernel
    // summaries emit `"Instances"` and GPU memcpy time summaries emit `"Count"` / `"Operation"`).
    if row.contains_key("Num Calls") && !row.contains_key("Instances") && !row.contains_key("Operation") {
        return true;
    }
    if let Some(cat) = row.get("Category").and_then(Value::as_str)
        && (cat.eq_ignore_ascii_case("OSRT") || cat.eq_ignore_ascii_case("CUDA_API"))
    {
        return true;
    }
    false
}

fn looks_like_nsys_rows(arr: &[Value]) -> bool {
    arr.first().and_then(Value::as_object).is_some_and(|row| {
        !is_nsys_host_api_row(row)
            && (row.contains_key("Name") || row.contains_key("Operation"))
            && (row.contains_key("Total Time (ns)")
                || row.contains_key("Total Time (us)")
                || row.contains_key("Total Time (ms)")
                || row.contains_key("Total Time (s)"))
    })
}

/// Parses a single trace file into a [`ParsedFile`], allowing callers (such as `trk import-trace`)
/// to parse and drop one file's raw bytes at a time before calling [`combine_parsed`].
pub fn parse_trace_file(
    bytes: &[u8],
    format: ImportFormat,
    step_override: Option<i64>,
    hint: &RankHint,
) -> Result<ParsedFile> {
    let v: Value = serde_json::from_slice(bytes).map_err(|e| Error::Invalid(format!("invalid trace JSON: {e}")))?;
    let resolved = match format {
        ImportFormat::Auto => detect_format_value(&v)?,
        f => f,
    };
    match resolved {
        ImportFormat::Kineto => parse_kineto_value(&v, step_override, hint),
        ImportFormat::Xprof => parse_xprof_value(&v, step_override, hint),
        ImportFormat::TraceMl => parse_traceml_value(&v, step_override, hint),
        ImportFormat::Nsys => parse_nsys_value(&v, step_override, hint),
        ImportFormat::Auto => unreachable!(),
    }
}

/// Combines one or more [`ParsedFile`] entries into a single multi-rank [`TraceUpload`],
/// validating format consistency, step consistency, and unique rank assignment.
pub fn combine_parsed(files: Vec<ParsedFile>, step_override: Option<i64>) -> Result<(TraceUpload, usize)> {
    if files.is_empty() {
        return Err(Error::invalid("at least one trace file is required"));
    }
    let first_fmt = files[0].format;
    for f in &files[1..] {
        if f.format != first_fmt {
            return Err(Error::Invalid(format!(
                "mixed trace formats in one import ({first_fmt:?} and {:?}); import each format separately",
                f.format
            )));
        }
    }

    // Verify all files agree on step when embedded steps are present.
    let mut step: Option<i64> = None;
    for f in &files {
        if let Some(s) = f.step {
            if let Some(prev) = step
                && prev != s
            {
                return Err(Error::Invalid(format!(
                    "trace files belong to different steps ({prev} and {s}); pass --step to select one"
                )));
            }
            step = Some(s);
        }
    }
    let final_step = step.or(step_override).unwrap_or(0);

    let mut dropped = 0usize;
    let mut all_ranks: Vec<ParsedRank> = Vec::new();
    for f in files {
        dropped += f.dropped_events;
        all_ranks.extend(f.ranks);
    }

    let mut seen: HashMap<i32, String> = HashMap::with_capacity(all_ranks.len());
    let mut ranks: Vec<RankTrace> = Vec::with_capacity(all_ranks.len());
    for (idx, mut pr) in all_ranks.into_iter().enumerate() {
        let r = pr.resolve_rank(idx as i32);
        if r < 0 {
            return Err(Error::Invalid(format!("{r} is not a valid rank")));
        }
        let label = pr.source.clone().unwrap_or_else(|| format!("input #{idx}"));
        if let Some(prev) = seen.insert(r, label.clone()) {
            return Err(Error::Invalid(format!(
                "duplicate rank {r} from '{prev}' and '{label}'; ensure each file carries a distinct rank or pass one file with --rank"
            )));
        }
        pr.trace.rank = r;
        ranks.push(pr.trace);
    }
    ranks.sort_by_key(|r| r.rank);
    Ok((TraceUpload { step: final_step, ranks }, dropped))
}

/// Convenience entry point importing in-memory trace slices into a [`TraceUpload`].
pub fn import_traces(
    inputs: &[(&[u8], RankHint)],
    format: ImportFormat,
    step_override: Option<i64>,
) -> Result<TraceUpload> {
    let mut parsed = Vec::with_capacity(inputs.len());
    for (bytes, hint) in inputs {
        parsed.push(parse_trace_file(bytes, format, step_override, hint)?);
    }
    combine_parsed(parsed, step_override).map(|(up, _)| up)
}

// --------------------------------------------------------------------------------------- Kineto / Chrome Trace

/// Parses a single-rank `torch.profiler` (`libkineto`) / Chrome Trace Event JSON file.
pub fn parse_kineto_rank(bytes: &[u8], hint: &RankHint) -> Result<RankTrace> {
    let pf = parse_trace_file(bytes, ImportFormat::Kineto, None, hint)?;
    let (up, _) = combine_parsed(vec![pf], None)?;
    up.ranks.into_iter().next().ok_or_else(|| Error::invalid("kineto trace produced no ranks"))
}

#[derive(Clone, Debug)]
struct RawEvent {
    name: String,
    cat: String,
    pid: String,
    tid: String,
    start_ns: i64,
    dur_ns: i64,
    correlation: Option<i64>,
    external_id: Option<i64>,
    kind: EventKind,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum EventKind {
    Cpu,
    Runtime,
    Gpu,
    Skip,
}

fn json_id(v: Option<&Value>) -> String {
    match v {
        Some(Value::String(s)) => s.clone(),
        Some(Value::Number(n)) => n.to_string(),
        _ => "0".into(),
    }
}

fn json_i64(v: Option<&Value>) -> Option<i64> {
    match v? {
        Value::Number(n) => n.as_i64().or_else(|| n.as_f64().map(|f| f.round() as i64)),
        Value::String(s) => s.parse().ok(),
        _ => None,
    }
}

fn json_f64(v: Option<&Value>) -> Option<f64> {
    match v? {
        Value::Number(n) => n.as_f64(),
        Value::String(s) => s.parse().ok(),
        _ => None,
    }
}

/// Converts a JSON microsecond number to exact nanoseconds without `f64` precision loss on
/// 1.7e18-ns Unix epoch timestamps.
fn json_us_to_ns(v: Option<&Value>) -> Option<i64> {
    let v = v?;
    match v {
        Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                return i.checked_mul(1_000);
            }
            parse_decimal_us_to_ns(&n.to_string())
        }
        Value::String(s) => parse_decimal_us_to_ns(s.trim()),
        _ => None,
    }
}

fn parse_decimal_us_to_ns(s: &str) -> Option<i64> {
    if s.contains(['e', 'E']) {
        let f: f64 = s.parse().ok()?;
        if !f.is_finite() {
            return None;
        }
        let ns = (f * 1_000.0).round();
        if ns < i64::MIN as f64 / 2.0 || ns > i64::MAX as f64 / 2.0 { None } else { Some(ns as i64) }
    } else {
        let (neg, body) = match s.strip_prefix('-') {
            Some(rest) => (true, rest),
            None => (false, s.strip_prefix('+').unwrap_or(s)),
        };
        let (whole_s, frac_s) = body.split_once('.').unwrap_or((body, ""));
        if whole_s.is_empty() && frac_s.is_empty() {
            return None;
        }
        let whole: i128 = if whole_s.is_empty() { 0 } else { whole_s.parse().ok()? };
        let mut frac_ns: i128 = 0;
        let mut scale: i128 = 100;
        for (idx, b) in frac_s.bytes().enumerate() {
            if !b.is_ascii_digit() {
                return None;
            }
            let d = i128::from(b - b'0');
            if idx < 3 {
                frac_ns += d * scale;
                scale /= 10;
            } else if idx == 3 && d >= 5 {
                frac_ns += 1;
            }
        }
        let mag = whole.checked_mul(1_000)?.checked_add(frac_ns)?;
        let signed = if neg { -mag } else { mag };
        i64::try_from(signed).ok()
    }
}

fn classify_event_kind(cat: &str, name: &str, track: &str) -> EventKind {
    let c = cat.to_ascii_lowercase();
    let n = name.to_ascii_lowercase();
    let t = track.to_ascii_lowercase();

    // `gpu_user_annotation` wraps GPU kernels on the timeline and would double-count them.
    if c.contains("gpu_user_annotation") {
        return EventKind::Skip;
    }
    if c.contains("cuda_runtime")
        || c.contains("cuda_driver")
        || c == "runtime"
        || n.starts_with("cudalaunch")
        || n.starts_with("culaunch")
        || n.starts_with("cudamemcpy")
        || n.starts_with("cudamemset")
    {
        return EventKind::Runtime;
    }
    if c == "kernel"
        || c.contains("gpu_memcpy")
        || c.contains("gpu_memset")
        || c.contains("conc_kernel")
        || c == "gpu"
        || t.contains("stream ")
        || t.starts_with("stream")
        || n.contains("nccldevkernel")
        || n.contains("ncclkernel")
    {
        return EventKind::Gpu;
    }
    EventKind::Cpu
}

fn parse_kineto_value(root: &Value, step_override: Option<i64>, hint: &RankHint) -> Result<ParsedFile> {
    let mut embedded_rank: Option<i32> = None;
    let mut inferred_node = hint.node.clone().unwrap_or_default();
    let mut temp_c = hint.temp_c;
    let mut clock_mhz = hint.clock_mhz;
    let mut throttled = hint.throttled;
    let mut other_step: Option<i64> = None;

    let events = match root {
        Value::Array(arr) => arr.as_slice(),
        Value::Object(obj) => {
            if let Some(other) = obj.get("otherData").and_then(Value::as_object) {
                embedded_rank = json_i64(other.get("rank")).and_then(|r| i32::try_from(r).ok()).filter(|r| *r >= 0);
                if inferred_node.is_empty()
                    && let Some(n) = other.get("node").and_then(Value::as_str)
                {
                    inferred_node = n.to_owned();
                }
                if temp_c.is_none() {
                    temp_c = json_f64(other.get("temp_c")).map(|v| v as f32);
                }
                if clock_mhz.is_none() {
                    clock_mhz = json_f64(other.get("clock_mhz")).map(|v| v as f32);
                }
                if !throttled {
                    throttled = other.get("throttled").and_then(Value::as_bool).unwrap_or(false);
                }
                other_step = json_i64(other.get("step")).filter(|s| *s >= 0);
            }
            if let Some(dist) = obj.get("distributedInfo").and_then(Value::as_object)
                && embedded_rank.is_none()
            {
                embedded_rank = json_i64(dist.get("rank")).and_then(|r| i32::try_from(r).ok()).filter(|r| *r >= 0);
            }
            obj.get("traceEvents")
                .and_then(Value::as_array)
                .map(Vec::as_slice)
                .ok_or_else(|| Error::invalid("kineto JSON object has no 'traceEvents' array"))?
        }
        _ => return Err(Error::invalid("kineto JSON must be an object or array")),
    };

    let (step, rank, dropped) =
        build_kineto_rank(events, step_override, other_step, &inferred_node, temp_c, clock_mhz, throttled)?;

    Ok(ParsedFile {
        format: ImportFormat::Kineto,
        step,
        ranks: vec![ParsedRank {
            embedded_rank,
            filename_rank: hint.filename_rank,
            rank_override: hint.rank_override,
            source: hint.source.clone(),
            trace: rank,
        }],
        dropped_events: dropped,
    })
}

#[allow(clippy::too_many_arguments)]
fn build_kineto_rank(
    events: &[Value],
    step_override: Option<i64>,
    other_step: Option<i64>,
    node: &str,
    temp_c: Option<f32>,
    clock_mhz: Option<f32>,
    throttled: bool,
) -> Result<(Option<i64>, RankTrace, usize)> {
    type ThreadKey = (String, String);
    type OpenBe = (String, String, i64, Option<i64>, Option<i64>);
    type FlowKey = (String, String);

    let mut thread_names: HashMap<ThreadKey, String> = HashMap::new();
    let mut process_names: HashMap<String, String> = HashMap::new();
    let mut open_be: HashMap<ThreadKey, Vec<OpenBe>> = HashMap::new();
    // Key flows by `(cat, id)` so `ac2g` and `fwdbwd` flows never collide on identical IDs.
    let mut flow_starts: HashMap<FlowKey, (String, String, i64)> = HashMap::new();
    let mut flow_ends: HashMap<(String, String, i64), FlowKey> = HashMap::new();
    let mut raw: Vec<RawEvent> = Vec::new();

    for ev in events {
        let Some(obj) = ev.as_object() else { continue };
        let ph = obj.get("ph").and_then(Value::as_str).unwrap_or("");
        let name = obj.get("name").and_then(Value::as_str).unwrap_or("");
        let pid = json_id(obj.get("pid"));
        let tid = json_id(obj.get("tid"));
        let cat = obj.get("cat").and_then(Value::as_str).unwrap_or("");
        let args = obj.get("args").and_then(Value::as_object);

        match ph {
            "M" => {
                if let Some(label) = args.and_then(|a| a.get("name")).and_then(Value::as_str) {
                    if name == "thread_name" {
                        thread_names.insert((pid, tid), label.to_owned());
                    } else if name == "process_name" {
                        process_names.insert(pid, label.to_owned());
                    }
                }
            }
            "s" => {
                if let (Some(id), Some(ts_ns)) = (obj.get("id").map(|v| json_id(Some(v))), json_us_to_ns(obj.get("ts")))
                {
                    flow_starts.insert((cat.to_owned(), id), (pid, tid, ts_ns));
                }
            }
            "f" => {
                if let (Some(id), Some(ts_ns)) = (obj.get("id").map(|v| json_id(Some(v))), json_us_to_ns(obj.get("ts")))
                {
                    flow_ends.insert((pid, tid, ts_ns), (cat.to_owned(), id));
                }
            }
            "X" => {
                if name.is_empty() {
                    continue;
                }
                let Some(start_ns) = json_us_to_ns(obj.get("ts")) else { continue };
                let Some(dur_ns) = json_us_to_ns(obj.get("dur")) else { continue };
                if dur_ns <= 0 {
                    continue;
                }
                let corr = args.and_then(|a| json_i64(a.get("correlation").or_else(|| a.get("Correlation"))));
                let ext = args.and_then(|a| json_i64(a.get("External id").or_else(|| a.get("external_id"))));
                raw.push(RawEvent {
                    name: name.to_owned(),
                    cat: cat.to_owned(),
                    pid,
                    tid,
                    start_ns,
                    dur_ns,
                    correlation: corr,
                    external_id: ext,
                    kind: EventKind::Cpu,
                });
            }
            "B" => {
                let Some(start_ns) = json_us_to_ns(obj.get("ts")) else { continue };
                let corr = args.and_then(|a| json_i64(a.get("correlation").or_else(|| a.get("Correlation"))));
                let ext = args.and_then(|a| json_i64(a.get("External id").or_else(|| a.get("external_id"))));
                open_be.entry((pid, tid)).or_default().push((name.to_owned(), cat.to_owned(), start_ns, corr, ext));
            }
            "E" => {
                let Some(end_ns) = json_us_to_ns(obj.get("ts")) else { continue };
                if let Some((bname, bcat, start_ns, corr, ext)) =
                    open_be.entry((pid.clone(), tid.clone())).or_default().pop()
                    && let Some(dur_ns) = end_ns.checked_sub(start_ns)
                    && dur_ns > 0
                    && !bname.is_empty()
                {
                    raw.push(RawEvent {
                        name: bname,
                        cat: bcat,
                        pid,
                        tid,
                        start_ns,
                        dur_ns,
                        correlation: corr,
                        external_id: ext,
                        kind: EventKind::Cpu,
                    });
                }
            }
            _ => {}
        }
    }

    if raw.is_empty() {
        return Err(Error::invalid("kineto trace contains no timed spans"));
    }

    let track_of = |pid: &str, tid: &str| -> String {
        if let Some(t) = thread_names.get(&(pid.to_owned(), tid.to_owned())) {
            return t.clone();
        }
        if let Some(p) = process_names.get(pid) {
            return format!("{p}/{tid}");
        }
        if tid == "0" { "main".into() } else { format!("tid {tid}") }
    };

    for e in &mut raw {
        let track = track_of(&e.pid, &e.tid);
        e.kind = classify_event_kind(&e.cat, &e.name, &track);
    }
    raw.retain(|e| e.kind != EventKind::Skip);
    if raw.is_empty() {
        return Err(Error::invalid("kineto trace contains no usable spans"));
    }

    // Multi-step slicing: collect `ProfilerStep#N` windows from host CPU annotations only
    // (never `gpu_user_annotation`, which starts later at first kernel launch and would clip CPU ops).
    let mut step_windows: Vec<(i64, i64, i64)> = raw
        .iter()
        .filter(|e| e.kind == EventKind::Cpu)
        .filter_map(|e| {
            let s = parse_profiler_step(&e.name)?;
            let end = e.start_ns.checked_add(e.dur_ns)?;
            Some((s, e.start_ns, end))
        })
        .collect();
    let (selected_step, window): (Option<i64>, Option<(i64, i64)>) = if !step_windows.is_empty() {
        step_windows.sort_by_key(|&(s, start, _)| (s, start));
        if let Some(wanted) = step_override {
            match step_windows.iter().rfind(|&&(s, _, _)| s == wanted) {
                Some(&(s, ws, we)) => (Some(s), Some((ws, we))),
                None => {
                    let avail: Vec<String> = unique_steps(step_windows.iter().map(|(s, _, _)| *s))
                        .into_iter()
                        .map(|s| s.to_string())
                        .collect();
                    return Err(Error::Invalid(format!(
                        "kineto trace has no step {wanted}; available ProfilerStep windows: {}",
                        avail.join(", ")
                    )));
                }
            }
        } else {
            // Default to the last profiled step (steady state, past warmup).
            let &(s, ws, we) = step_windows.last().unwrap();
            (Some(s), Some((ws, we)))
        }
    } else {
        if let (Some(emb), Some(wanted)) = (other_step, step_override)
            && emb != wanted
        {
            return Err(Error::Invalid(format!("kineto file holds step {emb}, not requested step {wanted}")));
        }
        (other_step, None)
    };

    // Partition into host (CPU + Runtime) and GPU events. When slicing to a step window, track
    // correlation/external IDs and flows launched OUTSIDE the window so lagging kernels from an
    // earlier step are never pulled into the selected step via timestamp overlap.
    let mut host_events: Vec<RawEvent> = Vec::new();
    let mut gpu_events: Vec<RawEvent> = Vec::new();
    let mut in_window_corrs: HashSet<i64> = HashSet::new();
    let mut in_window_exts: HashSet<i64> = HashSet::new();
    let mut in_window_flow_keys: HashSet<FlowKey> = HashSet::new();
    let mut outside_corrs: HashSet<i64> = HashSet::new();
    let mut outside_exts: HashSet<i64> = HashSet::new();
    let mut outside_flow_keys: HashSet<FlowKey> = HashSet::new();
    if let Some((ws, we)) = window {
        for (fkey, (_, _, fts)) in &flow_starts {
            if *fts < ws || *fts >= we {
                outside_flow_keys.insert(fkey.clone());
            } else {
                in_window_flow_keys.insert(fkey.clone());
            }
        }
    }
    for e in raw {
        match e.kind {
            EventKind::Cpu | EventKind::Runtime => {
                if let Some((ws, we)) = window
                    && (e.start_ns < ws || e.start_ns >= we)
                {
                    if let Some(c) = e.correlation {
                        outside_corrs.insert(c);
                    }
                    if let Some(ext) = e.external_id {
                        outside_exts.insert(ext);
                    }
                    continue;
                }
                if let Some(c) = e.correlation {
                    in_window_corrs.insert(c);
                }
                if let Some(ext) = e.external_id {
                    in_window_exts.insert(ext);
                }
                host_events.push(e);
            }
            EventKind::Gpu => gpu_events.push(e),
            EventKind::Skip => {}
        }
    }

    // First, correlate runtime launches to their enclosing CPU op using a single O(N log N)
    // stack sweep BEFORE any span truncation so short launch calls are never dropped.
    host_events.sort_by(|a, b| {
        (&a.pid, &a.tid)
            .cmp(&(&b.pid, &b.tid))
            .then(a.start_ns.cmp(&b.start_ns))
            .then(b.dur_ns.cmp(&a.dur_ns))
            .then((a.kind == EventKind::Runtime).cmp(&(b.kind == EventKind::Runtime)))
    });

    // Build exact CPU-op list and correlation maps.
    let mut cpu_ops: Vec<(RawEvent, Option<usize>)> = Vec::new();
    let mut rt_only: Vec<(RawEvent, Option<usize>)> = Vec::new();
    let mut ext_to_cpu_idx: HashMap<i64, usize> = HashMap::new();
    let mut corr_to_cpu_idx: HashMap<i64, usize> = HashMap::new();
    // Flow start `(pid, tid, ts_ns)` resolved during the sweep by matching runtime/cpu events.
    let mut flow_start_to_cpu: HashMap<FlowKey, usize> = HashMap::new();
    let mut flow_by_thread: HashMap<ThreadKey, Vec<(i64, FlowKey)>> = HashMap::new();
    for (fkey, (fpid, ftid, fts)) in &flow_starts {
        flow_by_thread.entry((fpid.clone(), ftid.clone())).or_default().push((*fts, fkey.clone()));
    }
    for v in flow_by_thread.values_mut() {
        v.sort_by_key(|(ts, _)| *ts);
    }

    let mut stack: Vec<(i64, usize)> = Vec::new();
    let mut prev_thread: Option<ThreadKey> = None;
    let mut flow_cursor: usize = 0;

    for e in host_events {
        let key = (e.pid.clone(), e.tid.clone());
        if prev_thread.as_ref() != Some(&key) {
            stack.clear();
            prev_thread = Some(key.clone());
            flow_cursor = 0;
        }
        let end = e.start_ns.checked_add(e.dur_ns).ok_or_else(|| Error::invalid("kineto timestamp overflow"))?;
        while let Some(&(top_end, _)) = stack.last() {
            if top_end <= e.start_ns {
                stack.pop();
            } else {
                break;
            }
        }
        let enclosing = stack.last().map(|&(_, idx)| idx);

        if e.kind == EventKind::Runtime {
            let parent_cpu = e.external_id.and_then(|ext| ext_to_cpu_idx.get(&ext).copied()).or(enclosing);
            if let (Some(corr), Some(p)) = (e.correlation, parent_cpu) {
                corr_to_cpu_idx.insert(corr, p);
            }
            if let Some(flist) = flow_by_thread.get(&key) {
                while flow_cursor < flist.len() && flist[flow_cursor].0 < e.start_ns {
                    flow_cursor += 1;
                }
                let mut i = flow_cursor;
                while i < flist.len() && flist[i].0 <= end {
                    if let Some(p) = parent_cpu {
                        flow_start_to_cpu.insert(flist[i].1.clone(), p);
                    }
                    i += 1;
                }
            }
            rt_only.push((e, parent_cpu));
        } else {
            let idx = cpu_ops.len();
            if let Some(ext) = e.external_id {
                ext_to_cpu_idx.insert(ext, idx);
            }
            cpu_ops.push((e, enclosing));
            stack.push((end, idx));
        }
    }

    // If we sliced to a step window, keep GPU kernels correlated into this window, reject kernels
    // explicitly correlated to launches outside this window (e.g. lagging kernels from step N-1),
    // and fall back to timestamp overlap only for truly uncorrelated GPU events.
    if let Some((ws, we)) = window {
        gpu_events.retain(|e| {
            let fk = flow_ends.get(&(e.pid.clone(), e.tid.clone(), e.start_ns));
            let in_window = e
                .correlation
                .is_some_and(|c| in_window_corrs.contains(&c) || corr_to_cpu_idx.contains_key(&c))
                || e.external_id.is_some_and(|ext| in_window_exts.contains(&ext) || ext_to_cpu_idx.contains_key(&ext))
                || fk.is_some_and(|k| flow_start_to_cpu.contains_key(k) || in_window_flow_keys.contains(k));
            if in_window {
                return true;
            }
            let out_of_window = e.correlation.is_some_and(|c| outside_corrs.contains(&c))
                || e.external_id.is_some_and(|ext| outside_exts.contains(&ext))
                || fk.is_some_and(|k| outside_flow_keys.contains(k));
            if out_of_window {
                return false;
            }
            let end = e.start_ns.saturating_add(e.dur_ns);
            end > ws && e.start_ns < we
        });
    }

    let has_gpu = !gpu_events.is_empty();
    let mut dropped = 0usize;

    // Determine which CPU ops are needed when truncating oversized traces, strictly enforcing
    // `1 + kept_cpu + gpu_events.len() <= MAX_IMPORT_SPANS`.
    let mut kept_cpu: Vec<bool> = vec![true; cpu_ops.len()];
    if has_gpu {
        if gpu_events.len() > MAX_IMPORT_SPANS.saturating_sub(1) {
            gpu_events.sort_by_key(|e| std::cmp::Reverse(e.dur_ns));
            dropped += gpu_events.len() - (MAX_IMPORT_SPANS - 1);
            gpu_events.truncate(MAX_IMPORT_SPANS - 1);
        }
        let budget_cpu = MAX_IMPORT_SPANS.saturating_sub(1 + gpu_events.len());
        if cpu_ops.len() > budget_cpu {
            // Keep only CPU ops referenced by surviving GPU kernels (and their ancestors),
            // then enforce `budget_cpu` strictly in topological order so parents stay valid.
            kept_cpu.fill(false);
            let mut mark = |mut idx: usize| {
                while !kept_cpu[idx] {
                    kept_cpu[idx] = true;
                    match cpu_ops[idx].1 {
                        Some(p) => idx = p,
                        None => break,
                    }
                }
            };
            for e in &gpu_events {
                let p = e
                    .correlation
                    .and_then(|c| corr_to_cpu_idx.get(&c).copied())
                    .or_else(|| e.external_id.and_then(|ext| ext_to_cpu_idx.get(&ext).copied()))
                    .or_else(|| {
                        let fk = flow_ends.get(&(e.pid.clone(), e.tid.clone(), e.start_ns))?;
                        flow_start_to_cpu.get(fk).copied()
                    });
                if let Some(p) = p {
                    mark(p);
                }
            }
            let mut kept_count = 0usize;
            for b in &mut kept_cpu {
                if *b {
                    if kept_count < budget_cpu {
                        kept_count += 1;
                    } else {
                        *b = false;
                    }
                }
            }
            dropped += cpu_ops.len().saturating_sub(kept_count);
        }
    } else if cpu_ops.len() + rt_only.len() > MAX_IMPORT_SPANS.saturating_sub(1) {
        let cap = MAX_IMPORT_SPANS.saturating_sub(1);
        if cpu_ops.len() > cap {
            dropped += cpu_ops.len() - cap;
            for b in &mut kept_cpu[cap..] {
                *b = false;
            }
        }
    }

    // Compute normalized start offset with checked subtraction (overflow guard).
    let mut min_ns = i64::MAX;
    let mut max_ns = i64::MIN;
    let mut observe = |start: i64, dur: i64| -> Result<()> {
        let end = start.checked_add(dur).ok_or_else(|| Error::invalid("kineto timestamp overflow"))?;
        min_ns = min_ns.min(start);
        max_ns = max_ns.max(end);
        Ok(())
    };
    for (i, (e, _)) in cpu_ops.iter().enumerate() {
        if kept_cpu[i] {
            observe(e.start_ns, e.dur_ns)?;
        }
    }
    for e in &gpu_events {
        observe(e.start_ns, e.dur_ns)?;
    }
    if !has_gpu {
        for (e, _) in &rt_only {
            observe(e.start_ns, e.dur_ns)?;
        }
    }
    if min_ns > max_ns {
        return Err(Error::invalid("selected kineto step window contains no spans"));
    }
    let total_ns = max_ns.checked_sub(min_ns).ok_or_else(|| Error::invalid("kineto timestamp span overflows i64"))?;

    let mut spans: Vec<Span> = Vec::with_capacity(1 + cpu_ops.len().min(MAX_IMPORT_SPANS) + gpu_events.len());
    // When GPU kernels are present, root and CPU wrappers carry `dur_ns = 0` so `Profile::fold`
    // counts ONLY real GPU execution time without double-counting Python/host dispatch time.
    spans.push(Span {
        name: "step".into(),
        category: Category::Ckpt,
        start_ns: 0,
        dur_ns: if has_gpu { 0 } else { total_ns.max(1) },
        parent: None,
        track: "step".into(),
    });

    let mut cpu_to_span: Vec<Option<u32>> = vec![None; cpu_ops.len()];
    for (i, (e, parent_cpu)) in cpu_ops.iter().enumerate() {
        if !kept_cpu[i] {
            continue;
        }
        let parent = parent_cpu.and_then(|p| cpu_to_span[p]).unwrap_or(0);
        let track = track_of(&e.pid, &e.tid);
        let idx = spans.len() as u32;
        spans.push(Span {
            name: e.name.clone(),
            category: classify_category(&e.name, &e.cat, &track),
            start_ns: e.start_ns.checked_sub(min_ns).ok_or_else(|| Error::invalid("timestamp underflow"))?,
            dur_ns: if has_gpu { 0 } else { e.dur_ns },
            parent: Some(parent),
            track,
        });
        cpu_to_span[i] = Some(idx);
    }

    if has_gpu {
        gpu_events.sort_by_key(|e| e.start_ns);
        let nearest_cpu_span = |mut idx: Option<usize>| -> u32 {
            while let Some(i) = idx {
                if let Some(span_id) = cpu_to_span[i] {
                    return span_id;
                }
                idx = cpu_ops[i].1;
            }
            0
        };
        for e in gpu_events {
            let cpu_p = e
                .correlation
                .and_then(|c| corr_to_cpu_idx.get(&c).copied())
                .or_else(|| e.external_id.and_then(|ext| ext_to_cpu_idx.get(&ext).copied()))
                .or_else(|| {
                    let fk = flow_ends.get(&(e.pid.clone(), e.tid.clone(), e.start_ns))?;
                    flow_start_to_cpu.get(fk).copied()
                });
            let parent = nearest_cpu_span(cpu_p);
            let track = track_of(&e.pid, &e.tid);
            spans.push(Span {
                name: e.name.clone(),
                category: classify_category(&e.name, &e.cat, &track),
                start_ns: e.start_ns.checked_sub(min_ns).ok_or_else(|| Error::invalid("timestamp underflow"))?,
                dur_ns: e.dur_ns,
                parent: Some(parent),
                track,
            });
        }
    } else {
        for (e, parent_cpu) in rt_only {
            if spans.len() >= MAX_IMPORT_SPANS {
                dropped += 1;
                continue;
            }
            let parent = parent_cpu.and_then(|p| cpu_to_span[p]).unwrap_or(0);
            let track = track_of(&e.pid, &e.tid);
            spans.push(Span {
                name: e.name.clone(),
                category: classify_category(&e.name, &e.cat, &track),
                start_ns: e.start_ns.checked_sub(min_ns).ok_or_else(|| Error::invalid("timestamp underflow"))?,
                dur_ns: e.dur_ns,
                parent: Some(parent),
                track,
            });
        }
    }

    Ok((selected_step, RankTrace { rank: 0, node: node.to_owned(), temp_c, clock_mhz, throttled, spans }, dropped))
}

/// Extracts `step` from `ProfilerStep#42` annotations emitted by `torch.profiler`.
fn parse_profiler_step(name: &str) -> Option<i64> {
    let rest = name.strip_prefix("ProfilerStep#").or_else(|| name.strip_prefix("step_"))?;
    rest.parse::<i64>().ok().filter(|s| *s >= 0)
}

// ----------------------------------------------------------------------------------------------- TraceML

/// Parses TraceML step-phase timing JSON into a [`TraceUpload`].
pub fn parse_traceml(bytes: &[u8], step_override: Option<i64>, hint: &RankHint) -> Result<TraceUpload> {
    let pf = parse_trace_file(bytes, ImportFormat::TraceMl, step_override, hint)?;
    combine_parsed(vec![pf], step_override).map(|(up, _)| up)
}

fn parse_traceml_value(v: &Value, step_override: Option<i64>, hint: &RankHint) -> Result<ParsedFile> {
    // Capture top-level wrapper metadata so `{"unit":"us","rank":3,"steps":[...]}` inherits it.
    let outer = v.as_object();
    let outer_unit =
        outer.and_then(|o| o.get("unit").and_then(Value::as_str)).map(unit_to_ns).transpose()?.unwrap_or(1e6);
    let outer_rank =
        outer.and_then(|o| json_i64(o.get("rank"))).and_then(|r| i32::try_from(r).ok()).filter(|r| *r >= 0);
    let outer_node = outer.and_then(|o| o.get("node").and_then(Value::as_str)).filter(|s| !s.is_empty());
    let outer_temp = outer.and_then(|o| json_f64(o.get("temp_c"))).map(|v| v as f32);
    let outer_clock = outer.and_then(|o| json_f64(o.get("clock_mhz"))).map(|v| v as f32);
    let outer_throttled = outer.and_then(|o| o.get("throttled").and_then(Value::as_bool)).unwrap_or(false);

    let entries: Vec<&Value> = match v {
        Value::Array(arr) => select_traceml_entries(arr, step_override, false)?,
        Value::Object(obj) if obj.get("steps").and_then(Value::as_array).is_some() => {
            select_traceml_entries(obj["steps"].as_array().unwrap(), step_override, true)?
        }
        other => vec![other],
    };

    let mut step: Option<i64> = None;
    let mut raw_ranks: Vec<ParsedRank> = Vec::new();
    for entry in entries {
        let obj = entry.as_object().ok_or_else(|| Error::invalid("TraceML entry must be a JSON object"))?;
        let unit_scale = obj.get("unit").and_then(Value::as_str).map(unit_to_ns).transpose()?.unwrap_or(outer_unit);
        let embedded_step = json_i64(obj.get("step")).filter(|s| *s >= 0);
        if let (Some(emb), Some(wanted)) = (embedded_step, step_override)
            && emb != wanted
        {
            return Err(Error::Invalid(format!("TraceML file holds step {emb}, not requested step {wanted}")));
        }
        if let Some(emb) = embedded_step {
            step = Some(emb);
        }

        if let Some(ranks_arr) = obj.get("ranks").and_then(Value::as_array) {
            if ranks_arr.is_empty() {
                return Err(Error::invalid("TraceML 'ranks' array is empty"));
            }
            for rv in ranks_arr {
                let ro = rv.as_object().ok_or_else(|| Error::invalid("TraceML rank entry must be an object"))?;
                let r_unit = ro.get("unit").and_then(Value::as_str).map(unit_to_ns).transpose()?.unwrap_or(unit_scale);
                let emb_rank = json_i64(ro.get("rank")).and_then(|r| i32::try_from(r).ok()).filter(|r| *r >= 0);
                let node = ro
                    .get("node")
                    .and_then(Value::as_str)
                    .filter(|s| !s.is_empty())
                    .or(outer_node)
                    .map(str::to_owned)
                    .or_else(|| hint.node.clone())
                    .unwrap_or_default();
                let temp_c = json_f64(ro.get("temp_c")).map(|v| v as f32).or(outer_temp).or(hint.temp_c);
                let clock_mhz = json_f64(ro.get("clock_mhz")).map(|v| v as f32).or(outer_clock).or(hint.clock_mhz);
                let throttled =
                    ro.get("throttled").and_then(Value::as_bool).unwrap_or(false) || outer_throttled || hint.throttled;
                let spans = traceml_spans(ro, r_unit)?;
                raw_ranks.push(ParsedRank {
                    embedded_rank: emb_rank,
                    filename_rank: None,
                    rank_override: None,
                    source: hint.source.clone(),
                    trace: RankTrace { rank: 0, node, temp_c, clock_mhz, throttled, spans },
                });
            }
        } else {
            let emb_rank =
                json_i64(obj.get("rank")).and_then(|r| i32::try_from(r).ok()).filter(|r| *r >= 0).or(outer_rank);
            let node = obj
                .get("node")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .or(outer_node)
                .map(str::to_owned)
                .or_else(|| hint.node.clone())
                .unwrap_or_default();
            let temp_c = json_f64(obj.get("temp_c")).map(|v| v as f32).or(outer_temp).or(hint.temp_c);
            let clock_mhz = json_f64(obj.get("clock_mhz")).map(|v| v as f32).or(outer_clock).or(hint.clock_mhz);
            let throttled =
                obj.get("throttled").and_then(Value::as_bool).unwrap_or(false) || outer_throttled || hint.throttled;
            let spans = traceml_spans(obj, unit_scale)?;
            raw_ranks.push(ParsedRank {
                embedded_rank: emb_rank,
                filename_rank: None,
                rank_override: None,
                source: hint.source.clone(),
                trace: RankTrace { rank: 0, node, temp_c, clock_mhz, throttled, spans },
            });
        }
    }

    if raw_ranks.len() > 1 && hint.rank_override.is_some() {
        return Err(Error::invalid("--rank cannot override a multi-rank TraceML file"));
    }
    if raw_ranks.len() == 1 {
        raw_ranks[0].filename_rank = hint.filename_rank;
        raw_ranks[0].rank_override = hint.rank_override;
    }
    Ok(ParsedFile { format: ImportFormat::TraceMl, step, ranks: raw_ranks, dropped_events: 0 })
}

fn select_traceml_entries(arr: &[Value], step_override: Option<i64>, from_steps_wrapper: bool) -> Result<Vec<&Value>> {
    if arr.is_empty() {
        return Err(Error::invalid("TraceML steps array is empty"));
    }
    let steps_present: Vec<i64> = arr.iter().filter_map(|v| json_i64(v.get("step")).filter(|s| *s >= 0)).collect();
    if let Some(wanted) = step_override {
        let matching: Vec<&Value> = arr.iter().filter(|v| json_i64(v.get("step")) == Some(wanted)).collect();
        if !matching.is_empty() {
            return Ok(matching);
        }
        if !steps_present.is_empty() {
            let avail: Vec<String> = unique_steps(steps_present).into_iter().map(|s| s.to_string()).collect();
            return Err(Error::Invalid(format!(
                "TraceML file has no step {wanted}; available steps: {}",
                avail.join(", ")
            )));
        }
        if from_steps_wrapper && arr.len() > 1 {
            return Err(Error::invalid("TraceML file has multiple unnumbered steps; cannot select one with --step"));
        }
    }
    if let Some(&last_step) = steps_present.last() {
        let matching: Vec<&Value> = arr.iter().filter(|v| json_i64(v.get("step")) == Some(last_step)).collect();
        if !matching.is_empty() {
            return Ok(matching);
        }
    }
    // Without `step` fields: only treat a bare array as multi-rank if every element has a distinct
    // explicit `rank`; never turn unnumbered `{"steps": [...]}` entries into synthetic ranks.
    if !from_steps_wrapper && arr.len() > 1 {
        let explicit_ranks: Option<Vec<i64>> =
            arr.iter().map(|v| json_i64(v.get("rank")).filter(|r| *r >= 0)).collect();
        if let Some(rs) = explicit_ranks
            && rs.iter().copied().collect::<HashSet<_>>().len() == arr.len()
        {
            return Ok(arr.iter().collect());
        }
    }
    Ok(vec![arr.last().unwrap()])
}

fn unit_to_ns(unit: &str) -> Result<f64> {
    match unit.trim().to_ascii_lowercase().as_str() {
        "ns" => Ok(1.0),
        "us" | "µs" => Ok(1e3),
        "ms" => Ok(1e6),
        "s" | "sec" => Ok(1e9),
        other => Err(Error::Invalid(format!("unknown time unit '{other}'; expected ns, us, ms or s"))),
    }
}

fn traceml_spans(obj: &serde_json::Map<String, Value>, default_scale: f64) -> Result<Vec<Span>> {
    let mut phases: BTreeMap<String, &Value> = BTreeMap::new();
    if let Some(map) = obj.get("phases").and_then(Value::as_object) {
        for (k, v) in map {
            phases.insert(k.clone(), v);
        }
    } else {
        for (k, v) in obj {
            if (v.is_number() || v.is_object()) && is_traceml_phase_key(k) {
                phases.insert(k.clone(), v);
            }
        }
    }
    if phases.is_empty() {
        return Err(Error::invalid("TraceML entry has no recognized phase timings"));
    }

    let mut spans = vec![Span {
        name: "step".into(),
        category: Category::Ckpt,
        start_ns: 0,
        dur_ns: 0,
        parent: None,
        track: "traceml".into(),
    }];
    let mut cursor: i64 = 0;
    for (raw_name, val) in phases {
        emit_traceml_node(&mut spans, &mut cursor, 0, &raw_name, val, default_scale, 0);
    }

    if spans.len() <= 1 {
        return Err(Error::invalid("TraceML entry produced no positive phase durations"));
    }
    let step_dur = json_f64(obj.get("step_ms")).map(|v| (v * 1e6).round() as i64).unwrap_or(cursor).max(cursor);
    spans[0].dur_ns = step_dur;
    Ok(spans)
}

fn emit_traceml_node(
    spans: &mut Vec<Span>,
    cursor: &mut i64,
    parent_idx: u32,
    raw_name: &str,
    val: &Value,
    default_scale: f64,
    depth: u8,
) -> i64 {
    if depth > 8 || spans.len() >= MAX_IMPORT_SPANS {
        return 0;
    }
    let (name, scale) = strip_unit_suffix(raw_name, default_scale);
    let cat = classify_category(name, "", "traceml");
    match val {
        Value::Number(_) => {
            let dur_ns = json_f64(Some(val)).map_or(0, |v| (v.max(0.0) * scale).round() as i64);
            if dur_ns > 0 {
                spans.push(Span {
                    name: name.to_owned(),
                    category: cat,
                    start_ns: *cursor,
                    dur_ns,
                    parent: Some(parent_idx),
                    track: "traceml".into(),
                });
                *cursor = cursor.saturating_add(dur_ns);
            }
            dur_ns
        }
        Value::Object(sub) => {
            let sub_start = *cursor;
            let my_idx = spans.len() as u32;
            let explicit = json_f64(sub.get("total_ns"))
                .map(|v| v.round() as i64)
                .or_else(|| json_f64(sub.get("total_us")).map(|v| (v * 1e3).round() as i64))
                .or_else(|| json_f64(sub.get("total_ms")).map(|v| (v * 1e6).round() as i64))
                .or_else(|| json_f64(sub.get("dur_ms")).map(|v| (v * 1e6).round() as i64));
            spans.push(Span {
                name: name.to_owned(),
                category: cat,
                start_ns: sub_start,
                dur_ns: explicit.unwrap_or(0).max(0),
                parent: Some(parent_idx),
                track: "traceml".into(),
            });
            let explicit_sub = sub.get("subphases").and_then(Value::as_object);
            let children = explicit_sub.unwrap_or(sub);
            let mut child_sum: i64 = 0;
            for (ck, cv) in children {
                let lower = ck.to_ascii_lowercase();
                if matches!(
                    lower.as_str(),
                    "total_ns"
                        | "total_us"
                        | "total_ms"
                        | "dur_ms"
                        | "subphases"
                        | "count"
                        | "calls"
                        | "instances"
                        | "pct"
                        | "percent"
                        | "ratio"
                        | "rank"
                        | "step"
                        | "unit"
                        | "node"
                ) {
                    continue;
                }
                if explicit_sub.is_none() && (lower.ends_with("_per_s") || lower.ends_with("_per_sec")) {
                    continue;
                }
                child_sum =
                    child_sum.saturating_add(emit_traceml_node(spans, cursor, my_idx, ck, cv, scale, depth + 1));
            }
            let phase_dur = explicit.unwrap_or(child_sum).max(child_sum);
            if phase_dur > 0 {
                spans[my_idx as usize].dur_ns = phase_dur;
                *cursor = sub_start.saturating_add(phase_dur);
            } else {
                spans.truncate(my_idx as usize);
            }
            phase_dur
        }
        _ => 0,
    }
}

fn strip_unit_suffix(name: &str, default_scale: f64) -> (&str, f64) {
    for (suffix, scale) in [("_ns", 1.0), ("_us", 1e3), ("_ms", 1e6), ("_s", 1e9)] {
        if let Some(stripped) = name.strip_suffix(suffix)
            && !stripped.is_empty()
        {
            return (stripped, scale);
        }
    }
    (name, default_scale)
}

// --------------------------------------------------------------------------------------- Nsight Systems (`nsys stats`)

/// Parses `nsys stats --report cuda_gpu_kern_sum --format json` (or wrapped GPU kernel + memory-time
/// JSON) into a single-rank [`RankTrace`].
pub fn parse_nsys_rank(bytes: &[u8], hint: &RankHint) -> Result<RankTrace> {
    let pf = parse_trace_file(bytes, ImportFormat::Nsys, None, hint)?;
    let (up, _) = combine_parsed(vec![pf], None)?;
    up.ranks.into_iter().next().ok_or_else(|| Error::invalid("nsys report produced no ranks"))
}

fn parse_nsys_value(v: &Value, _step_override: Option<i64>, hint: &RankHint) -> Result<ParsedFile> {
    let mut rows: Vec<&serde_json::Map<String, Value>> = Vec::new();
    match v {
        Value::Array(arr) => {
            if arr.first().and_then(Value::as_object).is_some_and(is_nsys_host_api_row) {
                return Err(Error::invalid(
                    "nsys array looks like host API / OS runtime report (osrt_sum/cuda_api_sum), not GPU kernel or memory time",
                ));
            }
            rows.extend(arr.iter().filter_map(Value::as_object).filter(|r| !is_nsys_host_api_row(r)));
        }
        Value::Object(obj) => {
            // Pick at most ONE GPU kernel summary report (never summing `cuda_gpu_kern_sum` and
            // `cuda_gpu_kern_gb_sum` together) plus at most ONE GPU memory-time summary report.
            let kern_arr = obj
                .get("cuda_gpu_kern_sum")
                .or_else(|| obj.iter().find(|(k, _)| is_nsys_kern_key(k)).map(|(_, v)| v))
                .and_then(Value::as_array);
            let mem_arr = obj
                .get("cuda_gpu_mem_time_sum")
                .or_else(|| obj.iter().find(|(k, _)| is_nsys_mem_key(k)).map(|(_, v)| v))
                .and_then(Value::as_array);
            if let Some(arr) = kern_arr {
                rows.extend(arr.iter().filter_map(Value::as_object).filter(|r| !is_nsys_host_api_row(r)));
            }
            if let Some(arr) = mem_arr {
                rows.extend(arr.iter().filter_map(Value::as_object).filter(|r| !is_nsys_host_api_row(r)));
            }
            if rows.is_empty()
                && let Some(arr) = obj.get("data").and_then(Value::as_array)
            {
                if arr.first().and_then(Value::as_object).is_some_and(is_nsys_host_api_row) {
                    return Err(Error::invalid(
                        "nsys data looks like host API / OS runtime report, not GPU kernel or memory time",
                    ));
                }
                rows.extend(arr.iter().filter_map(Value::as_object).filter(|r| !is_nsys_host_api_row(r)));
            }
        }
        _ => return Err(Error::invalid("nsys JSON must be an array or object of report arrays")),
    }

    struct NsysRow {
        name: String,
        cat: Category,
        total_ns: i64,
        instances: u32,
        track: String,
    }

    let mut parsed: Vec<NsysRow> = Vec::new();
    for r in rows {
        let Some(name) = r.get("Name").or_else(|| r.get("Operation")).and_then(Value::as_str).filter(|s| !s.is_empty())
        else {
            continue;
        };
        let total_ns = json_f64(r.get("Total Time (ns)"))
            .map(|v| v.round() as i64)
            .or_else(|| json_f64(r.get("Total Time (us)")).map(|v| (v * 1e3).round() as i64))
            .or_else(|| json_f64(r.get("Total Time (ms)")).map(|v| (v * 1e6).round() as i64))
            .or_else(|| json_f64(r.get("Total Time (s)")).map(|v| (v * 1e9).round() as i64));
        let Some(total_ns) = total_ns.filter(|d| *d > 0) else { continue };
        let instances =
            json_i64(r.get("Instances").or_else(|| r.get("Count"))).unwrap_or(1).clamp(1, u32::MAX as i64) as u32;
        let cat_str = r.get("Category").and_then(Value::as_str).unwrap_or("");
        let track = r.get("Stream").and_then(Value::as_str).unwrap_or("nsys").to_owned();
        parsed.push(NsysRow {
            name: name.to_owned(),
            cat: classify_category(name, cat_str, &track),
            total_ns,
            instances,
            track,
        });
    }

    if parsed.is_empty() {
        return Err(Error::invalid("nsys JSON contains no GPU kernel/memory rows with positive total time"));
    }

    // Cap distinct nsys rows to stay within `Profile::fold`'s 10,000-frame limit (reserving 1 for root `step`).
    const MAX_NSYS_DISTINCT_ROWS: usize = 9_999;
    let mut dropped_events = 0usize;
    if parsed.len() > MAX_NSYS_DISTINCT_ROWS {
        parsed.sort_by(|a, b| b.total_ns.cmp(&a.total_ns).then_with(|| a.name.cmp(&b.name)));
        dropped_events = parsed.len() - MAX_NSYS_DISTINCT_ROWS;
        parsed.truncate(MAX_NSYS_DISTINCT_ROWS);
    }

    let total_instances: usize = parsed.iter().fold(0usize, |acc, r| acc.saturating_add(r.instances as usize));
    let expand = total_instances <= MAX_NSYS_SPANS;

    let mut spans = vec![Span {
        name: "step".into(),
        category: Category::Ckpt,
        start_ns: 0,
        dur_ns: 0,
        parent: None,
        track: "nsys".into(),
    }];
    let mut cursor: i64 = 0;

    for r in parsed {
        if expand && r.instances > 1 {
            let n = i64::from(r.instances);
            let base = r.total_ns / n;
            let rem = r.total_ns % n;
            for i in 0..n {
                let d = base + i64::from(i < rem);
                if d > 0 {
                    let next_cursor = cursor.checked_add(d).ok_or_else(|| Error::invalid("nsys timestamp overflow"))?;
                    spans.push(Span {
                        name: r.name.clone(),
                        category: r.cat,
                        start_ns: cursor,
                        dur_ns: d,
                        parent: Some(0),
                        track: r.track.clone(),
                    });
                    cursor = next_cursor;
                }
            }
        } else {
            let next_cursor =
                cursor.checked_add(r.total_ns).ok_or_else(|| Error::invalid("nsys timestamp overflow"))?;
            spans.push(Span {
                name: r.name,
                category: r.cat,
                start_ns: cursor,
                dur_ns: r.total_ns,
                parent: Some(0),
                track: r.track,
            });
            cursor = next_cursor;
        }
    }

    spans[0].dur_ns = cursor.max(1);
    Ok(ParsedFile {
        format: ImportFormat::Nsys,
        step: None,
        ranks: vec![ParsedRank {
            embedded_rank: None,
            filename_rank: hint.filename_rank,
            rank_override: hint.rank_override,
            source: hint.source.clone(),
            trace: RankTrace {
                rank: 0,
                node: hint.node.clone().unwrap_or_default(),
                temp_c: hint.temp_c,
                clock_mhz: hint.clock_mhz,
                throttled: hint.throttled,
                spans,
            },
        }],
        dropped_events,
    })
}

// --------------------------------------------------------------------------------------- JAX / XLA XProf

/// Parses JAX/XLA XProf JSON (`{"planes": [...]}` XPlane protobuf-JSON export or multi-device
/// JAX TraceViewer `{"traceEvents": [...]}` JSON) into one or more [`RankTrace`] entries.
pub fn parse_xprof(bytes: &[u8], hint: &RankHint) -> Result<Vec<RankTrace>> {
    let pf = parse_trace_file(bytes, ImportFormat::Xprof, None, hint)?;
    combine_parsed(vec![pf], None).map(|(up, _)| up.ranks)
}

fn parse_xprof_value(v: &Value, step_override: Option<i64>, hint: &RankHint) -> Result<ParsedFile> {
    // JAX TraceViewer JSON: group events by `/device:GPU:N` or `/device:TPU:N` `pid` so
    // multi-GPU/TPU hosts emit one `RankTrace` per device rather than merging into rank 0.
    if let Some(evs) = v.get("traceEvents").and_then(Value::as_array).or_else(|| v.as_array()) {
        return parse_jax_traceviewer(evs, step_override, hint);
    }

    let space = v.get("xspace").unwrap_or(v);
    let planes = space
        .get("planes")
        .and_then(Value::as_array)
        .ok_or_else(|| Error::invalid("XProf JSON must contain 'planes' or 'traceEvents'"))?;
    let embedded_step = json_i64(space.get("step").or_else(|| v.get("step"))).filter(|s| *s >= 0);
    if let (Some(emb), Some(wanted)) = (embedded_step, step_override)
        && emb != wanted
    {
        return Err(Error::Invalid(format!("XProf file holds step {emb}, not requested step {wanted}")));
    }

    let mut device_planes: Vec<&serde_json::Map<String, Value>> = vec![];
    let mut fallback_planes: Vec<&serde_json::Map<String, Value>> = vec![];
    for p in planes {
        let Some(po) = p.as_object() else { continue };
        let name = po.get("name").and_then(Value::as_str).unwrap_or("");
        if name.contains("/device:GPU")
            || name.contains("/device:TPU")
            || name.contains("GPU:")
            || name.contains("TPU:")
        {
            device_planes.push(po);
        } else if po.get("lines").and_then(Value::as_array).is_some_and(|l| !l.is_empty()) {
            fallback_planes.push(po);
        }
    }
    let selected = if !device_planes.is_empty() { device_planes } else { fallback_planes };
    if selected.is_empty() {
        return Err(Error::invalid("XProf JSON contains no planes with event lines"));
    }
    let is_single_plane = selected.len() == 1;
    if !is_single_plane && hint.rank_override.is_some() {
        return Err(Error::invalid("--rank cannot override a multi-device XProf file"));
    }

    let mut out = Vec::with_capacity(selected.len());
    let mut dropped = 0usize;
    let mut inferred_step = embedded_step;
    for plane in selected {
        let pname = plane.get("name").and_then(Value::as_str).unwrap_or("");
        let embedded_rank = parse_device_ordinal(pname)
            .or_else(|| json_i64(plane.get("id")).and_then(|r| i32::try_from(r).ok()).filter(|r| *r >= 0));

        let mut meta_names: HashMap<i64, String> = HashMap::new();
        if let Some(meta) =
            plane.get("eventMetadata").or_else(|| plane.get("event_metadata")).and_then(Value::as_object)
        {
            for (k, mv) in meta {
                if let (Ok(id), Some(name)) = (k.parse::<i64>(), mv.get("name").and_then(Value::as_str)) {
                    meta_names.insert(id, name.to_owned());
                }
            }
        }

        let lines: Vec<&serde_json::Map<String, Value>> = plane
            .get("lines")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
            .filter_map(Value::as_object)
            .filter(|lo| lo.get("events").and_then(Value::as_array).is_some_and(|e| !e.is_empty()))
            .collect();

        // Check `Steps` line for multi-step windows so multi-step XProf captures slice to a single
        // step rather than merging all steps together. If the file carries an embedded top-level
        // `step`, match that step rather than silently slicing the last window.
        let step_window = extract_xplane_step_window(&lines, &meta_names, step_override.or(embedded_step))?;
        if let Some((Some(s), _, _)) = step_window {
            inferred_step = inferred_step.or(Some(s));
        }

        // Real XPlane device planes carry parallel overlapping summary lines (`Steps`, `XLA Modules`,
        // `Framework Name Scope`) alongside `XLA Ops`. Pick `XLA Ops` alone when present; otherwise
        // keep all non-summary stream lines (e.g. separate compute + memcpy CUDA streams).
        let chosen_lines = pick_xplane_lines(&lines);
        if chosen_lines.is_empty() {
            continue;
        }

        struct XEv {
            name: String,
            track: String,
            start_ns: i64,
            dur_ns: i64,
        }
        let mut evs: Vec<XEv> = vec![];
        for lo in chosen_lines {
            let track = lo.get("name").and_then(Value::as_str).unwrap_or("xla").to_owned();
            let base_ns = json_i64(lo.get("timestampNs").or_else(|| lo.get("timestamp_ns"))).unwrap_or(0);
            for ev in lo.get("events").and_then(Value::as_array).into_iter().flatten() {
                let Some(eo) = ev.as_object() else { continue };
                let Some((name, start_ns, dur_ns)) = parse_xplane_event(eo, base_ns, &meta_names) else { continue };
                if let Some((_, ws, we)) = step_window {
                    let end = start_ns.saturating_add(dur_ns);
                    if end <= ws || start_ns >= we {
                        continue;
                    }
                }
                evs.push(XEv { name, track: track.clone(), start_ns, dur_ns });
            }
        }
        if evs.is_empty() {
            continue;
        }
        if evs.len() > MAX_IMPORT_SPANS.saturating_sub(1) {
            evs.sort_by_key(|a| std::cmp::Reverse(a.dur_ns));
            dropped += evs.len() - (MAX_IMPORT_SPANS - 1);
            evs.truncate(MAX_IMPORT_SPANS - 1);
        }
        let mut min_ns = i64::MAX;
        let mut max_ns = i64::MIN;
        for e in &evs {
            let end = e.start_ns.checked_add(e.dur_ns).ok_or_else(|| Error::invalid("XProf timestamp overflow"))?;
            min_ns = min_ns.min(e.start_ns);
            max_ns = max_ns.max(end);
        }
        let total_ns =
            max_ns.checked_sub(min_ns).ok_or_else(|| Error::invalid("XProf timestamp span overflows i64"))?;
        evs.sort_by(|a, b| a.track.cmp(&b.track).then(a.start_ns.cmp(&b.start_ns)).then(b.dur_ns.cmp(&a.dur_ns)));

        let mut spans = Vec::with_capacity(1 + evs.len());
        spans.push(Span {
            name: "step".into(),
            category: Category::Ckpt,
            start_ns: 0,
            dur_ns: total_ns.max(1),
            parent: None,
            track: "step".into(),
        });
        let mut stack: Vec<(i64, u32)> = vec![];
        let mut prev_track: Option<String> = None;
        for e in evs {
            if prev_track.as_deref() != Some(e.track.as_str()) {
                stack.clear();
                prev_track = Some(e.track.clone());
            }
            let end = e.start_ns.checked_add(e.dur_ns).ok_or_else(|| Error::invalid("XProf timestamp overflow"))?;
            while let Some(&(top_end, _)) = stack.last() {
                if top_end <= e.start_ns {
                    stack.pop();
                } else {
                    break;
                }
            }
            let parent = stack.last().map_or(0, |&(_, idx)| idx);
            let idx = spans.len() as u32;
            let cat = classify_category(&e.name, "xla", &e.track);
            spans.push(Span {
                name: e.name,
                category: cat,
                start_ns: e.start_ns.checked_sub(min_ns).ok_or_else(|| Error::invalid("XProf timestamp underflow"))?,
                dur_ns: e.dur_ns,
                parent: Some(parent),
                track: e.track,
            });
            stack.push((end, idx));
        }
        out.push(ParsedRank {
            embedded_rank,
            filename_rank: is_single_plane.then_some(hint.filename_rank).flatten(),
            rank_override: is_single_plane.then_some(hint.rank_override).flatten(),
            source: hint.source.clone(),
            trace: RankTrace {
                rank: 0,
                node: hint.node.clone().unwrap_or_default(),
                temp_c: hint.temp_c,
                clock_mhz: hint.clock_mhz,
                throttled: hint.throttled,
                spans,
            },
        });
    }

    if out.is_empty() {
        return Err(Error::invalid("XProf JSON contained no timed events"));
    }
    Ok(ParsedFile { format: ImportFormat::Xprof, step: inferred_step, ranks: out, dropped_events: dropped })
}

fn parse_xplane_event(
    eo: &serde_json::Map<String, Value>,
    base_ns: i64,
    meta_names: &HashMap<i64, String>,
) -> Option<(String, i64, i64)> {
    let name = eo
        .get("name")
        .and_then(Value::as_str)
        .map(str::to_owned)
        .or_else(|| {
            let id = json_i64(eo.get("metadataId").or_else(|| eo.get("metadata_id")))?;
            meta_names.get(&id).cloned()
        })
        .unwrap_or_default();
    if name.is_empty() {
        return None;
    }
    let start_ns = json_i64(eo.get("offsetPs").or_else(|| eo.get("offset_ps")))
        .and_then(|ps| base_ns.checked_add(ps / 1_000))
        .or_else(|| json_i64(eo.get("startNs").or_else(|| eo.get("start_ns"))))
        .or_else(|| json_us_to_ns(eo.get("ts")))
        .unwrap_or(base_ns);
    let dur_ns = json_i64(eo.get("durationPs").or_else(|| eo.get("duration_ps")))
        .map(|ps| ps / 1_000)
        .or_else(|| json_i64(eo.get("durationNs").or_else(|| eo.get("duration_ns"))))
        .or_else(|| json_us_to_ns(eo.get("dur")))
        .unwrap_or(0);
    (dur_ns > 0).then_some((name, start_ns, dur_ns))
}

fn parse_xplane_step_id(name: &str) -> Option<i64> {
    if let Some(s) = parse_profiler_step(name) {
        return Some(s);
    }
    let trimmed = name.trim();
    if let Ok(s) = trimmed.parse::<i64>()
        && s >= 0
    {
        return Some(s);
    }
    let lower = trimmed.to_ascii_lowercase();
    for prefix in ["step ", "step#", "step #", "step:", "trainstep "] {
        if let Some(rest) = lower.strip_prefix(prefix)
            && let Ok(s) = rest.trim().parse::<i64>()
            && s >= 0
        {
            return Some(s);
        }
    }
    None
}

fn extract_xplane_step_window(
    lines: &[&serde_json::Map<String, Value>],
    meta_names: &HashMap<i64, String>,
    step_override: Option<i64>,
) -> Result<Option<(Option<i64>, i64, i64)>> {
    let Some(steps_line) =
        lines.iter().find(|l| l.get("name").and_then(Value::as_str).is_some_and(|n| n.eq_ignore_ascii_case("steps")))
    else {
        return Ok(None);
    };
    let base_ns = json_i64(steps_line.get("timestampNs").or_else(|| steps_line.get("timestamp_ns"))).unwrap_or(0);
    let mut windows: Vec<(Option<i64>, i64, i64)> = vec![];
    for ev in steps_line.get("events").and_then(Value::as_array).into_iter().flatten() {
        let Some(eo) = ev.as_object() else { continue };
        let Some((name, start_ns, dur_ns)) = parse_xplane_event(eo, base_ns, meta_names) else { continue };
        let Some(end_ns) = start_ns.checked_add(dur_ns) else { continue };
        windows.push((parse_xplane_step_id(&name), start_ns, end_ns));
    }
    if windows.is_empty() {
        return Ok(None);
    }
    windows.sort_by_key(|&(_, ws, _)| ws);
    let numbered: Vec<(i64, i64, i64)> = windows.iter().filter_map(|&(s, ws, we)| Some((s?, ws, we))).collect();
    if let Some(wanted) = step_override {
        if !numbered.is_empty() {
            if let Some(&(s, ws, we)) = numbered.iter().rfind(|&&(s, _, _)| s == wanted) {
                return Ok(Some((Some(s), ws, we)));
            }
            let avail: Vec<String> =
                unique_steps(numbered.iter().map(|(s, _, _)| *s)).into_iter().map(|s| s.to_string()).collect();
            return Err(Error::Invalid(format!(
                "XProf Steps line has no step {wanted}; available steps: {}",
                avail.join(", ")
            )));
        }
        if windows.len() > 1 {
            return Err(Error::invalid("XProf capture contains multiple unnamed steps; cannot select one with --step"));
        }
        return Ok(Some(windows[0]));
    }
    // Default to the last profiled step window.
    Ok(windows.last().copied())
}

fn is_summary_xplane_name(name: &str) -> bool {
    matches!(
        name.to_ascii_lowercase().as_str(),
        "steps"
            | "xla modules"
            | "framework name scope"
            | "framework ops"
            | "launch stats"
            | "source info"
            | "source code"
            | "host threads"
            | "async xla ops"
    )
}

fn pick_traceviewer_tids(
    evs: &[Value],
    pid: &str,
    thread_names: &HashMap<(String, String), String>,
    step_tids: &HashSet<String>,
) -> HashSet<String> {
    // Collect TIDs that actually carry timed events on this device PID.
    let mut active_tids: BTreeSet<String> = BTreeSet::new();
    for ev in evs {
        let Some(o) = ev.as_object() else { continue };
        if json_id(o.get("pid")) == pid && matches!(o.get("ph").and_then(Value::as_str), Some("X" | "B")) {
            let tid = json_id(o.get("tid"));
            if !step_tids.contains(&tid) {
                active_tids.insert(tid);
            }
        }
    }
    let label_of =
        |tid: &str| -> &str { thread_names.get(&(pid.to_owned(), tid.to_owned())).map_or("", String::as_str) };
    for wanted in ["xla ops", "device ops", "gpu ops", "tpu ops"] {
        let matched: HashSet<String> =
            active_tids.iter().filter(|t| label_of(t).eq_ignore_ascii_case(wanted)).cloned().collect();
        if !matched.is_empty() {
            return matched;
        }
    }
    let streams: HashSet<String> = active_tids
        .iter()
        .filter(|t| {
            let l = label_of(t).to_ascii_lowercase();
            l.starts_with("stream ") || l.starts_with("stream#")
        })
        .cloned()
        .collect();
    if !streams.is_empty() {
        return streams;
    }
    let first_non_summary = active_tids.iter().find(|t| !is_summary_xplane_name(label_of(t)));
    first_non_summary.or_else(|| active_tids.iter().next()).cloned().into_iter().collect()
}

fn pick_xplane_lines<'a>(lines: &[&'a serde_json::Map<String, Value>]) -> Vec<&'a serde_json::Map<String, Value>> {
    for wanted in ["xla ops", "device ops", "gpu ops", "tpu ops"] {
        if let Some(l) =
            lines.iter().find(|l| l.get("name").and_then(Value::as_str).is_some_and(|n| n.eq_ignore_ascii_case(wanted)))
        {
            return vec![*l];
        }
    }
    // Separate GPU CUDA stream lines (`Stream #7 (Compute)`, `Stream #13 (Memcpy)`) are disjoint
    // execution tracks; keep all of them while ignoring overlapping `Framework Ops` / `Launch Stats`.
    let streams: Vec<_> = lines
        .iter()
        .copied()
        .filter(|l| {
            let n = l.get("name").and_then(Value::as_str).unwrap_or("").to_ascii_lowercase();
            n.starts_with("stream ") || n.starts_with("stream#")
        })
        .collect();
    if !streams.is_empty() {
        return streams;
    }
    let non_summary =
        lines.iter().copied().find(|l| !is_summary_xplane_name(l.get("name").and_then(Value::as_str).unwrap_or("")));
    non_summary.or_else(|| lines.first().copied()).into_iter().collect()
}

fn parse_jax_traceviewer(evs: &[Value], step_override: Option<i64>, hint: &RankHint) -> Result<ParsedFile> {
    // Identify `/device:GPU:N` and `/device:TPU:N` processes from `process_name` metadata.
    let mut device_pids: BTreeMap<String, i32> = BTreeMap::new();
    let mut thread_names: HashMap<(String, String), String> = HashMap::new();
    for ev in evs {
        let Some(obj) = ev.as_object() else { continue };
        if obj.get("ph").and_then(Value::as_str) != Some("M") {
            continue;
        }
        let pid = json_id(obj.get("pid"));
        let tid = json_id(obj.get("tid"));
        let name = obj.get("name").and_then(Value::as_str).unwrap_or("");
        let Some(label) = obj.get("args").and_then(|a| a.get("name")).and_then(Value::as_str) else { continue };
        if name == "process_name"
            && (label.contains("/device:GPU") || label.contains("/device:TPU"))
            && let Some(ord) = parse_device_ordinal(label)
        {
            device_pids.insert(pid, ord);
        } else if name == "thread_name" {
            thread_names.insert((pid, tid), label.to_owned());
        }
    }

    if device_pids.is_empty() {
        let (step, rank, dropped) = build_kineto_rank(
            evs,
            step_override,
            None,
            hint.node.as_deref().unwrap_or(""),
            hint.temp_c,
            hint.clock_mhz,
            hint.throttled,
        )?;
        return Ok(ParsedFile {
            format: ImportFormat::Xprof,
            step,
            ranks: vec![ParsedRank {
                embedded_rank: None,
                filename_rank: hint.filename_rank,
                rank_override: hint.rank_override,
                source: hint.source.clone(),
                trace: rank,
            }],
            dropped_events: dropped,
        });
    }

    let is_single_device = device_pids.len() == 1;
    if !is_single_device && hint.rank_override.is_some() {
        return Err(Error::invalid("--rank cannot override a multi-device JAX TraceViewer file"));
    }

    // Group events per device PID (even for a single device!); within each device PID, pick the
    // `XLA Ops` thread if present so `Steps` / `XLA Modules` / host threads never double-count.
    let mut out = Vec::with_capacity(device_pids.len());
    let mut dropped = 0usize;
    let mut step = None;
    for (pid, ord) in device_pids {
        // Extract step windows from any `Steps` thread on this device BEFORE filtering to `XLA Ops`
        // so multi-step JAX TraceViewer captures slice to one step instead of summing all steps.
        let step_tids: HashSet<String> = thread_names
            .iter()
            .filter(|((p, _), label)| p == &pid && label.eq_ignore_ascii_case("Steps"))
            .map(|((_, t), _)| t.clone())
            .collect();
        let step_window = extract_traceviewer_step_window(evs, &pid, &step_tids, step_override)?;
        if let Some((Some(s), _, _)) = step_window {
            step = step.or(Some(s));
        }

        let allowed_tids = pick_traceviewer_tids(evs, &pid, &thread_names, &step_tids);
        let filtered: Vec<Value> = evs
            .iter()
            .filter(|e| {
                let Some(o) = e.as_object() else { return false };
                if json_id(o.get("pid")) != pid {
                    return false;
                }
                if o.get("ph").and_then(Value::as_str) == Some("M") {
                    return true;
                }
                let tid = json_id(o.get("tid"));
                if step_tids.contains(&tid) || !allowed_tids.contains(&tid) {
                    return false;
                }
                if let Some((_, ws, we)) = step_window
                    && let (Some(ts), Some(dur)) = (json_us_to_ns(o.get("ts")), json_us_to_ns(o.get("dur")))
                {
                    let end = ts.saturating_add(dur);
                    if end <= ws || ts >= we {
                        return false;
                    }
                }
                true
            })
            .cloned()
            .collect();
        if !filtered.iter().any(|e| matches!(e.get("ph").and_then(Value::as_str), Some("X" | "B"))) {
            continue;
        }
        let (st, rank, d) = build_kineto_rank(
            &filtered,
            if step_window.is_some() { None } else { step_override },
            None,
            hint.node.as_deref().unwrap_or(""),
            hint.temp_c,
            hint.clock_mhz,
            hint.throttled,
        )?;
        step = step.or(st);
        dropped += d;
        out.push(ParsedRank {
            embedded_rank: Some(ord),
            filename_rank: is_single_device.then_some(hint.filename_rank).flatten(),
            rank_override: is_single_device.then_some(hint.rank_override).flatten(),
            source: hint.source.clone(),
            trace: rank,
        });
    }

    if out.is_empty() {
        return Err(Error::invalid("JAX TraceViewer JSON contained no timed device events"));
    }
    Ok(ParsedFile { format: ImportFormat::Xprof, step, ranks: out, dropped_events: dropped })
}

fn extract_traceviewer_step_window(
    evs: &[Value],
    pid: &str,
    step_tids: &HashSet<String>,
    step_override: Option<i64>,
) -> Result<Option<(Option<i64>, i64, i64)>> {
    if step_tids.is_empty() {
        return Ok(None);
    }
    let mut windows: Vec<(Option<i64>, i64, i64)> = vec![];
    for ev in evs {
        let Some(o) = ev.as_object() else { continue };
        if json_id(o.get("pid")) != pid || !step_tids.contains(&json_id(o.get("tid"))) {
            continue;
        }
        if o.get("ph").and_then(Value::as_str) != Some("X") {
            continue;
        }
        let name = o.get("name").and_then(Value::as_str).unwrap_or("");
        let (Some(ts), Some(dur)) = (json_us_to_ns(o.get("ts")), json_us_to_ns(o.get("dur"))) else { continue };
        if dur <= 0 {
            continue;
        }
        let Some(end) = ts.checked_add(dur) else { continue };
        windows.push((parse_xplane_step_id(name), ts, end));
    }
    if windows.is_empty() {
        return Ok(None);
    }
    windows.sort_by_key(|&(_, ws, _)| ws);
    let numbered: Vec<(i64, i64, i64)> = windows.iter().filter_map(|&(s, ws, we)| Some((s?, ws, we))).collect();
    if let Some(wanted) = step_override {
        if !numbered.is_empty() {
            if let Some(&(s, ws, we)) = numbered.iter().rfind(|&&(s, _, _)| s == wanted) {
                return Ok(Some((Some(s), ws, we)));
            }
            let avail: Vec<String> =
                unique_steps(numbered.iter().map(|(s, _, _)| *s)).into_iter().map(|s| s.to_string()).collect();
            return Err(Error::Invalid(format!(
                "JAX TraceViewer Steps thread has no step {wanted}; available steps: {}",
                avail.join(", ")
            )));
        }
        if windows.len() > 1 {
            return Err(Error::invalid(
                "JAX TraceViewer capture contains multiple unnamed steps; cannot select one with --step",
            ));
        }
        return Ok(Some(windows[0]));
    }
    Ok(windows.last().copied())
}

/// Extracts device ordinal from XPlane names such as `/device:TPU:3` or `/device:GPU:0`.
fn parse_device_ordinal(plane_name: &str) -> Option<i32> {
    let tail = plane_name.rsplit(':').next()?;
    tail.trim().parse::<i32>().ok().filter(|r| *r >= 0)
}

/// Deduplicates step numbers for concise error messages.
pub fn unique_steps(steps: impl IntoIterator<Item = i64>) -> Vec<i64> {
    steps.into_iter().collect::<BTreeSet<_>>().into_iter().collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::trace::{Pick, Profile, perfetto};
    use serde_json::json;

    #[test]
    fn kineto_correlates_without_double_counting_and_drops_gpu_user_annotation() {
        let trace = json!({
            "distributedInfo": { "rank": 7, "world_size": 64 },
            "otherData": { "node": "node-01", "temp_c": 83.0, "clock_mhz": 1620.0, "throttled": true },
            "traceEvents": [
                { "ph": "M", "name": "thread_name", "pid": 100, "tid": 1, "args": { "name": "python" } },
                { "ph": "M", "name": "thread_name", "pid": 0, "tid": 7, "args": { "name": "stream 7 (compute)" } },
                { "ph": "M", "name": "thread_name", "pid": 0, "tid": 13, "args": { "name": "stream 13 (nccl)" } },
                { "ph": "X", "name": "ProfilerStep#42", "cat": "user_annotation", "pid": 100, "tid": 1, "ts": 1000.0, "dur": 50000.0 },
                { "ph": "X", "name": "ProfilerStep#42", "cat": "gpu_user_annotation", "pid": 0, "tid": 7, "ts": 2000.0, "dur": 48000.0 },
                { "ph": "X", "name": "layer_0", "cat": "user_annotation", "pid": 100, "tid": 1, "ts": 1100.0, "dur": 20000.0 },
                { "ph": "X", "name": "aten::mm", "cat": "cpu_op", "pid": 100, "tid": 1, "ts": 1200.0, "dur": 100.0, "args": { "External id": 10 } },
                { "ph": "X", "name": "cudaLaunchKernel", "cat": "cuda_runtime", "pid": 100, "tid": 1, "ts": 1210.0, "dur": 50.0, "args": { "correlation": 901, "External id": 10 } },
                { "ph": "X", "name": "moe_dispatch", "cat": "user_annotation", "pid": 100, "tid": 1, "ts": 1500.0, "dur": 300.0 },
                { "ph": "X", "name": "cudaLaunchKernel", "cat": "cuda_runtime", "pid": 100, "tid": 1, "ts": 1550.0, "dur": 40.0, "args": { "correlation": 902 } },
                { "ph": "X", "name": "cutlass_gemm_bf16", "cat": "kernel", "pid": 0, "tid": 7, "ts": 2000.0, "dur": 12000.0, "args": { "correlation": 901 } },
                { "ph": "X", "name": "ncclKernel_AllToAll", "cat": "kernel", "pid": 0, "tid": 13, "ts": 15000.0, "dur": 30000.0, "args": { "correlation": 902 } },
                { "ph": "X", "name": "Memcpy HtoD (Pinned -> Device)", "cat": "gpu_memcpy", "pid": 0, "tid": 7, "ts": 46000.0, "dur": 4000.0 }
            ]
        });
        let bytes = serde_json::to_vec(&trace).unwrap();
        assert_eq!(detect_format(&bytes).unwrap(), ImportFormat::Kineto);

        // Filename rank (12 from hostname `gpu12`) must lose to embedded `distributedInfo.rank = 7`.
        let hint = RankHint { filename_rank: Some(12), ..RankHint::default() };
        let up = import_traces(&[(&bytes, hint)], ImportFormat::Auto, None).unwrap();
        assert_eq!(up.step, 42);
        assert_eq!(up.ranks.len(), 1);
        let r = &up.ranks[0];
        assert_eq!((r.rank, r.node.as_str(), r.throttled, r.temp_c), (7, "node-01", true, Some(83.0)));

        // Exact GPU time attribution — zero CPU or gpu_user_annotation double-counting.
        let profile = Profile::fold(up.step, &up.ranks).unwrap();
        let sum = profile.summary();
        assert!((sum.ranks[0].compute_ms - 12.0).abs() < 1e-6, "got {}", sum.ranks[0].compute_ms);
        assert!((sum.ranks[0].nccl_comm_ms - 30.0).abs() < 1e-6);
        assert!((sum.ranks[0].h2d_ms - 4.0).abs() < 1e-6);
        assert!((sum.ranks[0].ckpt_idle_ms - 0.0).abs() < 1e-6);

        let flame = profile.flame(Pick::Rank(7), Pick::Rank(7)).unwrap();
        let nccl = flame.nodes.iter().find(|n| n.name == "ncclKernel_AllToAll").unwrap();
        let parent = &flame.nodes[nccl.parent_id.unwrap() as usize];
        assert_eq!(parent.name, "moe_dispatch");

        let pf: Value = serde_json::from_slice(&perfetto("hero", up.step, r)).unwrap();
        assert!(pf["traceEvents"].as_array().unwrap().len() >= r.spans.len());
    }

    #[test]
    fn multi_step_kineto_slices_selected_step_and_diffs_cleanly() {
        let trace = json!({
            "traceEvents": [
                { "ph": "X", "name": "ProfilerStep#10", "cat": "user_annotation", "pid": 1, "tid": 1, "ts": 0, "dur": 20000 },
                { "ph": "X", "name": "forward", "cat": "user_annotation", "pid": 1, "tid": 1, "ts": 100, "dur": 1000 },
                { "ph": "X", "name": "cudaLaunchKernel", "cat": "cuda_runtime", "pid": 1, "tid": 1, "ts": 200, "dur": 50, "args": { "correlation": 1 } },
                { "ph": "X", "name": "gemm", "cat": "kernel", "pid": 0, "tid": 7, "ts": 500, "dur": 10000, "args": { "correlation": 1 } },
                { "ph": "X", "name": "ProfilerStep#11", "cat": "user_annotation", "pid": 1, "tid": 1, "ts": 25000, "dur": 40000 },
                { "ph": "X", "name": "forward", "cat": "user_annotation", "pid": 1, "tid": 1, "ts": 25100, "dur": 1000 },
                { "ph": "X", "name": "cudaLaunchKernel", "cat": "cuda_runtime", "pid": 1, "tid": 1, "ts": 25200, "dur": 50, "args": { "correlation": 2 } },
                { "ph": "X", "name": "gemm", "cat": "kernel", "pid": 0, "tid": 7, "ts": 26000, "dur": 25000, "args": { "correlation": 2 } }
            ]
        });
        let bytes = serde_json::to_vec(&trace).unwrap();
        let up10 = import_traces(&[(&bytes, RankHint::default())], ImportFormat::Kineto, Some(10)).unwrap();
        let up11 = import_traces(&[(&bytes, RankHint::default())], ImportFormat::Kineto, Some(11)).unwrap();
        assert_eq!((up10.step, up11.step), (10, 11));
        let p10 = Profile::fold(10, &up10.ranks).unwrap();
        let p11 = Profile::fold(11, &up11.ranks).unwrap();
        assert!((p10.summary().ranks[0].compute_ms - 10.0).abs() < 1e-6);
        assert!((p11.summary().ranks[0].compute_ms - 25.0).abs() < 1e-6);

        let diff = p11.flame_against(Pick::Rank(0), &p10, Pick::Rank(0), None).unwrap();
        assert!((diff.delta_ms - 15.0).abs() < 1e-6);
        assert_eq!(diff.top[0].name, "gemm");

        // Requesting an absent step must fail cleanly.
        assert!(import_traces(&[(&bytes, RankHint::default())], ImportFormat::Kineto, Some(99)).is_err());
    }

    #[test]
    fn duplicate_ranks_and_rank_order_are_handled_safely() {
        let mk = |r: i32| {
            serde_json::to_vec(&json!({
                "distributedInfo": { "rank": r },
                "traceEvents": [
                    { "ph": "X", "name": "gemm", "cat": "kernel", "pid": 0, "tid": 7, "ts": 0, "dur": 5000 }
                ]
            }))
            .unwrap()
        };
        let r1 = mk(1);
        let r0 = mk(0);
        // Passing rank 1 first then rank 0 must preserve rank 0 (not renumber it to 1!).
        let up =
            import_traces(&[(&r1, RankHint::default()), (&r0, RankHint::default())], ImportFormat::Kineto, Some(1))
                .unwrap();
        assert_eq!(up.ranks.iter().map(|r| r.rank).collect::<Vec<_>>(), [0, 1]);

        // Duplicate rank must be rejected.
        let err =
            import_traces(&[(&r1, RankHint::default()), (&r1, RankHint::default())], ImportFormat::Kineto, Some(1))
                .unwrap_err()
                .to_string();
        assert!(err.contains("duplicate rank 1"), "{err}");
    }

    #[test]
    fn traceml_and_nsys_import_and_reject_invalid_steps_or_overlap() {
        let tml = json!({
            "steps": [
                { "step": 100, "ranks": [{ "rank": 0, "phases": { "forward": 10.0 } }] },
                { "step": 120, "ranks": [
                    { "rank": 0, "phases": { "dataloader": 5.0, "forward": 40.0, "nccl_allreduce": 10.0, "backward": 80.0 } },
                    { "rank": 1, "phases": { "dataloader": 5.0, "forward": 40.0, "nccl_allreduce": 45.0, "backward": 80.0 } }
                ]}
            ]
        });
        let bytes = serde_json::to_vec(&tml).unwrap();
        assert_eq!(detect_format(&bytes).unwrap(), ImportFormat::TraceMl);
        let hint = RankHint { node: Some("n-cli".into()), ..RankHint::default() };
        let up = import_traces(&[(&bytes, hint)], ImportFormat::Auto, Some(120)).unwrap();
        assert_eq!(up.ranks[0].node, "n-cli");
        let p = Profile::fold(up.step, &up.ranks).unwrap();
        assert_eq!(p.summary().straggler_rank, 1);
        let f = p.flame(Pick::Slowest, Pick::Median).unwrap();
        assert_eq!(f.top[0].name, "nccl_allreduce");
        assert!((f.top[0].delta_ms - 35.0).abs() < 0.01);

        // Requesting an absent step must fail instead of silently relabeling step 120 as 999.
        assert!(import_traces(&[(&bytes, RankHint::default())], ImportFormat::TraceMl, Some(999)).is_err());

        // Wrapped nsys JSON with overlapping `osrt_sum` must ignore `osrt_sum` and accept `Operation`.
        let nsys = json!({
            "cuda_gpu_kern_sum": [
                { "Name": "ampere_bf16_s16816gemm_bf16", "Total Time (ns)": 18_000_000, "Instances": 4 },
                { "Name": "ncclDevKernel_AllReduce_Sum_bf16", "Total Time (ns)": 9_000_000, "Instances": 2 }
            ],
            "cuda_gpu_mem_time_sum": [
                { "Operation": "[CUDA memcpy HtoD]", "Total Time (ns)": 3_000_000, "Instances": 1 }
            ],
            "osrt_sum": [
                { "Name": "poll", "Total Time (ns)": 99_000_000, "Instances": 1 }
            ]
        });
        let nbytes = serde_json::to_vec(&nsys).unwrap();
        assert_eq!(detect_format(&nbytes).unwrap(), ImportFormat::Nsys);
        let up = import_traces(
            &[(&nbytes, RankHint { rank_override: Some(2), ..RankHint::default() })],
            ImportFormat::Auto,
            Some(99),
        )
        .unwrap();
        let p = Profile::fold(up.step, &up.ranks).unwrap();
        let s = p.summary();
        assert_eq!(s.ranks[0].facts.rank, 2);
        assert!((s.ranks[0].compute_ms - 18.0).abs() < 0.01);
        assert!((s.ranks[0].nccl_comm_ms - 9.0).abs() < 0.01);
        assert!((s.ranks[0].h2d_ms - 3.0).abs() < 0.01);
    }

    #[test]
    fn xprof_xplane_ignores_overlapping_lines_and_jax_traceviewer_splits_devices() {
        let xplane = json!({
            "step": 250,
            "planes": [
                {
                    "id": 0,
                    "name": "/device:TPU:0",
                    "eventMetadata": {
                        "1": { "name": "jit_train_step" },
                        "2": { "name": "fusion.dot_bf16" },
                        "3": { "name": "all-reduce.12" },
                        "4": { "name": "host-to-device.copy" },
                        "5": { "name": "broadcast.5" },
                        "6": { "name": "command_buffer" }
                    },
                    "lines": [
                        {
                            "name": "Steps",
                            "timestampNs": 1_000_000,
                            "events": [{ "metadataId": 1, "offsetPs": 0, "durationPs": 45_000_000_000i64 }]
                        },
                        {
                            "name": "XLA Modules",
                            "timestampNs": 1_000_000,
                            "events": [{ "metadataId": 1, "offsetPs": 0, "durationPs": 45_000_000_000i64 }]
                        },
                        {
                            "name": "XLA Ops",
                            "timestampNs": 1_000_000,
                            "events": [
                                { "metadataId": 2, "offsetPs": 0, "durationPs": 15_000_000_000i64 },
                                { "metadataId": 5, "offsetPs": 15_000_000_000i64, "durationPs": 3_000_000_000i64 },
                                { "metadataId": 6, "offsetPs": 18_000_000_000i64, "durationPs": 2_000_000_000i64 },
                                { "metadataId": 3, "offsetPs": 20_000_000_000i64, "durationPs": 15_000_000_000i64 },
                                { "metadataId": 4, "offsetPs": 35_000_000_000i64, "durationPs": 5_000_000_000i64 }
                            ]
                        }
                    ]
                },
                {
                    "id": 1,
                    "name": "/device:TPU:1",
                    "eventMetadata": {
                        "2": { "name": "fusion.dot_bf16" },
                        "3": { "name": "all-reduce.12" }
                    },
                    "lines": [{
                        "name": "XLA Ops",
                        "timestampNs": 1_000_000,
                        "events": [
                            { "metadataId": 2, "offsetPs": 0, "durationPs": 20_000_000_000i64 },
                            { "metadataId": 3, "offsetPs": 20_000_000_000i64, "durationPs": 50_000_000_000i64 }
                        ]
                    }]
                }
            ]
        });
        let bytes = serde_json::to_vec(&xplane).unwrap();
        assert_eq!(detect_format(&bytes).unwrap(), ImportFormat::Xprof);
        let up = import_traces(&[(&bytes, RankHint::default())], ImportFormat::Auto, None).unwrap();
        assert_eq!((up.step, up.ranks.len()), (250, 2));
        let p = Profile::fold(up.step, &up.ranks).unwrap();
        let s = p.summary();
        assert_eq!(s.straggler_rank, 1);
        // `broadcast.5` (3ms) + `command_buffer` (2ms) + `fusion.dot_bf16` (15ms) = 20ms Compute (not Comm!).
        assert!((s.ranks[0].compute_ms - 20.0).abs() < 0.01);
        assert!((s.ranks[0].nccl_comm_ms - 15.0).abs() < 0.01);
        assert!((s.ranks[0].h2d_ms - 5.0).abs() < 0.01);

        // Multi-device JAX TraceViewer JSON splits devices by `/device:GPU:N` PID.
        let jax_tv = json!({
            "traceEvents": [
                { "ph": "M", "name": "process_name", "pid": 1, "args": { "name": "/device:GPU:0" } },
                { "ph": "M", "name": "thread_name", "pid": 1, "tid": 1, "args": { "name": "XLA Ops" } },
                { "ph": "M", "name": "thread_name", "pid": 1, "tid": 2, "args": { "name": "XLA Modules" } },
                { "ph": "M", "name": "process_name", "pid": 2, "args": { "name": "/device:GPU:1" } },
                { "ph": "M", "name": "thread_name", "pid": 2, "tid": 1, "args": { "name": "XLA Ops" } },
                { "ph": "X", "name": "fusion.0", "pid": 1, "tid": 1, "ts": 0, "dur": 10000 },
                { "ph": "X", "name": "module_wrapper", "pid": 1, "tid": 2, "ts": 0, "dur": 10000 },
                { "ph": "X", "name": "fusion.0", "pid": 2, "tid": 1, "ts": 0, "dur": 10000 },
                { "ph": "X", "name": "all-to-all.1", "pid": 2, "tid": 1, "ts": 10000, "dur": 25000 }
            ]
        });
        let jbytes = serde_json::to_vec(&jax_tv).unwrap();
        assert_eq!(detect_format(&jbytes).unwrap(), ImportFormat::Xprof);
        let up_tv = import_traces(&[(&jbytes, RankHint::default())], ImportFormat::Auto, Some(77)).unwrap();
        assert_eq!(up_tv.ranks.len(), 2);
        let p_tv = Profile::fold(77, &up_tv.ranks).unwrap();
        assert_eq!(p_tv.summary().straggler_rank, 1);
        assert!((p_tv.summary().ranks[0].compute_ms - 10.0).abs() < 0.01);
        assert!((p_tv.summary().ranks[1].nccl_comm_ms - 25.0).abs() < 0.01);
    }

    #[test]
    fn exact_epoch_microseconds_and_filename_inference() {
        // 1.7e15 us = 1.7e18 ns, where f64 spacing would lose ~256 ns precision.
        let a = json_us_to_ns(Some(&json!(1_700_000_000_000_001i64))).unwrap();
        let b = json_us_to_ns(Some(&json!(1_700_000_000_000_002i64))).unwrap();
        assert_eq!(b - a, 1_000);
        assert_eq!(parse_decimal_us_to_ns("1700000000000001.125"), Some(1_700_000_000_000_001_125));

        assert_eq!(infer_rank_from_name("/tmp/traces/rank_07.json.gz"), Some(7));
        assert_eq!(infer_rank_from_name("hero-step100-gpu03.perfetto.json"), Some(3));
        assert_eq!(infer_rank_from_name("worker-12.json"), Some(12));
        assert_eq!(infer_rank_from_name("mygpu12-trace.json"), None);
        assert_eq!(infer_rank_from_name("profile.json"), None);
    }

    #[test]
    fn regression_single_device_jax_lagging_kineto_traceml_xplane_and_nsys() {
        // 1) Single-device JAX TraceViewer must filter to `XLA Ops` and drop host/`XLA Modules`/`Steps`.
        let jax_single = json!({
            "traceEvents": [
                { "ph": "M", "name": "process_name", "pid": 1, "args": { "name": "/device:GPU:0" } },
                { "ph": "M", "name": "thread_name", "pid": 1, "tid": 1, "args": { "name": "XLA Ops" } },
                { "ph": "M", "name": "thread_name", "pid": 1, "tid": 2, "args": { "name": "XLA Modules" } },
                { "ph": "M", "name": "thread_name", "pid": 1, "tid": 3, "args": { "name": "Steps" } },
                { "ph": "M", "name": "process_name", "pid": 99, "args": { "name": "/host:CPU" } },
                { "ph": "X", "name": "fusion.0", "pid": 1, "tid": 1, "ts": 0, "dur": 10000 },
                { "ph": "X", "name": "module_wrapper", "pid": 1, "tid": 2, "ts": 0, "dur": 10000 },
                { "ph": "X", "name": "step_0", "pid": 1, "tid": 3, "ts": 0, "dur": 10000 },
                { "ph": "X", "name": "python_host_loop", "pid": 99, "tid": 1, "ts": 0, "dur": 10000 }
            ]
        });
        let b = serde_json::to_vec(&jax_single).unwrap();
        // `step_0` is on the `Steps` thread; requesting absent step 1 must error, while step 0 slices cleanly.
        assert!(import_traces(&[(&b, RankHint::default())], ImportFormat::Auto, Some(1)).is_err());
        let up = import_traces(&[(&b, RankHint::default())], ImportFormat::Auto, Some(0)).unwrap();
        let p = Profile::fold(up.step, &up.ranks).unwrap();
        assert!((p.summary().ranks[0].compute_ms - 10.0).abs() < 1e-6, "got {}", p.summary().ranks[0].compute_ms);

        // Multi-step JAX TraceViewer slices on the `Steps` thread instead of summing both steps.
        let jax_two_steps = serde_json::to_vec(&json!({
            "traceEvents": [
                { "ph": "M", "name": "process_name", "pid": 1, "args": { "name": "/device:GPU:0" } },
                { "ph": "M", "name": "thread_name", "pid": 1, "tid": 1, "args": { "name": "XLA Ops" } },
                { "ph": "M", "name": "thread_name", "pid": 1, "tid": 3, "args": { "name": "Steps" } },
                { "ph": "X", "name": "step_10", "pid": 1, "tid": 3, "ts": 0, "dur": 15000 },
                { "ph": "X", "name": "fusion.s10", "pid": 1, "tid": 1, "ts": 1000, "dur": 5000 },
                { "ph": "X", "name": "step_11", "pid": 1, "tid": 3, "ts": 20000, "dur": 25000 },
                { "ph": "X", "name": "fusion.s11", "pid": 1, "tid": 1, "ts": 21000, "dur": 12000 }
            ]
        }))
        .unwrap();
        let j10 = import_traces(&[(&jax_two_steps, RankHint::default())], ImportFormat::Xprof, Some(10)).unwrap();
        let j11 = import_traces(&[(&jax_two_steps, RankHint::default())], ImportFormat::Xprof, Some(11)).unwrap();
        assert!((Profile::fold(10, &j10.ranks).unwrap().summary().ranks[0].compute_ms - 5.0).abs() < 1e-6);
        assert!((Profile::fold(11, &j11.ranks).unwrap().summary().ranks[0].compute_ms - 12.0).abs() < 1e-6);

        // Multi-step JAX TraceViewer without `XLA Ops` prefers `Stream #` and excludes `Steps` / `Framework Ops`.
        let jax_stream_only = serde_json::to_vec(&json!({
            "traceEvents": [
                { "ph": "M", "name": "process_name", "pid": 1, "args": { "name": "/device:GPU:0" } },
                { "ph": "M", "name": "thread_name", "pid": 1, "tid": 1, "args": { "name": "Stream #7 (Compute)" } },
                { "ph": "M", "name": "thread_name", "pid": 1, "tid": 2, "args": { "name": "Framework Ops" } },
                { "ph": "M", "name": "thread_name", "pid": 1, "tid": 3, "args": { "name": "Steps" } },
                { "ph": "X", "name": "step_10", "pid": 1, "tid": 3, "ts": 0, "dur": 15000 },
                { "ph": "X", "name": "MatMul", "pid": 1, "tid": 2, "ts": 1000, "dur": 7000 },
                { "ph": "X", "name": "gemm", "pid": 1, "tid": 1, "ts": 1000, "dur": 7000 }
            ]
        }))
        .unwrap();
        let js = import_traces(&[(&jax_stream_only, RankHint::default())], ImportFormat::Xprof, Some(10)).unwrap();
        assert!((Profile::fold(10, &js.ranks).unwrap().summary().ranks[0].compute_ms - 7.0).abs() < 1e-6);

        // 2) Kineto kernel launched in step 10 still running into step 11 AND orphan flow-end (`f` without `s`)
        // from step 10 must NOT be counted in step 11.
        let lagging = json!({
            "traceEvents": [
                { "ph": "X", "name": "ProfilerStep#10", "cat": "user_annotation", "pid": 1, "tid": 1, "ts": 0, "dur": 20000 },
                { "ph": "X", "name": "cudaLaunchKernel", "cat": "cuda_runtime", "pid": 1, "tid": 1, "ts": 1000, "dur": 50, "args": { "correlation": 101 } },
                { "ph": "X", "name": "gemm_prev", "cat": "kernel", "pid": 0, "tid": 7, "ts": 15000, "dur": 10500, "args": { "correlation": 101 } },
                { "ph": "f", "name": "ac2g", "cat": "ac2g", "id": 555, "pid": 0, "tid": 7, "ts": 2000 },
                { "ph": "X", "name": "orphan_prev", "cat": "kernel", "pid": 0, "tid": 7, "ts": 2000, "dur": 4000 },
                { "ph": "X", "name": "ProfilerStep#11", "cat": "user_annotation", "pid": 1, "tid": 1, "ts": 25000, "dur": 40000 },
                { "ph": "X", "name": "cudaLaunchKernel", "cat": "cuda_runtime", "pid": 1, "tid": 1, "ts": 25200, "dur": 50, "args": { "correlation": 102 } },
                { "ph": "X", "name": "gemm_curr", "cat": "kernel", "pid": 0, "tid": 7, "ts": 26000, "dur": 25000, "args": { "correlation": 102 } }
            ]
        });
        let lb = serde_json::to_vec(&lagging).unwrap();
        let u10 = import_traces(&[(&lb, RankHint::default())], ImportFormat::Kineto, Some(10)).unwrap();
        let u11 = import_traces(&[(&lb, RankHint::default())], ImportFormat::Kineto, Some(11)).unwrap();
        assert!((Profile::fold(10, &u10.ranks).unwrap().summary().ranks[0].compute_ms - 14.5).abs() < 1e-6);
        assert!((Profile::fold(11, &u11.ranks).unwrap().summary().ranks[0].compute_ms - 25.0).abs() < 1e-6);

        // 3) Kineto without ProfilerStep windows rejects mismatched `--step` vs `otherData.step`.
        let k_other = serde_json::to_vec(&json!({
            "otherData": { "step": 100 },
            "traceEvents": [{ "ph": "X", "name": "gemm", "cat": "kernel", "pid": 0, "tid": 7, "ts": 0, "dur": 5000 }]
        }))
        .unwrap();
        assert!(import_traces(&[(&k_other, RankHint::default())], ImportFormat::Kineto, Some(500)).is_err());

        // 4 & 5 & 13) TraceML outer unit/rank inheritance, multi-rank flat array, non-phase filtering, deep subphases.
        let tml_outer = serde_json::to_vec(&json!({
            "unit": "us",
            "rank": 3,
            "steps": [{
                "step": 7,
                "iteration": 7,
                "version": 2,
                "tokens_per_s": 1200.0,
                "step_time_ms": 999.0,
                "total_ms": 999.0,
                "forward": {
                    "subphases": {
                        "attn": { "subphases": { "flash": 6000.0 } }
                    }
                },
                "backward": 4000.0
            }]
        }))
        .unwrap();
        let u_outer = import_traces(&[(&tml_outer, RankHint::default())], ImportFormat::Auto, None).unwrap();
        assert_eq!((u_outer.step, u_outer.ranks[0].rank), (7, 3));
        let p_outer = Profile::fold(7, &u_outer.ranks).unwrap();
        assert!((p_outer.summary().ranks[0].compute_ms - 10.0).abs() < 1e-6);
        assert!(u_outer.ranks[0].spans.iter().any(|s| s.name == "flash"));
        assert!(!u_outer.ranks[0].spans.iter().any(|s| s.name == "tokens_per_s" || s.name == "iteration"));

        let tml_arr = serde_json::to_vec(&json!([
            { "step": 5, "rank": 0, "phases": { "forward": 10.0 } },
            { "step": 5, "rank": 1, "phases": { "forward": 25.0 } }
        ]))
        .unwrap();
        let u_arr = import_traces(&[(&tml_arr, RankHint::default())], ImportFormat::Auto, Some(5)).unwrap();
        assert_eq!(u_arr.ranks.len(), 2);

        // Unnumbered `{"steps": [...]}` must take the LAST step, NOT turn N steps into N ranks!
        let tml_unnumbered = serde_json::to_vec(&json!({
            "rank": 0,
            "steps": [
                { "phases": { "forward": { "total_ms": 10.0, "count": 99 } } },
                { "phases": { "forward": { "total_ms": 22.0, "count": 99 } } }
            ]
        }))
        .unwrap();
        let u_unn = import_traces(&[(&tml_unnumbered, RankHint::default())], ImportFormat::TraceMl, None).unwrap();
        assert_eq!(u_unn.ranks.len(), 1);
        assert!((Profile::fold(0, &u_unn.ranks).unwrap().summary().ranks[0].compute_ms - 22.0).abs() < 1e-6);
        assert!(!u_unn.ranks[0].spans.iter().any(|s| s.name == "count"));

        // 6 & 7) XPlane multi-stream GPU fallback keeps all `Stream #` tracks while ignoring
        // overlapping `Framework Ops` / `Launch Stats`, AND slices multi-step `Steps` cleanly.
        let xplane_multi = serde_json::to_vec(&json!({
            "planes": [{
                "id": 0,
                "name": "/device:GPU:0",
                "lines": [
                    {
                        "name": "Steps",
                        "events": [
                            { "name": "step 10", "startNs": 0, "durationNs": 10_000_000 },
                            { "name": "step 11", "startNs": 20_000_000, "durationNs": 10_000_000 }
                        ]
                    },
                    {
                        "name": "Framework Ops",
                        "events": [
                            { "name": "MatMul", "startNs": 21_000_000, "durationNs": 6_000_000 }
                        ]
                    },
                    {
                        "name": "Launch Stats",
                        "events": [
                            { "name": "launch", "startNs": 21_000_000, "durationNs": 6_000_000 }
                        ]
                    },
                    {
                        "name": "Stream #7 (Compute)",
                        "events": [
                            { "name": "gemm_s10", "startNs": 1_000_000, "durationNs": 4_000_000 },
                            { "name": "gemm_s11", "startNs": 21_000_000, "durationNs": 6_000_000 }
                        ]
                    },
                    {
                        "name": "Stream #13 (Memcpy)",
                        "events": [
                            { "name": "Memcpy HtoD", "startNs": 22_000_000, "durationNs": 2_000_000 }
                        ]
                    }
                ]
            }]
        }))
        .unwrap();
        let xp10 = import_traces(&[(&xplane_multi, RankHint::default())], ImportFormat::Xprof, Some(10)).unwrap();
        let xp11 = import_traces(&[(&xplane_multi, RankHint::default())], ImportFormat::Xprof, Some(11)).unwrap();
        let s10 = Profile::fold(10, &xp10.ranks).unwrap().summary();
        let s11 = Profile::fold(11, &xp11.ranks).unwrap().summary();
        assert!((s10.ranks[0].compute_ms - 4.0).abs() < 1e-6);
        assert!((s11.ranks[0].compute_ms - 6.0).abs() < 1e-6);
        assert!((s11.ranks[0].h2d_ms - 2.0).abs() < 1e-6);

        // 9) nsys rejects bare `osrt_sum` array and deduplicates `cuda_gpu_kern_sum` + `cuda_gpu_kern_gb_sum`.
        let osrt_bare = serde_json::to_vec(&json!([
            { "Name": "poll", "Total Time (ns)": 50_000_000, "Num Calls": 10 }
        ]))
        .unwrap();
        assert!(import_traces(&[(&osrt_bare, RankHint::default())], ImportFormat::Nsys, Some(1)).is_err());

        let dup_kern = serde_json::to_vec(&json!({
            "cuda_gpu_kern_sum": [{ "Name": "gemm", "Total Time (ns)": 10_000_000, "Instances": 2 }],
            "cuda_gpu_kern_gb_sum": [{ "Name": "gemm", "Total Time (ns)": 10_000_000, "Instances": 2 }],
            "cuda_gpu_mem_time_sum": [{ "Operation": "[CUDA memcpy HtoD]", "Total Time (ns)": 3_000_000, "Count": 2 }]
        }))
        .unwrap();
        let u_nsys = import_traces(&[(&dup_kern, RankHint::default())], ImportFormat::Nsys, Some(1)).unwrap();
        let s_nsys = Profile::fold(1, &u_nsys.ranks).unwrap().summary();
        assert!((s_nsys.ranks[0].compute_ms - 10.0).abs() < 1e-6);
        assert!((s_nsys.ranks[0].h2d_ms - 3.0).abs() < 1e-6);
    }

    #[test]
    fn review_edge_cases_rank_prefix_decimal_and_nsys_limits() {
        assert_eq!(infer_rank_from_name("rank_trace_rank_3.json"), Some(3));
        assert_eq!(infer_rank_from_name("gpu_profile_gpu_2.json.gz"), Some(2));

        assert_eq!(parse_decimal_us_to_ns(""), None);
        assert_eq!(parse_decimal_us_to_ns("-"), None);
        assert_eq!(parse_decimal_us_to_ns("."), None);
        assert_eq!(parse_decimal_us_to_ns("1.2349xyz"), None);
        assert_eq!(parse_decimal_us_to_ns("1.2349"), Some(1235));

        let rows: Vec<Value> = (0..10_050)
            .map(|i| json!({ "Name": format!("kern_{i}"), "Total Time (ns)": (i as i64 + 1) * 1_000, "Instances": 1 }))
            .collect();
        let bytes = serde_json::to_vec(&rows).unwrap();
        let pf = parse_trace_file(&bytes, ImportFormat::Nsys, Some(1), &RankHint::default()).unwrap();
        assert_eq!(pf.dropped_events, 51);
        let (up, dropped) = combine_parsed(vec![pf], Some(1)).unwrap();
        assert_eq!(dropped, 51);
        Profile::fold(up.step, &up.ranks).unwrap();

        let overflow_nsys = serde_json::to_vec(&json!([
            { "Name": "a", "Total Time (ns)": i64::MAX - 10, "Instances": 1 },
            { "Name": "b", "Total Time (ns)": 1_000, "Instances": 1 }
        ]))
        .unwrap();
        assert!(parse_trace_file(&overflow_nsys, ImportFormat::Nsys, Some(1), &RankHint::default()).is_err());
    }
}
