//! Importers turning real GPU profiler outputs into [`TraceUpload`] / [`RankTrace`].
//!
//! Supported formats:
//! - **Kineto / Chrome Trace Event JSON** (`torch.profiler`, Perfetto JSON) with
//!   `correlationId` / `ac2g` flow joins from CPU operators to CUDA kernels.
//! - **JAX / XLA XProf** (`xplane` JSON / JAX TraceViewer JSON) with HLO collective & TPU/GPU plane classification.
//! - **TraceML** step-phase timing JSON (`dataloader`, `forward`, `backward`, `optimizer`, `comm`, `ckpt`).
//! - **NVIDIA Nsight Systems (`nsys stats --format json`)** kernel / memory / NVTX summaries.

use crate::{
    Error, Result,
    trace::{Category, RankTrace, Span, TraceUpload},
};
use serde_json::Value;
use std::collections::{BTreeMap, HashMap};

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
#[derive(Clone, Debug, Default, PartialEq)]
pub struct RankHint {
    pub rank: Option<i32>,
    pub node: Option<String>,
    pub temp_c: Option<f32>,
    pub clock_mhz: Option<f32>,
    pub throttled: bool,
}

/// Maps a kernel, operator, category, or CUDA stream name to one of `trk`'s four categories.
pub fn classify_category(name: &str, cat: &str, track: &str) -> Category {
    let n = name.to_ascii_lowercase();
    let c = cat.to_ascii_lowercase();
    let t = track.to_ascii_lowercase();

    // Collectives / distributed communication first — NCCL/XLA collective kernels often also mention `kernel`.
    let is_comm = [
        "nccl",
        "rccl",
        "c10d",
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
        "broadcast",
        "sendrecv",
        "p2p",
        "collective",
        "comm",
    ]
    .iter()
    .any(|k| n.contains(k) || c.contains(k) || t.contains(k));
    if is_comm {
        return Category::Comm;
    }

    // Host-device copies and dataloader / prefetch / XLA infeed IO.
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
    ]
    .iter()
    .any(|k| n.contains(k) || c.contains(k))
        || c == "io"
        || n == "io";
    if is_io {
        return Category::Io;
    }

    // Checkpointing, barriers, explicit sync, idle and GC pauses.
    let is_ckpt =
        ["checkpoint", "ckpt", "safetensors", "dcp", "barrier", "synchronize", "idle", "wait", "stall", "gc_collect"]
            .iter()
            .any(|k| n.contains(k) || c.contains(k))
            || c == "ckpt";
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
        if let Some(pos) = lower.find(prefix) {
            let after = &lower[pos + prefix.len()..];
            let digits: String = after.chars().take_while(char::is_ascii_digit).collect();
            if !digits.is_empty()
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
        if obj.contains_key("traceEvents") {
            // JAX TraceViewer JSON carries `displayTimeUnit` + XLA/TPU metadata or `/device:TPU`/`/device:GPU`.
            if obj.get("xprof").is_some()
                || obj.get("traceEvents").and_then(Value::as_array).is_some_and(|evs| {
                    evs.iter().take(32).any(|e| {
                        let s = e
                            .get("args")
                            .and_then(|a| a.get("name"))
                            .and_then(Value::as_str)
                            .or_else(|| e.get("name").and_then(Value::as_str))
                            .unwrap_or("");
                        s.contains("/device:TPU") || s.contains("XLA Ops") || s.contains("XLA Modules")
                    })
                })
            {
                return Ok(ImportFormat::Xprof);
            }
            return Ok(ImportFormat::Kineto);
        }
        if obj.contains_key("phases")
            || obj.contains_key("steps")
            || obj.get("ranks").and_then(Value::as_array).is_some_and(|rs| {
                rs.first()
                    .and_then(Value::as_object)
                    .is_some_and(|r| r.contains_key("phases") || r.contains_key("step_ms"))
            })
        {
            return Ok(ImportFormat::TraceMl);
        }
        if obj.keys().any(|k| {
            let k = k.to_ascii_lowercase();
            k.contains("cuda_gpu_kern")
                || k.contains("cuda_gpu_mem")
                || k.contains("nvtx_sum")
                || k.contains("osrt_sum")
        }) || obj.get("data").and_then(Value::as_array).is_some_and(|a| looks_like_nsys_rows(a))
        {
            return Ok(ImportFormat::Nsys);
        }
    }
    if let Some(arr) = v.as_array() {
        if looks_like_nsys_rows(arr) {
            return Ok(ImportFormat::Nsys);
        }
        if arr.first().and_then(Value::as_object).is_some_and(|e| e.contains_key("ph") && e.contains_key("name")) {
            return Ok(ImportFormat::Kineto);
        }
        if arr
            .first()
            .and_then(Value::as_object)
            .is_some_and(|e| e.contains_key("phases") || e.contains_key("forward_ms") || e.contains_key("step"))
        {
            return Ok(ImportFormat::TraceMl);
        }
    }
    Err(Error::invalid("could not detect trace format; pass --format kineto, traceml or nsys"))
}

fn looks_like_nsys_rows(arr: &[Value]) -> bool {
    arr.first().and_then(Value::as_object).is_some_and(|row| {
        row.contains_key("Name")
            && (row.contains_key("Total Time (ns)")
                || row.contains_key("Total Time (us)")
                || row.contains_key("Total Time (ms)")
                || row.contains_key("Total Time (s)"))
    })
}

/// Imports one or more trace files into a single multi-rank [`TraceUpload`].
pub fn import_traces(
    inputs: &[(&[u8], RankHint)],
    format: ImportFormat,
    step_override: Option<i64>,
) -> Result<TraceUpload> {
    if inputs.is_empty() {
        return Err(Error::invalid("at least one trace file is required"));
    }
    let resolved = match format {
        ImportFormat::Auto => detect_format(inputs[0].0)?,
        f => f,
    };
    match resolved {
        ImportFormat::TraceMl => {
            if inputs.len() == 1 {
                return parse_traceml(inputs[0].0, step_override, &inputs[0].1);
            }
            let mut step = step_override;
            let mut ranks = Vec::with_capacity(inputs.len());
            for (idx, (bytes, hint)) in inputs.iter().enumerate() {
                let mut h = hint.clone();
                if h.rank.is_none() {
                    h.rank = Some(idx as i32);
                }
                let up = parse_traceml(bytes, step, &h)?;
                step = Some(step.unwrap_or(up.step));
                ranks.extend(up.ranks);
            }
            ranks.sort_by_key(|r| r.rank);
            Ok(TraceUpload { step: step.unwrap_or(0), ranks })
        }
        ImportFormat::Kineto => {
            let mut step = step_override;
            let mut ranks = Vec::with_capacity(inputs.len());
            for (idx, (bytes, hint)) in inputs.iter().enumerate() {
                let (inferred_step, mut rank) = parse_kineto_rank_with_step(bytes, hint)?;
                if hint.rank.is_none() && rank.rank == 0 && idx > 0 {
                    rank.rank = idx as i32;
                }
                if step.is_none() {
                    step = inferred_step;
                }
                ranks.push(rank);
            }
            ranks.sort_by_key(|r| r.rank);
            Ok(TraceUpload { step: step.unwrap_or(0), ranks })
        }
        ImportFormat::Xprof => {
            let mut step = step_override;
            let mut ranks = Vec::with_capacity(inputs.len());
            for (idx, (bytes, hint)) in inputs.iter().enumerate() {
                let mut h = hint.clone();
                if h.rank.is_none() && inputs.len() > 1 {
                    h.rank = Some(idx as i32);
                }
                let (inferred_step, parsed_ranks) = parse_xprof_with_step(bytes, &h)?;
                if step.is_none() {
                    step = inferred_step;
                }
                ranks.extend(parsed_ranks);
            }
            ranks.sort_by_key(|r| r.rank);
            Ok(TraceUpload { step: step.unwrap_or(0), ranks })
        }
        ImportFormat::Nsys => {
            let mut ranks = Vec::with_capacity(inputs.len());
            for (idx, (bytes, hint)) in inputs.iter().enumerate() {
                let mut h = hint.clone();
                if h.rank.is_none() {
                    h.rank = Some(idx as i32);
                }
                ranks.push(parse_nsys_rank(bytes, &h)?);
            }
            ranks.sort_by_key(|r| r.rank);
            Ok(TraceUpload { step: step_override.unwrap_or(0), ranks })
        }
        ImportFormat::Auto => unreachable!(),
    }
}

// --------------------------------------------------------------------------------------- Kineto / Chrome Trace

/// Parses a single-rank `torch.profiler` (`libkineto`) / Chrome Trace Event JSON file.
pub fn parse_kineto_rank(bytes: &[u8], hint: &RankHint) -> Result<RankTrace> {
    parse_kineto_rank_with_step(bytes, hint).map(|(_, r)| r)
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

fn us_to_ns(us: f64) -> Option<i64> {
    if !us.is_finite() {
        return None;
    }
    let ns = (us * 1_000.0).round();
    if ns < i64::MIN as f64 / 2.0 || ns > i64::MAX as f64 / 2.0 { None } else { Some(ns as i64) }
}

fn classify_event_kind(cat: &str, name: &str, track: &str) -> EventKind {
    let c = cat.to_ascii_lowercase();
    let n = name.to_ascii_lowercase();
    let t = track.to_ascii_lowercase();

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
        || c.contains("gpu_user_annotation")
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

fn parse_kineto_rank_with_step(bytes: &[u8], hint: &RankHint) -> Result<(Option<i64>, RankTrace)> {
    let root: Value = serde_json::from_slice(bytes).map_err(|e| Error::Invalid(format!("kineto JSON: {e}")))?;

    let mut inferred_rank = hint.rank;
    let mut inferred_node = hint.node.clone().unwrap_or_default();
    let mut temp_c = hint.temp_c;
    let mut clock_mhz = hint.clock_mhz;
    let mut throttled = hint.throttled;
    let mut inferred_step: Option<i64> = None;

    let events = match &root {
        Value::Array(arr) => arr.as_slice(),
        Value::Object(obj) => {
            if let Some(other) = obj.get("otherData").and_then(Value::as_object) {
                if inferred_rank.is_none() {
                    inferred_rank = json_i64(other.get("rank")).and_then(|r| i32::try_from(r).ok()).filter(|r| *r >= 0);
                }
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
                if inferred_step.is_none() {
                    inferred_step = json_i64(other.get("step")).filter(|s| *s >= 0);
                }
            }
            if let Some(dist) = obj.get("distributedInfo").and_then(Value::as_object)
                && inferred_rank.is_none()
            {
                inferred_rank = json_i64(dist.get("rank")).and_then(|r| i32::try_from(r).ok()).filter(|r| *r >= 0);
            }
            obj.get("traceEvents")
                .and_then(Value::as_array)
                .map(Vec::as_slice)
                .ok_or_else(|| Error::invalid("kineto JSON object has no 'traceEvents' array"))?
        }
        _ => return Err(Error::invalid("kineto JSON must be an object or array")),
    };

    type ThreadKey = (String, String);
    type OpenBe = (String, String, i64, Option<i64>, Option<i64>);
    let mut thread_names: HashMap<ThreadKey, String> = HashMap::new();
    let mut process_names: HashMap<String, String> = HashMap::new();
    // `B`/`E` open stacks per (pid, tid).
    let mut open_be: HashMap<ThreadKey, Vec<OpenBe>> = HashMap::new();
    // Flow events (`ac2g` / `fwdbwd`) linking `flow_id -> (pid, tid, ts_ns)` for `ph == "s"`.
    let mut flow_starts: HashMap<String, (String, String, i64)> = HashMap::new();
    let mut flow_ends: HashMap<(String, String, i64), String> = HashMap::new();
    let mut raw: Vec<RawEvent> = Vec::new();

    for ev in events {
        let Some(obj) = ev.as_object() else { continue };
        let ph = obj.get("ph").and_then(Value::as_str).unwrap_or("");
        let name = obj.get("name").and_then(Value::as_str).unwrap_or("");
        let pid = json_id(obj.get("pid"));
        let tid = json_id(obj.get("tid"));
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
                if let (Some(id), Some(ts_ns)) =
                    (obj.get("id").map(|v| json_id(Some(v))), json_f64(obj.get("ts")).and_then(us_to_ns))
                {
                    flow_starts.insert(id, (pid, tid, ts_ns));
                }
            }
            "f" => {
                if let (Some(id), Some(ts_ns)) =
                    (obj.get("id").map(|v| json_id(Some(v))), json_f64(obj.get("ts")).and_then(us_to_ns))
                {
                    flow_ends.insert((pid, tid, ts_ns), id);
                }
            }
            "X" => {
                if name.is_empty() {
                    continue;
                }
                let Some(start_ns) = json_f64(obj.get("ts")).and_then(us_to_ns) else { continue };
                let Some(dur_ns) = json_f64(obj.get("dur")).and_then(us_to_ns) else { continue };
                if dur_ns <= 0 {
                    continue;
                }
                let cat = obj.get("cat").and_then(Value::as_str).unwrap_or("").to_owned();
                let corr = args.and_then(|a| json_i64(a.get("correlation").or_else(|| a.get("Correlation"))));
                let ext = args.and_then(|a| json_i64(a.get("External id").or_else(|| a.get("external_id"))));
                if inferred_step.is_none()
                    && let Some(s) = parse_profiler_step(name)
                {
                    inferred_step = Some(s);
                }
                raw.push(RawEvent {
                    name: name.to_owned(),
                    cat,
                    pid,
                    tid,
                    start_ns,
                    dur_ns,
                    correlation: corr,
                    external_id: ext,
                    kind: EventKind::Cpu, // resolved once all thread_name metadata is collected
                });
            }
            "B" => {
                let Some(start_ns) = json_f64(obj.get("ts")).and_then(us_to_ns) else { continue };
                let cat = obj.get("cat").and_then(Value::as_str).unwrap_or("").to_owned();
                let corr = args.and_then(|a| json_i64(a.get("correlation").or_else(|| a.get("Correlation"))));
                let ext = args.and_then(|a| json_i64(a.get("External id").or_else(|| a.get("external_id"))));
                open_be.entry((pid, tid)).or_default().push((name.to_owned(), cat, start_ns, corr, ext));
            }
            "E" => {
                let Some(end_ns) = json_f64(obj.get("ts")).and_then(us_to_ns) else { continue };
                if let Some((bname, cat, start_ns, corr, ext)) =
                    open_be.entry((pid.clone(), tid.clone())).or_default().pop()
                {
                    let dur_ns = end_ns - start_ns;
                    if dur_ns > 0 && !bname.is_empty() {
                        raw.push(RawEvent {
                            name: bname,
                            cat,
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
            }
            _ => {}
        }
    }

    if raw.is_empty() {
        return Err(Error::invalid("kineto trace contains no timed spans"));
    }

    // Resolve thread names and event kinds.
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

    // Cap oversized traces while preserving GPU kernels and longest CPU ops.
    if raw.len() > MAX_IMPORT_SPANS {
        raw.sort_by(|a, b| {
            let pa = matches!(a.kind, EventKind::Gpu);
            let pb = matches!(b.kind, EventKind::Gpu);
            pb.cmp(&pa).then(b.dur_ns.cmp(&a.dur_ns))
        });
        raw.truncate(MAX_IMPORT_SPANS);
    }

    // Normalize timestamps to start at 0 ns.
    let min_ns = raw.iter().map(|e| e.start_ns).min().unwrap_or(0);
    let max_ns = raw.iter().map(|e| e.start_ns.saturating_add(e.dur_ns)).max().unwrap_or(min_ns);
    let total_ns = (max_ns - min_ns).max(1);

    let mut cpu_events: Vec<RawEvent> = Vec::new();
    let mut rt_events: Vec<RawEvent> = Vec::new();
    let mut gpu_events: Vec<RawEvent> = Vec::new();
    for e in raw {
        match e.kind {
            EventKind::Cpu => cpu_events.push(e),
            EventKind::Runtime => rt_events.push(e),
            EventKind::Gpu => gpu_events.push(e),
        }
    }

    // Build root span (`index 0`, `parent = None`).
    let mut spans: Vec<Span> = Vec::with_capacity(1 + cpu_events.len() + gpu_events.len());
    spans.push(Span {
        name: "step".into(),
        category: Category::Ckpt,
        start_ns: 0,
        dur_ns: total_ns,
        parent: None,
        track: "step".into(),
    });

    // Nest CPU ops per `(pid, tid)` using a monotonic end-time stack.
    // Sort by `(pid, tid, start_ns ASC, dur_ns DESC)` so enclosing ops precede nested callees.
    cpu_events.sort_by(|a, b| {
        (&a.pid, &a.tid).cmp(&(&b.pid, &b.tid)).then(a.start_ns.cmp(&b.start_ns)).then(b.dur_ns.cmp(&a.dur_ns))
    });

    // Track `(start_ns, end_ns, span_idx)` per `(pid, tid)` for runtime -> CPU correlation.
    type Interval = (i64, i64, u32);
    let mut cpu_intervals: HashMap<ThreadKey, Vec<Interval>> = HashMap::new();
    let mut ext_to_cpu: HashMap<i64, u32> = HashMap::new();
    let mut stack: Vec<(i64, u32)> = Vec::new();
    let mut prev_thread: Option<(String, String)> = None;

    for e in &cpu_events {
        let key = (e.pid.clone(), e.tid.clone());
        if prev_thread.as_ref() != Some(&key) {
            stack.clear();
            prev_thread = Some(key.clone());
        }
        let end = e.start_ns.saturating_add(e.dur_ns);
        while let Some(&(top_end, _)) = stack.last() {
            if top_end <= e.start_ns {
                stack.pop();
            } else {
                break;
            }
        }
        let parent = stack.last().map_or(0, |&(_, idx)| idx);
        let track = track_of(&e.pid, &e.tid);
        let idx = spans.len() as u32;
        spans.push(Span {
            name: e.name.clone(),
            category: classify_category(&e.name, &e.cat, &track),
            start_ns: (e.start_ns - min_ns).max(0),
            dur_ns: e.dur_ns,
            parent: Some(parent),
            track,
        });
        if let Some(ext) = e.external_id {
            ext_to_cpu.insert(ext, idx);
        }
        cpu_intervals.entry(key).or_default().push((e.start_ns, end, idx));
        stack.push((end, idx));
    }

    // Helper: find innermost CPU span on `(pid, tid)` enclosing timestamp `ts`.
    let enclosing_cpu = |pid: &str, tid: &str, ts: i64| -> Option<u32> {
        let list = cpu_intervals.get(&(pid.to_owned(), tid.to_owned()))?;
        // Find the last interval starting at or before `ts`, then walk backwards for the tightest enclosing one.
        let pos = list.partition_point(|&(s, _, _)| s <= ts);
        let mut best: Option<(i64, u32)> = None;
        for &(s, end, idx) in list[..pos].iter().rev().take(64) {
            if end >= ts {
                let len = end - s;
                if best.is_none_or(|(bl, _)| len <= bl) {
                    best = Some((len, idx));
                }
            }
        }
        best.map(|(_, idx)| idx)
    };

    // Correlate CUDA runtime slices (`correlationId` and `flow_id`) to their enclosing CPU operator.
    let mut corr_to_cpu: HashMap<i64, u32> = HashMap::new();
    for e in &rt_events {
        let cpu_parent = e
            .external_id
            .and_then(|ext| ext_to_cpu.get(&ext).copied())
            .or_else(|| enclosing_cpu(&e.pid, &e.tid, e.start_ns));
        if let (Some(corr), Some(parent)) = (e.correlation, cpu_parent) {
            corr_to_cpu.insert(corr, parent);
        }
    }

    // Also include runtime launches with no GPU kernel? No — if there are GPU kernels, attach each GPU
    // kernel under its correlated CPU op; if there are no GPU kernels at all, keep runtime slices under CPU ops.
    if gpu_events.is_empty() {
        for e in &rt_events {
            let parent = e
                .external_id
                .and_then(|ext| ext_to_cpu.get(&ext).copied())
                .or_else(|| enclosing_cpu(&e.pid, &e.tid, e.start_ns))
                .unwrap_or(0);
            let track = track_of(&e.pid, &e.tid);
            spans.push(Span {
                name: e.name.clone(),
                category: classify_category(&e.name, &e.cat, &track),
                start_ns: (e.start_ns - min_ns).max(0),
                dur_ns: e.dur_ns,
                parent: Some(parent),
                track,
            });
        }
    } else {
        gpu_events.sort_by_key(|e| e.start_ns);
        for e in &gpu_events {
            let parent = e
                .correlation
                .and_then(|c| corr_to_cpu.get(&c).copied())
                .or_else(|| e.external_id.and_then(|ext| ext_to_cpu.get(&ext).copied()))
                .or_else(|| {
                    let fid = flow_ends.get(&(e.pid.clone(), e.tid.clone(), e.start_ns))?;
                    let (spid, stid, sts) = flow_starts.get(fid)?;
                    enclosing_cpu(spid, stid, *sts)
                })
                .unwrap_or(0);
            let track = track_of(&e.pid, &e.tid);
            spans.push(Span {
                name: e.name.clone(),
                category: classify_category(&e.name, &e.cat, &track),
                start_ns: (e.start_ns - min_ns).max(0),
                dur_ns: e.dur_ns,
                parent: Some(parent),
                track,
            });
        }
    }

    Ok((
        inferred_step,
        RankTrace { rank: inferred_rank.unwrap_or(0), node: inferred_node, temp_c, clock_mhz, throttled, spans },
    ))
}

/// Extracts `step` from `ProfilerStep#42` annotations emitted by `torch.profiler`.
fn parse_profiler_step(name: &str) -> Option<i64> {
    let rest = name.strip_prefix("ProfilerStep#").or_else(|| name.strip_prefix("step_"))?;
    rest.parse::<i64>().ok().filter(|s| *s >= 0)
}

// ----------------------------------------------------------------------------------------------- TraceML

/// Parses TraceML step-phase timing JSON into a [`TraceUpload`].
pub fn parse_traceml(bytes: &[u8], step_override: Option<i64>, hint: &RankHint) -> Result<TraceUpload> {
    let v: Value = serde_json::from_slice(bytes).map_err(|e| Error::Invalid(format!("TraceML JSON: {e}")))?;

    // Unwrap `{"steps": [...]}` or bare `[...]` by picking `step_override` or the latest step.
    let target = match &v {
        Value::Array(arr) => pick_traceml_entry(arr, step_override)?,
        Value::Object(obj) if obj.get("steps").and_then(Value::as_array).is_some() => {
            pick_traceml_entry(obj["steps"].as_array().unwrap(), step_override)?
        }
        other => other,
    };

    let obj = target.as_object().ok_or_else(|| Error::invalid("TraceML entry must be a JSON object"))?;
    let unit_scale = unit_to_ns(obj.get("unit").and_then(Value::as_str).unwrap_or("ms"))?;
    let step = step_override.or_else(|| json_i64(obj.get("step")).filter(|s| *s >= 0)).unwrap_or(0);

    if let Some(ranks_arr) = obj.get("ranks").and_then(Value::as_array) {
        if ranks_arr.is_empty() {
            return Err(Error::invalid("TraceML 'ranks' array is empty"));
        }
        let mut ranks = Vec::with_capacity(ranks_arr.len());
        for (idx, rv) in ranks_arr.iter().enumerate() {
            let ro = rv.as_object().ok_or_else(|| Error::invalid("TraceML rank entry must be an object"))?;
            let r_unit = ro.get("unit").and_then(Value::as_str).map(unit_to_ns).transpose()?.unwrap_or(unit_scale);
            let rank = json_i64(ro.get("rank")).and_then(|r| i32::try_from(r).ok()).unwrap_or(idx as i32);
            let node = ro.get("node").and_then(Value::as_str).unwrap_or("").to_owned();
            let temp_c = json_f64(ro.get("temp_c")).map(|v| v as f32);
            let clock_mhz = json_f64(ro.get("clock_mhz")).map(|v| v as f32);
            let throttled = ro.get("throttled").and_then(Value::as_bool).unwrap_or(false);
            let spans = traceml_spans(ro, r_unit)?;
            ranks.push(RankTrace { rank, node, temp_c, clock_mhz, throttled, spans });
        }
        ranks.sort_by_key(|r| r.rank);
        return Ok(TraceUpload { step, ranks });
    }

    let rank = hint.rank.or_else(|| json_i64(obj.get("rank")).and_then(|r| i32::try_from(r).ok())).unwrap_or(0);
    let node =
        hint.node.clone().or_else(|| obj.get("node").and_then(Value::as_str).map(str::to_owned)).unwrap_or_default();
    let temp_c = hint.temp_c.or_else(|| json_f64(obj.get("temp_c")).map(|v| v as f32));
    let clock_mhz = hint.clock_mhz.or_else(|| json_f64(obj.get("clock_mhz")).map(|v| v as f32));
    let throttled = hint.throttled || obj.get("throttled").and_then(Value::as_bool).unwrap_or(false);
    let spans = traceml_spans(obj, unit_scale)?;
    Ok(TraceUpload { step, ranks: vec![RankTrace { rank, node, temp_c, clock_mhz, throttled, spans }] })
}

fn pick_traceml_entry(arr: &[Value], step_override: Option<i64>) -> Result<&Value> {
    if arr.is_empty() {
        return Err(Error::invalid("TraceML steps array is empty"));
    }
    if let Some(wanted) = step_override
        && let Some(found) = arr.iter().find(|v| json_i64(v.get("step")) == Some(wanted))
    {
        return Ok(found);
    }
    Ok(arr.last().unwrap())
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
            if matches!(
                k.as_str(),
                "step" | "rank" | "node" | "unit" | "temp_c" | "clock_mhz" | "throttled" | "step_ms"
            ) {
                continue;
            }
            if v.is_number() || v.is_object() {
                phases.insert(k.clone(), v);
            }
        }
    }
    if phases.is_empty() {
        return Err(Error::invalid("TraceML entry has no phase timings"));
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
        let (name, scale) = strip_unit_suffix(&raw_name, default_scale);
        let cat = classify_category(name, "", "traceml");
        match val {
            Value::Number(_) => {
                let dur_ns = json_f64(Some(val)).map_or(0, |v| (v.max(0.0) * scale).round() as i64);
                if dur_ns > 0 {
                    spans.push(Span {
                        name: name.to_owned(),
                        category: cat,
                        start_ns: cursor,
                        dur_ns,
                        parent: Some(0),
                        track: "traceml".into(),
                    });
                    cursor = cursor.saturating_add(dur_ns);
                }
            }
            Value::Object(sub) => {
                let sub_start = cursor;
                let parent_idx = spans.len() as u32;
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
                    parent: Some(0),
                    track: "traceml".into(),
                });
                let children = sub.get("subphases").and_then(Value::as_object).unwrap_or(sub);
                let mut child_sum: i64 = 0;
                for (ck, cv) in children {
                    if matches!(ck.as_str(), "total_ns" | "total_us" | "total_ms" | "dur_ms" | "subphases") {
                        continue;
                    }
                    let (cname, cscale) = strip_unit_suffix(ck, scale);
                    if let Some(v) = json_f64(Some(cv)) {
                        let d = (v.max(0.0) * cscale).round() as i64;
                        if d > 0 {
                            spans.push(Span {
                                name: cname.to_owned(),
                                category: classify_category(cname, "", "traceml"),
                                start_ns: cursor,
                                dur_ns: d,
                                parent: Some(parent_idx),
                                track: "traceml".into(),
                            });
                            cursor = cursor.saturating_add(d);
                            child_sum = child_sum.saturating_add(d);
                        }
                    }
                }
                let phase_dur = explicit.unwrap_or(child_sum).max(child_sum);
                spans[parent_idx as usize].dur_ns = phase_dur;
                cursor = sub_start.saturating_add(phase_dur);
            }
            _ => {}
        }
    }

    if spans.len() <= 1 {
        return Err(Error::invalid("TraceML entry produced no positive phase durations"));
    }
    let step_dur = json_f64(obj.get("step_ms")).map(|v| (v * 1e6).round() as i64).unwrap_or(cursor).max(cursor);
    spans[0].dur_ns = step_dur;
    Ok(spans)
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

/// Parses `nsys stats --report cuda_gpu_kern_sum --format json` (or wrapped multi-report JSON)
/// into a single-rank [`RankTrace`].
pub fn parse_nsys_rank(bytes: &[u8], hint: &RankHint) -> Result<RankTrace> {
    let v: Value = serde_json::from_slice(bytes).map_err(|e| Error::Invalid(format!("nsys JSON: {e}")))?;

    let mut rows: Vec<&serde_json::Map<String, Value>> = Vec::new();
    match &v {
        Value::Array(arr) => {
            rows.extend(arr.iter().filter_map(Value::as_object));
        }
        Value::Object(obj) => {
            for val in obj.values() {
                if let Some(arr) = val.as_array() {
                    rows.extend(arr.iter().filter_map(Value::as_object));
                }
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
        let Some(name) = r.get("Name").and_then(Value::as_str).filter(|s| !s.is_empty()) else { continue };
        let total_ns = json_f64(r.get("Total Time (ns)"))
            .map(|v| v.round() as i64)
            .or_else(|| json_f64(r.get("Total Time (us)")).map(|v| (v * 1e3).round() as i64))
            .or_else(|| json_f64(r.get("Total Time (ms)")).map(|v| (v * 1e6).round() as i64))
            .or_else(|| json_f64(r.get("Total Time (s)")).map(|v| (v * 1e9).round() as i64));
        let Some(total_ns) = total_ns.filter(|d| *d > 0) else { continue };
        let instances = json_i64(r.get("Instances")).unwrap_or(1).clamp(1, u32::MAX as i64) as u32;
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
        return Err(Error::invalid("nsys JSON contains no kernel/summary rows with positive total time"));
    }

    // Emit exact `instances` spans when the total count fits comfortably within `MAX_NSYS_SPANS`;
    // otherwise emit one aggregated span per kernel so total time stays exact and memory stays bounded.
    let total_instances: usize = parsed.iter().map(|r| r.instances as usize).sum();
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
                    spans.push(Span {
                        name: r.name.clone(),
                        category: r.cat,
                        start_ns: cursor,
                        dur_ns: d,
                        parent: Some(0),
                        track: r.track.clone(),
                    });
                    cursor = cursor.saturating_add(d);
                }
            }
        } else {
            spans.push(Span {
                name: r.name,
                category: r.cat,
                start_ns: cursor,
                dur_ns: r.total_ns,
                parent: Some(0),
                track: r.track,
            });
            cursor = cursor.saturating_add(r.total_ns);
        }
    }

    spans[0].dur_ns = cursor.max(1);
    Ok(RankTrace {
        rank: hint.rank.unwrap_or(0),
        node: hint.node.clone().unwrap_or_default(),
        temp_c: hint.temp_c,
        clock_mhz: hint.clock_mhz,
        throttled: hint.throttled,
        spans,
    })
}

// --------------------------------------------------------------------------------------- JAX / XLA XProf

/// Parses JAX/XLA XProf JSON (`{"planes": [...]}` XPlane protobuf-JSON export or JAX TraceViewer
/// `{"traceEvents": [...]}` JSON) into one or more [`RankTrace`] entries.
pub fn parse_xprof(bytes: &[u8], hint: &RankHint) -> Result<Vec<RankTrace>> {
    parse_xprof_with_step(bytes, hint).map(|(_, rs)| rs)
}

fn parse_xprof_with_step(bytes: &[u8], hint: &RankHint) -> Result<(Option<i64>, Vec<RankTrace>)> {
    let v: Value = serde_json::from_slice(bytes).map_err(|e| Error::Invalid(format!("XProf JSON: {e}")))?;
    // JAX TraceViewer JSON uses Chrome Trace Event format — reuse Kineto parser with XLA categories.
    if v.get("traceEvents").and_then(Value::as_array).is_some() || v.is_array() {
        let (step, rank) = parse_kineto_rank_with_step(bytes, hint)?;
        return Ok((step, vec![rank]));
    }
    let space = v.get("xspace").unwrap_or(&v);
    let planes = space
        .get("planes")
        .and_then(Value::as_array)
        .ok_or_else(|| Error::invalid("XProf JSON must contain 'planes' or 'traceEvents'"))?;
    let inferred_step = json_i64(space.get("step").or_else(|| v.get("step"))).filter(|s| *s >= 0);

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

    let mut out = Vec::with_capacity(selected.len());
    for (idx, plane) in selected.into_iter().enumerate() {
        let pname = plane.get("name").and_then(Value::as_str).unwrap_or("");
        let rank = if selected_single(out.capacity()) {
            hint.rank
                .or_else(|| parse_device_ordinal(pname))
                .or_else(|| json_i64(plane.get("id")).and_then(|r| i32::try_from(r).ok()).filter(|r| *r >= 0))
                .unwrap_or(0)
        } else {
            parse_device_ordinal(pname).unwrap_or(idx as i32)
        };

        // Optional XPlane metadata lookup table (`eventMetadata` or `event_metadata`).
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

        struct XEv {
            name: String,
            track: String,
            start_ns: i64,
            dur_ns: i64,
        }
        let mut evs: Vec<XEv> = vec![];
        for line in plane.get("lines").and_then(Value::as_array).into_iter().flatten() {
            let Some(lo) = line.as_object() else { continue };
            let track = lo.get("name").and_then(Value::as_str).unwrap_or("xla").to_owned();
            let base_ns = json_i64(lo.get("timestampNs").or_else(|| lo.get("timestamp_ns"))).unwrap_or(0);
            for ev in lo.get("events").and_then(Value::as_array).into_iter().flatten() {
                let Some(eo) = ev.as_object() else { continue };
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
                    continue;
                }
                let start_ns = json_i64(eo.get("offsetPs").or_else(|| eo.get("offset_ps")))
                    .map(|ps| base_ns.saturating_add(ps / 1_000))
                    .or_else(|| json_i64(eo.get("startNs").or_else(|| eo.get("start_ns"))))
                    .or_else(|| json_f64(eo.get("ts")).and_then(us_to_ns))
                    .unwrap_or(base_ns);
                let dur_ns = json_i64(eo.get("durationPs").or_else(|| eo.get("duration_ps")))
                    .map(|ps| ps / 1_000)
                    .or_else(|| json_i64(eo.get("durationNs").or_else(|| eo.get("duration_ns"))))
                    .or_else(|| json_f64(eo.get("dur")).and_then(us_to_ns))
                    .unwrap_or(0);
                if dur_ns > 0 {
                    evs.push(XEv { name, track: track.clone(), start_ns, dur_ns });
                }
            }
        }
        if evs.is_empty() {
            continue;
        }
        if evs.len() > MAX_IMPORT_SPANS {
            evs.sort_by_key(|a| std::cmp::Reverse(a.dur_ns));
            evs.truncate(MAX_IMPORT_SPANS);
        }
        let min_ns = evs.iter().map(|e| e.start_ns).min().unwrap_or(0);
        let max_ns = evs.iter().map(|e| e.start_ns.saturating_add(e.dur_ns)).max().unwrap_or(min_ns);
        evs.sort_by(|a, b| a.track.cmp(&b.track).then(a.start_ns.cmp(&b.start_ns)).then(b.dur_ns.cmp(&a.dur_ns)));

        let mut spans = Vec::with_capacity(1 + evs.len());
        spans.push(Span {
            name: "step".into(),
            category: Category::Ckpt,
            start_ns: 0,
            dur_ns: (max_ns - min_ns).max(1),
            parent: None,
            track: "step".into(),
        });
        let mut stack: Vec<(i64, u32)> = vec![];
        let mut prev_track = String::new();
        for e in evs {
            if e.track != prev_track {
                stack.clear();
                prev_track = e.track.clone();
            }
            let end = e.start_ns.saturating_add(e.dur_ns);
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
                start_ns: (e.start_ns - min_ns).max(0),
                dur_ns: e.dur_ns,
                parent: Some(parent),
                track: e.track,
            });
            stack.push((end, idx));
        }
        out.push(RankTrace {
            rank,
            node: hint.node.clone().unwrap_or_default(),
            temp_c: hint.temp_c,
            clock_mhz: hint.clock_mhz,
            throttled: hint.throttled,
            spans,
        });
    }

    if out.is_empty() {
        return Err(Error::invalid("XProf JSON contained no timed events"));
    }
    Ok((inferred_step, out))
}

fn selected_single(cap: usize) -> bool {
    cap == 1
}

/// Extracts device ordinal from XPlane names such as `/device:TPU:3` or `/device:GPU:0`.
fn parse_device_ordinal(plane_name: &str) -> Option<i32> {
    let tail = plane_name.rsplit(':').next()?;
    tail.trim().parse::<i32>().ok().filter(|r| *r >= 0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::trace::{Pick, Profile, perfetto};
    use serde_json::json;

    #[test]
    fn kineto_correlates_cpu_runtime_and_gpu_kernels_and_roundtrips() {
        let trace = json!({
            "distributedInfo": { "rank": 7, "world_size": 64 },
            "otherData": { "node": "node-01", "temp_c": 83.0, "clock_mhz": 1620.0, "throttled": true },
            "traceEvents": [
                { "ph": "M", "name": "thread_name", "pid": 100, "tid": 1, "args": { "name": "python" } },
                { "ph": "M", "name": "thread_name", "pid": 0, "tid": 7, "args": { "name": "stream 7 (compute)" } },
                { "ph": "M", "name": "thread_name", "pid": 0, "tid": 13, "args": { "name": "stream 13 (nccl)" } },
                { "ph": "X", "name": "ProfilerStep#42", "cat": "user_annotation", "pid": 100, "tid": 1, "ts": 1000.0, "dur": 50000.0 },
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

        let up = import_traces(&[(&bytes, RankHint::default())], ImportFormat::Auto, None).unwrap();
        assert_eq!(up.step, 42);
        assert_eq!(up.ranks.len(), 1);
        let r = &up.ranks[0];
        assert_eq!((r.rank, r.node.as_str(), r.throttled, r.temp_c), (7, "node-01", true, Some(83.0)));

        // Must fold cleanly through Profile::fold and round-trip to Perfetto JSON.
        let profile = Profile::fold(up.step, &up.ranks).unwrap();
        let sum = profile.summary();
        assert!(sum.ranks[0].compute_ms >= 12.0);
        assert!((sum.ranks[0].nccl_comm_ms - 30.0).abs() < 0.01);
        assert!((sum.ranks[0].h2d_ms - 4.0).abs() < 0.01);

        // GPU kernels should sit under their correlated CPU ops (`aten::mm`, `moe_dispatch`).
        let flame = profile.flame(Pick::Rank(7), Pick::Rank(7)).unwrap();
        let nccl = flame.nodes.iter().find(|n| n.name == "ncclKernel_AllToAll").unwrap();
        let parent = &flame.nodes[nccl.parent_id.unwrap() as usize];
        assert_eq!(parent.name, "moe_dispatch");

        let pf: Value = serde_json::from_slice(&perfetto("hero", up.step, r)).unwrap();
        assert!(pf["traceEvents"].as_array().unwrap().len() >= r.spans.len());
    }

    #[test]
    fn traceml_and_nsys_import_and_fold() {
        let tml = json!({
            "step": 120,
            "ranks": [
                { "rank": 0, "node": "n0", "phases": { "dataloader": 5.0, "forward": 40.0, "nccl_allreduce": 10.0, "backward": 80.0 } },
                { "rank": 1, "node": "n0", "phases": { "dataloader": 5.0, "forward": 40.0, "nccl_allreduce": 45.0, "backward": 80.0 } }
            ]
        });
        let bytes = serde_json::to_vec(&tml).unwrap();
        assert_eq!(detect_format(&bytes).unwrap(), ImportFormat::TraceMl);
        let up = import_traces(&[(&bytes, RankHint::default())], ImportFormat::Auto, None).unwrap();
        let p = Profile::fold(up.step, &up.ranks).unwrap();
        assert_eq!(p.summary().straggler_rank, 1);
        let f = p.flame(Pick::Slowest, Pick::Median).unwrap();
        assert_eq!(f.top[0].name, "nccl_allreduce");
        assert!((f.top[0].delta_ms - 35.0).abs() < 0.01);

        let nsys = json!([
            { "Name": "ampere_bf16_s16816gemm_bf16", "Total Time (ns)": 18_000_000, "Instances": 4 },
            { "Name": "ncclDevKernel_AllReduce_Sum_bf16", "Total Time (ns)": 9_000_000, "Instances": 2 },
            { "Name": "[CUDA memcpy HtoD]", "Total Time (ns)": 3_000_000, "Instances": 1 }
        ]);
        let nbytes = serde_json::to_vec(&nsys).unwrap();
        assert_eq!(detect_format(&nbytes).unwrap(), ImportFormat::Nsys);
        let up = import_traces(
            &[(&nbytes, RankHint { rank: Some(2), ..RankHint::default() })],
            ImportFormat::Auto,
            Some(99),
        )
        .unwrap();
        assert_eq!(up.step, 99);
        let p = Profile::fold(up.step, &up.ranks).unwrap();
        let s = p.summary();
        assert_eq!(s.ranks[0].facts.rank, 2);
        assert!((s.ranks[0].compute_ms - 18.0).abs() < 0.01);
        assert!((s.ranks[0].nccl_comm_ms - 9.0).abs() < 0.01);
        assert!((s.ranks[0].h2d_ms - 3.0).abs() < 0.01);
        let f = p.flame(Pick::Rank(2), Pick::Rank(2)).unwrap();
        let gemm = f.nodes.iter().find(|n| n.name == "ampere_bf16_s16816gemm_bf16").unwrap();
        assert_eq!(gemm.calls, 4);
    }

    #[test]
    fn infers_rank_from_common_filenames() {
        assert_eq!(infer_rank_from_name("/tmp/traces/rank_07.json.gz"), Some(7));
        assert_eq!(infer_rank_from_name("hero-step100-gpu03.perfetto.json"), Some(3));
        assert_eq!(infer_rank_from_name("worker-12.json"), Some(12));
        assert_eq!(infer_rank_from_name("profile.json"), None);
    }

    #[test]
    fn xprof_xplane_and_jax_traceviewer_import_and_fold() {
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
                        "4": { "name": "host-to-device.copy" }
                    },
                    "lines": [{
                        "name": "XLA Ops",
                        "timestampNs": 1_000_000,
                        "events": [
                            { "metadataId": 1, "offsetPs": 0, "durationPs": 40_000_000_000i64 },
                            { "metadataId": 2, "offsetPs": 0, "durationPs": 20_000_000_000i64 },
                            { "metadataId": 3, "offsetPs": 20_000_000_000i64, "durationPs": 15_000_000_000i64 },
                            { "metadataId": 4, "offsetPs": 35_000_000_000i64, "durationPs": 5_000_000_000i64 }
                        ]
                    }]
                },
                {
                    "id": 1,
                    "name": "/device:TPU:1",
                    "eventMetadata": {
                        "1": { "name": "jit_train_step" },
                        "2": { "name": "fusion.dot_bf16" },
                        "3": { "name": "all-reduce.12" }
                    },
                    "lines": [{
                        "name": "XLA Ops",
                        "timestampNs": 1_000_000,
                        "events": [
                            { "metadataId": 1, "offsetPs": 0, "durationPs": 70_000_000_000i64 },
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
        assert!((s.ranks[0].compute_ms - 20.0).abs() < 0.01);
        assert!((s.ranks[0].nccl_comm_ms - 15.0).abs() < 0.01);
        assert!((s.ranks[0].h2d_ms - 5.0).abs() < 0.01);
        let f = p.flame(Pick::Slowest, Pick::Median).unwrap();
        assert_eq!(f.top[0].name, "all-reduce.N");
        assert!((f.top[0].delta_ms - 35.0).abs() < 0.01);
    }
}
