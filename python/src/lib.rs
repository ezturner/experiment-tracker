//! Native PyO3 bindings wrapping `trk-client` (`spec/clients.md`).
//!
//! `PyRunHandle` holds `trk_client::RunHandle` directly without an outer mutex so that Unix
//! `fork()` detection and child spool isolation inside `trk-client` remain deadlock-free.

use pyo3::{
    create_exception,
    exceptions::PyException,
    prelude::*,
    types::{PyDict, PyModule},
};
use std::{fs::File, io::Read, path::PathBuf, time::Duration};
use trk_client::{
    ClientConfig, ClientError, DEFAULT_FINISH_TIMEOUT, DEFAULT_FLUSH_INTERVAL, DEFAULT_MAX_BATCH_POINTS, ForkSpec,
    RunHandle, SchemaOrPlacementSpec, SyncOptions, SyncStats, WalFixedCounts, sync_spool_with_options,
};

create_exception!(trk._native, TrkError, PyException, "Base exception for trk SDK errors.");
create_exception!(trk._native, InvalidArgumentError, TrkError, "Invalid argument passed to trk.");
create_exception!(trk._native, SpoolLockedError, TrkError, "Spool directory is locked by another process.");
create_exception!(trk._native, SpoolCorruptError, TrkError, "Local WAL spool metadata or frames are corrupt.");
create_exception!(trk._native, ServerError, TrkError, "The trk server returned an HTTP error.");
create_exception!(trk._native, UploaderError, TrkError, "Background uploader or sync error.");

fn to_py_err(err: ClientError) -> PyErr {
    let msg = err.to_string();
    match err {
        ClientError::Invalid(_) | ClientError::Core(trk_core::Error::Invalid(_)) => InvalidArgumentError::new_err(msg),
        ClientError::Locked(_) => SpoolLockedError::new_err(msg),
        ClientError::Corrupt(_) | ClientError::Core(trk_core::Error::Corrupt(_)) => SpoolCorruptError::new_err(msg),
        ClientError::Server { .. } => ServerError::new_err(msg),
        ClientError::Uploader(_) => UploaderError::new_err(msg),
        ClientError::Io(_) | ClientError::Json(_) | ClientError::Core(_) | ClientError::Http(_) => {
            TrkError::new_err(msg)
        }
    }
}

const MAX_TIMEOUT_SECS: f64 = 86_400.0;

fn duration_from_secs(secs: f64, name: &str) -> PyResult<Duration> {
    if !secs.is_finite() || secs < 0.0 || secs > MAX_TIMEOUT_SECS {
        return Err(InvalidArgumentError::new_err(format!(
            "{name} must be finite and in [0, {MAX_TIMEOUT_SECS}], got {secs}"
        )));
    }
    Duration::try_from_secs_f64(secs)
        .map_err(|_| InvalidArgumentError::new_err(format!("{name} is out of valid duration range: {secs}")))
}

fn extract_metrics(obj: &Bound<'_, PyAny>) -> PyResult<Vec<(String, f64)>> {
    if let Ok(dict) = obj.cast::<PyDict>() {
        let mut out = Vec::with_capacity(dict.len());
        for (k, v) in dict.iter() {
            let name: String = k.extract()?;
            let val: f64 = v.extract()?;
            out.push((name, val));
        }
        return Ok(out);
    }
    let iter = obj.try_iter()?;
    let mut out = Vec::new();
    for item in iter {
        let pair: (String, f64) = item?.extract()?;
        out.push(pair);
    }
    Ok(out)
}

/// Snapshot of local WAL spool and background upload progress.
#[pyclass(name = "SyncStats", frozen, from_py_object)]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PySyncStats {
    #[pyo3(get)]
    pub acked_seq: u64,
    #[pyo3(get)]
    pub latest_seq: u64,
    #[pyo3(get)]
    pub uploaded_records: u64,
    #[pyo3(get)]
    pub uploaded_points: u64,
    #[pyo3(get)]
    pub duplicates: u64,
    #[pyo3(get)]
    pub pending_bytes: u64,
    #[pyo3(get)]
    pub truncated_tail_bytes: u64,
    #[pyo3(get)]
    pub quarantined_records: u64,
    #[pyo3(get)]
    pub dropped_points: u64,
    #[pyo3(get)]
    pub run_finished: bool,
    #[pyo3(get)]
    pub last_snapshot: Option<i64>,
    #[pyo3(get)]
    pub last_error: Option<String>,
}

impl From<SyncStats> for PySyncStats {
    fn from(s: SyncStats) -> Self {
        Self {
            acked_seq: s.acked_seq,
            latest_seq: s.latest_seq,
            uploaded_records: s.uploaded_records,
            uploaded_points: s.uploaded_points,
            duplicates: s.duplicates,
            pending_bytes: s.pending_bytes,
            truncated_tail_bytes: s.truncated_tail_bytes,
            quarantined_records: s.quarantined_records,
            dropped_points: s.dropped_points,
            run_finished: s.run_finished,
            last_snapshot: s.last_snapshot,
            last_error: s.last_error,
        }
    }
}

#[pymethods]
impl PySyncStats {
    #[getter]
    fn is_drained(&self) -> bool {
        self.acked_seq >= self.latest_seq && self.pending_bytes == 0
    }

    fn to_dict<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyDict>> {
        let d = PyDict::new(py);
        d.set_item("acked_seq", self.acked_seq)?;
        d.set_item("latest_seq", self.latest_seq)?;
        d.set_item("uploaded_records", self.uploaded_records)?;
        d.set_item("uploaded_points", self.uploaded_points)?;
        d.set_item("duplicates", self.duplicates)?;
        d.set_item("pending_bytes", self.pending_bytes)?;
        d.set_item("truncated_tail_bytes", self.truncated_tail_bytes)?;
        d.set_item("quarantined_records", self.quarantined_records)?;
        d.set_item("dropped_points", self.dropped_points)?;
        d.set_item("run_finished", self.run_finished)?;
        d.set_item("last_snapshot", self.last_snapshot)?;
        d.set_item("last_error", &self.last_error)?;
        d.set_item("is_drained", self.is_drained())?;
        Ok(d)
    }

    fn __repr__(&self) -> String {
        format!(
            "SyncStats(acked_seq={}, latest_seq={}, uploaded_records={}, uploaded_points={}, \
             duplicates={}, pending_bytes={}, run_finished={}, last_snapshot={:?}, last_error={:?})",
            self.acked_seq,
            self.latest_seq,
            self.uploaded_records,
            self.uploaded_points,
            self.duplicates,
            self.pending_bytes,
            self.run_finished,
            self.last_snapshot,
            self.last_error,
        )
    }

    fn __eq__(&self, other: &Self) -> bool {
        self == other
    }
}

/// Non-blocking, disk-backed, fork-safe native handle to a single `trk` run writer.
#[pyclass(name = "RunHandle", frozen)]
pub struct PyRunHandle {
    inner: RunHandle,
    default_finish_timeout: Duration,
}

#[pymethods]
impl PyRunHandle {
    #[new]
    #[pyo3(signature = (
        server,
        project,
        run_name,
        spool_dir,
        *,
        token = None,
        flush_interval_secs = None,
        finish_timeout_secs = None,
        max_batch_points = None,
        config_json = None,
        display_name = None,
        notes = None,
        group = None,
        tags = None,
        fork_from = None,
        fork_step = None,
        fork_pinned_snapshot = None,
        writer_label = None,
        client_attempt_token = None,
        offline = false,
        checkpoint_inputs_json = None,
        capture_repro = true,
        git_sha = None,
        git_dirty = None,
        command = None,
        host_meta_json = None,
        hardware_interval_secs = None,
        local_gpu_idx = 0,
    ))]
    #[allow(clippy::too_many_arguments)]
    fn new(
        py: Python<'_>,
        server: String,
        project: String,
        run_name: String,
        spool_dir: PathBuf,
        token: Option<String>,
        flush_interval_secs: Option<f64>,
        finish_timeout_secs: Option<f64>,
        max_batch_points: Option<usize>,
        config_json: Option<String>,
        display_name: Option<String>,
        notes: Option<String>,
        group: Option<String>,
        tags: Option<Vec<String>>,
        fork_from: Option<String>,
        fork_step: Option<i64>,
        fork_pinned_snapshot: Option<i64>,
        writer_label: Option<String>,
        client_attempt_token: Option<String>,
        offline: bool,
        checkpoint_inputs_json: Option<String>,
        capture_repro: bool,
        git_sha: Option<String>,
        git_dirty: Option<bool>,
        command: Option<String>,
        host_meta_json: Option<String>,
        hardware_interval_secs: Option<f64>,
        local_gpu_idx: u32,
    ) -> PyResult<Self> {
        let mut cfg = ClientConfig::new(server, project, run_name, spool_dir);
        cfg.token = token.filter(|t| !t.is_empty());
        cfg.flush_interval = match flush_interval_secs {
            Some(s) => duration_from_secs(s, "flush_interval_secs")?,
            None => DEFAULT_FLUSH_INTERVAL,
        };
        cfg.finish_timeout = match finish_timeout_secs {
            Some(s) => duration_from_secs(s, "finish_timeout_secs")?,
            None => DEFAULT_FINISH_TIMEOUT,
        };
        cfg.max_batch_points = max_batch_points.unwrap_or(DEFAULT_MAX_BATCH_POINTS);
        if let Some(raw) = config_json {
            cfg.config = serde_json::from_str(&raw)
                .map_err(|e| InvalidArgumentError::new_err(format!("invalid config_json: {e}")))?;
        }
        cfg.display_name = display_name;
        cfg.notes = notes;
        cfg.group = group;
        if let Some(t) = tags {
            cfg.tags = t;
        }
        cfg.fork_from = match (fork_from, fork_step, fork_pinned_snapshot) {
            (Some(parent_run), Some(fork_step_inclusive), pinned_snapshot) => {
                trk_core::check_slug("parent_run", &parent_run)
                    .map_err(|e| InvalidArgumentError::new_err(e.to_string()))?;
                trk_core::check_step(fork_step_inclusive)
                    .map_err(|e| InvalidArgumentError::new_err(e.to_string()))?;
                Some(ForkSpec { parent_run, fork_step_inclusive, pinned_snapshot })
            }
            (Some(_), None, _) => {
                return Err(InvalidArgumentError::new_err("fork_step is required when fork_from is set"));
            }
            (None, Some(_), _) | (None, None, Some(_)) => {
                return Err(InvalidArgumentError::new_err(
                    "fork_from is required when fork_step or fork_pinned_snapshot is set",
                ));
            }
            (None, None, None) => None,
        };
        if let Some(label) = writer_label {
            cfg.writer_label = label;
        }
        if let Some(tok) = client_attempt_token {
            cfg.client_attempt_token = tok;
        }
        cfg.offline = offline;
        if let Some(raw) = checkpoint_inputs_json {
            let inputs: Vec<trk_core::CheckpointInput> = serde_json::from_str(&raw)
                .map_err(|e| InvalidArgumentError::new_err(format!("invalid checkpoint_inputs_json: {e}")))?;
            cfg.checkpoint_inputs = inputs;
        }
        cfg.capture_repro = capture_repro;
        cfg.git_sha = git_sha;
        cfg.git_dirty = git_dirty;
        cfg.command = command;
        if let Some(raw) = host_meta_json {
            cfg.host_meta = Some(
                serde_json::from_str(&raw)
                    .map_err(|e| InvalidArgumentError::new_err(format!("invalid host_meta_json: {e}")))?,
            );
        }
        if let Some(hw_secs) = hardware_interval_secs {
            let dur = duration_from_secs(hw_secs, "hardware_interval_secs")?;
            cfg = cfg.with_hardware_telemetry(dur);
        }
        cfg.local_gpu_idx = local_gpu_idx;
        let default_finish_timeout = cfg.finish_timeout;
        let inner = py.detach(|| RunHandle::open(cfg)).map_err(to_py_err)?;
        Ok(Self { inner, default_finish_timeout })
    }

    /// Appends scalar metrics at `step` to the local WAL and wakes the background uploader.
    fn log(&self, step: i64, metrics: &Bound<'_, PyAny>) -> PyResult<u64> {
        let owned = extract_metrics(metrics)?;
        let refs: Vec<(&str, f64)> = owned.iter().map(|(k, v)| (k.as_str(), *v)).collect();
        self.inner.log(step, &refs).map_err(to_py_err)
    }

    /// Appends scalar metrics at `step` with an explicit millisecond timestamp `time_ms`.
    fn log_with_time(&self, step: i64, time_ms: i64, metrics: &Bound<'_, PyAny>) -> PyResult<u64> {
        let owned = extract_metrics(metrics)?;
        let refs: Vec<(&str, f64)> = owned.iter().map(|(k, v)| (k.as_str(), *v)).collect();
        self.inner.log_with_time(step, time_ms, &refs).map_err(to_py_err)
    }

    /// Appends a single scalar metric at `step` to the local WAL.
    fn log_point(&self, step: i64, metric: &str, value: f64) -> PyResult<u64> {
        self.inner.log_point(step, metric, value).map_err(to_py_err)
    }

    /// Appends wall-time-only scalar metrics at millisecond timestamp `time_ms`.
    fn log_wall_time(&self, time_ms: i64, metrics: &Bound<'_, PyAny>) -> PyResult<u64> {
        let owned = extract_metrics(metrics)?;
        let refs: Vec<(&str, f64)> = owned.iter().map(|(k, v)| (k.as_str(), *v)).collect();
        self.inner.log_wall_time(time_ms, &refs).map_err(to_py_err)
    }

    /// Appends a single histogram count vector at `step` to the local WAL.
    #[pyo3(signature = (step, metric, edges, counts, *, time_ms = None))]
    fn log_histogram(
        &self,
        step: i64,
        metric: &str,
        edges: Vec<f64>,
        counts: Vec<u64>,
        time_ms: Option<i64>,
    ) -> PyResult<u64> {
        let entry = WalFixedCounts {
            metric: metric.to_owned(),
            spec: SchemaOrPlacementSpec::Histogram { edges },
            placement: None,
            counts,
        };
        self.inner.log_fixed_counts(step, time_ms, &[entry]).map_err(to_py_err)
    }

    /// Appends a batch of histogram count vectors at `step` in one WAL frame.
    #[pyo3(signature = (step, items, *, time_ms = None))]
    fn log_histogram_batch(
        &self,
        step: i64,
        items: Vec<(String, Vec<f64>, Vec<u64>)>,
        time_ms: Option<i64>,
    ) -> PyResult<u64> {
        let entries: Vec<WalFixedCounts> = items
            .into_iter()
            .map(|(metric, edges, counts)| WalFixedCounts {
                metric,
                spec: SchemaOrPlacementSpec::Histogram { edges },
                placement: None,
                counts,
            })
            .collect();
        self.inner.log_fixed_counts(step, time_ms, &entries).map_err(to_py_err)
    }

    /// Appends MoE expert routing counts (and optional physical-to-logical `placement`) at `step`
    /// to the local WAL.
    #[pyo3(signature = (step, metric, counts, *, placement = None, time_ms = None))]
    fn log_routing(
        &self,
        step: i64,
        metric: &str,
        counts: Vec<u64>,
        placement: Option<Vec<u32>>,
        time_ms: Option<i64>,
    ) -> PyResult<u64> {
        let experts = u32::try_from(counts.len())
            .map_err(|_| InvalidArgumentError::new_err("routing counts length exceeds u32::MAX"))?;
        let entry = WalFixedCounts {
            metric: metric.to_owned(),
            spec: SchemaOrPlacementSpec::Routing { experts },
            placement,
            counts,
        };
        self.inner.log_fixed_counts(step, time_ms, &[entry]).map_err(to_py_err)
    }

    /// Appends a batch of MoE expert routing counts (e.g. all 48 layers) at `step` in one WAL frame.
    #[pyo3(signature = (step, items, *, time_ms = None))]
    fn log_routing_batch(
        &self,
        step: i64,
        items: Vec<(String, Vec<u64>, Option<Vec<u32>>)>,
        time_ms: Option<i64>,
    ) -> PyResult<u64> {
        let mut entries = Vec::with_capacity(items.len());
        for (metric, counts, placement) in items {
            let experts = u32::try_from(counts.len())
                .map_err(|_| InvalidArgumentError::new_err("routing counts length exceeds u32::MAX"))?;
            entries.push(WalFixedCounts {
                metric,
                spec: SchemaOrPlacementSpec::Routing { experts },
                placement,
                counts,
            });
        }
        self.inner.log_fixed_counts(step, time_ms, &entries).map_err(to_py_err)
    }

    /// Spools a JSON-serialized `TraceUpload` via WAL v2 (auto-attaching local GPU thermals).
    fn log_trace_json(&self, py: Python<'_>, trace_json: &str) -> PyResult<u64> {
        let raw = trace_json.to_owned();
        py.detach(move || {
            let upload: trk_core::trace::TraceUpload = serde_json::from_str(&raw)
                .map_err(|e| ClientError::Invalid(format!("invalid trace_json: {e}")))?;
            self.inner.log_trace(upload)
        })
        .map_err(to_py_err)
    }

    /// Parses raw profiler JSON bytes (Kineto/XProf/TraceML/nsys) off-GIL and spools via WAL v2.
    #[pyo3(signature = (data, step = None, format = "auto", rank = None, source = None))]
    fn import_trace_bytes(
        &self,
        py: Python<'_>,
        data: &[u8],
        step: Option<i64>,
        format: &str,
        rank: Option<i32>,
        source: Option<String>,
    ) -> PyResult<u64> {
        let fmt = trk_core::trace_import::ImportFormat::parse(format)
            .map_err(|e| InvalidArgumentError::new_err(e.to_string()))?;
        let owned = data.to_vec();
        let hint = trk_core::trace_import::RankHint {
            rank_override: rank,
            filename_rank: source.as_deref().and_then(trk_core::trace_import::infer_rank_from_name),
            source,
            ..trk_core::trace_import::RankHint::default()
        };
        py.detach(move || {
            let upload = trk_core::trace_import::import_traces(&[(&owned, hint)], fmt, step)
                .map_err(|e| ClientError::Invalid(e.to_string()))?;
            self.inner.log_trace(upload)
        })
        .map_err(to_py_err)
    }

    /// Spools a JSON-serialized `RolloutUpload` via WAL v2.
    fn log_rollouts_json(&self, py: Python<'_>, rollouts_json: &str) -> PyResult<u64> {
        let raw = rollouts_json.to_owned();
        py.detach(move || {
            let upload: trk_core::rollout::RolloutUpload = serde_json::from_str(&raw)
                .map_err(|e| ClientError::Invalid(format!("invalid rollouts_json: {e}")))?;
            self.inner.log_rollouts(upload)
        })
        .map_err(to_py_err)
    }

    /// Spools secret-redacted console log lines (`stdout`, `stderr`, or `combined`) via WAL v2.
    #[pyo3(signature = (lines, stream = "combined"))]
    fn log_console(&self, py: Python<'_>, lines: Vec<String>, stream: &str) -> PyResult<u64> {
        let parsed = trk_core::console::ConsoleStream::parse(stream)
            .map_err(|e| InvalidArgumentError::new_err(e.to_string()))?;
        py.detach(move || {
            let refs: Vec<&str> = lines.iter().map(String::as_str).collect();
            self.inner.log_console(parsed, &refs)
        })
        .map_err(to_py_err)
    }

    /// Registers an explicit JSON-serialized `MetricSpec` via WAL v2.
    fn define_metric_json(&self, py: Python<'_>, spec_json: &str) -> PyResult<u64> {
        let raw = spec_json.to_owned();
        py.detach(move || {
            let spec: trk_core::MetricSpec = serde_json::from_str(&raw)
                .map_err(|e| ClientError::Invalid(format!("invalid spec_json: {e}")))?;
            self.inner.define_metric(spec)
        })
        .map_err(to_py_err)
    }

    /// Lock-free O(1) cooperative stop check (updated automatically on every background heartbeat).
    fn should_stop(&self) -> bool {
        self.inner.should_stop()
    }

    /// Actively polls the server heartbeat (releasing the GIL) to check cooperative stop status.
    #[pyo3(signature = (timeout_secs = 5.0))]
    fn check_stop(&self, py: Python<'_>, timeout_secs: f64) -> PyResult<bool> {
        let timeout = duration_from_secs(timeout_secs, "timeout_secs")?;
        py.detach(|| self.inner.check_stop(timeout)).map_err(to_py_err)
    }

    /// Waits up to `timeout_secs` for all currently logged records to be acknowledged.
    #[pyo3(signature = (timeout_secs = 10.0))]
    fn flush(&self, py: Python<'_>, timeout_secs: f64) -> PyResult<PySyncStats> {
        let timeout = duration_from_secs(timeout_secs, "timeout_secs")?;
        let stats = py.detach(|| self.inner.flush(timeout)).map_err(to_py_err)?;
        Ok(stats.into())
    }

    /// Drains pending records up to `timeout_secs`, marks the run `finished` when drained, and
    /// stops the background uploader.
    #[pyo3(signature = (timeout_secs = None))]
    fn finish(&self, py: Python<'_>, timeout_secs: Option<f64>) -> PyResult<PySyncStats> {
        let timeout = match timeout_secs {
            Some(s) => duration_from_secs(s, "timeout_secs")?,
            None => self.default_finish_timeout,
        };
        let stats = py.detach(|| self.inner.finish_in_place(timeout)).map_err(to_py_err)?;
        Ok(stats.into())
    }

    /// Drains pending records up to `timeout_secs` and stops the uploader WITHOUT marking `finished`.
    #[pyo3(signature = (timeout_secs = None))]
    fn close(&self, py: Python<'_>, timeout_secs: Option<f64>) -> PyResult<PySyncStats> {
        let timeout = match timeout_secs {
            Some(s) => duration_from_secs(s, "timeout_secs")?,
            None => self.default_finish_timeout,
        };
        let stats = py.detach(|| self.inner.close_in_place(timeout)).map_err(to_py_err)?;
        Ok(stats.into())
    }

    /// Reads local WAL and cursor progress in O(1) without touching the network.
    fn stats(&self) -> PyResult<PySyncStats> {
        Ok(self.inner.stats().map_err(to_py_err)?.into())
    }

    #[getter]
    fn is_closed(&self) -> bool {
        self.inner.is_closed()
    }

    #[getter]
    fn spool_dir(&self) -> String {
        self.inner.spool_dir().to_string_lossy().into_owned()
    }

    #[getter]
    fn project(&self) -> &str {
        self.inner.project()
    }

    #[getter]
    fn run_name(&self) -> &str {
        self.inner.run_name()
    }

    #[getter]
    fn server(&self) -> &str {
        self.inner.server()
    }

    #[getter]
    fn active_attempt_token(&self) -> &str {
        self.inner.active_attempt_token()
    }

    fn __repr__(&self) -> String {
        format!(
            "RunHandle(project={:?}, run_name={:?}, spool_dir={:?}, closed={})",
            self.inner.project(),
            self.inner.run_name(),
            self.inner.spool_dir(),
            self.inner.is_closed(),
        )
    }
}

/// Replays all unacknowledged frames from `spool_dir` (and any `fork-*` children) to `server`.
#[pyfunction]
#[pyo3(signature = (
    spool_dir,
    server = None,
    token = None,
    *,
    max_retries = 3,
    mark_finished = false,
    retry_rejected_metrics = false,
))]
fn sync_spool(
    py: Python<'_>,
    spool_dir: PathBuf,
    server: Option<String>,
    token: Option<String>,
    max_retries: usize,
    mark_finished: bool,
    retry_rejected_metrics: bool,
) -> PyResult<PySyncStats> {
    let opts = SyncOptions { max_retries, mark_finished, retry_rejected_metrics };
    let stats = py
        .detach(|| sync_spool_with_options(&spool_dir, server.as_deref(), token.as_deref(), opts))
        .map_err(to_py_err)?;
    Ok(stats.into())
}

/// Computes the hex-encoded BLAKE3 digest of an in-memory byte buffer.
#[pyfunction]
fn blake3_bytes(py: Python<'_>, data: &[u8]) -> String {
    if data.len() > 64 * 1024 {
        let owned = data.to_vec();
        return py.detach(move || blake3::hash(&owned).to_hex().to_string());
    }
    blake3::hash(data).to_hex().to_string()
}

/// Streams a file from disk (releasing the GIL) and returns `(blake3_hex, byte_size)`.
#[pyfunction]
fn blake3_file(py: Python<'_>, path: PathBuf) -> PyResult<(String, u64)> {
    py.detach(|| {
        let mut f = File::open(&path).map_err(ClientError::Io)?;
        let mut hasher = blake3::Hasher::new();
        let mut buf = [0u8; 64 * 1024];
        let mut total = 0u64;
        loop {
            let n = f.read(&mut buf).map_err(ClientError::Io)?;
            if n == 0 {
                break;
            }
            hasher.update(&buf[..n]);
            total += n as u64;
        }
        Ok((hasher.finalize().to_hex().to_string(), total))
    })
    .map_err(to_py_err)
}

/// Validates a project or run slug against `trk-core` rules (`[A-Za-z0-9._-]{1,128}`, not `.`/`..`).
#[pyfunction]
fn check_slug(kind: &str, value: &str) -> PyResult<()> {
    trk_core::check_slug(kind, value).map_err(|e| InvalidArgumentError::new_err(e.to_string()))
}

/// Normalizes an arbitrary human-readable name into a valid `trk` slug (matching `trk-compat`).
#[pyfunction]
fn normalize_slug(raw: &str) -> String {
    if trk_core::check_slug("", raw).is_ok() && raw != "columns" {
        return raw.to_owned();
    }
    let safe = |c: char| if c.is_ascii_alphanumeric() || "._-".contains(c) { c } else { '-' };
    let readable: String = raw.chars().take(100).map(safe).collect();
    let trimmed = readable.trim_matches('-');
    let prefix = if trimmed.is_empty() || trimmed == "." || trimmed == ".." { "run" } else { trimmed };
    format!("{prefix}-{}", &blake3::hash(raw.as_bytes()).to_hex()[..6])
}

#[pymodule]
fn _native(py: Python<'_>, m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add("__version__", env!("CARGO_PKG_VERSION"))?;
    m.add("TrkError", py.get_type::<TrkError>())?;
    m.add("InvalidArgumentError", py.get_type::<InvalidArgumentError>())?;
    m.add("SpoolLockedError", py.get_type::<SpoolLockedError>())?;
    m.add("SpoolCorruptError", py.get_type::<SpoolCorruptError>())?;
    m.add("ServerError", py.get_type::<ServerError>())?;
    m.add("UploaderError", py.get_type::<UploaderError>())?;
    m.add_class::<PySyncStats>()?;
    m.add_class::<PyRunHandle>()?;
    m.add_function(wrap_pyfunction!(sync_spool, m)?)?;
    m.add_function(wrap_pyfunction!(blake3_bytes, m)?)?;
    m.add_function(wrap_pyfunction!(blake3_file, m)?)?;
    m.add_function(wrap_pyfunction!(check_slug, m)?)?;
    m.add_function(wrap_pyfunction!(normalize_slug, m)?)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalize_slug_produces_valid_slugs() {
        assert_eq!(normalize_slug("my-run_01.a"), "my-run_01.a");
        let spaces = normalize_slug("my experiment 1");
        assert!(trk_core::check_slug("run", &spaces).is_ok());
        assert!(spaces.starts_with("my-experiment-1-"));
        let reserved = normalize_slug("columns");
        assert_ne!(reserved, "columns");
        assert!(trk_core::check_slug("run", &reserved).is_ok());
        let dots = normalize_slug("..");
        assert!(trk_core::check_slug("run", &dots).is_ok());
        let empty = normalize_slug("");
        assert!(trk_core::check_slug("run", &empty).is_ok());
    }
}
