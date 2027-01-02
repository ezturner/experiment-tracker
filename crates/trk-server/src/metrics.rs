//! Zero-dependency Prometheus Text Exposition Format (`0.0.4`) renderer and lock-free HTTP
//! request instrumentation.
//!
//! Cardinality safety: HTTP metrics record only normalized HTTP methods and matched Axum route
//! templates (`MatchedPath`, e.g. `/v1/projects/{project}/runs/{run}/batches`), falling back to
//! `"unmatched"` for unrouted `404`s or static asset fallbacks. Raw URI paths containing project
//! slugs, run names, or upload tokens are never used as metric labels.

use crate::{Shared, routes};
use axum::{
    Router,
    extract::{MatchedPath, Request, State},
    http::{HeaderValue, Method, header::CONTENT_TYPE},
    middleware::Next,
    response::{IntoResponse, Response},
    routing::get,
};
use parking_lot::RwLock;
use std::{
    collections::BTreeMap,
    fmt::Write as _,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering::Relaxed},
    },
    time::{Duration, Instant},
};

/// Standard Prometheus `0.0.4` content type header value.
pub const PROMETHEUS_CONTENT_TYPE: &str = "text/plain; version=0.0.4; charset=utf-8";

/// Defensive upper bound on distinct route templates tracked before collapsing to `"overflow"`.
const MAX_ROUTES: usize = 256;

/// Defensive upper bound on distinct HTTP status series per `(route, method)` (`63` exact numeric
/// status codes plus `1` explicit `status="other"` overflow series, keeping total series `<= 64`).
const MAX_STATUSES_PER_METHOD: usize = 64;
const MAX_REAL_STATUSES_PER_METHOD: usize = MAX_STATUSES_PER_METHOD - 1;

/// Fixed latency histogram upper bounds in nanoseconds (`0.005s` through `10.0s`).
const BUCKET_BOUNDS_NS: [u64; 11] = [
    5_000_000,      // 0.005
    10_000_000,     // 0.01
    25_000_000,     // 0.025
    50_000_000,     // 0.05
    100_000_000,    // 0.1
    250_000_000,    // 0.25
    500_000_000,    // 0.5
    1_000_000_000,  // 1.0
    2_500_000_000,  // 2.5
    5_000_000_000,  // 5.0
    10_000_000_000, // 10.0
];

/// Canonical Prometheus `le` bucket labels corresponding to [`BUCKET_BOUNDS_NS`] plus `+Inf`.
const BUCKET_LABELS: [&str; 12] =
    ["0.005", "0.01", "0.025", "0.05", "0.1", "0.25", "0.5", "1.0", "2.5", "5.0", "10.0", "+Inf"];

/// Normalized HTTP methods in lexicographical order for deterministic rendering and O(1) indexing.
const METHODS: [&str; 8] = ["DELETE", "GET", "HEAD", "OPTIONS", "OTHER", "PATCH", "POST", "PUT"];

fn method_index(method: &Method) -> usize {
    match *method {
        Method::DELETE => 0,
        Method::GET => 1,
        Method::HEAD => 2,
        Method::OPTIONS => 3,
        Method::PATCH => 5,
        Method::POST => 6,
        Method::PUT => 7,
        _ => 4, // OTHER
    }
}

/// Lock-free fixed-bucket latency histogram storing non-cumulative per-bucket counts and
/// `10 ns`-granularity duration ticks (`5,849` cumulative years before `u64` wrap).
#[derive(Default)]
struct LatencyHistogram {
    buckets: [AtomicU64; 12],
    ticks_10ns: AtomicU64,
}

impl LatencyHistogram {
    fn observe(&self, duration: Duration) {
        let nanos = u64::try_from(duration.as_nanos()).unwrap_or(u64::MAX);
        let idx = BUCKET_BOUNDS_NS.partition_point(|&bound| nanos > bound);
        self.buckets[idx].fetch_add(1, Relaxed);
        let ticks = u64::try_from(duration.as_nanos() / 10).unwrap_or(u64::MAX);
        self.ticks_10ns.fetch_add(ticks, Relaxed);
    }

    /// Snapshots cumulative bucket counts (`cumulative[11]` is total `_count`) and `_sum` seconds.
    /// Accumulating non-cumulative buckets during scrape guarantees monotonic `le` buckets and
    /// `le="+Inf" == _count` without locking writers.
    fn snapshot(&self) -> Option<([u64; 12], f64)> {
        let mut cumulative = [0u64; 12];
        let mut running = 0u64;
        for (slot, atomic) in cumulative.iter_mut().zip(&self.buckets) {
            running = running.saturating_add(atomic.load(Relaxed));
            *slot = running;
        }
        if running == 0 {
            return None;
        }
        let sum_seconds = self.ticks_10ns.load(Relaxed) as f64 * 1e-8;
        Some((cumulative, sum_seconds))
    }
}

#[derive(Default)]
struct MethodMetrics {
    statuses: RwLock<BTreeMap<u16, Arc<AtomicU64>>>,
    overflow_status: AtomicU64,
    histogram: LatencyHistogram,
}

impl MethodMetrics {
    fn record(&self, status: u16, duration: Duration) {
        self.histogram.observe(duration);
        {
            let read = self.statuses.read();
            if let Some(counter) = read.get(&status) {
                counter.fetch_add(1, Relaxed);
                return;
            }
            if read.len() >= MAX_REAL_STATUSES_PER_METHOD {
                self.overflow_status.fetch_add(1, Relaxed);
                return;
            }
        }
        let mut map = self.statuses.write();
        if let Some(counter) = map.get(&status) {
            counter.fetch_add(1, Relaxed);
            return;
        }
        if map.len() < MAX_REAL_STATUSES_PER_METHOD {
            map.insert(status, Arc::new(AtomicU64::new(1)));
        } else {
            self.overflow_status.fetch_add(1, Relaxed);
        }
    }
}

#[derive(Default)]
struct RouteMetrics {
    methods: [MethodMetrics; 8],
}

/// Bounded, lock-free-hot-path registry of HTTP request counters and latency histograms.
pub struct HttpMetrics {
    routes: RwLock<BTreeMap<Box<str>, Arc<RouteMetrics>>>,
    overflow_route: Arc<RouteMetrics>,
}

impl Default for HttpMetrics {
    fn default() -> Self {
        Self::new()
    }
}

impl HttpMetrics {
    pub fn new() -> Self {
        Self { routes: RwLock::new(BTreeMap::new()), overflow_route: Arc::default() }
    }

    pub fn observe(&self, method: &Method, route: &str, status: u16, duration: Duration) {
        let m_idx = method_index(method);
        if let Some(rm) = self.routes.read().get(route) {
            rm.methods[m_idx].record(status, duration);
            return;
        }
        let rm = {
            let mut routes = self.routes.write();
            if let Some(existing) = routes.get(route) {
                existing.clone()
            } else if routes.len() < MAX_ROUTES {
                let created = Arc::new(RouteMetrics::default());
                routes.insert(route.into(), created.clone());
                created
            } else {
                self.overflow_route.clone()
            }
        };
        rm.methods[m_idx].record(status, duration);
    }
}

/// Axum middleware recording HTTP request count and duration using matched route templates only.
pub async fn track(State(app): State<Shared>, request: Request, next: Next) -> Response {
    let start = Instant::now();
    let method = request.method().clone();
    let route: String = match request.extensions().get::<MatchedPath>() {
        Some(matched) => matched.as_str().to_owned(),
        None => "unmatched".to_owned(),
    };
    let response = next.run(request).await;
    app.http_metrics.observe(&method, &route, response.status().as_u16(), start.elapsed());
    response
}

/// Dedicated internal-only metrics router (`--metrics-listen`), serving strictly `GET /metrics`.
pub fn router(state: Shared) -> Router {
    Router::new()
        .route("/metrics", get(scrape))
        .fallback(routes::not_found)
        .method_not_allowed_fallback(routes::wrong_method)
        .with_state(state)
}

/// Handler for `GET /metrics`.
pub async fn scrape(State(app): State<Shared>) -> Response {
    let body = render(&app);
    ([(CONTENT_TYPE, HeaderValue::from_static(PROMETHEUS_CONTENT_TYPE))], body).into_response()
}

fn push_escaped_help(out: &mut String, s: &str) {
    for ch in s.chars() {
        match ch {
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            _ => out.push(ch),
        }
    }
}

fn push_escaped_label(out: &mut String, s: &str) {
    for ch in s.chars() {
        match ch {
            '\\' => out.push_str("\\\\"),
            '"' => out.push_str("\\\""),
            '\n' => out.push_str("\\n"),
            _ => out.push(ch),
        }
    }
}

fn push_f64(out: &mut String, v: f64) {
    if v.is_nan() {
        out.push_str("NaN");
    } else if v.is_infinite() {
        out.push_str(if v.is_sign_positive() { "+Inf" } else { "-Inf" });
    } else {
        let _ = write!(out, "{v}");
    }
}

fn write_header(out: &mut String, name: &str, kind: &str, help: &str) {
    out.push_str("# HELP ");
    out.push_str(name);
    out.push(' ');
    push_escaped_help(out, help);
    out.push('\n');
    out.push_str("# TYPE ");
    out.push_str(name);
    out.push(' ');
    out.push_str(kind);
    out.push('\n');
}

fn write_u64_metric(out: &mut String, name: &str, kind: &str, help: &str, value: u64) {
    write_header(out, name, kind, help);
    let _ = writeln!(out, "{name} {value}");
}

fn render_http_metrics(out: &mut String, http_metrics: &HttpMetrics) {
    let route_snapshot: Vec<(String, Arc<RouteMetrics>)> = {
        let guard = http_metrics.routes.read();
        let mut list: Vec<(String, Arc<RouteMetrics>)> =
            guard.iter().map(|(k, v)| (k.as_ref().to_owned(), v.clone())).collect();
        // Include overflow bucket in deterministic alphabetical position if it was ever hit.
        let overflow_used = http_metrics
            .overflow_route
            .methods
            .iter()
            .any(|m| !m.statuses.read().is_empty() || m.overflow_status.load(Relaxed) > 0);
        if overflow_used {
            list.push(("overflow".to_owned(), http_metrics.overflow_route.clone()));
            list.sort_by(|a, b| a.0.cmp(&b.0));
        }
        list
    };

    write_header(
        out,
        "trk_http_requests_total",
        "counter",
        "Total HTTP requests handled, labeled by normalized method, matched route template, and status code.",
    );
    for (m_idx, method) in METHODS.iter().enumerate() {
        for (route, rm) in &route_snapshot {
            let statuses: Vec<(u16, u64)> = rm.methods[m_idx]
                .statuses
                .read()
                .iter()
                .map(|(&code, cnt)| (code, cnt.load(Relaxed)))
                .filter(|&(_, cnt)| cnt > 0)
                .collect();
            for (status, count) in statuses {
                out.push_str("trk_http_requests_total{method=\"");
                push_escaped_label(out, method);
                out.push_str("\",route=\"");
                push_escaped_label(out, route);
                let _ = writeln!(out, "\",status=\"{status}\"}} {count}");
            }
            let overflow_count = rm.methods[m_idx].overflow_status.load(Relaxed);
            if overflow_count > 0 {
                out.push_str("trk_http_requests_total{method=\"");
                push_escaped_label(out, method);
                out.push_str("\",route=\"");
                push_escaped_label(out, route);
                let _ = writeln!(out, "\",status=\"other\"}} {overflow_count}");
            }
        }
    }

    write_header(
        out,
        "trk_http_request_duration_seconds",
        "histogram",
        "HTTP request latency distribution in seconds by normalized method and matched route template.",
    );
    for (m_idx, method) in METHODS.iter().enumerate() {
        for (route, rm) in &route_snapshot {
            let Some((buckets, sum)) = rm.methods[m_idx].histogram.snapshot() else {
                continue;
            };
            for (le, &cum_count) in BUCKET_LABELS.iter().zip(&buckets) {
                out.push_str("trk_http_request_duration_seconds_bucket{method=\"");
                push_escaped_label(out, method);
                out.push_str("\",route=\"");
                push_escaped_label(out, route);
                let _ = writeln!(out, "\",le=\"{le}\"}} {cum_count}");
            }
            out.push_str("trk_http_request_duration_seconds_sum{method=\"");
            push_escaped_label(out, method);
            out.push_str("\",route=\"");
            push_escaped_label(out, route);
            out.push_str("\"} ");
            push_f64(out, sum);
            out.push('\n');

            out.push_str("trk_http_request_duration_seconds_count{method=\"");
            push_escaped_label(out, method);
            out.push_str("\",route=\"");
            push_escaped_label(out, route);
            let _ = writeln!(out, "\"}} {}", buckets[11]);
        }
    }
}

/// Renders all server, query, SSE watch, semaphore, and storage engine metrics in Prometheus
/// Text Exposition Format `0.0.4`.
pub fn render(app: &Shared) -> String {
    let mut out = String::with_capacity(8192);
    let load = |n: &AtomicU64| n.load(Relaxed);

    // 1. Build & process runtime info
    write_header(&mut out, "trk_build_info", "gauge", "Static build and storage mode metadata for this trk server.");
    out.push_str("trk_build_info{version=\"");
    push_escaped_label(&mut out, env!("CARGO_PKG_VERSION"));
    out.push_str("\",mode=\"");
    push_escaped_label(&mut out, app.store.mode.as_str());
    out.push_str("\"} 1\n");

    write_header(
        &mut out,
        "trk_uptime_seconds",
        "gauge",
        "Time elapsed since this server instance started, in seconds.",
    );
    out.push_str("trk_uptime_seconds ");
    push_f64(&mut out, app.started.elapsed().as_secs_f64());
    out.push('\n');

    // 2. HTTP request counters & latency histograms (snapshot route map once for deterministic output)
    render_http_metrics(&mut out, &app.http_metrics);

    // 3. Query singleflight & result cache metrics
    let q = &app.queries;
    write_u64_metric(
        &mut out,
        "trk_queries_computed_total",
        "counter",
        "Total metric queries executed against storage rather than satisfied from cache or singleflight.",
        load(&q.computed),
    );
    write_u64_metric(
        &mut out,
        "trk_queries_joined_total",
        "counter",
        "Total metric queries coalesced onto an identical in-flight leader computation.",
        load(&q.joined),
    );
    write_u64_metric(
        &mut out,
        "trk_queries_cached_total",
        "counter",
        "Total metric queries served directly from the in-memory result cache.",
        load(&q.hits),
    );
    write_u64_metric(
        &mut out,
        "trk_queries_listed_total",
        "counter",
        "Total run metric-catalog listings performed on contents cache misses.",
        load(&app.store.listed),
    );
    write_u64_metric(
        &mut out,
        "trk_query_cache_bytes",
        "gauge",
        "Current weighted memory footprint of cached Arrow IPC query results, in bytes.",
        q.cached_bytes(),
    );

    // 4. SSE watch control-plane metrics
    let w = &app.watch_stats;
    write_u64_metric(
        &mut out,
        "trk_watch_active_streams",
        "gauge",
        "Number of currently open SSE watch and run-stream connections.",
        load(&w.active),
    );
    write_u64_metric(
        &mut out,
        "trk_watch_events_sent_total",
        "counter",
        "Total SSE control-plane events delivered across all watch streams.",
        load(&w.events_sent),
    );
    write_u64_metric(
        &mut out,
        "trk_watch_ticks_sent_total",
        "counter",
        "Total RunTick invalidation events delivered over SSE watch streams.",
        load(&w.ticks_sent),
    );
    write_u64_metric(
        &mut out,
        "trk_watch_fleet_patches_sent_total",
        "counter",
        "Total FleetPatch delta events delivered over SSE watch streams.",
        load(&w.fleet_patches_sent),
    );
    write_u64_metric(
        &mut out,
        "trk_watch_lagged_total",
        "counter",
        "Total internal broadcast channel lag recoveries on SSE watch streams.",
        load(&w.lagged),
    );

    // 5. Storage engine metrics
    let e = app.store.metrics.stats();
    write_u64_metric(
        &mut out,
        "trk_engine_hot_runs",
        "gauge",
        "Number of runs currently resident in the engine's hot working set.",
        e.hot_runs as u64,
    );
    write_u64_metric(
        &mut out,
        "trk_engine_live_bytes",
        "gauge",
        "Current unsealed in-memory live ring usage, in bytes.",
        e.live_bytes as u64,
    );
    write_u64_metric(
        &mut out,
        "trk_engine_live_ring_capacity_bytes",
        "gauge",
        "Configured maximum capacity of the unsealed in-memory live ring, in bytes.",
        app.live_ring_capacity_bytes,
    );
    write_u64_metric(
        &mut out,
        "trk_engine_wal_bytes",
        "gauge",
        "Total size of active local write-ahead log files on disk, in bytes.",
        e.wal_bytes,
    );
    write_u64_metric(
        &mut out,
        "trk_engine_wal_files",
        "gauge",
        "Number of active local write-ahead log segment files on disk.",
        e.wal_files as u64,
    );
    write_u64_metric(
        &mut out,
        "trk_engine_batches_total",
        "counter",
        "Total metric batches appended to the storage engine.",
        e.batches,
    );
    write_u64_metric(
        &mut out,
        "trk_engine_points_total",
        "counter",
        "Total scalar data points appended to the storage engine.",
        e.points,
    );
    write_u64_metric(
        &mut out,
        "trk_engine_group_commits_total",
        "counter",
        "Total WAL group-commit flushes completed by the storage engine.",
        e.group_commits,
    );
    write_u64_metric(
        &mut out,
        "trk_engine_seals_total",
        "counter",
        "Total live-tail seal operations writing immutable Parquet segments.",
        e.seals,
    );
    write_u64_metric(
        &mut out,
        "trk_engine_compactions_total",
        "counter",
        "Total background segment compactions completed by the storage engine.",
        e.compactions,
    );
    write_u64_metric(
        &mut out,
        "trk_engine_range_reads_total",
        "counter",
        "Total byte-range read operations issued against local or object segment storage.",
        e.range_reads,
    );
    write_u64_metric(
        &mut out,
        "trk_engine_range_bytes_total",
        "counter",
        "Total bytes read via range requests from local or object segment storage.",
        e.range_bytes,
    );
    write_u64_metric(
        &mut out,
        "trk_engine_tile_cache_bytes",
        "gauge",
        "Current weighted memory usage of decoded metric tiles in cache, in bytes.",
        e.tile_cache_bytes,
    );

    // Phase 3a-1 (`P3a-1` persistent NVMe block cache) extension point:
    // Once `CachedBlobStore` / `EngineStats` exposes NVMe block-cache counters, emit:
    //   - `trk_engine_nvme_cache_bytes` (gauge)
    //   - `trk_engine_nvme_cache_hits_total` / `trk_engine_nvme_cache_misses_total` (counters)
    //   - `trk_engine_nvme_cache_enospc_total` (counter)
    //   - `trk_engine_nvme_cache_corrupt_evictions_total` (counter)

    // 6. Admission control semaphores
    write_u64_metric(
        &mut out,
        "trk_ingest_permits_available",
        "gauge",
        "Available concurrency permits in the batch ingest admission semaphore.",
        app.ingest.available_permits() as u64,
    );
    write_u64_metric(
        &mut out,
        "trk_watch_permits_available",
        "gauge",
        "Available concurrency permits in the SSE watch stream admission semaphore.",
        app.watch_slots.available_permits() as u64,
    );

    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn label_and_help_escaping_follows_prometheus_0_0_4() {
        let mut out = String::new();
        push_escaped_label(&mut out, "a\\b\"c\nd");
        assert_eq!(out, r#"a\\b\"c\nd"#);

        let mut help = String::new();
        push_escaped_help(&mut help, "line1\\tail\nline2\"quoted\"");
        assert_eq!(help, r#"line1\\tail\nline2"quoted""#);
    }

    #[test]
    fn histogram_buckets_accumulate_monotonically() {
        let h = LatencyHistogram::default();
        assert!(h.snapshot().is_none());

        h.observe(Duration::from_millis(5)); // <= 0.005 (idx 0)
        h.observe(Duration::from_millis(120)); // <= 0.25 (idx 5)
        h.observe(Duration::from_secs(25)); // +Inf (idx 11)

        let (buckets, sum) = h.snapshot().unwrap();
        assert_eq!(buckets, [1, 1, 1, 1, 1, 2, 2, 2, 2, 2, 2, 3]);
        assert!((sum - 25.125).abs() < 1e-6, "unexpected sum: {sum}");
    }

    #[test]
    fn route_and_method_maps_remain_bounded() {
        let m = HttpMetrics::new();
        for i in 0..(MAX_ROUTES + 32) {
            let route = format!("/v1/route-{i}");
            m.observe(&Method::GET, &route, 200, Duration::from_micros(100));
        }
        assert_eq!(m.routes.read().len(), MAX_ROUTES);
        let overflow_count = m.overflow_route.methods[1].statuses.read().get(&200).unwrap().load(Relaxed);
        assert_eq!(overflow_count, 32);

        // Arbitrary non-standard HTTP verbs normalize to OTHER rather than growing cardinality.
        let custom = Method::from_bytes(b"PURGE_CUSTOM").unwrap();
        m.observe(&custom, "/v1/route-0", 200, Duration::from_micros(50));
        let rm = m.routes.read().get("/v1/route-0").cloned().unwrap();
        assert_eq!(rm.methods[4].statuses.read().get(&200).unwrap().load(Relaxed), 1);
    }

    #[test]
    fn status_codes_cap_strictly_at_64_series_and_route_overflow_to_other() {
        let m = HttpMetrics::new();
        // Record 120 distinct status codes on the same (method, route).
        for code in 100..220u16 {
            m.observe(&Method::POST, "/v1/projects/{project}/runs", code, Duration::from_micros(25));
        }
        // Repeat both an in-cap status and an overflow status to verify steady-state increments.
        m.observe(&Method::POST, "/v1/projects/{project}/runs", 100, Duration::from_micros(25));
        m.observe(&Method::POST, "/v1/projects/{project}/runs", 599, Duration::from_micros(25));

        let rm = m.routes.read().get("/v1/projects/{project}/runs").cloned().unwrap();
        let post = &rm.methods[6]; // POST
        let real_len = post.statuses.read().len();
        assert_eq!(real_len, MAX_REAL_STATUSES_PER_METHOD, "expected 63 exact status entries");
        assert!(real_len < MAX_STATUSES_PER_METHOD, "real status slots must leave room for overflow series");
        assert_eq!(post.statuses.read().get(&100).unwrap().load(Relaxed), 2);
        // Codes 100..163 (63 codes) take the real slots; codes 163..220 (57 codes) + 599 (1) go to `other` (58).
        assert!(!post.statuses.read().contains_key(&163));
        assert!(!post.statuses.read().contains_key(&599));
        assert_eq!(post.overflow_status.load(Relaxed), 58);

        let mut rendered = String::new();
        render_http_metrics(&mut rendered, &m);
        let total_status_lines = rendered.lines().filter(|l| l.starts_with("trk_http_requests_total{")).count();
        assert_eq!(total_status_lines, MAX_STATUSES_PER_METHOD, "emitted status lines must cap strictly at 64");
        assert!(
            rendered.contains(
                "trk_http_requests_total{method=\"POST\",route=\"/v1/projects/{project}/runs\",status=\"other\"} 58\n"
            ),
            "missing status=\"other\" overflow line:\n{rendered}"
        );
    }
}
