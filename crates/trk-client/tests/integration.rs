//! End-to-end integration tests for `trk-client` against a real in-process `trk-server`.

use arrow_array::{
    Array, RecordBatch,
    cast::AsArray,
    types::{Float64Type, Int64Type},
};
use axum::{
    Router,
    body::Body,
    extract::State,
    http::{HeaderValue, Request, StatusCode, header},
    response::{IntoResponse, Response},
    routing::any,
};
use serde_json::{Value, json};
use std::{
    fs::OpenOptions,
    io::Write,
    net::{SocketAddr, TcpListener as StdTcpListener},
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};
use tokio::net::TcpListener;
use trk_client::{ClientConfig, RunHandle, SyncOptions, sync_spool, sync_spool_with_options};
use trk_server::{Options, Running, start};
use trk_store::{Mode, StoreConfig};

async fn start_server(token: Option<String>) -> (tempfile::TempDir, Running, String) {
    let dir = tempfile::tempdir().unwrap();
    let cfg = StoreConfig::new(Mode::File, dir.path().join("store"));
    let opts = Options { listen: SocketAddr::from(([127, 0, 0, 1], 0)), token, ..Options::default() };
    let running = start(cfg, opts).await.unwrap();
    let url = format!("http://{}", running.addr);
    (dir, running, url)
}

fn unused_local_url() -> String {
    let listener = StdTcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    drop(listener);
    format!("http://{addr}")
}

async fn http_get_json(url: &str, token: Option<&str>) -> Value {
    let client = reqwest::Client::new();
    let mut req = client.get(url);
    if let Some(tok) = token {
        req = req.header(header::AUTHORIZATION, format!("Bearer {tok}"));
    }
    let resp = req.send().await.unwrap();
    assert!(resp.status().is_success(), "GET {url}: {}", resp.status());
    resp.json().await.unwrap()
}

async fn sql_json(base: &str, token: Option<&str>, project: &str, run: &str, sql: &str) -> Value {
    let client = reqwest::Client::new();
    let mut req = client
        .post(format!("{base}/v1/query/sql"))
        .header(header::ACCEPT, "application/json")
        .json(&json!({ "project": project, "run": run, "sql": sql }));
    if let Some(tok) = token {
        req = req.header(header::AUTHORIZATION, format!("Bearer {tok}"));
    }
    let resp = req.send().await.unwrap();
    assert!(resp.status().is_success(), "SQL failed: {}", resp.text().await.unwrap());
    resp.json().await.unwrap()
}

async fn scan_metric(base: &str, token: Option<&str>, project: &str, run: &str, metric: &str) -> RecordBatch {
    let client = reqwest::Client::new();
    let mut req = client
        .post(format!("{base}/v1/projects/{project}/runs/{run}/query"))
        .json(&json!({ "kind": "scan", "metric": metric }));
    if let Some(tok) = token {
        req = req.header(header::AUTHORIZATION, format!("Bearer {tok}"));
    }
    let resp = req.send().await.unwrap();
    assert!(resp.status().is_success(), "scan failed: {}", resp.text().await.unwrap());
    let bytes = resp.bytes().await.unwrap();
    trk_core::ipc::read_file(&bytes).unwrap().0
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn end_to_end_logging_and_query_verification() {
    let token = "trk-client-test-secret-token-1234";
    let (_store_dir, server, base) = start_server(Some(token.into())).await;
    let spool = tempfile::tempdir().unwrap();

    let mut cfg = ClientConfig::new(&base, "e2e-proj", "run-alpha", spool.path());
    cfg.token = Some(token.into());
    cfg.max_batch_points = 60;
    cfg.flush_interval = Duration::from_millis(100);
    cfg.group = Some("sweep-a".into());
    cfg.tags = vec!["rust".into(), "client".into()];
    cfg.config = json!({ "lr": 3e-4, "batch_size": 512 });

    let handle = RunHandle::open(cfg).unwrap();
    for step in 0..120i64 {
        let loss = match step {
            50 => f64::NAN,
            75 => f64::INFINITY,
            _ => 10.0 - (step as f64) * 0.05,
        };
        let acc = (step as f64) / 120.0;
        let grad_norm = 1.0 + (step as f64) * 0.01;
        let seq = handle.log(step, &[("loss", loss), ("acc", acc), ("grad_norm", grad_norm)]).unwrap();
        assert_eq!(seq, (step + 1) as u64);
    }
    let wall_seq = handle.log_wall_time(1_700_000_000_500, &[("gpu/temp", 68.5)]).unwrap();
    assert_eq!(wall_seq, 121);

    // Explicit flush drains all pending records without finishing the run yet.
    let flushed = handle.flush(Duration::from_secs(10)).unwrap();
    assert!(flushed.is_drained(), "{flushed:?}");
    assert!(!flushed.run_finished);
    assert_eq!(flushed.acked_seq, 121);

    let stats = handle.finish(Duration::from_secs(10)).unwrap();
    assert!(stats.is_drained(), "{stats:?}");
    assert!(stats.run_finished, "{stats:?}");
    assert_eq!(stats.acked_seq, 121);
    assert_eq!(stats.latest_seq, 121);
    assert_eq!(stats.uploaded_records, 121);
    assert_eq!(stats.uploaded_points, 120 * 3 + 1);
    assert_eq!(stats.duplicates, 0);

    // Verify run metadata and metric counts via REST detail endpoint.
    let detail = http_get_json(&format!("{base}/v1/projects/e2e-proj/runs/run-alpha"), Some(token)).await;
    assert_eq!(detail["run"]["state"], "finished");
    assert_eq!(detail["run"]["group"], "sweep-a");
    assert_eq!(detail["run"]["tags"], json!(["rust", "client"]));
    assert_eq!(detail["run"]["config"]["batch_size"], 512);

    let metrics = detail["metrics"].as_array().unwrap();
    let find_metric = |name: &str| metrics.iter().find(|m| m["name"] == name).unwrap();
    let loss_info = find_metric("loss");
    assert_eq!(loss_info["samples"], 120);
    assert_eq!(loss_info["nan_count"], 1);
    assert_eq!(loss_info["first"], 0);
    assert_eq!(loss_info["last"], 119);
    assert_eq!(find_metric("acc")["samples"], 120);
    assert_eq!(find_metric("grad_norm")["samples"], 120);
    assert_eq!(find_metric("gpu/temp")["samples"], 1);

    // Verify exact values via Arrow scan query AND summary counts via SQL endpoint.
    let batch = scan_metric(&base, Some(token), "e2e-proj", "run-alpha", "loss").await;
    assert_eq!(batch.num_rows(), 120);
    let steps = batch.column_by_name("step").unwrap().as_primitive::<Int64Type>();
    let values = batch.column_by_name("value").unwrap().as_primitive::<Float64Type>();
    let is_nan = batch.column_by_name("is_nan").unwrap().as_boolean();
    assert_eq!(steps.value(0), 0);
    assert!((values.value(0) - 10.0).abs() < 1e-9);
    assert_eq!(steps.value(50), 50);
    assert!(values.is_null(50) && is_nan.value(50));
    assert_eq!(steps.value(75), 75);
    assert_eq!(values.value(75), f64::INFINITY);
    assert_eq!(steps.value(119), 119);
    assert!((values.value(119) - (10.0 - 119.0 * 0.05)).abs() < 1e-9);

    let res = sql_json(
        &base,
        Some(token),
        "e2e-proj",
        "run-alpha",
        "SELECT name, samples, nan_count FROM metrics WHERE name = 'loss'",
    )
    .await;
    assert_eq!(res["rows"][0]["name"], "loss");
    assert_eq!(res["rows"][0]["samples"], 120);
    assert_eq!(res["rows"][0]["nan_count"], 1);

    server.stop().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn offline_logging_and_delayed_sync_zero_duplicates() {
    let dead_url = unused_local_url();
    let spool = tempfile::tempdir().unwrap();

    let mut cfg = ClientConfig::new(&dead_url, "offline-proj", "outage-run", spool.path());
    cfg.flush_interval = Duration::from_millis(200);
    cfg.max_batch_points = 32;
    let handle = RunHandle::open(cfg).unwrap();

    let t0 = Instant::now();
    for step in 0..80i64 {
        let seq = handle.log(step, &[("loss", 4.0 / (step as f64 + 1.0)), ("lr", 1e-4)]).unwrap();
        assert_eq!(seq, (step + 1) as u64);
    }
    let append_elapsed = t0.elapsed();
    assert!(append_elapsed < Duration::from_secs(1), "log() must never block on network; took {append_elapsed:?}");

    // finish() must respect its timeout and never hang training while the server is down.
    let finish_start = Instant::now();
    let stats = handle.finish(Duration::from_millis(250)).unwrap();
    assert!(finish_start.elapsed() < Duration::from_secs(3), "finish() hung past timeout");
    assert!(!stats.is_drained());
    assert!(!stats.run_finished);
    assert_eq!(stats.acked_seq, 0);
    assert_eq!(stats.latest_seq, 80);
    assert!(stats.pending_bytes > 0);

    // Server comes up later; replay via standalone `sync_spool`.
    let (_store_dir, server, live_url) = start_server(None).await;
    let synced = sync_spool(spool.path(), Some(&live_url), None).unwrap();
    assert!(synced.is_drained(), "{synced:?}");
    assert_eq!(synced.acked_seq, 80);
    assert_eq!(synced.uploaded_records, 80);
    assert_eq!(synced.uploaded_points, 160);
    assert_eq!(synced.duplicates, 0);

    // Second sync is a clean no-op.
    let synced2 = sync_spool(spool.path(), Some(&live_url), None).unwrap();
    assert!(synced2.is_drained());
    assert_eq!(synced2.uploaded_records, 0);
    assert_eq!(synced2.acked_seq, 80);

    let detail = http_get_json(&format!("{live_url}/v1/projects/offline-proj/runs/outage-run"), None).await;
    let metrics = detail["metrics"].as_array().unwrap();
    assert_eq!(metrics.iter().find(|m| m["name"] == "loss").unwrap()["samples"], 80);
    assert_eq!(metrics.iter().find(|m| m["name"] == "lr").unwrap()["samples"], 80);

    server.stop().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn background_uploader_retries_503_with_retry_after() {
    let (_store_dir, server, real_base) = start_server(None).await;

    #[derive(Clone)]
    struct FaultProxy {
        target: String,
        remaining_503: Arc<AtomicUsize>,
        injected: Arc<AtomicUsize>,
        client: reqwest::Client,
    }

    async fn forward(State(st): State<FaultProxy>, req: Request<Body>) -> Response {
        let path_q = req.uri().path_and_query().map_or("/", |pq| pq.as_str()).to_owned();
        if path_q.ends_with("/batches")
            && st.remaining_503.try_update(Ordering::SeqCst, Ordering::SeqCst, |v| v.checked_sub(1)).is_ok()
        {
            st.injected.fetch_add(1, Ordering::SeqCst);
            let mut resp = (
                StatusCode::SERVICE_UNAVAILABLE,
                axum::Json(json!({ "error": "Unavailable", "message": "overloaded", "retry_after_ms": 200 })),
            )
                .into_response();
            // Explicit Retry-After header (0 seconds here so test stays fast while exercising parsing).
            resp.headers_mut().insert(header::RETRY_AFTER, HeaderValue::from_static("0"));
            return resp;
        }
        let method = req.method().clone();
        let headers = req.headers().clone();
        let bytes = axum::body::to_bytes(req.into_body(), 16 << 20).await.unwrap();
        let mut out = st.client.request(method, format!("{}{path_q}", st.target)).body(bytes);
        if let Some(ct) = headers.get(header::CONTENT_TYPE) {
            out = out.header(header::CONTENT_TYPE, ct);
        }
        let upstream = out.send().await.unwrap();
        let status = upstream.status();
        let ct = upstream.headers().get(header::CONTENT_TYPE).cloned();
        let body = upstream.bytes().await.unwrap();
        let mut resp = (status, body).into_response();
        if let Some(ct) = ct {
            resp.headers_mut().insert(header::CONTENT_TYPE, ct);
        }
        resp
    }

    let injected = Arc::new(AtomicUsize::new(0));
    let proxy_state = FaultProxy {
        target: real_base.clone(),
        remaining_503: Arc::new(AtomicUsize::new(2)),
        injected: injected.clone(),
        client: reqwest::Client::new(),
    };
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let proxy_addr = listener.local_addr().unwrap();
    let app = Router::new().fallback(any(forward)).with_state(proxy_state);
    let proxy_task = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let spool = tempfile::tempdir().unwrap();
    let mut cfg = ClientConfig::new(format!("http://{proxy_addr}"), "retry-proj", "retry-run", spool.path());
    cfg.flush_interval = Duration::from_millis(50);
    let handle = RunHandle::open(cfg).unwrap();
    for step in 0..25i64 {
        handle.log_point(step, "loss", 2.0 - step as f64 * 0.05).unwrap();
    }
    let stats = handle.finish(Duration::from_secs(10)).unwrap();
    assert!(stats.is_drained(), "{stats:?}");
    assert!(stats.run_finished);
    assert_eq!(injected.load(Ordering::SeqCst), 2, "proxy should have injected two 503 responses");

    let detail = http_get_json(&format!("{real_base}/v1/projects/retry-proj/runs/retry-run"), None).await;
    assert_eq!(detail["run"]["state"], "finished");
    assert_eq!(detail["metrics"].as_array().unwrap()[0]["samples"], 25);

    proxy_task.abort();
    server.stop().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn crash_and_torn_tail_replay_is_idempotent() {
    let (_store_dir, server, live_url) = start_server(None).await;
    let dead_url = unused_local_url();
    let spool = tempfile::tempdir().unwrap();

    // 1. Log 30 records while offline and drop handle (simulating crash before upload).
    {
        let mut cfg = ClientConfig::new(&dead_url, "crash-proj", "crash-run", spool.path());
        cfg.max_batch_points = 20;
        let handle = RunHandle::open(cfg).unwrap();
        for step in 0..30i64 {
            handle.log(step, &[("loss", 3.0 - step as f64 * 0.05), ("lr", 1e-3)]).unwrap();
        }
        // Drop immediately without draining.
    }

    // 2. Append torn/corrupted trailing bytes to `spool.wal` (simulating kill -9 mid-write).
    let wal_file = spool.path().join("spool.wal");
    {
        let mut f = OpenOptions::new().append(true).open(&wal_file).unwrap();
        f.write_all(b"TRKW\xff\x00\x00\x00truncated_mid_write_after_kill_9").unwrap();
    }

    // 3. First `sync_spool` ignores torn tail and uploads all 30 valid records.
    let s1 = sync_spool(spool.path(), Some(&live_url), None).unwrap();
    assert_eq!(s1.acked_seq, 30);
    assert_eq!(s1.uploaded_records, 30);
    assert_eq!(s1.uploaded_points, 60);
    assert_eq!(s1.duplicates, 0);

    // 4. Second `sync_spool` sees cursor is already at the valid end and uploads nothing.
    let s2 = sync_spool(spool.path(), Some(&live_url), None).unwrap();
    assert_eq!(s2.acked_seq, 30);
    assert_eq!(s2.uploaded_records, 0);
    assert_eq!(s2.uploaded_points, 0);

    // 5. Delete `cursor.json` (simulating crash after server ACK but before cursor rename) and
    //    replay a third time: server deduplicates via `(attempt, writer, seq)` + BLAKE3 digest!
    std::fs::remove_file(spool.path().join("cursor.json")).unwrap();
    let s3 = sync_spool_with_options(spool.path(), Some(&live_url), None, SyncOptions::default()).unwrap();
    assert_eq!(s3.acked_seq, 30);
    assert_eq!(s3.uploaded_records, 30);
    assert!(s3.duplicates >= 1, "replayed batches must be recognized as duplicates by server: {s3:?}");

    let sql_before =
        sql_json(&live_url, None, "crash-proj", "crash-run", "SELECT samples FROM metrics WHERE name = 'loss'").await;
    assert_eq!(sql_before["rows"][0]["samples"], 30, "must have zero duplicate samples after replay");

    // 6. Reopen `RunHandle` on the same spool (which still has torn tail bytes on disk!), verify
    //    it truncates the torn tail, logs steps 30..40, and finishes cleanly.
    let mut cfg2 = ClientConfig::new(&live_url, "crash-proj", "crash-run", spool.path());
    cfg2.flush_interval = Duration::from_millis(50);
    let handle2 = RunHandle::open(cfg2).unwrap();
    for step in 30..40i64 {
        let seq = handle2.log(step, &[("loss", 3.0 - step as f64 * 0.05), ("lr", 1e-3)]).unwrap();
        assert_eq!(seq, (step + 1) as u64);
    }
    let finished = handle2.finish(Duration::from_secs(10)).unwrap();
    assert!(finished.is_drained(), "{finished:?}");
    assert!(finished.run_finished);
    assert_eq!(finished.acked_seq, 40);

    let sql_after =
        sql_json(&live_url, None, "crash-proj", "crash-run", "SELECT samples FROM metrics WHERE name = 'loss'").await;
    assert_eq!(sql_after["rows"][0]["samples"], 40);

    server.stop().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn high_throughput_non_blocking_append() {
    let dead_url = unused_local_url();
    let spool = tempfile::tempdir().unwrap();

    let mut cfg = ClientConfig::new(&dead_url, "perf-proj", "fast-run", spool.path());
    cfg.max_batch_points = 4_096;
    let handle = RunHandle::open(cfg).unwrap();

    const RECORDS: i64 = 2_000;
    let start = Instant::now();
    for step in 0..RECORDS {
        let s = step as f64;
        let seq = handle
            .log(step, &[("loss", 5.0 / (s + 1.0)), ("m1", s), ("m2", s * 2.0), ("m3", s * 0.5), ("m4", -s)])
            .unwrap();
        assert_eq!(seq, (step + 1) as u64);
    }
    let elapsed = start.elapsed();
    let per_record_us = elapsed.as_micros() as f64 / RECORDS as f64;
    assert!(
        elapsed < Duration::from_secs(5),
        "2,000 local WAL appends should be fast and non-blocking (took {elapsed:?}, {per_record_us:.1} us/rec)"
    );
    drop(handle);

    // Replay all 10,000 points into a real server and verify exact row count.
    let (_store_dir, server, live_url) = start_server(None).await;
    let stats = sync_spool_with_options(
        spool.path(),
        Some(&live_url),
        None,
        SyncOptions { mark_finished: true, ..SyncOptions::default() },
    )
    .unwrap();
    assert!(stats.is_drained(), "{stats:?}");
    assert!(stats.run_finished);
    assert_eq!(stats.uploaded_records, RECORDS as u64);
    assert_eq!(stats.uploaded_points, (RECORDS * 5) as u64);

    let res = sql_json(&live_url, None, "perf-proj", "fast-run", "SELECT sum(samples) AS total FROM metrics").await;
    assert_eq!(res["rows"][0]["total"], RECORDS * 5);

    server.stop().await.unwrap();
}
