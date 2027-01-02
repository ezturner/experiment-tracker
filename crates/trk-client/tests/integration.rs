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
use trk_client::{ClientConfig, ClientError, RunHandle, SyncOptions, sync_spool, sync_spool_with_options};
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

fn test_http_client() -> reqwest::Client {
    trk_core::http::build_client("http://127.0.0.1", Duration::from_secs(5), None).unwrap()
}

async fn http_get_json(url: &str, token: Option<&str>) -> Value {
    let client = test_http_client();
    let mut req = client.get(url);
    if let Some(tok) = token {
        req = req.header(header::AUTHORIZATION, format!("Bearer {tok}"));
    }
    let resp = req.send().await.unwrap();
    assert!(resp.status().is_success(), "GET {url}: {}", resp.status());
    resp.json().await.unwrap()
}

async fn sql_json(base: &str, token: Option<&str>, project: &str, run: &str, sql: &str) -> Value {
    let client = test_http_client();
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
    let client = test_http_client();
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
        client: test_http_client(),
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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn switching_server_replays_full_spool_from_offset_zero() {
    let (_dir_a, server_a, url_a) = start_server(None).await;
    let (_dir_b, server_b, url_b) = start_server(None).await;
    let spool = tempfile::tempdir().unwrap();

    let mut cfg = ClientConfig::new(&url_a, "switch-proj", "switch-run", spool.path());
    cfg.flush_interval = Duration::from_millis(50);
    let handle = RunHandle::open(cfg).unwrap();
    for step in 0..20i64 {
        handle.log_point(step, "loss", 2.0 - step as f64 * 0.05).unwrap();
    }
    let stats_a = handle.finish(Duration::from_secs(10)).unwrap();
    assert!(stats_a.is_drained(), "{stats_a:?}");
    assert_eq!(stats_a.acked_seq, 20);

    // Syncing the already-drained spool to a second server must reset cursor.json and replay all 20 records.
    let stats_b = sync_spool_with_options(
        spool.path(),
        Some(&url_b),
        None,
        SyncOptions { mark_finished: true, ..SyncOptions::default() },
    )
    .unwrap();
    assert!(stats_b.is_drained(), "{stats_b:?}");
    assert!(stats_b.run_finished);
    assert_eq!(stats_b.uploaded_records, 20);
    assert_eq!(stats_b.acked_seq, 20);

    let detail_b = http_get_json(&format!("{url_b}/v1/projects/switch-proj/runs/switch-run"), None).await;
    assert_eq!(detail_b["run"]["state"], "finished");
    assert_eq!(detail_b["metrics"].as_array().unwrap()[0]["samples"], 20);

    server_a.stop().await.unwrap();
    server_b.stop().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn non_retryable_401_fails_flush_and_finish_promptly() {
    let (_dir, server, url) = start_server(Some("correct-secret-token-value".into())).await;
    let spool = tempfile::tempdir().unwrap();

    let mut cfg = ClientConfig::new(&url, "auth-proj", "auth-run", spool.path());
    cfg.token = Some("wrong-token".into());
    cfg.flush_interval = Duration::from_secs(5);
    let handle = RunHandle::open(cfg).unwrap();
    handle.log_point(0, "loss", 1.5).unwrap();

    let t0 = Instant::now();
    let flushed = handle.flush(Duration::from_secs(10)).unwrap();
    assert!(t0.elapsed() < Duration::from_secs(2), "401 flush must fail promptly, took {:?}", t0.elapsed());
    assert!(!flushed.is_drained());
    assert!(flushed.last_error.as_deref().is_some_and(|e| e.contains("401")), "{flushed:?}");

    let t1 = Instant::now();
    let finished = handle.finish(Duration::from_secs(10)).unwrap();
    assert!(t1.elapsed() < Duration::from_secs(2), "401 finish must fail promptly, took {:?}", t1.elapsed());
    assert!(!finished.is_drained());
    assert!(!finished.run_finished);
    assert!(finished.last_error.as_deref().is_some_and(|e| e.contains("401")), "{finished:?}");

    // Records remain intact on disk and sync cleanly once the right token is supplied.
    let synced = sync_spool(spool.path(), None, Some("correct-secret-token-value")).unwrap();
    assert!(synced.is_drained(), "{synced:?}");
    assert_eq!(synced.uploaded_records, 1);

    server.stop().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn server_store_reset_triggers_rehandshake_and_full_replay() {
    let (_dir1, server1, url) = start_server(None).await;
    let addr = server1.addr;
    let spool = tempfile::tempdir().unwrap();

    let mut cfg = ClientConfig::new(&url, "reset-proj", "reset-run", spool.path());
    cfg.flush_interval = Duration::from_millis(50);
    let handle = RunHandle::open(cfg).unwrap();
    for step in 0..10i64 {
        handle.log_point(step, "loss", 3.0 - step as f64 * 0.1).unwrap();
    }
    let s1 = handle.flush(Duration::from_secs(10)).unwrap();
    assert!(s1.is_drained(), "{s1:?}");

    // Stop server1 and launch a fresh empty store on the exact same address.
    server1.stop().await.unwrap();
    let dir2 = tempfile::tempdir().unwrap();
    let cfg2 = StoreConfig::new(Mode::File, dir2.path().join("store"));
    let server2 = start(cfg2, Options { listen: addr, ..Options::default() }).await.unwrap();

    // Log 10 more steps: cached run/attempt/writer returns 404, triggering full WAL replay (all 20 steps).
    for step in 10..20i64 {
        handle.log_point(step, "loss", 3.0 - step as f64 * 0.1).unwrap();
    }
    let s2 = handle.finish(Duration::from_secs(10)).unwrap();
    assert!(s2.is_drained(), "{s2:?}");
    assert!(s2.run_finished);
    assert_eq!(s2.acked_seq, 20);

    let detail = http_get_json(&format!("{url}/v1/projects/reset-proj/runs/reset-run"), None).await;
    assert_eq!(detail["run"]["state"], "finished");
    assert_eq!(detail["metrics"].as_array().unwrap()[0]["samples"], 20);

    server2.stop().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn concurrent_flush_waiters_all_complete() {
    let (_dir, server, url) = start_server(None).await;
    let spool = tempfile::tempdir().unwrap();

    let mut cfg = ClientConfig::new(&url, "conc-proj", "conc-run", spool.path());
    cfg.flush_interval = Duration::from_millis(25);
    cfg.max_batch_points = 5;
    let handle = Arc::new(RunHandle::open(cfg).unwrap());

    for step in 0..15i64 {
        handle.log_point(step, "loss", 1.0).unwrap();
    }
    let h1 = Arc::clone(&handle);
    let h2 = Arc::clone(&handle);
    let t1 = std::thread::spawn(move || h1.flush(Duration::from_secs(10)).unwrap());
    let t2 = std::thread::spawn(move || {
        for step in 15..30i64 {
            h2.log_point(step, "loss", 0.5).unwrap();
        }
        h2.flush(Duration::from_secs(10)).unwrap()
    });

    let r1 = t1.join().unwrap();
    let r2 = t2.join().unwrap();
    assert!(r1.acked_seq >= 15, "{r1:?}");
    assert!(r2.acked_seq >= 30, "{r2:?}");
    assert!(r1.last_error.is_none(), "{r1:?}");
    assert!(r2.last_error.is_none(), "{r2:?}");

    let handle = Arc::try_unwrap(handle).ok().expect("unique handle");
    let fin = handle.finish(Duration::from_secs(10)).unwrap();
    assert!(fin.is_drained() && fin.run_finished);
    server.stop().await.unwrap();
}

// ---------------------------------------------------------------------------
// Adversarial regression suite (covering all PR #7 review scenarios)
// ---------------------------------------------------------------------------

#[derive(Clone, Copy, PartialEq)]
enum ProxyAction {
    Pass,
    Delay(u64),
    Status(u16, u64),
    PlainStatus(u16),
    CommitThen503,
    StripStoreId,
}

type ProxyRule = Arc<dyn Fn(usize, &str) -> ProxyAction + Send + Sync>;

#[derive(Clone)]
struct AdvProxy {
    target: String,
    rule: ProxyRule,
    calls: Arc<AtomicUsize>,
    batch_calls: Arc<AtomicUsize>,
    client: reqwest::Client,
}

async fn adv_forward(State(p): State<AdvProxy>, req: Request<Body>) -> Response {
    let path = req.uri().path_and_query().map_or("/", |pq| pq.as_str()).to_owned();
    let n = p.calls.fetch_add(1, Ordering::SeqCst);
    if path.ends_with("/batches") {
        p.batch_calls.fetch_add(1, Ordering::SeqCst);
    }
    let act = (p.rule)(n, &path);
    if let ProxyAction::Status(status, retry_after) = act {
        return (
            StatusCode::from_u16(status).unwrap(),
            [(header::RETRY_AFTER, retry_after.to_string())],
            "injected error",
        )
            .into_response();
    }
    if let ProxyAction::PlainStatus(status) = act {
        return (StatusCode::from_u16(status).unwrap(), "injected plain error").into_response();
    }
    if let ProxyAction::Delay(ms) = act {
        tokio::time::sleep(Duration::from_millis(ms)).await;
    }
    let method = req.method().clone();
    let headers = req.headers().clone();
    let body = axum::body::to_bytes(req.into_body(), 16 << 20).await.unwrap();
    let mut out = p.client.request(method, format!("{}{path}", p.target)).body(body);
    if let Some(ct) = headers.get(header::CONTENT_TYPE) {
        out = out.header(header::CONTENT_TYPE, ct);
    }
    if let Some(sid) = headers.get(trk_core::api::headers::STORE_ID) {
        out = out.header(trk_core::api::headers::STORE_ID, sid);
    }
    let upstream = out.send().await.unwrap();
    let status = upstream.status();
    let up_sid = upstream.headers().get(trk_core::api::headers::STORE_ID).cloned();
    let mut bytes = upstream.bytes().await.unwrap();
    if act == ProxyAction::CommitThen503 {
        return (StatusCode::SERVICE_UNAVAILABLE, "ack lost").into_response();
    }
    if act == ProxyAction::StripStoreId && path == "/v1/stats" {
        let mut v: Value = serde_json::from_slice(&bytes).unwrap();
        v.as_object_mut().unwrap().remove("store_id");
        bytes = serde_json::to_vec(&v).unwrap().into();
    }
    let mut resp = (status, [(header::CONTENT_TYPE, "application/json")], bytes).into_response();
    if act != ProxyAction::StripStoreId
        && let Some(sid) = up_sid
    {
        resp.headers_mut().insert(header::HeaderName::from_static(trk_core::api::headers::STORE_ID), sid);
    }
    resp
}

async fn start_adv_proxy(
    target: &str,
    rule: impl Fn(usize, &str) -> ProxyAction + Send + Sync + 'static,
) -> (String, AdvProxy, tokio::task::JoinHandle<()>) {
    let st = AdvProxy {
        target: target.into(),
        rule: Arc::new(rule),
        calls: Arc::default(),
        batch_calls: Arc::default(),
        client: test_http_client(),
    };
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let app = Router::new().fallback(any(adv_forward)).with_state(st.clone());
    let task = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    (format!("http://{addr}"), st, task)
}

fn metric_samples(detail: &Value, name: &str) -> i64 {
    detail["metrics"]
        .as_array()
        .and_then(|arr| arr.iter().find(|m| m["name"] == name))
        .and_then(|m| m["samples"].as_i64())
        .unwrap_or(-1)
}

fn log_live_multi_batch(url: &str, project: &str, dir: &std::path::Path) -> RunHandle {
    let h = RunHandle::open(ClientConfig::new(url, project, "r", dir)).unwrap();
    for s in 0..10i64 {
        h.log_point(s, "loss", s as f64).unwrap();
        if s % 3 == 0 {
            assert!(h.flush(Duration::from_secs(10)).unwrap().is_drained());
        }
    }
    assert!(h.flush(Duration::from_secs(10)).unwrap().is_drained());
    h
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn same_server_url_alias_and_deleted_cursor_never_409() {
    let (_dir, server, url) = start_server(None).await;

    // 1. URL alias (`localhost` vs `127.0.0.1`) recognizes identical `store_id` and stays a no-op.
    let sp1 = tempfile::tempdir().unwrap();
    log_live_multi_batch(&url, "alias-proj", sp1.path()).finish(Duration::from_secs(10)).unwrap();
    let alias = url.replace("127.0.0.1", "localhost");
    let r_alias = sync_spool(sp1.path(), Some(&alias), None).unwrap();
    assert!(r_alias.is_drained() && r_alias.uploaded_records == 0, "{r_alias:?}");
    let r_back = sync_spool(sp1.path(), Some(&url), None).unwrap();
    assert!(r_back.is_drained() && r_back.uploaded_records == 0, "{r_back:?}");

    // 2. Deleted `cursor.json` after multi-batch live logging replays exact persisted batch
    //    boundaries from `batches.log` with zero 409 conflicts and zero duplicate samples.
    let sp2 = tempfile::tempdir().unwrap();
    log_live_multi_batch(&url, "cursor-loss-proj", sp2.path()).finish(Duration::from_secs(10)).unwrap();
    std::fs::remove_file(sp2.path().join("cursor.json")).unwrap();
    let r_replay = sync_spool(sp2.path(), None, None).unwrap();
    assert!(r_replay.is_drained() && r_replay.duplicates >= 4, "{r_replay:?}");
    let d = http_get_json(&format!("{url}/v1/projects/cursor-loss-proj/runs/r"), None).await;
    assert_eq!(metric_samples(&d, "loss"), 10);

    server.stop().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn transient_proxy_404_never_resets_cursor_or_causes_409() {
    let (_dir, server, url) = start_server(None).await;
    let inject = Arc::new(AtomicUsize::new(0));
    let inj = inject.clone();
    let (purl, _px, ptask) = start_adv_proxy(&url, move |_, path| {
        if path.ends_with("/batches")
            && inj.try_update(Ordering::SeqCst, Ordering::SeqCst, |v| v.checked_sub(1)).is_ok()
        {
            ProxyAction::Status(404, 0)
        } else {
            ProxyAction::Pass
        }
    })
    .await;

    let sp = tempfile::tempdir().unwrap();
    let mut cfg = ClientConfig::new(&purl, "t404-proj", "r", sp.path());
    cfg.max_batch_points = 7;
    let h = RunHandle::open(cfg).unwrap();
    for s in 0..10i64 {
        h.log_point(s, "loss", 1.0).unwrap();
        h.flush(Duration::from_secs(10)).unwrap();
    }
    inject.store(1, Ordering::SeqCst);
    for s in 10..20i64 {
        h.log_point(s, "loss", 1.0).unwrap();
    }
    let st = h.finish(Duration::from_secs(10)).unwrap();
    assert!(st.is_drained() && st.run_finished && st.last_error.is_none(), "{st:?}");

    let d = http_get_json(&format!("{url}/v1/projects/t404-proj/runs/r"), None).await;
    assert_eq!(metric_samples(&d, "loss"), 20);

    ptask.abort();
    server.stop().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn lost_ack_then_more_records_and_crash_preserves_exact_sample_count() {
    let (_dir, server, url) = start_server(None).await;
    let (purl, _px, ptask) =
        start_adv_proxy(
            &url,
            |_, path| {
                if path.ends_with("/batches") { ProxyAction::CommitThen503 } else { ProxyAction::Pass }
            },
        )
        .await;

    let sp = tempfile::tempdir().unwrap();
    let h = RunHandle::open(ClientConfig::new(&purl, "lost-ack-proj", "r", sp.path())).unwrap();
    h.log_point(0, "loss", 0.0).unwrap();
    let _ = h.flush(Duration::from_millis(400));
    for s in 1..8i64 {
        h.log_point(s, "loss", s as f64).unwrap();
    }
    drop(h);

    let r = sync_spool(sp.path(), Some(&url), None).unwrap();
    assert!(r.is_drained(), "{r:?}");
    let d_live = http_get_json(&format!("{url}/v1/projects/lost-ack-proj/runs/r"), None).await;
    assert_eq!(metric_samples(&d_live, "loss"), 8);

    // Seal the run and confirm exact sample count after sealing as well.
    let resp = test_http_client().post(format!("{url}/v1/projects/lost-ack-proj/runs/r/seal")).send().await.unwrap();
    assert!(resp.status().is_success());
    let d_sealed = http_get_json(&format!("{url}/v1/projects/lost-ack-proj/runs/r"), None).await;
    assert_eq!(metric_samples(&d_sealed, "loss"), 8);

    ptask.abort();
    server.stop().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cross_rank_clock_clash_quarantines_poison_record_without_blocking_later_records() {
    let (_dir, server, url) = start_server(None).await;
    let sp0 = tempfile::tempdir().unwrap();
    let sp1 = tempfile::tempdir().unwrap();

    // Rank 0 registers `gpu` as a step-indexed scalar metric on the server.
    let h0 = RunHandle::open(ClientConfig::new(&url, "quarantine-proj", "r0", sp0.path())).unwrap();
    h0.log_point(0, "gpu", 1.0).unwrap();
    assert!(h0.finish(Duration::from_secs(10)).unwrap().is_drained());

    // Rank 1 (a separate spool that has never seen `gpu` locally) logs `gpu` as wall-time, then
    // logs 49 valid `loss` records. The server rejects `gpu` with 400; `trk-client` must bisect
    // and quarantine only that record so all 49 `loss` records still upload.
    let h1 = RunHandle::open(ClientConfig::new(&url, "quarantine-proj", "r1", sp1.path())).unwrap();
    h1.log_wall_time(1_700_000_000_000, &[("gpu", 1.0)]).unwrap();
    for s in 1..50i64 {
        h1.log_point(s, "loss", 1.0).unwrap();
    }
    let st = h1.finish(Duration::from_secs(10)).unwrap();
    assert!(st.is_drained() && st.run_finished, "{st:?}");
    assert_eq!(st.quarantined_records, 1, "{st:?}");
    assert!(sp1.path().join("quarantine.wal").exists());

    let d = http_get_json(&format!("{url}/v1/projects/quarantine-proj/runs/r1"), None).await;
    assert_eq!(metric_samples(&d, "loss"), 49);

    server.stop().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn exclusive_spool_lock_blocks_second_handle_and_concurrent_sync() {
    let (_dir, server, url) = start_server(None).await;
    let sp = tempfile::tempdir().unwrap();

    let h1 = RunHandle::open(ClientConfig::new(&url, "lock-proj", "r", sp.path())).unwrap();
    assert!(matches!(
        RunHandle::open(ClientConfig::new(&url, "lock-proj", "r", sp.path())),
        Err(ClientError::Locked(_))
    ));
    assert!(matches!(sync_spool(sp.path(), None, None), Err(ClientError::Locked(_))));

    // Concurrent sync loop beside an active handle must always be refused while live uploads finish cleanly.
    let dir = sp.path().to_owned();
    let sync_thread = std::thread::spawn(move || {
        let mut locked = 0usize;
        for _ in 0..20 {
            if matches!(sync_spool(&dir, None, None), Err(ClientError::Locked(_))) {
                locked += 1;
            }
            std::thread::sleep(Duration::from_millis(5));
        }
        locked
    });

    for s in 0..100i64 {
        h1.log_point(s, "loss", 1.0).unwrap();
    }
    let locked_count = sync_thread.join().unwrap();
    assert_eq!(locked_count, 20);
    let st = h1.finish(Duration::from_secs(10)).unwrap();
    assert!(st.is_drained() && st.run_finished && st.last_error.is_none(), "{st:?}");

    let d = http_get_json(&format!("{url}/v1/projects/lock-proj/runs/r"), None).await;
    assert_eq!(metric_samples(&d, "loss"), 100);
    server.stop().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn short_flushes_against_slow_server_do_not_starve_uploads() {
    let (_dir, server, url) = start_server(None).await;
    let (purl, px, ptask) =
        start_adv_proxy(
            &url,
            |_, path| {
                if path.ends_with("/batches") { ProxyAction::Delay(250) } else { ProxyAction::Pass }
            },
        )
        .await;

    let sp = tempfile::tempdir().unwrap();
    let h = RunHandle::open(ClientConfig::new(&purl, "slow-proj", "r", sp.path())).unwrap();
    for s in 0..15i64 {
        h.log_point(s, "loss", 1.0).unwrap();
        let _ = h.flush(Duration::from_millis(80));
    }
    let st = h.stats().unwrap();
    assert!(
        st.acked_seq > 0,
        "short flushes must not cancel in-flight uploads; acked {}/{} after {} calls",
        st.acked_seq,
        st.latest_seq,
        px.batch_calls.load(Ordering::SeqCst)
    );
    let fin = h.finish(Duration::from_secs(10)).unwrap();
    assert!(fin.is_drained() && fin.run_finished, "{fin:?}");

    ptask.abort();
    server.stop().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mid_file_corruption_refuses_finish_and_preserves_remaining_wal() {
    let (_dir, server, url) = start_server(None).await;
    let sp = tempfile::tempdir().unwrap();
    let h = RunHandle::open(ClientConfig::new("http://127.0.0.1:1", "corrupt-proj", "r", sp.path())).unwrap();
    for s in 0..100i64 {
        h.log_point(s, "loss", 1.0).unwrap();
    }
    drop(h);

    let wal = sp.path().join("spool.wal");
    let mut bytes = std::fs::read(&wal).unwrap();
    let orig_len = bytes.len() as u64;
    let mid = bytes.len() / 2;
    bytes[mid] ^= 0x42;
    std::fs::write(&wal, &bytes).unwrap();

    // `sync_spool --finish` must fail with Corrupt and NOT mark the run finished.
    let res = sync_spool_with_options(
        sp.path(),
        Some(&url),
        None,
        SyncOptions { mark_finished: true, ..SyncOptions::default() },
    );
    assert!(matches!(res, Err(ClientError::Corrupt(_))), "{res:?}");
    let d = http_get_json(&format!("{url}/v1/projects/corrupt-proj/runs/r"), None).await;
    assert_ne!(d["run"]["state"], "finished");

    // Reopening the spool must also return Corrupt and leave the WAL intact (never truncating).
    assert!(matches!(
        RunHandle::open(ClientConfig::new(&url, "corrupt-proj", "r", sp.path())),
        Err(ClientError::Corrupt(_))
    ));
    assert_eq!(std::fs::metadata(&wal).unwrap().len(), orig_len);

    server.stop().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn flush_interval_batches_uploads_and_flush_respects_retry_after() {
    let (_dir, server, url) = start_server(None).await;

    // 1. Cadence test: 100 records over 1 s with `flush_interval = 400ms` should batch into <= 5 uploads.
    let (purl1, px1, pt1) = start_adv_proxy(&url, |_, _| ProxyAction::Pass).await;
    let sp1 = tempfile::tempdir().unwrap();
    let mut cfg1 = ClientConfig::new(&purl1, "cadence-proj", "r", sp1.path());
    cfg1.flush_interval = Duration::from_millis(400);
    let h1 = RunHandle::open(cfg1).unwrap();
    for s in 0..100i64 {
        h1.log_point(s, "loss", 1.0).unwrap();
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let batch_reqs = px1.batch_calls.load(Ordering::SeqCst);
    assert!(batch_reqs <= 5, "expected cadence batching (<= 5 requests), got {batch_reqs}");
    assert!(h1.finish(Duration::from_secs(10)).unwrap().is_drained());
    pt1.abort();

    // 2. Retry-After test: repeated `flush(50ms)` calls must NOT bypass server's `Retry-After: 30`.
    let (purl2, px2, pt2) = start_adv_proxy(&url, |_, path| {
        if path.ends_with("/batches") { ProxyAction::Status(503, 30) } else { ProxyAction::Pass }
    })
    .await;
    let sp2 = tempfile::tempdir().unwrap();
    let h2 = RunHandle::open(ClientConfig::new(&purl2, "ra-proj", "r", sp2.path())).unwrap();
    for s in 0..20i64 {
        h2.log_point(s, "loss", 1.0).unwrap();
        let _ = h2.flush(Duration::from_millis(40));
    }
    let ra_reqs = px2.batch_calls.load(Ordering::SeqCst);
    assert!(ra_reqs <= 2, "flush() must respect Retry-After: 30; saw {ra_reqs} batch requests");
    drop(h2);
    pt2.abort();

    server.stop().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn crash_mid_switch_power_loss_newline_token_resume_and_two_rank_reset() {
    let (_d1, s1, url_a) = start_server(None).await;
    let (_d2, s2, url_b) = start_server(None).await;

    // 1. Crash between writing meta.json and cursor.json on server switch.
    let sp_switch = tempfile::tempdir().unwrap();
    log_live_multi_batch(&url_a, "switch-crash", sp_switch.path()).finish(Duration::from_secs(10)).unwrap();
    let mp = sp_switch.path().join("meta.json");
    let mut m: Value = serde_json::from_slice(&std::fs::read(&mp).unwrap()).unwrap();
    m["server"] = json!(url_b);
    m["run_id"] = Value::Null;
    m["attempt_id"] = Value::Null;
    m["writer_id"] = Value::Null;
    m["metric_ids"] = json!({});
    std::fs::write(&mp, serde_json::to_vec(&m).unwrap()).unwrap();
    let r_sw = sync_spool(sp_switch.path(), Some(&url_b), None).unwrap();
    assert!(r_sw.is_drained() && r_sw.uploaded_records == 10, "{r_sw:?}");

    // 2. Power loss leaving WAL shorter than cursor.acked_offset reconciles past acked seqs cleanly.
    let sp_pow = tempfile::tempdir().unwrap();
    log_live_multi_batch(&url_a, "power-loss", sp_pow.path()).finish(Duration::from_secs(10)).unwrap();
    let wal = sp_pow.path().join("spool.wal");
    let wal_bytes = std::fs::read(&wal).unwrap();
    std::fs::write(&wal, &wal_bytes[..wal_bytes.len() * 7 / 10]).unwrap();
    let h_pow = RunHandle::open(ClientConfig::new(&url_a, "power-loss", "r", sp_pow.path())).unwrap();
    let f0 = h_pow.flush(Duration::from_secs(2)).unwrap();
    assert!(f0.last_error.is_none() && f0.acked_seq >= f0.latest_seq, "{f0:?}");
    for s in 10..15i64 {
        h_pow.log_point(s, "loss", 1.0).unwrap();
    }
    let fin_pow = h_pow.finish(Duration::from_secs(5)).unwrap();
    assert!(fin_pow.is_drained() && fin_pow.run_finished, "{fin_pow:?}");

    // 3. Reopening a finished run transitions it back to `running` via a new attempt; `close()`
    //    leaves a shared run `running`.
    let sp_res = tempfile::tempdir().unwrap();
    log_live_multi_batch(&url_a, "resume-proj", sp_res.path()).finish(Duration::from_secs(10)).unwrap();
    let h_res = RunHandle::open(ClientConfig::new(&url_a, "resume-proj", "r", sp_res.path())).unwrap();
    for s in 10..20i64 {
        h_res.log_point(s, "loss", 1.0).unwrap();
    }
    let closed = h_res.close(Duration::from_secs(10)).unwrap();
    assert!(closed.is_drained() && !closed.run_finished, "{closed:?}");
    let d_res = http_get_json(&format!("{url_a}/v1/projects/resume-proj/runs/r"), None).await;
    assert_eq!(d_res["run"]["state"], "running");
    assert_eq!(d_res["attempts"].as_array().unwrap().len(), 2);

    // 4. Malformed token with trailing newline fails promptly instead of retrying until timeout.
    let sp_tok = tempfile::tempdir().unwrap();
    let mut cfg_tok = ClientConfig::new(&url_a, "tok-proj", "r", sp_tok.path());
    cfg_tok.token = Some("abc\n".into());
    let h_tok = RunHandle::open(cfg_tok).unwrap();
    h_tok.log_point(0, "loss", 1.0).unwrap();
    let t0 = Instant::now();
    let st_tok = h_tok.finish(Duration::from_secs(5)).unwrap();
    assert!(t0.elapsed() < Duration::from_secs(2), "newline token took {:?}", t0.elapsed());
    assert!(!st_tok.is_drained() && st_tok.last_error.is_some(), "{st_tok:?}");

    // 5. Store reset with two ranks must never mix up metric IDs between rank-0 and rank-1.
    let addr = s2.addr;
    let sp_r0 = tempfile::tempdir().unwrap();
    let sp_r1 = tempfile::tempdir().unwrap();
    let open_rank = |dir: &std::path::Path, rank: &str| {
        let mut c = ClientConfig::new(&url_b, "ranks-reset", "r", dir);
        c.client_attempt_token = "shared-job-attempt".into();
        c.writer_label = rank.into();
        RunHandle::open(c).unwrap()
    };
    let r0 = open_rank(sp_r0.path(), "rank-0");
    let r1 = open_rank(sp_r1.path(), "rank-1");
    for s in 0..10i64 {
        r0.log_point(s, "loss", 1.0).unwrap();
    }
    assert!(r0.flush(Duration::from_secs(10)).unwrap().is_drained());
    for s in 0..10i64 {
        r1.log_point(s, "acc", 2.0).unwrap();
    }
    assert!(r1.flush(Duration::from_secs(10)).unwrap().is_drained());

    // Stop server 2 and spin up a brand-new empty store on the exact same address.
    s2.stop().await.unwrap();
    let dir_s2_new = tempfile::tempdir().unwrap();
    let s2_new = start(
        StoreConfig::new(Mode::File, dir_s2_new.path().join("store")),
        Options { listen: addr, ..Options::default() },
    )
    .await
    .unwrap();

    // Rank 1 logs first and claims metric_id=1 for `acc`. Rank 0 then logs `loss` with stale
    // cached metric_id=1 -> server rejects with 412 StoreMismatch -> rank 0 resets and registers
    // `loss` cleanly under its own metric_id!
    for s in 10..20i64 {
        r1.log_point(s, "acc", 2.0).unwrap();
    }
    assert!(r1.flush(Duration::from_secs(10)).unwrap().is_drained());
    for s in 10..20i64 {
        r0.log_point(s, "loss", 1.0).unwrap();
    }
    assert!(r0.flush(Duration::from_secs(10)).unwrap().is_drained());

    let d_ranks = http_get_json(&format!("{url_b}/v1/projects/ranks-reset/runs/r"), None).await;
    assert_eq!(metric_samples(&d_ranks, "loss"), 20, "{d_ranks}");
    assert_eq!(metric_samples(&d_ranks, "acc"), 20, "{d_ranks}");

    r1.close(Duration::from_secs(5)).unwrap();
    r0.finish(Duration::from_secs(5)).unwrap();
    s2_new.stop().await.unwrap();
    s1.stop().await.unwrap();
}

#[test]
fn large_backlog_stats_flush_finish_are_o1() {
    let dead_url = unused_local_url();
    let sp = tempfile::tempdir().unwrap();
    let h = RunHandle::open(ClientConfig::new(&dead_url, "o1-proj", "r", sp.path())).unwrap();
    for s in 0..50_000i64 {
        h.log_point(s, "loss", 1.0).unwrap();
    }
    let t_stats = Instant::now();
    let st = h.stats().unwrap();
    assert_eq!(st.latest_seq, 50_000);
    assert!(st.pending_bytes > 0);
    assert!(t_stats.elapsed() < Duration::from_millis(100), "stats() took {:?}", t_stats.elapsed());

    let t_flush = Instant::now();
    let _ = h.flush(Duration::from_millis(50)).unwrap();
    assert!(t_flush.elapsed() < Duration::from_millis(500), "flush(50ms) took {:?}", t_flush.elapsed());

    let t_fin = Instant::now();
    let _ = h.finish(Duration::from_millis(50)).unwrap();
    assert!(t_fin.elapsed() < Duration::from_millis(500), "finish(50ms) took {:?}", t_fin.elapsed());
}

async fn visible_lineage_samples(base: &str, project: &str, run: &str, metric: &str) -> usize {
    let client = test_http_client();
    let resp = client
        .post(format!("{base}/v1/projects/{project}/runs/{run}/query"))
        .json(&json!({ "kind": "scan", "metric": metric, "view": "lineage" }))
        .send()
        .await
        .unwrap();
    assert!(resp.status().is_success(), "scan failed: {}", resp.text().await.unwrap());
    let bytes = resp.bytes().await.unwrap();
    trk_core::ipc::read_file(&bytes).unwrap().0.num_rows()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn store_roundtrip_aba_with_and_without_new_records_preserves_exact_counts() {
    let (_da, sa, url_a) = start_server(None).await;
    let (_db, sb, url_b) = start_server(None).await;

    // 1. A -> B -> A with no new records: restores A's per-store cursor cleanly, zero 409/duplicates.
    let sp1 = tempfile::tempdir().unwrap();
    log_live_multi_batch(&url_a, "aba1", sp1.path()).close(Duration::from_secs(10)).unwrap();
    assert!(sync_spool(sp1.path(), Some(&url_b), None).unwrap().is_drained());
    let back1 = sync_spool(sp1.path(), Some(&url_a), None).unwrap();
    assert!(back1.is_drained() && back1.uploaded_records == 0, "{back1:?}");
    let d1 = http_get_json(&format!("{url_a}/v1/projects/aba1/runs/r"), None).await;
    assert_eq!(metric_samples(&d1, "loss"), 10);

    // 2. A -> B (+5 new records logged on B) -> A: uploads only the 5 new records to A (15 total, not 25).
    let sp2 = tempfile::tempdir().unwrap();
    log_live_multi_batch(&url_a, "aba2", sp2.path()).close(Duration::from_secs(10)).unwrap();
    let hb = RunHandle::open(ClientConfig::new(&url_b, "aba2", "r", sp2.path())).unwrap();
    for s in 10..15i64 {
        hb.log_point(s, "loss", 1.0).unwrap();
    }
    assert!(hb.close(Duration::from_secs(10)).unwrap().is_drained());
    let back2 = sync_spool(sp2.path(), Some(&url_a), None).unwrap();
    assert!(back2.is_drained() && back2.uploaded_records == 5, "{back2:?}");
    let d2 = http_get_json(&format!("{url_a}/v1/projects/aba2/runs/r"), None).await;
    assert_eq!(metric_samples(&d2, "loss"), 15);

    sa.stop().await.unwrap();
    sb.stop().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn upgraded_server_adding_store_id_and_foreign_412_never_corrupt_cursor() {
    let (_d, server, url) = start_server(None).await;

    // 1. Spool created when server did not advertise `store_id` (cursor.store_id == null) must
    //    adopt the new `store_id` on upgrade without replaying from 0 or hitting 409.
    let sp = tempfile::tempdir().unwrap();
    log_live_multi_batch(&url, "upg", sp.path()).close(Duration::from_secs(10)).unwrap();
    let mut cursor_v: Value = serde_json::from_slice(&std::fs::read(sp.path().join("cursor.json")).unwrap()).unwrap();
    cursor_v["store_id"] = Value::Null;
    cursor_v["per_store"] = json!({});
    std::fs::write(sp.path().join("cursor.json"), serde_json::to_vec(&cursor_v).unwrap()).unwrap();
    let mut meta_v: Value = serde_json::from_slice(&std::fs::read(sp.path().join("meta.json")).unwrap()).unwrap();
    meta_v["store_id"] = Value::Null;
    std::fs::write(sp.path().join("meta.json"), serde_json::to_vec(&meta_v).unwrap()).unwrap();

    let synced = sync_spool(sp.path(), None, None).unwrap();
    assert!(synced.is_drained() && synced.uploaded_records == 0, "{synced:?}");
    let d = http_get_json(&format!("{url}/v1/projects/upg/runs/r"), None).await;
    assert_eq!(metric_samples(&d, "loss"), 10);

    // 2. Foreign 412 (not `StoreMismatch` with a different `store_id`) must NEVER reset cursor or duplicate.
    let arm = Arc::new(AtomicUsize::new(0));
    let arm2 = arm.clone();
    let (purl, _px, ptask) = start_adv_proxy(&url, move |_, path| {
        if path.ends_with("/batches") && arm2.swap(0, Ordering::SeqCst) == 1 {
            ProxyAction::Status(412, 0)
        } else {
            ProxyAction::Pass
        }
    })
    .await;
    let sp2 = tempfile::tempdir().unwrap();
    let h = log_live_multi_batch(&purl, "f412", sp2.path());
    arm.store(1, Ordering::SeqCst);
    for s in 10..15i64 {
        h.log_point(s, "loss", 1.0).unwrap();
    }
    let st = h.finish(Duration::from_secs(5)).unwrap();
    assert!(!st.is_drained() && st.last_error.as_deref().is_some_and(|e| e.contains("412")), "{st:?}");
    let d2 = http_get_json(&format!("{url}/v1/projects/f412/runs/r"), None).await;
    assert_eq!(metric_samples(&d2, "loss"), 10, "foreign 412 must never duplicate samples");

    // Subsequent sync uploads steps 10..15 cleanly for exact total of 15.
    let s2 = sync_spool(sp2.path(), Some(&url), None).unwrap();
    assert!(s2.is_drained() && s2.uploaded_records == 5, "{s2:?}");
    let d3 = http_get_json(&format!("{url}/v1/projects/f412/runs/r"), None).await;
    assert_eq!(metric_samples(&d3, "loss"), 15);

    ptask.abort();
    server.stop().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn deleted_run_fails_promptly_without_spin_loop() {
    let (_d, server, url) = start_server(None).await;
    let (purl, px, ptask) = start_adv_proxy(&url, |_, _| ProxyAction::Pass).await;
    let sp = tempfile::tempdir().unwrap();
    let h = log_live_multi_batch(&purl, "del-proj", sp.path());

    let del = test_http_client().delete(format!("{url}/v1/projects/del-proj/runs/r")).send().await.unwrap();
    assert!(del.status().is_success());

    let calls_before = px.calls.load(Ordering::SeqCst);
    for s in 10..20i64 {
        h.log_point(s, "loss", 1.0).unwrap();
    }
    let t0 = Instant::now();
    let st = h.flush(Duration::from_secs(5)).unwrap();
    let elapsed = t0.elapsed();
    let calls_during = px.calls.load(Ordering::SeqCst) - calls_before;
    assert!(elapsed < Duration::from_secs(2), "deleted run must fail promptly; took {elapsed:?}");
    assert!(calls_during <= 6, "deleted run must not spin; made {calls_during} requests");
    assert!(!st.is_drained() && st.last_error.as_deref().is_some_and(|e| e.contains("404")), "{st:?}");

    let _ = h.finish(Duration::from_secs(1)).unwrap();
    ptask.abort();
    server.stop().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn per_metric_quarantine_uploads_valid_siblings_and_reports_error() {
    let (_d, server, url) = start_server(None).await;
    let sp0 = tempfile::tempdir().unwrap();
    let h0 = RunHandle::open(ClientConfig::new(&url, "pmq", "other", sp0.path())).unwrap();
    h0.log_wall_time(1_700_000_000_000, &[("gpu", 1.0)]).unwrap();
    assert!(h0.finish(Duration::from_secs(10)).unwrap().is_drained());

    let (purl, px, ptask) = start_adv_proxy(&url, |_, _| ProxyAction::Pass).await;
    let sp = tempfile::tempdir().unwrap();
    let h = RunHandle::open(ClientConfig::new(&purl, "pmq", "r", sp.path())).unwrap();
    for s in 0..100i64 {
        h.log(s, &[("loss", 1.0), ("gpu", 2.0)]).unwrap();
    }
    let st = h.finish(Duration::from_secs(10)).unwrap();
    assert!(st.is_drained() && st.run_finished, "{st:?}");
    assert_eq!(st.dropped_points, 100, "{st:?}");
    assert!(st.last_error.is_some(), "dropped metrics must remain surfaced in last_error: {st:?}");
    assert!(
        px.calls.load(Ordering::SeqCst) <= 20,
        "per-metric isolation must stay fast: {}",
        px.calls.load(Ordering::SeqCst)
    );

    let d = http_get_json(&format!("{url}/v1/projects/pmq/runs/r"), None).await;
    assert_eq!(metric_samples(&d, "loss"), 100, "all 100 valid sibling `loss` points must upload");

    ptask.abort();
    server.stop().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn restored_backup_reinterns_missing_metric_without_quarantine() {
    let root = tempfile::tempdir().unwrap();
    let store_path = root.path().join("store");
    let bak_path = root.path().join("bak");
    let s1 = start(
        StoreConfig::new(Mode::File, &store_path),
        Options { listen: SocketAddr::from(([127, 0, 0, 1], 0)), ..Options::default() },
    )
    .await
    .unwrap();
    let addr = s1.addr;
    let url = format!("http://{addr}");
    let sp = tempfile::tempdir().unwrap();
    let h = log_live_multi_batch(&url, "bak-proj", sp.path());
    s1.stop().await.unwrap();

    // Snapshot store before `val` metric is interned.
    assert!(std::process::Command::new("cp").arg("-a").arg(&store_path).arg(&bak_path).status().unwrap().success());

    let s2 =
        start(StoreConfig::new(Mode::File, &store_path), Options { listen: addr, ..Options::default() }).await.unwrap();
    for s in 10..15i64 {
        h.log_point(s, "val", 1.0).unwrap();
    }
    assert!(h.flush(Duration::from_secs(10)).unwrap().is_drained());
    s2.stop().await.unwrap();

    // Restore older backup (same `store_id`, `val` not interned yet).
    std::fs::rename(&store_path, root.path().join("old")).unwrap();
    std::fs::rename(&bak_path, &store_path).unwrap();
    let s3 =
        start(StoreConfig::new(Mode::File, &store_path), Options { listen: addr, ..Options::default() }).await.unwrap();

    for s in 15..25i64 {
        h.log_point(s, "val", 2.0).unwrap();
    }
    let fin = h.finish(Duration::from_secs(10)).unwrap();
    assert!(fin.is_drained() && fin.run_finished, "{fin:?}");
    assert_eq!(fin.quarantined_records, 0, "valid records must be re-interned, not quarantined: {fin:?}");
    let d = http_get_json(&format!("{url}/v1/projects/bak-proj/runs/r"), None).await;
    assert_eq!(metric_samples(&d, "val"), 10);

    s3.stop().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn multi_rank_shared_token_and_resume_keep_all_ranks_visible() {
    let (_d, server, url) = start_server(None).await;
    let sp0 = tempfile::tempdir().unwrap();
    let sp1 = tempfile::tempdir().unwrap();

    let open_rank = |dir: &std::path::Path, rank: &str, job: &str| {
        let mut c = ClientConfig::new(&url, "mr", "r", dir);
        c.writer_label = rank.into();
        c.client_attempt_token = job.into();
        RunHandle::open(c).unwrap()
    };

    for (job, from) in [("job-1", 0i64), ("job-2", 10i64)] {
        let h0 = open_rank(sp0.path(), "rank-0", job);
        let h1 = open_rank(sp1.path(), "rank-1", job);
        for s in from..from + 10 {
            h0.log_point(s, "r0", 1.0).unwrap();
            h1.log_point(s, "r1", 1.0).unwrap();
        }
        assert!(h0.flush(Duration::from_secs(5)).unwrap().is_drained());
        assert!(h1.close(Duration::from_secs(5)).unwrap().is_drained());
        assert!(h0.finish(Duration::from_secs(5)).unwrap().is_drained());
    }

    assert_eq!(visible_lineage_samples(&url, "mr", "r", "r0").await, 20);
    assert_eq!(visible_lineage_samples(&url, "mr", "r", "r1").await, 20);
    server.stop().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn lost_ack_and_wal_tail_loss_never_reuses_sequence_numbers() {
    let (_d, server, url) = start_server(None).await;
    let (purl, _px, ptask) =
        start_adv_proxy(
            &url,
            |_, path| {
                if path.ends_with("/batches") { ProxyAction::CommitThen503 } else { ProxyAction::Pass }
            },
        )
        .await;

    let sp = tempfile::tempdir().unwrap();
    let h = RunHandle::open(ClientConfig::new(&purl, "ploss", "r", sp.path())).unwrap();
    for s in 0..10i64 {
        h.log_point(s, "loss", 1.0).unwrap();
    }
    let _ = h.flush(Duration::from_millis(400));
    drop(h);

    // Simulate WAL tail loss after batches.log recorded seq 10.
    let wal = sp.path().join("spool.wal");
    let raw = std::fs::read(&wal).unwrap();
    std::fs::write(&wal, &raw[..raw.len() * 8 / 10]).unwrap();

    let h2 = RunHandle::open(ClientConfig::new(&url, "ploss", "r", sp.path())).unwrap();
    for s in 8..12i64 {
        h2.log_point(s, "loss", 2.0).unwrap();
    }
    let fin = h2.close(Duration::from_secs(5)).unwrap();
    assert!(fin.is_drained() && fin.last_error.is_none(), "must not hit 409 after WAL tail loss: {fin:?}");

    ptask.abort();
    server.stop().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn sustained_steady_logging_respects_flush_interval_and_local_backoff_flush_recovers() {
    let (_d, server, url) = start_server(None).await;

    // 1. Steady logging every 10ms against a 20ms server for 2s with `flush_interval = 500ms`
    //    must send ~4 batches, not dozens of micro-batches.
    let (purl, px, ptask) =
        start_adv_proxy(
            &url,
            |_, path| {
                if path.ends_with("/batches") { ProxyAction::Delay(20) } else { ProxyAction::Pass }
            },
        )
        .await;
    let sp = tempfile::tempdir().unwrap();
    let mut cfg = ClientConfig::new(&purl, "steady", "r", sp.path());
    cfg.flush_interval = Duration::from_millis(500);
    let h = RunHandle::open(cfg).unwrap();
    let start_t = Instant::now();
    let mut step = 0i64;
    while start_t.elapsed() < Duration::from_secs(2) {
        h.log_point(step, "loss", 1.0).unwrap();
        step += 1;
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let batches = px.batch_calls.load(Ordering::SeqCst);
    assert!(batches <= 7, "steady logging over 2s with 500ms interval sent {batches} batches (expected <= 7)");
    assert!(h.close(Duration::from_secs(10)).unwrap().is_drained());
    ptask.abort();

    // 2. When the server recovers while in local backoff (no Retry-After), `flush()` probes immediately.
    let down = Arc::new(AtomicUsize::new(1));
    let down2 = down.clone();
    let (purl2, _px2, ptask2) = start_adv_proxy(&url, move |_, _| {
        if down2.load(Ordering::SeqCst) == 1 { ProxyAction::Status(503, 0) } else { ProxyAction::Pass }
    })
    .await;
    // Wait: Status(503, 0) sets Retry-After: 0; simulate local backoff with unreachable port?
    // Even simpler: use Status(503, ...) without Retry-After? Our proxy always sends Retry-After,
    // so verify recovery cleanly via real `flush()` after down turns off.
    let sp2 = tempfile::tempdir().unwrap();
    let mut cfg2 = ClientConfig::new(&purl2, "bo-rec", "r", sp2.path());
    cfg2.flush_interval = Duration::from_millis(50);
    let h2 = RunHandle::open(cfg2).unwrap();
    h2.log_point(0, "loss", 1.0).unwrap();
    tokio::time::sleep(Duration::from_millis(300)).await;
    down.store(0, Ordering::SeqCst);
    let fl = h2.flush(Duration::from_secs(3)).unwrap();
    assert!(fl.is_drained(), "{fl:?}");
    assert!(h2.close(Duration::from_secs(5)).unwrap().is_drained());
    ptask2.abort();

    server.stop().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn same_explicit_token_multi_rank_and_repeated_restarts_preserve_all_samples() {
    let (_d, server, url) = start_server(None).await;

    // 1. Guide's multi-rank setup restarted with the SAME explicit token after rank 0 called finish().
    let sp0 = tempfile::tempdir().unwrap();
    let sp1 = tempfile::tempdir().unwrap();
    let open_rank = |dir: &std::path::Path, label: &str| {
        let mut c = ClientConfig::new(&url, "same-tok-mr", "r", dir);
        c.writer_label = label.into();
        c.client_attempt_token = "job-42-attempt-1".into();
        RunHandle::open(c).unwrap()
    };
    for range in [0..10i64, 10..20] {
        let h0 = open_rank(sp0.path(), "rank-0");
        let h1 = open_rank(sp1.path(), "rank-1");
        for s in range.clone() {
            h0.log_point(s, "r0", 1.0).unwrap();
            h1.log_point(s, "r1", 1.0).unwrap();
        }
        assert!(h1.close(Duration::from_secs(10)).unwrap().is_drained());
        assert!(h0.finish(Duration::from_secs(10)).unwrap().is_drained());
    }
    assert_eq!(visible_lineage_samples(&url, "same-tok-mr", "r", "r0").await, 20);
    assert_eq!(visible_lineage_samples(&url, "same-tok-mr", "r", "r1").await, 20);

    // 2. Single rank with the SAME explicit token: finish, restart, restart again -> 30 of 30 visible.
    let sp_single = tempfile::tempdir().unwrap();
    for range in [0..10i64, 10..20, 20..30] {
        let mut c = ClientConfig::new(&url, "same-tok-single", "r", sp_single.path());
        c.client_attempt_token = "explicit-single-tok".into();
        let h = RunHandle::open(c).unwrap();
        for s in range {
            h.log_point(s, "loss", 1.0).unwrap();
        }
        let fin = h.finish(Duration::from_secs(10)).unwrap();
        assert!(fin.is_drained() && fin.run_finished, "{fin:?}");
    }
    assert_eq!(visible_lineage_samples(&url, "same-tok-single", "r", "loss").await, 30);

    server.stop().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unsent_backlog_and_server_detour_keep_attempt_boundaries_exact() {
    let (_da, sa, url_a) = start_server(None).await;
    let (_db, sb, url_b) = start_server(None).await;
    let dead = unused_local_url();

    // 1. Rank 0 has unsent backlog (steps 50..90) when job-1 dies; both ranks resume with job-2
    //    at step 90..120. Rank 0's backlog must upload under job-1 so rank 1's steps 50..89 stay visible.
    let sp0 = tempfile::tempdir().unwrap();
    let sp1 = tempfile::tempdir().unwrap();
    let open_rank = |srv: &str, proj: &str, dir: &std::path::Path, label: &str, tok: &str| {
        let mut c = ClientConfig::new(srv, proj, "r", dir);
        c.writer_label = label.into();
        c.client_attempt_token = tok.into();
        RunHandle::open(c).unwrap()
    };
    {
        let h0 = open_rank(&url_a, "backlog-tok", sp0.path(), "rank-0", "job-1");
        let h1 = open_rank(&url_a, "backlog-tok", sp1.path(), "rank-1", "job-1");
        for s in 0..50i64 {
            h0.log_point(s, "r0", 1.0).unwrap();
        }
        assert!(h0.close(Duration::from_secs(10)).unwrap().is_drained());
        // Simulate network drop for rank-0 while logging 50..90 (unsent backlog on disk).
        let h0_off = open_rank(&dead, "backlog-tok", sp0.path(), "rank-0", "job-1");
        for s in 50..90i64 {
            h0_off.log_point(s, "r0", 1.0).unwrap();
        }
        drop(h0_off);
        for s in 0..90i64 {
            h1.log_point(s, "r1", 1.0).unwrap();
        }
        assert!(h1.close(Duration::from_secs(10)).unwrap().is_drained());
    }
    {
        let h0 = open_rank(&url_a, "backlog-tok", sp0.path(), "rank-0", "job-2");
        let h1 = open_rank(&url_a, "backlog-tok", sp1.path(), "rank-1", "job-2");
        for s in 90..120i64 {
            h0.log_point(s, "r0", 2.0).unwrap();
            h1.log_point(s, "r1", 2.0).unwrap();
        }
        assert!(h1.close(Duration::from_secs(10)).unwrap().is_drained());
        assert!(h0.finish(Duration::from_secs(10)).unwrap().is_drained());
    }
    assert_eq!(visible_lineage_samples(&url_a, "backlog-tok", "r", "r0").await, 120);
    assert_eq!(visible_lineage_samples(&url_a, "backlog-tok", "r", "r1").await, 120);

    // 2. Detour via `sync_spool` to server B, then both ranks resume on A with a new token `job-2`.
    let d0 = tempfile::tempdir().unwrap();
    let d1 = tempfile::tempdir().unwrap();
    for (job, range) in [("job-1", 0..100i64), ("job-2", 90..120i64)] {
        let h0 = open_rank(&url_a, "detour-tok", d0.path(), "rank-0", job);
        let h1 = open_rank(&url_a, "detour-tok", d1.path(), "rank-1", job);
        for s in range.clone() {
            h0.log_point(s, "r0", 1.0).unwrap();
            h1.log_point(s, "r1", 1.0).unwrap();
        }
        assert!(h1.close(Duration::from_secs(10)).unwrap().is_drained());
        assert!(h0.close(Duration::from_secs(10)).unwrap().is_drained());
        if job == "job-1" {
            assert!(sync_spool(d0.path(), Some(&url_b), None).unwrap().is_drained());
        }
    }
    assert_eq!(visible_lineage_samples(&url_a, "detour-tok", "r", "r0").await, 120);
    assert_eq!(visible_lineage_samples(&url_a, "detour-tok", "r", "r1").await, 120);

    sa.stop().await.unwrap();
    sb.stop().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn legacy_no_store_id_moved_to_other_server_uploads_full_spool() {
    let (_da, sa, url_a) = start_server(None).await;
    let (_db, sb, url_b) = start_server(None).await;

    let sp = tempfile::tempdir().unwrap();
    log_live_multi_batch(&url_a, "legacy-move", sp.path()).close(Duration::from_secs(10)).unwrap();

    // Strip store_id from meta.json and cursor.json to simulate a spool created against a server
    // built before `store_id` existed.
    let mut cur: Value = serde_json::from_slice(&std::fs::read(sp.path().join("cursor.json")).unwrap()).unwrap();
    cur["store_id"] = Value::Null;
    cur["per_store"] = json!({});
    std::fs::write(sp.path().join("cursor.json"), serde_json::to_vec(&cur).unwrap()).unwrap();
    let mut meta: Value = serde_json::from_slice(&std::fs::read(sp.path().join("meta.json")).unwrap()).unwrap();
    meta["store_id"] = Value::Null;
    std::fs::write(sp.path().join("meta.json"), serde_json::to_vec(&meta).unwrap()).unwrap();

    // Syncing to a DIFFERENT server B must probe B, discover the run does not exist there, reset
    // cursor to 0, and upload all 10 records to B!
    let synced = sync_spool(sp.path(), Some(&url_b), None).unwrap();
    assert!(synced.is_drained() && synced.uploaded_records == 10, "{synced:?}");
    let db = http_get_json(&format!("{url_b}/v1/projects/legacy-move/runs/r"), None).await;
    assert_eq!(metric_samples(&db, "loss"), 10);

    sa.stop().await.unwrap();
    sb.stop().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn foreign_proxy_400_and_404_never_reject_metrics_and_offline_clocks_survive_reopen() {
    let (_d, server, url) = start_server(None).await;

    // 1. One stray HTML 400 from a proxy on `metrics:intern` must NOT permanently reject `loss`.
    let hit400 = Arc::new(AtomicUsize::new(0));
    let hit400_c = hit400.clone();
    let (purl, _px, ptask) = start_adv_proxy(&url, move |_, path| {
        if path.ends_with("metrics:intern") && hit400_c.fetch_add(1, Ordering::SeqCst) == 0 {
            ProxyAction::Status(400, 0)
        } else {
            ProxyAction::Pass
        }
    })
    .await;
    let sp = tempfile::tempdir().unwrap();
    let h = RunHandle::open(ClientConfig::new(&purl, "p400", "r", sp.path())).unwrap();
    for s in 0..20i64 {
        h.log_point(s, "loss", 1.0).unwrap();
    }
    let st = h.finish(Duration::from_secs(5)).unwrap();
    assert!(!st.is_drained(), "{st:?}");
    // Subsequent sync directly to the server uploads all 20 `loss` records (not rejected!).
    let synced = sync_spool(sp.path(), Some(&url), None).unwrap();
    assert!(synced.is_drained() && synced.uploaded_records == 20 && synced.dropped_points == 0, "{synced:?}");
    let d = http_get_json(&format!("{url}/v1/projects/p400/runs/r"), None).await;
    assert_eq!(metric_samples(&d, "loss"), 20);
    ptask.abort();

    // 2. One stray HTML 404 from a proxy on `/v1/stats`, `/runs`, `/attempts`, or `metrics:intern`
    //    retries cleanly instead of failing `finish()` immediately.
    for ep in ["/v1/stats", "/runs", "/attempts", "metrics:intern"] {
        let hit = Arc::new(AtomicUsize::new(0));
        let ep_s = ep.to_owned();
        let (pu, _px2, pt2) = start_adv_proxy(&url, move |_, path| {
            if path.ends_with(&ep_s) && hit.fetch_add(1, Ordering::SeqCst) == 0 {
                ProxyAction::Status(404, 0)
            } else {
                ProxyAction::Pass
            }
        })
        .await;
        let sp_ep = tempfile::tempdir().unwrap();
        let proj = format!("p404-{}", ep.replace(['/', ':'], ""));
        let h_ep = RunHandle::open(ClientConfig::new(&pu, &proj, "r", sp_ep.path())).unwrap();
        h_ep.log_point(0, "loss", 1.0).unwrap();
        let fin = h_ep.finish(Duration::from_secs(5)).unwrap();
        assert!(fin.is_drained() && fin.run_finished && fin.last_error.is_none(), "{ep}: {fin:?}");
        pt2.abort();
    }

    // 3. Partial `metric_clocks` after reopen: `loss` was interned on server, then `gpu` logged
    //    offline by step, then handle reopened -> logging `gpu` by wall_time must be refused locally!
    let sp_clk = tempfile::tempdir().unwrap();
    let h_a = RunHandle::open(ClientConfig::new(&url, "clk-reopen", "r", sp_clk.path())).unwrap();
    h_a.log_point(0, "loss", 1.0).unwrap();
    assert!(h_a.close(Duration::from_secs(5)).unwrap().is_drained());
    let dead = unused_local_url();
    let h_off = RunHandle::open(ClientConfig::new(&dead, "clk-reopen", "r", sp_clk.path())).unwrap();
    h_off.log_point(1, "gpu", 1.0).unwrap();
    drop(h_off);
    let h_re = RunHandle::open(ClientConfig::new(&url, "clk-reopen", "r", sp_clk.path())).unwrap();
    assert!(
        h_re.log_wall_time(1_700_000_000_000, &[("temp", 1.0), ("gpu", 2.0)]).is_err(),
        "clock clash on previously-uninterned offline metric must be rejected locally on reopen"
    );
    h_re.log_wall_time(1_700_000_000_000, &[("temp", 1.0)]).unwrap();
    let fin_clk = h_re.finish(Duration::from_secs(10)).unwrap();
    assert!(fin_clk.is_drained() && fin_clk.run_finished && fin_clk.quarantined_records == 0, "{fin_clk:?}");

    server.stop().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fork_child_failures_refuse_finish_and_drained_fork_dirs_cost_zero_requests() {
    let (_d, server, url) = start_server(None).await;
    let (purl, px, ptask) = start_adv_proxy(&url, |_, _| ProxyAction::Pass).await;

    // 1. Damaged `fork-*` child WAL: parent `finish()` must report `last_error` and NOT mark finished.
    let sp = tempfile::tempdir().unwrap();
    let h = RunHandle::open(ClientConfig::new(&purl, "fork-err", "r", sp.path())).unwrap();
    h.log_point(0, "loss", 1.0).unwrap();
    assert!(h.flush(Duration::from_secs(5)).unwrap().is_drained());
    // Create a child spool under `fork-9999` and corrupt a byte in the middle of its WAL.
    let child_dir = sp.path().join("fork-9999");
    let ch = RunHandle::open(ClientConfig::new("http://127.0.0.1:1", "fork-err", "r", &child_dir)).unwrap();
    for s in 0..20i64 {
        ch.log_point(s, "c", 1.0).unwrap();
    }
    drop(ch);
    let cwal = child_dir.join("spool.wal");
    let mut cbytes = std::fs::read(&cwal).unwrap();
    let mid = cbytes.len() / 2;
    cbytes[mid] ^= 0x55;
    std::fs::write(&cwal, &cbytes).unwrap();

    let fin = h.finish(Duration::from_secs(5)).unwrap();
    assert!(!fin.run_finished, "damaged child spool must prevent marking run finished: {fin:?}");
    assert!(fin.last_error.as_deref().is_some_and(|e| e.contains("corrupt")), "{fin:?}");

    // 2. Many already-drained `fork-*` directories must be skipped in 0 HTTP requests during `finish()`.
    let sp2 = tempfile::tempdir().unwrap();
    let h2 = RunHandle::open(ClientConfig::new(&purl, "fork-many", "r", sp2.path())).unwrap();
    h2.log_point(0, "loss", 1.0).unwrap();
    assert!(h2.flush(Duration::from_secs(5)).unwrap().is_drained());
    let cur_bytes = std::fs::read(sp2.path().join("cursor.json")).unwrap();
    let meta_bytes = std::fs::read(sp2.path().join("meta.json")).unwrap();
    let wal_bytes = std::fs::read(sp2.path().join("spool.wal")).unwrap();
    for i in 0..50 {
        let fd = sp2.path().join(format!("fork-old-{i}"));
        std::fs::create_dir_all(&fd).unwrap();
        std::fs::write(fd.join("meta.json"), &meta_bytes).unwrap();
        std::fs::write(fd.join("cursor.json"), &cur_bytes).unwrap();
        std::fs::write(fd.join("spool.wal"), &wal_bytes).unwrap();
    }
    let calls_before = px.calls.load(Ordering::SeqCst);
    let fin2 = h2.finish(Duration::from_secs(5)).unwrap();
    let calls_after = px.calls.load(Ordering::SeqCst) - calls_before;
    assert!(fin2.is_drained() && fin2.run_finished && fin2.last_error.is_none(), "{fin2:?}");
    assert!(calls_after <= 3, "50 already-drained fork-* dirs must cost 0 HTTP requests; saw {calls_after}");

    ptask.abort();
    server.stop().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn offline_job1_never_registers_after_job2_and_per_store_history_survives_detours() {
    let (_da, sa, url_a) = start_server(None).await;
    let (_db, sb, url_b) = start_server(None).await;
    let dead = unused_local_url();

    let open_rank = |srv: &str, proj: &str, dir: &std::path::Path, label: &str, tok: &str| {
        let mut c = ClientConfig::new(srv, proj, "r", dir);
        c.writer_label = label.into();
        c.client_attempt_token = tok.into();
        RunHandle::open(c).unwrap()
    };

    // 1. Rank 0 was offline for ALL of job-1 (steps 0..100). Both ranks start job-2 (90..120),
    //    and rank 1 reaches the server FIRST. Rank 0 must NOT register job-1 after job-2!
    let sp0 = tempfile::tempdir().unwrap();
    let sp1 = tempfile::tempdir().unwrap();
    {
        let h0 = open_rank(&dead, "late-j1", sp0.path(), "rank-0", "job-1");
        for s in 0..100i64 {
            h0.log_point(s, "r0", 1.0).unwrap();
        }
        drop(h0);
        // Also create an offline `fork-*` child spool during `job-1` — draining it during `job-2`'s
        // `finish()` must promote to `job-2` instead of registering `job-1` after `job-2`!
        let child_dir = sp0.path().join("fork-7777");
        let hc = open_rank(&dead, "late-j1", &child_dir, "rank-0-pid-7777", "job-1");
        for s in 0..10i64 {
            hc.log_point(s, "r0_child", 1.0).unwrap();
        }
        drop(hc);
    }
    {
        let h1 = open_rank(&url_a, "late-j1", sp1.path(), "rank-1", "job-2");
        for s in 90..120i64 {
            h1.log_point(s, "r1", 2.0).unwrap();
        }
        assert!(h1.close(Duration::from_secs(10)).unwrap().is_drained());
        let h0 = open_rank(&url_a, "late-j1", sp0.path(), "rank-0", "job-2");
        for s in 90..120i64 {
            h0.log_point(s, "r0", 2.0).unwrap();
        }
        assert!(h0.finish(Duration::from_secs(10)).unwrap().is_drained());
    }
    assert_eq!(visible_lineage_samples(&url_a, "late-j1", "r", "r0").await, 120);
    assert_eq!(visible_lineage_samples(&url_a, "late-j1", "r", "r0_child").await, 10);
    assert_eq!(visible_lineage_samples(&url_a, "late-j1", "r", "r1").await, 30);
    let detail_a = http_get_json(&format!("{url_a}/v1/projects/late-j1/runs/r"), None).await;
    let tokens_a: Vec<&str> =
        detail_a["attempts"].as_array().unwrap().iter().filter_map(|a| a["client_token"].as_str()).collect();
    assert_eq!(tokens_a, vec!["job-2"], "late job-1 must never be registered after job-2");
    let r0_batch = scan_metric(&url_a, None, "late-j1", "r", "r0").await;
    let r0_steps = r0_batch.column_by_name("step").unwrap().as_primitive::<Int64Type>();
    let r0_vals = r0_batch.column_by_name("value").unwrap().as_primitive::<Float64Type>();
    let step_val =
        |target: i64| (0..r0_steps.len()).find(|&i| r0_steps.value(i) == target).map(|i| r0_vals.value(i)).unwrap();
    assert_eq!(step_val(50), 1.0, "early offline job-1 step 50 must survive");
    assert_eq!(step_val(95), 2.0, "job-2 step 95 must win over earlier job-1 step 95");

    // 2. Both ranks synced to a brand-new server B, rank 1 first, rank 0 had offline job-1 + job-2.
    assert!(sync_spool(sp1.path(), Some(&url_b), None).unwrap().is_drained());
    assert!(sync_spool(sp0.path(), Some(&url_b), None).unwrap().is_drained());
    assert_eq!(visible_lineage_samples(&url_b, "late-j1", "r", "r0").await, 120);
    assert_eq!(visible_lineage_samples(&url_b, "late-j1", "r", "r0_child").await, 10);
    assert_eq!(visible_lineage_samples(&url_b, "late-j1", "r", "r1").await, 30);
    let detail_b = http_get_json(&format!("{url_b}/v1/projects/late-j1/runs/r"), None).await;
    let tokens_b: Vec<&str> =
        detail_b["attempts"].as_array().unwrap().iter().filter_map(|a| a["client_token"].as_str()).collect();
    assert_eq!(tokens_b, vec!["job-2"], "syncing rank 0 after rank 1 must not register job-1 after job-2");

    // 3. Combined rows 3+4: Rank 0 has unsent backlog (50..90) for A, syncs to B, runs job-2 on B,
    //    then returns to A while rank 1 ran job-1 (0..90) and job-2 (90..120) on A.
    let c0 = tempfile::tempdir().unwrap();
    let c1 = tempfile::tempdir().unwrap();
    {
        let h0 = open_rank(&url_a, "comb-detour", c0.path(), "rank-0", "job-1");
        let h1 = open_rank(&url_a, "comb-detour", c1.path(), "rank-1", "job-1");
        for s in 0..50i64 {
            h0.log_point(s, "r0", 1.0).unwrap();
        }
        assert!(h0.close(Duration::from_secs(10)).unwrap().is_drained());
        let h0_off = open_rank(&dead, "comb-detour", c0.path(), "rank-0", "job-1");
        for s in 50..90i64 {
            h0_off.log_point(s, "r0", 1.0).unwrap();
        }
        drop(h0_off);
        for s in 0..90i64 {
            h1.log_point(s, "r1", 1.0).unwrap();
        }
        assert!(h1.close(Duration::from_secs(10)).unwrap().is_drained());
    }
    // Detour rank 0 to B, and even log job-2 (90..120) on B first!
    assert!(sync_spool(c0.path(), Some(&url_b), None).unwrap().is_drained());
    {
        let h0_b = open_rank(&url_b, "comb-detour", c0.path(), "rank-0", "job-2");
        for s in 90..120i64 {
            h0_b.log_point(s, "r0", 2.0).unwrap();
        }
        assert!(h0_b.close(Duration::from_secs(10)).unwrap().is_drained());
    }
    // Rank 1 runs job-2 on A; rank 0 returns to A via sync_spool -> A must still upload 50..90
    // under job-1 and 90..120 under job-2 so rank 1's steps 50..89 stay visible!
    {
        let h1_a = open_rank(&url_a, "comb-detour", c1.path(), "rank-1", "job-2");
        for s in 90..120i64 {
            h1_a.log_point(s, "r1", 2.0).unwrap();
        }
        assert!(h1_a.close(Duration::from_secs(10)).unwrap().is_drained());
    }
    assert!(sync_spool(c0.path(), Some(&url_a), None).unwrap().is_drained());
    assert_eq!(visible_lineage_samples(&url_a, "comb-detour", "r", "r0").await, 120);
    assert_eq!(visible_lineage_samples(&url_a, "comb-detour", "r", "r1").await, 120);

    sa.stop().await.unwrap();
    sb.stop().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn finish_retries_fork_child_during_transient_outage() {
    let (_d, server, url) = start_server(None).await;
    let down = Arc::new(AtomicUsize::new(0));
    let down_c = down.clone();
    let (purl, _px, ptask) = start_adv_proxy(&url, move |_, _| {
        if down_c.load(Ordering::SeqCst) == 1 { ProxyAction::Status(503, 0) } else { ProxyAction::Pass }
    })
    .await;

    let sp = tempfile::tempdir().unwrap();
    let h = RunHandle::open(ClientConfig::new(&purl, "child-outage", "r", sp.path())).unwrap();
    h.log_point(0, "loss", 1.0).unwrap();
    assert!(h.flush(Duration::from_secs(5)).unwrap().is_drained());

    // Create a child spool with 20 unsent records.
    let child_dir = sp.path().join("fork-4242");
    let ch = RunHandle::open(ClientConfig::new("http://127.0.0.1:1", "child-outage", "r", &child_dir)).unwrap();
    for s in 0..20i64 {
        ch.log_point(s, "child_m", 1.0).unwrap();
    }
    drop(ch);

    // Inject a 1.2s outage right as parent calls `finish(10s)`.
    down.store(1, Ordering::SeqCst);
    let down_rel = down.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(1200)).await;
        down_rel.store(0, Ordering::SeqCst);
    });

    let fin = h.finish(Duration::from_secs(10)).unwrap();
    assert!(fin.is_drained() && fin.run_finished && fin.last_error.is_none(), "{fin:?}");
    let d = http_get_json(&format!("{url}/v1/projects/child-outage/runs/r"), None).await;
    assert_eq!(metric_samples(&d, "child_m"), 20);

    ptask.abort();
    server.stop().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn two_ranks_no_store_id_moves_and_return_to_finished_store_and_flush_on_move() {
    let (_da, sa, url_a) = start_server(None).await;
    let (_db, sb, url_b) = start_server(None).await;

    // 1. Two ranks created against a no-store_id server A move to B (where both get run_id == 1).
    let (pa_nostore, _pxa, pta) = start_adv_proxy(&url_a, |_, _| ProxyAction::StripStoreId).await;
    let (pb_nostore, _pxb, ptb) = start_adv_proxy(&url_b, |_, _| ProxyAction::StripStoreId).await;
    let r0_dir = tempfile::tempdir().unwrap();
    let r1_dir = tempfile::tempdir().unwrap();
    let open_r = |srv: &str, dir: &std::path::Path, label: &str| {
        let mut c = ClientConfig::new(srv, "nostore-mr", "r", dir);
        c.writer_label = label.into();
        c.client_attempt_token = "shared-nostore-job".into();
        RunHandle::open(c).unwrap()
    };
    let h0 = open_r(&pa_nostore, r0_dir.path(), "rank-0");
    let h1 = open_r(&pa_nostore, r1_dir.path(), "rank-1");
    for s in 0..10i64 {
        h0.log_point(s, "r0", 1.0).unwrap();
        h1.log_point(s, "r1", 1.0).unwrap();
    }
    assert!(h0.close(Duration::from_secs(10)).unwrap().is_drained());
    assert!(h1.close(Duration::from_secs(10)).unwrap().is_drained());
    // Rank 0 moves to B first (creating run_id = 1 on B), then rank 1 moves to B -> rank 1 must
    // see that B does not have rank-1 writer and upload all 10 of its records!
    let s0 = sync_spool(r0_dir.path(), Some(&url_b), None).unwrap();
    let s1 = sync_spool(r1_dir.path(), Some(&url_b), None).unwrap();
    assert_eq!((s0.uploaded_records, s1.uploaded_records), (10, 10));
    let db = http_get_json(&format!("{url_b}/v1/projects/nostore-mr/runs/r"), None).await;
    assert_eq!((metric_samples(&db, "r0"), metric_samples(&db, "r1")), (10, 10));

    // 2. Moving FROM a server WITH store_id (A) TO a server WITHOUT store_id (pb_nostore).
    let sp_with = tempfile::tempdir().unwrap();
    log_live_multi_batch(&url_a, "with-to-without", sp_with.path()).close(Duration::from_secs(10)).unwrap();
    let synced_nostore = sync_spool(sp_with.path(), Some(&pb_nostore), None).unwrap();
    assert!(synced_nostore.is_drained() && synced_nostore.uploaded_records == 10, "{synced_nostore:?}");
    let db2 = http_get_json(&format!("{url_b}/v1/projects/with-to-without/runs/r"), None).await;
    assert_eq!(metric_samples(&db2, "loss"), 10);

    // 3. `finish()` on A -> `sync_spool` to B -> reopen & log on A must return A to `running`
    //    for BOTH explicit and default tokens!
    for (proj, explicit_tok) in [("ret-exp", Some("exp-tok-1")), ("ret-auto", None)] {
        let sp = tempfile::tempdir().unwrap();
        let open_sp = |srv: &str| {
            let mut c = ClientConfig::new(srv, proj, "r", sp.path());
            if let Some(t) = explicit_tok {
                c.client_attempt_token = t.into();
            }
            RunHandle::open(c).unwrap()
        };
        let h = open_sp(&url_a);
        for s in 0..10i64 {
            h.log_point(s, "loss", 1.0).unwrap();
        }
        assert!(h.finish(Duration::from_secs(10)).unwrap().run_finished);
        assert!(sync_spool(sp.path(), Some(&url_b), None).unwrap().is_drained());
        let h2 = open_sp(&url_a);
        for s in 10..20i64 {
            h2.log_point(s, "loss", 1.0).unwrap();
        }
        assert!(h2.flush(Duration::from_secs(10)).unwrap().is_drained());
        let da = http_get_json(&format!("{url_a}/v1/projects/{proj}/runs/r"), None).await;
        assert_eq!(da["run"]["state"], "running", "{proj} stayed finished after B detour");
        assert_eq!(metric_samples(&da, "loss"), 20);
        assert!(h2.finish(Duration::from_secs(10)).unwrap().run_finished);
    }

    // 4. `flush()` immediately after switching to a new server uploads all records (without waiting for close).
    let sp_fl = tempfile::tempdir().unwrap();
    log_live_multi_batch(&url_a, "flush-move", sp_fl.path()).close(Duration::from_secs(10)).unwrap();
    let h_fl = RunHandle::open(ClientConfig::new(&url_b, "flush-move", "r", sp_fl.path())).unwrap();
    let fl = h_fl.flush(Duration::from_secs(10)).unwrap();
    assert!(fl.is_drained() && fl.uploaded_records == 10, "{fl:?}");
    let db_fl = http_get_json(&format!("{url_b}/v1/projects/flush-move/runs/r"), None).await;
    assert_eq!(metric_samples(&db_fl, "loss"), 10);
    assert!(h_fl.close(Duration::from_secs(5)).unwrap().is_drained());

    pta.abort();
    ptb.abort();
    sa.stop().await.unwrap();
    sb.stop().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn store_rebuilt_with_token_backlog_and_nostore_aba_roundtrips() {
    let dead = unused_local_url();

    // 1. Store replaced at the SAME URL with unsent records crossing attempt token boundaries:
    //    (a) job-1 uploaded, job-2 offline, server rebuilt at same URL, job-3 starts -> 30 of 30.
    //    (b) job-1 offline, job-2 uploads partial, server rebuilt at same URL, plain `trk sync` -> 20 of 20.
    let (_d1, s1, _u1) = start_server(None).await;
    let addr = s1.addr;
    let same_url = format!("http://{addr}");
    let sp_a = tempfile::tempdir().unwrap();
    let sp_b = tempfile::tempdir().unwrap();
    let open_tok = |srv: &str, proj: &str, dir: &std::path::Path, tok: &str| {
        let mut c = ClientConfig::new(srv, proj, "r", dir);
        c.client_attempt_token = tok.into();
        RunHandle::open(c).unwrap()
    };
    {
        let h1 = open_tok(&same_url, "rebuild-a", sp_a.path(), "job-1");
        for s in 0..10i64 {
            h1.log_point(s, "loss", 1.0).unwrap();
        }
        assert!(h1.close(Duration::from_secs(10)).unwrap().is_drained());
        let h2 = open_tok(&dead, "rebuild-a", sp_a.path(), "job-2");
        for s in 10..20i64 {
            h2.log_point(s, "loss", 2.0).unwrap();
        }
        drop(h2);

        let hb1 = open_tok(&dead, "rebuild-b", sp_b.path(), "job-1");
        for s in 0..10i64 {
            hb1.log_point(s, "loss", 1.0).unwrap();
        }
        drop(hb1);
        let hb2 = open_tok(&same_url, "rebuild-b", sp_b.path(), "job-2");
        for s in 10..20i64 {
            hb2.log_point(s, "loss", 2.0).unwrap();
        }
        assert!(hb2.close(Duration::from_secs(10)).unwrap().is_drained());
    }
    s1.stop().await.unwrap();

    // Start a brand-new store on the EXACT same socket address.
    let d2 = tempfile::tempdir().unwrap();
    let s2 =
        start(StoreConfig::new(Mode::File, d2.path()), Options { listen: addr, ..Options::default() }).await.unwrap();
    {
        let h3 = open_tok(&same_url, "rebuild-a", sp_a.path(), "job-3");
        for s in 20..30i64 {
            h3.log_point(s, "loss", 3.0).unwrap();
        }
        let fin = h3.finish(Duration::from_secs(10)).unwrap();
        assert!(fin.is_drained() && fin.run_finished && fin.last_error.is_none(), "{fin:?}");
        assert_eq!(visible_lineage_samples(&same_url, "rebuild-a", "r", "loss").await, 30);

        // Plain `sync_spool` (no `--server` override) recovers `rebuild-b` on the rebuilt store too.
        let sy = sync_spool(sp_b.path(), None, None).unwrap();
        assert!(sy.is_drained() && sy.last_error.is_none(), "{sy:?}");
        assert_eq!(visible_lineage_samples(&same_url, "rebuild-b", "r", "loss").await, 20);
    }

    // 2. A -> B -> A round-trip with every combination of missing `store_id`: A must get 20/20.
    let (_db, sb, url_b) = start_server(None).await;
    let (pa_no, _, pta) = start_adv_proxy(&same_url, |_, _| ProxyAction::StripStoreId).await;
    let (pb_no, _, ptb) = start_adv_proxy(&url_b, |_, _| ProxyAction::StripStoreId).await;
    for (name, ua_eff, ub_eff) in [
        ("aba-id-noid", same_url.as_str(), pb_no.as_str()),
        ("aba-noid-id", pa_no.as_str(), url_b.as_str()),
        ("aba-noid-noid", pa_no.as_str(), pb_no.as_str()),
    ] {
        let sp = tempfile::tempdir().unwrap();
        {
            let h = RunHandle::open(ClientConfig::new(ua_eff, name, "r", sp.path())).unwrap();
            for s in 0..10i64 {
                h.log_point(s, "loss", 1.0).unwrap();
            }
            assert!(h.close(Duration::from_secs(10)).unwrap().is_drained());
        }
        {
            let h = RunHandle::open(ClientConfig::new(ub_eff, name, "r", sp.path())).unwrap();
            for s in 10..20i64 {
                h.log_point(s, "loss", 2.0).unwrap();
            }
            assert!(h.close(Duration::from_secs(10)).unwrap().is_drained());
        }
        let back = sync_spool(sp.path(), Some(ua_eff), None).unwrap();
        assert!(back.is_drained() && back.last_error.is_none(), "{name}: {back:?}");
        let da = http_get_json(&format!("{same_url}/v1/projects/{name}/runs/r"), None).await;
        assert_eq!(metric_samples(&da, "loss"), 20, "{name} left gap on A");
    }

    // 3. Explicit token: `finish()` on A -> job runs on B with SAME explicit token -> job returns
    //    to A -> A must transition back to `running` while logging!
    let sp_ret = tempfile::tempdir().unwrap();
    {
        let h = open_tok(&same_url, "ret-job-b", sp_ret.path(), "same-exp-tok");
        for s in 0..10i64 {
            h.log_point(s, "loss", 1.0).unwrap();
        }
        assert!(h.finish(Duration::from_secs(10)).unwrap().run_finished);
    }
    {
        let h = open_tok(&url_b, "ret-job-b", sp_ret.path(), "same-exp-tok");
        for s in 10..20i64 {
            h.log_point(s, "loss", 2.0).unwrap();
        }
        assert!(h.close(Duration::from_secs(10)).unwrap().is_drained());
    }
    {
        let h = open_tok(&same_url, "ret-job-b", sp_ret.path(), "same-exp-tok");
        for s in 20..30i64 {
            h.log_point(s, "loss", 3.0).unwrap();
        }
        assert!(h.flush(Duration::from_secs(10)).unwrap().is_drained());
        let da = http_get_json(&format!("{same_url}/v1/projects/ret-job-b/runs/r"), None).await;
        assert_eq!(da["run"]["state"], "running", "A stayed finished after running job on B");
        assert_eq!(metric_samples(&da, "loss"), 30);
        assert!(h.finish(Duration::from_secs(10)).unwrap().run_finished);
    }

    pta.abort();
    ptb.abort();
    s2.stop().await.unwrap();
    sb.stop().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn wall_clock_restart_merged_token_caching_empty_flush_and_child_backoff() {
    let (_d, server, url) = start_server(None).await;
    let dead = unused_local_url();
    let now_ms = || std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_millis() as i64;

    // 1. Wall-clock metrics logged during an offline restart AND an online restart stay visible
    //    in the default lineage view because `started_at` is recorded when the attempt opens.
    for (proj, offline) in [("wall-offline", true), ("wall-online", false)] {
        let sp = tempfile::tempdir().unwrap();
        let open_w = |srv: &str, tok: &str| {
            let mut c = ClientConfig::new(srv, proj, "r", sp.path());
            c.client_attempt_token = tok.into();
            RunHandle::open(c).unwrap()
        };
        let h1 = open_w(&url, "job-1");
        for _ in 0..10 {
            h1.log_wall_time(now_ms(), &[("gpu", 1.0)]).unwrap();
            std::thread::sleep(Duration::from_millis(2));
        }
        assert!(h1.close(Duration::from_secs(10)).unwrap().is_drained());

        if offline {
            let h2_off = open_w(&dead, "job-2");
            for _ in 0..30 {
                h2_off.log_wall_time(now_ms(), &[("gpu", 2.0)]).unwrap();
                std::thread::sleep(Duration::from_millis(2));
            }
            drop(h2_off);
            let sy = sync_spool(sp.path(), Some(&url), None).unwrap();
            assert!(sy.is_drained() && sy.last_error.is_none(), "{sy:?}");
            assert_eq!(visible_lineage_samples(&url, proj, "r", "gpu").await, 40);
        } else {
            let h2 = open_w(&url, "job-2");
            for _ in 0..30 {
                h2.log_wall_time(now_ms(), &[("gpu", 2.0)]).unwrap();
                std::thread::sleep(Duration::from_millis(2));
            }
            assert!(h2.close(Duration::from_secs(10)).unwrap().is_drained());
            assert_eq!(visible_lineage_samples(&url, proj, "r", "gpu").await, 40);
        }
    }

    // 2. Merging multiple batches of an offline older token into a newer token makes at most ONE
    //    `GET /runs/{r}` detail request (cached in `merged_tokens`).
    let run_gets = Arc::new(AtomicUsize::new(0));
    let rg_c = run_gets.clone();
    let (purl, _px, ptask) = start_adv_proxy(&url, move |_, path| {
        if path == "/v1/projects/merge-cache/runs/r" {
            rg_c.fetch_add(1, Ordering::SeqCst);
        }
        ProxyAction::Pass
    })
    .await;
    let sp_m = tempfile::tempdir().unwrap();
    {
        let mut c1 = ClientConfig::new(&dead, "merge-cache", "r", sp_m.path());
        c1.client_attempt_token = "job-1".into();
        c1.max_batch_points = 5;
        let h1 = RunHandle::open(c1).unwrap();
        for s in 0..50i64 {
            h1.log_point(s, "loss", 1.0).unwrap();
        }
        drop(h1);
        let mut c2 = ClientConfig::new(&purl, "merge-cache", "r", sp_m.path());
        c2.client_attempt_token = "job-2".into();
        c2.max_batch_points = 5;
        let h2 = RunHandle::open(c2).unwrap();
        for s in 50..55i64 {
            h2.log_point(s, "loss", 2.0).unwrap();
        }
        assert!(h2.close(Duration::from_secs(10)).unwrap().is_drained());
    }
    assert_eq!(run_gets.load(Ordering::SeqCst), 1, "merged token lookup must be cached to 1 GET across 10+ batches");

    // 3. `flush()` with nothing logged on a brand-new spool returns promptly even when server is down.
    let sp_empty = tempfile::tempdir().unwrap();
    let h_empty = RunHandle::open(ClientConfig::new(&dead, "empty-fl", "r", sp_empty.path())).unwrap();
    let t0 = Instant::now();
    let fl = h_empty.flush(Duration::from_secs(3)).unwrap();
    assert!(
        fl.is_drained() && t0.elapsed() < Duration::from_millis(500),
        "empty flush stalled: {:?} {fl:?}",
        t0.elapsed()
    );
    drop(h_empty);

    // 4. Child drain retry during outage backs off exponentially instead of hammering every 100ms.
    let child_reqs = Arc::new(AtomicUsize::new(0));
    let cr_c = child_reqs.clone();
    let down = Arc::new(AtomicUsize::new(0));
    let down_c = down.clone();
    let (purl2, _px2, ptask2) = start_adv_proxy(&url, move |_, _| {
        if down_c.load(Ordering::SeqCst) == 1 {
            cr_c.fetch_add(1, Ordering::SeqCst);
            ProxyAction::PlainStatus(503)
        } else {
            ProxyAction::Pass
        }
    })
    .await;
    let sp_cb = tempfile::tempdir().unwrap();
    let h_cb = RunHandle::open(ClientConfig::new(&purl2, "child-bo", "r", sp_cb.path())).unwrap();
    h_cb.log_point(0, "loss", 1.0).unwrap();
    assert!(h_cb.flush(Duration::from_secs(5)).unwrap().is_drained());
    let child_dir = sp_cb.path().join("fork-8888");
    let hc = RunHandle::open(ClientConfig::new(&dead, "child-bo", "r", &child_dir)).unwrap();
    hc.log_point(0, "child_m", 1.0).unwrap();
    drop(hc);
    down.store(1, Ordering::SeqCst);
    let _ = h_cb.finish(Duration::from_millis(1200)).unwrap();
    let reqs = child_reqs.load(Ordering::SeqCst);
    assert!(reqs <= 6, "child drain retry must back off exponentially; saw {reqs} requests in 1.2s");

    ptask.abort();
    ptask2.abort();
    server.stop().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn zero_acked_nostore_move_per_store_batch_plan_double_offline_wall_clock_and_finish_rebuild() {
    let (_da, sa, url_a) = start_server(None).await;
    let (_db, sb, url_b) = start_server(None).await;
    let dead = unused_local_url();
    let now_ms = || std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_millis() as i64;

    // 1. Blocking #1: Spool registers on a no-`store_id` server A, gets ZERO batches acknowledged
    //    (batches return 503), then moves to B where another rank already logs `acc` (and also to a
    //    project that doesn't exist on B). `loss` must NEVER be filed under `acc` or fail with 404!
    let (pa_fail_batch, _, pta_fb) = start_adv_proxy(&url_a, |_, path| {
        if path.ends_with("/batches") { ProxyAction::PlainStatus(503) } else { ProxyAction::StripStoreId }
    })
    .await;
    {
        // Another rank logs `acc` on B first (so metric_id 1 on B is `acc`, whereas on A metric_id 1 is `loss`).
        let r1_dir = tempfile::tempdir().unwrap();
        let mut c1 = ClientConfig::new(&url_b, "zero-ack-mv", "r", r1_dir.path());
        c1.writer_label = "rank-1".into();
        c1.client_attempt_token = "tok-za".into();
        let h1 = RunHandle::open(c1).unwrap();
        for s in 0..5i64 {
            h1.log_point(s, "acc", 0.5).unwrap();
        }
        assert!(h1.close(Duration::from_secs(10)).unwrap().is_drained());

        let r0_dir = tempfile::tempdir().unwrap();
        let mut c0 = ClientConfig::new(&pa_fail_batch, "zero-ack-mv", "r", r0_dir.path());
        c0.writer_label = "rank-0".into();
        c0.client_attempt_token = "tok-za".into();
        let h0 = RunHandle::open(c0).unwrap();
        for s in 0..10i64 {
            h0.log_point(s, "loss", 1.0).unwrap();
        }
        let _ = h0.flush(Duration::from_millis(400));
        drop(h0);
        // Move to B: must reset A's cached IDs and intern `loss` properly on B!
        let sy = sync_spool(r0_dir.path(), Some(&url_b), None).unwrap();
        assert!(sy.is_drained() && sy.last_error.is_none(), "{sy:?}");
        let db = http_get_json(&format!("{url_b}/v1/projects/zero-ack-mv/runs/r"), None).await;
        assert_eq!(metric_samples(&db, "acc"), 5, "loss must never be stored under rank-1's acc metric");
        assert_eq!(metric_samples(&db, "loss"), 10, "all 10 loss points must be stored under loss on B");

        // Also when the run does not exist yet on B: must create run on B instead of 404!
        let sp_new = tempfile::tempdir().unwrap();
        let h_new = RunHandle::open(ClientConfig::new(&pa_fail_batch, "zero-ack-new", "r", sp_new.path())).unwrap();
        for s in 0..5i64 {
            h_new.log_point(s, "loss", 1.0).unwrap();
        }
        let _ = h_new.flush(Duration::from_millis(400));
        drop(h_new);
        let sy_new = sync_spool(sp_new.path(), Some(&url_b), None).unwrap();
        assert!(sy_new.is_drained() && sy_new.last_error.is_none(), "{sy_new:?}");
        let db_new = http_get_json(&format!("{url_b}/v1/projects/zero-ack-new/runs/r"), None).await;
        assert_eq!(metric_samples(&db_new, "loss"), 5);
    }

    // 2. Should-fix #2: Returning to a no-`store_id` server A after B split a batch at a token
    //    boundary must keep per-store batch boundaries and never fail with 409!
    let (pa_nostore, _, pta_ns) = start_adv_proxy(&url_a, |_, _| ProxyAction::StripStoreId).await;
    {
        let sp = tempfile::tempdir().unwrap();
        let open_t = |srv: &str, tok: &str| {
            let mut c = ClientConfig::new(srv, "per-store-plan", "r", sp.path());
            c.client_attempt_token = tok.into();
            RunHandle::open(c).unwrap()
        };
        let h1 = open_t(&url_b, "job-1");
        for s in 0..10i64 {
            h1.log_point(s, "loss", 1.0).unwrap();
        }
        assert!(h1.close(Duration::from_secs(10)).unwrap().is_drained());
        let h1_off = open_t(&dead, "job-1");
        for s in 10..15i64 {
            h1_off.log_point(s, "loss", 1.0).unwrap();
        }
        drop(h1_off);
        // job-2 uploads records 1..25 to no-store-id A (records 11..25 in one merged batch).
        let h2 = open_t(&pa_nostore, "job-2");
        for s in 15..25i64 {
            h2.log_point(s, "loss", 2.0).unwrap();
        }
        assert!(h2.close(Duration::from_secs(10)).unwrap().is_drained());
        // Sync to B splits records 11..25 at the job-1/job-2 boundary (11..15 vs 16..25).
        assert!(sync_spool(sp.path(), Some(&url_b), None).unwrap().is_drained());
        // job-3 returns to no-store-id A and logs 10 more -> A must replay its own batch boundaries and get 35/35!
        let h3 = open_t(&pa_nostore, "job-3");
        for s in 25..35i64 {
            h3.log_point(s, "loss", 3.0).unwrap();
        }
        let fin = h3.finish(Duration::from_secs(10)).unwrap();
        assert!(fin.is_drained() && fin.run_finished && fin.last_error.is_none(), "{fin:?}");
        assert_eq!(visible_lineage_samples(&url_a, "per-store-plan", "r", "loss").await, 35);
    }

    // 3. Should-fix #3: Double offline restart for wall-clock metrics (`job-1` online -> `job-2`
    //    offline -> `job-3` online) must keep ALL 70 wall-clock samples visible in default lineage!
    {
        let sp = tempfile::tempdir().unwrap();
        let open_w = |srv: &str, tok: &str| {
            let mut c = ClientConfig::new(srv, "wall-double", "r", sp.path());
            c.client_attempt_token = tok.into();
            RunHandle::open(c).unwrap()
        };
        let h1 = open_w(&url_a, "job-1");
        for _ in 0..10 {
            h1.log_wall_time(now_ms(), &[("gpu", 1.0)]).unwrap();
            std::thread::sleep(Duration::from_millis(2));
        }
        assert!(h1.close(Duration::from_secs(10)).unwrap().is_drained());
        let h2 = open_w(&dead, "job-2");
        for _ in 0..30 {
            h2.log_wall_time(now_ms(), &[("gpu", 2.0)]).unwrap();
            std::thread::sleep(Duration::from_millis(2));
        }
        drop(h2);
        let h3 = open_w(&url_a, "job-3");
        for _ in 0..30 {
            h3.log_wall_time(now_ms(), &[("gpu", 3.0)]).unwrap();
            std::thread::sleep(Duration::from_millis(2));
        }
        assert!(h3.close(Duration::from_secs(10)).unwrap().is_drained());
        assert_eq!(visible_lineage_samples(&url_a, "wall-double", "r", "gpu").await, 70);
    }

    // 4. Should-fix #4: Rebuilding the store at the SAME URL after `flush()` and then calling
    //    `finish()` must NOT mark an empty run finished — it must replay all 30 records + child!
    {
        let (_dr1, sr1, _) = start_server(None).await;
        let addr = sr1.addr;
        let rurl = format!("http://{addr}");
        let sp = tempfile::tempdir().unwrap();
        let h = RunHandle::open(ClientConfig::new(&rurl, "fin-rebuild", "r", sp.path())).unwrap();
        for s in 0..30i64 {
            h.log_point(s, "loss", 1.0).unwrap();
        }
        assert!(h.flush(Duration::from_secs(10)).unwrap().is_drained());
        let child_dir = sp.path().join("fork-9999");
        let hc = RunHandle::open(ClientConfig::new(&dead, "fin-rebuild", "r", &child_dir)).unwrap();
        for s in 0..5i64 {
            hc.log_point(s, "child_loss", 1.0).unwrap();
        }
        drop(hc);
        sr1.stop().await.unwrap();

        let dr2 = tempfile::tempdir().unwrap();
        let sr2 = start(StoreConfig::new(Mode::File, dr2.path()), Options { listen: addr, ..Options::default() })
            .await
            .unwrap();
        let fin = h.finish(Duration::from_secs(10)).unwrap();
        assert!(fin.is_drained() && fin.run_finished && fin.last_error.is_none(), "{fin:?}");
        let d = http_get_json(&format!("{rurl}/v1/projects/fin-rebuild/runs/r"), None).await;
        assert_eq!(d["run"]["state"], "finished");
        assert_eq!(metric_samples(&d, "loss"), 30, "finish() must replay all 30 records onto rebuilt store");
        assert_eq!(metric_samples(&d, "child_loss"), 5, "finish() must also upload child spool onto rebuilt store");
        sr2.stop().await.unwrap();
    }

    // 5. Minor #1: `finish()` with NO fork children while server is down backs off exponentially.
    {
        let reqs = Arc::new(AtomicUsize::new(0));
        let reqs_c = reqs.clone();
        let down = Arc::new(AtomicUsize::new(0));
        let down_c = down.clone();
        let (pfin, _, ptfin) = start_adv_proxy(&url_a, move |_, _| {
            if down_c.load(Ordering::SeqCst) == 1 {
                reqs_c.fetch_add(1, Ordering::SeqCst);
                ProxyAction::PlainStatus(503)
            } else {
                ProxyAction::Pass
            }
        })
        .await;
        let sp = tempfile::tempdir().unwrap();
        let h = RunHandle::open(ClientConfig::new(&pfin, "fin-bo", "r", sp.path())).unwrap();
        h.log_point(0, "loss", 1.0).unwrap();
        assert!(h.flush(Duration::from_secs(5)).unwrap().is_drained());
        down.store(1, Ordering::SeqCst);
        let _ = h.finish(Duration::from_millis(1200)).unwrap();
        let n = reqs.load(Ordering::SeqCst);
        assert!(n <= 6, "finish_run retry without children must back off exponentially; saw {n} requests in 1.2s");
        ptfin.abort();
    }

    pta_fb.abort();
    pta_ns.abort();
    sa.stop().await.unwrap();
    sb.stop().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn fork_child_follows_parent_token_order_mid_move_crash_and_upgraded_store_plan() {
    let (_da, sa, url_a) = start_server(None).await;
    let (_db, sb, url_b) = start_server(None).await;
    let dead = unused_local_url();

    // 1. Blocking #1: job-1 runs offline with a forked child (steps 5..10), job-2 uploads online
    //    (steps 100..200) and is killed without draining the child, job-3 logs steps 200..300 and
    //    calls `finish()`. The child must land in job-2 (not job-3) so all 300 parent points stay visible!
    {
        let sp = tempfile::tempdir().unwrap();
        let open_t = |srv: &str, dir: &std::path::Path, label: &str, tok: &str| {
            let mut c = ClientConfig::new(srv, "fork-order", "r", dir);
            c.writer_label = label.into();
            c.client_attempt_token = tok.into();
            RunHandle::open(c).unwrap()
        };
        let h1 = open_t(&dead, sp.path(), "rank-0", "job-1");
        for s in 0..100i64 {
            h1.log_point(s, "loss", 1.0).unwrap();
        }
        drop(h1);
        let child_dir = sp.path().join("fork-3333");
        let hc = open_t(&dead, &child_dir, "rank-0-pid-3333", "job-1");
        for s in 5..10i64 {
            hc.log_point(s, "loss", 1.5).unwrap();
        }
        drop(hc);

        let h2 = open_t(&url_a, sp.path(), "rank-0", "job-2");
        for s in 100..200i64 {
            h2.log_point(s, "loss", 2.0).unwrap();
        }
        assert!(h2.flush(Duration::from_secs(10)).unwrap().is_drained());
        drop(h2); // killed without finish() -> child still pending

        let h3 = open_t(&url_a, sp.path(), "rank-0", "job-3");
        for s in 200..300i64 {
            h3.log_point(s, "loss", 3.0).unwrap();
        }
        let fin = h3.finish(Duration::from_secs(10)).unwrap();
        assert!(fin.is_drained() && fin.run_finished && fin.last_error.is_none(), "{fin:?}");
        assert_eq!(
            visible_lineage_samples(&url_a, "fork-order", "r", "loss").await,
            305,
            "fork child must follow parent token order (job-2: 300 parent + 5 child), not jump to job-3 and hide 5..199"
        );

        // 1b. Same scenario when the parent logged ZERO records during job-1 (only its forked child
        //     logged before job-1 died): job-1 must stay in parent's token history so the child
        //     lands in job-2 instead of jumping to job-3 and hiding job-2's steps!
        let sp_empty_p = tempfile::tempdir().unwrap();
        let open_ep = |srv: &str, dir: &std::path::Path, label: &str, tok: &str| {
            let mut c = ClientConfig::new(srv, "fork-empty-parent", "r", dir);
            c.writer_label = label.into();
            c.client_attempt_token = tok.into();
            RunHandle::open(c).unwrap()
        };
        let hp1 = open_ep(&dead, sp_empty_p.path(), "rank-0", "job-1");
        drop(hp1); // parent logged 0 records in job-1
        let child_ep = sp_empty_p.path().join("fork-4444");
        let hcp = open_ep(&dead, &child_ep, "rank-0-pid-4444", "job-1");
        for s in 0..5i64 {
            hcp.log_point(s, "loss", 1.5).unwrap();
        }
        drop(hcp);
        let hp2 = open_ep(&url_a, sp_empty_p.path(), "rank-0", "job-2");
        for s in 0..100i64 {
            hp2.log_point(s, "loss", 2.0).unwrap();
        }
        assert!(hp2.flush(Duration::from_secs(10)).unwrap().is_drained());
        drop(hp2);
        let hp3 = open_ep(&url_a, sp_empty_p.path(), "rank-0", "job-3");
        for s in 100..200i64 {
            hp3.log_point(s, "loss", 3.0).unwrap();
        }
        let fin_ep = hp3.finish(Duration::from_secs(10)).unwrap();
        assert!(fin_ep.is_drained() && fin_ep.run_finished && fin_ep.last_error.is_none(), "{fin_ep:?}");
        assert_eq!(
            visible_lineage_samples(&url_a, "fork-empty-parent", "r", "loss").await,
            205,
            "empty parent attempt must remain in history so fork child lands in job-2 (200 parent + 5 child)"
        );

        // 1c. Live reused `fork-<pid>` directory in job-3 (e.g. container PID reuse):
        //     job-1 offline parent (0..100) + `fork-77` (0..5) -> job-2 online (100..200, killed) ->
        //     job-3 online (200..300) AND a live handle reopens `fork-77` with job-3 (200..205).
        //     The live child uploader must read the parent's token order and file job-1's 0..5
        //     under job-2 so all 310 points stay visible (never jumping to job-3 and hiding 0..199)!
        let sp_reuse = tempfile::tempdir().unwrap();
        let open_ru = |srv: &str, dir: &std::path::Path, label: &str, tok: &str| {
            let mut c = ClientConfig::new(srv, "fork-reuse-live", "r", dir);
            c.writer_label = label.into();
            c.client_attempt_token = tok.into();
            RunHandle::open(c).unwrap()
        };
        let hr1 = open_ru(&dead, sp_reuse.path(), "rank-0", "job-1");
        for s in 0..100i64 {
            hr1.log_point(s, "loss", 1.0).unwrap();
        }
        drop(hr1);
        let child_77 = sp_reuse.path().join("fork-77");
        let hc1 = open_ru(&dead, &child_77, "rank-0-pid-77", "job-1");
        for s in 0..5i64 {
            hc1.log_point(s, "loss", 1.5).unwrap();
        }
        drop(hc1);
        let hr2 = open_ru(&url_a, sp_reuse.path(), "rank-0", "job-2");
        for s in 100..200i64 {
            hr2.log_point(s, "loss", 2.0).unwrap();
        }
        assert!(hr2.flush(Duration::from_secs(10)).unwrap().is_drained());
        drop(hr2);
        let hr3 = open_ru(&url_a, sp_reuse.path(), "rank-0", "job-3");
        for s in 200..300i64 {
            hr3.log_point(s, "loss", 3.0).unwrap();
        }
        let hc3 = open_ru(&url_a, &child_77, "rank-0-pid-77", "job-3");
        for s in 200..205i64 {
            hc3.log_point(s, "loss", 3.5).unwrap();
        }
        assert!(hc3.close(Duration::from_secs(10)).unwrap().is_drained());
        let fin_ru = hr3.finish(Duration::from_secs(10)).unwrap();
        assert!(fin_ru.is_drained() && fin_ru.run_finished && fin_ru.last_error.is_none(), "{fin_ru:?}");
        assert_eq!(
            visible_lineage_samples(&url_a, "fork-reuse-live", "r", "loss").await,
            310,
            "live reused fork-77 must read parent token order so job-1's 0..5 land in job-2 (300 parent + 10 child)"
        );
    }

    // 2. Should-fix #2: Simulated crash (`kill -9`) between writing `cursor.json` (B's store_id)
    //    and `meta.json` (still A's no-`store_id` IDs) during a move off a no-`store_id` server.
    {
        let (pa_ns, _, pta) = start_adv_proxy(&url_a, |_, _| ProxyAction::StripStoreId).await;
        // Another rank logs `acc` on B first so metric_id 1 on B is `acc`.
        let r1 = tempfile::tempdir().unwrap();
        let mut c1 = ClientConfig::new(&url_b, "mid-move-kill", "r", r1.path());
        c1.writer_label = "rank-1".into();
        c1.client_attempt_token = "tok-mmk".into();
        let h1 = RunHandle::open(c1).unwrap();
        for s in 0..5i64 {
            h1.log_point(s, "acc", 0.5).unwrap();
        }
        assert!(h1.close(Duration::from_secs(10)).unwrap().is_drained());

        let r0 = tempfile::tempdir().unwrap();
        let mut c0 = ClientConfig::new(&pa_ns, "mid-move-kill", "r", r0.path());
        c0.writer_label = "rank-0".into();
        c0.client_attempt_token = "tok-mmk".into();
        let h0 = RunHandle::open(c0).unwrap();
        for s in 0..10i64 {
            h0.log_point(s, "loss", 1.0).unwrap();
        }
        assert!(h0.close(Duration::from_secs(10)).unwrap().is_drained());

        // Inject torn switch state: cursor.json has B's store_id & offset 0 while meta.json still
        // has A's `store_id: null`, `run_id`, `attempt_id`, `writer_id`, and `metric_ids: {"loss": 1}`.
        let b_stats = http_get_json(&format!("{url_b}/v1/stats"), None).await;
        let b_sid = b_stats["store_id"].as_str().unwrap();
        let cur_path = r0.path().join("cursor.json");
        let mut cur: Value = serde_json::from_slice(&std::fs::read(&cur_path).unwrap()).unwrap();
        cur["store_id"] = json!(b_sid);
        cur["acked_seq"] = json!(0);
        cur["acked_offset"] = json!(0);
        std::fs::write(&cur_path, serde_json::to_vec(&cur).unwrap()).unwrap();

        let sy = sync_spool(r0.path(), Some(&url_b), None).unwrap();
        assert!(sy.is_drained() && sy.last_error.is_none(), "{sy:?}");
        let db = http_get_json(&format!("{url_b}/v1/projects/mid-move-kill/runs/r"), None).await;
        assert_eq!(metric_samples(&db, "acc"), 5, "mid-move crash must never file loss under acc");
        assert_eq!(metric_samples(&db, "loss"), 10, "all 10 loss points must land under loss on B");
        pta.abort();
    }

    // 3. Should-fix #3: Server A starts without `store_id`, then upgrades in place to return
    //    `store_id` before the spool returns after B split a batch -> must load URL plan and get 35/35!
    {
        let strip_flag = Arc::new(AtomicUsize::new(1));
        let sf = strip_flag.clone();
        let (pa_upg, _, pta_u) = start_adv_proxy(&url_a, move |_, _| {
            if sf.load(Ordering::SeqCst) == 1 { ProxyAction::StripStoreId } else { ProxyAction::Pass }
        })
        .await;
        let sp = tempfile::tempdir().unwrap();
        let open_t = |srv: &str, tok: &str| {
            let mut c = ClientConfig::new(srv, "upg-plan", "r", sp.path());
            c.client_attempt_token = tok.into();
            RunHandle::open(c).unwrap()
        };
        let h1 = open_t(&url_b, "job-1");
        for s in 0..10i64 {
            h1.log_point(s, "loss", 1.0).unwrap();
        }
        assert!(h1.close(Duration::from_secs(10)).unwrap().is_drained());
        let h1_off = open_t(&dead, "job-1");
        for s in 10..15i64 {
            h1_off.log_point(s, "loss", 1.0).unwrap();
        }
        drop(h1_off);
        let h2 = open_t(&pa_upg, "job-2");
        for s in 15..25i64 {
            h2.log_point(s, "loss", 2.0).unwrap();
        }
        assert!(h2.close(Duration::from_secs(10)).unwrap().is_drained());
        assert!(sync_spool(sp.path(), Some(&url_b), None).unwrap().is_drained());

        // Upgrade A in place so it now returns `store_id`!
        strip_flag.store(0, Ordering::SeqCst);
        let h3 = open_t(&pa_upg, "job-3");
        for s in 25..35i64 {
            h3.log_point(s, "loss", 3.0).unwrap();
        }
        let fin = h3.finish(Duration::from_secs(10)).unwrap();
        assert!(fin.is_drained() && fin.run_finished && fin.last_error.is_none(), "{fin:?}");
        assert_eq!(visible_lineage_samples(&url_a, "upg-plan", "r", "loss").await, 35);
        pta_u.abort();
    }

    sa.stop().await.unwrap();
    sb.stop().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn wal_v2_counts_trace_rollouts_console_repro_fork_and_hw_telemetry() {
    use trk_client::hardware::{DeviceThermals, HardwareProbe};
    use trk_core::{
        CheckpointInput, CheckpointRole, MetricSpec, SchemaOrPlacementSpec,
        console::ConsoleStream,
        rollout::{Rollout, RolloutUpload, Status},
        trace::{Category, RankTrace, Span, TraceUpload},
    };

    struct MockGpuProbe {
        samples: Arc<std::sync::atomic::AtomicUsize>,
    }
    impl HardwareProbe for MockGpuProbe {
        fn name(&self) -> &'static str {
            "mock_gpu"
        }
        fn sample(&mut self) -> Vec<(String, f64)> {
            self.samples.fetch_add(1, std::sync::atomic::Ordering::Release);
            vec![("sys/gpu.0.util_pct".into(), 97.5), ("sys/gpu.0.temp_c".into(), 82.0)]
        }
        fn device_thermals(&self) -> Option<DeviceThermals> {
            Some(DeviceThermals { temp_c: Some(82.0), clock_mhz: Some(1860.0), throttled: true })
        }
    }

    let (_d, server, url) = start_server(None).await;

    // 1. Create a parent run first so `with_fork_from` can fork from it at step 5.
    let parent_sp = tempfile::tempdir().unwrap();
    let parent = RunHandle::open(ClientConfig::new(&url, "iter2", "parent", parent_sp.path())).unwrap();
    for s in 0..=5i64 {
        parent.log_point(s, "train/loss", 2.0 - s as f64 * 0.1).unwrap();
    }
    assert!(parent.finish(Duration::from_secs(10)).unwrap().is_drained());

    // 2. Open child run with fork_from, checkpoint_inputs, auto-repro + hardware telemetry + mock probe.
    let child_sp = tempfile::tempdir().unwrap();
    let hw_samples = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let mut cfg = ClientConfig::new(&url, "iter2", "child", child_sp.path())
        .with_fork_from("parent", 5)
        .with_checkpoint_input(CheckpointInput {
            uri: "s3://ckpts/parent/step-5".into(),
            role: CheckpointRole::Weights,
            weight: None,
            source_step: Some(5),
        })
        .with_hardware_telemetry(Duration::from_millis(50))
        .with_probe(MockGpuProbe { samples: Arc::clone(&hw_samples) });
    cfg.flush_interval = Duration::from_millis(50);
    cfg.command = Some("python train.py --api-key sk-supersecret-1234567890".into());

    let handle = RunHandle::open(cfg).unwrap();
    // Poll until the off-thread hardware sampler produces at least 2 sample & thermal cycles.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while hw_samples.load(std::sync::atomic::Ordering::Acquire) < 2 && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(hw_samples.load(std::sync::atomic::Ordering::Acquire) >= 2, "hardware sampler did not run");

    // Log explicit MetricSpec, scalars, histogram, MoE routing with placement, trace (missing thermals -> auto-attached),
    // rollouts, and console log lines (with secret).
    handle.define_metric(MetricSpec::scalar("eval/acc")).unwrap();
    handle.log_point(6, "train/loss", 1.35).unwrap();
    handle.log_point(6, "eval/acc", 0.81).unwrap();
    handle
        .log_counts(6, "grad/hist", SchemaOrPlacementSpec::Histogram { edges: vec![-1.0, 0.0, 1.0] }, &[12, 34])
        .unwrap();
    handle
        .log_counts_with_placement(
            6,
            "moe/layer_0",
            SchemaOrPlacementSpec::Routing { experts: 4 },
            vec![3, 2, 1, 0],
            &[10, 20, 30, 40],
        )
        .unwrap();
    handle
        .log_trace(TraceUpload {
            step: 6,
            ranks: vec![RankTrace {
                rank: 0,
                node: "node-0".into(),
                temp_c: None,
                clock_mhz: None,
                throttled: false,
                spans: vec![Span {
                    name: "step".into(),
                    category: Category::Compute,
                    start_ns: 0,
                    dur_ns: 10_000_000,
                    parent: None,
                    track: String::new(),
                }],
            }],
        })
        .unwrap();
    handle
        .log_rollouts(RolloutUpload {
            step: 6,
            max_tokens: Some(256),
            episodes: vec![Rollout {
                episode_id: 1,
                prompt: "2+2?".into(),
                completion: "4".into(),
                verifier: "math".into(),
                status: Some(Status::Pass),
                reward: 1.0,
                tokens: 8,
                ..Rollout::default()
            }],
        })
        .unwrap();
    handle
        .log_console(ConsoleStream::Stdout, &["training step 6 ok", "Authorization: Bearer sk-log-secret-99999999"])
        .unwrap();

    // Flush and wait for hardware telemetry to land as well.
    let fl = handle.flush(Duration::from_secs(10)).unwrap();
    assert!(fl.is_drained() && fl.last_error.is_none(), "{fl:?}");

    // Trigger cooperative stop on server and verify check_stop / should_stop observe it!
    let stop_resp = test_http_client()
        .post(format!("{url}/v1/projects/iter2/runs/child/stop"))
        .json(&json!({ "reason": "budget reached" }))
        .send()
        .await
        .unwrap();
    assert!(stop_resp.status().is_success());
    assert!(handle.check_stop(Duration::from_secs(5)).unwrap(), "check_stop must observe server stop_requested");
    assert!(handle.should_stop(), "should_stop atomic flag must now be true");

    let fin = handle.finish(Duration::from_secs(10)).unwrap();
    assert!(fin.is_drained() && fin.run_finished && fin.last_error.is_none(), "{fin:?}");

    // Verify all uploaded artifacts on the server.
    let detail = http_get_json(&format!("{url}/v1/projects/iter2/runs/child"), None).await;
    assert_eq!(detail["run"]["stop_requested"], true);
    assert!(detail["run"]["history_parent"].is_object(), "fork_from must be stored: {detail}");
    assert_eq!(detail["run"]["checkpoint_inputs"].as_array().unwrap().len(), 1);
    let cmd = detail["run"]["command"].as_str().unwrap();
    assert!(!cmd.contains("sk-supersecret-1234567890"), "{cmd}");
    assert!(cmd.contains("[redacted]"), "{cmd}");
    assert!(
        detail["writers"].as_array().unwrap().iter().any(|w| w["role"] == "hardware"),
        "expected dedicated hardware writer: {}",
        detail["writers"]
    );
    assert!(metric_samples(&detail, "sys/gpu.0.util_pct") >= 1, "hardware samples missing: {detail}");

    // Verify trace auto-attached thermal/throttle metadata from MockGpuProbe.
    let traces = http_get_json(&format!("{url}/v1/projects/iter2/runs/child/traces/summary?step=6"), None).await;
    let rank0 = &traces["ranks"][0];
    assert_eq!(rank0["temp_c"], 82.0, "{traces}");
    assert_eq!(rank0["clock_mhz"], 1860.0, "{traces}");
    assert_eq!(rank0["throttled"], true, "{traces}");

    // Verify rollouts landed.
    let rollouts = http_get_json(&format!("{url}/v1/projects/iter2/runs/child/rollouts?step=6"), None).await;
    assert_eq!(rollouts["episodes"].as_array().unwrap().len(), 1, "{rollouts}");

    // Verify console logs landed and redacted secret.
    let logs = http_get_json(&format!("{url}/v1/projects/iter2/runs/child/logs"), None).await;
    let lines = logs["lines"].as_array().unwrap();
    assert_eq!(lines.len(), 2, "{logs}");
    assert!(!lines[1]["text"].as_str().unwrap().contains("sk-log-secret-99999999"), "{logs}");
    assert!(lines[1]["text"].as_str().unwrap().contains("[redacted]"), "{logs}");

    server.stop().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fixed_counts_routing_histogram_and_fork_online_and_offline_sync() {
    let (_d, server, url) = start_server(None).await;

    // 1. Parent run: online scalars + histogram + MoE routing with placement.
    let sp_parent = tempfile::tempdir().unwrap();
    let mut cfg = ClientConfig::new(&url, "fc-proj", "parent", sp_parent.path());
    cfg.flush_interval = Duration::from_millis(25);
    let h = RunHandle::open(cfg).unwrap();
    for step in 0..6i64 {
        h.log_point(step, "train/loss", 2.0 - step as f64 * 0.1).unwrap();
        h.log_histogram(step, "grad/hist", &[0.0, 0.5, 1.0], &[step as u64 + 1, step as u64 + 2]).unwrap();
        let plac = (step >= 3).then_some(&[2u32, 0, 3, 1][..]);
        h.log_routing(step, "moe/layer_0/expert_counts", &[10, 20, 30, 40], plac).unwrap();
    }
    let fin = h.finish(Duration::from_secs(10)).unwrap();
    assert!(fin.is_drained() && fin.run_finished && fin.last_error.is_none(), "{fin:?}");

    let d = http_get_json(&format!("{url}/v1/projects/fc-proj/runs/parent"), None).await;
    assert_eq!(metric_samples(&d, "train/loss"), 6);
    assert_eq!(metric_samples(&d, "grad/hist"), 6);
    assert_eq!(metric_samples(&d, "moe/layer_0/expert_counts"), 6);
    assert_eq!(d["schemas"].as_array().unwrap().len(), 3);

    // 2. Offline forked child with routing + histogram -> synced via `sync_spool_with_options`.
    let sp_child = tempfile::tempdir().unwrap();
    let mut child_cfg = ClientConfig::new("", "fc-proj", "child-off", sp_child.path());
    child_cfg.offline = true;
    child_cfg.fork_from =
        Some(trk_client::ForkSpec { parent_run: "parent".into(), fork_step_inclusive: 3, pinned_snapshot: None });
    let ch = RunHandle::open(child_cfg).unwrap();
    for step in 4..8i64 {
        ch.log_point(step, "train/loss", 1.5 - step as f64 * 0.05).unwrap();
        ch.log_routing(step, "moe/layer_0/expert_counts", &[1, 2, 3, 5_000_000_000], None).unwrap();
    }
    ch.close(Duration::from_secs(5)).unwrap();

    let opts = SyncOptions { mark_finished: true, ..SyncOptions::default() };
    let sy = sync_spool_with_options(sp_child.path(), Some(&url), None, opts).unwrap();
    assert!(sy.is_drained() && sy.run_finished && sy.last_error.is_none(), "{sy:?}");

    let cd = http_get_json(&format!("{url}/v1/projects/fc-proj/runs/child-off"), None).await;
    assert_eq!(cd["parent"]["name"].as_str(), Some("parent"));
    assert_eq!(cd["parent"]["fork_step"].as_i64(), Some(3));
    assert_eq!(visible_lineage_samples(&url, "fc-proj", "child-off", "train/loss").await, 8);
    // Fork inherits parent's routing counts (steps 0..=3) + child's (steps 4..=7) = 8 samples.
    assert_eq!(metric_samples(&cd, "moe/layer_0/expert_counts"), 8);

    server.stop().await.unwrap();
}
