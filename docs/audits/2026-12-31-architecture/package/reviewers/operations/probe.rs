// This probe uses public APIs, a single-threaded Tokio scheduler and a temporary file store.
use std::{sync::mpsc, time::Duration};
use tokio::{sync::oneshot, task::yield_now};
use trk_core::{
    AttemptSpec, FixedCountsBatch, MetricSpec, RunId, ScalarColumns, WriterSpec,
    api::{CreateRun, QueryKind, QueryRequest, SqlRequest},
    frame::Key,
    ingest::MetricRef,
};
use trk_store::{Mode, Store, StoreConfig};

// Only one blocking worker exists. Place a gate in its FIFO queue to control disk I/O.
fn hold() -> (oneshot::Receiver<()>, mpsc::Sender<()>) {
    let (ready, started) = oneshot::channel();
    let (release, gate) = mpsc::channel();
    tokio::task::spawn_blocking(move || {
        ready.send(()).unwrap();
        let _ = gate.recv_timeout(Duration::from_secs(5));
    });
    (started, release)
}

#[test]
fn uninterrupted_shutdown() {
    run(false);
}

#[test]
fn shutdown_around_seal_publication() {
    run(true);
}

fn run(cancel: bool) {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(1)
        .build()
        .unwrap()
        .block_on(scenario(cancel))
}

async fn scenario(cancel: bool) {
    let dir = tempfile::tempdir_in(std::path::Path::new(file!()).parent().unwrap()).unwrap();
    let mut cfg = StoreConfig::new(Mode::File, dir.path());
    cfg.engine.seal_bytes = 96; // Two scalar rows make the run eligible.
    let opts = trk_server::Options { listen: "127.0.0.1:0".parse().unwrap(), ..Default::default() };
    let server = trk_server::start(cfg.clone(), opts).await.unwrap();
    let store = &server.store;
    let p = store.runs.ensure_project("local", "test").await.unwrap().id;
    let run =
        RunId(store.create_run(p, CreateRun { name: "train".into(), ..Default::default() }).await.unwrap().run_id);
    let attempt = store.create_attempt(run, AttemptSpec::default()).await.unwrap().attempt_id;
    let writer =
        store.runs.register_writer(run, &WriterSpec { label: "rank".into(), ..Default::default() }).await.unwrap().id.0;
    let m = store.runs.intern_metrics(p, &[MetricSpec::scalar("loss")]).await.unwrap()[0].id.0;
    let mut snapshots = vec![];
    for seq in 1..=2 {
        let mut c = ScalarColumns::default();
        c.push(m, Some(seq), None, None, 1.0 / seq as f64);
        let key = Key { attempt, writer, seq };
        snapshots.push(store.append_columns(p, run, key, c, FixedCountsBatch::default()).await.unwrap().snapshot);
    }
    // Hold disk work, ask the real background worker to seal and check that it froze the table.
    let (ready, first) = hold();
    ready.await.unwrap();
    store.engine().pressure.notify_one();
    yield_now().await;
    assert_eq!(store.engine().hot(run).await.unwrap().view().tables.len(), 2);

    // Let the worker publish the data files and pause before the catalog commit.
    let (ready, second) = hold();
    drop(first);
    ready.await.unwrap();
    yield_now().await;
    assert!(futures::poll!(store.runs.sync()).is_pending(), "catalog commit must be in progress");
    assert_eq!(store.runs.list_parts(run).await.unwrap().len(), 0);
    if cancel {
        // The server calls Running::stop after SIGTERM. Begin shutdown with the commit blocked.
        let mut stop = Box::pin(server.stop());
        let stalled = tokio::time::timeout(Duration::from_millis(20), &mut stop).await;
        assert!(stalled.is_err());
        drop(second);
        stop.await.unwrap();
    } else {
        drop(second);
        store.runs.sync().await.unwrap();
        yield_now().await;
        assert!(store.engine().unsealed().is_empty());
        server.stop().await.unwrap();
    }
    cfg.background = false;
    let s = Store::open(cfg).await.unwrap();
    let parts = s.runs.list_parts(run).await.unwrap();
    let revisions: Vec<_> = parts.iter().map(|p| (p.rev_lo, p.rev_hi, p.rows)).collect();
    let receipts = s.runs.receipts(run).await.unwrap()[0].entries.len();
    let q = QueryRequest { metrics: vec![MetricRef::Id(m)], ..QueryRequest::new(QueryKind::Scan) };
    let visible = s.query(run, &q).await.unwrap().1.batch.num_rows();
    let detail = s.run_detail(run).await.unwrap().metrics[0].samples;
    let query = SqlRequest {
        project: Some("test".into()),
        run: Some("train".into()),
        sql: "SELECT samples FROM metrics WHERE name = 'loss'".into(),
        ..Default::default()
    };
    let result = trk_sql::Sql::new(s.clone()).query(&query).await.unwrap();
    let sql = trk_core::table::json(&result.batch)[0]["samples"].as_i64().unwrap();
    let old = QueryRequest { snapshot: Some(snapshots[0]), ..q };
    assert_eq!(s.query(run, &old).await.unwrap().1.batch.num_rows(), 1);
    let merged = s.metrics.compact(run, 2).await.unwrap();
    let floor = s.runs.run_head(run).await.unwrap().snapshot_floor;
    let before = s.query(run, &old).await.map(|(_, a)| a.batch.num_rows());
    eprintln!(
        "post-reopen (lo, hi, rows)={revisions:?}, receipts={receipts}, scan={visible}, detail={detail}, SQL={sql}, compactions={merged}, floor={floor}, earlier snapshot={before:?}"
    );
    assert_eq!((parts.len(), receipts, visible, detail, sql, floor), (1, 2, 2, 2, 2, 0));
    assert_eq!(before.unwrap(), 1);
}

// Verify the documented smoke test distinguishes a healthy server from one unable to seal.
#[tokio::test]
async fn smoke_catches_a_sealing_failure() {
    smoke(true).await;
}

#[tokio::test]
async fn smoke_works_with_writable_storage() {
    smoke(false).await;
}

async fn smoke(fail: bool) {
    let dir = tempfile::tempdir_in(std::path::Path::new(file!()).parent().unwrap()).unwrap();
    let cfg = StoreConfig::new(Mode::File, dir.path());
    let opts = trk_server::Options { listen: "127.0.0.1:0".parse().unwrap(), ..Default::default() };
    let server = trk_server::start(cfg, opts).await.unwrap();
    let base = format!("http://{}", server.addr);
    // Simulate failure to create a segment directory without preventing WAL writes.
    let fault = dir.path().join("segments");
    if fail {
        std::fs::write(&fault, []).unwrap();
    }
    let demo = std::path::Path::new("examples/log_metrics.py").canonicalize().unwrap();
    let result = tokio::process::Command::new("python3")
        .arg("-B")
        .arg(&demo)
        .current_dir(dir.path())
        .env("TRK_SERVER", &base)
        .env_remove("TRK_TOKEN")
        .env("NO_PROXY", "127.0.0.1")
        .output()
        .await
        .unwrap();
    let p = server.store.project("demo").await.unwrap().id;
    let r = server.store.runs.all_runs(p).await.unwrap().remove(0);
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let explicit = client.post(format!("{base}/v1/projects/demo/runs/{}/seal", r.name)).send().await.unwrap();
    let ready = client.get(format!("{base}/readyz")).send().await.unwrap().status();
    let stats = client.get(format!("{base}/v1/stats")).send().await.unwrap().json::<serde_json::Value>().await.unwrap();
    eprintln!(
        "example={:?} {} /seal={} ready={} stats={}",
        result.status.code(),
        String::from_utf8_lossy(&result.stdout).trim(),
        explicit.status(),
        ready,
        stats["engine"]
    );
    if fail {
        assert_eq!(explicit.status().as_u16(), 503);
        assert_eq!(stats["engine"]["seals"], 0);
        std::fs::remove_file(fault).unwrap();
    } else {
        assert_eq!(explicit.status().as_u16(), 200);
        assert_eq!(stats["engine"]["seals"], 1);
    }
    server.stop().await.unwrap();
    assert_eq!(result.status.success(), !fail, "release verification should catch a broken segment store");
}

#[tokio::test]
async fn restored_store_check_catches_missing_profile() {
    use trk_core::trace::{Category, Pick, RankTrace, Span, TraceUpload};
    let dir = tempfile::tempdir_in(std::path::Path::new(file!()).parent().unwrap()).unwrap();
    let cfg = StoreConfig::new(Mode::File, dir.path());
    let store = Store::open(cfg).await.unwrap();
    let project = store.runs.ensure_project("local", "lab").await.unwrap();
    let run = RunId(
        store
            .create_run(project.id, CreateRun { name: "trace-only".into(), ..Default::default() })
            .await
            .unwrap()
            .run_id,
    );
    let rank = RankTrace {
        rank: 0,
        spans: vec![Span {
            track: "main".into(),
            name: "step".into(),
            category: Category::Compute,
            start_ns: 0,
            dur_ns: 10_000,
            parent: None,
        }],
        ..Default::default()
    };
    store.put_trace(run, TraceUpload { step: 11, ranks: vec![rank] }).await.unwrap();
    assert!(store.rank_trace(run, Some(11), Pick::Rank(0)).await.is_ok());
    let path = &store.runs.all_tables().await.unwrap()[0].path;
    let file = dir.path().join(path);
    assert!(file.is_file());
    std::fs::rename(&file, dir.path().join("missing")).unwrap();
    let raw = store.rank_trace(run, Some(11), Pick::Rank(0)).await;
    assert!(raw.is_err());
    store.close().await.unwrap();
    drop(store);
    let check = tokio::process::Command::new(env!("CARGO_BIN_EXE_trk"))
        .args(["store", "check", "--rounds", "0", "--mode", "file", "--data"])
        .arg(dir.path())
        .env("TOKIO_WORKER_THREADS", "2")
        .output()
        .await
        .unwrap();
    eprintln!(
        "missing profile={path}, direct read={:?}, store check={:?} {}",
        raw.err(),
        check.status.code(),
        String::from_utf8_lossy(&check.stdout).replace(dir.path().to_str().unwrap(), "<tmp>").trim()
    );
    assert!(!check.status.success(), "restore verification should reject a missing active profile");
}
