//! Safe-Rust child-spool, advisory-lock, and concurrency regression tests for `trk-client`.

#![cfg(unix)]

use std::{
    fs::{File, OpenOptions, TryLockError},
    process::{Command, Stdio},
    sync::Arc,
    time::Duration,
};
use trk_client::{ClientConfig, RunHandle, sync_spool};
use trk_server::{Options, start};
use trk_store::{Mode, StoreConfig};

async fn lineage_count(base: &str, project: &str, run: &str, metric: &str) -> usize {
    let resp = trk_core::http::build_client(base, Duration::from_secs(5), None)
        .unwrap()
        .post(format!("{base}/v1/projects/{project}/runs/{run}/query"))
        .json(&serde_json::json!({ "kind": "scan", "metric": metric, "view": "lineage" }))
        .send()
        .await
        .unwrap();
    assert!(resp.status().is_success());
    let bytes = resp.bytes().await.unwrap();
    trk_core::ipc::read_file(&bytes).unwrap().0.num_rows()
}

fn read_active_attempt_token(spool_dir: &std::path::Path) -> String {
    let meta: serde_json::Value = serde_json::from_slice(&std::fs::read(spool_dir.join("meta.json")).unwrap()).unwrap();
    meta["client_attempt_token"].as_str().unwrap().to_owned()
}

#[test]
fn child_spools_drain_on_finish_and_preserve_lineage_across_resume() {
    let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap();
    let store_dir = tempfile::tempdir().unwrap();
    let srv = rt
        .block_on(start(
            StoreConfig::new(Mode::File, store_dir.path().join("store")),
            Options { listen: ([127, 0, 0, 1], 0).into(), ..Options::default() },
        ))
        .unwrap();
    let base = format!("http://{}", srv.addr);

    // Part 1: Resume an interrupted spool, log child records sharing the parent's active attempt
    // token, and verify all parent + child samples stay visible in lineage view.
    let sp = tempfile::tempdir().unwrap();
    let h = RunHandle::open(ClientConfig::new(&base, "fork-proj", "r", sp.path())).unwrap();
    for s in 0..10i64 {
        h.log_point(s, "loss", 1.0).unwrap();
    }
    assert!(h.close(Duration::from_secs(10)).unwrap().is_drained());

    let h = RunHandle::open(ClientConfig::new(&base, "fork-proj", "r", sp.path())).unwrap();
    for s in 10..20i64 {
        h.log_point(s, "loss", 1.0).unwrap();
    }
    assert!(h.flush(Duration::from_secs(10)).unwrap().is_drained());

    let attempt = read_active_attempt_token(sp.path());
    let mut child_cfg = ClientConfig::new(&base, "fork-proj", "r", sp.path().join("fork-4242"));
    child_cfg.writer_label = "main-pid-4242".into();
    child_cfg.client_attempt_token = attempt;
    let child_handle = RunHandle::open(child_cfg).unwrap();
    child_handle.log_point(5, "worker/x", 1.0).unwrap();
    assert!(child_handle.close(Duration::from_secs(5)).unwrap().is_drained());

    for s in 20..30i64 {
        h.log_point(s, "loss", 3.0).unwrap();
    }
    let parent_fin = h.finish(Duration::from_secs(10)).unwrap();
    assert!(parent_fin.is_drained() && parent_fin.run_finished && parent_fin.last_error.is_none(), "{parent_fin:?}");
    assert_eq!(rt.block_on(lineage_count(&base, "fork-proj", "r", "loss")), 30);
    assert_eq!(rt.block_on(lineage_count(&base, "fork-proj", "r", "worker/x")), 1);

    // Part 2: Un-flushed child spool (`fork-<pid>/`) dropped without flushing is drained by parent `finish()`.
    let sp2 = tempfile::tempdir().unwrap();
    let h2 = RunHandle::open(ClientConfig::new(&base, "fork-proj", "r2", sp2.path())).unwrap();
    h2.log_point(0, "loss", 1.0).unwrap();
    let attempt2 = read_active_attempt_token(sp2.path());
    {
        // Point child at an unreachable server so its records remain un-flushed in `fork-5252/spool.wal`.
        let mut child_cfg = ClientConfig::new("http://127.0.0.1:1", "fork-proj", "r2", sp2.path().join("fork-5252"));
        child_cfg.writer_label = "main-pid-5252".into();
        child_cfg.client_attempt_token = attempt2;
        child_cfg.flush_interval = Duration::from_secs(60);
        let child_h = RunHandle::open(child_cfg).unwrap();
        for s in 0..20i64 {
            child_h.log_point(s, "child_metric", 1.0).unwrap();
        }
        drop(child_h);
    }
    // Rewrite child's meta.json server URL back to `base` (simulating a child that inherited the
    // real server URL and exited before its first flush tick).
    let child_meta_path = sp2.path().join("fork-5252").join("meta.json");
    let mut child_meta: serde_json::Value = serde_json::from_slice(&std::fs::read(&child_meta_path).unwrap()).unwrap();
    child_meta["server"] = serde_json::Value::String(base.clone());
    std::fs::write(&child_meta_path, serde_json::to_vec_pretty(&child_meta).unwrap()).unwrap();

    let fin2 = h2.finish(Duration::from_secs(10)).unwrap();
    assert!(fin2.is_drained() && fin2.run_finished, "{fin2:?}");
    assert_eq!(rt.block_on(lineage_count(&base, "fork-proj", "r2", "child_metric")), 20);

    // Part 3: Explicit `File::unlock()` releases kernel flock even when a real OS child process
    // still holds an inherited duplicate of the open file description.
    let sp3 = tempfile::tempdir().unwrap();
    let lock_file_path = sp3.path().join("inherited.lock");
    let lock_file = OpenOptions::new().create(true).append(true).open(&lock_file_path).unwrap();
    lock_file.try_lock().unwrap();
    let inherited_fd = lock_file.try_clone().unwrap();
    let mut sleeper = Command::new("sleep")
        .arg("5")
        .stdin(Stdio::from(inherited_fd))
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let contender = File::open(&lock_file_path).unwrap();
    assert!(matches!(contender.try_lock(), Err(TryLockError::WouldBlock)));
    // Parent unlocks explicitly while child still lives -> contender acquires immediately.
    lock_file.unlock().unwrap();
    assert!(sleeper.try_wait().unwrap().is_none(), "child must still be alive");
    contender.try_lock().expect("explicit unlock must release flock while child holds inherited fd");
    contender.unlock().unwrap();
    let _ = sleeper.kill();
    let _ = sleeper.wait();

    // Also verify RunHandle::finish releases `spool.lock` immediately for sync_spool and reopen.
    let h3 = RunHandle::open(ClientConfig::new(&base, "fork-proj", "r3", sp3.path())).unwrap();
    h3.log_point(0, "loss", 1.0).unwrap();
    assert!(h3.finish(Duration::from_secs(5)).unwrap().is_drained());
    assert!(sync_spool(sp3.path(), None, None).is_ok());
    drop(RunHandle::open(ClientConfig::new(&base, "fork-proj", "r3", sp3.path())).unwrap());

    // Part 4: Concurrent multi-threaded logging with a mutex-protected tracing subscriber never deadlocks.
    let sp4 = tempfile::tempdir().unwrap();
    let log_file = File::create(sp4.path().join("trace.log")).unwrap();
    let _ = tracing_subscriber::fmt().with_writer(std::sync::Mutex::new(log_file)).try_init();

    let h4 = Arc::new(RunHandle::open(ClientConfig::new(&base, "fork-proj", "r4", sp4.path())).unwrap());
    let loggers: Vec<_> = (0..4)
        .map(|i| {
            let h = Arc::clone(&h4);
            std::thread::spawn(move || {
                for s in 0..25i64 {
                    h.log_point(s, &format!("m{i}"), 1.0).unwrap();
                    tracing::info!("step {s}");
                }
            })
        })
        .collect();
    for t in loggers {
        t.join().unwrap();
    }
    let h4 = Arc::try_unwrap(h4).ok().unwrap();
    assert!(h4.finish(Duration::from_secs(10)).unwrap().is_drained());
    for i in 0..4 {
        assert_eq!(rt.block_on(lineage_count(&base, "fork-proj", "r4", &format!("m{i}"))), 25);
    }

    rt.block_on(srv.stop()).unwrap();
}
