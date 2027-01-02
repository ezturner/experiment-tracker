//! Real Unix `fork()` regression tests for `trk-client`.
//!
//! Runs all fork scenarios sequentially inside a single test entry point so Cargo's test runner
//! has no sibling test threads active during `fork()`.

#![cfg(unix)]

use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use trk_client::{ClientConfig, RunHandle, sync_spool};
use trk_server::{Options, start};
use trk_store::{Mode, StoreConfig};

fn wait_child(pid: i32) -> i32 {
    let mut status = 0;
    // SAFETY: `pid` is a valid child PID returned by `fork()`.
    unsafe {
        libc::waitpid(pid, &mut status, 0);
    }
    status
}

fn fork_child() -> i32 {
    // SAFETY: test exercises Unix `fork()` safety; the child only calls `RunHandle` and `_exit`.
    unsafe { libc::fork() }
}

fn set_alarm(secs: u32) {
    // SAFETY: `libc::alarm` is async-signal-safe and bounds child test runtime.
    unsafe { libc::alarm(secs) };
}

fn exit_child(code: i32) -> ! {
    // SAFETY: `libc::_exit` terminates the forked child without running parent atexit/drop handlers.
    unsafe { libc::_exit(code) }
}

fn get_pid() -> i32 {
    // SAFETY: `libc::getpid` is always safe and async-signal-safe.
    unsafe { libc::getpid() }
}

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

#[test]
fn real_fork_isolates_child_unlocks_on_finish_drains_children_and_never_deadlocks() {
    // Part 1: Resume an interrupted spool, then fork a child that logs; child must share the
    // parent's active attempt token so all 30 parent `loss` samples stay visible in default view.
    {
        let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap();
        let store_dir = tempfile::tempdir().unwrap();
        let srv = rt
            .block_on(start(
                StoreConfig::new(Mode::File, store_dir.path().join("store")),
                Options { listen: ([127, 0, 0, 1], 0).into(), ..Options::default() },
            ))
            .unwrap();
        let base = format!("http://{}", srv.addr);

        let sp = tempfile::tempdir().unwrap();
        let h = RunHandle::open(ClientConfig::new(&base, "fork-proj", "r", sp.path())).unwrap();
        for s in 0..10i64 {
            h.log_point(s, "loss", 1.0).unwrap();
        }
        assert!(h.close(Duration::from_secs(10)).unwrap().is_drained());

        // Reopen (resuming interrupted run) and log 10..20.
        let h = RunHandle::open(ClientConfig::new(&base, "fork-proj", "r", sp.path())).unwrap();
        for s in 10..20i64 {
            h.log_point(s, "loss", 1.0).unwrap();
        }
        assert!(h.flush(Duration::from_secs(10)).unwrap().is_drained());

        // Fork a child that logs at step 5 and flushes.
        let pid = fork_child();
        assert!(pid >= 0, "fork failed");
        if pid == 0 {
            set_alarm(10);
            let ok = h.log_point(5, "worker/x", 1.0).is_ok();
            let drained = h.flush(Duration::from_secs(5)).is_ok_and(|s| s.is_drained() && s.last_error.is_none());
            exit_child(if ok && drained { 0 } else { 9 });
        }
        let child_status = wait_child(pid);
        assert!(
            libc::WIFEXITED(child_status) && libc::WEXITSTATUS(child_status) == 0,
            "child failed with status {child_status}"
        );

        for s in 20..30i64 {
            h.log_point(s, "loss", 3.0).unwrap();
        }
        let parent_fin = h.finish(Duration::from_secs(10)).unwrap();
        assert!(
            parent_fin.is_drained() && parent_fin.run_finished && parent_fin.last_error.is_none(),
            "{parent_fin:?}"
        );

        let visible_loss = rt.block_on(lineage_count(&base, "fork-proj", "r", "loss"));
        assert_eq!(visible_loss, 30, "fork after resume must not hide parent's loss samples");
        let visible_child = rt.block_on(lineage_count(&base, "fork-proj", "r", "worker/x"));
        assert_eq!(visible_child, 1);

        // Part 2: Forked child logs 20 records and exits WITHOUT flushing -> parent `finish()`
        // must drain `fork-<pid>/` so all 20 child records reach the server.
        let sp2 = tempfile::tempdir().unwrap();
        let h2 = RunHandle::open(ClientConfig::new(&base, "fork-proj", "r2", sp2.path())).unwrap();
        h2.log_point(0, "loss", 1.0).unwrap();
        let pid2 = fork_child();
        assert!(pid2 >= 0);
        if pid2 == 0 {
            set_alarm(10);
            for s in 0..20i64 {
                let _ = h2.log_point(s, "child_metric", 1.0);
            }
            exit_child(0);
        }
        let st2 = wait_child(pid2);
        assert!(libc::WIFEXITED(st2) && libc::WEXITSTATUS(st2) == 0);
        let fin2 = h2.finish(Duration::from_secs(10)).unwrap();
        assert!(fin2.is_drained() && fin2.run_finished, "{fin2:?}");
        assert_eq!(rt.block_on(lineage_count(&base, "fork-proj", "r2", "child_metric")), 20);

        // Part 3: Forked child that never uses the handle outlives parent's `finish()`.
        // Parent's explicit `LOCK_UN` on drop must release `spool.lock` immediately so reopening
        // and `sync_spool` succeed while the child is still alive.
        let sp3 = tempfile::tempdir().unwrap();
        let h3 = RunHandle::open(ClientConfig::new(&base, "fork-proj", "r3", sp3.path())).unwrap();
        h3.log_point(0, "loss", 1.0).unwrap();
        let pid3 = fork_child();
        assert!(pid3 >= 0);
        if pid3 == 0 {
            set_alarm(10);
            std::thread::sleep(Duration::from_secs(2));
            exit_child(0);
        }
        assert!(h3.finish(Duration::from_secs(5)).unwrap().is_drained());
        // While child is still alive, sync and reopen must both succeed!
        assert!(sync_spool(sp3.path(), None, None).is_ok());
        drop(RunHandle::open(ClientConfig::new(&base, "fork-proj", "r3", sp3.path())).unwrap());
        wait_child(pid3);

        // Part 3b: Container-restart reused PID directory after `finish()` must adopt the parent's
        // new auto attempt token so child samples from both runs stay visible in default view.
        let sp_pid = tempfile::tempdir().unwrap();
        let h_p1 = RunHandle::open(ClientConfig::new(&base, "fork-proj", "rpid", sp_pid.path())).unwrap();
        for s in 0..10i64 {
            h_p1.log_point(s, "loss", 1.0).unwrap();
        }
        assert!(h_p1.flush(Duration::from_secs(5)).unwrap().is_drained());
        let p_c1 = fork_child();
        assert!(p_c1 >= 0);
        if p_c1 == 0 {
            set_alarm(10);
            for s in 0..10i64 {
                let _ = h_p1.log_point(s, "child", 1.0);
            }
            let ok = h_p1.flush(Duration::from_secs(5)).is_ok_and(|s| s.is_drained());
            exit_child(if ok { 0 } else { 9 });
        }
        assert!(libc::WIFEXITED(wait_child(p_c1)) && libc::WEXITSTATUS(0) == 0);
        assert!(h_p1.finish(Duration::from_secs(5)).unwrap().is_drained());

        // Pre-populate the exact `fork-<child_pid>` directory that a new child will hit by copying
        // `fork-{p_c1}` into a second run where we reopen `sp_pid` after finish().
        let h_p2 = RunHandle::open(ClientConfig::new(&base, "fork-proj", "rpid", sp_pid.path())).unwrap();
        for s in 10..20i64 {
            h_p2.log_point(s, "loss", 1.0).unwrap();
        }
        assert!(h_p2.flush(Duration::from_secs(5)).unwrap().is_drained());
        let p_c2 = fork_child();
        assert!(p_c2 >= 0);
        if p_c2 == 0 {
            set_alarm(10);
            // Pre-seed our own `fork-<my_pid>` directory with the old attempt's metadata to
            // simulate a container restart reusing the exact same child PID!
            let my_pid = get_pid();
            let src = sp_pid.path().join(format!("fork-{p_c1}"));
            let dst = sp_pid.path().join(format!("fork-{my_pid}"));
            if src != dst {
                let _ = std::fs::create_dir_all(&dst);
                for f in ["meta.json", "cursor.json", "spool.wal", "batches.log"] {
                    if src.join(f).exists() {
                        let _ = std::fs::copy(src.join(f), dst.join(f));
                    }
                }
            }
            for s in 10..20i64 {
                let _ = h_p2.log_point(s, "child", 1.0);
            }
            let ok = h_p2.flush(Duration::from_secs(5)).is_ok_and(|s| s.is_drained());
            exit_child(if ok { 0 } else { 9 });
        }
        let st_c2 = wait_child(p_c2);
        assert!(libc::WIFEXITED(st_c2) && libc::WEXITSTATUS(st_c2) == 0, "reused-pid child status {st_c2}");
        assert!(h_p2.finish(Duration::from_secs(5)).unwrap().is_drained());
        assert_eq!(rt.block_on(lineage_count(&base, "fork-proj", "rpid", "loss")), 20);
        assert_eq!(rt.block_on(lineage_count(&base, "fork-proj", "rpid", "child")), 20);

        rt.block_on(srv.stop()).unwrap();
        drop(rt);
    }

    // Part 4: Forking while 4 threads continuously log AND write through a mutex-protected
    // tracing subscriber must NEVER deadlock any child in `log_point()`.
    {
        let sp = tempfile::tempdir().unwrap();
        let log_file = std::fs::File::create(sp.path().join("trace.log")).unwrap();
        let _ = tracing_subscriber::fmt().with_writer(std::sync::Mutex::new(log_file)).try_init();

        let h =
            Arc::new(RunHandle::open(ClientConfig::new("http://127.0.0.1:1", "fork-lock", "r", sp.path())).unwrap());
        let stop = Arc::new(AtomicBool::new(false));
        let loggers: Vec<_> = (0..4)
            .map(|i| {
                let (h, stop) = (Arc::clone(&h), Arc::clone(&stop));
                std::thread::spawn(move || {
                    let mut s = 0i64;
                    while !stop.load(Ordering::Relaxed) {
                        h.log_point(s, &format!("m{i}"), 1.0).unwrap();
                        tracing::info!("step {s}");
                        s += 1;
                    }
                })
            })
            .collect();
        std::thread::sleep(Duration::from_millis(30));

        let mut pids = Vec::new();
        for _ in 0..20 {
            let pid = fork_child();
            assert!(pid >= 0, "fork failed");
            if pid == 0 {
                set_alarm(3);
                let ok = h.log_point(1, "child", 1.0).is_ok();
                exit_child(if ok { 0 } else { 7 });
            }
            pids.push(pid);
            std::thread::sleep(Duration::from_millis(4));
        }

        let mut hung = 0usize;
        for pid in pids {
            let st = wait_child(pid);
            if libc::WIFSIGNALED(st) && libc::WTERMSIG(st) == libc::SIGALRM {
                hung += 1;
            }
        }
        stop.store(true, Ordering::Relaxed);
        for t in loggers {
            t.join().unwrap();
        }
        assert_eq!(hung, 0, "{hung}/20 forked children deadlocked in log_point()");
    }
}
