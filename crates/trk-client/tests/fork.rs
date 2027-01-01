//! Real Unix `fork()` regression tests for `trk-client`.
//!
//! Runs both fork scenarios sequentially inside a single test entry point so Cargo's test runner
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

#[test]
fn real_fork_isolates_child_and_never_deadlocks_under_concurrent_logging() {
    // Part 1: Parent and forked child both log to the same run; child isolates into its own spool
    // and writer label so parent and child both upload cleanly with zero 409 conflicts.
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
        assert!(h.flush(Duration::from_secs(10)).unwrap().is_drained());

        // SAFETY: child immediately uses isolated `RunHandle` and exits via `_exit`.
        let pid = unsafe { libc::fork() };
        assert!(pid >= 0, "fork failed");
        if pid == 0 {
            // SAFETY: guard against any hang in child.
            unsafe { libc::alarm(10) };
            let mut ok = true;
            for s in 100..105i64 {
                ok &= h.log_point(s, "loss", 2.0).is_ok();
            }
            let st = h.flush(Duration::from_secs(5));
            let drained = st.as_ref().is_ok_and(|s| s.is_drained() && s.acked_seq == 5 && s.last_error.is_none());
            // SAFETY: terminate child without running parent destructors.
            unsafe { libc::_exit(if ok && drained { 0 } else { 9 }) };
        }

        let child_status = wait_child(pid);
        assert!(
            libc::WIFEXITED(child_status) && libc::WEXITSTATUS(child_status) == 0,
            "child failed with status {child_status}"
        );

        for s in 200..205i64 {
            h.log_point(s, "loss", 3.0).unwrap();
        }
        let parent_fin = h.finish(Duration::from_secs(10)).unwrap();
        assert!(
            parent_fin.is_drained() && parent_fin.run_finished && parent_fin.last_error.is_none(),
            "{parent_fin:?}"
        );

        let again = sync_spool(sp.path(), None, None).unwrap();
        assert!(again.is_drained() && again.uploaded_records == 0, "{again:?}");

        // Verify all 20 samples (10 pre-fork + 5 child + 5 parent) reached the server.
        let detail: serde_json::Value = rt.block_on(async {
            #[allow(deprecated)]
            let _ = rustls::crypto::ring::default_provider().install_default();
            reqwest::Client::new()
                .get(format!("{base}/v1/projects/fork-proj/runs/r"))
                .send()
                .await
                .unwrap()
                .json()
                .await
                .unwrap()
        });
        let loss = detail["metrics"].as_array().unwrap().iter().find(|m| m["name"] == "loss").unwrap();
        assert_eq!(loss["samples"], 20, "{detail}");

        rt.block_on(srv.stop()).unwrap();
        drop(rt);
    }

    // Part 2: Forking while another thread is actively calling `log_point()` must NEVER deadlock
    // the forked child on the pre-fork `writer` or `worker` mutex.
    {
        let sp = tempfile::tempdir().unwrap();
        let h =
            Arc::new(RunHandle::open(ClientConfig::new("http://127.0.0.1:1", "fork-lock", "r", sp.path())).unwrap());
        let stop = Arc::new(AtomicBool::new(false));
        let logger = {
            let (h, stop) = (Arc::clone(&h), Arc::clone(&stop));
            std::thread::spawn(move || {
                let mut s = 0i64;
                while !stop.load(Ordering::Relaxed) {
                    h.log_point(s, "loss", 1.0).unwrap();
                    s += 1;
                }
            })
        };
        std::thread::sleep(Duration::from_millis(30));

        let mut pids = Vec::new();
        for _ in 0..10 {
            // SAFETY: child immediately calls `log_point` with an alarm timeout and calls `_exit`.
            let pid = unsafe { libc::fork() };
            assert!(pid >= 0, "fork failed");
            if pid == 0 {
                // SAFETY: fail fast if deadlocked.
                unsafe { libc::alarm(3) };
                let ok = h.log_point(1, "child", 1.0).is_ok();
                // SAFETY: exit child cleanly without running parent destructors.
                unsafe { libc::_exit(if ok { 0 } else { 7 }) };
            }
            pids.push(pid);
            std::thread::sleep(Duration::from_millis(5));
        }

        let mut hung = 0usize;
        for pid in pids {
            let st = wait_child(pid);
            if libc::WIFSIGNALED(st) && libc::WTERMSIG(st) == libc::SIGALRM {
                hung += 1;
            }
        }
        stop.store(true, Ordering::Relaxed);
        logger.join().unwrap();
        assert_eq!(hung, 0, "{hung}/10 forked children deadlocked in log_point()");
    }
}
