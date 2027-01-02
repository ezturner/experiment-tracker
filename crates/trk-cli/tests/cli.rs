//! The `trk` binary as a user runs it.

use serde_json::{Value, json};
use std::{
    io::{BufRead, BufReader},
    path::{Path, PathBuf},
    process::{Child, Command, Output, Stdio},
};

fn trk_bare() -> Command {
    let mut c = Command::new(env!("CARGO_BIN_EXE_trk"));
    // Nothing from the developer's shell may leak in.
    for (k, _) in std::env::vars().filter(|(k, _)| k.starts_with("TRK_")) {
        c.env_remove(k);
    }
    c.env("TRK_LOG", "warn");
    c
}

fn trk(data: &Path) -> Command {
    let mut c = trk_bare();
    c.env("TRK_DATA", data).env("TRK_MODE", "file");
    c
}

fn run(data: &Path, args: &[&str]) -> Output {
    trk(data).args(args).output().unwrap()
}
fn stdout(o: &Output) -> String {
    assert!(o.status.success(), "{o:?}");
    String::from_utf8(o.stdout.clone()).unwrap()
}
fn failure(o: &Output) -> String {
    assert_eq!(o.status.code(), Some(1), "{o:?}");
    String::from_utf8(o.stderr.clone()).unwrap()
}

/// A server on a free port. Killed when dropped, so a failed test leaves nothing running.
struct Served {
    child: Child,
    base: String,
}

impl Served {
    fn new(data: &Path) -> Self {
        Self::spawn(data, &[])
    }
    fn with_token(data: &Path, token: &str) -> Self {
        Self::spawn(data, &["--token", token])
    }
    fn spawn(data: &Path, extra: &[&str]) -> Self {
        let mut child =
            trk(data).args(["serve", "--listen", "127.0.0.1:0"]).args(extra).stdout(Stdio::piped()).spawn().unwrap();
        let mut line = String::new();
        BufReader::new(child.stdout.take().unwrap()).read_line(&mut line).unwrap();
        let base = line.split_whitespace().find(|w| w.starts_with("http://")).unwrap_or_else(|| panic!("{line}"));
        Self { base: base.to_owned(), child }
    }
    async fn call(&self, path: &str, body: Option<Value>) -> Value {
        let http = trk_core::http::build_client(&self.base, std::time::Duration::from_secs(5), None).unwrap();
        let url = format!("{}{path}", self.base);
        let r = match body {
            Some(b) => http.post(url).json(&b).send().await,
            None => http.get(url).send().await,
        };
        let r = r.unwrap();
        assert!(r.status().is_success(), "{path}: {}", r.text().await.unwrap());
        r.json().await.unwrap()
    }
    fn signal(&self, name: &str) {
        assert!(Command::new("kill").args([name, &self.child.id().to_string()]).status().unwrap().success());
    }
}

impl Drop for Served {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

#[test]
fn seed_check_and_gc() {
    let dir = tempfile::tempdir().unwrap();
    let seed = ["bench", "seed-marin", "--runs", "40", "--steps", "32768"];
    assert!(stdout(&run(dir.path(), &seed)).contains("46 runs"));
    // Again: the sample is replaced, and nothing of the first one stays behind.
    let segments = || -> Vec<PathBuf> {
        let runs = std::fs::read_dir(dir.path().join("segments")).unwrap().map(|d| d.unwrap().path());
        runs.flat_map(|d| std::fs::read_dir(d).unwrap().map(|f| f.unwrap().path())).collect()
    };
    let first = segments();
    assert!(stdout(&run(dir.path(), &seed)).contains("replaced the 46 runs"));
    let second = segments();
    assert!(!second.is_empty() && first.iter().all(|f| !second.contains(f)), "old segments are deleted");
    let out = stdout(&run(dir.path(), &["store", "check", "--rounds", "14"]));
    assert!(out.contains("every row, index and tile verified") && out.contains("match the reference"), "{out}");
    let out = stdout(&run(dir.path(), &["store", "gc", "--dry-run", "--grace", "0"]));
    assert!(out.contains("nothing was deleted"), "{out}");
    assert!(failure(&run(dir.path(), &["store", "gc"])).contains("--dry-run"));

    // One flipped byte in a segment is found and named.
    let file = second.into_iter().filter(|p| p.to_string_lossy().ends_with("scalars.parquet")).min().unwrap();
    let mut bytes = std::fs::read(&file).unwrap();
    let middle = bytes.len() / 3;
    bytes[middle] ^= 0x10;
    std::fs::write(&file, bytes).unwrap();
    let o = run(dir.path(), &["store", "check", "--rounds", "0"]);
    assert_eq!(o.status.code(), Some(1));
    let out = String::from_utf8(o.stdout).unwrap();
    assert!(out.contains("DAMAGED") && out.contains(file.file_name().unwrap().to_str().unwrap()), "{out}");
}

#[test]
fn mistakes_are_explained() {
    let dir = tempfile::tempdir().unwrap();
    assert!(failure(&run(dir.path(), &["serve", "--listen", "0.0.0.0:0"])).contains("--token"));
    assert!(failure(&run(dir.path(), &["store", "gc", "--dry-run"])).contains("no store"));
    assert!(failure(&run(dir.path(), &["bench", "seed-marin", "--steps", "5"])).contains("--steps"));
    let dir = tempfile::tempdir().unwrap();
    let nowhere = "postgres://trk:hunter2@127.0.0.1:1/trk";
    let o = run(dir.path(), &["serve", "--mode", "local", "--database-url", nowhere]);
    let text = failure(&o);
    assert!(text.contains("Postgres") || text.contains("database"), "{text}");
    assert!(!text.contains("hunter2"), "{text}");
    let text = failure(&run(dir.path(), &["serve", "--mode", "cluster", "--database-url", nowhere]));
    assert!(text.contains("Postgres") && !text.contains("hunter2"), "{text}");
}

#[tokio::test]
async fn acknowledged_batches_survive_kill_9() {
    let dir = tempfile::tempdir().unwrap();
    let mut acknowledged = 0;
    for round in 0..3 {
        let server = Served::new(dir.path());
        server.call("/v1/projects/p/runs", Some(json!({ "name": "r" }))).await;
        let token = json!({ "client_attempt_token": "one" });
        let attempt = server.call("/v1/projects/p/runs/r/attempts", Some(token)).await["attempt_id"].clone();
        let writers = format!("/v1/projects/p/runs/r/attempts/{attempt}/writers");
        let writer = server.call(&writers, Some(json!({ "label": "w" }))).await["writer_id"].clone();
        for _ in 0..200 {
            let points = json!([{ "metric": "loss", "step": acknowledged, "value": acknowledged }]);
            let batch = json!({ "attempt": attempt, "writer": writer, "seq": acknowledged + 1, "points": points });
            server.call("/v1/projects/p/runs/r/batches", Some(batch)).await;
            acknowledged += 1;
        }
        // A second server must not touch the same files.
        if round == 0 {
            let o = run(dir.path(), &["serve", "--listen", "127.0.0.1:0"]);
            assert!(failure(&o).contains("another trk process"));
        }
        server.signal("-9");
    }
    let mut server = Served::new(dir.path());
    let detail = server.call("/v1/projects/p/runs/r", None).await;
    let loss = detail["metrics"].as_array().unwrap().iter().find(|m| m["name"] == "loss").unwrap();
    assert_eq!((&loss["samples"], &loss["last"]), (&json!(acknowledged), &json!(acknowledged - 1)));
    // A polite stop seals what is in memory.
    server.signal("-TERM");
    assert!(server.child.wait().unwrap().success());
    let out = stdout(&run(dir.path(), &["store", "check", "--rounds", "0"]));
    assert!(out.contains("1 segments") && out.contains("verified"), "{out}");
}

/// The smoke check of a release: `examples/log_metrics.py`, then again after a restart.
#[tokio::test]
async fn the_example_notices_broken_segment_storage() {
    let script = concat!(env!("CARGO_MANIFEST_DIR"), "/../../examples/log_metrics.py");
    let example = |s: &Served, args: &[&str]| {
        let env = [("TRK_SERVER", s.base.as_str()), ("no_proxy", "127.0.0.1")];
        Command::new("python3").arg(script).args(args).env_remove("TRK_TOKEN").envs(env).output().unwrap()
    };
    let dir = tempfile::tempdir().unwrap();
    let server = Served::new(dir.path());
    let out = stdout(&example(&server, &[]));
    assert!(out.contains("recorded 10 loss samples"), "{out}");
    let name = out.split_whitespace().next().unwrap().to_owned();
    drop(server);
    let server = Served::new(dir.path());
    assert_eq!(stdout(&example(&server, &[&name])), out);
    drop(server);

    // Everything but segments still works, and the server calls itself ready.
    std::fs::rename(dir.path().join("segments"), dir.path().join("elsewhere")).unwrap();
    std::fs::write(dir.path().join("segments"), []).unwrap();
    let server = Served::new(dir.path());
    let http = trk_core::http::build_client(&server.base, std::time::Duration::from_secs(5), None).unwrap();
    assert_eq!(http.get(format!("{}/readyz", server.base)).send().await.unwrap().text().await.unwrap(), "ready");
    assert!(failure(&example(&server, &[])).contains("503"));
    assert!(failure(&example(&server, &[&name])).contains("503"));
}

#[test]
fn queries_from_the_shell() {
    let dir = tempfile::tempdir().unwrap();
    stdout(&run(dir.path(), &["bench", "seed-marin", "--runs", "40", "--steps", "32768"]));
    let hero = ["--run", "marin-535b-hero"];
    let ask = |q: &str, more: &[&str]| run(dir.path(), &[&["query", q][..], &hero, more].concat());

    let t = stdout(&ask("SELECT name, lr, forked_from FROM runs WHERE name LIKE 'marin%' ORDER BY name", &[]));
    let lines: Vec<&str> = t.lines().collect();
    assert_eq!(lines.len(), 6, "{t}");
    assert!(lines[0].starts_with("name ") && lines[0].ends_with("forked_from"));
    assert!(lines[2].contains("fork-lr2e4") && lines[2].contains("2.000e-4") && lines[2].ends_with("marin-535b-hero"));
    assert!(t.contains('—'), "a run without a parent");
    let note = String::from_utf8(ask("SELECT runs.name FROM runs", &[]).stderr).unwrap();
    assert!(note.contains(", but runs as of now"), "{note}");
    let t = stdout(&ask("SELECT kind, value FROM anomalies ORDER BY kind LIMIT 1", &["--format", "tsv"]));
    assert_eq!(t, "kind\tvalue\nnan\tNaN\n");
    // Rows of nothing but NULL are empty lines, the last ones too.
    let nulls = "SELECT forked_from FROM runs WHERE forked_from IS NULL LIMIT 3";
    assert_eq!(stdout(&ask(nulls, &["--format", "tsv"])), "forked_from\n\n\n\n");
    let t = stdout(&ask("SELECT count(*) AS n FROM routing", &["--format", "json", "--project", "east"]));
    assert_eq!(serde_json::from_str::<Value>(&t).unwrap(), json!([{ "n": 18_432 }]));

    let broken =
        "SELECT status, count(*) AS n FROM rollouts WHERE step = 12400 GROUP BY status ORDER BY n DESC LIMIT 1";
    let t = stdout(&run(dir.path(), &["query", broken, "--run", "prime-rl-grpo-32b", "--format", "tsv"]));
    assert_eq!(t, "status\tn\nfail\t241\n");

    let e = failure(&ask("DROP TABLE runs", &[]));
    assert!(e.contains("read-only SQL engine rejects write statements"), "{e}");
    assert!(failure(&ask("SELECT * FROM nope", &[])).contains("there are runs"));
    assert!(failure(&run(dir.path(), &["query", "SELECT * FROM routing"])).contains("name it"));

    // What the ledger's [Copy CLI] puts on the clipboard. An anomaly is a failed check.
    let health = |more: &[&str]| run(dir.path(), &[&["query", "--run", "marin-535b-hero"][..], more].concat());
    let o = health(&["--snap", "1", "health"]);
    let t = String::from_utf8(o.stdout).unwrap();
    assert_eq!(o.status.code(), Some(1), "{t}");
    assert!(t.contains("× ANOMALY (3)") && t.contains("DIRTY (+3 files)") && t.contains("48/48 layers"), "{t}");
    let o = health(&["health", "--format", "json"]);
    let v: Value = serde_json::from_slice(&o.stdout).unwrap();
    assert_eq!((&v["verdict"], &v["nans"]["count"], &v["spikes"]["count"]), (&json!("anomaly"), &json!(14), &json!(3)));

    // A server that holds the store open is no obstacle.
    let server = Served::new(dir.path());
    assert!(stdout(&ask("SELECT 1 AS one", &[])).contains("one"));
    drop(server);
}

#[tokio::test]
async fn sync_subcommand_uploads_offline_spool() {
    let data = tempfile::tempdir().unwrap();
    let spool = tempfile::tempdir().unwrap();

    // Log offline while pointing at an unreachable port.
    let cfg = trk_client::ClientConfig::new("http://127.0.0.1:1", "cli-proj", "offline-run", spool.path());
    let handle = trk_client::RunHandle::open(cfg).unwrap();
    for step in 0..10 {
        handle.log(step, &[("loss", 5.0 - step as f64 * 0.25)]).unwrap();
    }
    let stats = handle.finish(std::time::Duration::from_millis(100)).unwrap();
    assert!(!stats.is_drained());

    // Start the server and replay via `trk sync`.
    let server = Served::new(data.path());
    let out =
        stdout(&run(data.path(), &["sync", spool.path().to_str().unwrap(), "--server", &server.base, "--finish"]));
    assert!(out.contains("10 records (10 points)") && out.contains("acked seq 10/10"), "{out}");

    let detail = server.call("/v1/projects/cli-proj/runs/offline-run", None).await;
    assert_eq!(detail["run"]["state"], "finished");
    let loss = detail["metrics"].as_array().unwrap().iter().find(|m| m["name"] == "loss").unwrap();
    assert_eq!(loss["samples"], 10);

    // Syncing again via a URL alias (`localhost` via TRK_SERVER) must succeed as a no-op (no 409).
    let alias = server.base.replace("127.0.0.1", "localhost");
    let o_alias =
        trk(data.path()).env("TRK_SERVER", &alias).args(["sync", spool.path().to_str().unwrap()]).output().unwrap();
    let out_alias = stdout(&o_alias);
    assert!(out_alias.contains("0 records (0 points)"), "{out_alias}");

    // Syncing with no CA bundle over plain HTTP still succeeds cleanly.
    let o_noca = trk(data.path())
        .env("SSL_CERT_FILE", "/nonexistent/ca.pem")
        .env("SSL_CERT_DIR", "/nonexistent/certs")
        .args(["sync", spool.path().to_str().unwrap()])
        .output()
        .unwrap();
    assert!(o_noca.status.success(), "{o_noca:?}");

    // Missing spool directory exits non-zero with a clear not-found error.
    let err_missing = failure(&run(data.path(), &["sync", "/nonexistent/trk-spool-dir"]));
    assert!(err_missing.contains("not found") || err_missing.contains("no spool"), "{err_missing}");

    // Mid-file WAL corruption must fail `trk sync --finish` with exit code 1 and refuse to finish.
    let bad_spool = tempfile::tempdir().unwrap();
    let h = trk_client::RunHandle::open(trk_client::ClientConfig::new(
        "http://127.0.0.1:1",
        "cli-proj",
        "corrupt-run",
        bad_spool.path(),
    ))
    .unwrap();
    for step in 0..40 {
        h.log(step, &[("loss", 1.0)]).unwrap();
    }
    drop(h);
    let wal = bad_spool.path().join("spool.wal");
    let mut raw = std::fs::read(&wal).unwrap();
    let mid = raw.len() / 2;
    raw[mid] ^= 0x42;
    std::fs::write(&wal, &raw).unwrap();

    let err_corrupt =
        failure(&run(data.path(), &["sync", bad_spool.path().to_str().unwrap(), "--server", &server.base, "--finish"]));
    assert!(err_corrupt.contains("corrupt"), "{err_corrupt}");
    let bad_detail = server.call("/v1/projects/cli-proj/runs/corrupt-run", None).await;
    assert_ne!(bad_detail["run"]["state"], "finished");
}

#[tokio::test]
async fn import_trace_subcommand_imports_kineto_gz_traceml_and_nsys() {
    use flate2::{Compression, write::GzEncoder};
    use std::io::Write;

    let data = tempfile::tempdir().unwrap();
    let traces = tempfile::tempdir().unwrap();

    // 1) Gzipped multi-rank Kineto (torch.profiler) files into local file store.
    for (rank, comm_us) in [(0, 5_000.0), (1, 35_000.0)] {
        let doc = json!({
            "distributedInfo": { "rank": rank },
            "traceEvents": [
                { "ph": "M", "name": "thread_name", "pid": 1, "tid": 1, "args": { "name": "python" } },
                { "ph": "M", "name": "thread_name", "pid": 0, "tid": 13, "args": { "name": "stream 13 (nccl)" } },
                { "ph": "X", "name": "ProfilerStep#100", "cat": "user_annotation", "pid": 1, "tid": 1, "ts": 0.0, "dur": 50_000.0 },
                { "ph": "X", "name": "moe_dispatch", "cat": "user_annotation", "pid": 1, "tid": 1, "ts": 100.0, "dur": 500.0 },
                { "ph": "X", "name": "cudaLaunchKernel", "cat": "cuda_runtime", "pid": 1, "tid": 1, "ts": 200.0, "dur": 50.0, "args": { "correlation": 77 } },
                { "ph": "X", "name": "ncclKernel_AllToAll", "cat": "kernel", "pid": 0, "tid": 13, "ts": 1_000.0, "dur": comm_us, "args": { "correlation": 77 } }
            ]
        });
        let p = traces.path().join(format!("rank_{rank:02}.json.gz"));
        let mut gz = GzEncoder::new(std::fs::File::create(&p).unwrap(), Compression::fast());
        gz.write_all(&serde_json::to_vec(&doc).unwrap()).unwrap();
        gz.finish().unwrap();
    }
    let f0 = traces.path().join("rank_00.json.gz");
    let f1 = traces.path().join("rank_01.json.gz");
    let out = stdout(&run(
        data.path(),
        &["import-trace", "--project", "prof", "--run", "train-a", f0.to_str().unwrap(), f1.to_str().unwrap()],
    ));
    assert!(out.contains("step 100: 2 ranks") && out.contains("gpu_01"), "{out}");

    // 2) TraceML JSON uploaded over HTTP to a running server, then cross-step diffed.
    let server = Served::new(data.path());
    // Newly created local-import runs should be marked `finished` (not stuck `running`).
    let detail = server.call("/v1/projects/prof/runs/train-a", None).await;
    assert_eq!(detail["run"]["state"], "finished");

    let tml = json!({
        "step": 200,
        "ranks": [
            { "rank": 0, "phases": { "forward": 10.0, "nccl_alltoall": 5.0 } },
            { "rank": 1, "phases": { "forward": 10.0, "nccl_alltoall": 60.0 } }
        ]
    });
    let tml_path = traces.path().join("step200.traceml.json");
    std::fs::write(&tml_path, serde_json::to_vec(&tml).unwrap()).unwrap();
    // Combining --server with TRK_DATA / --data must be rejected so traces are never silently misrouted.
    let conflict = failure(&run(
        data.path(),
        &[
            "import-trace",
            "--project",
            "prof",
            "--run",
            "train-a",
            "--server",
            &server.base,
            tml_path.to_str().unwrap(),
        ],
    ));
    assert!(conflict.contains("cannot combine --server"), "{conflict}");

    let out_http = stdout(
        &trk_bare()
            .args([
                "import-trace",
                "--project",
                "prof",
                "--run",
                "train-a",
                "--server",
                &server.base,
                tml_path.to_str().unwrap(),
            ])
            .output()
            .unwrap(),
    );
    assert!(out_http.contains("step 200: 2 ranks") && out_http.contains("gpu_01"), "{out_http}");

    let cross =
        server.call("/v1/projects/prof/runs/train-a/traces/flame?step=200&target=1&ref=1&ref_step=100", None).await;
    assert_eq!((&cross["step"], &cross["ref_step"]), (&json!(200), &json!(100)));

    // 3) Nsight Systems `nsys stats --format json` uploaded over HTTP.
    let nsys = json!([
        { "Name": "cutlass_gemm_bf16", "Total Time (ns)": 14_000_000, "Instances": 3 },
        { "Name": "ncclDevKernel_AllReduce", "Total Time (ns)": 8_000_000, "Instances": 2 }
    ]);
    let nsys_path = traces.path().join("gpu_00.nsys.json");
    std::fs::write(&nsys_path, serde_json::to_vec(&nsys).unwrap()).unwrap();
    let out_nsys = stdout(
        &trk_bare()
            .args([
                "import-trace",
                "--project",
                "prof",
                "--run",
                "train-a",
                "--step",
                "300",
                "--server",
                &server.base,
                nsys_path.to_str().unwrap(),
            ])
            .output()
            .unwrap(),
    );
    assert!(out_nsys.contains("step 300: 1 ranks"), "{out_nsys}");

    // 4) Truncated gzip fails cleanly.
    let trunc_path = traces.path().join("broken.json.gz");
    let raw_gz = std::fs::read(&f0).unwrap();
    std::fs::write(&trunc_path, &raw_gz[..raw_gz.len().min(12)]).unwrap();
    let err_gz = failure(&run(
        data.path(),
        &["import-trace", "--project", "prof", "--run", "train-a", trunc_path.to_str().unwrap()],
    ));
    assert!(err_gz.contains("decompress") || err_gz.contains("corrupt"), "{err_gz}");

    // 5) HTTP 404 (wrong prefix) and HTTP 401 (auth-protected server) map cleanly.
    let bad_base = format!("{}/does-not-exist", server.base);
    let err_404 = failure(
        &trk_bare()
            .args([
                "import-trace",
                "--project",
                "prof",
                "--run",
                "train-a",
                "--step",
                "301",
                "--server",
                &bad_base,
                nsys_path.to_str().unwrap(),
            ])
            .output()
            .unwrap(),
    );
    assert!(err_404.contains("404") || err_404.contains("not found"), "{err_404}");
    drop(server);

    let auth_dir = tempfile::tempdir().unwrap();
    let auth_server = Served::with_token(auth_dir.path(), "top-secret-token-1234");
    let err_401 = failure(
        &trk_bare()
            .args([
                "import-trace",
                "--project",
                "prof",
                "--run",
                "train-a",
                "--step",
                "302",
                "--server",
                &auth_server.base,
                nsys_path.to_str().unwrap(),
            ])
            .output()
            .unwrap(),
    );
    assert!(err_401.contains("401") || err_401.contains("auth") || err_401.contains("forbidden"), "{err_401}");
}

#[tokio::test]
async fn watch_subcommand_streams_run_until_done() {
    let dir = tempfile::tempdir().unwrap();
    let server = Served::new(dir.path());
    server.call("/v1/projects/p/runs", Some(json!({ "name": "r" }))).await;
    let attempt = server.call("/v1/projects/p/runs/r/attempts", Some(json!({}))).await["attempt_id"].clone();
    let writer = server
        .call(&format!("/v1/projects/p/runs/r/attempts/{attempt}/writers"), Some(json!({ "label": "w" })))
        .await["writer_id"]
        .clone();

    let watcher = trk(dir.path())
        .args([
            "watch",
            "--server",
            &server.base,
            "--project",
            "p",
            "--run",
            "r",
            "--format",
            "jsonl",
            "--interval-ms",
            "50",
            "--until-done",
        ])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();

    // Give the SSE stream a brief moment to connect, then log points and finish the run.
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    server
        .call(
            "/v1/projects/p/runs/r/batches",
            Some(json!({
                "attempt": attempt,
                "writer": writer,
                "seq": 1,
                "points": [
                    { "metric": "loss", "step": 1, "value": 2.0 },
                    { "metric": "loss", "step": 2, "value": 1.5 }
                ]
            })),
        )
        .await;
    tokio::time::sleep(std::time::Duration::from_millis(120)).await;
    let http = trk_core::http::build_client(&server.base, std::time::Duration::from_secs(5), None).unwrap();
    let patch = http
        .patch(format!("{}/v1/projects/p/runs/r", server.base))
        .json(&json!({ "state": "finished" }))
        .send()
        .await
        .unwrap();
    assert!(patch.status().is_success(), "{}", patch.text().await.unwrap());

    let out = tokio::task::spawn_blocking(move || watcher.wait_with_output().unwrap()).await.unwrap();
    assert!(out.status.success(), "stderr: {}", String::from_utf8_lossy(&out.stderr));
    let text = String::from_utf8(out.stdout).unwrap();
    let events: Vec<Value> = text.lines().map(|l| serde_json::from_str(l).unwrap()).collect();
    assert!(events.iter().any(|e| e["type"] == "hello"), "{text}");
    assert!(events.iter().any(|e| e["type"] == "run_tick" && e["state"] == "finished"), "{text}");

    // CI-gate safety (H8): `--until-done` and `--fail-on-anomaly` require `--run` and fail fast.
    let bad =
        trk(dir.path()).args(["watch", "--server", &server.base, "--project", "p", "--until-done"]).output().unwrap();
    assert!(!bad.status.success(), "must reject --until-done without --run");
    let bad2 = trk(dir.path())
        .args(["watch", "--server", &server.base, "--project", "p", "--fail-on-anomaly"])
        .output()
        .unwrap();
    assert!(!bad2.status.success(), "must reject --fail-on-anomaly without --run");

    // Deleted run with `--until-done` exits non-zero promptly instead of hanging.
    server.call("/v1/projects/p/runs", Some(json!({ "name": "del-me" }))).await;
    let del_watcher = trk(dir.path())
        .args([
            "watch",
            "--server",
            &server.base,
            "--project",
            "p",
            "--run",
            "del-me",
            "--interval-ms",
            "50",
            "--until-done",
        ])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    let del = http.delete(format!("{}/v1/projects/p/runs/del-me", server.base)).send().await.unwrap();
    assert!(del.status().is_success(), "{}", del.text().await.unwrap());
    let del_out = tokio::task::spawn_blocking(move || del_watcher.wait_with_output().unwrap()).await.unwrap();
    assert!(!del_out.status.success(), "deleted run must exit non-zero");
}

#[test]
fn import_wandb_parquet_cli_catalog_and_validation() {
    let dir = tempfile::tempdir().unwrap();
    let store_dir = dir.path().join("store");
    assert!(failure(&run(&store_dir, &["import", "wandb-parquet"])).contains("--history"));

    let cat_path = dir.path().join("runs.jsonl");
    let rows = [
        json!({"name": "marin-run-a", "state": "finished", "config": {"optimizer": {"value": {"learning_rate": 1.5e-4}}}, "summaryMetrics": {"_step": 5000, "train/loss": 1.42}}),
        json!({"name": "marin-run-b", "state": "crashed", "config": {"optimizer": {"value": {"learning_rate": 5.0e-4}}}, "summaryMetrics": {"_step": 1200, "train/loss": 3.10}}),
    ];
    std::fs::write(&cat_path, rows.iter().map(|r| r.to_string()).collect::<Vec<_>>().join("\n")).unwrap();

    let out = stdout(&run(
        &store_dir,
        &["import", "wandb-parquet", "--project", "marin", "--catalog-jsonl", cat_path.to_str().unwrap(), "--json"],
    ));
    let report: Value = serde_json::from_str(&out).unwrap();
    assert_eq!(report["catalogs"][0]["runs_imported"], 2);

    let q_out = stdout(&run(
        &store_dir,
        &["query", "--project", "marin", "--format", "json", "SELECT name, state, step FROM runs ORDER BY name ASC"],
    ));
    let q_rows: Vec<Value> = serde_json::from_str(&q_out).unwrap();
    assert_eq!(q_rows.len(), 2);
    assert_eq!(q_rows[0]["name"], "marin-run-a");
    assert_eq!(q_rows[0]["step"], 5000);
    assert_eq!(q_rows[1]["name"], "marin-run-b");
    assert_eq!(q_rows[1]["state"], "crashed");
}

#[test]
fn auth_subcommand_manages_users_roles_and_keys() {
    let dir = tempfile::tempdir().unwrap();
    let store_dir = dir.path().join("store");

    let created = stdout(&run(
        &store_dir,
        &["auth", "create-user", "--email", "ops@lab.ai", "--name", "Ops", "--role", "viewer"],
    ));
    assert!(created.contains("ops@lab.ai") && created.contains("role=viewer"), "{created}");

    let updated = stdout(&run(&store_dir, &["auth", "set-role", "--email", "ops@lab.ai", "--role", "admin"]));
    assert!(updated.contains("global role to admin"), "{updated}");

    let proj_role = stdout(&run(
        &store_dir,
        &["auth", "set-role", "--email", "ops@lab.ai", "--project", "east", "--role", "writer"],
    ));
    assert!(proj_role.contains("project 'east' to writer"), "{proj_role}");

    let key_out = stdout(&run(
        &store_dir,
        &[
            "auth",
            "create-key",
            "--email",
            "ops@lab.ai",
            "--name",
            "ci-bot",
            "--role",
            "writer",
            "--projects",
            "east",
            "--expires-days",
            "7",
        ],
    ));
    let raw_key = key_out.lines().last().unwrap_or("");
    assert!(raw_key.starts_with("trk_k_") && raw_key.len() > 30, "{key_out}");

    // Zero or out-of-range expiration days must be rejected cleanly.
    let zero_exp =
        run(&store_dir, &["auth", "create-key", "--email", "ops@lab.ai", "--name", "bad0", "--expires-days", "0"]);
    assert!(!zero_exp.status.success(), "zero expiry must fail");
    let huge_exp = run(
        &store_dir,
        &["auth", "create-key", "--email", "ops@lab.ai", "--name", "badmax", "--expires-days", "999999"],
    );
    assert!(!huge_exp.status.success(), "out-of-range expiry must fail");

    let users = stdout(&run(&store_dir, &["auth", "list-users"]));
    assert!(users.contains("ops@lab.ai\tadmin\tlocal\tactive"), "{users}");
}
