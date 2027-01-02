// Uses only the release libraries and the real trk mcp process. Each test owns a disposable store.
use serde_json::{Value, json};
use std::{
    io::Write,
    path::Path,
    process::{Command, Stdio},
    sync::Arc,
    time::{Duration, Instant},
};
use trk_core::{
    Goal, MetricSpec, RunId, ScalarColumns, SummaryValues, WriterSpec,
    api::{CreateRun, ForkSpec, PatchRun, QueryKind, QueryRequest},
    frame::Key,
    ingest::MetricRef,
};
use trk_store::{Mode, Store, StoreConfig};
use trk_viz_data::Client;
use trk_viz_scene::{Link, Scene, Session, evals::EvalMatrix};

const ACC: &str = "eval/core/accuracy";
const BRIER: &str = "eval/core/brier_score";
const ECE: &str = "eval/core/ece";
const LOCK: &str = "eval/heldout/accuracy";
fn data() -> tempfile::TempDir {
    let dir = tempfile::tempdir_in(Path::new(file!()).parent().unwrap()).unwrap();
    tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap().block_on(async {
        let s =
            Store::open(StoreConfig { background: false, ..StoreConfig::new(Mode::File, dir.path()) }).await.unwrap();
        let p = s.runs.ensure_project("local", "lab").await.unwrap().id;
        let specs = [
            MetricSpec::scalar(ACC),
            MetricSpec { goal: Some(Goal::Minimize), ..MetricSpec::scalar(BRIER) },
            MetricSpec::scalar(LOCK),
            MetricSpec::scalar("train/loss"),
            MetricSpec { goal: Some(Goal::Minimize), ..MetricSpec::scalar(ECE) },
        ];
        let metrics = s.runs.intern_metrics(p, &specs).await.unwrap();
        assert_eq!(metrics[1].spec.goal, Some(Goal::Minimize));
        for (name, metric, h, points) in [
            ("base", 0, "", vec![(1000, 70.)]),
            ("edge", 0, "", vec![(2000, 80.), (3000, 60.), (3001, 90.)]),
            ("ranks", 0, "", vec![(3000, 60.), (3001, 80.)]),
            ("tie", 0, "", vec![(1000, 80.), (1000, 60.)]),
            ("dense", 0, "", vec![(3000, 60.), (3001, 80.)]),
            ("old", 1, "", vec![(10, 0.10)]),
            ("new", 1, "", vec![(10, 0.20)]),
            ("history", 0, "", vec![(1000, 60.), (1200, 80.)]),
            ("summary", 0, "", vec![(900, 80.), (1000, 60.)]),
            ("absent", 3, "h222", vec![(1000, 0.1)]),
            ("unknown", 2, "", vec![(1000, 70.)]),
            ("one", 2, "h111", vec![(1000, 70.)]),
            ("two", 2, "h222", vec![(1000, 70.)]),
            ("child", 3, "h222", vec![(1100, 0.1)]),
        ] {
            let req = CreateRun {
                name: name.into(),
                host_meta: json!({"eval_hashes":{(LOCK):h}}),
                history_parent: (name == "child").then(|| ForkSpec {
                    parent_run: "one".into(),
                    fork_step_inclusive: 1000,
                    ..Default::default()
                }),
                ..Default::default()
            };
            let id = RunId(s.create_run(p, req).await.unwrap().run_id);
            let attempt = s.create_attempt(id, Default::default()).await.unwrap().attempt_id;
            for (i, (step, v)) in points.into_iter().enumerate() {
                let rank = if matches!(name, "ranks" | "tie") { i as i32 } else { 0 };
                let spec = WriterSpec { label: format!("r{rank}"), rank: Some(rank), ..Default::default() };
                let writer = s.runs.register_writer(id, &spec).await.unwrap().id.0;
                let mut cols = ScalarColumns::default();
                cols.push(metrics[metric].id.0, Some(step), None, None, v);
                if metric == 1 {
                    cols.push(metrics[4].id.0, Some(step), None, None, v);
                }
                let rec = s
                    .append_columns(p, id, Key { attempt, writer, seq: i as i64 + 1 }, cols, Default::default())
                    .await
                    .unwrap();
                if name == "history" && i == 0 {
                    assert_eq!(rec.snapshot, 2);
                }
                if name == "summary" && i == 0 {
                    let summary = [(ACC.to_owned(), SummaryValues { ckpt: Some(80.), ..Default::default() })].into();
                    s.patch_run(id, PatchRun { summary: Some(summary), ..Default::default() }, None).await.unwrap();
                }
            }
        }
        s.close().await.unwrap();
    });
    dir
}
fn drive(session: &mut Session, scene: &mut Scene) {
    let start = Instant::now();
    loop {
        session.update(scene, start.elapsed().as_secs_f64());
        assert_eq!(session.problem(0.0), None);
        if session.is_settled(scene) {
            return;
        }
        assert!(start.elapsed() < Duration::from_secs(10));
        std::thread::sleep(Duration::from_millis(2));
    }
}
fn ui(d: &Path, runs: &str) -> (Arc<EvalMatrix>, Scene) {
    let mut session = Session::new(Client::open(d, || ()).unwrap());
    let mut scene = Scene::open(Link::parse(&format!("screen=evals&project=lab&runs={runs}")));
    drive(&mut session, &mut scene);
    (session.eval_matrix(&scene).unwrap(), scene)
}
fn mcp(d: &Path, args: Value) -> Value {
    let mut c = Command::new(env!("CARGO_BIN_EXE_trk"));
    for (k, _) in std::env::vars().filter(|(k, _)| k.starts_with("TRK_")) {
        c.env_remove(k);
    }
    let mut child = c
        .arg("mcp")
        .env("TRK_MODE", "file")
        .env("TRK_DATA", d)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let req = json!({"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"eval_matrix","arguments":args}});
    writeln!(child.stdin.take().unwrap(), "{req}").unwrap();
    let out = child.wait_with_output().unwrap();
    assert!(out.status.success());
    let msg: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(msg["result"]["isError"], false, "{msg}");
    serde_json::from_str(msg["result"]["content"][0]["text"].as_str().unwrap()).unwrap()
}
fn scores(d: &Path, run: &str) -> (f64, f64) {
    let (m, _) = ui(d, &format!("base,{run}"));
    let v = mcp(d, json!({"runs":["base",run]}));
    let row = v["top_regressions"].get(0).unwrap_or(&v["top_gains"][0]);
    (m.rows[0].cells[1].value.unwrap(), row[2].as_f64().unwrap())
}

#[test]
fn clipped_bucket() {
    let d = data();
    assert_eq!(scores(d.path(), "edge@3000"), (60., 60.));
}
#[test]
fn full_bucket_distinct_writers() {
    let d = data();
    assert_eq!(scores(d.path(), "ranks@3001"), (80., 80.));
}
#[test]
fn goal() {
    let d = data();
    let (m, _) = ui(d.path(), "old,new");
    let v = mcp(d.path(), json!({"runs":["old","new"]}));
    let sc = &v["compared"][0]["summary"];
    assert_eq!(
        (m.rows[0].goal, m.rows.len(), m.scorecards[1].wins, sc["wins"].as_u64(), sc["losses"].as_u64()),
        (Goal::Minimize, 2, 0, Some(0), Some(2))
    );
}
#[test]
fn pin() {
    let d = data();
    let (m, scene) = ui(d.path(), "base,history&snap=2");
    let v = mcp(d.path(), json!({"runs":["base","history"],"snapshot":2}));
    assert_eq!(v["top_regressions"][0][2], 60, "{v}");
    assert_eq!(
        (m.rows[0].cells[1].value, scene.link().snap, v["compared"][0]["step"].as_i64()),
        (Some(60.), Some(2), Some(1000))
    );
}
#[test]
fn copy_summary() {
    let d = data();
    let (m, _) = ui(d.path(), "base,summary");
    let cmd = m.mcp_command(Some("lab"), None);
    let runs: Value =
        serde_json::from_str(cmd.split_once("runs=").unwrap().1.split_once(", baseline=").unwrap().0).unwrap();
    let v = mcp(d.path(), json!({"runs":runs,"baseline":runs[0]}));
    assert_eq!(m.scorecards[1].wins as u64, v["compared"][0]["summary"]["wins"].as_u64().unwrap(), "{cmd} -> {v}");
}
#[test]
fn hash_order() {
    let d = data();
    let ab = mcp(d.path(), json!({"runs":["unknown","one","two"]}));
    let ba = mcp(d.path(), json!({"runs":["unknown","two","one"]}));
    assert_eq!(ab["compared"][0]["summary"], ba["compared"][1]["summary"]);
}
#[test]
fn inherited_hash() {
    let d = data();
    let (m, _) = ui(d.path(), "one,child@1000");
    let v = mcp(d.path(), json!({"runs":["one","child@1000"]}));
    assert_eq!((m.total_hash_drifts, v["compared"][0]["summary"]["hash_drifts"].as_u64()), (0, Some(0)), "{v}");
}

#[test]
fn store_controls() {
    let d = data();
    tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap().block_on(async {
        let s =
            Store::open(StoreConfig { read_only: true, background: false, ..StoreConfig::new(Mode::File, d.path()) })
                .await
                .unwrap();
        for (name, step, expected) in
            [("edge", 3000, 60.), ("ranks", 3001, 80.), ("tie", 1000, 80.), ("dense", 3001, 80.)]
        {
            let id = s.run("lab", name).await.unwrap().id;
            for kind in [QueryKind::Bands, QueryKind::Chart, QueryKind::Scan] {
                let q = QueryRequest {
                    step_range: Some([0, step + 1]),
                    metrics: vec![MetricRef::Name(ACC.into())],
                    max_buckets: if kind == QueryKind::Chart { 1 } else { 2048 },
                    ..QueryRequest::new(kind)
                };
                let answer = s.query(id, &q).await.unwrap().1;
                let rows = trk_core::table::json(&answer.batch);
                if kind == QueryKind::Bands {
                    eprintln!("{name} width={} last={}", answer.width, rows.last().unwrap());
                    if name == "edge" {
                        assert_eq!(rows.last().unwrap()["median"].as_f64(), Some(60.));
                    }
                    continue;
                }
                let (st, val) = if kind == QueryKind::Chart { ("last_step", "last") } else { ("step", "value") };
                let latest =
                    rows.iter().max_by_key(|r| (r[st].as_i64().unwrap(), -r["writer"].as_i64().unwrap())).unwrap();
                assert_eq!((latest[st].as_i64(), latest[val].as_f64()), (Some(step), Some(expected)));
                assert!(latest["metric"].is_i64());
            }
        }
    });
}
#[test]
fn single_writer_and_explicit_hash_controls() {
    let d = data();
    assert_eq!(scores(d.path(), "dense@3001"), (80., 80.));
    assert_eq!(scores(d.path(), "edge@3001"), (90., 90.));
    assert_eq!(scores(d.path(), "summary"), (80., 80.));
    assert_eq!(scores(d.path(), "summary@1000"), (60., 60.));
    let v = mcp(d.path(), json!({"runs":["one","two"]}));
    assert_eq!(v["compared"][0]["summary"]["heldout"], "failed");
}
#[test]
fn same_step_lowest_writer() {
    let d = data();
    assert_eq!(scores(d.path(), "tie"), (80., 80.));
    assert_eq!(scores(d.path(), "tie@1000"), (80., 80.));
}
#[test]
fn absent_holdout() {
    let d = data();
    let v = mcp(d.path(), json!({"runs":["one","absent"]}));
    let sc = &v["compared"][0]["summary"];
    assert_eq!(sc["missing"], 1);
    assert_eq!((sc["heldout"].as_str(), sc["hash_drifts"].as_u64()), (Some("missing"), Some(0)));
}
#[test]
fn previous_run_snapshot() {
    let d = data();
    let mut session = Session::new(Client::open(d.path(), || ()).unwrap());
    let mut scene = Scene::open(Link::parse("screen=run&project=lab&run=edge"));
    drive(&mut session, &mut scene);
    assert_eq!(session.snapshot(&scene), Some(4));
    scene.go(trk_viz_scene::link::Screen::Evals);
    scene.evals.runs = ["base", "history"].map(|n| trk_viz_scene::evals::RunRef::new(n, None)).into();
    drive(&mut session, &mut scene);
    let heads: Vec<_> = session.eval_runs(&scene).unwrap().iter().map(|r| r.snapshot).collect();
    assert_eq!(heads, [2, 3]);
    let cmd = session.eval_matrix(&scene).unwrap().mcp_command(scene.project.as_deref(), session.snapshot(&scene));
    assert!(!cmd.contains("snapshot=4"), "{cmd} for heads {heads:?}");
}
