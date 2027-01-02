//! Screen 7 and `eval_matrix` score the same checkpoints the same way, and a copied call says the
//! same again.

use serde_json::{Value, json};
use std::{
    path::Path,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use trk_core::{
    AttemptSpec, Goal, MetricSpec, RunId, ScalarColumns, SummaryValues, WriterSpec,
    api::{CreateRun, ForkSpec, PatchRun},
    frame::Key,
};
use trk_store::{Mode, Store, StoreConfig};
use trk_viz_data::Client;
use trk_viz_scene::{Link, Scene, Session, evals::EvalMatrix, link::Screen};

const ACC: &str = "eval/core/accuracy";
const BRIER: &str = "eval/core/brier_score";
const ECE: &str = "eval/core/ece";
const LOCK: &str = "eval/heldout/accuracy";

/// `(name, metrics, harness digest, [(step, writer, value)])`. Every point is a batch of its own.
type Run = (&'static str, &'static [&'static str], &'static str, &'static [(i64, i32, f64)]);

const RUNS: [Run; 17] = [
    ("base", &[ACC], "", &[(1000, 0, 70.)]),
    // Read at 3000, buckets are two steps wide and the last one holds a single sample.
    ("edge", &[ACC], "", &[(2000, 0, 80.), (3000, 0, 60.), (3001, 0, 90.)]),
    ("ranks", &[ACC], "", &[(3000, 0, 60.), (3001, 1, 80.)]),
    ("tie", &[ACC], "", &[(1000, 0, 80.), (1000, 1, 60.)]),
    ("tie3", &[ACC], "", &[(1000, 0, 80.), (1000, 1, 60.), (1000, 2, 50.)]),
    ("broke", &[ACC], "", &[(900, 0, 80.), (1000, 0, f64::NAN)]),
    ("old", &[BRIER, ECE], "", &[(10, 0, 0.10)]),
    ("new", &[BRIER, ECE], "", &[(10, 0, 0.20)]),
    ("history", &[ACC], "", &[(1000, 0, 60.), (1200, 0, 80.)]),
    // The same without a restart in between.
    ("steady", &[ACC], "", &[(1000, 0, 60.), (1200, 0, 80.)]),
    ("summary", &[ACC], "", &[(900, 0, 80.), (1000, 0, 60.)]),
    ("absent", &["train/loss"], "h222", &[(1000, 0, 0.1)]),
    ("unknown", &[LOCK], "", &[(1000, 0, 70.)]),
    ("one", &[LOCK], "h111", &[(1000, 0, 70.)]),
    ("two", &[LOCK], "h222", &[(1000, 0, 70.)]),
    ("child", &["train/loss"], "h222", &[(1100, 0, 0.1)]),
    ("again", &[LOCK], "h111", &[(1000, 0, 70.)]),
];

fn rt() -> tokio::runtime::Runtime {
    tokio::runtime::Runtime::new().unwrap()
}

fn store() -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    rt().block_on(fill(dir.path()));
    dir
}

async fn fill(dir: &Path) {
    let cfg = StoreConfig { background: false, ..StoreConfig::new(Mode::File, dir) };
    let s = Store::open(cfg).await.unwrap();
    let p = s.runs.ensure_project("local", "lab").await.unwrap().id;
    let less = |name: &str| MetricSpec { goal: Some(Goal::Minimize), ..MetricSpec::scalar(name) };
    s.runs.intern_metrics(p, &[less(BRIER), less(ECE)]).await.unwrap();
    for (name, metrics, digest, points) in RUNS {
        let specs: Vec<MetricSpec> = metrics.iter().map(|m| MetricSpec::scalar(*m)).collect();
        let metrics = s.runs.intern_metrics(p, &specs).await.unwrap();
        let fork = ForkSpec { parent_run: "one".into(), fork_step_inclusive: 1000, ..ForkSpec::default() };
        let req = CreateRun {
            name: name.into(),
            host_meta: json!({ "eval_hashes": { LOCK: digest } }),
            history_parent: (name == "child").then_some(fork),
            ..CreateRun::default()
        };
        let id = RunId(s.create_run(p, req).await.unwrap().run_id);
        let mut attempt = s.create_attempt(id, Default::default()).await.unwrap().attempt_id;
        for (i, (step, rank, v)) in points.iter().enumerate() {
            if name == "history" && i > 0 {
                let restart = AttemptSpec { resume_step: Some(*step), ..AttemptSpec::default() };
                attempt = s.create_attempt(id, restart).await.unwrap().attempt_id;
            }
            let spec = WriterSpec { label: format!("r{rank}"), rank: Some(*rank), ..WriterSpec::default() };
            let writer = s.runs.register_writer(id, &spec).await.unwrap().id.0;
            let mut cols = ScalarColumns::default();
            for m in &metrics {
                cols.push(m.id.0, Some(*step), None, None, *v);
            }
            let key = Key { attempt, writer, seq: i as i64 + 1 };
            s.append_columns(p, id, key, cols, Default::default()).await.unwrap();
        }
        if name == "summary" {
            let best = SummaryValues { ckpt: Some(80.), ..SummaryValues::default() };
            let patch = PatchRun { summary: Some([(ACC.to_owned(), best)].into()), ..PatchRun::default() };
            s.patch_run(id, patch, None).await.unwrap();
        }
    }
    s.close().await.unwrap();
}

/// What Screen 7 shows once everything has loaded.
fn settle(session: &mut Session, scene: &mut Scene) {
    let start = Instant::now();
    loop {
        session.update(scene, start.elapsed().as_secs_f64());
        assert_eq!(session.problem(0.0), None);
        if session.is_settled(scene) {
            return;
        }
        assert!(start.elapsed() < Duration::from_secs(20), "never settled");
        std::thread::sleep(Duration::from_millis(2));
    }
}

fn screen(dir: &Path, query: &str) -> (Session, Scene, Arc<EvalMatrix>) {
    let mut session = Session::new(Client::open(dir, || ()).unwrap());
    let mut scene = Scene::open(Link::parse(&format!("screen=evals&project=lab&{query}")));
    settle(&mut session, &mut scene);
    let m = session.eval_matrix(&scene).unwrap();
    (session, scene, m)
}

fn tool(dir: &Path, args: Value) -> Value {
    rt().block_on(call(dir, args))
}

async fn call(dir: &Path, args: Value) -> Value {
    let (client, server) = tokio::io::duplex(1 << 20);
    let (input, output) = tokio::io::split(server);
    let served = tokio::spawn(trk_mcp::serve(StoreConfig::new(Mode::File, dir), None, input, output));
    let (output, mut input) = tokio::io::split(client);
    let request = json!({ "jsonrpc": "2.0", "id": 1, "method": "tools/call",
        "params": { "name": "eval_matrix", "arguments": args } });
    input.write_all(format!("{request}\n").as_bytes()).await.unwrap();
    let r: Value = serde_json::from_str(&BufReader::new(output).lines().next_line().await.unwrap().unwrap()).unwrap();
    input.shutdown().await.unwrap();
    served.await.unwrap().unwrap();
    assert_eq!(r["result"]["isError"], false, "{args} -> {r}");
    serde_json::from_str(r["result"]["content"][0]["text"].as_str().unwrap()).unwrap()
}

/// The arguments of a call as `[Copy MCP]` writes it.
fn arguments(call: &str) -> Value {
    let inner = call.strip_prefix("eval_matrix(").unwrap().strip_suffix(')').unwrap();
    let mut out = serde_json::Map::new();
    let mut rest = inner;
    while let Some((name, tail)) = rest.split_once('=') {
        let mut values = serde_json::Deserializer::from_str(tail).into_iter::<Value>();
        out.insert(name.into(), values.next().unwrap().unwrap());
        rest = tail[values.byte_offset()..].trim_start_matches(", ");
    }
    Value::Object(out)
}

/// The score of `run` against `base` in both, `None` where it has none.
fn scores(dir: &Path, run: &str) -> (Option<f64>, Option<f64>) {
    let (_, _, m) = screen(dir, &format!("runs=base,{run}"));
    let v = tool(dir, json!({ "runs": ["base", run] }));
    let row = v["top_regressions"].get(0).or_else(|| v["top_gains"].get(0));
    (m.rows[0].cells[1].value, row.and_then(|r| r[2].as_f64()))
}

#[test]
fn a_checkpoint_scores_its_newest_sample() {
    let dir = store();
    let want = [
        ("edge@3000", Some(60.)),
        ("edge@3001", Some(90.)),
        ("edge@2999", Some(80.)),
        // The newest step decides, whichever writer logged it. On a tie the lowest writer does.
        ("ranks@3001", Some(80.)),
        ("ranks", Some(80.)),
        ("tie", Some(80.)),
        ("tie@1000", Some(80.)),
        ("tie3", Some(80.)),
        // An evaluation that came out as NaN is no score, and the one before it is not its score.
        ("broke", None),
        ("broke@999", Some(80.)),
        ("summary", Some(60.)),
    ];
    let got = want.map(|(run, _)| (run, scores(dir.path(), run)));
    assert_eq!(got, want.map(|(run, score)| (run, (score, score))), "(screen, tool)");
}

#[test]
fn a_registered_goal_decides_what_is_better() {
    let dir = store();
    let (_, _, m) = screen(dir.path(), "runs=old,new");
    assert_eq!(m.rows.iter().map(|r| r.goal).collect::<Vec<_>>(), [Some(Goal::Minimize); 2]);
    assert_eq!((m.scorecards[1].wins, m.scorecards[1].losses), (0, 2));
    let v = tool(dir.path(), json!({ "runs": ["old", "new"] }));
    let sum = &v["compared"][0]["summary"];
    assert_eq!((&sum["wins"], &sum["losses"], &sum["unscored"]), (&json!(0), &json!(2), &json!(0)), "{v}");
}

#[test]
fn held_out_status_survives_reordering() {
    let dir = store();
    let ask = |runs: &[&str]| tool(dir.path(), json!({ "runs": runs }));
    let ab = ask(&["unknown", "one", "two"]);
    let ba = ask(&["unknown", "two", "one"]);
    assert_eq!(ab["compared"][0]["summary"], ba["compared"][1]["summary"]);
    assert_eq!(ab["compared"][1]["summary"], ba["compared"][0]["summary"]);
    let of = |v: &Value| {
        let s = &v["compared"][0]["summary"];
        (s["heldout"].as_str().unwrap().to_owned(), s["hash_drifts"].as_i64(), s["unverified"].as_i64())
    };
    assert_eq!(of(&ab), ("unverified".into(), Some(0), Some(1)));
    assert_eq!(of(&ask(&["one", "two"])), ("failed".into(), Some(1), Some(0)));
    assert_eq!(of(&ask(&["one", "again"])), ("ok".into(), Some(0), Some(0)));
    // Without a score there is nothing that a digest could vouch for.
    assert_eq!(of(&ask(&["one", "absent"])), ("missing".into(), Some(0), Some(1)));
    // A fork's score from before the fork is its parent's, and so is the harness behind it.
    assert_eq!(of(&ask(&["one", "child@1000"])), ("ok".into(), Some(0), Some(0)));
    assert_eq!(of(&ask(&["two", "child@1000"])), ("unverified".into(), Some(0), Some(1)));
}

#[test]
fn a_pinned_link_shows_that_snapshot_everywhere() {
    let dir = store();
    // History went from 60 to 80 once it was restarted, past the baseline's 70.
    let wins = |m: &EvalMatrix| (m.rows[0].cells[1].value, m.scorecards[1].wins, m.scorecards[1].losses);
    let (_, _, live) = screen(dir.path(), "runs=base,history");
    assert_eq!((wins(&live), live.columns[1].step), ((Some(80.), 1, 0), Some(1200)));
    for (query, heads) in [
        ("runs=base,history&snap=2", [2, 2]),
        ("runs=base,steady&snap=2", [2, 2]),
        ("runs=edge@2000,history&snaps=,2", [4, 2]),
    ] {
        let (mut session, scene, m) = screen(dir.path(), query);
        let runs = session.eval_runs(&scene).unwrap();
        assert_eq!(runs.iter().map(|r| r.snapshot).collect::<Vec<_>>(), heads, "{query}");
        assert_eq!((wins(&m), m.columns[1].step), ((Some(60.), 0, 1), Some(1000)), "{query}");
        assert!(m.columns[1].tag.ends_with("@1k"), "{}", m.columns[1].tag);
        // The drawer's axis and curve end there, too.
        assert_eq!(trk_viz_scene::scene::last_step(&runs[1]), 1000, "{query}");
        let curve = session.eval_focus_strip(&scene, 1, ACC).unwrap();
        assert_eq!(curve.rows.iter().map(|r| r.median).collect::<Vec<_>>(), [60.], "{query}");
        let call = m.mcp_command(scene.project.as_deref(), session.eval_snapshots(&scene).as_deref());
        drop(session);

        let link = scene.link().write();
        let (session, _, again) = screen(dir.path(), link.strip_prefix("screen=evals&project=lab&").unwrap());
        assert_eq!(again, m, "{link}");
        drop(session);
        let v = tool(dir.path(), arguments(&call));
        assert_eq!((&v["snapshots"], &v["compared"][0]["step"]), (&json!(heads), &json!(1000)), "{call} -> {v}");
        assert_eq!(v["top_regressions"][0][2], 60, "{call} -> {v}");
    }

    // A checkpoint that the snapshot does not reach yet is refused, and so is a snapshot of the future.
    let mut session = Session::new(Client::open(dir.path(), || ()).unwrap());
    let mut scene = Scene::open(Link::parse("screen=evals&project=lab&runs=base,history@1200&snap=2"));
    settle(&mut session, &mut scene);
    let errors = session.evals_errors(&scene);
    assert!(errors.len() == 1 && errors[0].contains("past the end of 'history' (last step 1000)"), "{errors:?}");
    let mut scene = Scene::open(Link::parse("screen=evals&project=lab&runs=base,history&snap=3"));
    let start = Instant::now();
    while session.problem(0.0).is_none() {
        assert!(start.elapsed() < Duration::from_secs(20) && session.eval_matrix(&scene).is_none());
        session.update(&mut scene, start.elapsed().as_secs_f64());
        std::thread::sleep(Duration::from_millis(2));
    }
    let message = session.problem(0.0).unwrap().failure.message;
    assert!(message.contains("the run is at snapshot 2, not 3"), "{message}");
}

#[test]
fn a_copied_call_repeats_the_verdict() {
    let dir = store();
    // The heads differ, and another run's was on screen before.
    let mut session = Session::new(Client::open(dir.path(), || ()).unwrap());
    let mut scene = Scene::open(Link::parse("screen=run&project=lab&run=edge"));
    settle(&mut session, &mut scene);
    scene.go(Screen::Evals);
    let mut calls = vec![];
    for runs in [
        "base,history",
        "history,base",
        "base,edge@3000,ranks,tie",
        "base,summary,broke@999",
        "old,new",
        "one,two,absent",
    ] {
        scene.evals = Scene::open(Link::parse(&format!("screen=evals&project=lab&runs={runs}"))).evals;
        settle(&mut session, &mut scene);
        let m = session.eval_matrix(&scene).unwrap();
        let heads: Vec<i64> = session.eval_runs(&scene).unwrap().iter().map(|r| r.snapshot).collect();
        calls.push((m.mcp_command(scene.project.as_deref(), session.eval_snapshots(&scene).as_deref()), m, heads));
    }
    drop(session);
    for (call, m, heads) in calls {
        let v = tool(dir.path(), arguments(&call));
        assert_eq!(v["snapshots"], json!(heads), "{call}");
        for (i, sc) in m.scorecards.iter().enumerate().skip(1) {
            let got = &v["compared"][i - 1];
            let sum = &got["summary"];
            let theirs = ["wins", "ties", "losses", "missing"].map(|k| sum[k].as_u64().unwrap() as usize);
            assert_eq!(theirs, [sc.wins, sc.ties, sc.losses, sc.missing], "{call} -> {v}");
            assert_eq!(got["step"].as_i64(), m.columns[i].step, "{call} -> {v}");
        }
    }
}
