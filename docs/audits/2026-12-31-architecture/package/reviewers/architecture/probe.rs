use std::{path::Path, sync::mpsc, time::Duration};
use trk_core::{
    RunId, RunRecordV4, RunState, SummaryValues,
    api::{RunsTableQuery, SqlRequest},
};
use trk_store::{IdKind, Mode, StoreConfig, catalog::Op, summary::SummaryCache};
use trk_viz_data::{Answer, Ask, Client, Filter, RunsTable, Sort, runs::COLUMNS};
use trk_viz_scene::fleet;

fn small_project() -> SummaryCache {
    let mut c = SummaryCache::default();
    for (id, state, score) in [(1, RunState::Running, 1.5), (2, RunState::Finished, 2.5)] {
        c.upsert(&RunRecordV4 {
            id: RunId(id),
            state,
            name: format!("run-{id}"),
            summary: [("eval/bpb".into(), SummaryValues { lst: Some(score), ..Default::default() })].into(),
            ..Default::default()
        });
    }
    c
}

fn run_table(c: &SummaryCache, filter: &str, sort: &str, cols: &[&str]) -> RunsTable {
    let q = RunsTableQuery {
        filter: filter.into(),
        sort: Some(sort.into()),
        cols: Some(cols.join(",")),
        ..Default::default()
    };
    let p = c.query(&q).unwrap();
    RunsTable::decode(&p.batch, p.total).unwrap()
}

fn showing(t: &RunsTable, filter: &str, sort: &str) -> Vec<i64> {
    let order = t.order(&Sort::parse(sort)).unwrap();
    t.filter(&Filter::parse(filter).unwrap(), &order, 0).unwrap().into_iter().map(|r| t.id[r as usize]).collect()
}

#[test]
fn same_filter_finds_latest_bpb_without_a_checkpoint() {
    let c = small_project();
    let filter = "bpb<2";
    let by_id = "run_id:asc";
    let t = run_table(&c, "", by_id, &COLUMNS);
    let more = Filter::parse(filter).unwrap().missing(&t);
    let mut cols = COLUMNS.to_vec();
    cols.extend(more.iter().map(String::as_str));
    let ui = showing(&run_table(&c, "", by_id, &cols), filter, by_id);
    let server = run_table(&c, filter, by_id, &COLUMNS).id;
    let explicit = showing(&run_table(&c, "", by_id, &["bpb"]), filter, by_id);
    eprintln!("store={server:?}, UI={ui:?}, additional columns={more:?}, explicit bpb={explicit:?}");
    assert_eq!(server, [1]);
    assert_eq!(ui, server);
}

#[test]
fn state_order_agrees_with_server() {
    let c = small_project();
    let sort = "state:asc";
    let p = c.query(&RunsTableQuery { sort: Some(sort.into()), ..Default::default() }).unwrap();
    let server: Vec<i64> = trk_core::table::json(&p.batch).iter().map(|r| r["run_id"].as_i64().unwrap()).collect();
    let ui = showing(&run_table(&c, "", "run_id:asc", &COLUMNS), "", sort);
    eprintln!("state:asc store={server:?}, UI={ui:?}");
    assert_eq!(ui, server);
}

fn fleet_counts(client: Client<()>, wake: mpsc::Receiver<()>) -> (usize, usize, usize) {
    client.ask((), Ask::Runs { project: "p".into(), more: vec![] });
    wake.recv_timeout(Duration::from_secs(60)).unwrap();
    let Answer::Runs(t) = client.replies().next().unwrap().answer.unwrap() else { panic!() };
    let rows = t.filter(&Filter::parse("state:run,stale").unwrap(), &t.order(&Sort::default()).unwrap(), 0).unwrap();
    (t.total, t.len(), fleet::summarize(&t, &rows, 0).active)
}

#[test]
fn complete_project_reaches_both_clients_and_sql() {
    const N: usize = 200_001;
    let tmp = tempfile::tempdir_in(Path::new(file!()).parent().unwrap()).unwrap();
    let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap();
    let cfg = StoreConfig { background: false, ..StoreConfig::new(Mode::File, tmp.path()) };
    let options = trk_server::Options { listen: "127.0.0.1:0".parse().unwrap(), ..Default::default() };
    let server = rt.block_on(trk_server::start(cfg, options)).unwrap();
    let sql_rows = rt.block_on(async {
        let runs = &server.store.runs;
        let p = runs.ensure_project("o", "p").await.unwrap().id;
        let first = runs.reserve(IdKind::Run, N as i32).await.unwrap();
        for lo in (0..N).step_by(8_000) {
            let ops = (lo..(lo + 8_000).min(N))
                .map(|i| {
                    Op::Run(Box::new(RunRecordV4 {
                        project: p,
                        id: RunId(first + i as i64),
                        name: format!("run-{i}"),
                        version: 1,
                        state: if i == N - 1 { RunState::Running } else { RunState::Finished },
                        ..Default::default()
                    }))
                })
                .collect();
            runs.import(ops).await.unwrap();
        }
        let q = RunsTableQuery { sort: Some("run_id:asc".into()), limit: Some(200_000), ..Default::default() };
        let first = runs.query_runs_columns(p, &q).await.unwrap();
        let next =
            runs.query_runs_columns(p, &RunsTableQuery { cursor: first.next_cursor.clone(), ..q }).await.unwrap();
        assert_eq!((first.total, first.batch.num_rows(), next.batch.num_rows()), (N, N - 1, 1));
        assert_eq!(trk_core::table::json(&next.batch)[0]["state"], "running");
        eprintln!("store total={}, cursor={:?}, second page has the only running job", first.total, first.next_cursor);
        let sql = trk_sql::Sql::new(server.store.clone());
        let q = SqlRequest { sql: "SELECT count(*) AS n FROM runs".into(), ..Default::default() };
        let a = sql.query(&q).await.unwrap();
        eprintln!("SQL output truncated={}", a.truncated);
        trk_core::table::json(&a.batch)[0]["n"].as_u64().unwrap() as usize
    });
    let (wake, rx) = mpsc::channel();
    let client = Client::http(&format!("http://{}", server.addr), None, move || wake.send(()).unwrap());
    let http = fleet_counts(client, rx);
    rt.block_on(server.stop()).unwrap();
    let (wake, rx) = mpsc::channel();
    let local = fleet_counts(Client::open(tmp.path(), move || wake.send(()).unwrap()).unwrap(), rx);
    eprintln!("(total, loaded, active) HTTP={http:?}, directory={local:?}, SQL count={sql_rows}");
    assert_eq!((http, local, sql_rows), ((N, N, 1), (N, N, 1), N));
}

async fn log_metric(s: &trk_store::Store, p: trk_core::ProjectId, name: &str, metric: &str, points: &[(i64, f64)]) {
    use trk_core::{AttemptSpec, WriterSpec, api::CreateRun};
    let run = s.create_run(p, CreateRun { name: name.into(), ..Default::default() }).await.unwrap();
    let rid = RunId(run.run_id);
    let a = s.create_attempt(rid, AttemptSpec::default()).await.unwrap();
    let w = s.runs.register_writer(rid, &WriterSpec { label: "trainer".into(), ..Default::default() }).await.unwrap();
    let points: Vec<_> = points.iter().map(|&(k, v)| serde_json::json!({"metric":metric,"step":k,"value":v})).collect();
    let sample = serde_json::json!({"attempt":a.attempt_id,"writer":w.id.0,"seq":1,"points":points});
    s.append_json(p, rid, serde_json::from_value(sample).unwrap()).await.unwrap();
    s.seal(rid).await.unwrap();
}

#[test]
fn a_logged_score_survives_the_filter_after_sealing() {
    use trk_viz_scene::{Link, Scene, Session};
    let tmp = tempfile::tempdir_in(Path::new(file!()).parent().unwrap()).unwrap();
    let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap();
    let expected = rt.block_on(async {
        let cfg = StoreConfig { background: false, ..StoreConfig::new(Mode::File, tmp.path()) };
        let s = trk_store::Store::open(cfg).await.unwrap();
        let p = s.runs.ensure_project("o", "p").await.unwrap().id;
        log_metric(&s, p, "r", "eval/bpb", &[(20, 1.5)]).await;
        let q = RunsTableQuery { filter: "bpb<2".into(), cols: Some("bpb,bpb_ckpt".into()), ..Default::default() };
        let page = s.runs.query_runs_columns(p, &q).await.unwrap();
        let row = &trk_core::table::json(&page.batch)[0];
        eprintln!(
            "logged score after seal, bpb={}, bpb_ckpt={}, matches={}",
            row["bpb"], row["bpb_ckpt"], page.matched
        );
        assert_eq!(row["bpb"], 1.5);
        assert!(row["bpb_ckpt"].is_null());
        s.close().await.unwrap();
        page.matched
    });
    let mut ui = Session::new(Client::open(tmp.path(), || ()).unwrap());
    let mut scene = Scene::open(Link::parse("screen=runs&project=p&q=bpb%3C2"));
    assert_eq!(scene.filter, "bpb<2");
    let start = std::time::Instant::now();
    loop {
        let now = start.elapsed().as_secs_f64();
        let wake = ui.update(&mut scene, now);
        assert_eq!(ui.problem(now), None);
        if ui.runs().is_some() && !ui.is_loading() && wake > 0.1 {
            break;
        }
        assert!(now < 8.0);
        std::thread::sleep(Duration::from_millis(2));
    }
    let actual = showing(ui.runs().unwrap(), &scene.filter, "run_id:asc");
    eprintln!("session matches={}", actual.len());
    assert_eq!(actual.len(), expected);
}

#[test]
fn offset_cursor_control_for_a_concurrent_delete_and_insert() {
    let mut c = small_project();
    let q = RunsTableQuery { sort: Some("run_id:asc".into()), limit: Some(1), ..Default::default() };
    let first = c.query(&q).unwrap();
    c.remove(RunId(1));
    c.upsert(&RunRecordV4 { id: RunId(3), name: "run-3".into(), ..Default::default() });
    let second = c.query(&RunsTableQuery { cursor: first.next_cursor, ..q }).unwrap();
    let second_id = trk_core::table::json(&second.batch)[0]["run_id"].as_i64().unwrap();
    eprintln!("same total {} then {}, next id={second_id}, existing id=2", first.total, second.total);
    assert_eq!((first.total, second.total), (2, 2));
}

#[test]
fn analytic_strip_control() {
    use trk_viz_data::{Bands, series::Band};
    use trk_viz_scene::{compare::Delta, panels::Strip};
    let n = 2048;
    let band = Band {
        metric: 1,
        bucket: (0..n as i64).collect(),
        min: vec![1.; n],
        max: vec![1.; n],
        median: vec![1.; n],
        count: vec![1; n],
        nan_count: vec![0; n],
        max_step: (0..n as i64).collect(),
        max_writer: vec![1; n],
        ..Default::default()
    };
    let strip = Strip::build(&Bands { width: 1, series: vec![band] }, 1, &[], |_| None);
    let packed = std::mem::size_of_val(strip.gpu.as_slice());
    eprintln!("packed bytes on CPU for one {n}-bucket analytic strip={packed}");
    let mut cpu = strip.clone();
    cpu.gpu.clear();
    let delta = Delta::new(&strip, &cpu, 1.0);
    assert_eq!(delta.points.len(), n);
    assert!(delta.points.iter().all(|&(_, v)| v == 0.0));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mcp_compare_reports_the_inputs_to_its_delta() {
    use serde_json::{Value, json};
    use std::{
        io::Write,
        process::{Command, Stdio},
    };
    let tmp = tempfile::tempdir_in(Path::new(file!()).parent().unwrap()).unwrap();
    let cfg = StoreConfig { background: false, ..StoreConfig::new(Mode::File, tmp.path()) };
    let s = trk_store::Store::open(cfg).await.unwrap();
    let p = s.runs.ensure_project("o", "p").await.unwrap().id;
    log_metric(&s, p, "a", "train/loss", &[(0, 2.0), (1, 2.0)]).await;
    log_metric(&s, p, "dense", "train/loss", &[(0, 1.0), (1, 3.0), (2, 5.0)]).await;
    log_metric(&s, p, "sparse", "train/loss", &[(0, 1.0), (2, 5.0)]).await;
    s.close().await.unwrap();
    drop(s);
    for b in ["dense", "sparse"] {
        let mut c = Command::new(env!("CARGO_BIN_EXE_trk"));
        for name in std::env::vars_os().map(|(name, _)| name).filter(|k| k.to_string_lossy().starts_with("TRK_")) {
            c.env_remove(name);
        }
        let mut child = c
            .arg("mcp")
            .env("TRK_MODE", "file")
            .env("TRK_DATA", tmp.path())
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let req = json!({"jsonrpc":"2.0","id":1,"method":"tools/call",
           "params":{"name":"compare_runs","arguments":{"run_a":"a","run_b":b,"align":"step"}}});
        writeln!(child.stdin.take().unwrap(), "{req}").unwrap();
        let output = child.wait_with_output().unwrap();
        assert!(output.status.success());
        let msg: Value = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(msg["result"]["isError"], false, "{msg}");
        let reply: Value = serde_json::from_str(msg["result"]["content"][0]["text"].as_str().unwrap()).unwrap();
        let row = &reply["rows"][0];
        eprintln!("B={b}, columns={}, row={row}", reply["columns"]);
        assert_eq!(row[0], "train/loss");
        assert_eq!(row[1], 1);
        assert_eq!(row[4].as_f64().unwrap(), row[3].as_f64().unwrap() - row[2].as_f64().unwrap());
    }
}
