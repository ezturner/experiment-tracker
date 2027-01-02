//! SQL over a seeded store: what the tables hold, and what a hostile query runs into.

use arrow_array::RecordBatch;
use std::{
    sync::Arc,
    time::{Duration, Instant},
};
use trk_core::{
    AttemptSpec, Counts, Error, FixedCountsBatch, FixedCountsSeries, MetricSpec, ProjectId, RunId, ScalarColumns,
    SchemaOrPlacementSpec, WriterSpec,
    api::{CreateRun, Health, SqlRequest},
    frame::Key,
    rollout::{Rollout, RolloutUpload},
    table::{Cell, cell, is_plain, json},
};
use trk_sql::{Limits, PRESETS, Sql};
use trk_store::{Mode, Store, StoreConfig, seed};

const RUNS: usize = 120;

async fn seeded(dir: &std::path::Path) -> Arc<Store> {
    let store = Store::open(StoreConfig { background: false, ..StoreConfig::new(Mode::File, dir) }).await.unwrap();
    seed::marin(&store, seed::SeedConfig { runs: RUNS, steps: 32_768 }).await.unwrap();
    store
}

/// With a deadline that no query here comes near, however busy the machine is.
fn patient(store: Arc<Store>) -> Sql {
    Sql::with_limits(store, Limits { time: Duration::from_secs(120), ..Limits::default() })
}

fn ask(sql: &str) -> SqlRequest {
    SqlRequest { sql: sql.into(), run: Some(seed::HERO.into()), ..SqlRequest::default() }
}

async fn table(sql: &Sql, q: &str) -> RecordBatch {
    let b = sql.query(&ask(q)).await.unwrap_or_else(|e| panic!("{q}: {e}")).batch;
    assert!(b.schema().fields().iter().all(|f| is_plain(f.data_type())), "{q}: {:?}", b.schema());
    b
}
fn number(b: &RecordBatch, name: &str, row: usize) -> f64 {
    cell(b.column_by_name(name).unwrap_or_else(|| panic!("no {name} in {:?}", b.schema())), row).number().unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn the_tables_say_what_the_ui_says() {
    let dir = tempfile::tempdir().unwrap();
    let store = seeded(dir.path()).await;
    let sql = patient(store.clone());
    let hero = store.run(seed::PROJECT, seed::HERO).await.unwrap();
    let health: Health = store.health(hero.id, None).await.unwrap();

    let b = table(&sql, "SELECT count(*) n, count(DISTINCT name) d, sum(nans) nans FROM runs").await;
    assert_eq!((number(&b, "n", 0), number(&b, "d", 0)), ((RUNS + 6) as f64, (RUNS + 6) as f64));
    let b = table(&sql, "SELECT * FROM runs WHERE name = 'marin-535b-fork-lr2e4'").await;
    let row = &json(&b)[0];
    assert_eq!((&row["forked_from"], &row["state"]), (&seed::HERO.into(), &"running".into()));
    assert_eq!((&row["run_id"], &row["eval_bpb"], &row["run_group"]), (&row["name"], &row["bpb"], &row["group"]));
    assert_eq!((row["lr"].as_f64(), row["spikes"].as_i64(), row["nans"].as_i64()), (Some(2e-4), Some(3), Some(14)));

    // NaN is a value, and so not the same as a missing one.
    let b = table(&sql, "SELECT kind, value, is_nan FROM anomalies ORDER BY kind, step").await;
    assert_eq!(b.num_rows(), health.nans.count + health.spikes.count);
    assert!(cell(b.column(1), 0).is_nan() && cell(b.column(0), 0) == Cell::Text("nan"));
    let b = table(&sql, "SELECT attempt, count(*) n FROM anomalies WHERE is_nan GROUP BY 1 ORDER BY 1").await;
    let attempts: Vec<i32> = (0..b.num_rows()).map(|i| number(&b, "attempt", i) as i32).collect();
    assert_eq!(attempts, health.nans.attempts);

    let b = table(&sql, "SELECT count(*) n, sum(tokens) t, sum(CAST(is_dead AS INT)) dead FROM routing").await;
    assert_eq!((number(&b, "n", 0), number(&b, "dead", 0)), (48.0 * 384.0, 4.0));
    let b = table(&sql, "SELECT avg(ratio_to_layer_mean) r, sum(share_pct) s FROM routing WHERE layer = 19").await;
    assert!((number(&b, "r", 0) - 1.0).abs() < 1e-9 && (number(&b, "s", 0) - 100.0).abs() < 1e-9);

    let b = table(&sql, "SELECT kind, count(*) n, max(last_step) last FROM metrics GROUP BY kind ORDER BY kind").await;
    assert_eq!(
        (number(&b, "n", 0), number(&b, "n", 1), number(&b, "last", 1)),
        (48.0, (3806 + seed::EVAL_BENCHMARKS.len()) as f64, 32_768.0)
    );

    // Every logged episode of the RL run; the other runs have none.
    let rl = |q: &str| SqlRequest { run: Some(seed::POLICY.into()), ..ask(q) };
    let q = "SELECT step, status, count(*) n, avg(kl_mean) kl FROM rollouts GROUP BY 1, 2 ORDER BY 1, 2";
    let b = sql.query(&rl(q)).await.unwrap().batch;
    let counts: Vec<f64> = (0..b.num_rows()).map(|i| number(&b, "n", i)).collect();
    assert_eq!(counts, [108.0, 391.0, 13.0, 178.0, 287.0, 47.0, 241.0, 184.0, 87.0]);
    let q = "SELECT verifier, count(DISTINCT prompt_hash) p FROM rollouts WHERE step = 12400 AND status <> 'pass' \
             GROUP BY 1 ORDER BY count(*) DESC";
    assert!(sql.query(&rl(q)).await.unwrap().batch.num_rows() >= 5);
    let b = sql.query(&rl("SELECT * FROM rollouts LIMIT 1")).await.unwrap().batch;
    let names: Vec<String> = b.schema().fields().iter().map(|f| f.name().clone()).collect();
    assert_eq!(names.join(" "), "step episode_id prompt_hash env_id reward kl_mean tokens status verifier");
    assert_eq!(number(&table(&sql, "SELECT count(*) n FROM rollouts").await, "n", 0), 0.0);

    // The older snapshot of a run that has grown since stays readable.
    let pinned = SqlRequest { snapshot: Some(hero.version.min(1)), ..ask("SELECT count(*) n FROM metrics") };
    assert_eq!(sql.query(&pinned).await.unwrap().snapshot, Some(1));
    let late = SqlRequest { snapshot: Some(1 << 40), ..ask("SELECT * FROM metrics") };
    assert_eq!(sql.query(&late).await.unwrap_err().http_status(), 400);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_writer_goes_by_its_newest_label() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = StoreConfig { background: false, ..StoreConfig::new(Mode::File, dir.path()) };
    let store = Store::open(cfg).await.unwrap();
    let project = store.runs.ensure_project("local", "lab").await.unwrap().id;
    let new = CreateRun { name: "r".into(), ..CreateRun::default() };
    let run = RunId(store.create_run(project, new).await.unwrap().run_id);
    let attempt = store.create_attempt(run, AttemptSpec::default()).await.unwrap().attempt_id;
    let register = async |label: &str| {
        let spec = WriterSpec { label: label.into(), rank: Some(0), ..WriterSpec::default() };
        store.runs.register_writer(run, &spec).await.unwrap().id.0
    };
    let writer = register("old machine").await;
    let batch = serde_json::json!({ "attempt": attempt, "writer": writer, "seq": 1,
        "points": [{ "metric": "loss", "step": 0, "value": null }] });
    let receipt = store.append_json(project, run, serde_json::from_value(batch).unwrap()).await.unwrap();
    let sql = patient(store.clone());
    let label = async || {
        let q = "SELECT writer FROM anomalies";
        let q = SqlRequest { run: Some("r".into()), snapshot: Some(receipt.snapshot), ..ask(q) };
        json(&sql.query(&q).await.unwrap().batch)[0]["writer"].clone()
    };
    assert_eq!(label().await, "old machine");
    // Registering a rank again keeps its id and makes no new snapshot.
    assert_eq!(register("new machine").await, writer);
    assert_eq!(label().await, "new machine");
}

#[tokio::test(flavor = "multi_thread")]
async fn presets_run_as_they_are() {
    let dir = tempfile::tempdir().unwrap();
    let sql = patient(seeded(dir.path()).await);
    let [top, layers, anomalies] = PRESETS;
    let b = table(&sql, top.sql).await;
    assert_eq!(b.num_rows(), 50);
    let bpb: Vec<f64> = (0..50).map(|i| number(&b, "eval_bpb", i)).collect();
    assert!(bpb.is_sorted(), "{bpb:?}");
    let b = table(&sql, layers.sql).await;
    assert_eq!(b.num_rows(), 48);
    assert_eq!(number(&b, "layer", 0), 19.0, "the planted hot expert");
    assert!((number(&b, "max_over_mean", 0) - 4.8).abs() < 0.2);
    let b = table(&sql, anomalies.sql).await;
    let nans: f64 = (0..b.num_rows()).map(|i| number(&b, "nans", i)).sum();
    assert_eq!(nans, 14.0);
    let peak = b.column_by_name("peak_spike").unwrap();
    let peaks = (0..b.num_rows()).map(|i| cell(peak, i));
    assert!(peaks.clone().any(|c| c == Cell::Null), "a rank with NaNs only has no peak");
    assert!(!peaks.clone().any(Cell::is_nan));
    // For a run without counts or anomalies the answers are empty, with their columns.
    let plain = SqlRequest { run: Some("lr-sweep-00000".into()), ..ask(layers.sql) };
    let b = sql.query(&plain).await.unwrap().batch;
    assert!(b.num_rows() == 0 && b.num_columns() > 2);
}

#[tokio::test(flavor = "multi_thread")]
async fn nothing_can_be_written_or_read_from_outside() {
    let dir = tempfile::tempdir().unwrap();
    let store = seeded(dir.path()).await;
    let sql = patient(store.clone());
    let out = dir.path().join("out.csv");
    for q in [
        "DROP TABLE runs".to_owned(),
        "INSERT INTO runs SELECT * FROM runs".into(),
        "UPDATE runs SET loss = 0".into(),
        "DELETE FROM runs".into(),
        "CREATE TABLE t AS SELECT 1".into(),
        format!("COPY runs TO '{}'", out.display()),
        format!("COPY (SELECT 1) TO '{}' STORED AS CSV", out.display()),
        format!("CREATE EXTERNAL TABLE t STORED AS CSV LOCATION '{}'", dir.path().join("store.json").display()),
        format!("SELECT * FROM '{}'", dir.path().join("store.json").display()),
        "SELECT * FROM 'https://example.com/x.parquet'".into(),
        "SELECT 1; DROP TABLE runs".into(),
        "SET datafusion.execution.target_partitions = 64".into(),
    ] {
        let e = sql.query(&ask(&q)).await.unwrap_err();
        assert!(matches!(e, Error::Forbidden(_)), "{q}: {e}");
    }
    assert!(!out.exists());
    for (q, says) in [
        ("SELECT * FROM secrets", "there are runs, anomalies, routing, metrics, rollouts"),
        ("SELECT * FROM information_schema.tables", "not found"),
        ("SELECT nope FROM runs", "nope"),
        ("SELECT name, group FROM runs", "double quotes"),
        ("SELECT * FROM runs WHERE", "end of input"),
        ("SELECT repeat('x', 2000000000)", "repeat"),
        ("SELECT replace('x', 'x', 'xx')", "replace"),
        ("SELECT regexp_replace('x', 'x', 'xx')", "regexp_replace"),
        ("SELECT array_repeat('x', 1000000)", "array_repeat"),
        ("SELECT 1/0", "zero"),
    ] {
        let e = sql.query(&ask(q)).await.unwrap_err();
        assert_eq!(e.http_status(), 400, "{q}: {e}");
        assert!(e.to_string().to_lowercase().contains(says) && !e.to_string().contains('\n'), "{q}: {e}");
    }
    let e = sql.query(&SqlRequest { run: None, ..ask("SELECT * FROM anomalies") }).await.unwrap_err();
    assert!(e.to_string().contains("name it"), "{e}");
    let e = sql.query(&SqlRequest { run: Some("nope".into()), ..ask("SELECT 1") }).await.unwrap_err();
    assert_eq!(e.http_status(), 404);
    // And everything is as it was.
    assert_eq!(number(&table(&sql, "SELECT count(*) n FROM runs").await, "n", 0), (RUNS + 6) as f64);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_runaway_query_ends() {
    let dir = tempfile::tempdir().unwrap();
    let store = seeded(dir.path()).await;
    let limits = Limits { time: Duration::from_millis(700), memory: 8 << 20, slots: 2, ..Limits::default() };
    let sql = Arc::new(Sql::with_limits(store, limits));

    // Loading a table counts as well. It goes on without the query, so another try finds the table.
    let mut tries = 0;
    while sql.query(&ask("SELECT count(*) FROM routing")).await.is_err() {
        tries += 1;
        assert!(tries < 50);
    }
    // More rows than the cap: the first 10,000 of 18,432, and a note that there were more.
    let a = sql.query(&ask("SELECT * FROM routing")).await.unwrap();
    assert_eq!((a.batch.num_rows(), a.truncated), (10_000, true));
    let a = sql.query(&ask("SELECT * FROM routing LIMIT 10000")).await.unwrap();
    assert_eq!((a.batch.num_rows(), a.truncated), (10_000, false));

    for q in [
        // Counts without end, with and without output on the way.
        "WITH RECURSIVE t(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM t) SELECT count(*) FROM t",
        "WITH RECURSIVE t(n) AS (SELECT 1 UNION ALL SELECT n FROM t) SELECT n FROM t WHERE n > 1",
        "SELECT count(*) FROM routing a, routing b, routing c WHERE a.tokens + b.tokens > c.tokens",
        // Never finds a row to hand over.
        "SELECT count(*) FROM routing a, routing b, routing c WHERE a.tokens + b.tokens + c.tokens < 0",
        "SELECT a.tokens FROM routing a JOIN routing b ON a.layer < b.layer ORDER BY a.tokens * b.tokens",
    ] {
        let start = Instant::now();
        let e = sql.query(&ask(q)).await.unwrap_err();
        assert!(matches!(e, Error::TooLarge(_)), "{q}: {e}");
        assert!(start.elapsed() < Duration::from_secs(5), "{q}: ended after {:?}", start.elapsed());
    }
    // The longest chain the guard lets through overflows no stack.
    let long = format!("SELECT {} AS n", vec!["1"; 500].join("+"));
    let a = sql.query(&ask(&long)).await;
    assert!(a.as_ref().is_err_and(|e| e.http_status() == 413) || number(&a.unwrap().batch, "n", 0) == 500.0);
    // Both slots are free again.
    let all = (0..6).map(|_| {
        let sql = sql.clone();
        tokio::spawn(async move { sql.query(&ask("SELECT count(*) FROM routing")).await.map(|a| a.batch.num_rows()) })
    });
    for one in all.collect::<Vec<_>>() {
        assert_eq!(one.await.unwrap().unwrap(), 1);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn sql_engine_trait_dispatches_to_datafusion() {
    let dir = tempfile::tempdir().unwrap();
    let store = seeded(dir.path()).await;
    let engine = trk_sql::open(store, trk_sql::SqlConfig::default()).unwrap();
    assert_eq!(engine.name(), "datafusion");
    assert!(engine.capabilities().exact_pinned_snapshot);
    let ans = engine.query(&ask("SELECT count(*) AS n FROM runs")).await.unwrap();
    assert_eq!(number(&ans.batch, "n", 0), (RUNS + 6) as f64);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn queries_at_once_answer_for_their_own_run() {
    let dir = tempfile::tempdir().unwrap();
    let sql = Arc::new(patient(seeded(dir.path()).await));
    let of = |run: &str| SqlRequest {
        run: Some(run.into()),
        ..ask("SELECT count(*) n, min(name) a, max(name) z, sum(samples) s FROM metrics")
    };
    let runs = [of(seed::HERO), of("lr-sweep-00000")];
    let mut alone = vec![];
    for q in &runs {
        let a = sql.query(q).await.unwrap();
        alone.push((a.snapshot, json(&a.batch)));
    }
    assert_ne!(alone[0].1, alone[1].1);
    for _ in 0..64 {
        let start = Arc::new(tokio::sync::Barrier::new(4));
        let all = [0, 1, 0, 1].map(|i| {
            let (sql, q, start) = (sql.clone(), runs[i].clone(), start.clone());
            tokio::spawn(async move {
                start.wait().await;
                let a = sql.query(&q).await.unwrap();
                (i, (a.snapshot, json(&a.batch)))
            })
        });
        for one in all {
            let (i, got) = one.await.unwrap();
            assert_eq!(got, alone[i]);
        }
    }
}

/// A store with the run `alpha`, an attempt and a writer.
struct Lab {
    store: Arc<Store>,
    project: ProjectId,
    run: RunId,
    key: Key,
}

impl Lab {
    async fn new(dir: &std::path::Path) -> Self {
        let store = Store::open(StoreConfig { background: false, ..StoreConfig::new(Mode::File, dir) }).await.unwrap();
        let project = store.runs.ensure_project("local", "lab").await.unwrap().id;
        let new = CreateRun { name: "alpha".into(), ..CreateRun::default() };
        let run = RunId(store.create_run(project, new).await.unwrap().run_id);
        let attempt = store.create_attempt(run, AttemptSpec::default()).await.unwrap().attempt_id;
        let spec = WriterSpec { label: "r0".into(), ..WriterSpec::default() };
        let writer = store.runs.register_writer(run, &spec).await.unwrap().id.0;
        Self { store, project, run, key: Key { attempt, writer, seq: 0 } }
    }
    async fn log(&mut self, scalars: ScalarColumns, counts: Vec<FixedCountsSeries>) {
        self.key.seq += 1;
        let counts = FixedCountsBatch { series: counts };
        self.store.append_columns(self.project, self.run, self.key, scalars, counts).await.unwrap();
    }
    async fn metrics(&self, specs: &[MetricSpec]) -> Vec<i32> {
        self.store.runs.intern_metrics(self.project, specs).await.unwrap().iter().map(|m| m.id.0).collect()
    }
    async fn ask(&self, q: &str) -> trk_core::Result<Vec<serde_json::Value>> {
        let q = SqlRequest { sql: q.into(), run: Some("alpha".into()), ..SqlRequest::default() };
        Ok(json(&patient(self.store.clone()).query(&q).await?.batch))
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn every_anomaly_is_in_the_table_or_the_table_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let mut lab = Lab::new(dir.path()).await;
    let ids = lab.metrics(&["a", "z"].map(MetricSpec::scalar)).await;
    let (batch, mut step) = (50_000, 0);
    let mut nans = async |lab: &mut Lab, batches: i64| {
        for _ in 0..batches {
            let mut c = ScalarColumns::default();
            for s in step..step + batch {
                c.push(ids[0], Some(s), None, None, f64::NAN);
                if s < 2048 {
                    c.push(ids[1], Some(s), None, None, if s == 1000 { 50.0 } else { 1.0 });
                }
            }
            step += batch;
            lab.log(c, vec![]).await;
        }
    };
    nans(&mut lab, 3).await;
    let kinds = "SELECT kind, metric, count(*) AS n FROM anomalies GROUP BY 1, 2 ORDER BY 1";
    let want = [
        serde_json::json!({ "kind": "nan", "metric": "a", "n": 150_000 }),
        serde_json::json!({ "kind": "spike", "metric": "z", "n": 1 }),
    ];
    assert_eq!(lab.ask(kinds).await.unwrap(), want);
    nans(&mut lab, 8).await;
    let e = lab.ask(kinds).await.unwrap_err();
    assert!(matches!(&e, Error::TooLarge(m) if m.contains("more than 500000 spikes and NaNs")), "{e}");
    let n = lab.ask("SELECT nan_count AS n FROM metrics WHERE name = 'a'").await.unwrap();
    assert_eq!(n, [serde_json::json!({ "n": 550_000 })]);
}

#[tokio::test(flavor = "multi_thread")]
async fn no_run_is_left_out_of_a_large_project() {
    use trk_core::{RunRecordV4, RunState};
    let dir = tempfile::tempdir().unwrap();
    let lab = Lab::new(dir.path()).await;
    let n = 200_001_i64;
    let first = lab.store.runs.reserve(trk_store::IdKind::Run, n as i32).await.unwrap();
    let op = |i: i64| {
        let state = if i == n - 1 { RunState::Running } else { RunState::Finished };
        let (id, name) = (RunId(first + i), format!("r{i}"));
        trk_store::catalog::Op::Run(Box::new(RunRecordV4 {
            id,
            project: lab.project,
            name,
            state,
            version: 1,
            ..RunRecordV4::default()
        }))
    };
    lab.store.runs.import((0..n).map(op).collect()).await.unwrap();
    let q = "SELECT count(*) AS n FROM runs WHERE name <> 'alpha'";
    assert_eq!(lab.ask(q).await.unwrap(), [serde_json::json!({ "n": n })]);
    let q = "SELECT name FROM runs WHERE state = 'running' AND name <> 'alpha'";
    assert_eq!(lab.ask(q).await.unwrap(), [serde_json::json!({ "name": format!("r{}", n - 1) })]);
}

#[tokio::test(flavor = "multi_thread")]
async fn routing_counts_experts_and_keeps_groups_apart() {
    let dir = tempfile::tempdir().unwrap();
    let mut lab = Lab::new(dir.path()).await;
    let names = ["a/layer_0/expert_bins", "b/layer_0/experts", "b/layer_1/experts", "c/layer_0/experts"];
    let ids = lab.metrics(&names.map(MetricSpec::fixed_counts)).await;
    let mut schemas = vec![];
    for spec in
        [SchemaOrPlacementSpec::Histogram { edges: vec![0.0, 1.0, 2.0] }, SchemaOrPlacementSpec::Routing { experts: 2 }]
    {
        schemas.push(lab.store.runs.register_schema(lab.run, &spec).await.unwrap());
    }
    let rows = [(0, 0, [15, 75]), (1, 1, [9, 1]), (2, 1, [5, 5]), (3, 1, [300, 100])];
    let series = rows.map(|(metric, schema, counts): (usize, usize, [u32; 2])| FixedCountsSeries {
        metric: ids[metric],
        schema_id: schemas[schema],
        placement_id: 0,
        width: 2,
        times_ms: vec![1],
        counts: Counts::U32(counts.to_vec()),
        steps: vec![1],
    });
    lab.log(ScalarColumns::default(), series.into()).await;
    let q = "SELECT layer, expert, tokens, share_pct FROM routing WHERE tokens < 100 ORDER BY layer, expert";
    let row = |layer: i32, expert: i32, tokens: i64, share: f64| serde_json::json!({ "layer": layer, "expert": expert, "tokens": tokens, "share_pct": share });
    let want = [row(0, 0, 9, 90.0), row(0, 1, 1, 10.0), row(1, 0, 5, 50.0), row(1, 1, 5, 50.0)];
    assert_eq!(lab.ask(q).await.unwrap(), want);
    let q = "SELECT count(DISTINCT metric_group) AS g, sum(share_pct) AS s FROM routing WHERE layer = 0";
    assert_eq!(lab.ask(q).await.unwrap(), [serde_json::json!({ "g": 2, "s": 200.0 })]);
}

#[tokio::test(flavor = "multi_thread")]
async fn the_byte_limit_measures_the_rows_of_the_answer() {
    let dir = tempfile::tempdir().unwrap();
    let store = seeded(dir.path()).await;
    let sql = Sql::with_limits(store, Limits { bytes: 40 << 10, ..Limits::default() });
    // 24 kB in two batches, both of which share the buffers of the whole table.
    let b = table(&sql, "SELECT samples FROM metrics LIMIT 3000").await;
    assert_eq!(b.num_rows(), 3000);
    assert!(b.get_array_memory_size() < 40 << 10, "{} bytes are kept", b.get_array_memory_size());
    let few = table(&sql, "SELECT name, samples FROM metrics LIMIT 2").await;
    assert!(few.get_array_memory_size() < 2 << 10, "{} bytes are kept", few.get_array_memory_size());
    let e = sql.query(&ask("SELECT samples, samples + 1 AS more FROM metrics LIMIT 3000")).await.unwrap_err();
    assert!(matches!(&e, Error::TooLarge(m) if m.contains("the result is larger than")), "{e}");
}

/// A run with 128 episodes at every step from 1 to `steps`, whose reward is the step.
async fn with_rollouts(dir: &std::path::Path, steps: i64) -> (Arc<Store>, SqlRequest) {
    let store = Store::open(StoreConfig { background: false, ..StoreConfig::new(Mode::File, dir) }).await.unwrap();
    let project = store.runs.ensure_project("local", "lab").await.unwrap().id;
    let new = CreateRun { name: "alpha".into(), ..CreateRun::default() };
    let run = RunId(store.create_run(project, new).await.unwrap().run_id);
    for step in 1..=steps {
        let episode = |episode_id| Rollout { episode_id, reward: step as f64, ..Rollout::default() };
        let up = RolloutUpload { step, episodes: (0..128).map(episode).collect(), max_tokens: None };
        store.put_rollouts(run, up).await.unwrap();
    }
    // Known from here on, so that only rollouts are left to read.
    store.run_detail(run).await.unwrap();
    (store, SqlRequest { run: Some("alpha".into()), ..SqlRequest::default() })
}

#[tokio::test]
async fn a_query_opens_only_the_rollouts_it_can_use() {
    let dir = tempfile::tempdir().unwrap();
    let (_store, request) = with_rollouts(dir.path(), 16).await;
    for (rest, files, rows) in [
        ("WHERE step = 16", 1, 128),
        ("WHERE step IN (2, 4) AND reward > 2", 2, 128),
        ("WHERE step BETWEEN 3 AND 5 AND step % 2 = 1", 2, 256),
        ("WHERE 12 < step OR step = 1", 5, 5 * 128),
        ("WHERE step > 99", 0, 0),
        ("LIMIT 3", 1, 3),
        // These take looking at the rows.
        ("WHERE reward = 7", 16, 128),
        ("WHERE step = 1 OR reward = 2", 16, 256),
        ("WHERE step = (SELECT max(step) FROM rollouts)", 16, 128),
        ("", 16, 16 * 128),
    ] {
        // One that has read nothing yet.
        let cfg = StoreConfig { read_only: true, background: false, ..StoreConfig::new(Mode::File, dir.path()) };
        let store = Store::open(cfg).await.unwrap();
        let sql = patient(store.clone());
        let q = SqlRequest { sql: format!("SELECT step FROM rollouts {rest}"), ..request.clone() };
        let io = store.blobs();
        let mut reads = vec![];
        for _ in 0..2 {
            let before = io.counters().0;
            assert_eq!(sql.query(&q).await.unwrap().batch.num_rows(), rows, "{rest}");
            reads.push(io.counters().0 - before);
        }
        // The footer, then the columns without transcripts.
        assert_eq!(reads, [files * 2, 0], "{rest}");
    }
}

/// Runs `test` while the only thread that may read files is busy. It is until `release` is called.
fn with_a_busy_disk<F: Future<Output = ()>>(test: impl FnOnce(Box<dyn FnOnce()>) -> F) {
    let rt = tokio::runtime::Builder::new_current_thread().max_blocking_threads(1).enable_all().build().unwrap();
    rt.block_on(async {
        let (release, released) = std::sync::mpsc::channel::<()>();
        let (send, started) = tokio::sync::oneshot::channel();
        tokio::task::spawn_blocking(move || {
            send.send(()).unwrap();
            let _ = released.recv_timeout(Duration::from_secs(20));
        });
        started.await.unwrap();
        test(Box::new(move || release.send(()).unwrap())).await;
    });
}

#[test]
fn time_spent_on_reading_counts() {
    let dir = tempfile::tempdir().unwrap();
    let setup = tokio::runtime::Runtime::new().unwrap();
    let (store, request) = setup.block_on(with_rollouts(dir.path(), 1));
    for what in ["rollouts", "anomalies"] {
        let (store, request) = (store.clone(), request.clone());
        with_a_busy_disk(|release| async move {
            let time = Duration::from_millis(50);
            let sql = Sql::with_limits(store.clone(), Limits { time, ..Limits::default() });
            let start = Instant::now();
            let q = SqlRequest { sql: format!("SELECT count(*) FROM {what}"), ..request.clone() };
            let e = sql.query(&q).await.unwrap_err();
            assert!(matches!(&e, Error::TooLarge(m) if m.contains("ran longer than 0.05 s")), "{what}: {e}");
            assert!(start.elapsed() < Duration::from_secs(10), "{what} took {:?}", start.elapsed());
            release();
        });
    }
}

#[test]
fn a_slot_is_taken_until_the_last_read_has_ended() {
    let dir = tempfile::tempdir().unwrap();
    let setup = tokio::runtime::Runtime::new().unwrap();
    let (store, request) = setup.block_on(with_rollouts(dir.path(), 1));
    with_a_busy_disk(|release| async move {
        let sql = Sql::with_limits(store.clone(), Limits { slots: 1, ..Limits::default() });
        let io = store.blobs();
        let before = io.counters().0;
        let q = |text: &str| SqlRequest { sql: text.into(), ..request.clone() };
        let reading = q("SELECT reward FROM rollouts");
        // The caller leaves while the file waits to be read.
        assert!(tokio::time::timeout(Duration::from_millis(500), sql.query(&reading)).await.is_err());
        let next = q("SELECT 1");
        let early = tokio::time::timeout(Duration::from_secs(1), sql.query(&next)).await;
        assert!(early.is_err(), "the slot was free while a read was still to come");
        assert_eq!(io.counters().0, before);
        release();
        assert_eq!(sql.query(&next).await.unwrap().batch.num_rows(), 1);
        let after = io.counters().0;
        assert!(after > before);
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(io.counters().0, after, "a read came after the next query");
    });
}

#[tokio::test(flavor = "multi_thread")]
async fn a_snapshot_is_checked_and_tables_without_one_are_named() {
    let dir = tempfile::tempdir().unwrap();
    let (store, mut request) = with_rollouts(dir.path(), 1).await;
    let head = store.run("lab", "alpha").await.unwrap();
    let head = store.metrics.head(head.id).await.unwrap();
    let sql = patient(store.clone());
    for (from, live) in [
        ("metrics", &[][..]),
        ("runs", &["runs"]),
        ("rollouts", &["rollouts"]),
        ("rollouts CROSS JOIN metrics CROSS JOIN runs", &["runs", "rollouts"]),
        ("(SELECT 1)", &[]),
    ] {
        request.sql = format!("SELECT count(*) AS n FROM {from}");
        for snapshot in [None, Some(head)] {
            let a = sql.query(&SqlRequest { snapshot, ..request.clone() }).await.unwrap();
            assert_eq!((a.snapshot, &a.live[..]), (Some(head), live), "{from}");
        }
        for snapshot in [head + 1, -1] {
            let e = sql.query(&SqlRequest { snapshot: Some(snapshot), ..request.clone() }).await.unwrap_err();
            assert!(matches!(&e, Error::Invalid(m) if m.contains(&format!("the run is at snapshot {head}"))), "{e}");
        }
    }
    let of_none = SqlRequest { sql: "SELECT name FROM runs".into(), snapshot: Some(head), ..SqlRequest::default() };
    assert_eq!(sql.query(&of_none).await.unwrap_err().http_status(), 400);
}

#[tokio::test(flavor = "multi_thread")]
async fn custom_named_tables_are_queryable_via_sql() {
    use arrow_array::cast::AsArray;
    let dir = tempfile::tempdir().unwrap();
    let (store, mut request) = with_rollouts(dir.path(), 1).await;
    let run = store.run("lab", "alpha").await.unwrap();

    let batch1 = arrow_array::RecordBatch::try_from_iter(vec![
        ("prompt", std::sync::Arc::new(arrow_array::StringArray::from(vec!["q1", "q2"])) as arrow_array::ArrayRef),
        ("score", std::sync::Arc::new(arrow_array::Float64Array::from(vec![0.4, 0.9])) as arrow_array::ArrayRef),
    ])
    .unwrap();
    let batch2 = arrow_array::RecordBatch::try_from_iter(vec![
        ("prompt", std::sync::Arc::new(arrow_array::StringArray::from(vec!["q3"])) as arrow_array::ArrayRef),
        ("score", std::sync::Arc::new(arrow_array::Float64Array::from(vec![0.95])) as arrow_array::ArrayRef),
    ])
    .unwrap();
    store.put_custom_table(run.id, "eval_predictions", 10, batch1).await.unwrap();
    store.put_custom_table(run.id, "eval_predictions", 20, batch2).await.unwrap();

    let sql = patient(store.clone());
    request.sql = "SELECT step, prompt, score FROM eval_predictions WHERE score >= 0.8 ORDER BY step".into();
    let ans = sql.query(&request).await.unwrap();
    assert!(ans.live.contains(&"tables"), "expected 'tables' in live: {:?}", ans.live);
    assert_eq!(ans.batch.num_rows(), 2);
    let steps = ans.batch.column_by_name("step").unwrap().as_primitive::<arrow_array::types::Int64Type>().values();
    assert_eq!(steps, &[10, 20]);
    let prompts: Vec<&str> =
        (0..2).map(|i| ans.batch.column_by_name("prompt").unwrap().as_string::<i32>().value(i)).collect();
    assert_eq!(prompts, vec!["q2", "q3"]);

    // Unknown table lists available custom tables on the run.
    request.sql = "SELECT * FROM no_such_custom_table".into();
    let err = sql.query(&request).await.unwrap_err().to_string();
    assert!(err.contains("eval_predictions"), "{err}");

    // Schema evolution across steps: earlier column retained, Int64 -> Float64 widened, and mixed
    // explicit vs implicit `step` column works without wrong pushdown or silent NULLs.
    let evo1 = arrow_array::RecordBatch::try_from_iter(vec![
        ("step", std::sync::Arc::new(arrow_array::Int64Array::from(vec![7])) as arrow_array::ArrayRef),
        ("only_early", std::sync::Arc::new(arrow_array::StringArray::from(vec!["keep-me"])) as arrow_array::ArrayRef),
        ("metric_val", std::sync::Arc::new(arrow_array::Int64Array::from(vec![42])) as arrow_array::ArrayRef),
    ])
    .unwrap();
    let evo2 = arrow_array::RecordBatch::try_from_iter(vec![
        ("metric_val", std::sync::Arc::new(arrow_array::Float64Array::from(vec![3.5])) as arrow_array::ArrayRef),
        ("only_late", std::sync::Arc::new(arrow_array::StringArray::from(vec!["new-col"])) as arrow_array::ArrayRef),
    ])
    .unwrap();
    store.put_custom_table(run.id, "evolved_tbl", 10, evo1).await.unwrap();
    store.put_custom_table(run.id, "evolved_tbl", 20, evo2).await.unwrap();

    // Explicit `step = 7` in step-10 file must NOT be pruned or overwritten with 10,
    // and step-20 file lacking `step` must get fallback `step = 20`.
    request.sql = "SELECT step, only_early, only_late, metric_val FROM evolved_tbl ORDER BY step".into();
    let evo_ans = sql.query(&request).await.unwrap();
    assert_eq!(evo_ans.batch.num_rows(), 2);
    assert_eq!(
        evo_ans.batch.column_by_name("step").unwrap().as_primitive::<arrow_array::types::Int64Type>().values(),
        &[7, 20]
    );
    assert_eq!(evo_ans.batch.column_by_name("only_early").unwrap().as_string::<i32>().value(0), "keep-me");
    assert_eq!(evo_ans.batch.column_by_name("only_late").unwrap().as_string::<i32>().value(1), "new-col");
    let vals = evo_ans.batch.column_by_name("metric_val").unwrap().as_primitive::<arrow_array::types::Float64Type>();
    assert!((vals.value(0) - 42.0).abs() < 1e-9 && (vals.value(1) - 3.5).abs() < 1e-9);
}
