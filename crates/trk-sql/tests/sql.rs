//! SQL over a seeded store: what the tables hold, and what a hostile query runs into.

use arrow_array::RecordBatch;
use std::{
    sync::Arc,
    time::{Duration, Instant},
};
use trk_core::{
    Error,
    api::{Health, SqlRequest},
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
    let sql = Sql::new(store.clone());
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
async fn presets_run_as_they_are() {
    let dir = tempfile::tempdir().unwrap();
    let sql = Sql::new(seeded(dir.path()).await);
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
    let sql = Sql::new(store.clone());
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

#[cfg(feature = "clickhouse")]
#[tokio::test(flavor = "multi_thread")]
async fn clickhouse_and_hybrid_sql_engines() {
    use trk_core::{
        AttemptSpec, FixedCountsBatch, MetricSpec, ScalarColumns, WriterSpec,
        api::CreateRun,
        frame::Key,
        rollout::{Rollout, RolloutUpload, Status},
        trace::{Category, RankTrace, Span, TraceUpload},
    };
    let Some(ch) = trk_store::testing::ClickHouseDb::new("ch_sql").await else { return };
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = StoreConfig { background: false, ..StoreConfig::new(Mode::File, dir.path()) };
    cfg.backends.metrics = trk_store::MetricBackend::ClickHouse(ch.config.clone());
    cfg.backends.traces = trk_store::TraceBackend::ClickHouse(ch.config.clone());
    cfg.backends.tables = trk_store::TableBackend::ClickHouse(ch.config.clone());
    let store = Store::open(cfg).await.unwrap();

    let proj = store.runs.ensure_project("org", "p").await.unwrap();
    let m_loss = store.runs.intern_metrics(proj.id, &[MetricSpec::scalar("train/loss")]).await.unwrap()[0].id;

    // Create two runs with distinct data, plus a deleted attempt on run-a to verify lineage filtering.
    let run_a = store.create_run(proj.id, CreateRun { name: "run-a".into(), ..CreateRun::default() }).await.unwrap();
    let run_a_id = trk_core::RunId(run_a.run_id);
    let w_a = store
        .runs
        .register_writer(run_a_id, &WriterSpec { label: "rank_0".into(), rank: Some(0), ..WriterSpec::default() })
        .await
        .unwrap();
    let a1 = store.create_attempt(run_a_id, AttemptSpec::default()).await.unwrap();
    let a2 = store.create_attempt(run_a_id, AttemptSpec::default()).await.unwrap();
    let mut sc1 = ScalarColumns::default();
    for step in 0..5 {
        sc1.push(m_loss.0, Some(step), None, None, 1.0 + step as f64);
    }
    store
        .append_columns(
            proj.id,
            run_a_id,
            Key { attempt: a1.attempt_id, writer: w_a.id.0, seq: 1 },
            sc1,
            FixedCountsBatch::default(),
        )
        .await
        .unwrap();
    let mut sc_del = ScalarColumns::default();
    sc_del.push(m_loss.0, Some(99), None, None, 999.0);
    store
        .append_columns(
            proj.id,
            run_a_id,
            Key { attempt: a2.attempt_id, writer: w_a.id.0, seq: 1 },
            sc_del,
            FixedCountsBatch::default(),
        )
        .await
        .unwrap();
    store.metrics.delete_attempt(run_a_id, trk_core::GlobalAttemptId(a2.attempt_id)).await.unwrap();

    let run_b = store.create_run(proj.id, CreateRun { name: "run-b".into(), ..CreateRun::default() }).await.unwrap();
    let run_b_id = trk_core::RunId(run_b.run_id);
    let w_b = store
        .runs
        .register_writer(run_b_id, &WriterSpec { label: "rank_0".into(), rank: Some(0), ..WriterSpec::default() })
        .await
        .unwrap();
    let b1 = store.create_attempt(run_b_id, AttemptSpec::default()).await.unwrap();
    let mut sc2 = ScalarColumns::default();
    for step in 0..3 {
        sc2.push(m_loss.0, Some(step), None, None, 2.0 + step as f64);
    }
    store
        .append_columns(
            proj.id,
            run_b_id,
            Key { attempt: b1.attempt_id, writer: w_b.id.0, seq: 1 },
            sc2,
            FixedCountsBatch::default(),
        )
        .await
        .unwrap();

    // Upload trace twice for run-a step 10 (verifies live-generation dedup in traces CTE).
    for dur in [1000, 5000] {
        store
            .put_trace(
                run_a_id,
                TraceUpload {
                    step: 10,
                    ranks: vec![RankTrace {
                        rank: 0,
                        node: "n0".into(),
                        spans: vec![Span {
                            name: "step".into(),
                            category: Category::Compute,
                            start_ns: 0,
                            dur_ns: dur,
                            parent: None,
                            track: "main".into(),
                        }],
                        ..RankTrace::default()
                    }],
                },
            )
            .await
            .unwrap();
    }

    // Upload rollout twice for run-a step 10 (verifies live-generation dedup in rollouts CTE).
    for reward in [0.0, 1.0] {
        store
            .put_rollouts(
                run_a_id,
                RolloutUpload {
                    step: 10,
                    max_tokens: Some(128),
                    episodes: vec![Rollout {
                        episode_id: 1,
                        prompt_hash: "h1".into(),
                        env_id: "math".into(),
                        reward,
                        tokens: 42,
                        status: Some(Status::Pass),
                        verifier: "ok".into(),
                        ..Rollout::default()
                    }],
                },
            )
            .await
            .unwrap();
    }

    let hybrid = trk_sql::open(
        store.clone(),
        trk_sql::SqlConfig { backend: trk_sql::SqlBackend::Hybrid(ch.config.clone()), ..trk_sql::SqlConfig::default() },
    )
    .unwrap();
    assert_eq!(hybrid.name(), "hybrid");

    // 1. Cross-run scalars with leading SQL comments before WITH + deleted attempt excluded!
    let q_cross = SqlRequest {
        project: Some("p".into()),
        run: None,
        snapshot: None,
        sql: "-- leading line comment\n/* block comment */\nWITH s AS (SELECT run, metric, writer, attempt, step, value FROM scalars WHERE metric = 'train/loss') \
              SELECT run, count(*) AS n, max(value) AS hi FROM s GROUP BY run ORDER BY run".into(),
    };
    let ans = hybrid.query(&q_cross).await.unwrap();
    assert_eq!(ans.batch.num_rows(), 2);
    assert_eq!(number(&ans.batch, "n", 0), 5.0);
    assert_eq!(number(&ans.batch, "hi", 0), 5.0);
    assert_eq!(number(&ans.batch, "n", 1), 3.0);

    // 2. Hybrid single-run scalars with project: None (default-project resolution)!
    let q_default_proj = SqlRequest {
        project: None,
        run: Some("run-a".into()),
        snapshot: None,
        sql: "SELECT writer, attempt, count(*) AS n FROM scalars WHERE step >= 2 GROUP BY writer, attempt".into(),
    };
    let ans_dp = hybrid.query(&q_default_proj).await.unwrap();
    assert_eq!(ans_dp.batch.num_rows(), 1);
    assert_eq!(number(&ans_dp.batch, "attempt", 0), 1.0);
    assert_eq!(number(&ans_dp.batch, "n", 0), 3.0);

    // 3. Hybrid traces JOIN runs (must route to ClickHouse, and return only live generation = 1 row)!
    let q_trace_join = SqlRequest {
        project: Some("p".into()),
        run: None,
        snapshot: None,
        sql: "SELECT t.run, t.dur_ns, r.state FROM traces t JOIN runs r ON t.run = r.name".into(),
    };
    let ans_tj = hybrid.query(&q_trace_join).await.unwrap();
    assert_eq!(ans_tj.batch.num_rows(), 1);
    assert_eq!(number(&ans_tj.batch, "dur_ns", 0), 5000.0);

    // 4. ClickHouse direct rollouts query (live generation only -> 1 row with reward 1.0)!
    let ch_only = trk_sql::open(
        store.clone(),
        trk_sql::SqlConfig {
            backend: trk_sql::SqlBackend::ClickHouse(ch.config.clone()),
            ..trk_sql::SqlConfig::default()
        },
    )
    .unwrap();
    let ans_ro = ch_only
        .query(&SqlRequest {
            project: Some("p".into()),
            run: Some("run-a".into()),
            snapshot: None,
            sql: "SELECT step, episode_id, reward, status FROM rollouts".into(),
        })
        .await
        .unwrap();
    assert_eq!(ans_ro.batch.num_rows(), 1);
    assert_eq!(number(&ans_ro.batch, "reward", 0), 1.0);

    store.close().await.unwrap();
    ch.close().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn datafusion_streaming_scalars_table_provider_pushdown_and_lineage() {
    use trk_core::{AttemptSpec, FixedCountsBatch, MetricSpec, ScalarColumns, WriterSpec, api::CreateRun, frame::Key};
    let dir = tempfile::tempdir().unwrap();
    let cfg = StoreConfig { background: false, ..StoreConfig::new(Mode::File, dir.path()) };
    let store = Store::open(cfg).await.unwrap();

    let proj = store.runs.ensure_project("org", "p").await.unwrap();
    let defs = store
        .runs
        .intern_metrics(proj.id, &[MetricSpec::scalar("train/loss"), MetricSpec::scalar("eval/bpb")])
        .await
        .unwrap();
    let (m_loss, m_bpb) = (defs[0].id, defs[1].id);
    let run = store.create_run(proj.id, CreateRun { name: "r1".into(), ..CreateRun::default() }).await.unwrap();
    let run_id = trk_core::RunId(run.run_id);
    let w0 = store
        .runs
        .register_writer(run_id, &WriterSpec { label: "gpu_00".into(), rank: Some(0), ..WriterSpec::default() })
        .await
        .unwrap();
    let a1 = store.create_attempt(run_id, AttemptSpec::default()).await.unwrap();
    let a2 = store.create_attempt(run_id, AttemptSpec::default()).await.unwrap();

    let mut sc = ScalarColumns::default();
    for step in 0..20 {
        let v = if step == 10 { f64::NAN } else { 1.0 + step as f64 };
        sc.push(m_loss.0, Some(step), None, None, v);
        sc.push(m_bpb.0, Some(step), None, None, 0.5 + step as f64);
    }
    store
        .append_columns(
            proj.id,
            run_id,
            Key { attempt: a1.attempt_id, writer: w0.id.0, seq: 1 },
            sc,
            FixedCountsBatch::default(),
        )
        .await
        .unwrap();
    // Deleted attempt must never appear in streaming `scalars`.
    let mut sc_del = ScalarColumns::default();
    sc_del.push(m_loss.0, Some(7), None, None, 9999.0);
    store
        .append_columns(
            proj.id,
            run_id,
            Key { attempt: a2.attempt_id, writer: w0.id.0, seq: 1 },
            sc_del,
            FixedCountsBatch::default(),
        )
        .await
        .unwrap();
    store.metrics.delete_attempt(run_id, trk_core::GlobalAttemptId(a2.attempt_id)).await.unwrap();

    let engine = trk_sql::open(store.clone(), trk_sql::SqlConfig::default()).unwrap();
    assert!(engine.capabilities().raw_scalars);

    // Pushed-down metric + step range + projection + NaN handling + canonical writer label + attempt number.
    let q = SqlRequest {
        project: Some("p".into()),
        run: Some("r1".into()),
        snapshot: None,
        sql: "SELECT metric, writer, attempt, count(*) AS n, min(value) AS lo, max(value) AS hi, \
                     sum(CASE WHEN is_nan THEN 1 ELSE 0 END) AS nans \
              FROM scalars \
              WHERE metric = 'train/loss' AND step >= 5 AND step < 15 \
              GROUP BY metric, writer, attempt"
            .into(),
    };
    let ans = engine.query(&q).await.unwrap();
    assert_eq!(ans.batch.num_rows(), 1);
    assert_eq!(number(&ans.batch, "attempt", 0), 1.0);
    assert_eq!(number(&ans.batch, "n", 0), 10.0);
    assert_eq!(number(&ans.batch, "lo", 0), 6.0);
    assert_eq!(number(&ans.batch, "hi", 0), 15.0);
    assert_eq!(number(&ans.batch, "nans", 0), 1.0);

    // Non-existent metric short-circuits to 0 rows cleanly.
    let empty = engine
        .query(&SqlRequest {
            project: Some("p".into()),
            run: Some("r1".into()),
            snapshot: None,
            sql: "SELECT count(*) AS n FROM scalars WHERE metric = 'does/not/exist'".into(),
        })
        .await
        .unwrap();
    assert_eq!(number(&empty.batch, "n", 0), 0.0);

    // Missing run name produces 400 Invalid.
    let err = engine
        .query(&SqlRequest {
            project: Some("p".into()),
            run: None,
            snapshot: None,
            sql: "SELECT * FROM scalars".into(),
        })
        .await
        .unwrap_err();
    assert_eq!(err.http_status(), 400);

    store.close().await.unwrap();
}

#[cfg(all(feature = "duckdb-worker", unix))]
#[tokio::test(flavor = "multi_thread")]
async fn duckdb_engine_guards_missing_binary_and_bounded_stdout() {
    use std::os::unix::fs::PermissionsExt;
    let dir = tempfile::tempdir().unwrap();
    let store = seeded(dir.path()).await;

    // 1. Missing binary -> Error::Unsupported (501).
    let missing = trk_sql::open(
        store.clone(),
        trk_sql::SqlConfig {
            backend: trk_sql::SqlBackend::DuckDb { binary: Some(dir.path().join("no-such-duckdb")) },
            limits: Limits::default(),
        },
    )
    .unwrap();
    assert_eq!(missing.name(), "duckdb");
    let err = missing.query(&ask("SELECT name FROM runs LIMIT 1")).await.unwrap_err();
    assert!(matches!(err, Error::Unsupported(_)), "{err:?}");

    // 2. Guard rejects write statements BEFORE spawning DuckDB.
    let err = missing.query(&ask("DROP TABLE runs")).await.unwrap_err();
    assert_eq!(err.http_status(), 403);

    // 3. Mock DuckDB CLI verifying script safety (enable_external_access=false, no COPY /dev/stdout,
    //    newline-guarded trailing `--` comment) and JSONLines decoding + truncation.
    let mock_ok = dir.path().join("mock-duckdb-ok.sh");
    std::fs::write(
        &mock_ok,
        "#!/bin/sh\n\
         SCRIPT=$(cat)\n\
         echo \"$SCRIPT\" | grep -q 'SET enable_external_access = false;' || { echo 'missing lock' >&2; exit 2; }\n\
         echo \"$SCRIPT\" | grep -qi 'COPY ' && { echo 'unexpected COPY' >&2; exit 3; }\n\
         echo \"$SCRIPT\" | grep -q 'trailing note' || { echo 'missing query' >&2; exit 4; }\n\
         echo '{\"name\":\"r1\",\"step\":10}'\n\
         echo '{\"name\":\"r2\",\"step\":20}'\n\
         echo '{\"name\":\"r3\",\"step\":30}'\n",
    )
    .unwrap();
    std::fs::set_permissions(&mock_ok, std::fs::Permissions::from_mode(0o755)).unwrap();

    let engine_ok = trk_sql::open(
        store.clone(),
        trk_sql::SqlConfig {
            backend: trk_sql::SqlBackend::DuckDb { binary: Some(mock_ok) },
            limits: Limits { rows: 2, ..Limits::default() },
        },
    )
    .unwrap();
    let ans = engine_ok.query(&ask("SELECT name, step FROM runs -- trailing note")).await.unwrap();
    assert_eq!(ans.batch.num_rows(), 2);
    assert!(ans.truncated);
    assert_eq!(number(&ans.batch, "step", 0), 10.0);
    assert_eq!(number(&ans.batch, "step", 1), 20.0);

    // 4. Mock DuckDB CLI emitting excess stdout -> bounded reader kills child and returns Error::TooLarge!
    let mock_big = dir.path().join("mock-duckdb-big.sh");
    std::fs::write(
        &mock_big,
        "#!/bin/sh\n\
         cat >/dev/null\n\
         i=0; while [ $i -lt 200 ]; do echo '{\"x\":\"0123456789abcdef0123456789abcdef\"}'; i=$((i+1)); done\n",
    )
    .unwrap();
    std::fs::set_permissions(&mock_big, std::fs::Permissions::from_mode(0o755)).unwrap();

    let engine_big = trk_sql::open(
        store.clone(),
        trk_sql::SqlConfig {
            backend: trk_sql::SqlBackend::DuckDb { binary: Some(mock_big) },
            limits: Limits { bytes: 512, ..Limits::default() },
        },
    )
    .unwrap();
    let err = engine_big.query(&ask("SELECT name FROM runs")).await.unwrap_err();
    assert!(matches!(err, Error::TooLarge(_)), "{err:?}");
}
