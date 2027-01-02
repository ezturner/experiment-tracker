use std::sync::Arc;
use trk_core::{
    AttemptSpec, FixedCountsBatch, MetricSpec, RunId, ScalarColumns, WriterSpec,
    api::{CreateRun, PatchRun, SqlRequest},
    frame::Key,
    rollout::{Rollout, RolloutUpload},
    table::json,
};
use trk_sql::{Limits, Sql};
use trk_store::{Mode, Store, StoreConfig};

async fn setup() -> (tempfile::TempDir, Arc<Store>) {
    let dir = tempfile::tempdir_in(std::path::Path::new(file!()).parent().unwrap()).unwrap();
    let cfg = StoreConfig { background: false, ..StoreConfig::new(Mode::File, dir.path()) };
    let store = Store::open(cfg).await.unwrap();
    (dir, store)
}

async fn sample(store: &Store, name: &str, n: i64) -> (RunId, i64) {
    let p = store.runs.ensure_project("local", "lab").await.unwrap().id;
    let new = CreateRun { name: name.into(), group: Some("original".into()), ..Default::default() };
    let run = RunId(store.create_run(p, new).await.unwrap().run_id);
    let attempt = store.create_attempt(run, AttemptSpec::default()).await.unwrap().attempt_id;
    let spec = WriterSpec { label: "rank".into(), ..Default::default() };
    let writer = store.runs.register_writer(run, &spec).await.unwrap().id.0;
    let mut snapshot = 0;
    for seq in 1..=n {
        let spec = MetricSpec::scalar(&format!("{name}_{seq}"));
        let id = store.runs.intern_metrics(p, &[spec]).await.unwrap()[0].id.0;
        let mut scalars = ScalarColumns::default();
        scalars.push(id, Some(seq), None, None, 1.0);
        let key = Key { attempt, writer, seq };
        snapshot = store.append_columns(p, run, key, scalars, FixedCountsBatch::default()).await.unwrap().snapshot;
    }
    (run, snapshot)
}

fn ask(run: &str, snapshot: i64, query: &str) -> SqlRequest {
    SqlRequest { run: Some(run.into()), project: Some("lab".into()), snapshot: Some(snapshot), sql: query.into() }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_queries_keep_their_own_run() {
    let (_dir, store) = setup().await;
    let (_, a) = sample(&store, "alpha", 1).await;
    let (_, b) = sample(&store, "beta", 3).await;
    let query = "SELECT count(*) AS n, min(name) AS first_name FROM metrics";
    let queries = [ask("alpha", a, query), ask("beta", b, query)];
    let sql = Arc::new(Sql::new(store.clone()));
    let mut expected = vec![];
    for q in &queries {
        let answer = sql.query(q).await.unwrap();
        expected.push((answer.snapshot, json(&answer.batch)));
    }
    eprintln!("serial {expected:?}");
    assert_eq!(expected[0].1[0]["n"], 1);
    assert_eq!(expected[1].1[0]["n"], 3);
    assert_ne!(a, b);
    for shared in [false, true] {
        let engines: Vec<_> =
            (0..4).map(|_| if shared { sql.clone() } else { Arc::new(Sql::new(store.clone())) }).collect();
        let mut mismatches = 0;
        let mut total = 0;
        for round in 0..32 {
            let barrier = Arc::new(tokio::sync::Barrier::new(4));
            let mut tasks = vec![];
            for (i, engine) in engines.iter().enumerate() {
                let (barrier, engine) = (barrier.clone(), engine.clone());
                let side = (i + round) % 2;
                let request = queries[side].clone();
                tasks.push(tokio::spawn(async move {
                    barrier.wait().await;
                    let answer = engine.query(&request).await.unwrap();
                    (side, (answer.snapshot, json(&answer.batch)))
                }));
            }
            for task in tasks {
                let (side, got) = task.await.unwrap();
                total += 1;
                if expected[side] != got {
                    if mismatches == 0 {
                        eprintln!("expected {:?}, got {got:?}", expected[side]);
                    }
                    mismatches += 1;
                }
            }
        }
        eprintln!("shared={shared}, mismatches={mismatches}/{total}");
        assert_eq!(mismatches, 0);
    }
}

async fn episodes(store: &Store, run: RunId, step: i64, n: i64, reward: f64) {
    let episodes = (0..n).map(|episode_id| Rollout { episode_id, reward, ..Default::default() }).collect();
    store.put_rollouts(run, RolloutUpload { step, episodes, max_tokens: None }).await.unwrap();
}

#[tokio::test]
async fn pinned_join_replays_after_a_correction() {
    let (_dir, store) = setup().await;
    let (run, snapshot) = sample(&store, "alpha", 1).await;
    episodes(&store, run, 1, 1, 0.0).await;
    let sql = Sql::new(store.clone());
    let q =
        ask("alpha", snapshot, "SELECT run_group, reward, samples FROM runs CROSS JOIN metrics CROSS JOIN rollouts");
    let before = sql.query(&q).await.unwrap();
    let patch = PatchRun { group: Some("changed".into()), ..Default::default() };
    store.patch_run(run, patch, None).await.unwrap();
    episodes(&store, run, 1, 1, 1.0).await;
    let after = sql.query(&q).await.unwrap();
    eprintln!("returned snapshots {:?} and {:?}", before.snapshot, after.snapshot);
    assert_eq!(before.snapshot, after.snapshot);
    assert_eq!(json(&before.batch), json(&after.batch));
}

#[tokio::test]
async fn compact_answer_fits_the_byte_limit() {
    let (_dir, store) = setup().await;
    let (run, snapshot) = sample(&store, "alpha", 1).await;
    episodes(&store, run, 1, 8192, 1.0).await;
    let q = ask("alpha", snapshot, "SELECT reward FROM rollouts LIMIT 4096");
    let reference = Sql::new(store.clone()).query(&q).await.unwrap();
    let bytes = 96 << 10;
    eprintln!(
        "rows={}, final allocation={}, cap={bytes}",
        reference.batch.num_rows(),
        reference.batch.get_array_memory_size()
    );
    assert!(reference.batch.get_array_memory_size() < bytes);
    let sql = Sql::with_limits(store, Limits { bytes, ..Default::default() });
    let answer = sql.query(&q).await.unwrap();
    assert_eq!(reference.batch, answer.batch);
}

#[test]
fn replacing_catalog_lists_isolates_planners_and_keeps_the_pool() {
    use datafusion::{
        catalog::{CatalogProvider, MemoryCatalogProvider, MemoryCatalogProviderList},
        execution::{
            SessionStateBuilder,
            memory_pool::{GreedyMemoryPool, MemoryConsumer},
            runtime_env::RuntimeEnvBuilder,
        },
        prelude::{SessionConfig, SessionContext},
    };
    let runtime =
        RuntimeEnvBuilder::new().with_memory_pool(Arc::new(GreedyMemoryPool::new(8 << 20))).build_arc().unwrap();
    let config = SessionConfig::new()
        .with_create_default_catalog_and_schema(false)
        .with_default_catalog_and_schema("trk", "public");
    let state = SessionStateBuilder::new().with_config(config).with_runtime_env(runtime).build();
    for isolated in [false, true] {
        let register = || {
            let ctx = SessionContext::new_with_state(state.clone());
            if isolated {
                ctx.register_catalog_list(Arc::new(MemoryCatalogProviderList::new()));
            }
            let catalog: Arc<dyn CatalogProvider> = Arc::new(MemoryCatalogProvider::new());
            ctx.register_catalog("trk", catalog.clone());
            (ctx, catalog)
        };
        let (a, alpha) = register();
        let (b, beta) = register();
        let visible = a.catalog("trk").unwrap();
        assert_eq!(Arc::ptr_eq(&visible, &alpha), isolated);
        assert_eq!(Arc::ptr_eq(&visible, &beta), !isolated);
        assert!(Arc::ptr_eq(&a.runtime_env().memory_pool, &b.runtime_env().memory_pool));
        let x = MemoryConsumer::new("alpha").register(&a.runtime_env().memory_pool);
        let y = MemoryConsumer::new("beta").register(&b.runtime_env().memory_pool);
        x.try_grow(6 << 20).unwrap();
        assert!(y.try_grow(6 << 20).is_err());
        drop(x);
        y.try_grow(6 << 20).unwrap();
    }
}

#[tokio::test]
async fn default_limits_on_run_summary() {
    use trk_core::RunRecordV4;
    use trk_store::{IdKind, catalog::Op};
    let (_dir, store) = setup().await;
    let project = store.runs.ensure_project("local", "lab").await.unwrap().id;
    let count = 127_114;
    let first = store.runs.reserve(IdKind::Run, count).await.unwrap();
    let ids: Vec<_> = (first..first + i64::from(count)).collect();
    for chunk in ids.chunks(8192) {
        let batch = chunk
            .iter()
            .map(|id| {
                Op::Run(Box::new(RunRecordV4 {
                    id: RunId(*id),
                    name: format!("lr-sweep-{id:06}"),
                    project,
                    version: 1,
                    ..Default::default()
                }))
            })
            .collect();
        store.runs.import(batch).await.unwrap();
    }
    let query = |s: &str| SqlRequest { sql: s.into(), project: Some("lab".into()), ..Default::default() };
    let sql = Sql::new(store.clone());
    let n = sql.query(&query("SELECT count(*) AS n FROM runs")).await.unwrap();
    assert_eq!(json(&n.batch)[0]["n"], count);
    let source = trk_sql::tables::Tables::default()
        .load(&store, &query("SELECT * FROM runs"), &["runs".to_owned()].into())
        .await
        .unwrap();
    let table = &source.tables[0].1;
    let one = table.slice(0, 2048);
    eprintln!(
        "{} runs, source bytes={}, one slice bytes={}",
        count,
        table.get_array_memory_size(),
        one.get_array_memory_size()
    );
    assert_eq!(table.num_rows(), count as usize);
    assert!(table.get_array_memory_size() < Limits::default().bytes);
    drop(one);
    drop(source);
    let q = query("SELECT * FROM runs LIMIT 10000");
    let larger = Sql::with_limits(store, Limits { bytes: 512 << 20, ..Default::default() });
    let reference = larger.query(&q).await.unwrap();
    assert_eq!(reference.batch.num_rows(), 10_000);
    eprintln!("result bytes = {}, default cap = {}", reference.batch.get_array_memory_size(), Limits::default().bytes);
    let limited = sql.query(&q).await;
    eprintln!("default query {:?}", limited.as_ref().map(|r| r.batch.num_rows()));
    assert_eq!(limited.unwrap().batch, reference.batch);
}

#[test]
fn deadline_covers_cold_file_reads() {
    use std::time::{Duration, Instant};
    let rt = tokio::runtime::Builder::new_current_thread().max_blocking_threads(1).enable_all().build().unwrap();
    rt.block_on(async {
        let (_dir, store) = setup().await;
        let (run, snapshot) = sample(&store, "alpha", 1).await;
        episodes(&store, run, 1, 8, 1.0).await;
        store.run_detail_at(run, Some(snapshot)).await.unwrap();
        let time = Duration::from_millis(50);
        let sql = Sql::with_limits(store, Limits { time, ..Default::default() });
        let q = ask("alpha", snapshot, "SELECT reward FROM rollouts WHERE step = 1 LIMIT 1");
        // Simulate the only blocking worker occupied by unrelated file I/O.
        let measure = || async {
            let (send, recv) = tokio::sync::oneshot::channel();
            let (release, wait) = std::sync::mpsc::channel::<()>();
            let occupied = tokio::task::spawn_blocking(move || {
                send.send(()).unwrap();
                let _ = wait.recv_timeout(Duration::from_millis(750));
            });
            recv.await.unwrap();
            let start = Instant::now();
            let result = sql.query(&q).await;
            let elapsed = start.elapsed();
            let _ = release.send(());
            occupied.await.unwrap();
            (elapsed, result)
        };
        let (elapsed, cold) = measure().await;
        sql.query(&q).await.unwrap();
        let (warm_elapsed, warm) = measure().await;
        eprintln!(
            "budget={time:?}, cold={elapsed:?} {:?}, warm={:?} {:?}",
            cold.as_ref().map(|a| a.batch.num_rows()),
            warm_elapsed,
            warm.as_ref().map(|a| a.batch.num_rows())
        );
        assert!(warm.is_ok());
        assert!(matches!(cold, Err(trk_core::Error::TooLarge(_))));
        assert!(elapsed <= time + Duration::from_millis(600));
    });
}

async fn http(api: axum::Router, q: &SqlRequest) -> serde_json::Value {
    use axum::{
        body::{Body, to_bytes},
        http::Request,
    };
    use tower::ServiceExt;
    let request = Request::post("/v1/query/sql")
        .header("content-type", "application/json")
        .header("accept", "application/json")
        .body(Body::from(serde_json::to_vec(q).unwrap()))
        .unwrap();
    let response = api.oneshot(request).await.unwrap();
    assert_eq!(response.status(), 200);
    serde_json::from_slice(&to_bytes(response.into_body(), 1 << 20).await.unwrap()).unwrap()
}

#[tokio::test]
async fn projected_names_in_json_keep_both_values() {
    let (_dir, store) = setup().await;
    let (_, snapshot) = sample(&store, "alpha", 1).await;
    let request = ask("alpha", snapshot, "SELECT runs.name, metrics.name FROM runs CROSS JOIN metrics");
    let result = Sql::new(store.clone()).query(&request).await.unwrap();
    let api = trk_server::app(store, Default::default());
    let row = http(api, &request).await;
    eprintln!("Arrow {:?}, JSON {row}", trk_core::table::tsv(&result.batch));
    assert_eq!(result.batch.num_columns(), 2);
    assert_eq!(row["rows"][0].as_object().unwrap().len(), 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mixed_http_queries_keep_their_own_run() {
    let (_dir, store) = setup().await;
    let (_, a) = sample(&store, "alpha", 1).await;
    let (_, b) = sample(&store, "beta", 3).await;
    let alpha = ask("alpha", a, "SELECT count(*) AS n, min(name) AS first_name FROM metrics");
    let beta = ask("beta", b, "SELECT count(*) AS n, max(name) AS last_name FROM metrics");
    let api = trk_server::app(store, Default::default());
    let baseline = [http(api.clone(), &alpha).await, http(api.clone(), &beta).await];
    let mut errors = 0;
    for _ in 0..32 {
        let tasks = [&alpha, &beta, &alpha, &beta].map(|request| {
            let (app, request) = (api.clone(), request.clone());
            tokio::spawn(async move { http(app, &request).await })
        });
        for (i, task) in tasks.into_iter().enumerate() {
            let got = task.await.unwrap();
            if got != baseline[i % 2] {
                if errors == 0 {
                    eprintln!("HTTP expected {}, got {got}", baseline[i % 2]);
                }
                errors += 1;
            }
        }
    }
    eprintln!("mixed HTTP mismatches={errors}/128");
    assert_eq!(errors, 0);
}

#[tokio::test]
async fn runs_only_validates_explicit_snapshot() {
    let (_dir, store) = setup().await;
    let (_, latest) = sample(&store, "alpha", 1).await;
    let sql = Sql::new(store);
    for table in ["metrics", "runs"] {
        let request = ask("alpha", latest + 1, &format!("SELECT count(*) AS n FROM {table}"));
        let result = sql.query(&request).await;
        eprintln!("head={latest}, {table} result={:?}", result.as_ref().map(|a| a.snapshot));
        assert!(matches!(result, Err(trk_core::Error::Invalid(_))));
    }
}
