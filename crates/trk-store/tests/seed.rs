//! The sample project tells the story it promises, and the runs table agrees with the data.

use arrow_array::{cast::AsArray, types::*};
use std::sync::Arc;
use trk_core::{RunId, ViewMode, api::*, ingest::MetricRef};
use trk_store::{
    Mode, Store, StoreConfig,
    seed::{self, HERO, PARENT, PROJECT, SeedConfig},
    testing::PgSchema,
};

async fn hits(store: &Arc<Store>, run: RunId, view: ViewName, test: Test) -> usize {
    let q = QueryRequest { view, test: Some(test), limit: Some(MAX_FIND), ..QueryRequest::new(QueryKind::Find) };
    store.query(run, &q).await.unwrap().1.batch.num_rows()
}

async fn check(store: Arc<Store>, cfg: SeedConfig) {
    let done = seed::marin(&store, cfg).await.unwrap();
    eprintln!("{done:?}");
    assert_eq!(done.runs, cfg.runs + 5);
    let project = store.project(PROJECT).await.unwrap().id;
    let hero = store.run(PROJECT, HERO).await.unwrap();
    let parent = store.run(PROJECT, PARENT).await.unwrap();

    // The table's counters are the engine's, and the engine finds exactly what was planted.
    let spike = Test::Spike(Spike::default());
    assert_eq!((hero.spike_count, hero.nan_count), (3, 14));
    assert_eq!(hits(&store, hero.id, ViewName::Lineage, spike).await, 3);
    // The abandoned attempt holds many more, and only `all_attempts` shows them.
    assert!(hits(&store, hero.id, ViewName::AllAttempts, Test::Nan).await > 1000);
    assert_eq!(hero.last_step, Some(cfg.steps));

    let detail = store.run_detail(hero.id).await.unwrap();
    assert_eq!(detail.metrics.len(), 3806 + 48);
    assert_eq!(detail.groups.iter().filter(|g| !g.key.contains("expert_counts")).count(), 257);
    assert_eq!(detail.parent.as_ref().unwrap().weights_averaged, 11);
    assert_eq!((detail.attempts.len(), detail.writers.len()), (6, 128));
    assert!(detail.attempts[3].abandoned_from.is_some());
    let kinds: Vec<&str> = detail.events.iter().map(|e| e.kind.as_str()).collect();
    assert_eq!(kinds.iter().filter(|k| **k == "rewind").count(), 1);
    assert_eq!(kinds.iter().filter(|k| **k == "fork").count(), 1);

    // Every step of every rank is there, once.
    let q = QueryRequest { metrics: vec![MetricRef::Name("train/loss".into())], ..QueryRequest::new(QueryKind::Bands) };
    let (r, a) = store.query(hero.id, &q).await.unwrap();
    assert_eq!(r.scope.view, ViewMode::Lineage);
    let counts = a.batch.column_by_name("count").unwrap().as_primitive::<Int64Type>().values().iter().sum::<i64>();
    assert_eq!(counts, (cfg.steps + 1) * 64);
    assert_eq!(a.path.as_str(), "pyramid_band");

    // Layer 31 towers over its group right before the rewind.
    let rewind = detail.events.iter().find(|e| e.kind == "rewind").unwrap().step.unwrap();
    let q = QueryRequest {
        groups: vec!["grad/norm/stacked_blocks.N.attn.w_o".into()],
        step_range: Some([rewind - 256, rewind]),
        max_buckets: 1,
        ..QueryRequest::new(QueryKind::Heatmap)
    };
    let b = store.query(hero.id, &q).await.unwrap().1.batch;
    let max = b.column_by_name("max").unwrap().as_primitive::<Float32Type>().values().to_vec();
    let layer = b.column_by_name("layer").unwrap().as_primitive::<Int32Type>().values().to_vec();
    let peak = |l: i32| max.iter().zip(&layer).filter(|(_, x)| **x == l).map(|(v, _)| *v).fold(0.0, f32::max);
    assert!((peak(31) - 14.82).abs() < 1e-5 && peak(30) < 2.5, "{} {}", peak(31), peak(30));

    // Two placement epochs, one logical answer: a dead expert stays dead, the hot one stays hot.
    let q = QueryRequest {
        metrics: vec![MetricRef::Name("moe/layer_19/expert_counts".into())],
        ..QueryRequest::new(QueryKind::RoutingSum)
    };
    let a = store.query(hero.id, &q).await.unwrap().1;
    let count = a.batch.column_by_name("count").unwrap().as_primitive::<UInt64Type>().values().to_vec();
    let mean = count.iter().sum::<u64>() as f64 / 384.0;
    assert_eq!(count[102], 0);
    assert!((count[214] as f64 / mean - 4.81).abs() < 0.05, "{}", count[214] as f64 / mean);
    let epochs = &a.metadata.iter().find(|(k, _)| k == "placement_epochs").unwrap().1;
    assert_eq!(epochs, &format!("[[{0},2],[{0},3],[{1},3]]", parent.id, hero.id));
    // The spans say where each epoch starts: at the top, at a restart, and at the fork.
    let spans = &a.metadata.iter().find(|(k, _)| k == "placement_spans").unwrap().1;
    let spans: Vec<(i64, i64, u32)> = serde_json::from_str(spans).unwrap();
    assert_eq!(
        spans.iter().map(|s| (s.1, s.2)).collect::<Vec<_>>(),
        [(parent.id.0, 2), (parent.id.0, 3), (hero.id.0, 3)]
    );
    let fork = detail.parent.as_ref().unwrap().link.fork_step;
    assert!(spans[0].0 == 0 && spans[0].0 < spans[1].0 && spans[1].0 < fork && spans[2].0 > fork, "{spans:?}");

    // Small runs carry the numbers a query over their own data gives.
    let q = RunsTableQuery { limit: Some(100_000), cols: Some("train/loss:lst".into()), ..RunsTableQuery::default() };
    let page = store.runs.query_runs_columns(project, &q).await.unwrap();
    assert_eq!(page.total, cfg.runs + 5);
    let id = page.batch.column_by_name("run_id").unwrap().as_primitive::<Int64Type>().values().to_vec();
    let of = |n: &str| page.batch.column_by_name(n).unwrap().as_primitive::<Int32Type>().values().to_vec();
    let (spikes, nans) = (of("spike_count"), of("nan_count"));
    let light: Vec<usize> = (0..id.len()).filter(|i| id[*i] > parent.id.0 + 4).collect();
    assert!(light.iter().any(|i| spikes[*i] > 0) && light.iter().any(|i| nans[*i] > 0));
    for i in light.into_iter().step_by(cfg.runs.div_ceil(150)) {
        let run = RunId(id[i]);
        let found =
            (hits(&store, run, ViewName::Lineage, spike).await, hits(&store, run, ViewName::Lineage, Test::Nan).await);
        assert_eq!(found, (spikes[i] as usize, nans[i] as usize), "run {run}");
    }

    // Seeding again changes nothing.
    assert!(seed::marin(&store, cfg).await.unwrap().skipped);
    let report = trk_store::check::integrity(&store).await.unwrap();
    assert!(report.problems.is_empty(), "{:?}", report.problems);
}

#[tokio::test(flavor = "multi_thread")]
async fn file_mode_seeds_a_queryable_project() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(StoreConfig::new(Mode::File, dir.path())).await.unwrap();
    check(store, SeedConfig { runs: 600, steps: 65_536 }).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn postgres_mode_seeds_a_queryable_project() {
    let Some(pg) = PgSchema::new("seed").await else { return };
    let dir = tempfile::tempdir().unwrap();
    let cfg = StoreConfig {
        database_url: pg.url.clone(),
        database_schema: Some(pg.schema.clone()),
        ..StoreConfig::new(Mode::Local, dir.path())
    };
    let store = Store::open(cfg.clone()).await.unwrap();
    check(store.clone(), SeedConfig { runs: 300, steps: 32_768 }).await;
    drop(store);
    // A restart reads the same project back from the database.
    let store = Store::open(StoreConfig { read_only: true, ..cfg }).await.unwrap();
    assert_eq!(store.run(PROJECT, HERO).await.unwrap().nan_count, 14);
    drop(store);
    pg.close().await;
}
