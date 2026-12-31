//! Scenarios with answers worked out by hand, each in both storage modes.

use arrow_array::{Array, cast::AsArray, types::*};
use std::{path::Path, sync::Arc, time::Instant};
use trk_core::{
    AttemptSpec, Counts, Error, FixedCountsBatch, FixedCountsSeries, GlobalAttemptId, MetricSpec, NULL, ProjectId,
    RunId, ScalarColumns, SchemaOrPlacementSpec, WriterSpec,
    api::*,
    frame::{self, Key},
    ingest::MetricRef,
};
use trk_store::{Answer, Mode, Store, StoreConfig, testing::PgSchema};

struct Env {
    dir: tempfile::TempDir,
    pg: Option<PgSchema>,
}

impl Env {
    fn config(&self) -> StoreConfig {
        let mode = if self.pg.is_some() { Mode::Local } else { Mode::File };
        let mut cfg = StoreConfig { background: false, ..StoreConfig::new(mode, self.dir.path()) };
        if let Some(pg) = &self.pg {
            cfg.database_url = pg.url.clone();
            cfg.database_schema = Some(pg.schema.clone());
        }
        cfg
    }
    async fn open(&self) -> Arc<Store> {
        Store::open(self.config()).await.unwrap()
    }
    fn wal(&self) -> std::path::PathBuf {
        let files = std::fs::read_dir(self.dir.path().join("wal")).unwrap();
        files.map(|f| f.unwrap().path()).max().unwrap()
    }
}

/// Runs a scenario in file mode and, with Postgres at hand, in local mode.
macro_rules! both_modes {
    ($name:ident, $env:ident, $body:block) => {
        #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
        async fn $name() {
            async fn scenario($env: Env) -> Env {
                $body
                $env
            }
            scenario(Env { dir: tempfile::tempdir().unwrap(), pg: None }).await;
            if let Some(pg) = PgSchema::new(stringify!($name)).await {
                let env = scenario(Env { dir: tempfile::tempdir().unwrap(), pg: Some(pg) }).await;
                env.pg.unwrap().close().await;
            }
        }
    };
}

/// One run with ranks and a few metrics.
struct Lab {
    store: Arc<Store>,
    project: ProjectId,
    run: RunId,
    attempt: i32,
    ranks: Vec<i32>,
    loss: i32,
}

impl Lab {
    async fn new(store: Arc<Store>, ranks: i32) -> Self {
        let project = store.runs.ensure_project("local", "lab").await.unwrap().id;
        let loss = store.runs.intern_metrics(project, &[MetricSpec::scalar("loss")]).await.unwrap()[0].id.0;
        let mut lab = Self { store, project, run: RunId(0), attempt: 0, ranks: vec![], loss };
        lab.run = lab.child("base", None).await;
        lab.attempt = lab.attempt(lab.run, None).await;
        lab.ranks = lab.writers(lab.run, ranks).await;
        lab
    }
    async fn child(&self, name: &str, fork: Option<(&str, i64)>) -> RunId {
        let history_parent = fork.map(|(parent, step)| ForkSpec {
            parent_run: parent.into(),
            fork_step_inclusive: step,
            pinned_snapshot: None,
        });
        let new = CreateRun { name: name.into(), history_parent, ..CreateRun::default() };
        RunId(self.store.create_run(self.project, new).await.unwrap().run_id)
    }
    async fn attempt(&self, run: RunId, resume_step: Option<i64>) -> i32 {
        let spec = AttemptSpec { resume_step, ..AttemptSpec::default() };
        self.store.create_attempt(run, spec).await.unwrap().attempt_id
    }
    async fn writers(&self, run: RunId, n: i32) -> Vec<i32> {
        let mut out = vec![];
        for rank in 0..n {
            let spec = WriterSpec { label: format!("r{rank}"), rank: Some(rank), ..WriterSpec::default() };
            out.push(self.store.runs.register_writer(run, &spec).await.unwrap().id.0);
        }
        out
    }
    async fn log(&self, key: Key, points: impl IntoIterator<Item = (i64, f64)>) -> trk_core::Result<i64> {
        self.log_to(self.run, key, points).await
    }
    async fn log_to(
        &self,
        run: RunId,
        key: Key,
        points: impl IntoIterator<Item = (i64, f64)>,
    ) -> trk_core::Result<i64> {
        let mut c = ScalarColumns::default();
        points.into_iter().for_each(|(s, v)| c.push(self.loss, Some(s), None, None, v));
        Ok(self.store.append_columns(self.project, run, key, c, FixedCountsBatch::default()).await?.snapshot)
    }
    fn key(&self, rank: usize, seq: i64) -> Key {
        Key { attempt: self.attempt, writer: self.ranks[rank], seq }
    }
    async fn ask(&self, run: RunId, q: QueryRequest) -> Answer {
        self.store.query(run, &q).await.unwrap().1
    }
    /// `(step, value)` of every visible sample.
    async fn samples(
        &self,
        run: RunId,
        view: ViewName,
        attempt: Option<i32>,
        snapshot: Option<i64>,
    ) -> Vec<(i64, f64)> {
        let mut q = self.request(QueryKind::Scan);
        (q.view, q.attempt, q.snapshot) = (view, attempt.map(GlobalAttemptId), snapshot);
        let b = self.ask(run, q).await.batch;
        let step = b.column_by_name("step").unwrap().as_primitive::<Int64Type>();
        let value = b.column_by_name("value").unwrap().as_primitive::<Float64Type>();
        (0..b.num_rows()).map(|i| (step.value(i), if value.is_null(i) { f64::NAN } else { value.value(i) })).collect()
    }
    async fn lineage(&self, run: RunId) -> Vec<(i64, f64)> {
        self.samples(run, ViewName::Lineage, None, None).await
    }
    fn request(&self, kind: QueryKind) -> QueryRequest {
        QueryRequest { metrics: vec![MetricRef::Id(self.loss)], ..QueryRequest::new(kind) }
    }
    async fn find(&self, test: Test) -> Vec<(i64, f64)> {
        let q = QueryRequest { test: Some(test), ..self.request(QueryKind::Find) };
        let b = self.ask(self.run, q).await.batch;
        let step = b.column_by_name("step").unwrap().as_primitive::<Int64Type>();
        let nan = b.column_by_name("is_nan").unwrap().as_boolean();
        let value = b.column_by_name("value").unwrap().as_primitive::<Float64Type>();
        (0..b.num_rows()).map(|i| (step.value(i), if nan.value(i) { f64::NAN } else { value.value(i) })).collect()
    }
}

fn line(range: std::ops::Range<i64>, value: f64) -> Vec<(i64, f64)> {
    range.map(|s| (s, value)).collect()
}

both_modes!(acknowledged_batches_survive_a_crash, env, {
    let before = {
        let lab = Lab::new(env.open().await, 2).await;
        lab.log(lab.key(0, 1), line(0..500, 1.0)).await.unwrap();
        lab.log(lab.key(1, 1), line(0..500, 2.0)).await.unwrap();
        lab.store.seal(lab.run).await.unwrap();
        lab.log(lab.key(0, 2), line(500..800, 3.0)).await.unwrap();
        // Dropped without closing, as a killed process would leave it.
        lab.lineage(lab.run).await
    };
    assert_eq!(before.len(), 1300);
    // The crash tore a write that was never acknowledged.
    let mut wal = std::fs::OpenOptions::new().append(true).open(env.wal()).unwrap();
    std::io::Write::write_all(&mut wal, &[0x5a; 777]).unwrap();
    drop(wal);

    let store = env.open().await;
    let run = store.run("lab", "base").await.unwrap().id;
    let project = store.project("lab").await.unwrap().id;
    let graph = store.runs.graph(run).await.unwrap();
    let lab = Lab {
        project,
        run,
        attempt: graph.attempts[0].id.0,
        ranks: graph.writers.iter().map(|w| w.id.0).collect(),
        loss: 1,
        store,
    };
    assert_eq!(lab.lineage(run).await, before);
    // Receipts came back too: both the sealed and the replayed batch are recognized.
    let head = lab.store.metrics.head(run).await.unwrap();
    for (seq, lo, hi, v) in [(1, 0, 500, 1.0), (2, 500, 800, 3.0)] {
        lab.log(lab.key(0, seq), line(lo..hi, v)).await.unwrap();
    }
    assert_eq!(lab.store.metrics.head(run).await.unwrap(), head);
    assert_eq!(lab.lineage(run).await, before);
    // And new writes continue after the torn tail.
    lab.log(lab.key(0, 3), line(800..900, 4.0)).await.unwrap();
    drop(lab);
    let store = env.open().await;
    let q = QueryRequest { metrics: vec![MetricRef::Id(1)], ..QueryRequest::new(QueryKind::Scan) };
    assert_eq!(store.query(run, &q).await.unwrap().1.batch.num_rows(), 1400);
});

both_modes!(retries_are_idempotent_and_reuse_is_a_conflict, env, {
    let lab = Lab::new(env.open().await, 1).await;
    let first = lab.log(lab.key(0, 1), line(0..10, 1.0)).await.unwrap();
    assert_eq!(lab.log(lab.key(0, 1), line(0..10, 1.0)).await.unwrap(), first);
    assert!(matches!(lab.log(lab.key(0, 1), line(0..10, 9.0)).await, Err(Error::Conflict(_))));
    assert_eq!(lab.lineage(lab.run).await, line(0..10, 1.0));
    // The binary route recognizes a retry of the same bytes, whichever route came first.
    let mut c = ScalarColumns::default();
    c.push(lab.loss, Some(20), None, None, 5.0);
    let (bytes, _) = frame::encode(lab.key(0, 2), &c, &FixedCountsBatch::default());
    let a = lab.store.append_frame(lab.project, lab.run, bytes.clone().into()).await.unwrap();
    let b = lab.store.append_frame(lab.project, lab.run, bytes.into()).await.unwrap();
    assert!(!a.duplicate && b.duplicate && a.snapshot == b.snapshot);
    // Unknown attempts and writers are refused by name.
    let bad = [Key { attempt: 999, ..lab.key(0, 9) }, Key { writer: 999, ..lab.key(0, 9) }];
    for key in bad {
        assert!(matches!(lab.log(key, line(0..1, 0.0)).await, Err(Error::NotFound(_) | Error::Invalid(_))));
    }
});

both_modes!(late_corrections_win_before_any_filter, env, {
    let lab = Lab::new(env.open().await, 1).await;
    // Enough rows that the segment carries tiles.
    let bad = |s: i64| match s {
        4000 => f64::NAN,
        6000 => 99.0,
        _ => 1.0,
    };
    let old = lab.log(lab.key(0, 1), (0..10_000).map(|s| (s, bad(s)))).await.unwrap();
    lab.store.seal(lab.run).await.unwrap();
    assert!(lab.find(Test::Nan).await[0].1.is_nan());
    assert_eq!(lab.find(Test::Above { value: 50.0 }).await, [(6000, 99.0)]);

    lab.log(lab.key(0, 2), [(4000, 1.5), (6000, 1.5)]).await.unwrap();
    for sealed in [false, true] {
        if sealed {
            lab.store.seal(lab.run).await.unwrap();
        }
        assert_eq!(lab.find(Test::Nan).await, []);
        assert_eq!(lab.find(Test::Above { value: 50.0 }).await, []);
        assert_eq!(lab.find(Test::Above { value: 1.2 }).await, [(4000, 1.5), (6000, 1.5)]);
        // Buckets of 1024 come from tiles, except where the correction landed.
        let q = QueryRequest { max_buckets: 10, ..lab.request(QueryKind::Bands) };
        let b = lab.ask(lab.run, q).await.batch;
        let col = |n: &str| b.column_by_name(n).unwrap().as_primitive::<Int64Type>().values().to_vec();
        assert_eq!(col("nan_count"), [0; 10]);
        assert_eq!(col("count").iter().sum::<i64>(), 10_000);
        // These values fit f32, so an exact answer uses it.
        let max = b.column_by_name("max").unwrap().as_primitive::<Float32Type>().values().to_vec();
        assert_eq!(max, [1.0, 1.0, 1.0, 1.5, 1.0, 1.5, 1.0, 1.0, 1.0, 1.0]);
        // The pinned snapshot still shows what was visible then.
        let then = lab.samples(lab.run, ViewName::Lineage, None, Some(old)).await;
        assert!(then[4000].1.is_nan() && then[6000].1 == 99.0);
    }
    // Merging drops the superseded rows and says so.
    lab.store.metrics.compact(lab.run, 2).await.unwrap();
    assert_eq!(lab.find(Test::Nan).await, []);
    let q = QueryRequest { snapshot: Some(old), ..lab.request(QueryKind::Scan) };
    assert!(matches!(lab.store.query(lab.run, &q).await, Err(Error::SnapshotExpired { .. })));
});

both_modes!(forks_and_rewinds_meet_exactly_at_the_boundary, env, {
    let mut lab = Lab::new(env.open().await, 1).await;
    let (a1, w) = (lab.attempt, lab.ranks[0]);
    lab.log(lab.key(0, 1), line(0..100, 1.0)).await.unwrap();
    let pinned = lab.store.metrics.head(lab.run).await.unwrap();
    // The second attempt resumes at 60 and hides 60..100 of the first.
    let a2 = lab.attempt(lab.run, Some(60)).await;
    lab.attempt = a2;
    lab.log(lab.key(0, 2), line(60..80, 2.0)).await.unwrap();
    // A fork at step 70 inherits 70 itself; its own data starts at 71.
    let child = lab.child("child", Some(("base", 70))).await;
    let ca = lab.attempt(child, None).await;
    // Ranks register afresh in the child and still line up.
    let cw = lab.writers(child, 2).await[0];
    assert_ne!(cw, w);
    lab.log_to(child, Key { attempt: ca, writer: cw, seq: 1 }, line(71..90, 3.0)).await.unwrap();
    // The parent goes on after the fork; the child must never see it.
    lab.log(lab.key(0, 3), line(65..95, 9.0)).await.unwrap();

    let stitched = [line(0..60, 1.0), line(60..71, 2.0), line(71..90, 3.0)].concat();
    let parent = [line(0..60, 1.0), line(60..65, 2.0), line(65..95, 9.0)].concat();
    for stage in ["live", "sealed", "compacted"] {
        assert_eq!(lab.lineage(child).await, stitched, "{stage}");
        assert_eq!(lab.lineage(lab.run).await, parent, "{stage}");
        // One attempt alone ignores the rewind.
        assert_eq!(lab.samples(lab.run, ViewName::Execution, Some(a1), None).await, line(0..100, 1.0), "{stage}");
        assert_eq!(lab.samples(child, ViewName::Execution, Some(ca), None).await, line(71..90, 3.0), "{stage}");
        // Every attempt side by side: the ghost suffix is back, and the fork still ends at 70.
        let q = QueryRequest { view: ViewName::AllAttempts, max_buckets: 1024, ..lab.request(QueryKind::Chart) };
        let b = lab.ask(child, q).await.batch;
        let attempts = b.column_by_name("attempt").unwrap().as_primitive::<Int32Type>().values().to_vec();
        let n = |a: i32| attempts.iter().filter(|x| **x == a).count();
        assert_eq!((n(a1), n(a2), n(ca)), (71, 11, 19), "{stage}");
        // Before the second attempt existed, nothing was hidden.
        if stage != "compacted" {
            assert_eq!(lab.samples(lab.run, ViewName::Lineage, None, Some(pinned)).await, line(0..100, 1.0), "{stage}");
        }
        for run in [lab.run, child] {
            match stage {
                "live" => lab.store.metrics.seal(run).await.unwrap(),
                _ => lab.store.metrics.compact(run, 1).await.unwrap(),
            };
        }
    }
    let detail = lab.store.run_detail(child).await.unwrap();
    assert_eq!(detail.attempts.iter().map(|a| a.inherited).collect::<Vec<_>>(), [true, true, false]);
    assert_eq!(detail.attempts[0].abandoned_from, Some(60));
    // The parent cannot disappear under its fork.
    assert!(matches!(lab.store.runs.soft_delete_run(lab.run, false).await, Err(Error::Conflict(_))));
});

both_modes!(routing_totals_follow_experts_across_a_placement_change, env, {
    let lab = Lab::new(env.open().await, 2).await;
    let runs = &lab.store.runs;
    let metric = runs.intern_metrics(lab.project, &[MetricSpec::fixed_counts("moe/0/counts")]).await.unwrap()[0].id.0;
    let schema = runs.register_schema(lab.run, &SchemaOrPlacementSpec::Routing { experts: 4 }).await.unwrap();
    let logical = vec![2, 0, 3, 1];
    let moved =
        runs.register_schema(lab.run, &SchemaOrPlacementSpec::Placement { logical: logical.clone() }).await.unwrap();
    // Counts per logical expert; from step 1000 on they arrive in physical order.
    let truth = |s: i64, rank: i64| [s as u32, 1, (rank * 10) as u32, 4_000_000_000];
    for rank in 0..2 {
        let series = [(0, 0..1000), (moved, 1000..3000)].map(|(placement_id, steps)| {
            let physical = steps.clone().flat_map(|s| {
                let t = truth(s, rank);
                if placement_id == 0 { t } else { std::array::from_fn(|slot| t[logical[slot] as usize]) }
            });
            FixedCountsSeries {
                metric,
                schema_id: schema,
                placement_id,
                width: 4,
                times_ms: vec![NULL; steps.clone().count()],
                counts: Counts::U32(physical.collect()),
                steps: steps.collect(),
            }
        });
        let key = lab.key(rank as usize, 1);
        let counts = FixedCountsBatch { series: series.into() };
        lab.store.append_columns(lab.project, lab.run, key, ScalarColumns::default(), counts).await.unwrap();
    }
    for sealed in [false, true] {
        if sealed {
            lab.store.seal(lab.run).await.unwrap();
        }
        for (a, b) in [(0, 3000), (0, 1), (997, 1003), (255, 257), (300, 2801), (1000, 1512), (2999, 3000)] {
            let q = QueryRequest {
                metrics: vec![MetricRef::Id(metric)],
                step_range: Some([a, b]),
                ..QueryRequest::new(QueryKind::RoutingSum)
            };
            let batch = lab.ask(lab.run, q).await.batch;
            let got = batch.column_by_name("count").unwrap().as_primitive::<UInt64Type>().values().to_vec();
            let mut want = [0u64; 4];
            for (s, rank) in (a..b).flat_map(|s| [(s, 0), (s, 1)]) {
                want.iter_mut().zip(truth(s, rank)).for_each(|(w, t)| *w += u64::from(t));
            }
            assert_eq!(got, want, "{a}..{b}, sealed {sealed}");
            let steps = batch.column_by_name("observed_steps").unwrap().as_primitive::<Int64Type>().values().to_vec();
            assert_eq!(steps, [b - a; 4]);
        }
    }
});

both_modes!(a_missing_or_damaged_pyramid_is_rebuilt, env, {
    let lab = Lab::new(env.open().await, 2).await;
    for rank in 0..2 {
        lab.log(lab.key(rank, 1), (0..50_000).map(|s| (s, (s % 977) as f64 + rank as f64))).await.unwrap();
    }
    lab.store.seal(lab.run).await.unwrap();
    let bands = |lab: &Lab| QueryRequest { max_buckets: 200, ..lab.request(QueryKind::Bands) };
    let want = lab.ask(lab.run, bands(&lab)).await;
    let part = lab.store.runs.list_parts(lab.run).await.unwrap().remove(0);
    let side = env.dir.path().join("objects").join(part.sidecar.clone().unwrap());
    let side = if side.exists() { side } else { env.dir.path().join(part.sidecar.unwrap()) };
    let (mut lab, run) = (lab, 0);
    for damage in ["missing", "torn", "flipped"] {
        let good = std::fs::read(&side).unwrap_or_default();
        match damage {
            "missing" => std::fs::remove_file(&side).unwrap(),
            "torn" => std::fs::write(&side, &good[..good.len() / 2]).unwrap(),
            _ => {
                let mut bad = good.clone();
                let at = bad.len() - 40;
                bad[at] ^= 0xff;
                std::fs::write(&side, bad).unwrap();
            }
        }
        let Lab { store, .. } = lab;
        drop(store);
        lab = Lab {
            store: env.open().await,
            project: ProjectId(1),
            run: RunId(1),
            attempt: 1,
            ranks: vec![1, 2],
            loss: 1,
        };
        let got = lab.ask(lab.run, bands(&lab)).await;
        assert_eq!(got.batch, want.batch, "{damage} {run}");
        if !good.is_empty() {
            std::fs::write(&side, good).unwrap();
        }
    }
});

both_modes!(deleting_an_attempt_hides_it_everywhere, env, {
    let mut lab = Lab::new(env.open().await, 1).await;
    lab.log(lab.key(0, 1), line(0..100, 1.0)).await.unwrap();
    let first = lab.attempt;
    lab.attempt = lab.attempt(lab.run, Some(50)).await;
    lab.log(lab.key(0, 2), line(50..70, 2.0)).await.unwrap();
    let delete = |a: i32| {
        let store = lab.store.clone();
        let run = lab.run;
        async move { store.metrics.delete_attempt(run, GlobalAttemptId(a)).await }
    };
    delete(lab.attempt).await.unwrap();
    // The rewind is gone with the attempt that made it.
    assert_eq!(lab.lineage(lab.run).await, line(0..100, 1.0));
    assert!(lab.log(lab.key(0, 3), line(70..71, 2.0)).await.is_err());
    lab.store.seal(lab.run).await.unwrap();
    assert_eq!(lab.lineage(lab.run).await, line(0..100, 1.0));
    delete(first).await.unwrap();
    assert!(lab.lineage(lab.run).await.is_empty());
    let garbage = lab.store.garbage(std::time::Duration::ZERO).await.unwrap();
    assert!(!garbage.retired.is_empty());
});

both_modes!(readers_and_sealing_run_alongside_64_writers, env, {
    let lab = Arc::new(Lab::new(env.open().await, 64).await);
    let writing: Vec<_> = (0..64)
        .map(|rank| {
            let lab = lab.clone();
            tokio::spawn(async move {
                for seq in 1..=20 {
                    let lo = (seq - 1) * 50;
                    lab.log(lab.key(rank, seq), line(lo..lo + 50, rank as f64)).await.unwrap();
                }
            })
        })
        .collect();
    let mut last = 0;
    while !writing.iter().all(|w| w.is_finished()) {
        // Every answer is consistent: whole batches, and never fewer rows than the one before.
        let n = lab.lineage(lab.run).await.len();
        assert!(n % 50 == 0 && n >= last, "{n} after {last}");
        last = n;
        lab.store.seal(lab.run).await.unwrap();
    }
    for w in writing {
        w.await.unwrap();
    }
    assert_eq!(lab.lineage(lab.run).await.len(), 64_000);
    let stats = lab.store.metrics.stats();
    assert_eq!((stats.batches, stats.points), (1280, 64_000));
});

both_modes!(a_read_only_store_neither_locks_nor_writes, env, {
    let lab = Lab::new(env.open().await, 1).await;
    lab.log(lab.key(0, 1), line(0..100, 1.0)).await.unwrap();
    lab.store.seal(lab.run).await.unwrap();
    assert!(matches!(Store::open(env.config()).await, Err(Error::Conflict(_) | Error::Busy(_))));
    let ro = Store::open(StoreConfig { read_only: true, ..env.config() }).await.unwrap();
    assert_eq!(ro.query(lab.run, &lab.request(QueryKind::Scan)).await.unwrap().1.batch.num_rows(), 100);
    assert!(ro.runs.ensure_project("local", "other").await.is_err());
    // The writer was not disturbed.
    lab.log(lab.key(0, 2), line(100..200, 1.0)).await.unwrap();
    // Another mode refuses the directory instead of misreading it.
    drop(ro);
    let Lab { store, .. } = lab;
    drop(store);
    let other = if env.pg.is_some() { Mode::File } else { Mode::Local };
    assert!(Store::open(StoreConfig { mode: other, ..env.config() }).await.is_err());
});

both_modes!(ten_thousand_runs_filter_and_sort_from_memory, env, {
    use trk_core::{RunRecordV4, RunState, SummaryValues};
    use trk_store::catalog::Op;
    let store = env.open().await;
    let project = store.runs.ensure_project("local", "many").await.unwrap().id;
    let ids = store.runs.reserve(trk_store::IdKind::Run, 10_000).await.unwrap();
    let now = trk_store::now_ms();
    let ops = (0..10_000).map(|i| {
        let mut r = RunRecordV4 {
            id: RunId(ids + i),
            project,
            name: format!("sweep-{i:05}"),
            state: if i % 5 == 0 { RunState::Crashed } else { RunState::Finished },
            version: 1,
            config: serde_json::json!({"lr": 1e-5 * (i % 100) as f64, "arch": if i % 2 == 0 { "moe" } else { "dense" }}),
            created_at: now - i,
            updated_at: now,
            ..RunRecordV4::default()
        };
        let loss = 2.0 + ((i * 7919) % 10_000) as f64 / 10_000.0;
        r.summary.insert("train/loss".into(), SummaryValues { lst: Some(loss), ..SummaryValues::default() });
        Op::Run(Box::new(r))
    });
    store.runs.import(ops.collect()).await.unwrap();
    let q = RunsTableQuery {
        filter: "state:crashed lr<=5e-4 train/loss<2.5".into(),
        sort: Some("train/loss:asc".into()),
        limit: Some(50),
        cols: Some("lr,train/loss".into()),
        ..RunsTableQuery::default()
    };
    let expected =
        (0..10_000i64).filter(|i| i % 5 == 0 && 1e-5 * (i % 100) as f64 <= 5e-4 && (i * 7919) % 10_000 < 5000).count();
    store.runs.query_runs_columns(project, &q).await.unwrap();
    let mut took: Vec<_> = vec![];
    for _ in 0..20 {
        let start = Instant::now();
        let page = store.runs.query_runs_columns(project, &q).await.unwrap();
        took.push(start.elapsed());
        assert_eq!((page.total, page.matched, page.batch.num_rows()), (10_000, expected, 50));
        assert!(page.next_cursor.is_some());
    }
    took.sort();
    eprintln!("10k runs: filter + sort + page, median {:?}", took[10]);
    // Generous, because tests share the machine; the median is far below it in release builds.
    assert!(took[10].as_millis() < if cfg!(debug_assertions) { 500 } else { 50 }, "{:?}", took[10]);
});

#[tokio::test]
async fn cluster_mode_says_what_is_missing() {
    let e = Store::open(StoreConfig::new(Mode::Cluster, Path::new("/nonexistent"))).await.err().unwrap();
    assert_eq!(e.http_status(), 501);
}
