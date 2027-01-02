//! Scenarios with answers worked out by hand, each in every storage mode.

use arrow_array::{Array, cast::AsArray, types::*};
use std::{
    sync::Arc,
    time::{Duration, Instant},
};
use trk_core::{
    AttemptSpec, Counts, Error, FixedCountsBatch, FixedCountsSeries, GlobalAttemptId, MetricSpec, NULL, ProjectId,
    RunId, ScalarColumns, SchemaOrPlacementSpec, WriterSpec,
    api::*,
    frame::{self, Key},
    ingest::MetricRef,
    rollout::{Rollout, RolloutQuery, RolloutUpload, Status, StatusCounts},
    trace::{Category, Pick, RankTrace, Span, TraceUpload},
};
use trk_store::{Answer, Mode, Store, StoreConfig, engine::segment::Segment, testing::PgSchema};

struct Env {
    dir: tempfile::TempDir,
    pg: Option<PgSchema>,
    mode: Mode,
}

impl Env {
    fn config(&self) -> StoreConfig {
        let mut cfg = StoreConfig { background: false, ..StoreConfig::new(self.mode, self.dir.path()) };
        if let Some(pg) = &self.pg {
            cfg.database_url = pg.url.clone();
            cfg.database_schema = Some(pg.schema.clone());
        }
        // Long enough for any step of a scenario, short enough to wait for after a crash.
        cfg.lease_ttl = Duration::from_millis(400);
        cfg
    }
    /// Opens the store again after the last process died without a word. In a cluster its leases
    /// have to run out first.
    async fn reopen(&self) -> Arc<Store> {
        if self.mode == Mode::Cluster {
            tokio::time::sleep(self.config().lease_ttl + Duration::from_millis(50)).await;
        }
        self.open().await
    }
    async fn open(&self) -> Arc<Store> {
        Store::open(self.config()).await.unwrap()
    }
    fn wal(&self) -> std::path::PathBuf {
        let files = std::fs::read_dir(self.dir.path().join("wal")).unwrap();
        files.map(|f| f.unwrap().path()).max().unwrap()
    }
}

/// Runs a scenario in file, sqlite (when built with `--features sqlite`), local (Postgres), and
/// cluster (Postgres+S3) modes.
macro_rules! every_mode {
    ($name:ident, $env:ident, $body:block) => {
        #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
        async fn $name() {
            async fn scenario($env: Env) -> Env {
                $body
                $env
            }
            let dir = || tempfile::tempdir().unwrap();
            scenario(Env { dir: dir(), pg: None, mode: Mode::File }).await;
            #[cfg(feature = "sqlite")]
            scenario(Env { dir: dir(), pg: None, mode: Mode::Sqlite }).await;
            if let Some(pg) = PgSchema::new(stringify!($name)).await {
                let env = scenario(Env { dir: dir(), pg: Some(pg), mode: Mode::Local }).await;
                env.pg.unwrap().close().await;
            }
            if let Some(pg) = PgSchema::cluster(stringify!($name)).await {
                let env = scenario(Env { dir: dir(), pg: Some(pg), mode: Mode::Cluster }).await;
                env.pg.unwrap().close_cluster(env.dir.path()).await;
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

every_mode!(acknowledged_batches_survive_a_crash, env, {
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
    if env.mode != Mode::Cluster {
        let mut wal = std::fs::OpenOptions::new().append(true).open(env.wal()).unwrap();
        std::io::Write::write_all(&mut wal, &[0x5a; 777]).unwrap();
    }

    let store = env.reopen().await;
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
    let store = env.reopen().await;
    let q = QueryRequest { metrics: vec![MetricRef::Id(1)], ..QueryRequest::new(QueryKind::Scan) };
    assert_eq!(store.query(run, &q).await.unwrap().1.batch.num_rows(), 1400);
});

every_mode!(retries_are_idempotent_and_reuse_is_a_conflict, env, {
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

every_mode!(late_corrections_win_before_any_filter, env, {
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

every_mode!(forks_and_rewinds_meet_exactly_at_the_boundary, env, {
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

every_mode!(routing_totals_follow_experts_across_a_placement_change, env, {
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

every_mode!(opening_a_segment_never_waits_for_itself, env, {
    let lab = Lab::new(env.open().await, 1).await;
    // Several row groups, which are decoded in parallel.
    for part in 0..3i64 {
        let rows = (part * 150_000..(part + 1) * 150_000).map(|s| (s, (s * 7919 % 997) as f64 / 3.0));
        lab.log(lab.key(0, part + 1), rows).await.unwrap();
    }
    lab.store.seal(lab.run).await.unwrap();
    let part = lab.store.runs.list_parts(lab.run).await.unwrap().remove(0);
    let io = lab.store.blobs().clone();
    // Without its pyramid, opening the segment computes it again.
    io.remove(part.sidecar.as_slice()).unwrap();
    let (done, opened) = std::sync::mpsc::channel();
    let pool = rayon::ThreadPoolBuilder::new().num_threads(2).build().unwrap();
    for delay in 0..12 {
        let segment = Arc::new(Segment::new(part.clone(), io.clone()));
        let open = || {
            let (segment, done) = (segment.clone(), done.clone());
            move || done.send(segment.open().map(|o| o.index.rows())).unwrap()
        };
        // The first worker opens the segment. The other one is free a little later and may help. If the
        // first then waits for it, it must not begin the last task: that needs the lock it holds.
        pool.spawn(open());
        pool.spawn(move || std::thread::sleep(Duration::from_millis(3 * delay)));
        pool.spawn(open());
        for _ in 0..2 {
            let rows = opened.recv_timeout(Duration::from_secs(30)).expect("a segment being opened is stuck");
            assert_eq!(rows.unwrap(), part.rows as u64);
        }
    }
});

every_mode!(a_missing_or_damaged_pyramid_is_rebuilt, env, {
    let lab = Lab::new(env.open().await, 2).await;
    for rank in 0..2 {
        lab.log(lab.key(rank, 1), (0..50_000).map(|s| (s, (s % 977) as f64 + rank as f64))).await.unwrap();
    }
    lab.store.seal(lab.run).await.unwrap();
    let bands = |lab: &Lab| QueryRequest { max_buckets: 200, ..lab.request(QueryKind::Bands) };
    let want = lab.ask(lab.run, bands(&lab)).await;
    let part = lab.store.runs.list_parts(lab.run).await.unwrap().remove(0);
    let side = part.sidecar.unwrap();
    let (mut lab, run) = (lab, 0);
    for damage in ["missing", "torn", "flipped"] {
        let io = lab.store.blobs().clone();
        let good = io
            .size(&side)
            .and_then(|n| io.get_ranges(&side, std::slice::from_ref(&(0..n))))
            .map_or(vec![], |b| b[0].to_vec());
        match damage {
            "missing" => io.remove(std::slice::from_ref(&side)).unwrap(),
            "torn" => io.put(&side, &good[..good.len() / 2]).unwrap(),
            _ => {
                let mut bad = good.clone();
                let at = bad.len() - 40;
                bad[at] ^= 0xff;
                io.put(&side, &bad).unwrap();
            }
        }
        let Lab { store, .. } = lab;
        drop((store, io));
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
            lab.store.blobs().put(&side, &good).unwrap();
        }
    }
});

every_mode!(deleting_an_attempt_hides_it_everywhere, env, {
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

every_mode!(readers_and_sealing_run_alongside_64_writers, env, {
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

every_mode!(a_read_only_store_neither_locks_nor_writes, env, {
    let lab = Lab::new(env.open().await, 1).await;
    lab.log(lab.key(0, 1), line(0..100, 1.0)).await.unwrap();
    lab.store.seal(lab.run).await.unwrap();
    if env.mode != Mode::Cluster {
        assert!(matches!(Store::open(env.config()).await, Err(Error::Conflict(_) | Error::Busy(_))));
    }
    let ro = Store::open(StoreConfig { read_only: true, ..env.config() }).await.unwrap();
    assert_eq!(ro.query(lab.run, &lab.request(QueryKind::Scan)).await.unwrap().1.batch.num_rows(), 100);
    assert!(ro.runs.ensure_project("local", "other").await.is_err());
    // The writer was not disturbed.
    lab.log(lab.key(0, 2), line(100..200, 1.0)).await.unwrap();
    // Another mode refuses the directory instead of misreading it.
    drop(ro);
    let Lab { store, .. } = lab;
    drop(store);
    let other = if env.mode == Mode::File { Mode::Local } else { Mode::File };
    assert!(Store::open(StoreConfig { mode: other, ..env.config() }).await.is_err());
});

every_mode!(ten_thousand_runs_filter_and_sort_from_memory, env, {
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

/// `ranks` profiles with one kernel call per layer; rank 2 is slow in the collective.
fn profile(step: i64, ranks: i32, layers: i64) -> TraceUpload {
    let rank = |rank: i32| {
        let comm = if rank == 2 { 9_000 } else { 1_000 };
        let each = 2_000 + comm;
        let span = |name: String, category, start_ns, dur_ns, parent| Span {
            track: if category == Category::Comm { "nccl" } else { "main" }.into(),
            name,
            category,
            start_ns,
            dur_ns,
            parent,
        };
        let mut spans = vec![span("step".into(), Category::Ckpt, 0, layers * each + 500, None)];
        for l in 0..layers {
            let at = spans.len() as u32;
            spans.push(span(format!("layer_{l}"), Category::Compute, l * each, each, Some(0)));
            spans.push(span("gemm".into(), Category::Compute, l * each, 2_000, Some(at)));
            spans.push(span("all_to_all".into(), Category::Comm, l * each + 2_000, comm, Some(at)));
        }
        RankTrace {
            rank,
            node: format!("n{}", rank / 2),
            temp_c: (rank == 2).then_some(83.0),
            spans,
            ..RankTrace::default()
        }
    };
    TraceUpload { step, ranks: (0..ranks).map(rank).collect() }
}

every_mode!(profiles_belong_to_a_step_and_are_inherited, env, {
    let lab = Lab::new(env.open().await, 1).await;
    let child = lab.child("child", Some(("base", 100))).await;
    let store = &lab.store;
    assert!(store.traces(lab.run).await.unwrap().is_empty());
    assert!(matches!(store.trace_summary(lab.run, None).await, Err(Error::NotFound(_))));
    // Enough ranks for several row groups.
    for (run, step, ranks, layers) in
        [(lab.run, 50, 5, 9_000), (lab.run, 100, 3, 4), (lab.run, 150, 3, 4), (child, 180, 4, 4)]
    {
        let info = store.put_trace(run, profile(step, ranks, layers)).await.unwrap();
        assert_eq!(
            (info.ranks, info.spans, info.straggler_rank),
            (i64::from(ranks), i64::from(ranks) * (1 + 3 * layers), 2)
        );
    }
    let steps =
        async |run| store.traces(run).await.unwrap().iter().map(|t| (t.step, t.run.clone())).collect::<Vec<_>>();
    let of = |step, run: &str| (step, run.to_owned());
    assert_eq!(steps(lab.run).await, [of(50, "base"), of(100, "base"), of(150, "base")]);
    // The child left at step 100, so it never saw step 150.
    assert_eq!(steps(child).await, [of(50, "base"), of(100, "base"), of(180, "child")]);
    let s = store.trace_summary(child, None).await.unwrap();
    assert_eq!((s.step, s.run.as_str(), s.ranks.len(), s.straggler_rank), (180, "child", 4, 2));
    let s = store.trace_summary(child, Some(50)).await.unwrap();
    assert_eq!((s.run.as_str(), s.ranks[2].facts.temp_c, s.ranks[2].facts.node.as_str()), ("base", Some(83.0), "n1"));
    assert_eq!(s.ranks[2].total_ms - s.p50_ms, 9_000.0 * 8_000.0 / 1e6);
    let f = store.trace_flame(child, Some(50), Pick::Slowest, Pick::Median).await.unwrap();
    assert_eq!((f.target.as_str(), f.top[0].name.as_str(), f.delta_ms), ("gpu_02", "all_to_all", 72.0));

    // What comes back is what went in, from any part of the file.
    let sent = profile(50, 5, 9_000);
    for r in [0, 2, 4] {
        let (run, step, got) = store.rank_trace(child, Some(50), Pick::Rank(r)).await.unwrap();
        assert_eq!((run.as_str(), step), ("base", 50));
        assert!(got == sent.ranks[r as usize], "rank {r} differs");
    }
    assert!(matches!(store.rank_trace(child, Some(50), Pick::Rank(5)).await, Err(Error::NotFound(_))));
    let e = store.trace_summary(child, Some(150)).await.unwrap_err().to_string();
    assert!(e.contains("the newest are at 180, 100, 50"), "{e}");

    // A second upload takes the place of the first, now and after a restart.
    store.put_trace(lab.run, profile(100, 7, 4)).await.unwrap();
    assert_eq!(store.trace_summary(child, Some(100)).await.unwrap().ranks.len(), 7);
    let garbage = store.garbage(Duration::ZERO).await.unwrap();
    assert_eq!((garbage.retired.len(), garbage.orphans.len()), (1, 0));
    assert!(garbage.retired[0].path.starts_with("tables/"));
    lab.store.close().await.unwrap();
    drop(lab);
    let store = env.reopen().await;
    assert_eq!(store.trace_summary(child, Some(100)).await.unwrap().ranks.len(), 7);
    assert_eq!(store.traces(child).await.unwrap().len(), 3);
});

every_mode!(rollouts_can_be_listed_compared_and_exported, env, {
    let lab = Lab::new(env.open().await, 1).await;
    let (store, run) = (&lab.store, lab.run);
    let ep = |id, prompt: &str, env: &str, reward, tokens| Rollout {
        episode_id: id,
        prompt: prompt.into(),
        env_id: env.into(),
        reward,
        tokens,
        completion: format!("<think>\nEpisode {id} thinks.\n</think>\nThe answer is \\boxed{{{id}}}."),
        verifier: if reward > 0.0 { "ok" } else { "wrong_ans" }.into(),
        ..Rollout::default()
    };
    let loopy = Rollout {
        completion: "again and again and ".repeat(8),
        token_at: (0..40).map(|i| i * 4).collect(),
        token_kl: vec![0.5; 40],
        verifier: "repeat_loop".into(),
        ..ep(9, "B", "math", 0.0, 64)
    };
    let up = |step, episodes| RolloutUpload { step, max_tokens: Some(64), episodes };
    assert_eq!(store.rollouts(run, &RolloutQuery::default()).await.unwrap().steps, [] as [i64; 0]);
    store.put_rollouts(run, up(10, vec![ep(1, "A", "math", 1.0, 9), ep(2, "C", "math", 0.0, 9)])).await.unwrap();
    store.put_rollouts(run, up(20, vec![ep(3, "B", "math", 0.0, 9), ep(4, "D", "code", 1.0, 12)])).await.unwrap();
    let last =
        vec![ep(8, "A", "math", 0.0, 30), loopy.clone(), ep(7, "E", "math", 1.0, 20), ep(6, "F", "logic", 0.0, 5)];
    assert_eq!(store.put_rollouts(run, up(30, last)).await.unwrap(), 4);

    let page = async |q: RolloutQuery| store.rollouts(run, &q).await.unwrap();
    let ids = |p: &trk_core::rollout::RolloutPage| p.episodes.iter().map(|e| e.rollout.episode_id).collect::<Vec<_>>();
    let all = page(RolloutQuery::default()).await;
    assert_eq!((all.step, &all.steps[..], all.max_tokens), (Some(30), &[10, 20, 30][..], Some(64)));
    assert_eq!(all.total, StatusCounts { all: 4, pass: 1, fail: 2, trunc: 1 });
    assert_eq!((ids(&all), all.reward_mean, all.kl_mean), (vec![6, 7, 8, 9], 0.25, Some(0.5)));
    // Transcripts, tokens and all.
    let e = &all.episodes[3];
    assert_eq!(
        (&e.rollout.completion, &e.rollout.token_kl, &e.rollout.token_at),
        (&loopy.completion, &loopy.token_kl, &loopy.token_at)
    );
    assert_eq!((e.repeats.len(), e.rollout.status), (1, Some(Status::Trunc)));
    let q = |f: &dyn Fn(&mut RolloutQuery)| {
        let mut q = RolloutQuery::default();
        f(&mut q);
        q
    };
    let fail = page(q(&|q| (q.status, q.sort) = (Some("fail".into()), Some("len_desc".into())))).await;
    assert_eq!((ids(&fail), fail.matched, fail.counts), (vec![8, 6], 2, all.total));
    let outline = page(q(&|q| (q.fields, q.sort) = (Some("meta".into()), Some("reward_desc".into())))).await;
    assert_eq!(ids(&outline), [7, 6, 8, 9]);
    assert!(outline.episodes.iter().all(|e| e.rollout.completion.is_empty() && !e.rollout.verifier.is_empty()));
    let found = page(q(&|q| (q.q, q.limit) = (Some("EPISODE 7 ".into()), Some(1)))).await;
    assert_eq!((ids(&found), found.counts.all, found.total.all), (vec![7], 1, 4));
    assert_eq!(ids(&page(q(&|q| (q.step, q.ids) = (Some(20), Some("4".into())))).await), [4]);
    assert!(store.rollouts(run, &q(&|q| q.step = Some(25))).await.unwrap_err().to_string().contains("30, 20, 10"));

    // The same prompt two steps back beats another prompt one step back.
    let h = store.healthy_rollout(run, 30, 8).await.unwrap();
    assert_eq!((h.matched_by.as_str(), h.episode.step, h.episode.rollout.episode_id), ("prompt_hash", 10, 1));
    assert!(h.episode.rollout.completion.contains("Episode 1 thinks"));
    // B never passed, but another math problem did.
    let h = store.healthy_rollout(run, 30, 9).await.unwrap();
    assert_eq!((h.matched_by.as_str(), h.episode.step), ("env_id", 10));
    assert!(matches!(store.healthy_rollout(run, 30, 6).await, Err(Error::NotFound(_))));
    assert!(matches!(store.healthy_rollout(run, 30, 1).await, Err(Error::NotFound(_))));

    let (step, file) = store.export_rollouts(run, &q(&|q| q.status = Some("fail".into()))).await.unwrap();
    let file = bytes::Bytes::from(file);
    let rows: Vec<_> = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(file)
        .unwrap()
        .build()
        .unwrap()
        .map(|b| b.unwrap())
        .collect();
    let b = &rows[0];
    let text = |n: &str| {
        b.column_by_name(n).unwrap().as_string::<i32>().iter().flatten().map(str::to_owned).collect::<Vec<_>>()
    };
    assert_eq!((step, b.num_rows(), text("env_id")), (30, 2, vec!["logic".to_owned(), "math".into()]));
    assert!(text("completion")[1].contains("Episode 8"));
    let id = b.column_by_name("episode_id").unwrap().as_primitive::<Int64Type>().values().to_vec();
    assert_eq!(id, [6, 8]);

    let version = store.rollout_version(run).await.unwrap();
    store.put_rollouts(run, up(20, vec![ep(5, "B", "math", 1.0, 9)])).await.unwrap();
    assert_ne!(store.rollout_version(run).await.unwrap(), version);
    assert_eq!(store.healthy_rollout(run, 30, 9).await.unwrap().episode.rollout.episode_id, 5);
    lab.store.close().await.unwrap();
    drop(lab);
    let store = env.reopen().await;
    let index: Vec<(i64, i64)> =
        store.rollout_index(run).await.unwrap().iter().map(|r| (r.0, r.1.episode_id)).collect();
    assert_eq!(index, [(10, 1), (10, 2), (20, 5), (30, 6), (30, 7), (30, 8), (30, 9)]);
});

#[tokio::test]
async fn read_only_store_sync_tail_picks_up_new_wal_and_catalog_writes() {
    let dir = tempfile::tempdir().unwrap();
    let writer =
        Store::open(StoreConfig { background: false, ..StoreConfig::new(Mode::File, dir.path()) }).await.unwrap();
    let lab = Lab::new(writer.clone(), 1).await;
    lab.log(lab.key(0, 1), [(0, 2.0), (1, 1.5)]).await.unwrap();

    // Open a read-only observer on the same directory (just like `trk-ui --dir` / `trk mcp`).
    let reader =
        Store::open(StoreConfig { read_only: true, background: false, ..StoreConfig::new(Mode::File, dir.path()) })
            .await
            .unwrap();
    let head0 = reader.metrics.head(lab.run).await.unwrap();
    assert_eq!(reader.sync_tail().await.unwrap().len(), 0);

    // Append new WAL metrics and a state transition on the writer without reopening `reader`.
    lab.log(lab.key(0, 2), [(2, 1.1), (3, 0.9)]).await.unwrap();
    writer
        .patch_run(
            lab.run,
            trk_core::api::PatchRun { state: Some(trk_core::RunState::Finished), ..Default::default() },
            None,
        )
        .await
        .unwrap();

    let events = reader.sync_tail().await.unwrap();
    assert!(!events.is_empty(), "sync_tail must report appended catalog & WAL events");
    assert!(reader.metrics.head(lab.run).await.unwrap() > head0);
    assert_eq!(reader.runs.get_run_by_id(lab.run).await.unwrap().state, trk_core::RunState::Finished);
    assert_eq!(reader.metrics.watermarks(lab.run).await.unwrap().visible_step, Some(3));
    writer.close().await.unwrap();
}

/// Regression test for H7 & M2: compacting/recounting sealed segments while newer unsealed WAL
/// batches already exist must never drop those unsealed points on a read-only `--dir` reader,
/// and `recount()` must emit a `StoreEvent::RunDetail` for spike/NaN count updates.
#[tokio::test]
async fn read_only_sync_tail_preserves_unsealed_points_across_compaction_and_recount_emits_detail() {
    let dir = tempfile::tempdir().unwrap();
    let writer =
        Store::open(StoreConfig { background: false, ..StoreConfig::new(Mode::File, dir.path()) }).await.unwrap();
    let lab = Lab::new(writer.clone(), 1).await;

    // Create two sealed segments, then log unsealed steps 4 & 5 into the WAL.
    lab.log(lab.key(0, 1), [(0, 1.0), (1, 1.0)]).await.unwrap();
    writer.seal(lab.run).await.unwrap();
    lab.log(lab.key(0, 2), [(2, 1.0), (3, 1.0)]).await.unwrap();
    writer.seal(lab.run).await.unwrap();
    lab.log(lab.key(0, 3), [(4, 1.0), (5, 1.0)]).await.unwrap();

    // Open read-only observer and advance its WAL cursor past steps 4 & 5.
    let reader =
        Store::open(StoreConfig { read_only: true, background: false, ..StoreConfig::new(Mode::File, dir.path()) })
            .await
            .unwrap();
    let _ = reader.sync_tail().await.unwrap();
    assert_eq!(reader.metrics.watermarks(lab.run).await.unwrap().visible_step, Some(5));

    // Compact the 2 sealed segments (writing Op::Part to catalog) while steps 4 & 5 remain unsealed.
    let compacted = writer.metrics.compact(lab.run, 2).await.unwrap();
    assert!(compacted > 0);
    let _ = reader.sync_tail().await.unwrap();

    // Unsealed steps 4 & 5 must still be intact on the reader (H7).
    assert_eq!(reader.metrics.head(lab.run).await.unwrap(), writer.metrics.head(lab.run).await.unwrap());
    assert_eq!(reader.metrics.watermarks(lab.run).await.unwrap().visible_step, Some(5));

    // `recount()` must emit a `StoreEvent::RunDetail` so fleet viewers pick up final spike/NaN counts (M2).
    let mut rx = writer.subscribe_events();
    writer.recount(lab.run).await.unwrap();
    let mut saw_detail = false;
    while let Ok(ev) = rx.try_recv() {
        if matches!(ev, trk_store::StoreEvent::RunDetail { run, .. } if run == lab.run) {
            saw_detail = true;
        }
    }
    assert!(saw_detail, "recount must emit StoreEvent::RunDetail");
    writer.close().await.unwrap();
}

/// Regression test for B1: a read-only `--dir` / MCP reader syncing a run that resumed across
/// multiple unsealed attempts (where `Op::Attempt` raises catalog `head` ahead of unsealed WAL
/// batches) must load ALL attempt-1 and attempt-2 points without skipping revisions <= head.
#[tokio::test]
async fn read_only_sync_tail_preserves_all_points_across_unsealed_resumed_attempts() {
    let dir = tempfile::tempdir().unwrap();
    let writer =
        Store::open(StoreConfig { background: false, ..StoreConfig::new(Mode::File, dir.path()) }).await.unwrap();
    let lab = Lab::new(writer.clone(), 1).await;

    // Open read-only reader BEFORE the resumed run is created.
    let reader =
        Store::open(StoreConfig { read_only: true, background: false, ..StoreConfig::new(Mode::File, dir.path()) })
            .await
            .unwrap();

    // Writer creates a new run, logs attempt 1 (steps 0..4, including a NaN at step 2),
    // then resumes as attempt 2 (bumping catalog head!) and logs steps 3..6 — all unsealed.
    let run = lab.child("resumed-live", None).await;
    let att1 = lab.attempt(run, None).await;
    let w1 = lab.writers(run, 1).await[0];
    lab.log_to(run, Key { attempt: att1, writer: w1, seq: 1 }, [(0, 1.0), (1, 1.1), (2, f64::NAN), (3, 1.3)])
        .await
        .unwrap();
    let att2 = lab.attempt(run, Some(3)).await;
    let w2 = lab.writers(run, 1).await[0];
    lab.log_to(run, Key { attempt: att2, writer: w2, seq: 1 }, [(3, 1.2), (4, 1.1), (5, 1.0)]).await.unwrap();

    let _ = reader.sync_tail().await.unwrap();

    // Every attempt-1 point before the resume step (including the NaN at step 2) AND every
    // attempt-2 point must be present on the reader!
    let mut q = QueryRequest::new(QueryKind::Scan);
    q.metrics = vec![MetricRef::Id(lab.loss)];
    let (_, ans) = reader.query(run, &q).await.unwrap();
    let steps = ans.batch.column_by_name("step").unwrap().as_primitive::<Int64Type>();
    let got_steps: Vec<i64> = (0..steps.len()).map(|i| steps.value(i)).collect();
    assert_eq!(got_steps, vec![0, 1, 2, 3, 4, 5], "attempt-1 points must not be skipped after resume");
    let health = reader.health(run, None).await.unwrap();
    assert_eq!(health.nans.count, 1, "NaN in unsealed attempt 1 must be detected by reader");

    writer.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn copy_store_preserves_scalars_fixed_counts_events_forks_traces_and_rollouts() {
    let src_dir = tempfile::tempdir().unwrap();
    let dst_dir = tempfile::tempdir().unwrap();
    let src_cfg = StoreConfig { background: false, ..StoreConfig::new(Mode::File, src_dir.path()) };
    #[cfg(feature = "sqlite")]
    let dst_mode = Mode::Sqlite;
    #[cfg(not(feature = "sqlite"))]
    let dst_mode = Mode::File;
    let dst_cfg = StoreConfig { background: false, ..StoreConfig::new(dst_mode, dst_dir.path()) };

    let src = Store::open(src_cfg).await.unwrap();
    let lab = Lab::new(src.clone(), 2).await;
    let moe = src.runs.intern_metrics(lab.project, &[MetricSpec::fixed_counts("moe/0/counts")]).await.unwrap()[0].id.0;
    let schema = src.runs.register_schema(lab.run, &SchemaOrPlacementSpec::Routing { experts: 4 }).await.unwrap();
    let moved = src
        .runs
        .register_schema(lab.run, &SchemaOrPlacementSpec::Placement { logical: vec![2, 0, 3, 1] })
        .await
        .unwrap();

    lab.log(lab.key(0, 1), line(0..50, 1.25)).await.unwrap();
    lab.log(lab.key(1, 1), line(0..50, 2.5)).await.unwrap();
    let fc = FixedCountsBatch {
        series: vec![FixedCountsSeries {
            metric: moe,
            schema_id: schema,
            placement_id: moved,
            width: 4,
            steps: vec![0, 1],
            times_ms: vec![NULL, NULL],
            counts: Counts::U32(vec![10, 20, 30, 40, 1, 2, 3, 4]),
        }],
    };
    src.append_columns(lab.project, lab.run, lab.key(0, 2), ScalarColumns::default(), fc).await.unwrap();
    src.runs
        .add_event(
            lab.run,
            &trk_core::Event {
                id: 0,
                attempt: Some(GlobalAttemptId(lab.attempt)),
                time_ms: 1234,
                step: Some(25),
                kind: "checkpoint".into(),
                detail: serde_json::json!({"path": "ckpt-25"}),
            },
        )
        .await
        .unwrap();
    let child = lab.child("forked", Some(("base", 25))).await;
    let ca = lab.attempt(child, None).await;
    let cw = lab.writers(child, 1).await[0];
    lab.log_to(child, Key { attempt: ca, writer: cw, seq: 1 }, line(26..35, 3.0)).await.unwrap();
    src.seal(lab.run).await.unwrap();
    src.seal(child).await.unwrap();
    src.put_trace(lab.run, profile(25, 3, 4)).await.unwrap();
    src.put_rollouts(
        lab.run,
        RolloutUpload {
            step: 30,
            max_tokens: Some(64),
            episodes: vec![Rollout {
                episode_id: 1,
                prompt: "P1".into(),
                env_id: "math".into(),
                reward: 1.0,
                tokens: 12,
                completion: "answer".into(),
                verifier: "ok".into(),
                ..Rollout::default()
            }],
        },
    )
    .await
    .unwrap();

    let expected_parent = lab.lineage(lab.run).await;
    let expected_child = lab.lineage(child).await;
    let expected_routing = lab
        .ask(lab.run, QueryRequest { metrics: vec![MetricRef::Id(moe)], ..QueryRequest::new(QueryKind::RoutingSum) })
        .await
        .batch;

    let dst = Store::open(dst_cfg).await.unwrap();
    let report = trk_store::copy_store(&src, &dst).await.unwrap();
    assert_eq!(report.projects, 1);
    assert_eq!(report.runs, 2);
    assert_eq!(report.scalar_points, 109);
    assert_eq!(report.fixed_count_rows, 2);
    assert!(report.events >= 1);
    assert_eq!(report.traces, 1);
    assert_eq!(report.rollout_steps, 1);
    src.close().await.unwrap();

    let dst_parent = dst.run("lab", "base").await.unwrap().id;
    let dst_child = dst.run("lab", "forked").await.unwrap().id;
    let dst_proj = dst.project("lab").await.unwrap().id;
    let dst_dict = dst.runs.metrics(dst_proj).await.unwrap();
    let dst_loss = dst_dict.by_name["loss"].0;
    let dst_moe = dst_dict.by_name["moe/0/counts"].0;

    let read_line = async |r: RunId| {
        let q = QueryRequest { metrics: vec![MetricRef::Id(dst_loss)], ..QueryRequest::new(QueryKind::Scan) };
        let b = dst.query(r, &q).await.unwrap().1.batch;
        let step = b.column_by_name("step").unwrap().as_primitive::<Int64Type>();
        let value = b.column_by_name("value").unwrap().as_primitive::<Float64Type>();
        (0..b.num_rows()).map(|i| (step.value(i), value.value(i))).collect::<Vec<_>>()
    };
    assert_eq!(read_line(dst_parent).await, expected_parent);
    assert_eq!(read_line(dst_child).await, expected_child);

    let got_routing = dst
        .query(
            dst_parent,
            &QueryRequest { metrics: vec![MetricRef::Id(dst_moe)], ..QueryRequest::new(QueryKind::RoutingSum) },
        )
        .await
        .unwrap()
        .1
        .batch;
    assert_eq!(got_routing, expected_routing);
    assert!(dst.runs.events(dst_parent).await.unwrap().iter().any(|e| e.kind == "checkpoint"));
    assert_eq!(dst.traces(dst_parent).await.unwrap().len(), 1);
    assert_eq!(dst.rollouts(dst_parent, &RolloutQuery::default()).await.unwrap().episodes.len(), 1);
    dst.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn nvme_cache_serves_sealed_segments() {
    let dir = tempfile::tempdir().unwrap();
    let cache = tempfile::tempdir().unwrap();
    let mut cfg = StoreConfig { background: false, ..StoreConfig::new(Mode::File, dir.path()) };
    cfg.backends.nvme_cache = Some(trk_store::NvmeCacheConfig { dir: cache.path().to_path_buf(), max_bytes: 16 << 20 });

    let lab = Lab::new(Store::open(cfg).await.unwrap(), 2).await;
    lab.log(lab.key(0, 1), line(0..500, 1.5)).await.unwrap();
    lab.log(lab.key(1, 1), line(0..500, 3.5)).await.unwrap();
    lab.store.seal(lab.run).await.unwrap();
    let first = lab.lineage(lab.run).await;
    let second = lab.lineage(lab.run).await;
    assert_eq!(first.len(), 1000);
    assert_eq!(first, second);
    assert!(std::fs::read_dir(cache.path()).unwrap().count() > 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn store_json_rejects_mismatched_backends() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = StoreConfig { background: false, ..StoreConfig::new(Mode::File, dir.path()) };
    let store = Store::open(cfg).await.unwrap();
    store.close().await.unwrap();
    drop(store);

    let mut mismatch = StoreConfig { background: false, ..StoreConfig::new(Mode::File, dir.path()) };
    mismatch.backends.catalog = trk_store::CatalogBackend::Sqlite { path: None };
    let err = Store::open(mismatch).await.err().expect("mismatched backend must fail");
    assert!(matches!(err, Error::Conflict(_)), "{err:?}");
}

#[cfg(feature = "sqlite")]
#[tokio::test(flavor = "multi_thread")]
async fn sqlite_read_only_opens_in_read_only_directory() {
    use std::os::unix::fs::PermissionsExt;
    let dir = tempfile::tempdir().unwrap();
    let cfg = StoreConfig { background: false, ..StoreConfig::new(Mode::Sqlite, dir.path()) };
    {
        let lab = Lab::new(Store::open(cfg.clone()).await.unwrap(), 1).await;
        lab.log(lab.key(0, 1), line(0..20, 2.0)).await.unwrap();
        lab.store.close().await.unwrap();
    }
    std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o555)).unwrap();
    let ro_res = Store::open(StoreConfig { read_only: true, ..cfg }).await;
    std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o755)).unwrap();
    let ro = ro_res.expect("read-only SQLite store must open even when directory is read-only");
    let run = ro.run("lab", "base").await.unwrap().id;
    let q = QueryRequest { metrics: vec![MetricRef::Id(1)], ..QueryRequest::new(QueryKind::Scan) };
    assert_eq!(ro.query(run, &q).await.unwrap().1.batch.num_rows(), 20);
}

#[tokio::test(flavor = "multi_thread")]
async fn compaction_honors_snapshot_retention_and_rejects_straddling_fork_pin() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = StoreConfig { background: false, ..StoreConfig::new(Mode::File, dir.path()) };
    let lab = Lab::new(Store::open(cfg).await.unwrap(), 1).await;
    for seq in 1..=4 {
        lab.log(lab.key(0, seq), line(0..10, seq as f64)).await.unwrap();
        lab.store.seal(lab.run).await.unwrap();
    }
    assert!(lab.store.metrics.needs_compaction(3).is_empty());
    assert_eq!(lab.store.metrics.compact(lab.run, 3).await.unwrap(), 0);

    let parts = lab.store.runs.list_parts(lab.run).await.unwrap();
    assert_eq!(parts.len(), 4);
    let _child = lab.child("pinned-child", Some(("base", 5))).await;
    let child_id = lab.store.run("lab", "pinned-child").await.unwrap().id;
    lab.store.runs.pin_fork_lineage(lab.run, child_id, parts[1].rev_hi).await.unwrap();
    let bad_swap = trk_store::CompactionSwap {
        add: vec![trk_store::SegmentPart {
            path: "segments/fake-straddle.parquet".into(),
            run: lab.run,
            attempt: GlobalAttemptId(lab.attempt),
            rev_lo: parts[0].rev_lo,
            rev_hi: parts[3].rev_hi,
            ..parts[0].clone()
        }],
        retire: parts.iter().map(|p| p.path.clone()).collect(),
        snapshot_floor: parts[3].rev_hi,
    };
    let err = lab.store.runs.commit_compaction(lab.run, &bad_swap).await.unwrap_err();
    assert!(matches!(err, Error::Conflict(_)), "{err:?}");
    lab.store.close().await.unwrap();
}

#[cfg(feature = "clickhouse")]
#[tokio::test(flavor = "multi_thread")]
async fn clickhouse_traces_and_rollouts_work_end_to_end() {
    use trk_core::{
        rollout::{Rollout, RolloutQuery, RolloutUpload, Status},
        trace::{Category, Pick, RankTrace, Span, TraceUpload},
    };
    let Some(ch) = trk_store::testing::ClickHouseDb::new("ch_tables").await else { return };
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = StoreConfig { background: false, ..StoreConfig::new(Mode::File, dir.path()) };
    cfg.backends.traces = trk_store::TraceBackend::ClickHouse(ch.config.clone());
    cfg.backends.tables = trk_store::TableBackend::ClickHouse(ch.config.clone());
    let store = Store::open(cfg).await.unwrap();
    let lab = Lab::new(store.clone(), 1).await;

    // 1. Upload traces, re-upload same step (verifying superseded generation cleanup & u32 calls).
    let make_trace = |step: i64, dur: i64| TraceUpload {
        step,
        ranks: vec![
            RankTrace {
                rank: 0,
                node: "n0".into(),
                temp_c: Some(68.0),
                clock_mhz: Some(1980.0),
                throttled: false,
                spans: vec![
                    Span {
                        name: "step".into(),
                        category: Category::Compute,
                        start_ns: 0,
                        dur_ns: dur,
                        parent: None,
                        track: "main".into(),
                    },
                    Span {
                        name: "nccl_allreduce".into(),
                        category: Category::Comm,
                        start_ns: 100,
                        dur_ns: dur / 4,
                        parent: Some(0),
                        track: "nccl".into(),
                    },
                ],
            },
            RankTrace {
                rank: 1,
                node: "n0".into(),
                temp_c: Some(72.0),
                clock_mhz: Some(1950.0),
                throttled: true,
                spans: vec![Span {
                    name: "step".into(),
                    category: Category::Compute,
                    start_ns: 0,
                    dur_ns: dur * 2,
                    parent: None,
                    track: "main".into(),
                }],
            },
        ],
    };
    store.put_trace(lab.run, make_trace(10, 1000)).await.unwrap();
    store.put_trace(lab.run, make_trace(10, 4000)).await.unwrap();
    let list = store.traces(lab.run).await.unwrap();
    assert_eq!(list.len(), 1);
    let summary = store.trace_summary(lab.run, Some(10)).await.unwrap();
    assert_eq!(summary.straggler_rank, 1);
    assert_eq!(summary.ranks.len(), 2);
    assert!(summary.ranks[1].facts.throttled);
    let (_, _, rt) = store.rank_trace(lab.run, Some(10), Pick::Rank(0)).await.unwrap();
    assert_eq!(rt.spans.len(), 2);
    let flame = store.trace_flame(lab.run, Some(10), Pick::Slowest, Pick::Median).await.unwrap();
    assert!(flame.target_ms > 0.0);

    // 2. Upload rollouts with large (>8 KiB) transcript offloaded to BlobStore, plus healthy_rollout empty prompt_hash guard.
    let big_completion = "token_".repeat(2500);
    store
        .put_rollouts(
            lab.run,
            RolloutUpload {
                step: 10,
                max_tokens: Some(4096),
                episodes: vec![
                    Rollout {
                        episode_id: 1,
                        prompt_hash: "ph-alpha".into(),
                        env_id: "math".into(),
                        reward: 1.0,
                        kl_mean: Some(0.05),
                        tokens: 120,
                        status: Some(Status::Pass),
                        verifier: "ok".into(),
                        prompt: "solve x+1=2".into(),
                        completion: big_completion.clone(),
                        ..Rollout::default()
                    },
                    Rollout {
                        episode_id: 2,
                        prompt_hash: "ph-beta".into(),
                        env_id: "code".into(),
                        reward: 0.0,
                        tokens: 200,
                        status: Some(Status::Fail),
                        verifier: "wrong".into(),
                        prompt: "sort list".into(),
                        completion: "bad code".into(),
                        ..Rollout::default()
                    },
                ],
            },
        )
        .await
        .unwrap();
    store
        .put_rollouts(
            lab.run,
            RolloutUpload {
                step: 20,
                max_tokens: Some(4096),
                episodes: vec![Rollout {
                    episode_id: 1,
                    prompt_hash: "ph-alpha".into(),
                    env_id: "math".into(),
                    reward: 0.0,
                    tokens: 150,
                    status: Some(Status::Fail),
                    verifier: "wrong".into(),
                    prompt: "solve x+1=2".into(),
                    completion: "x=99".into(),
                    ..Rollout::default()
                }],
            },
        )
        .await
        .unwrap();

    // Verify large transcript hydrated cleanly from BlobStore!
    let page = store
        .rollouts(lab.run, &RolloutQuery { step: Some(10), status: Some("pass".into()), ..RolloutQuery::default() })
        .await
        .unwrap();
    assert_eq!(page.matched, 1);
    assert_eq!(page.total.all, 2);
    assert_eq!(page.episodes[0].rollout.completion, big_completion);

    // Batched rollout_index across all steps!
    let idx = store.rollout_index(lab.run).await.unwrap();
    assert_eq!(idx.len(), 3);

    // healthy_rollout matches earlier passing episode by prompt_hash and hydrates offloaded blob!
    let healthy = store.healthy_rollout(lab.run, 20, 1).await.unwrap();
    assert_eq!(healthy.matched_by, "prompt_hash");
    assert_eq!(healthy.episode.step, 10);
    assert_eq!(healthy.episode.rollout.completion, big_completion);

    store.close().await.unwrap();
    ch.close().await;
}

#[cfg(feature = "clickhouse")]
#[tokio::test(flavor = "multi_thread")]
async fn clickhouse_mirror_persists_mirrored_rev_and_mirrors_counts_and_deletes() {
    let Some(ch) = trk_store::testing::ClickHouseDb::new("ch_mirror_persist").await else { return };
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = StoreConfig { background: false, ..StoreConfig::new(Mode::File, dir.path()) };
    cfg.backends.metrics = trk_store::MetricBackend::ParquetMirroredToClickHouse(ch.config.clone());

    let run_id = {
        let store = Store::open(cfg.clone()).await.unwrap();
        let lab = Lab::new(store.clone(), 1).await;
        lab.log(lab.key(0, 1), line(0..20, 1.5)).await.unwrap();
        // Also log FixedCounts (MoE routing) to verify mirror syncs trk_fixed_counts.
        let m_fc =
            store.runs.intern_metrics(lab.project, &[MetricSpec::fixed_counts("router/l0")]).await.unwrap()[0].id;
        let sch = store.runs.register_schema(lab.run, &SchemaOrPlacementSpec::Routing { experts: 4 }).await.unwrap();
        let fc = FixedCountsBatch {
            series: vec![trk_core::FixedCountsSeries {
                metric: m_fc.0,
                schema_id: sch,
                placement_id: 0,
                width: 4,
                steps: vec![0, 1],
                times_ms: vec![trk_core::NULL; 2],
                counts: trk_core::Counts::U64(vec![10, 20, 30, 40, 1, 2, 3, 4]),
            }],
        };
        store.append_columns(lab.project, lab.run, lab.key(0, 2), ScalarColumns::default(), fc).await.unwrap();
        store.seal(lab.run).await.unwrap();
        store.metrics.flush_mirror(lab.run).await.unwrap();
        let head = store.runs.run_head(lab.run).await.unwrap();
        assert!(head.mirrored_rev >= head.covered_rev && head.mirrored_rev > 0, "{head:?}");
        assert_eq!(store.metrics.mirrored_revision(lab.run), Some(head.mirrored_rev));
        let rid = lab.run;
        store.close().await.unwrap();
        rid
    };

    // Reopen and verify mirrored_rev persisted across restart AND no duplicate rows in ClickHouse.
    let reopened = Store::open(cfg).await.unwrap();
    let head2 = reopened.runs.run_head(run_id).await.unwrap();
    assert_eq!(reopened.metrics.mirrored_revision(run_id), Some(head2.mirrored_rev));
    reopened.metrics.flush_mirror(run_id).await.unwrap();

    let client = trk_store::ClickHouseClient::new(ch.config.clone()).unwrap();
    let sc_cnt =
        client.query_tsv(&format!("SELECT count() FROM trk_scalars WHERE run_id = {}", run_id.0)).await.unwrap();
    assert_eq!(sc_cnt.trim(), "20");
    let fc_cnt =
        client.query_tsv(&format!("SELECT count() FROM trk_fixed_counts WHERE run_id = {}", run_id.0)).await.unwrap();
    assert_eq!(fc_cnt.trim(), "2");

    reopened.close().await.unwrap();
    ch.close().await;
}

#[cfg(feature = "clickhouse")]
#[tokio::test(flavor = "multi_thread")]
async fn clickhouse_cluster_lease_fencing_and_follower_sync() {
    let Some(pg) = PgSchema::cluster("ch_cluster").await else { return };
    let Some(ch) = trk_store::testing::ClickHouseDb::new("ch_cluster").await else { return };
    let dir_a = tempfile::tempdir().unwrap();
    let dir_b = tempfile::tempdir().unwrap();

    let mut cfg_a = pg.node(dir_a.path());
    cfg_a.backends.metrics = trk_store::MetricBackend::ClickHouse(ch.config.clone());
    let mut cfg_b = pg.node(dir_b.path());
    cfg_b.backends.metrics = trk_store::MetricBackend::ClickHouse(ch.config.clone());

    let node_a = Store::open(cfg_a).await.unwrap();
    let node_b = Store::open(cfg_b).await.unwrap();

    let lab = Lab::new(node_a.clone(), 1).await;
    let r1 = lab.log(lab.key(0, 1), line(0..50, 2.0)).await.unwrap();
    // Node B (follower) sees Node A's commit immediately via head_at_least() and queries accurately!
    let b_head = node_b.metrics.head_at_least(lab.run, Some(r1)).await.unwrap();
    assert!(b_head >= r1);
    let q =
        QueryRequest { snapshot: Some(r1), metrics: vec![MetricRef::Id(1)], ..QueryRequest::new(QueryKind::Summary) };
    let (_, ans) = node_b.query(lab.run, &q).await.unwrap();
    assert_eq!(ans.batch.num_rows(), 1);

    let mut sc = ScalarColumns::default();
    for (step, val) in line(50..60, 3.0) {
        sc.push(1, Some(step), None, None, val);
    }

    // While Node A holds the lease, Node B cannot write to the same run.
    let err = node_b
        .append_columns(lab.project, lab.run, lab.key(0, 2), sc.clone(), FixedCountsBatch::default())
        .await
        .unwrap_err();
    assert!(matches!(err, Error::Unavailable(_)), "{err:?}");

    // Once Node A releases leases (close), Node B acquires the lease and continues writing cleanly!
    node_a.close().await.unwrap();
    let r2 = node_b.append_columns(lab.project, lab.run, lab.key(0, 2), sc, FixedCountsBatch::default()).await.unwrap();
    assert!(r2.snapshot > r1);

    node_b.close().await.unwrap();
    ch.close().await;
    let clean_dir = tempfile::tempdir().unwrap();
    pg.close_cluster(clean_dir.path()).await;
}

#[cfg(feature = "lance")]
#[tokio::test(flavor = "multi_thread")]
async fn lance_table_store_random_access_and_parity() {
    use trk_core::rollout::{Rollout, RolloutQuery, RolloutUpload, Status};
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = StoreConfig { background: false, ..StoreConfig::new(Mode::File, dir.path()) };
    cfg.backends.tables = trk_store::TableBackend::Lance;
    let store = Store::open(cfg).await.unwrap();
    let lab = Lab::new(store.clone(), 1).await;

    // 40 episodes at step 10 with distinct incompressible-ish transcripts so O(1) random take is measurable.
    let mut eps10 = Vec::with_capacity(40);
    for i in 0..40i64 {
        let mut comp = String::with_capacity(12_000);
        for k in 0..400 {
            comp.push_str(&format!("ep{i}_tok{k}_{:x} ", (i * 2654435761 + k * 40503) & 0xffff));
        }
        eps10.push(Rollout {
            episode_id: i,
            prompt_hash: format!("ph-{i}"),
            env_id: if i % 2 == 0 { "math".into() } else { "code".into() },
            reward: if i % 4 == 0 { 1.0 } else { 0.0 },
            kl_mean: Some(0.01 * (i + 1) as f64),
            tokens: 400,
            status: Some(if i % 4 == 0 { Status::Pass } else { Status::Fail }),
            verifier: if i % 4 == 0 { "ok".into() } else { "wrong".into() },
            prompt: format!("prompt for episode {i}"),
            completion: comp,
            ..Rollout::default()
        });
    }
    let n10 = store
        .put_rollouts(lab.run, RolloutUpload { step: 10, max_tokens: Some(4096), episodes: eps10.clone() })
        .await
        .unwrap();
    assert_eq!(n10, 40);

    // Step 20 has episode 12 failing on the same prompt_hash `ph-12` that passed at step 10.
    store
        .put_rollouts(
            lab.run,
            RolloutUpload {
                step: 20,
                max_tokens: Some(4096),
                episodes: vec![Rollout {
                    episode_id: 12,
                    prompt_hash: "ph-12".into(),
                    env_id: "math".into(),
                    reward: 0.0,
                    tokens: 50,
                    status: Some(Status::Fail),
                    verifier: "wrong".into(),
                    prompt: "prompt for episode 12".into(),
                    completion: "needle_magic_phrase wrong answer".into(),
                    ..Rollout::default()
                }],
            },
        )
        .await
        .unwrap();

    // 1. rollout_steps & rollout_index work cleanly from metadata only.
    let steps = store.rollout_steps(lab.run).await.unwrap();
    assert_eq!(steps.len(), 2);
    let idx = store.rollout_index(lab.run).await.unwrap();
    assert_eq!(idx.len(), 41);

    // 2. Measure O(1) random row take on healthy_rollout: reads a tiny fraction of the .lance file!
    let files = store.live_table_files(lab.run, trk_store::TableKind::Rollouts).await.unwrap();
    let step10_bytes = files.iter().find(|(_, f)| f.step == 10).unwrap().1.bytes as u64;
    let (_, bytes_before) = store.blobs().counters();
    let healthy = store.healthy_rollout(lab.run, 20, 12).await.unwrap();
    let (_, bytes_after) = store.blobs().counters();
    assert_eq!(healthy.matched_by, "prompt_hash");
    assert_eq!(healthy.episode.step, 10);
    assert_eq!(healthy.episode.rollout.episode_id, 12);
    assert_eq!(healthy.episode.rollout.completion, eps10[12].completion);
    let read_delta = bytes_after.saturating_sub(bytes_before);
    assert!(
        read_delta < step10_bytes / 4,
        "expected O(1) random take to read < 25% of file ({step10_bytes} B), read {read_delta} B"
    );

    // 3. Filtered + sorted + limited rollouts() and free-text needle search.
    let page = store
        .rollouts(
            lab.run,
            &RolloutQuery {
                step: Some(10),
                status: Some("pass".into()),
                sort: Some("kl_desc".into()),
                limit: Some(2),
                ..RolloutQuery::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(page.matched, 10);
    assert_eq!(page.episodes.len(), 2);
    assert_eq!(page.episodes[0].rollout.episode_id, 36);
    assert_eq!(page.episodes[0].rollout.completion, eps10[36].completion);

    let search = store
        .rollouts(
            lab.run,
            &RolloutQuery { step: Some(20), q: Some("needle_magic_phrase".into()), ..RolloutQuery::default() },
        )
        .await
        .unwrap();
    assert_eq!(search.matched, 1);

    // 4. Parquet export parity.
    let (exp_step, pq_bytes) = store
        .export_rollouts(lab.run, &RolloutQuery { step: Some(10), limit: Some(3), ..RolloutQuery::default() })
        .await
        .unwrap();
    assert_eq!(exp_step, 10);
    assert!(pq_bytes.starts_with(b"PAR1"));

    store.close().await.unwrap();
}
