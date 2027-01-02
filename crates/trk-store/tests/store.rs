//! Scenarios with answers worked out by hand, each in every storage mode.

use arrow_array::{Array, cast::AsArray, types::*};
use futures::FutureExt;
use std::{
    cell::Cell,
    collections::BTreeMap,
    path::{Path, PathBuf},
    sync::Arc,
    task::Poll,
    time::{Duration, Instant},
};
use trk_core::{
    AttemptSpec, Counts, Error, FixedCountsBatch, FixedCountsSeries, GlobalAttemptId, MetricSpec, NULL, ProjectId,
    RunId, ScalarColumns, SchemaOrPlacementSpec, WriterSpec,
    api::*,
    frame::{self, Key},
    ingest::MetricRef,
    rollout::{Rollout, RolloutQuery, RolloutUpload, Status, StatusCounts},
    trace::{Basis, Category, Pick, RankTrace, Span, TraceUpload},
};
use trk_store::{
    Answer, Mode, Store, StoreConfig,
    engine::{segment::Segment, wal},
    log,
    testing::PgSchema,
    traits::ColumnId,
};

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
    fn wal(&self) -> PathBuf {
        let files = std::fs::read_dir(self.dir.path().join("wal")).unwrap();
        files.map(|f| f.unwrap().path()).max().unwrap()
    }
}

/// Every file below `dir` and what it holds.
fn files(dir: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
    let mut out = BTreeMap::new();
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            out.extend(files(&path));
        } else {
            out.insert(path.clone(), std::fs::read(&path).unwrap());
        }
    }
    out
}

/// Opening is refused as corruption in both modes, and changes nothing. Returns the explanation.
async fn refused(cfg: &StoreConfig) -> String {
    let before = files(&cfg.data);
    let mut why = String::new();
    for read_only in [true, false] {
        match Store::open(StoreConfig { read_only, ..cfg.clone() }).await {
            Err(e @ Error::Corrupt(_)) => why = e.to_string(),
            Err(e) => panic!("read_only {read_only}: {e}"),
            Ok(_) => panic!("read_only {read_only}: the store opened"),
        }
        assert!(files(&cfg.data) == before, "read_only {read_only}: files changed");
    }
    why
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
        Self::named(store, "base", ranks).await
    }
    async fn named(store: Arc<Store>, name: &str, ranks: i32) -> Self {
        let project = store.runs.ensure_project("local", "lab").await.unwrap().id;
        let loss = store.runs.intern_metrics(project, &[MetricSpec::scalar("loss")]).await.unwrap()[0].id.0;
        let mut lab = Self { store, project, run: RunId(0), attempt: 0, ranks: vec![], loss };
        lab.run = lab.child(name, None).await;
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
    /// A fork of `parent` at `step` that reads it as of `snapshot`.
    async fn fork(&self, name: &str, parent: &str, step: i64, snapshot: i64) -> RunId {
        let fork = ForkSpec { parent_run: parent.into(), fork_step_inclusive: step, pinned_snapshot: Some(snapshot) };
        let new = CreateRun { name: name.into(), history_parent: Some(fork), ..CreateRun::default() };
        RunId(self.store.create_run(self.project, new).await.unwrap().run_id)
    }
    /// The same run after a restart.
    async fn reopen(self, env: &Env) -> Self {
        let Self { store, project, run, attempt, ranks, loss } = self;
        drop(store);
        Self { store: env.reopen().await, project, run, attempt, ranks, loss }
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

#[tokio::test]
async fn damage_in_the_middle_of_a_log_stops_the_start() {
    let env = Env { dir: tempfile::tempdir().unwrap(), pg: None, mode: Mode::File };
    let lab = Lab::new(env.open().await, 1).await;
    for seq in 1..=3 {
        lab.log(lab.key(0, seq), line(seq * 10..seq * 10 + 10, seq as f64)).await.unwrap();
    }
    let (run, before) = (lab.run, lab.lineage(lab.run).await);
    drop(lab);
    for (path, magic) in [(env.wal(), b"TRKW"), (env.dir.path().join("catalog/catalog-000001.log"), b"TRKC")] {
        let bytes = std::fs::read(&path).unwrap();
        let starts: Vec<usize> = (0..bytes.len()).filter(|i| bytes[*i..].starts_with(magic)).collect();
        let at = starts[1];
        // A payload byte, then the length, so that the frame seems to reach past the end.
        for (byte, bit) in [(at + 20, 1), (at + 11, 0x40)] {
            let mut bad = bytes.clone();
            bad[byte] ^= bit;
            std::fs::write(&path, &bad).unwrap();
            let why = refused(&env.config()).await;
            let name = path.file_name().unwrap().to_str().unwrap();
            assert!(why.contains(name) && why.contains(&format!("byte {at},")), "{why}");
        }
        std::fs::write(&path, &bytes).unwrap();
    }
    // With the bytes back, so is everything else.
    let q = QueryRequest { metrics: vec![MetricRef::Id(1)], ..QueryRequest::new(QueryKind::Scan) };
    assert_eq!(env.open().await.query(run, &q).await.unwrap().1.batch.num_rows(), before.len());
}

#[tokio::test]
async fn a_store_that_lost_part_of_its_catalog_does_not_start_over() {
    let env = Env { dir: tempfile::tempdir().unwrap(), pg: None, mode: Mode::File };
    let lab = Lab::new(env.open().await, 1).await;
    lab.log(lab.key(0, 1), line(0..10, 1.0)).await.unwrap();
    let run = lab.run;
    drop(lab);
    let at = |name: &str| env.dir.path().join(name);
    let (catalog, journal) = (at("catalog"), at("catalog/catalog-000001.log"));
    // The whole catalog, then single files of it, with and without the file that names the store.
    for lost in ["catalog", "catalog/CURRENT", "catalog/catalog-000001.snap", "catalog/catalog-000001.log"] {
        std::fs::rename(at(lost), at("lost")).unwrap();
        let why = refused(&env.config()).await;
        assert!(why.contains("missing") && why.contains("restore"), "{lost}: {why}");
        std::fs::rename(at("store.json"), at("identity")).unwrap();
        assert!(matches!(Store::open(env.config()).await, Err(Error::Corrupt(_))), "{lost}");
        assert!(!at("store.json").exists());
        std::fs::rename(at("identity"), at("store.json")).unwrap();
        // The first refusal may not have made a new one.
        assert!(!at(lost).exists(), "{lost}");
        std::fs::rename(at("lost"), at(lost)).unwrap();
    }
    // A snapshot that holds nothing at all is not one of an empty store.
    let snapshot = at("catalog/catalog-000001.snap");
    let bytes = std::fs::read(&snapshot).unwrap();
    std::fs::write(&snapshot, []).unwrap();
    assert!(refused(&env.config()).await.contains("incomplete"));
    std::fs::write(&snapshot, bytes).unwrap();

    // The journal is torn and the WAL damaged. Neither is touched until both have been read.
    let (whole, wal) = (std::fs::read(&journal).unwrap(), std::fs::read(env.wal()).unwrap());
    std::fs::write(&journal, [&whole[..], b"TRKC\x01\0"].concat()).unwrap();
    let mut bad = wal.clone();
    bad[30] ^= 1;
    std::fs::write(env.wal(), [&bad[..], b"more"].concat()).unwrap();
    assert!(refused(&env.config()).await.contains(".wal"));
    std::fs::write(env.wal(), &wal).unwrap();
    let store = env.open().await;
    assert_eq!(std::fs::read(&journal).unwrap(), whole, "now the torn commit is cut off");
    let q = QueryRequest { metrics: vec![MetricRef::Id(1)], ..QueryRequest::new(QueryKind::Scan) };
    assert_eq!(store.query(run, &q).await.unwrap().1.batch.num_rows(), 10);
    assert!(catalog.exists());
}

#[tokio::test]
async fn a_first_start_that_was_interrupted_can_be_repeated() {
    let first = tempfile::tempdir().unwrap();
    let config = |dir: &Path| StoreConfig { background: false, ..StoreConfig::new(Mode::File, dir) };
    drop(Store::open(config(first.path())).await.unwrap());
    // Everything it writes, in order. `store.json` comes last.
    let steps = ["writer.lock", "catalog/catalog-000001.snap", "catalog/catalog-000001.log", "catalog/CURRENT"];
    let mut stops: Vec<Vec<&str>> = (0..=steps.len()).map(|n| steps[..n].to_vec()).collect();
    // Older versions created the log after `CURRENT`.
    stops.push(vec![steps[0], steps[1], steps[3]]);
    for done in stops {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir(dir.path().join("catalog")).unwrap();
        for name in &done {
            std::fs::copy(first.path().join(name), dir.path().join(name)).unwrap();
        }
        std::fs::write(dir.path().join("catalog/CURRENT.tmp"), b"{\"gen").unwrap();
        let store = Store::open(config(dir.path())).await.unwrap();
        store.runs.ensure_project("local", "lab").await.unwrap();
        drop(store);
        let store = Store::open(config(dir.path())).await.unwrap();
        assert!(store.project("lab").await.is_ok(), "after {done:?}");
    }
}

#[tokio::test]
async fn a_handle_that_is_kept_keeps_the_directory_locked() {
    let env = Env { dir: tempfile::tempdir().unwrap(), pg: None, mode: Mode::File };
    let config = StoreConfig { background: true, ..env.config() };
    let store = Store::open(config.clone()).await.unwrap();
    store.runs.ensure_project("local", "one").await.unwrap();
    let (runs, metrics) = (store.runs.clone(), store.metrics.clone());
    drop(store);
    let busy = async || matches!(Store::open(config.clone()).await, Err(Error::Conflict(m)) if m.contains("holds on"));
    // Either handle can still write, so a second writer would hand out the same ids.
    assert!(busy().await);
    runs.ensure_project("local", "two").await.unwrap();
    drop(runs);
    assert!(busy().await);
    drop(metrics);
    let store = Store::open(config.clone()).await.unwrap();
    let projects = store.runs.list_projects().await.unwrap();
    assert_eq!(projects.iter().map(|(p, _)| (p.id.0, p.slug.as_str())).collect::<Vec<_>>(), [(1, "one"), (2, "two")]);
    // Background work alone does not keep it: it had a second to start here.
    tokio::time::sleep(Duration::from_secs(1)).await;
    drop(store);
    assert!(Store::open(config).await.is_ok());
}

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

every_mode!(a_batch_that_could_not_be_replayed_is_refused, env, {
    let lab = Lab::new(env.open().await, 1).await;
    let run = lab.run;
    let moe = lab.store.runs.intern_metrics(lab.project, &[MetricSpec::fixed_counts("moe")]).await.unwrap()[0].id.0;
    let routing = SchemaOrPlacementSpec::Routing { experts: 384 };
    let schema_id = lab.store.runs.register_schema(run, &routing).await.unwrap();
    // Small as JSON, but 17 MB as the frame that the log keeps.
    const ROWS: i64 = 11_000;
    let counts = |each: u32| FixedCountsSeries {
        metric: moe,
        schema_id,
        placement_id: 0,
        width: 384,
        steps: (0..ROWS).collect(),
        times_ms: vec![NULL; ROWS as usize],
        counts: Counts::U32(vec![each; ROWS as usize * 384]),
    };
    let batch = |each| FixedCountsBatch { series: vec![counts(each)] };
    let send = async |lab: &Lab, seq, each| {
        lab.store.append_columns(lab.project, run, lab.key(0, seq), ScalarColumns::default(), batch(each)).await
    };
    let head = lab.store.metrics.head(run).await.unwrap();
    assert!(matches!(send(&lab, 1, 1).await, Err(Error::TooLarge(_))));
    // It took neither a revision nor its sequence number.
    assert_eq!(lab.store.metrics.head(run).await.unwrap(), head);
    assert_eq!(lab.log(lab.key(0, 1), line(0..10, 1.0)).await.unwrap(), head + 1);

    // An older version logged it all the same, and told the client so.
    let revision = head + 2;
    let (frame, _) = frame::encode(lab.key(0, 2), &ScalarColumns::default(), &batch(1));
    if env.mode == Mode::Cluster {
        let pg = env.pg.as_ref().unwrap();
        let sql = format!("INSERT INTO {}.trk_wal VALUES ($1, $2, 1, $3, $4)", pg.schema);
        let pool = sqlx::PgPool::connect(&pg.url).await.unwrap();
        let insert = sqlx::query(&sql).bind(run.0).bind(revision).bind(trk_store::now_ms()).bind(&frame);
        insert.execute(&pool).await.unwrap();
    } else {
        let head: Vec<u8> = [run.0, revision, trk_store::now_ms()].iter().flat_map(|v| v.to_le_bytes()).collect();
        let mut bytes = vec![];
        log::push_frame(&mut bytes, *b"TRKW", wal::BATCH, &[&head, &frame]);
        let mut wal = std::fs::OpenOptions::new().append(true).open(env.wal()).unwrap();
        std::io::Write::write_all(&mut wal, &bytes).unwrap();
    }
    let mut lab = lab.reopen(&env).await;
    for sealed in [false, true] {
        if sealed {
            lab.store.seal(run).await.unwrap();
            lab = lab.reopen(&env).await;
        }
        let q = QueryRequest { metrics: vec![MetricRef::Id(moe)], ..QueryRequest::new(QueryKind::RoutingSum) };
        let b = lab.ask(run, q).await.batch;
        assert_eq!(b.column_by_name("count").unwrap().as_primitive::<UInt64Type>().values()[..], [ROWS as u64; 384]);
        assert_eq!(lab.lineage(run).await, line(0..10, 1.0));
        // The client never heard back and sends it again.
        let again = send(&lab, 2, 1).await.unwrap();
        assert_eq!((again.duplicate, again.snapshot), (true, revision), "sealed {sealed}");
        assert!(matches!(send(&lab, 2, 7).await, Err(Error::Conflict(_))));
        assert!(matches!(send(&lab, 3, 1).await, Err(Error::TooLarge(_))));
        assert_eq!(lab.store.metrics.head(run).await.unwrap(), revision);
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

every_mode!(a_fork_made_during_a_merge_keeps_what_it_pins, env, {
    let lab = Lab::new(env.open().await, 1).await;
    let old = lab.log(lab.key(0, 1), line(0..10, 1.0)).await.unwrap();
    lab.store.seal(lab.run).await.unwrap();
    lab.log(lab.key(0, 2), line(0..10, 9.0)).await.unwrap();
    lab.store.seal(lab.run).await.unwrap();
    // The merge has chosen its inputs. It cannot publish the result before it is polled again.
    let mut merge = lab.store.metrics.compact(lab.run, 2);
    assert!(futures::poll!(&mut merge).is_pending());
    let child = lab.fork("child", "base", 9, old).await;
    assert_eq!(merge.await.unwrap(), 0, "the two segments have to stay apart");
    assert_eq!(lab.lineage(child).await, line(0..10, 1.0));

    let lab = lab.reopen(&env).await;
    assert_eq!(lab.lineage(child).await, line(0..10, 1.0));
    assert_eq!(lab.lineage(lab.run).await, line(0..10, 9.0));
    // A fork that is there before the merge gets the same.
    assert_eq!(lab.store.metrics.compact(lab.run, 2).await.unwrap(), 0);
    // Without the fork nobody needs the old values.
    lab.store.runs.soft_delete_run(child, false).await.unwrap();
    assert_eq!(lab.store.metrics.compact(lab.run, 2).await.unwrap(), 1);
    assert_eq!(lab.lineage(lab.run).await, line(0..10, 9.0));
});

every_mode!(a_hidden_run_keeps_what_its_forks_still_read, env, {
    let lab = Lab::new(env.open().await, 1).await;
    let runs = &lab.store.runs;
    let old = lab.log(lab.key(0, 1), line(0..1, 1.0)).await.unwrap();
    lab.store.seal(lab.run).await.unwrap();
    let middle = lab.fork("middle", "base", 0, old).await;
    let key = Key { attempt: lab.attempt(middle, None).await, writer: lab.writers(middle, 1).await[0], seq: 1 };
    let inherited = lab.log_to(middle, key, line(1..2, 2.0)).await.unwrap();
    let leaf = lab.fork("leaf", "middle", 1, inherited).await;
    lab.log(lab.key(0, 2), line(0..1, 9.0)).await.unwrap();
    lab.store.seal(lab.run).await.unwrap();

    runs.soft_delete_run(middle, true).await.unwrap();
    assert_eq!(runs.fork_pins(lab.run).await.unwrap(), [old], "the leaf reads the base through the hidden run");
    assert!(matches!(runs.soft_delete_run(lab.run, false).await, Err(Error::Conflict(_))));
    let attempt = GlobalAttemptId(lab.attempt);
    assert!(matches!(lab.store.metrics.delete_attempt(lab.run, attempt).await, Err(Error::Conflict(_))));
    assert_eq!(lab.store.metrics.compact(lab.run, 2).await.unwrap(), 0);
    let lab = lab.reopen(&env).await;
    assert_eq!(lab.lineage(leaf).await, [(0, 1.0), (1, 2.0)]);

    // The pin goes with the last run that depends on it.
    lab.store.runs.soft_delete_run(leaf, false).await.unwrap();
    assert!(lab.store.runs.fork_pins(lab.run).await.unwrap().is_empty());
    assert_eq!(lab.store.metrics.compact(lab.run, 2).await.unwrap(), 1);
});

/// Seals the run that `log` has filled and walks away as soon as the catalog has the segments, as a
/// task does that is aborted.
async fn abandon_seal(env: &Env, log: impl AsyncFn(&Lab)) -> Lab {
    let store = env.open().await;
    for i in 0.. {
        let lab = Lab::named(store.clone(), &format!("base-{i}"), 1).await;
        log(&lab).await;
        let mut seal = lab.store.metrics.seal(lab.run);
        let interrupted = std::future::poll_fn(|cx| {
            // The commit wakes this up once it is through, so the seal does not get to see that.
            let parts = lab.store.runs.list_parts(lab.run).now_or_never().unwrap().unwrap();
            if !parts.is_empty() {
                return Poll::Ready(true);
            }
            // Unless it is through before the seal has begun to wait, which takes another run.
            seal.poll_unpin(cx).map(|done| {
                done.unwrap();
                false
            })
        })
        .await;
        drop(seal);
        if interrupted {
            return lab;
        }
    }
    unreachable!()
}

every_mode!(an_interrupted_seal_publishes_its_rows_once, env, {
    let first = Cell::new(0);
    let mut lab = abandon_seal(&env, async |lab| {
        first.set(lab.log(lab.key(0, 1), line(0..10, 1.0)).await.unwrap());
        lab.log(lab.key(0, 2), line(5..10, 2.0)).await.unwrap();
    })
    .await;
    lab.store.close().await.unwrap();
    for stage in ["closed", "reopened"] {
        let runs = &lab.store.runs;
        assert_eq!(runs.list_parts(lab.run).await.unwrap().len(), 1, "{stage}");
        assert_eq!(runs.receipts(lab.run).await.unwrap()[0].entries.len(), 2, "{stage}");
        assert_eq!(lab.lineage(lab.run).await, [line(0..5, 1.0), line(5..10, 2.0)].concat(), "{stage}");
        assert_eq!(lab.samples(lab.run, ViewName::Lineage, None, Some(first.get())).await, line(0..10, 1.0), "{stage}");
        // With a second copy of the rows, this would merge the two and drop the older snapshot.
        assert_eq!(lab.store.metrics.compact(lab.run, 2).await.unwrap(), 0, "{stage}");
        if stage == "closed" {
            lab = lab.reopen(&env).await;
        }
    }
    let garbage = lab.store.garbage(Duration::ZERO).await.unwrap();
    assert_eq!((garbage.orphans.len(), garbage.retired.len()), (0, 0));
});

every_mode!(a_deleted_attempt_gives_its_memory_back, env, {
    let (kept, attempt) = (Cell::new(0), Cell::new(0));
    let log = async |lab: &Lab, seq| {
        let key = Key { attempt: attempt.get(), ..lab.key(0, seq) };
        lab.log(key, line(100..300, 2.0)).await.unwrap();
    };
    // One part of its rows is frozen by a seal that never ended, and another is still to come.
    let lab = abandon_seal(&env, async |lab| {
        lab.log(lab.key(0, 1), line(0..100, 1.0)).await.unwrap();
        kept.set(lab.store.metrics.stats().live_bytes);
        attempt.set(lab.attempt(lab.run, None).await);
        log(lab, 1).await;
    })
    .await;
    log(&lab, 2).await;
    let (kept, attempt) = (kept.get(), attempt.get());
    assert!(kept > 0);
    let live = || lab.store.metrics.stats().live_bytes;
    assert_eq!(live(), 5 * kept);
    lab.store.metrics.delete_attempt(lab.run, GlobalAttemptId(attempt)).await.unwrap();
    assert_eq!(live(), kept);
    lab.store.seal(lab.run).await.unwrap();
    assert_eq!(live(), 0, "or the store would think ever more of its memory taken");
});

every_mode!(an_interrupted_seal_still_clears_what_a_rewind_hides, env, {
    let lab = Lab::new(env.open().await, 1).await;
    let other = lab.store.runs.intern_metrics(lab.project, &[MetricSpec::scalar("other")]).await.unwrap()[0].id.0;
    for polls in 1.. {
        let run = lab.child(&format!("run-{polls}"), None).await;
        let writer = lab.writers(run, 1).await[0];
        let key = Key { attempt: lab.attempt(run, None).await, writer, seq: 1 };
        lab.log_to(run, key, line(5..10, 1.0)).await.unwrap();
        lab.store.seal(run).await.unwrap();
        // The new attempt hides all of it, and its own samples do not say so.
        let key = Key { attempt: lab.attempt(run, Some(2)).await, writer, seq: 1 };
        let mut c = ScalarColumns::default();
        c.push(other, Some(2), None, None, 3.0);
        lab.store.append_columns(lab.project, run, key, c, FixedCountsBatch::default()).await.unwrap();

        let mut seal = lab.store.metrics.seal(run);
        let mut left = polls;
        let done = std::future::poll_fn(|cx| {
            left -= 1;
            match seal.poll_unpin(cx) {
                Poll::Ready(r) => Poll::Ready(Some(r)),
                Poll::Pending if left == 0 => Poll::Ready(None),
                Poll::Pending => Poll::Pending,
            }
        })
        .await;
        drop(seal);
        lab.store.seal(run).await.unwrap();
        let r = lab.store.runs.get_run_by_id(run).await.unwrap();
        let newest = ["loss", "other"].map(|m| r.summary.get(m).and_then(|s| s.lst));
        assert_eq!(newest, [None, Some(3.0)], "interrupted after {polls} polls");
        if done.is_some() {
            break;
        }
    }
});

every_mode!(an_interrupted_seal_does_not_bring_back_a_deleted_attempt, env, {
    let lab = abandon_seal(&env, async |lab| {
        lab.log(lab.key(0, 1), line(0..10, 1.0)).await.unwrap();
    })
    .await;
    lab.store.metrics.delete_attempt(lab.run, GlobalAttemptId(lab.attempt)).await.unwrap();
    lab.store.seal(lab.run).await.unwrap();
    assert!(lab.store.runs.list_parts(lab.run).await.unwrap().is_empty());
    let lab = lab.reopen(&env).await;
    assert!(lab.lineage(lab.run).await.is_empty());
});

every_mode!(a_deleted_attempt_is_not_counted_any_more, env, {
    let lab = Lab::new(env.open().await, 1).await;
    lab.log(lab.key(0, 1), line(0..10, 1.0)).await.unwrap();
    let attempt = lab.attempt(lab.run, None).await;
    let key = Key { attempt, ..lab.key(0, 1) };
    lab.log(key, line(10..12, f64::NAN).into_iter().chain([(12, 50.0)])).await.unwrap();
    lab.store.seal(lab.run).await.unwrap();
    let shown = async |lab: &Lab| {
        let r = lab.store.runs.get_run_by_id(lab.run).await.unwrap();
        (r.nan_count, r.summary["loss"].lst)
    };
    assert_eq!(shown(&lab).await, (2, Some(50.0)));
    lab.store.metrics.delete_attempt(lab.run, GlobalAttemptId(attempt)).await.unwrap();
    assert!(lab.store.runs.run_head(lab.run).await.unwrap().recount);
    // No round of maintenance comes before the end.
    lab.store.close().await.unwrap();
    let lab = lab.reopen(&env).await;
    assert_eq!(shown(&lab).await.1, Some(1.0));
    lab.store.seal(lab.run).await.unwrap();
    assert_eq!(shown(&lab).await, (0, Some(1.0)));
});

every_mode!(counts_that_failed_are_taken_again, env, {
    let mut lab = Lab::new(env.open().await, 1).await;
    lab.log(lab.key(0, 1), line(0..10, 1.0)).await.unwrap();
    lab.store.seal(lab.run).await.unwrap();
    let nans = async |lab: &Lab| lab.store.runs.get_run_by_id(lab.run).await.unwrap().nan_count;
    for (i, repair) in ["by the next seal", "after a restart"].into_iter().enumerate() {
        // Nothing of the history is in memory yet, and the oldest segment cannot be read for a while.
        lab = lab.reopen(&env).await;
        let io = lab.store.blobs().clone();
        let path = lab.store.runs.list_parts(lab.run).await.unwrap().remove(0).path;
        let whole = io.size(&path).and_then(|n| io.get_ranges(&path, std::slice::from_ref(&(0..n)))).unwrap();
        io.remove(std::slice::from_ref(&path)).unwrap();
        let seq = i as i64 + 2;
        lab.log(lab.key(0, seq), line(seq * 10..seq * 10 + 1, f64::NAN)).await.unwrap();
        assert!(lab.store.seal(lab.run).await.is_err());
        io.put(&path, &whole[0]).unwrap();
        let segments = lab.store.runs.list_parts(lab.run).await.unwrap().len();
        assert_eq!((segments, nans(&lab).await), (i + 2, i as i32), "the seal went through, the counts did not");

        if i == 0 {
            assert_eq!(lab.store.seal(lab.run).await.unwrap(), 0);
        } else {
            drop((io, lab.store));
            tokio::time::sleep(env.config().lease_ttl + Duration::from_millis(50)).await;
            lab.store = Store::open(StoreConfig { background: true, ..env.config() }).await.unwrap();
            for _ in 0..500 {
                if nans(&lab).await > i as i32 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        }
        assert_eq!(nans(&lab).await, i as i32 + 1, "{repair}");
        assert_eq!(lab.store.runs.list_parts(lab.run).await.unwrap().len(), segments, "{repair}");
    }
    lab.store.close().await.unwrap();
});

every_mode!(reading_a_run_does_not_put_off_its_seal, env, {
    let mut cfg = env.config();
    cfg.engine.seal_age_ms = 300;
    let store = Store::open(cfg).await.unwrap();
    // The new attempt is a revision without rows.
    let lab = Lab::new(store, 1).await;
    let start = Instant::now();
    while start.elapsed() < Duration::from_millis(400) {
        lab.store.run_detail(lab.run).await.unwrap();
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(lab.store.metrics.due(), [lab.run]);
    lab.store.seal(lab.run).await.unwrap();
    assert!(lab.store.metrics.due().is_empty());
});

every_mode!(an_undeclared_restart_takes_over_at_its_first_sample, env, {
    let mut lab = Lab::new(env.open().await, 1).await;
    let (a1, schema) = (lab.attempt, SchemaOrPlacementSpec::Routing { experts: 2 });
    let schema_id = lab.store.runs.register_schema(lab.run, &schema).await.unwrap();
    let routed = lab.store.runs.intern_metrics(lab.project, &[MetricSpec::fixed_counts("moe")]).await.unwrap()[0].id.0;
    lab.log(lab.key(0, 1), line(0..100, 1.0)).await.unwrap();
    lab.attempt = lab.attempt(lab.run, None).await;
    // Readable from here on, and the child is pinned to it.
    let created = lab.store.metrics.head(lab.run).await.unwrap();
    let child = lab.child("child", Some(("base", 99))).await;
    lab.attempt(child, None).await;
    let first = lab.log(lab.key(0, 2), line(50..60, 2.0)).await.unwrap();
    // Late samples move the boundary back.
    let moved = lab.log(lab.key(0, 3), [(40, 3.0)]).await.unwrap();
    // The third attempt begins with counts alone.
    let a3 = lab.attempt(lab.run, None).await;
    let counts = FixedCountsBatch {
        series: vec![FixedCountsSeries {
            metric: routed,
            schema_id,
            placement_id: 0,
            width: 2,
            steps: vec![55],
            times_ms: vec![NULL],
            counts: Counts::U32(vec![1, 2]),
        }],
    };
    let key = Key { attempt: a3, ..lab.key(0, 4) };
    let last = lab.store.append_columns(lab.project, lab.run, key, ScalarColumns::default(), counts).await.unwrap();

    let once = [line(0..50, 1.0), line(50..60, 2.0)].concat();
    let twice = [line(0..40, 1.0), line(40..41, 3.0), line(50..60, 2.0)].concat();
    let thrice = twice[..46].to_vec();
    let want = [(created, line(0..100, 1.0)), (first, once), (moved, twice), (last.snapshot, thrice)];
    let check = async |lab: &Lab, stage: &str| {
        for (snapshot, want) in &want {
            let got = lab.samples(lab.run, ViewName::Lineage, None, Some(*snapshot)).await;
            assert_eq!(&got, want, "{stage}, snapshot {snapshot}");
        }
        assert_eq!(lab.lineage(child).await, line(0..100, 1.0), "{stage}");
        // A delta names the step from which the client has to start over.
        let cut = async |since| {
            let q = QueryRequest { since_snapshot: Some(since), ..lab.request(QueryKind::Bands) };
            let r = lab.store.resolve(lab.run, &q).await.unwrap();
            assert_eq!(r.scope.since_snapshot.is_none(), r.truncate_from.is_some());
            r.truncate_from
        };
        let cuts = [cut(created).await, cut(first).await, cut(moved).await, cut(last.snapshot).await];
        assert_eq!(cuts, [Some(40), Some(40), Some(55), None], "{stage}");
        // Attempts are described as they were, and every boundary passed changes the epoch.
        let then = async |snapshot| {
            let d = lab.store.run_detail_at(lab.run, Some(snapshot)).await.unwrap();
            (d.attempts.iter().map(|a| (a.steps, a.abandoned_from)).collect::<Vec<_>>(), d.lineage_epoch)
        };
        let whole = (Some([0, 99]), None);
        assert_eq!(then(created).await, (vec![whole, (None, None)], 2), "{stage}");
        assert_eq!(then(first).await, (vec![(whole.0, Some(50)), (Some([50, 59]), None)], 3), "{stage}");
        assert_eq!(then(moved).await, (vec![(whole.0, Some(40)), (Some([40, 59]), None)], 3), "{stage}");
        assert_eq!(then(last.snapshot).await.1, 5, "{stage}");
        assert_eq!(lab.samples(lab.run, ViewName::Execution, Some(a1), None).await, line(0..100, 1.0));
    };
    check(&lab, "live").await;
    lab.store.seal(lab.run).await.unwrap();
    check(&lab, "sealed").await;
    lab.store.metrics.compact(lab.run, 1).await.unwrap();
    check(&lab, "compacted").await;
    lab.store.close().await.unwrap();
    let Lab { store, project, run, attempt, ranks, loss } = lab;
    drop(store);
    check(&Lab { store: env.open().await, project, run, attempt, ranks, loss }, "reopened").await;
});

every_mode!(a_fork_below_its_parents_fork_point_reads_the_grandparent, env, {
    let lab = Lab::new(env.open().await, 1).await;
    lab.log(lab.key(0, 1), line(0..100, 1.0)).await.unwrap();
    let child = lab.child("child", Some(("base", 80))).await;
    let (attempt, writer) = (lab.attempt(child, None).await, lab.writers(child, 1).await[0]);
    lab.log_to(child, Key { attempt, writer, seq: 1 }, line(81..100, 2.0)).await.unwrap();
    let grandchild = lab.child("grandchild", Some(("child", 40))).await;
    let (attempt, writer) = (lab.attempt(grandchild, None).await, lab.writers(grandchild, 1).await[0]);
    lab.log_to(grandchild, Key { attempt, writer, seq: 1 }, line(41..50, 3.0)).await.unwrap();
    let want = [line(0..41, 1.0), line(41..50, 3.0)].concat();
    for stage in ["live", "sealed"] {
        assert_eq!(lab.lineage(grandchild).await, want, "{stage}");
        assert_eq!(lab.samples(grandchild, ViewName::AllAttempts, None, None).await, want, "{stage}");
        for run in [lab.run, child, grandchild] {
            lab.store.seal(run).await.unwrap();
        }
    }
});

every_mode!(a_snapshot_expires_for_every_reader_at_once, env, {
    let lab = Lab::new(env.open().await, 1).await;
    let pinned = lab.log(lab.key(0, 1), line(0..10, 1.0)).await.unwrap();
    lab.store.seal(lab.run).await.unwrap();
    let forks = [lab.child("one", Some(("base", 9))).await, lab.child("two", Some(("base", 9))).await];
    let doomed = lab.log(lab.key(0, 2), line(0..10, 2.0)).await.unwrap();
    lab.store.seal(lab.run).await.unwrap();
    lab.log(lab.key(0, 3), line(0..10, 3.0)).await.unwrap();
    lab.store.seal(lab.run).await.unwrap();
    // `resolve` comes before any cached answer, and a run's description is cached itself.
    let readable = async |snapshot| {
        let q = QueryRequest { snapshot: Some(snapshot), ..lab.request(QueryKind::Scan) };
        let expired = |e: Option<Error>| match e {
            None => false,
            Some(Error::SnapshotExpired { requested, floor }) => requested == snapshot && floor > snapshot,
            Some(e) => panic!("{e}"),
        };
        let asked = expired(lab.store.resolve(lab.run, &q).await.err());
        let detail = expired(lab.store.run_detail_at(lab.run, Some(snapshot)).await.err());
        let health = expired(lab.store.health(lab.run, Some(snapshot)).await.err());
        assert!(asked == detail && detail == health, "snapshot {snapshot}: {asked} {detail} {health}");
        !asked
    };
    assert!(readable(pinned).await && readable(doomed).await);
    lab.store.metrics.compact(lab.run, 2).await.unwrap();
    assert!(readable(pinned).await && !readable(doomed).await);
    // The pin lasts as long as the last fork that needs it.
    lab.store.runs.soft_delete_run(forks[0], false).await.unwrap();
    assert!(readable(pinned).await);
    lab.store.runs.soft_delete_run(forks[1], false).await.unwrap();
    assert!(!readable(pinned).await);
});

every_mode!(a_run_is_described_as_it_was, env, {
    let lab = Lab::new(env.open().await, 2).await;
    let ids = [MetricSpec::scalar("late"), MetricSpec::fixed_counts("moe")];
    let ids = lab.store.runs.intern_metrics(lab.project, &ids).await.unwrap();
    let schema = SchemaOrPlacementSpec::Routing { experts: 2 };
    let schema_id = lab.store.runs.register_schema(lab.run, &schema).await.unwrap();
    let route = async |seq: i64, steps: std::ops::Range<i64>| {
        let n = steps.clone().count();
        let series = FixedCountsSeries {
            metric: ids[1].id.0,
            schema_id,
            placement_id: 0,
            width: 2,
            steps: steps.collect(),
            times_ms: vec![NULL; n],
            counts: Counts::U32(vec![seq as u32; n * 2]),
        };
        let counts = FixedCountsBatch { series: vec![series] };
        let r = lab.store.append_columns(lab.project, lab.run, lab.key(0, seq), ScalarColumns::default(), counts);
        r.await.unwrap().snapshot
    };
    let nan_at_50 = (0..100).map(|s| (s, if s == 50 { f64::NAN } else { 1.0 }));
    lab.log(lab.key(0, 1), nan_at_50).await.unwrap();
    lab.log(lab.key(1, 1), line(0..50, 1.0)).await.unwrap();
    let one = route(2, 0..10).await;
    lab.store.seal(lab.run).await.unwrap();
    // A correction of steps that are sealed, of scalars as well as counts, and new steps after them.
    lab.log(lab.key(0, 3), [(50, 5.0)].into_iter().chain(line(100..120, 1.0))).await.unwrap();
    let two = route(4, 5..15).await;
    let child = lab.child("child", Some(("base", 59))).await;
    lab.attempt(child, None).await;
    // Neither the past nor the child knows this metric, or anything else from here on.
    let mut c = ScalarColumns::default();
    c.push(ids[0].id.0, Some(7), None, None, 1.0);
    let counts = FixedCountsBatch::default();
    lab.store.append_columns(lab.project, lab.run, lab.key(1, 2), c, counts).await.unwrap();
    lab.log(lab.key(0, 5), line(120..130, 1.0)).await.unwrap();

    // Name, writers, samples, NaNs, and the first and last step.
    let describe = async |run: RunId, snapshot: Option<i64>| {
        let d = lab.store.run_detail_at(run, snapshot).await.unwrap();
        let of = |m: &MetricInfo| (m.name.clone(), m.writers, m.samples, m.nan_count, m.first, m.last);
        d.metrics.iter().map(of).collect::<Vec<_>>()
    };
    let row = |name: &str, writers, samples, nan, first, last| (name.to_owned(), writers, samples, nan, first, last);
    let routed = row("moe", 1, 15, 0, 0, 14);
    for stage in ["live", "sealed", "compacted"] {
        if stage != "compacted" {
            let then = [row("loss", 2, 150, 1, 0, 99), row("moe", 1, 10, 0, 0, 9)];
            assert_eq!(describe(lab.run, Some(one)).await, then, "{stage}");
        }
        let then = [row("loss", 2, 170, 0, 0, 119), routed.clone()];
        assert_eq!(describe(lab.run, Some(two)).await, then, "{stage}");
        assert_eq!(describe(child, None).await, [row("loss", 2, 110, 0, 0, 59), routed.clone()], "{stage}");
        let now = [row("late", 1, 1, 0, 7, 7), row("loss", 2, 180, 0, 0, 129), routed.clone()];
        assert_eq!(describe(lab.run, None).await, now, "{stage}");
        match stage {
            "live" => drop(lab.store.metrics.seal(lab.run).await.unwrap()),
            _ => drop(lab.store.metrics.compact(lab.run, 2).await.unwrap()),
        }
    }
});

every_mode!(the_runs_table_shows_the_newest_visible_values, env, {
    let mut lab = Lab::new(env.open().await, 2).await;
    let (a1, run) = (lab.attempt, lab.run);
    let lr = lab.store.runs.intern_metrics(lab.project, &[MetricSpec::scalar("lr")]).await.unwrap()[0].id.0;
    // Both as the record has them and as the table does, before and after sealing.
    let newest = async |lab: &Lab| {
        let mut seen = vec![];
        for sealed in [false, true] {
            if sealed {
                lab.store.seal(run).await.unwrap();
            } else {
                lab.store.metrics.refresh_live().await.unwrap();
            }
            let r = lab.store.runs.get_run_by_id(run).await.unwrap();
            let q = RunsTableQuery { cols: Some("loss:lst,lr:lst".into()), ..RunsTableQuery::default() };
            let b = lab.store.runs.query_runs_columns(lab.project, &q).await.unwrap().batch;
            for (name, metric) in [("loss:lst", "loss"), ("lr:lst", "lr")] {
                let c = b.column_by_name(name).and_then(|c| c.as_primitive_opt::<Float64Type>());
                let shown = c.filter(|c| c.is_valid(0)).map(|c| c.value(0));
                assert_eq!(r.summary.get(metric).and_then(|s| s.lst), shown, "{name}, sealed {sealed}");
                seen.push(shown);
            }
        }
        assert_eq!(seen[..2], seen[2..], "live and sealed");
        (seen[0], seen[1])
    };
    let log_lr = async |lab: &Lab, seq: i64, step: i64, value: f64| {
        let mut c = ScalarColumns::default();
        c.push(lr, Some(step), None, None, value);
        lab.store.append_columns(lab.project, run, lab.key(0, seq), c, FixedCountsBatch::default()).await.unwrap();
    };
    let reopened = async |lab: Lab| {
        lab.store.close().await.unwrap();
        let Lab { store, project, run, attempt, ranks, loss } = lab;
        drop(store);
        Lab { store: env.open().await, project, run, attempt, ranks, loss }
    };
    lab.log(lab.key(1, 1), [(10, 0.5)]).await.unwrap();
    lab.log(lab.key(0, 10), [(10, 0.25)]).await.unwrap();
    log_lr(&lab, 11, 8, 0.1).await;
    assert_eq!(newest(&lab).await, (Some(0.25), Some(0.1)), "the lower writer wins a tie");
    lab.log(lab.key(1, 2), [(10, 9.0)]).await.unwrap();
    assert_eq!(newest(&lab).await.0, Some(0.25), "also over one that comes later");
    lab.log(lab.key(0, 12), [(5, 7.0)]).await.unwrap();
    assert_eq!(newest(&lab).await.0, Some(0.25), "a backfill is not the newest");
    lab.log(lab.key(0, 3), [(10, 8.0)]).await.unwrap();
    assert_eq!(newest(&lab).await.0, Some(0.25), "a lower seq corrects nothing");
    lab.log(lab.key(0, 13), [(10, 1.5)]).await.unwrap();
    assert_eq!(newest(&lab).await.0, Some(1.5), "a higher one does");
    lab.log(lab.key(1, 3), [(11, 2.0)]).await.unwrap();
    assert_eq!(newest(&lab).await.0, Some(2.0), "a later step wins from any writer");

    // A rewind hides steps before it has any of its own, and with them all there is of `lr`.
    lab.attempt = lab.attempt(run, Some(6)).await;
    assert_eq!(newest(&lab).await, (Some(7.0), None));
    log_lr(&lab, 1, 6, 0.2).await;
    assert_eq!(newest(&lab).await, (Some(7.0), Some(0.2)));
    // What the old attempt still sends is hidden as well.
    lab.log(Key { attempt: a1, ..lab.key(0, 14) }, [(12, 3.0)]).await.unwrap();
    assert_eq!(newest(&lab).await, (Some(7.0), Some(0.2)));

    lab = reopened(lab).await;
    assert_eq!(newest(&lab).await, (Some(7.0), Some(0.2)));
    lab.log(Key { attempt: a1, ..lab.key(0, 15) }, [(4, 6.0)]).await.unwrap();
    assert_eq!(newest(&lab).await.0, Some(7.0));
    // Without the rewind, the first attempt counts again. That is kept although nothing is left to seal.
    lab.store.metrics.delete_attempt(run, GlobalAttemptId(lab.attempt)).await.unwrap();
    assert_eq!(newest(&lab).await, (Some(3.0), Some(0.1)));
    lab = reopened(lab).await;
    assert_eq!(newest(&lab).await, (Some(3.0), Some(0.1)));
});

every_mode!(a_scan_is_charged_for_the_rows_it_returns, env, {
    let lab = Lab::new(env.open().await, 2).await;
    // Dense at first, then a sample that makes the average share of any range tiny.
    let first = lab.log(lab.key(0, 1), line(0..5000, 1.0).into_iter().chain([(1 << 40, 1.0)])).await.unwrap();
    // Hidden from the first snapshot, and half of it replaces what was there.
    let second = lab.log(lab.key(0, 2), line(2500..7500, 2.0)).await.unwrap();
    let mut answers: Vec<Vec<arrow_array::RecordBatch>> = vec![];
    for stage in ["live", "sealed"] {
        for (range, snapshot, rows) in [
            (Some([0, 4096]), first, 4096),
            (Some([0, 4096]), second, 4096),
            (Some([4900, 6000]), first, 100),
            (None, first, 5001),
            (None, second, 7501),
        ] {
            let q = QueryRequest { snapshot: Some(snapshot), step_range: range, ..lab.request(QueryKind::Scan) };
            let scope = lab.store.resolve(lab.run, &q).await.unwrap().scope;
            let what = format!("{stage}, {range:?} at {snapshot}");
            let scan = |rows: usize| lab.store.scan(scope.clone(), ColumnId::ALL.to_vec(), rows * 65);
            let batches = scan(rows).await.unwrap_or_else(|e| panic!("{what}: {e}"));
            assert_eq!(batches.iter().map(|b| b.num_rows()).sum::<usize>(), rows, "{what}");
            for short in [rows - 1, rows / 2, 1, 0] {
                let e = scan(short).await.err();
                assert!(matches!(e, Some(Error::TooLarge(_))), "{what}, room for {short}: {e:?}");
            }
            answers.push(batches);
        }
        lab.store.seal(lab.run).await.unwrap();
    }
    assert_eq!(answers[..5], answers[5..]);
});

every_mode!(a_gap_between_steps_costs_nothing, env, {
    let lab = Lab::new(env.open().await, 2).await;
    const FAR: i64 = 1 << 59;
    // Enough samples for tiles, from two writers, then one of each beyond any table of buckets.
    for rank in 0..2 {
        let spike = |s: i64| (s, if s == 3000 { 50.0 } else { 1.0 });
        lab.log(lab.key(rank, 1), (0..8192).chain([FAR]).map(spike)).await.unwrap();
    }
    for stage in ["live", "sealed"] {
        lab.store.recount(lab.run).await.unwrap();
        let r = lab.store.runs.get_run_by_id(lab.run).await.unwrap();
        assert_eq!((r.spike_count, r.nan_count), (2, 0), "{stage}");
        let hits = lab.find(Test::Above { value: 40.0 }).await;
        assert_eq!(hits, [(3000, 50.0); 2], "{stage}");
        for kind in [QueryKind::Bands, QueryKind::Chart] {
            for range in [None, Some([0, 8192])] {
                let q = QueryRequest { step_range: range, max_buckets: 64, ..lab.request(kind) };
                let b = lab.ask(lab.run, q).await.batch;
                let count = b.column_by_name("count").unwrap().as_primitive::<Int64Type>().values().iter().sum::<i64>();
                assert_eq!(count, if range.is_none() { 2 * 8193 } else { 2 * 8192 }, "{stage}");
            }
        }
        lab.store.seal(lab.run).await.unwrap();
    }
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

every_mode!(bins_of_a_histogram_are_not_taken_for_experts, env, {
    let mut store = env.open().await;
    let lab = Lab::new(store.clone(), 1).await;
    let names = ["moe/0/counts", "moe/1/counts", "act/0/expert_hist", "act/1/expert_hist", "both/0/n", "both/1/n"];
    let specs = names.map(MetricSpec::fixed_counts);
    let ids = store.runs.intern_metrics(lab.project, &specs).await.unwrap();
    let edges = vec![0.0, 1.0, 2.0, 3.0, 4.0];
    let mut schemas = vec![];
    for spec in [SchemaOrPlacementSpec::Routing { experts: 4 }, SchemaOrPlacementSpec::Histogram { edges }] {
        schemas.push(store.runs.register_schema(lab.run, &spec).await.unwrap());
    }
    // The last metric holds bins at first and experts later on.
    let of = [(0, 0, 0), (1, 0, 0), (2, 1, 0), (3, 1, 0), (4, 1, 0), (5, 1, 0), (5, 0, 1)];
    let series = of.map(|(metric, schema, step): (usize, usize, i64)| FixedCountsSeries {
        metric: ids[metric].id.0,
        schema_id: schemas[schema],
        placement_id: 0,
        width: 4,
        times_ms: vec![NULL],
        counts: Counts::U32(vec![1, 2, 3, 4]),
        steps: vec![step],
    });
    let counts = FixedCountsBatch { series: series.into() };
    store.append_columns(lab.project, lab.run, lab.key(0, 1), ScalarColumns::default(), counts).await.unwrap();
    let run = lab.run;
    drop(lab);
    for stage in ["live", "sealed", "opened again"] {
        match stage {
            "sealed" => assert!(store.seal(run).await.unwrap() > 0),
            "opened again" => {
                // The index of a segment says nothing about schemas, so this is what an old one looks like.
                store.close().await.unwrap();
                drop(store);
                store = env.reopen().await;
            }
            _ => {}
        }
        let d = store.run_detail(run).await.unwrap();
        let kind = |n: &str| d.metrics.iter().find(|m| m.name == n).unwrap().counts.unwrap();
        use CountKind::*;
        assert_eq!(names.map(kind), [Routing, Routing, Histogram, Histogram, Histogram, Mixed], "{stage}");
        let group = |metric: usize| {
            let g = d.groups.iter().find(|g| g.metrics.contains(&ids[metric].id)).unwrap();
            QueryRequest { groups: vec![g.key.clone()], ..QueryRequest::new(QueryKind::RoutingSum) }
        };
        let rows = async |q| store.query(run, &q).await.map(|a| a.1.batch.num_rows());
        assert_eq!((rows(group(0)).await.unwrap(), rows(group(2)).await.unwrap()), (8, 0), "{stage}");
        assert!(matches!(rows(group(5)).await, Err(Error::Invalid(m)) if m.contains("both/1/n")), "{stage}");
        // Whoever names a metric means it.
        let named =
            QueryRequest { metrics: vec![MetricRef::Id(ids[2].id.0)], ..QueryRequest::new(QueryKind::RoutingSum) };
        assert_eq!(rows(named).await.unwrap(), 4, "{stage}");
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

every_mode!(totals_count_past_the_limit_of_a_find, env, {
    let lab = Lab::new(env.open().await, 1).await;
    let last = lab.store.runs.intern_metrics(lab.project, &[MetricSpec::scalar("z")]).await.unwrap()[0].id.0;
    let n = MAX_FIND as i64 + 50_000;
    for seq in 1..=5 {
        let mut c = ScalarColumns::default();
        for step in (seq - 1) * n / 5..seq * n / 5 {
            c.push(lab.loss, Some(step), None, None, f64::NAN);
            c.push(last, Some(step), None, None, if step == n - 300 { 50.0 } else { 1.0 });
        }
        let none = FixedCountsBatch::default();
        lab.store.append_columns(lab.project, lab.run, lab.key(0, seq), c, none).await.unwrap();
    }
    lab.store.recount(lab.run).await.unwrap();
    let run = lab.store.runs.get_run_by_id(lab.run).await.unwrap();
    assert_eq!((run.nan_count, run.spike_count), (n as i32, 1));
    let health = lab.store.health(lab.run, None).await.unwrap();
    let top = health.spikes.top.as_ref().map(|t| (t.metric.as_str(), t.step, t.value));
    assert_eq!((health.nans.count as i64, health.nans.attempts, health.spikes.count), (n, vec![1], 1));
    assert_eq!(top, Some(("z", n - 300, 50.0)));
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

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_slowest_rank_took_longest_even_if_another_did_more() {
    let env = Env { dir: tempfile::tempdir().unwrap(), pg: None, mode: Mode::File };
    let lab = Lab::new(env.open().await, 1).await;
    let rank = |rank: i32, spans: [(i64, i64); 3]| {
        let span = |(i, (start, dur)): (usize, (i64, i64))| {
            let (start_ns, dur_ns) = (start * 1_000_000, dur * 1_000_000);
            Span { start_ns, dur_ns, parent: (i > 0).then_some(0), ..Span::default() }
        };
        RankTrace { rank, spans: spans.into_iter().enumerate().map(span).collect(), ..RankTrace::default() }
    };
    // 140 ms of work in 100 ms, against two calls with a wait between them.
    let ranks = vec![rank(0, [(0, 100), (0, 80), (20, 60)]), rank(1, [(0, 120), (0, 40), (80, 40)])];
    let info = lab.store.put_trace(lab.run, TraceUpload { step: 7, ranks }).await.unwrap();
    assert_eq!((info.ranked_by, info.straggler_rank, info.p50_ms, info.max_ms), (Basis::Elapsed, 1, 100.0, 120.0));
    let times = async |store: &Store| {
        let s = store.trace_summary(lab.run, None).await.unwrap();
        assert_eq!(store.rank_trace(lab.run, None, Pick::Slowest).await.unwrap().2.rank, s.straggler_rank);
        let ranks: Vec<_> = s.ranks.iter().map(|r| (r.elapsed_ms, r.total_ms)).collect();
        (s.ranked_by, s.straggler_rank, ranks)
    };
    assert_eq!(times(&lab.store).await, (Basis::Elapsed, 1, vec![(Some(100.0), 140.0), (Some(120.0), 120.0)]));
    lab.store.close().await.unwrap();

    // The file as earlier versions wrote it, without that part of its header.
    let dir = env.dir.path().join(format!("tables/{}", lab.run));
    let file = std::fs::read_dir(dir).unwrap().next().unwrap().unwrap().path();
    let mut bytes = std::fs::read(&file).unwrap();
    let new = br#","elapsed_ns":[100000000,120000000]"#;
    let at = bytes.windows(new.len()).position(|w| w == new).unwrap();
    bytes[at..at + new.len()].fill(b' ');
    std::fs::write(&file, bytes).unwrap();
    let store = Store::open(StoreConfig { read_only: true, ..env.config() }).await.unwrap();
    assert_eq!(times(&store).await, (Basis::Work, 0, vec![(None, 140.0), (None, 120.0)]));
}

/// A restored directory without some of its profiles or rollouts is not a good one.
#[tokio::test]
async fn the_check_reads_profiles_and_rollouts() {
    let env = Env { dir: tempfile::tempdir().unwrap(), pg: None, mode: Mode::File };
    let lab = Lab::new(env.open().await, 1).await;
    lab.store.put_trace(lab.run, profile(1, 3, 4)).await.unwrap();
    let episodes = vec![Rollout { episode_id: 1, prompt: "A".into(), completion: "B".into(), ..Rollout::default() }];
    lab.store.put_rollouts(lab.run, RolloutUpload { step: 1, max_tokens: None, episodes }).await.unwrap();
    lab.store.close().await.unwrap();
    let paths: Vec<_> = lab.store.runs.all_tables().await.unwrap().into_iter().map(|f| f.path).collect();
    drop(lab);
    let check = async || {
        let store = Store::open(StoreConfig { read_only: true, ..env.config() }).await.unwrap();
        let r = trk_store::check::integrity(&store).await.unwrap();
        assert_eq!(r.tables, 2);
        r.problems
    };
    assert_eq!(check().await, [] as [String; 0]);
    for path in paths {
        let file = env.dir.path().join(&path);
        let whole = std::fs::read(&file).unwrap();
        // Gone, cut short, and with other bytes in place of its columns.
        let mut blank = whole.clone();
        blank[4..whole.len() / 4].fill(0);
        for damaged in [None, Some(whole[..whole.len() - 1].to_vec()), Some(blank)] {
            match &damaged {
                None => std::fs::remove_file(&file).unwrap(),
                Some(d) => std::fs::write(&file, d).unwrap(),
            }
            let found = check().await;
            assert!(found.len() == 1 && found[0].starts_with(&path), "{:?}: {found:?}", damaged.map(|d| d.len()));
        }
        std::fs::write(&file, whole).unwrap();
    }
    assert_eq!(check().await, [] as [String; 0]);
}

every_mode!(a_step_logged_again_has_another_revision, env, {
    let lab = Lab::new(env.open().await, 1).await;
    let (store, run) = (&lab.store, lab.run);
    let child = lab.child("child", Some(("base", 100))).await;
    let up = |step, text: &str| {
        let episode = Rollout { episode_id: 1, completion: text.into(), ..Rollout::default() };
        RolloutUpload { step, max_tokens: None, episodes: vec![episode] }
    };
    let revisions = async |store: &Arc<Store>, run| {
        let (rollouts, traces) = (store.rollout_steps(run).await.unwrap(), store.traces(run).await.unwrap());
        let traces: Vec<i64> = traces.iter().map(|t| t.revision).collect();
        (rollouts.iter().map(|r| r.revision).collect::<Vec<i64>>(), traces)
    };
    for step in [10, 20] {
        store.put_rollouts(run, up(step, "one")).await.unwrap();
        store.put_trace(run, profile(step, 2, 4)).await.unwrap();
    }
    let before = revisions(store, run).await;
    assert!(before.0[0] != before.0[1] && before.1[0] != before.1[1], "{before:?}");
    assert_eq!(revisions(store, child).await, before);
    // As many episodes, and a profile of the same size.
    store.put_rollouts(run, up(20, "two")).await.unwrap();
    let info = store.put_trace(run, profile(20, 2, 4)).await.unwrap();
    let after = revisions(store, run).await;
    assert_eq!((after.0[0], after.1[0]), (before.0[0], before.1[0]), "step 10 is what it was");
    assert!(after.0[1] != before.0[1] && after.1[1] != before.1[1], "{before:?} {after:?}");
    assert_eq!(info.revision, after.1[1]);
    // Both are exact in JSON numbers, which are doubles to a browser.
    assert!(after.0.iter().chain(&after.1).all(|r| (1..1 << 53).contains(r)), "{after:?}");
    assert_eq!(revisions(store, child).await, after);
    lab.store.close().await.unwrap();
    drop(lab);
    assert_eq!(revisions(&env.reopen().await, run).await, after);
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

    let (version, files) = (store.rollout_version(run).await.unwrap(), store.rollout_files(run).await.unwrap());
    store.put_rollouts(run, up(20, vec![ep(5, "B", "math", 1.0, 9)])).await.unwrap();
    assert_ne!(store.rollout_version(run).await.unwrap(), version);
    let renewed = store.rollout_files(run).await.unwrap();
    let changed: Vec<bool> = files.iter().zip(&renewed).map(|(a, b)| a.path != b.path).collect();
    assert_eq!(changed, [false, true, false], "new episodes are in a new file");
    assert_eq!(store.healthy_rollout(run, 30, 9).await.unwrap().episode.rollout.episode_id, 5);
    lab.store.close().await.unwrap();
    drop(lab);
    let store = env.reopen().await;
    let mut index = vec![];
    for f in store.rollout_files(run).await.unwrap() {
        index.extend(store.rollout_outlines(&f).await.unwrap().iter().map(|r| (f.step, r.episode_id)));
    }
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

every_mode!(compacting_old_group_preserves_newer_snapshots, env, {
    let lab = Lab::new(env.open().await, 1).await;
    // Group 0 (revs 1..=2): overwrite step 0 across two L0 segments so compaction drops a row.
    let r1 = lab.log(lab.key(0, 1), [(0, 1.0)]).await.unwrap();
    lab.store.seal(lab.run).await.unwrap();
    let r2 = lab.log(lab.key(0, 2), [(0, 2.0)]).await.unwrap();
    lab.store.seal(lab.run).await.unwrap();
    // Pin a fork at r2 so interval(pins, seg) keeps [r1, r2] separate from later segments.
    let _child = lab.fork("pin-at-r2", "base", 0, r2).await;
    // Group 1 (revs > r2): two newer segments with no overwrites so covered == r4 > r3 > r2.
    let r3 = lab.log(lab.key(0, 3), [(1, 3.0)]).await.unwrap();
    lab.store.seal(lab.run).await.unwrap();
    let r4 = lab.log(lab.key(0, 4), [(2, 4.0)]).await.unwrap();
    lab.store.seal(lab.run).await.unwrap();
    assert!(r1 < r2 && r2 < r3 && r3 < r4);

    // Compacting group 0 drops 1 row (part.rows < before) with max(retired.rev_hi) == r2 < r3 < covered (r4).
    let merged = lab.store.metrics.compact(lab.run, 2).await.unwrap();
    assert!(merged >= 1);
    let head = lab.store.runs.run_head(lab.run).await.unwrap();
    assert_eq!(head.snapshot_floor, r2, "floor must advance only to max retired rev_hi, not covered");

    // Snapshot r3 (strictly newer than the retired group's rev_hi, older than covered) stays valid!
    assert_eq!(lab.samples(lab.run, ViewName::Lineage, None, Some(r3)).await, [(0, 2.0), (1, 3.0)]);
    // Snapshot r1 (< floor = r2, unpinned) is properly expired.
    let err = lab.store.query(lab.run, &QueryRequest { snapshot: Some(r1), ..lab.request(QueryKind::Scan) }).await;
    assert!(matches!(err, Err(Error::SnapshotExpired { requested, floor }) if requested == r1 && floor == r2));
});

every_mode!(small_scalar_segments_emit_sidecar_and_skip_rebuild, env, {
    let lab = Lab::new(env.open().await, 1).await;
    // 100 rows (< MIN_TILED = 4096) with multiple columns so the Parquet file is larger than its
    // compact .trkp index; opening must read the sidecar rather than scanning every row to rebuild.
    lab.log(lab.key(0, 1), line(0..100, 2.5)).await.unwrap();
    lab.store.seal(lab.run).await.unwrap();
    let parts = lab.store.runs.list_parts(lab.run).await.unwrap();
    assert_eq!(parts.len(), 1);
    let part = &parts[0];
    assert!(part.sidecar.is_some(), "small scalar segments must still emit a compact .trkp Index");
    assert!(part.sidecar_bytes > 0);
    // Open directly and confirm the sidecar was loaded (not rebuilt in memory).
    let io = lab.store.blobs().clone();
    let seg = Segment::new(part.clone(), io.clone());
    let opened = seg.open().unwrap();
    assert_eq!(opened.index.rows(), 100);
    assert!(opened.uses_sidecar_file(), "small segment must load its on-disk .trkp instead of rebuilding");
    let lab = lab.reopen(&env).await;
    assert_eq!(lab.lineage(lab.run).await, line(0..100, 2.5));
});

#[tokio::test]
async fn deterministic_l0_seal_paths_and_wal_queue_backpressure() {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = StoreConfig { background: false, ..StoreConfig::new(Mode::File, dir.path()) };
    cfg.engine.wal_queue_bytes = 4096;
    let store = Store::open(cfg).await.unwrap();
    let lab = Lab::new(store.clone(), 1).await;
    let r1 = lab.log(lab.key(0, 1), line(0..16, 1.0)).await.unwrap();
    lab.store.seal(lab.run).await.unwrap();
    let parts = lab.store.runs.list_parts(lab.run).await.unwrap();
    assert_eq!(parts.len(), 1);
    let expected = format!("segments/{}/a{}-l0-r0-{r1}-e0.scalars.parquet", lab.run, lab.attempt);
    assert_eq!(parts[0].path, expected, "L0 seal paths must be deterministic per (attempt, from, covered, epoch)");
    // Repeated seal with the same covered_rev, parts, and receipts is an idempotent no-op.
    let v_before = lab.store.runs.manifest_version(lab.run).await.unwrap();
    let receipts = lab.store.runs.receipts(lab.run).await.unwrap();
    assert!(!receipts.is_empty());
    let retry = trk_store::SealCommit {
        run: lab.run,
        from_rev: Some(0),
        covered_rev: r1,
        parts: parts.clone(),
        receipts,
        ..trk_store::SealCommit::default()
    };
    lab.store.runs.commit_seal(&retry).await.unwrap();
    assert_eq!(lab.store.runs.list_parts(lab.run).await.unwrap().len(), 1);
    assert_eq!(lab.store.runs.manifest_version(lab.run).await.unwrap(), v_before);

    // Regression: an in-memory `update_live` followed by a seal with matching live data must still
    // journal `Op::Run` so the live summary survives reopen.
    let live = trk_store::LiveSummary {
        last_step: Some(99),
        latest: vec![("loss".into(), 42.0)],
        ..trk_store::LiveSummary::default()
    };
    lab.store.runs.update_live(lab.run, &live).await.unwrap();
    let persist = trk_store::SealCommit { run: lab.run, covered_rev: r1, live, ..trk_store::SealCommit::default() };
    lab.store.runs.commit_seal(&persist).await.unwrap();
    let run = lab.run;
    lab.store.close().await.unwrap();
    drop((lab, store));
    let reopened =
        Store::open(StoreConfig { background: false, ..StoreConfig::new(Mode::File, dir.path()) }).await.unwrap();
    let r = reopened.runs.get_run_by_id(run).await.unwrap();
    assert_eq!(r.last_step, Some(99));
    assert_eq!(r.summary["loss"].lst, Some(42.0));
}

#[tokio::test]
async fn append_returns_busy_when_wal_queue_is_saturated_and_recovers() {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = StoreConfig { background: false, ..StoreConfig::new(Mode::File, dir.path()) };
    // 1 KiB queue allows only a single in-flight batch at a time.
    cfg.engine.wal_queue_bytes = 1024;
    let store = Store::open(cfg).await.unwrap();
    let lab = Lab::new(store.clone(), 1).await;
    let results = futures::future::join_all((1..=8).map(|seq| lab.log(lab.key(0, seq), line(seq..seq + 1, 1.0)))).await;
    let busy = results.iter().filter(|r| matches!(r, Err(Error::Busy(_)))).count();
    let ok = results.iter().filter(|r| r.is_ok()).count();
    assert!(ok >= 1, "at least one batch must proceed: {results:?}");
    assert!(busy >= 1, "concurrent bursts exceeding wal_queue_bytes must return Busy: {results:?}");
    // Once in-flight batches settle, the WAL budget recovers completely.
    lab.log(lab.key(0, 100), line(100..101, 2.0)).await.unwrap();
    lab.store.close().await.unwrap();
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
        ..trk_store::CompactionSwap::default()
    };
    let err = lab.store.runs.commit_compaction(lab.run, &bad_swap).await.unwrap_err();
    assert!(matches!(err, Error::Conflict(_)), "{err:?}");
    lab.store.close().await.unwrap();
}

#[cfg(feature = "sqlite")]
#[tokio::test(flavor = "multi_thread")]
async fn sqlite_purge_detaches_surviving_forks_preserves_monotonic_ids_and_guards_wal_page_size() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = StoreConfig { background: false, ..StoreConfig::new(Mode::Sqlite, dir.path()) };
    let store = Store::open(cfg.clone()).await.unwrap();
    let proj = store.runs.ensure_project("org", "p").await.unwrap();
    let parent = store.create_run(proj.id, CreateRun { name: "parent".into(), ..CreateRun::default() }).await.unwrap();
    let child = store
        .create_run(
            proj.id,
            CreateRun {
                name: "child".into(),
                history_parent: Some(ForkSpec {
                    parent_run: "parent".into(),
                    fork_step_inclusive: 10,
                    pinned_snapshot: None,
                }),
                ..CreateRun::default()
            },
        )
        .await
        .unwrap();
    let sample_proj = store.runs.ensure_project("org", "sample").await.unwrap();
    let extra =
        store.create_run(sample_proj.id, CreateRun { name: "extra".into(), ..CreateRun::default() }).await.unwrap();
    assert!(extra.run_id > child.run_id);

    // Purging a parent while a forked child survives must detach FK cleanly (no FK constraint error).
    store.runs.import(vec![trk_store::catalog::Op::Purge { runs: vec![RunId(parent.run_id)] }]).await.unwrap();
    // Purging the highest run ID via `replace_sample` (going through `Catalog::write`) and reopening
    // must persist `Op::Next` and never reuse that `RunId`.
    store
        .runs
        .import(vec![trk_store::catalog::Op::Sample { runs: vec![RunId(extra.run_id)], ours: true }])
        .await
        .unwrap();
    let replaced = store.runs.replace_sample(sample_proj.id, vec![]).await.unwrap();
    assert_eq!(replaced.runs, vec![RunId(extra.run_id)]);
    store.close().await.unwrap();
    drop(store);

    let reopened = Store::open(cfg.clone()).await.unwrap();
    let child_rec = reopened.run("p", "child").await.unwrap();
    assert!(child_rec.history_parent.is_none());
    let next_run =
        reopened.create_run(proj.id, CreateRun { name: "after-purge".into(), ..CreateRun::default() }).await.unwrap();
    assert!(next_run.run_id > extra.run_id, "RunId {} reused <= purged {}", next_run.run_id, extra.run_id);
    reopened.close().await.unwrap();
    drop(reopened);

    // Crafted -wal with mismatched page size is rejected before opening SQLite (CVE-2026-119375 guard).
    let mut bad_wal = vec![0u8; 32];
    bad_wal[0..4].copy_from_slice(&0x377f_0682u32.to_be_bytes());
    bad_wal[8..12].copy_from_slice(&16_384u32.to_be_bytes());
    std::fs::write(dir.path().join("catalog.db-wal"), &bad_wal).unwrap();
    let err = Store::open(StoreConfig { read_only: true, ..cfg }).await.err().unwrap();
    assert!(matches!(&err, Error::Corrupt(m) if m.contains("page size")), "{err:?}");
}

#[cfg(feature = "sqlite")]
#[tokio::test(flavor = "multi_thread")]
async fn sqlite_persists_schema6_blobs_artifacts_custom_tables_and_sweeps() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = StoreConfig { background: false, ..StoreConfig::new(Mode::Sqlite, dir.path()) };
    let store = Store::open(cfg.clone()).await.unwrap();
    let proj = store.runs.ensure_project("org", "p").await.unwrap();
    let r = store.create_run(proj.id, CreateRun { name: "r1".into(), ..CreateRun::default() }).await.unwrap();
    let run_id = RunId(r.run_id);

    // Blob + Artifact + Version + Alias + Edge + Custom Table + Sweep
    let blob = store
        .put_blob_direct("org", bytes::Bytes::from_static(b"hello-sqlite-blob"), Some("text/plain".into()))
        .await
        .unwrap();
    let art = store
        .runs
        .create_artifact_version(
            proj.id,
            &trk_core::artifact::CreateArtifact {
                name: "dataset".into(),
                kind: trk_core::artifact::ArtifactKind::Dataset,
                description: Some("v0".into()),
                metadata: serde_json::json!({"split": "train"}),
                aliases: vec!["latest".into(), "gold".into()],
                files: vec![trk_core::artifact::ArtifactFile {
                    path: "a.txt".into(),
                    blake3: Some(blob.blake3.clone()),
                    size: blob.size,
                    content_type: blob.content_type.clone(),
                    uri: None,
                }],
                producer_run: Some("r1".into()),
                producer_step: Some(5),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let batch = trk_store::json_table_to_batch(
        &["k".into(), "v".into()],
        &[vec![serde_json::json!("a"), serde_json::json!(1)], vec![serde_json::json!("b"), serde_json::json!(2)]],
    )
    .unwrap();
    store.put_custom_table(run_id, "eval_rows", 5, batch).await.unwrap();
    let sw = store
        .runs
        .upsert_sweep(proj.id, Some("sw1"), Some(serde_json::json!({"method": "grid"})), Some("d".into()), None)
        .await
        .unwrap();
    // Schema7: cooperative stop_requested + compressed console chunk persistence.
    let att = store.create_attempt(run_id, AttemptSpec::default()).await.unwrap();
    let wr =
        store.runs.register_writer(run_id, &WriterSpec { label: "r0".into(), ..WriterSpec::default() }).await.unwrap();
    store
        .put_console_chunk(
            run_id,
            trk_core::console::ConsoleChunkUpload {
                attempt: Some(att.attempt_id),
                writer: Some(wr.id.0),
                writer_label: Some("r0".into()),
                chunk_seq: 0,
                stream: trk_core::console::ConsoleStream::Stdout,
                time_ms: Some(1_000),
                lines: vec!["hello sqlite console".into()],
            },
        )
        .await
        .unwrap();
    store.request_stop(run_id, Some("test".into())).await.unwrap();
    store.close().await.unwrap();
    drop(store);

    // Reopen and verify all schema6 + schema7 entities persisted cleanly.
    let reopened = Store::open(cfg.clone()).await.unwrap();
    assert!(reopened.runs.get_run_by_id(run_id).await.unwrap().stop_requested);
    assert_eq!(reopened.runs.all_console_chunks().await.unwrap().len(), 1);
    let got_blob = reopened.runs.get_blob("org", &blob.blake3).await.unwrap().unwrap();
    assert_eq!(got_blob.size, blob.size);
    let got_art = reopened.runs.get_artifact(proj.id, "dataset", "gold").await.unwrap();
    assert_eq!(got_art.version.id, art.version.id);
    assert_eq!(got_art.version.producer_run, Some(run_id));
    let tbls = reopened.list_run_tables(run_id).await.unwrap();
    assert_eq!(tbls.len(), 1);
    assert_eq!(tbls[0].name, "eval_rows");
    let got_sw = reopened.runs.get_sweep(proj.id, &sw.name).await.unwrap();
    assert_eq!(got_sw.id, sw.id);

    // Remove alias `gold` (exercising `Op::ArtifactAliasRemove`) and purge the producer run.
    reopened
        .runs
        .patch_artifact(
            proj.id,
            "dataset",
            "v1",
            &trk_core::artifact::PatchArtifact { aliases_remove: vec!["gold".into()], ..Default::default() },
        )
        .await
        .unwrap();
    reopened.runs.import(vec![trk_store::catalog::Op::Purge { runs: vec![run_id] }]).await.unwrap();
    reopened.close().await.unwrap();
    drop(reopened);

    let after = Store::open(cfg).await.unwrap();
    assert!(after.runs.get_artifact(proj.id, "dataset", "gold").await.is_err());
    let detached = after.runs.get_artifact(proj.id, "dataset", "latest").await.unwrap();
    assert_eq!(detached.version.producer_run, None);
    after.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn copy_store_preserves_fork_snapshot_when_parent_keeps_logging_and_overwrites() {
    let src_dir = tempfile::tempdir().unwrap();
    let dst_dir = tempfile::tempdir().unwrap();
    let src =
        Store::open(StoreConfig { background: false, ..StoreConfig::new(Mode::File, src_dir.path()) }).await.unwrap();
    let proj = src.runs.claim_project("org", "p", "ext-p").await.unwrap();
    let m = src.runs.intern_metrics(proj.id, &[MetricSpec::scalar("loss")]).await.unwrap()[0].id;

    let parent = src.create_run(proj.id, CreateRun { name: "parent".into(), ..CreateRun::default() }).await.unwrap();
    let p_id = RunId(parent.run_id);
    let p_w =
        src.runs.register_writer(p_id, &WriterSpec { label: "r0".into(), ..WriterSpec::default() }).await.unwrap();
    let p_a = src.create_attempt(p_id, AttemptSpec::default()).await.unwrap();
    let mut c1 = ScalarColumns::default();
    for s in 0..=10 {
        c1.push(m.0, Some(s), None, None, 100.0 + s as f64);
    }
    src.append_columns(
        proj.id,
        p_id,
        Key { attempt: p_a.attempt_id, writer: p_w.id.0, seq: 1 },
        c1,
        FixedCountsBatch::default(),
    )
    .await
    .unwrap();
    let fork_pin = src.metrics.head(p_id).await.unwrap();

    // Child forks at step 5 pinned to `fork_pin`.
    let child = src
        .create_run(
            proj.id,
            CreateRun {
                name: "child".into(),
                history_parent: Some(ForkSpec {
                    parent_run: "parent".into(),
                    fork_step_inclusive: 5,
                    pinned_snapshot: Some(fork_pin),
                }),
                ..CreateRun::default()
            },
        )
        .await
        .unwrap();
    let c_id = RunId(child.run_id);
    let c_w =
        src.runs.register_writer(c_id, &WriterSpec { label: "r0".into(), ..WriterSpec::default() }).await.unwrap();
    let c_a = src.create_attempt(c_id, AttemptSpec::default()).await.unwrap();
    let mut cc = ScalarColumns::default();
    cc.push(m.0, Some(6), None, None, 50.0);
    src.append_columns(
        proj.id,
        c_id,
        Key { attempt: c_a.attempt_id, writer: c_w.id.0, seq: 1 },
        cc,
        FixedCountsBatch::default(),
    )
    .await
    .unwrap();

    // Parent continues logging past `fork_pin` AND overwrites step 2!
    let mut c2 = ScalarColumns::default();
    c2.push(m.0, Some(2), None, None, 999.0);
    for s in 11..=20 {
        c2.push(m.0, Some(s), None, None, 200.0 + s as f64);
    }
    src.append_columns(
        proj.id,
        p_id,
        Key { attempt: p_a.attempt_id, writer: p_w.id.0, seq: 2 },
        c2,
        FixedCountsBatch::default(),
    )
    .await
    .unwrap();
    // Soft-delete parent with detach=true while child lives!
    src.delete_run(p_id, true).await.unwrap();
    src.seal(p_id).await.unwrap();
    src.seal(c_id).await.unwrap();

    let dst =
        Store::open(StoreConfig { background: false, ..StoreConfig::new(Mode::File, dst_dir.path()) }).await.unwrap();
    trk_store::copy_store(&src, &dst).await.unwrap();

    let dst_proj = dst.project("p").await.unwrap();
    assert_eq!(dst_proj.external_name.as_deref(), Some("ext-p"));
    let dst_child = dst.run("p", "child").await.unwrap();
    let dst_m = dst.runs.metrics(dst_proj.id).await.unwrap().by_name["loss"];
    let q = QueryRequest {
        metrics: vec![MetricRef::Id(dst_m.0)],
        view: trk_core::api::ViewName::Lineage,
        ..QueryRequest::new(QueryKind::Scan)
    };
    let batch = dst.query(dst_child.id, &q).await.unwrap().1.batch;
    let steps = batch.column_by_name("step").unwrap().as_primitive::<arrow_array::types::Int64Type>().values();
    let vals = batch.column_by_name("value").unwrap().as_primitive::<arrow_array::types::Float64Type>().values();
    let pairs: Vec<(i64, f64)> = steps.iter().copied().zip(vals.iter().copied()).collect();
    // Child MUST inherit parent's pre-fork steps 0..=5 with original step-2 value (102.0, NOT 999.0) + own step 6!
    assert_eq!(pairs, vec![(0, 100.0), (1, 101.0), (2, 102.0), (3, 103.0), (4, 104.0), (5, 105.0), (6, 50.0)]);
    // Parent remains soft-deleted in destination!
    assert!(dst.run("p", "parent").await.is_err());

    src.close().await.unwrap();
    dst.close().await.unwrap();
}

every_mode!(auth_catalog_persists_users_members_keys_and_sessions, env, {
    use trk_core::auth::{
        ApiKeyId, ApiKeyRecord, CreateUserRequest, PatchUserRequest, Role, SessionRecord, hash_secret,
    };

    let store = env.open().await;
    // OAuth upsert creates user; second upsert with same (provider, sub) updates profile.
    let u1 = store
        .runs
        .upsert_oauth_user(
            "google",
            "sub-1",
            "Alice@Lab.AI",
            Some("Alice".into()),
            Some("https://example.com/a.png".into()),
            Role::Viewer,
            false,
        )
        .await
        .unwrap();
    assert_eq!(u1.email, "alice@lab.ai");
    assert_eq!(u1.role, Role::Viewer);

    let u1b = store
        .runs
        .upsert_oauth_user("google", "sub-1", "alice@lab.ai", Some("Alice A".into()), None, Role::Viewer, true)
        .await
        .unwrap();
    assert_eq!(u1b.id, u1.id);
    assert_eq!(u1b.role, Role::Admin);
    assert_eq!(u1b.name.as_deref(), Some("Alice A"));

    let u2 = store
        .runs
        .create_user(&CreateUserRequest {
            email: "bob@lab.ai".into(),
            name: Some("Bob".into()),
            role: Role::None,
            disabled: false,
        })
        .await
        .unwrap();
    store.runs.set_project_member("proj-a", u2.id, Role::Writer).await.unwrap();
    store.runs.set_project_member("proj-b", u2.id, Role::Viewer).await.unwrap();
    store.runs.remove_project_member("proj-b", u2.id).await.unwrap();

    let key_hash = hash_secret("trk_k_test_secret_1234567890");
    let key = store
        .runs
        .create_api_key(&ApiKeyRecord {
            id: ApiKeyId(0),
            user_id: u2.id,
            name: "ci".into(),
            prefix: "trk_k_test_sec".into(),
            key_hash: key_hash.clone(),
            role: Role::Writer,
            projects: vec!["proj-a".into()],
            created_at: 1000,
            expires_at: Some(9_000_000_000_000),
            last_used_at: None,
            revoked_at: None,
        })
        .await
        .unwrap();

    let sess_hash = hash_secret("trk_s_test_session_1234567890");
    store
        .runs
        .create_session(&SessionRecord {
            id: "sess_test1".into(),
            user_id: u1.id,
            token_hash: sess_hash.clone(),
            created_at: 1000,
            expires_at: 9_000_000_000_000,
            last_seen_at: Some(1000),
            revoked_at: None,
        })
        .await
        .unwrap();

    store.close().await.unwrap();
    drop(store);

    // Reopen from durable storage (`file`, `sqlite`, or `local` PostgreSQL) and verify everything survived!
    let reopened = env.open().await;
    let users = reopened.runs.list_users().await.unwrap();
    assert_eq!(users.len(), 2);
    let got_u1 = reopened.runs.get_user_by_email("ALICE@lab.ai").await.unwrap().unwrap();
    assert_eq!(got_u1.role, Role::Admin);
    assert_eq!(got_u1.provider_sub.as_deref(), Some("sub-1"));

    let members = reopened.runs.user_memberships(u2.id).await.unwrap();
    assert_eq!(members.len(), 1);
    assert_eq!((members[0].project.as_str(), members[0].role), ("proj-a", Role::Writer));

    let got_key = reopened.runs.find_api_key_by_hash(&key_hash).await.unwrap().unwrap();
    assert_eq!(got_key.id, key.id);
    assert_eq!(got_key.projects, vec!["proj-a".to_owned()]);

    let got_sess = reopened.runs.find_session_by_hash(&sess_hash).await.unwrap().unwrap();
    assert_eq!(got_sess.id, "sess_test1");
    assert_eq!(got_sess.user_id, u1.id);

    // Revoke key & session and disable user, then verify durability across another reopen.
    reopened.runs.revoke_api_key(key.id).await.unwrap();
    reopened.runs.revoke_session("sess_test1").await.unwrap();
    reopened.runs.patch_user(u2.id, &PatchUserRequest { disabled: Some(true), ..Default::default() }).await.unwrap();
    reopened.close().await.unwrap();
    drop(reopened);

    let final_store = env.open().await;
    assert!(final_store.runs.find_api_key_by_hash(&key_hash).await.unwrap().unwrap().revoked_at.is_some());
    assert!(final_store.runs.find_session_by_hash(&sess_hash).await.unwrap().unwrap().revoked_at.is_some());
    assert!(final_store.runs.get_user(u2.id).await.unwrap().disabled);

    // Create an expired session, prune expired/revoked sessions, and verify pruning survives reopen.
    let expired_hash = hash_secret("trk_s_expired_session_1234567890");
    final_store
        .runs
        .create_session(&SessionRecord {
            id: "sess_expired".into(),
            user_id: u1.id,
            token_hash: expired_hash.clone(),
            created_at: 100,
            expires_at: 500,
            last_seen_at: Some(100),
            revoked_at: None,
        })
        .await
        .unwrap();
    let pruned = final_store.runs.prune_sessions(1_000).await.unwrap();
    assert_eq!(pruned, 1);
    assert!(final_store.runs.find_session_by_hash(&expired_hash).await.unwrap().is_none());
    final_store.close().await.unwrap();
    drop(final_store);

    let after_prune = env.open().await;
    assert!(after_prune.runs.find_session_by_hash(&expired_hash).await.unwrap().is_none());
    after_prune.close().await.unwrap();
});
