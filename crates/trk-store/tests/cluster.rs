//! Several nodes over one PostgreSQL and one bucket: who may write, and what the others see.
//!
//! Needs both services (`docker compose --profile cluster up -d`). Without them the tests are skipped,
//! unless `TRK_REQUIRE_CLUSTER=1`.

use arrow_array::{ArrayRef, Float64Array, Int64Array, RecordBatch, cast::AsArray, types::Int64Type};
use futures::FutureExt;
use std::{
    sync::Arc,
    task::Poll,
    time::{Duration, Instant},
};
use trk_core::{
    AttemptRecord, AttemptSpec, Counts, Error, FixedCountsBatch, FixedCountsSeries, GlobalAttemptId, MetricSpec,
    ProjectId, RunId, RunRecordV4, ScalarColumns, SchemaOrPlacementSpec, WriterId, WriterRecord, WriterSpec,
    api::*,
    frame::Key,
    ingest::MetricRef,
    trace::{Category, Pick, RankTrace, Span, TraceUpload},
};
use trk_store::{
    Mode, SealCommit, SegmentPart, Store, StoreConfig,
    catalog::Op,
    cluster::{FENCED, ObjectIo, S3Config},
    seed,
    testing::PgSchema,
};

struct Cluster {
    pg: PgSchema,
    dir: tempfile::TempDir,
}

impl Cluster {
    async fn new(name: &str) -> Option<Self> {
        Some(Self { pg: PgSchema::cluster(name).await?, dir: tempfile::tempdir().unwrap() })
    }
    fn config(&self) -> StoreConfig {
        // Only an explicit wait lets a lease run out here.
        StoreConfig { lease_ttl: Duration::from_secs(30), ..self.pg.node(self.dir.path()) }
    }
    async fn node(&self) -> Arc<Store> {
        Store::open(self.config()).await.unwrap()
    }
    /// A node whose leases run out quickly, as after a crash or a long pause.
    async fn frail_node(&self) -> Arc<Store> {
        Store::open(StoreConfig { lease_ttl: Duration::from_millis(150), ..self.config() }).await.unwrap()
    }
    async fn close(self) {
        self.pg.close_cluster(self.dir.path()).await;
    }
}

/// The first row in which two answers differ. Compares every value rather than what is printed of
/// them, which leaves out the middle of a long column. A NaN equals the same NaN.
fn difference(a: &RecordBatch, b: &RecordBatch) -> Option<String> {
    if (a.schema().fields(), a.num_rows()) != (b.schema().fields(), b.num_rows()) {
        return Some(format!("{} rows of {:?}, {} of {:?}", a.num_rows(), a.schema(), b.num_rows(), b.schema()));
    }
    let row = (0..a.num_rows()).find(|i| a.slice(*i, 1).columns() != b.slice(*i, 1).columns())?;
    Some(format!("row {row}: {:?}, {:?}", a.slice(row, 1).columns(), b.slice(row, 1).columns()))
}

/// The answer of a store that got everything `by` milliseconds later.
fn later(b: &RecordBatch, by: i64) -> RecordBatch {
    let schema = b.schema();
    let columns = schema.fields().iter().zip(b.columns()).map(|(f, c)| match f.name().contains("time") {
        true => Arc::new(c.as_primitive::<Int64Type>().unary::<_, Int64Type>(|t| t + by)) as ArrayRef,
        false => c.clone(),
    });
    RecordBatch::try_new(schema.clone(), columns.collect()).unwrap()
}

#[test]
fn a_difference_in_the_middle_of_a_long_answer_is_found() {
    let batch = |odd: Option<(usize, f64)>, late: i64| {
        let mut values: Vec<f64> = (0..20_000).map(f64::from).collect();
        values[7] = f64::NAN;
        if let Some((i, v)) = odd {
            values[i] = v;
        }
        let times = Int64Array::from_iter((0..20_000).map(|i| (i % 3 > 0).then_some(i + late)));
        let columns = [("value", Arc::new(Float64Array::from(values)) as ArrayRef), ("time_ms", Arc::new(times) as _)];
        RecordBatch::try_from_iter_with_nullable(columns.map(|(n, c)| (n, c, true))).unwrap()
    };
    let plain = batch(None, 0);
    assert_eq!(difference(&plain, &batch(None, 0)), None);
    for (i, v) in [(10_000, -1.0), (7, 7.0), (10_000, f64::NAN)] {
        let other = batch(Some((i, v)), 0);
        assert!(difference(&plain, &other).unwrap().starts_with(&format!("row {i}:")));
    }
    // What the printed form, which these tests once compared, makes of it.
    assert_eq!(format!("{:?}", plain.columns()), format!("{:?}", batch(Some((10_000, -1.0)), 0).columns()));
    assert!(difference(&plain, &batch(None, 60)).unwrap().starts_with("row 1:"));
    assert_eq!(difference(&later(&plain, 60), &batch(None, 60)), None);
    assert!(difference(&plain, &plain.slice(0, 19_999)).is_some());
}

const EXPIRED: Duration = Duration::from_millis(250);

#[derive(Clone, Copy)]
struct Target {
    project: ProjectId,
    run: RunId,
    key: Key,
    loss: i32,
}

async fn target(store: &Arc<Store>, name: &str) -> Target {
    let project = store.runs.ensure_project("local", "lab").await.unwrap().id;
    let loss = store.runs.intern_metrics(project, &[MetricSpec::scalar("loss")]).await.unwrap()[0].id.0;
    let new = CreateRun { name: name.into(), ..CreateRun::default() };
    let run = RunId(store.create_run(project, new).await.unwrap().run_id);
    let attempt = store.create_attempt(run, AttemptSpec::default()).await.unwrap().attempt_id;
    let writer = store.runs.register_writer(run, &WriterSpec { label: "r0".into(), ..WriterSpec::default() }).await;
    Target { project, run, key: Key { attempt, writer: writer.unwrap().id.0, seq: 0 }, loss }
}

/// Ten steps per `seq`, each worth `value`.
async fn log(store: &Store, t: Target, seq: i64, value: f64) -> trk_core::Result<trk_core::Receipt> {
    log_from(store, t, seq, seq * 10, value).await
}

/// Ten steps from `step` on, which corrects them if they are there already.
async fn log_from(store: &Store, t: Target, seq: i64, step: i64, value: f64) -> trk_core::Result<trk_core::Receipt> {
    let mut c = ScalarColumns::default();
    (0..10).for_each(|i| c.push(t.loss, Some(step + i), None, None, value));
    store.append_columns(t.project, t.run, Key { seq, ..t.key }, c, FixedCountsBatch::default()).await
}

async fn values(store: &Store, t: Target) -> Vec<f64> {
    let q = QueryRequest { metrics: vec![MetricRef::Id(t.loss)], ..QueryRequest::new(QueryKind::Scan) };
    let b = store.query(t.run, &q).await.unwrap().1.batch;
    b.column_by_name("value").unwrap().as_primitive::<arrow_array::types::Float64Type>().values().to_vec()
}

fn tens(all: &[f64]) -> Vec<f64> {
    all.iter().flat_map(|v| [*v; 10]).collect()
}

/// The promise of the fencing token: node A had epoch 1, node B took over with epoch 2, and nothing A
/// still tries to commit gets in.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stale_epoch_commits_nothing() {
    let Some(c) = Cluster::new("fencing").await else { return };
    let (a, b) = (c.node().await, c.node().await);
    let t = target(&a, "contested").await;
    // The lease that logging takes would be the first; start from a run nobody has written.
    let run =
        RunId(a.create_run(t.project, CreateRun { name: "raw".into(), ..CreateRun::default() }).await.unwrap().run_id);
    b.runs.sync().await.unwrap();

    let short = Duration::from_millis(100);
    let first = Duration::from_secs(2);
    assert_eq!(a.runs.acquire_or_renew_lease(run, "node-a", first).await.unwrap(), 1);
    assert_eq!(a.runs.acquire_or_renew_lease(run, "node-a", first).await.unwrap(), 1, "renewing keeps the epoch");
    let taken = b.runs.acquire_or_renew_lease(run, "node-b", short).await;
    assert!(matches!(taken, Err(Error::Conflict(_))), "a lease that is still good cannot be taken: {taken:?}");
    let part = |name: &str| SegmentPart {
        path: format!("segments/{run}/{name}"),
        run,
        attempt: GlobalAttemptId(1),
        rows: 1,
        ..SegmentPart::default()
    };
    let seal = |name: &str| SealCommit { run, covered_rev: 1, parts: vec![part(name)], ..SealCommit::default() };
    a.runs.commit_seal(&seal("a1")).await.unwrap();

    tokio::time::sleep(first + EXPIRED).await;
    // Expired, but nobody took it: the run is still A's.
    a.runs.commit_seal(&seal("a2")).await.unwrap();
    assert_eq!(b.runs.acquire_or_renew_lease(run, "node-b", Duration::from_secs(30)).await.unwrap(), 2);

    let fenced = |r: trk_core::Result<()>| matches!(r, Err(Error::Conflict(m)) if m == FENCED);
    assert!(fenced(a.runs.commit_seal(&seal("stale")).await));
    let swap = trk_store::CompactionSwap {
        add: vec![part("merged")],
        retire: vec![part("a1").path],
        snapshot_floor: 0,
        ..trk_store::CompactionSwap::default()
    };
    assert!(fenced(a.runs.commit_compaction(run, &swap).await));
    b.runs.commit_seal(&seal("b1")).await.unwrap();
    // Both nodes, and one that starts now, agree on what was committed.
    a.runs.sync().await.unwrap();
    for store in [&a, &b, &c.node().await] {
        let names: Vec<_> = store.runs.list_parts(run).await.unwrap().into_iter().map(|p| p.path).collect();
        assert_eq!(names, ["a1", "a2", "b1"].map(|n| part(n).path));
    }
    // A clean hand-over needs no waiting and still counts up.
    b.runs.release_lease(run, "node-b", 2).await.unwrap();
    assert_eq!(a.runs.acquire_or_renew_lease(run, "node-a", short).await.unwrap(), 3);
    assert!(fenced(b.runs.commit_seal(&seal("late")).await));
    drop((a, b));
    c.close().await;
}

/// The same through the front door: a node is paused past its lease, another continues the run, and
/// the first one wakes up with batches in memory.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_paused_node_loses_its_run_without_harm() {
    let Some(c) = Cluster::new("takeover").await else { return };
    let (a, b) = (c.frail_node().await, c.node().await);
    let t = target(&a, "moving").await;
    log(&a, t, 1, 1.0).await.unwrap();
    // While A's lease is good, B reads what is not sealed yet but may not write.
    assert_eq!(values(&b, t).await, tens(&[1.0]));
    log(&a, t, 2, 2.0).await.unwrap();
    let refused = log(&b, t, 3, 3.0).await;
    if !matches!(refused, Err(Error::Unavailable(_))) {
        // On a loaded machine the lease may have run out by now. Then B has taken over already.
        refused.unwrap();
    }
    tokio::time::sleep(EXPIRED).await;
    log(&b, t, 3, 3.0).await.unwrap();
    assert_eq!(values(&b, t).await, tens(&[1.0, 2.0, 3.0]), "B starts from everything A acknowledged");

    // A does not know yet. Its batch is refused as retryable, and its seal commits nothing.
    let late = log(&a, t, 4, 4.0).await;
    assert!(matches!(&late, Err(Error::Unavailable(m)) if m.contains("another node")), "{late:?}");
    assert!(a.seal(t.run).await.is_err());
    assert_eq!(a.runs.list_parts(t.run).await.unwrap().len(), 0);
    // It keeps serving reads, B's batch included.
    assert_eq!(values(&a, t).await, tens(&[1.0, 2.0, 3.0]));

    // A retry that already went through under A is recognized by B.
    assert!(log(&b, t, 2, 2.0).await.unwrap().duplicate);
    b.seal(t.run).await.unwrap();
    log(&b, t, 5, 5.0).await.unwrap();
    tokio::time::sleep(EXPIRED).await;
    assert_eq!(values(&a, t).await, tens(&[1.0, 2.0, 3.0, 5.0]), "sealed by B, tail still in the log");
    // B leaves properly, so A can go on at once.
    b.close().await.unwrap();
    log(&a, t, 6, 6.0).await.unwrap();
    assert_eq!(values(&a, t).await, tens(&[1.0, 2.0, 3.0, 5.0, 6.0]));
    a.close().await.unwrap();
    drop((a, b));
    c.close().await;
}

/// The owner of a run merges its segments before it has heard of a fork that came through another node.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_merge_spares_what_a_fork_elsewhere_pins() {
    let Some(c) = Cluster::new("pins").await else { return };
    let a = c.node().await;
    let t = target(&a, "base").await;
    let old = log_from(&a, t, 1, 0, 1.0).await.unwrap().snapshot;
    a.seal(t.run).await.unwrap();
    log_from(&a, t, 2, 0, 9.0).await.unwrap();
    a.seal(t.run).await.unwrap();
    let b = c.node().await;
    let fork = ForkSpec { parent_run: "base".into(), fork_step_inclusive: 9, pinned_snapshot: Some(old) };
    let new = CreateRun { name: "child".into(), history_parent: Some(fork), ..CreateRun::default() };
    let child = Target { run: RunId(b.create_run(t.project, new).await.unwrap().run_id), ..t };
    assert!(a.runs.fork_pins(t.run).await.unwrap().is_empty(), "nobody has told the owner");

    assert_eq!(a.metrics.compact(t.run, 2).await.unwrap(), 0);
    for store in [&a, &b, &c.node().await] {
        assert_eq!((values(store, child).await, values(store, t).await), (tens(&[1.0]), tens(&[9.0])));
    }
    // The merged file that was not published is gone as well.
    let garbage = a.garbage(Duration::ZERO).await.unwrap();
    assert_eq!((garbage.orphans.len(), garbage.retired.len()), (0, 0), "{garbage:?}");
    drop((a, b));
    c.close().await;
}

/// A node that lags behind is asked to change one field of a version it has not seen yet.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_patch_keeps_what_another_node_has_written() {
    let Some(c) = Cluster::new("patch").await else { return };
    let a = c.node().await;
    let t = target(&a, "edited").await;
    let b = c.node().await;
    let seen = b.runs.get_run_by_id(t.run).await.unwrap().version;
    let notes = |text: &str| PatchRun { notes: Some(text.into()), ..PatchRun::default() };
    let tags = |tag: &str| PatchRun { tags: Some(vec![tag.into()]), ..PatchRun::default() };
    let v = a.patch_run(t.run, notes("keep"), Some(seen)).await.unwrap().version;
    assert_eq!(b.runs.get_run_by_id(t.run).await.unwrap().version, seen, "nobody has told the other node");

    let r = b.patch_run(t.run, tags("one"), Some(v)).await.unwrap();
    assert_eq!((r.version, r.notes.as_deref(), &r.tags[..]), (v + 1, Some("keep"), &["one".to_owned()][..]));
    // The first node is behind now. The version it knows is refused, and without one the newest counts.
    assert!(matches!(a.patch_run(t.run, notes("late"), Some(v)).await, Err(Error::Conflict(_))));
    let config = PatchRun { config: Some(serde_json::json!({"lr": 1})), ..PatchRun::default() };
    b.patch_run(t.run, config, None).await.unwrap();
    let r = a.patch_run(t.run, notes("new"), None).await.unwrap();
    assert_eq!((r.version, r.notes.as_deref(), &r.tags[..]), (v + 3, Some("new"), &["one".to_owned()][..]));
    assert_eq!(r.config["lr"], 1);
    drop((a, b));
    c.close().await;
}

/// What a node remembers of other nodes' runs makes room for its own, which stay where they are.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rows_of_other_nodes_never_hold_up_a_write() {
    let Some(c) = Cluster::new("ring").await else { return };
    let a = c.node().await;
    let theirs = target(&a, "theirs").await;
    for seq in 0..40 {
        log(&a, theirs, seq, 1.0).await.unwrap();
    }
    let mut cfg = c.config();
    cfg.engine.live_ring_bytes = 16 << 10;
    let b = Store::open(cfg.clone()).await.unwrap();
    let ours = target(&b, "ours").await;
    log(&b, ours, 1, 2.0).await.unwrap();
    let own = b.metrics.stats().live_bytes;
    for seq in 2..5 {
        assert_eq!(values(&b, theirs).await.len(), 400);
        assert!(b.metrics.stats().live_bytes > 16 << 10);
        log(&b, ours, seq, 2.0).await.unwrap();
        assert_eq!(b.metrics.stats().live_bytes, own * seq as usize, "only what this node has to seal is left");
    }
    assert_eq!(values(&b, ours).await, tens(&[2.0; 4]));
    // Its own rows are not let go of: they have to be sealed first.
    let mut seq = 5;
    let full = loop {
        match log(&b, ours, seq, 2.0).await {
            Ok(_) => seq += 1,
            Err(e) => break e,
        }
    };
    assert!(matches!(full, Error::Busy(_)), "{full:?}");
    assert_eq!(values(&b, ours).await.len() as i64, (seq - 1) * 10);
    assert_eq!(b.metrics.due(), [ours.run]);
    b.seal(ours.run).await.unwrap();
    log(&b, ours, seq, 2.0).await.unwrap();

    // Without any write, maintenance does it.
    let dir = tempfile::tempdir().unwrap();
    let d = Store::open(StoreConfig { background: true, data: dir.path().into(), ..cfg }).await.unwrap();
    assert_eq!(values(&d, theirs).await.len(), 400);
    for _ in 0..500 {
        if d.metrics.stats().live_bytes == 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(d.metrics.stats().live_bytes, 0);
    d.close().await.unwrap();
    drop((a, b, d));
    c.close().await;
}

/// A run goes back once nobody writes it any more, however often it is looked at.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_idle_run_moves_on_while_it_is_read() {
    let Some(c) = Cluster::new("idle").await else { return };
    let mut cfg = StoreConfig { lease_ttl: Duration::from_secs(60), ..c.config() };
    (cfg.engine.seal_age_ms, cfg.engine.idle_ms) = (500, 500);
    let (a, b) = (Store::open(cfg).await.unwrap(), c.node().await);
    // Its attempt is a revision without rows, which has to be sealed like any other.
    let t = target(&a, "watched").await;
    a.metrics.renew_leases().await.unwrap();
    let refused = log(&b, t, 1, 1.0).await;
    assert!(matches!(&refused, Err(Error::Unavailable(m)) if m.contains("another node")), "{refused:?}");

    let start = Instant::now();
    while start.elapsed() < Duration::from_millis(600) {
        a.run_detail(t.run).await.unwrap();
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    // What the maintenance loop does.
    for run in a.metrics.due() {
        a.seal(run).await.unwrap();
    }
    a.metrics.renew_leases().await.unwrap();
    log(&b, t, 1, 1.0).await.unwrap();
    assert_eq!((values(&a, t).await, values(&b, t).await), (tens(&[1.0]), tens(&[1.0])));
    drop((a, b));
    c.close().await;
}

/// The seal of a node that was overtaken while it uploaded: the objects exist, the manifest never
/// mentions them, and `gc` finds them.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_overtaken_seal_leaves_only_orphans() {
    let Some(c) = Cluster::new("orphans").await else { return };
    let (a, b) = (c.frail_node().await, c.node().await);
    let t = target(&a, "sealing").await;
    log(&a, t, 1, 1.0).await.unwrap();
    tokio::time::sleep(EXPIRED).await;
    let epoch = b.runs.acquire_or_renew_lease(t.run, "elsewhere", Duration::from_secs(30)).await.unwrap();
    assert_eq!(epoch, 2);
    let sealed = a.seal(t.run).await;
    assert!(matches!(&sealed, Err(Error::Conflict(m)) if m == FENCED), "{sealed:?}");
    let garbage = a.garbage(Duration::ZERO).await.unwrap();
    assert!(!garbage.orphans.is_empty() && garbage.live_bytes == 0, "{garbage:?}");
    assert_eq!(values(&a, t).await, tens(&[1.0]), "the batch is still in the log");
    drop((a, b));
    c.close().await;
}

/// A request ends wherever it is when its client hangs up. The connection to Postgres that it used
/// serves others afterwards, and what they are told is stored has to be stored.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cancelled_request_takes_no_later_batch_with_it() {
    let Some(c) = Cluster::new("cancelled").await else { return };
    let a = c.node().await;
    let t = target(&a, "kept").await;
    let db = sqlx::PgPool::connect(&c.pg.url).await.unwrap();
    let stored = format!("SELECT max(revision) FROM {}.trk_wal WHERE run_id = $1", c.pg.schema);
    let patch = PatchRun { notes: Some("half-way".into()), ..PatchRun::default() };
    let mut seq = 0;
    // Where a request waits depends on the timing, so each place gets several chances.
    for polls in (1..=6).cycle().take(48) {
        let mut left = polls;
        let mut request = a.runs.patch_run(t.run, &patch, None);
        std::future::poll_fn(|cx| {
            left -= 1;
            if request.poll_unpin(cx).is_ready() || left == 0 { Poll::Ready(()) } else { Poll::Pending }
        })
        .await;
        drop(request);
        // Enough for the connections of the node to take turns.
        for _ in 0..4 {
            seq += 1;
            let told = log(&a, t, seq, 1.0).await.unwrap().snapshot;
            let seen: Option<i64> = sqlx::query_scalar(&stored).bind(t.run.0).fetch_one(&db).await.unwrap();
            assert_eq!(seen, Some(told), "by everybody else, after a request cancelled at poll {polls}");
        }
    }
    drop((a, db));
    c.close().await;
}

/// What a run's segments are is settled once, although this node loads the run again after a failed
/// write to the log while its own seal or merge is still on its way to the catalog.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_run_loaded_again_during_its_seal_is_published_once() {
    let Some(c) = Cluster::new("reload").await else { return };
    let a = c.node().await;
    let db = sqlx::PgPool::connect(&c.pg.url).await.unwrap();
    let schema = &c.pg.schema;
    // The first revision is the attempt, two batches follow, and the next one fails.
    let sql = format!("ALTER TABLE {schema}.trk_wal ADD CONSTRAINT broken CHECK (revision <> 4)");
    sqlx::query(&sql).execute(&db).await.unwrap();
    let mut runs = vec![];
    for (merge, patient) in [(false, true), (false, false), (true, true), (true, false)] {
        let what = format!("merge: {merge}, patient: {patient}");
        let t = target(&a, &format!("{merge}-{patient}")).await;
        for seq in 1..3 {
            log(&a, t, seq, seq as f64).await.unwrap();
            if merge {
                a.seal(t.run).await.unwrap();
            }
        }
        // Commits of the catalog stop half-way for as long as this is held.
        let mut gate = db.begin().await.unwrap();
        sqlx::query(&format!("LOCK TABLE {schema}.trk_catalog_log IN SHARE MODE")).execute(&mut *gate).await.unwrap();
        let pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()").fetch_one(&mut *gate).await.unwrap();
        let store = a.clone();
        let work = tokio::spawn(async move {
            if merge { store.metrics.compact(t.run, 2).await } else { store.metrics.seal(t.run).await }
        });
        let waits = "SELECT count(*) FROM pg_stat_activity WHERE $1 = ANY(pg_blocking_pids(pid))";
        while sqlx::query_scalar::<_, i64>(waits).bind(pid).fetch_one(&db).await.unwrap() == 0 {
            assert!(!work.is_finished(), "{what}");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        let failed = log(&a, t, 9, 9.0).await;
        assert!(matches!(failed, Err(Error::Unavailable(_))), "{what}: {failed:?}");
        let store = a.clone();
        let mut reader = tokio::spawn(async move { values(&store, t).await });
        // It has read the catalog and the log by then, and may have to wait for the rest.
        let early = tokio::time::timeout(Duration::from_millis(300), &mut reader).await;
        if patient {
            gate.rollback().await.unwrap();
            assert_eq!(work.await.unwrap().unwrap(), 1, "{what}");
        } else {
            // The commit goes on without the one who wanted it.
            work.abort();
            assert!(work.await.unwrap_err().is_cancelled(), "{what}");
            gate.rollback().await.unwrap();
        }
        let read = if let Ok(r) = early { r } else { reader.await };
        assert_eq!(read.unwrap(), tens(&[1.0, 2.0]), "{what}");

        a.seal(t.run).await.unwrap();
        a.metrics.compact(t.run, 2).await.unwrap();
        let parts = a.runs.list_parts(t.run).await.unwrap();
        assert_eq!(parts.iter().map(|p| p.rows).collect::<Vec<_>>(), [20], "{what}");
        assert_eq!(values(&a, t).await, tens(&[1.0, 2.0]), "{what}");
        assert_eq!(a.metrics.stats().live_bytes, 0, "{what}");
        runs.push(t);
    }
    sqlx::query(&format!("ALTER TABLE {schema}.trk_wal DROP CONSTRAINT broken")).execute(&db).await.unwrap();
    for t in runs {
        assert!(!log(&a, t, 9, 9.0).await.unwrap().duplicate);
        for store in [&a, &c.node().await] {
            assert_eq!(values(store, t).await, tens(&[1.0, 2.0, 9.0]));
        }
    }
    db.close().await;
    drop(a);
    c.close().await;
}

/// A node looks at the log of another node's run ten times a second. A fork may name a snapshot that
/// has come since.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_fork_made_elsewhere_has_all_it_inherits() {
    let Some(c) = Cluster::new("inherit").await else { return };
    let (a, b) = (c.node().await, c.node().await);
    let t = target(&a, "base").await;
    log(&a, t, 0, 0.0).await.unwrap();
    for seq in 1..8 {
        assert_eq!(values(&b, t).await.len() as i64, seq * 10);
        let at = log(&a, t, seq, seq as f64).await.unwrap().snapshot;
        if seq % 2 == 0 {
            // A reader may also name what the writer was told.
            assert_eq!(b.metrics.pin(t.run, Some(at)).await.unwrap(), at);
            continue;
        }
        let history_parent =
            Some(ForkSpec { parent_run: "base".into(), fork_step_inclusive: seq * 10 + 9, pinned_snapshot: Some(at) });
        let new = CreateRun { name: format!("child-{seq}"), history_parent, ..CreateRun::default() };
        let child = Target { run: RunId(a.create_run(t.project, new).await.unwrap().run_id), ..t };
        let all: Vec<f64> = (0..=seq).map(|v| v as f64).collect();
        assert_eq!(values(&b, child).await, tens(&all));
    }
    let head = a.metrics.head(t.run).await.unwrap();
    assert!(matches!(b.metrics.pin(t.run, Some(head + 1)).await, Err(Error::Invalid(_))));
    drop((a, b));
    c.close().await;
}

/// A node is still sent something for a sample that another one has just replaced.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_upload_for_a_sample_deleted_elsewhere_is_refused() {
    let Some(c) = Cluster::new("replaced").await else { return };
    let (a, b) = (c.node().await, c.node().await);
    let t = target(&a, "mine").await;
    let p = a.runs.ensure_project("local", "sample").await.unwrap().id;
    let sample = |id: i64| {
        let run = RunId(1_000 + id);
        let record = RunRecordV4 { id: run, project: p, name: "s".into(), version: 1, ..RunRecordV4::default() };
        let attempt = AttemptRecord { id: GlobalAttemptId(1_000), run, number: 1, ..AttemptRecord::default() };
        let writer = WriterRecord { id: WriterId(1_000), run, ..WriterRecord::default() };
        vec![Op::Run(Box::new(record)), Op::Attempt(attempt), Op::Writer(writer)]
    };
    a.runs.replace_sample(p, sample(1)).await.unwrap();
    let old = Target { project: p, run: RunId(1_001), key: Key { attempt: 1_000, writer: 1_000, seq: 0 }, ..t };
    b.runs.sync().await.unwrap();
    let old = Target { loss: b.runs.intern_metrics(p, &[MetricSpec::scalar("loss")]).await.unwrap()[0].id.0, ..old };
    b.metrics.bump_revision(old.run).await.unwrap();
    assert_eq!(a.runs.replace_sample(p, sample(2)).await.unwrap().runs, [old.run]);
    assert!(b.runs.graph(old.run).await.unwrap().sample, "nobody has told the other node");
    let refused = b.save_file(old.run, "console.log", "done".into()).await;
    assert!(matches!(refused, Err(Error::NotFound(_))), "{refused:?}");
    let refused = log(&b, old, 1, 1.0).await;
    assert!(matches!(refused, Err(Error::NotFound(_))), "{refused:?}");
    drop((a, b));
    c.close().await;
}

/// A cluster belongs to the bucket of its first start. Any other is refused by readers and writers
/// alike, whatever the catalog holds, and nothing is left behind there.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cluster_accepts_only_its_own_bucket() {
    let Some(c) = Cluster::new("bucket").await else { return };
    // Another cluster's: it exists, and holds nothing of this one.
    let Some(other) = PgSchema::cluster("bucket2").await else { return };
    let dir = tempfile::tempdir().unwrap();
    let bucket = |name: &str| S3Config { bucket: name.into(), ..c.config().s3 };
    let there = bucket("trk-test-other");
    drop(Store::open(StoreConfig { s3: there.clone(), ..other.node(dir.path()) }).await.unwrap());
    let missing = bucket(&format!("trk-test-missing-{}-{}", std::process::id(), trk_store::now_ms()));

    let store = c.node().await;
    let run = target(&store, "traced").await.run;
    drop(store);
    let db = sqlx::PgPool::connect(&c.pg.url).await.unwrap();
    let id: String =
        sqlx::query_scalar(&format!("SELECT store_id FROM {}.trk_instance", c.pg.schema)).fetch_one(&db).await.unwrap();
    let refused = async |what: &str| {
        for s3 in [&there, &missing] {
            for read_only in [true, false] {
                let cfg = StoreConfig { s3: s3.clone(), read_only, ..c.config() };
                let e = Store::open(cfg).await.err().unwrap_or_else(|| panic!("{what}: opened with {s3:?}"));
                assert!(e.to_string().contains(&s3.bucket), "{what}: {e}");
            }
        }
        let (there, missing, id) = (there.clone(), missing.clone(), id.clone());
        let scratch = dir.path().join("look");
        let look = move || {
            let io = |s3: &S3Config| ObjectIo::open(s3, &id, &scratch, 1 << 20, false);
            (io(&there).unwrap().exists("store.json").unwrap(), io(&missing).is_ok())
        };
        assert_eq!(tokio::task::spawn_blocking(look).await.unwrap(), (false, false), "{what}: something was made");
    };
    refused("only a run").await;

    let store = c.node().await;
    let span = Span {
        track: "main".into(),
        name: "step".into(),
        category: Category::Compute,
        start_ns: 0,
        dur_ns: 1_000_000,
        parent: None,
    };
    let rank = RankTrace { spans: vec![span], ..RankTrace::default() };
    store.put_trace(run, TraceUpload { step: 1, ranks: vec![rank] }).await.unwrap();
    assert!(store.runs.all_parts().await.unwrap().is_empty());
    drop(store);
    // As a database from before this was recorded.
    sqlx::query(&format!("UPDATE {}.trk_instance SET bound = FALSE", c.pg.schema)).execute(&db).await.unwrap();
    refused("only a profile").await;
    let store = c.node().await;
    assert!(store.rank_trace(run, Some(1), Pick::Rank(0)).await.is_ok());
    let bound: bool =
        sqlx::query_scalar(&format!("SELECT bound FROM {}.trk_instance", c.pg.schema)).fetch_one(&db).await.unwrap();
    assert!(bound, "the marker in its bucket counts");
    drop(store);

    let clean = Store::open(StoreConfig { s3: there, read_only: true, ..other.node(dir.path()) }).await.unwrap();
    clean.wipe().await.unwrap();
    drop(clean);
    other.close().await;
    c.close().await;
}

/// Everything a dashboard asks, from a node that has only the bucket and the database.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_fresh_node_answers_from_byte_ranges() {
    let Some(c) = Cluster::new("ranges").await else { return };
    let dir = tempfile::tempdir().unwrap();
    let local =
        Store::open(StoreConfig { background: false, ..StoreConfig::new(Mode::File, dir.path()) }).await.unwrap();
    let writer = c.node().await;
    const LAYERS: usize = 6;
    const STARTED: i64 = 1_700_000_000_000;
    let mut runs = vec![];
    for store in [&local, &writer] {
        let t = target(store, "wide").await;
        let mut specs: Vec<MetricSpec> = (0..LAYERS).map(|l| MetricSpec::scalar(format!("blocks.{l}.norm"))).collect();
        specs.extend((0..LAYERS).map(|l| MetricSpec::fixed_counts(format!("moe/layer_{l}/expert_counts"))));
        let ids: Vec<i32> =
            store.runs.intern_metrics(t.project, &specs).await.unwrap().iter().map(|m| m.id.0).collect();
        let schema = store.runs.register_schema(t.run, &SchemaOrPlacementSpec::Routing { experts: 32 }).await.unwrap();
        for part in 0..4i64 {
            let mut c = ScalarColumns::default();
            let steps = part * 5_000..(part + 1) * 5_000;
            for m in [t.loss].iter().chain(&ids[..LAYERS]) {
                for s in steps.clone() {
                    // One spike, and a NaN in the last segment.
                    let v = match (s, *m == t.loss) {
                        (12_345, true) => 50.0,
                        (17_000, true) => f64::NAN,
                        _ => 2.0 + ((s * 31 + i64::from(*m)) % 97) as f64 / 500.0,
                    };
                    // With a time of its own, or each store would give it that of its arrival.
                    c.push(*m, Some(s), Some(STARTED + s), None, v);
                }
            }
            let series = ids[LAYERS..].iter().map(|m| {
                let at: Vec<i64> = steps.clone().step_by(500).collect();
                let counts = at.iter().flat_map(|s| (0..32u32).map(move |e| (*s as u32) + e * *m as u32)).collect();
                FixedCountsSeries {
                    metric: *m,
                    schema_id: schema,
                    placement_id: 0,
                    width: 32,
                    times_ms: at.iter().map(|s| STARTED + s).collect(),
                    steps: at,
                    counts: Counts::U32(counts),
                }
            });
            let counts = FixedCountsBatch { series: series.collect() };
            store.append_columns(t.project, t.run, Key { seq: part + 1, ..t.key }, c, counts).await.unwrap();
            store.seal(t.run).await.unwrap();
        }
        runs.push((t, ids));
    }
    writer.close().await.unwrap();
    drop(writer);

    let reader = c.node().await;
    let (t, ids) = &runs[1];
    assert_eq!(runs[0].1, *ids, "both stores gave the same ids, so the answers compare as they are");
    let metric = |ids: &[i32]| ids.iter().map(|m| MetricRef::Id(*m)).collect::<Vec<_>>();
    let kinds = [
        (QueryKind::Bands, metric(&[t.loss])),
        (QueryKind::Chart, metric(&ids[..2])),
        (QueryKind::Heatmap, metric(&ids[..LAYERS])),
        (QueryKind::RoutingSum, metric(&ids[LAYERS..])),
        (QueryKind::Find, metric(&[t.loss])),
        (QueryKind::Summary, metric(&ids[..LAYERS])),
        (QueryKind::Scan, metric(&[t.loss])),
    ];
    for (kind, metrics) in kinds {
        let mut q = QueryRequest { metrics, max_buckets: 300, ..QueryRequest::new(kind) };
        if kind == QueryKind::Find {
            q.test = Some(Test::Anomaly(Spike::default()));
        }
        let before = reader.metrics.stats();
        let want = local.query(runs[0].0.run, &q).await.unwrap().1;
        let got = reader.query(t.run, &q).await.unwrap().1;
        assert_eq!((got.path, got.width), (want.path, want.width), "{kind:?}");
        assert!(got.batch.num_rows() > 0, "{kind:?}");
        assert_eq!(difference(&got.batch, &want.batch), None, "{kind:?}");
        let after = reader.metrics.stats();
        let whole = reader
            .runs
            .list_parts(t.run)
            .await
            .unwrap()
            .iter()
            .map(|p| (p.bytes + p.sidecar_bytes) as u64)
            .sum::<u64>();
        let read = after.range_bytes - before.range_bytes;
        eprintln!(
            "{kind:?}: {} requests, {} KiB of {} KiB",
            after.range_reads - before.range_reads,
            read >> 10,
            whole >> 10
        );
    }
    let stats = reader.metrics.stats();
    assert!(stats.range_reads > 0 && stats.tile_cache_bytes > 0, "{stats:?}");
    // The second time, tiles come from memory.
    let q = QueryRequest { metrics: metric(&[t.loss]), max_buckets: 300, ..QueryRequest::new(QueryKind::Bands) };
    reader.query(t.run, &q).await.unwrap();
    assert_eq!(reader.metrics.stats().range_reads, stats.range_reads);
    drop(reader);
    c.close().await;
}

/// A short sample project, seeded into both kinds of store, reads the same from S3 as from local files.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_sample_project_reads_the_same_from_s3() {
    let Some(c) = Cluster::new("sample").await else { return };
    let dir = tempfile::tempdir().unwrap();
    let local =
        Store::open(StoreConfig { background: false, ..StoreConfig::new(Mode::File, dir.path()) }).await.unwrap();
    let remote = c.node().await;
    let cfg = seed::SeedConfig { runs: 200, steps: 4096 };
    let (a, b) = tokio::join!(seed::marin(&local, cfg), seed::marin(&remote, cfg));
    let (a, b) = (a.unwrap(), b.unwrap());
    assert_eq!((a.runs, a.rows, a.segments), (b.runs, b.rows, b.segments));
    remote.close().await.unwrap();
    drop(remote);
    let remote = c.node().await;
    let name = |n: &str| MetricRef::Name(n.into());
    let counts = |l: usize| name(&format!("moe/layer_{l}/expert_counts"));
    let asks = [
        QueryRequest {
            metrics: vec![name("train/loss"), name("train/grad_norm")],
            ..QueryRequest::new(QueryKind::Bands)
        },
        QueryRequest {
            groups: vec!["grad/norm/stacked_blocks.N.attn.w_o".into()],
            ..QueryRequest::new(QueryKind::Heatmap)
        },
        QueryRequest { metrics: (0..48).map(counts).collect(), ..QueryRequest::new(QueryKind::RoutingSum) },
        QueryRequest {
            test: Some(Test::Anomaly(Spike::default())),
            limit: Some(1000),
            ..QueryRequest::new(QueryKind::Find)
        },
    ];
    for run in [seed::HERO, seed::PARENT, seed::FORK] {
        for q in &asks {
            let mut got = vec![];
            for store in [&local, &remote] {
                let id = store.run(seed::PROJECT, run).await.unwrap().id;
                let a = store.query(id, q).await.unwrap().1;
                assert!(a.batch.num_rows() > 0, "{run} {:?}", q.kind);
                got.push((a, store.run_detail(id).await.unwrap().attempts[0].record.started_at));
            }
            let [(a, began), (b, later_began)] = &got[..] else { unreachable!() };
            assert_eq!((a.path, a.width), (b.path, b.width), "{run} {:?}", q.kind);
            // The sample ends at the time it was made, which is not the same in both.
            let a = later(&a.batch, later_began - began);
            assert_eq!(difference(&a, &b.batch), None, "{run} {:?}", q.kind);
        }
    }
    assert!(trk_store::check::integrity(&remote).await.unwrap().problems.is_empty());
    // Seeding again replaces the objects too.
    let objects = remote.blobs().list("segments").unwrap().len();
    seed::marin(&remote, cfg).await.unwrap();
    assert_eq!(remote.blobs().list("segments").unwrap().len(), objects);
    drop(remote);
    c.close().await;
}

/// Projects, runs, attempts and metrics created through different nodes at once never collide.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn nodes_share_one_catalog() {
    let Some(c) = Cluster::new("catalog").await else { return };
    let nodes = [c.node().await, c.node().await, c.node().await];
    let jobs: Vec<_> = (0..24)
        .map(|i| {
            let store = nodes[i % 3].clone();
            tokio::spawn(async move { target(&store, &format!("run-{i}")).await })
        })
        .collect();
    let mut seen = std::collections::HashSet::new();
    for j in jobs {
        let t = j.await.unwrap();
        assert!(seen.insert(t.run) && seen.insert(RunId(-i64::from(t.key.writer))));
        assert_eq!((t.project, t.loss), (ProjectId(1), 1), "one project, one metric");
    }
    for n in &nodes {
        n.runs.sync().await.unwrap();
        assert_eq!(n.runs.all_runs(ProjectId(1)).await.unwrap().len(), 24);
    }
    // One name, asked for everywhere at once, is one run.
    let ids = futures::future::join_all(
        nodes.iter().map(|n| n.create_run(ProjectId(1), CreateRun { name: "same".into(), ..CreateRun::default() })),
    )
    .await;
    let ids: Vec<_> = ids.into_iter().map(|r| r.unwrap()).collect();
    assert!(ids.iter().all(|r| r.run_id == ids[0].run_id) && ids.iter().filter(|r| r.created).count() == 1);
    // Different names that lead to one path: every node learns whose it is, and nobody takes it over.
    let owners = futures::future::join_all(nodes.iter().zip(["a/b", "c/d", "e/f"]).map(|(n, name)| async move {
        let project = n.runs.claim_project("local", "lab", name).await.unwrap().external_name;
        let named = CreateRun { name: "x".into(), external_name: Some(name.into()), ..CreateRun::default() };
        let run = RunId(n.create_run(ProjectId(1), named).await.unwrap().run_id);
        (project, n.runs.claim_run(run, name).await.unwrap().external_name)
    }))
    .await;
    assert!(owners[0].0.is_some() && owners[0].1.is_some() && owners.iter().all(|o| *o == owners[0]), "{owners:?}");
    // A node that slept through more than the log keeps reads the tables instead.
    let late = c.node().await;
    assert_eq!(late.runs.get_project("lab").await.unwrap().external_name, owners[0].0);
    assert_eq!(late.runs.get_run(ProjectId(1), "x").await.unwrap().0.external_name, owners[0].1);
    assert_eq!(late.runs.all_runs(ProjectId(1)).await.unwrap().len(), 26);
    drop((nodes, late));
    c.close().await;
}

/// Closing a node releases all its leases in one batch, and another node takes them over in
/// parallel without colliding on a global acquisition mutex.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn batched_release_and_parallel_takeover_across_many_runs() {
    let Some(c) = Cluster::new("batch_takeover").await else { return };
    let (a, b) = (c.node().await, c.node().await);
    let mut targets = vec![];
    for i in 0..8 {
        let t = target(&a, &format!("parallel-{i}")).await;
        log(&a, t, 1, 1.0 + i as f64).await.unwrap();
        targets.push(t);
    }
    // Node A closes cleanly, batch-releasing all 8 leases.
    a.close().await.unwrap();
    // Node B takes over all 8 runs concurrently.
    let res = futures::future::try_join_all(targets.iter().map(|&t| log(&b, t, 2, 10.0))).await.unwrap();
    assert_eq!(res.len(), 8);
    for (i, t) in targets.iter().enumerate() {
        assert_eq!(values(&b, *t).await, tens(&[1.0 + i as f64, 10.0]));
    }
    b.close().await.unwrap();
    drop((a, b));
    c.close().await;
}

/// Unleased runs (e.g. freshly seeded sample runs) can be recounted under `LeaseFence::Exact(None)`,
/// and the same recount is fenced once any node acquires a lease on the run.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unleased_recount_succeeds_and_fences_once_leased() {
    let Some(c) = Cluster::new("unleased_recount").await else { return };
    let (a, b) = (c.node().await, c.node().await);
    // `create_run` creates catalog metadata without acquiring a run lease (like `seed::marin`).
    let project = a.runs.ensure_project("local", "lab").await.unwrap().id;
    let run = RunId(
        a.create_run(project, CreateRun { name: "seeded-like".into(), ..CreateRun::default() }).await.unwrap().run_id,
    );
    // Never leased: `recount` succeeds under `LeaseFence::Exact(None)`.
    a.recount(run).await.unwrap();
    // Another node acquires a lease (`lease_epoch = 1`): node A's unleased recount must be fenced.
    let epoch = b.runs.acquire_or_renew_lease(run, "other-node", Duration::from_secs(30)).await.unwrap();
    assert_eq!(epoch, 1);
    let err = a.recount(run).await.unwrap_err();
    assert!(matches!(err, Error::Conflict(ref m) if m == trk_store::cluster::FENCED), "got {err:?}");
    a.close().await.unwrap();
    b.close().await.unwrap();
    drop((a, b));
    c.close().await;
}

/// Direct lease reacquisition (`Shared::lease`) without going through `Engine::own` must neither
/// let `refresh_live` overwrite newer summaries with a stale `Hot` nor let `recount` pair a stale
/// `Hot` with the replacement lease epoch.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn direct_lease_reacquisition_invalidates_stale_hot_for_recount_and_refresh_live() {
    let Some(c) = Cluster::new("aba_recount_live").await else { return };
    let (a, b) = (c.node().await, c.node().await);
    let t = target(&a, "aba-run").await;
    // Node A acquires epoch 1 via normal write, seals (leaving `Hot(lease_epoch=1)` dirty in
    // memory), and releases its lease without evicting `Hot`.
    log(&a, t, 1, 1.0).await.unwrap();
    a.seal(t.run).await.unwrap();
    a.metrics.leave().await.unwrap();
    // Node B takes over (epoch 2), writes a NaN batch + a higher step value, and seals.
    log(&b, t, 2, f64::NAN).await.unwrap();
    log(&b, t, 3, 99.0).await.unwrap();
    b.seal(t.run).await.unwrap();
    b.metrics.leave().await.unwrap();
    // Sync A's catalog so A sees B's newer summary, then reacquire epoch 3 directly via
    // `Shared::lease` (bypassing `Engine::own` so stale `Hot(lease_epoch=1)` stays cached).
    a.runs.sync().await.unwrap();
    let before = a.runs.get_run_by_id(t.run).await.unwrap();
    assert_eq!(before.nan_count, 10);
    assert_eq!(before.summary["loss"].lst, Some(99.0));
    let e3 = a.runs.acquire_or_renew_lease(t.run, "direct-a", Duration::from_secs(30)).await.unwrap();
    assert_eq!(e3, 3);
    // `refresh_live` must not overwrite B's summary with dirty stale `Hot(lease_epoch=1)` values.
    a.metrics.refresh_live().await.unwrap();
    let after_live = a.runs.get_run_by_id(t.run).await.unwrap();
    assert_eq!(after_live.summary["loss"].lst, Some(99.0));
    assert_eq!(after_live.nan_count, 10);
    // `recount` must reload a fresh `Hot(lease_epoch=3)` rather than pairing stale `Hot(1)` with e3.
    a.recount(t.run).await.unwrap();
    let after_recount = a.runs.get_run_by_id(t.run).await.unwrap();
    assert_eq!(after_recount.nan_count, 10);
    assert_eq!(after_recount.summary["loss"].lst, Some(99.0));
    a.close().await.unwrap();
    b.close().await.unwrap();
    drop((a, b));
    c.close().await;
}

/// A stale node that still believes it holds an expired lease cannot overwrite `trk_live` via
/// `refresh_live` -> `Node::exchange` after another node has taken over the run.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stale_exchange_cannot_overwrite_trk_live_after_takeover() {
    let Some(c) = Cluster::new("stale_exchange").await else { return };
    let (a, b) = (c.frail_node().await, c.node().await);
    let t = target(&a, "live-fenced").await;
    // Node A logs under epoch 1 (leaving `Hot(lease_epoch=1)` dirty and `node.held` at epoch 1).
    log(&a, t, 1, 1.0).await.unwrap();
    tokio::time::sleep(EXPIRED).await;
    // Node B takes over (epoch 2), logs a newer value, and publishes it to `trk_live`.
    log(&b, t, 2, 99.0).await.unwrap();
    b.metrics.refresh_live().await.unwrap();
    // Node A still believes it holds epoch 1, so `refresh_live` reaches `Node::exchange` SQL with
    // `(run, epoch=1, loss=1.0)`. PostgreSQL's `FOR SHARE` epoch join must drop the stale upsert.
    a.metrics.refresh_live().await.unwrap();
    // A fresh reader node fetches `trk_live` and must observe B's 99.0, never A's stale 1.0.
    let reader = c.node().await;
    reader.metrics.refresh_live().await.unwrap();
    let seen = reader.runs.get_run_by_id(t.run).await.unwrap();
    assert_eq!(seen.summary["loss"].lst, Some(99.0));
    // Node A was overtaken while holding unsealed data, so its final seal on close is fenced.
    let _ = a.close().await;
    b.close().await.unwrap();
    reader.close().await.unwrap();
    drop((a, b, reader));
    c.close().await;
}

/// P0 regression test: a follower pod that polled a run less than 100 ms ago must still satisfy an
/// immediate pinned-snapshot read (`?snapshot=<receipt.snapshot>`) without failing with a stale head.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn follower_bypasses_follow_throttle_for_explicit_snapshot() {
    let Some(c) = Cluster::new("follow_snap").await else { return };
    let writer = c.node().await;
    let follower = c.node().await;
    let t = target(&writer, "fast-ryw").await;
    let snap1 = log(&writer, t, 1, 1.0).await.unwrap().snapshot;

    // Warm the follower's cache (setting its `followed` timestamp to now, inside FOLLOW_MS = 100 ms).
    let q1 = QueryRequest {
        metrics: vec![MetricRef::Id(t.loss)],
        snapshot: Some(snap1),
        ..QueryRequest::new(QueryKind::Scan)
    };
    assert_eq!(follower.query(t.run, &q1).await.unwrap().1.batch.num_rows(), 10);

    // Immediately write batch 2 on the writer and query snapshot 2 on the follower (< 5 ms later).
    let snap2 = log(&writer, t, 2, 2.0).await.unwrap().snapshot;
    let q2 = QueryRequest {
        metrics: vec![MetricRef::Id(t.loss)],
        snapshot: Some(snap2),
        ..QueryRequest::new(QueryKind::Scan)
    };
    assert_eq!(follower.query(t.run, &q2).await.unwrap().1.batch.num_rows(), 20);
    drop((writer, follower));
    c.close().await;
}
