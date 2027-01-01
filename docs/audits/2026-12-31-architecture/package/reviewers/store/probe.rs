//! Additional storage regression checks. Assertions describe the desired behavior.
//! The cluster tests require disposable services and explicit opt-in.
use arrow_array::{cast::AsArray, types::*};
use std::{sync::Arc, time::Duration};
use trk_core::{
    AttemptSpec, Error, FixedCountsBatch, MetricSpec, ProjectId, RunId, ScalarColumns, SchemaOrPlacementSpec,
    WriterSpec,
    api::*,
    frame::{self, Key},
    ingest::{JsonBatch, JsonCounts, MetricRef},
    trace::{Category, Profile, RankTrace, Span},
};
use trk_store::{Mode, Store, StoreConfig, testing::PgSchema};

struct Fixture {
    store: Arc<Store>,
    project: ProjectId,
    run: RunId,
    key: Key,
    metric: i32,
}
impl Fixture {
    async fn new(store: Arc<Store>, name: &str) -> Self {
        let project = store.runs.ensure_project("local", "lab").await.unwrap().id;
        let metric = store.runs.intern_metrics(project, &[MetricSpec::scalar("loss")]).await.unwrap()[0].id.0;
        let run = RunId(
            store.create_run(project, CreateRun { name: name.into(), ..Default::default() }).await.unwrap().run_id,
        );
        let attempt = store.create_attempt(run, AttemptSpec::default()).await.unwrap().attempt_id;
        let writer = store
            .runs
            .register_writer(run, &WriterSpec { label: "rank0".into(), ..Default::default() })
            .await
            .unwrap()
            .id
            .0;
        Self { store, project, run, key: Key { attempt, writer, seq: 1 }, metric }
    }
    async fn write(&self, seq: i64, points: impl IntoIterator<Item = (i64, f64)>) -> trk_core::Result<i64> {
        let mut c = ScalarColumns::default();
        for (step, v) in points {
            c.push(self.metric, Some(step), None, None, v);
        }
        Ok(self
            .store
            .append_columns(self.project, self.run, Key { seq, ..self.key }, c, FixedCountsBatch::default())
            .await?
            .snapshot)
    }
    fn scan(&self, snapshot: Option<i64>) -> QueryRequest {
        QueryRequest { snapshot, metrics: vec![MetricRef::Id(self.metric)], ..QueryRequest::new(QueryKind::Scan) }
    }
    async fn values(&self, run: RunId, snapshot: Option<i64>) -> Vec<f64> {
        let b = self.store.query(run, &self.scan(snapshot)).await.unwrap().1.batch;
        b.column_by_name("value").unwrap().as_primitive::<Float64Type>().values().to_vec()
    }
    async fn fork(&self, on: &Store, name: &str, snapshot: i64) -> RunId {
        let h = ForkSpec { parent_run: "base".into(), fork_step_inclusive: 99, pinned_snapshot: Some(snapshot) };
        RunId(
            on.create_run(self.project, CreateRun { name: name.into(), history_parent: Some(h), ..Default::default() })
                .await
                .unwrap()
                .run_id,
        )
    }
}
fn file(d: &tempfile::TempDir) -> StoreConfig {
    StoreConfig { background: false, ..StoreConfig::new(Mode::File, d.path()) }
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn acknowledged_json_can_be_replayed() {
    let d = tempfile::tempdir().unwrap();
    let f = Fixture::new(Store::open(file(&d)).await.unwrap(), "base").await;
    let schema = f.store.runs.register_schema(f.run, &SchemaOrPlacementSpec::Routing { experts: 384 }).await.unwrap();
    let body = JsonBatch {
        attempt: f.key.attempt,
        writer: f.key.writer,
        seq: 1,
        points: vec![],
        series: vec![],
        fixed_counts: (0..11_000)
            .map(|step| JsonCounts {
                metric: MetricRef::Name("moe/0/counts".into()),
                step,
                time_ms: None,
                schema_id: schema,
                placement_id: 0,
                counts: vec![1; 384],
            })
            .collect(),
    };
    let json = serde_json::to_vec(&body).unwrap();
    assert!(json.len() < frame::MAX_BODY);
    eprintln!("JSON bytes={} packed counts alone={} cap={}", json.len(), 11000 * 384 * 4, frame::MAX_BODY);
    let before = f.store.metrics.head(f.run).await.unwrap();
    let result = f.store.append_json(f.project, f.run, serde_json::from_slice(&json).unwrap()).await;
    let accepted = match result {
        Ok(ack) => {
            eprintln!("acknowledged snapshot={}", ack.snapshot);
            true
        }
        Err(Error::TooLarge(_)) => {
            assert_eq!(before, f.store.metrics.head(f.run).await.unwrap());
            false
        }
        Err(e) => panic!("unexpected error {e}"),
    };
    let run = f.run;
    drop(f); // No graceful seal, just like the existing store crash tests.
    let s = Store::open(file(&d)).await.expect("must be possible to restart after acknowledgment");
    assert_eq!(s.metrics.head(run).await.unwrap(), before + i64::from(accepted));
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pinned_rewind_and_child_stay_stable() {
    let d = tempfile::tempdir().unwrap();
    let mut f = Fixture::new(Store::open(file(&d)).await.unwrap(), "base").await;
    f.write(1, (0..100).map(|s| (s, 1.))).await.unwrap();
    let next = f.store.create_attempt(f.run, AttemptSpec::default()).await.unwrap();
    f.key.attempt = next.attempt_id;
    let snap = next.snapshot;
    let child = f.fork(&f.store, "child", snap).await;
    let before = f.values(f.run, Some(snap)).await;
    let before_child = f.values(child, None).await;
    assert_eq!((before.len(), before_child.len()), (100, 100));
    f.write(2, [(50, 3.)]).await.unwrap();
    let after = f.values(f.run, Some(snap)).await;
    let after_child = f.values(child, None).await;
    let q = QueryRequest { since_snapshot: Some(snap), kind: QueryKind::Bands, ..f.scan(None) };
    let cut = f.store.resolve(f.run, &q).await.unwrap().truncate_from;
    f.store.seal(f.run).await.unwrap();
    let sealed = f.values(child, None).await;
    eprintln!(
        "snapshot={snap} parent={} -> {} child={} -> {} after seal={} delta cut={cut:?}",
        before.len(),
        after.len(),
        before_child.len(),
        after_child.len(),
        sealed.len()
    );
    assert_eq!((after.len(), after_child.len(), sealed.len(), cut), (100, 100, 100, Some(50)));
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn historical_metric_counts_match_scan() {
    let d = tempfile::tempdir().unwrap();
    let f = Fixture::new(Store::open(file(&d)).await.unwrap(), "base").await;
    let snap = f.write(1, [(1, 1.)]).await.unwrap();
    f.write(2, [(55, 2.)]).await.unwrap();
    let rows = f.values(f.run, Some(snap)).await.len();
    let info = f.store.run_detail_at(f.run, Some(snap)).await.unwrap();
    let m = &info.metrics[0];
    let sql = trk_sql::Sql::new(f.store.clone());
    let query = SqlRequest {
        sql: "SELECT samples,last_step FROM metrics WHERE name = 'loss'".into(),
        run: Some("base".into()),
        snapshot: Some(snap),
        ..Default::default()
    };
    let b = sql.query(&query).await.unwrap().batch;
    let number = |i| b.column(i).as_primitive::<Int64Type>().value(0);
    eprintln!(
        "S={snap} scan rows={rows} detail=(samples {}, last {}) SQL=(samples {}, last {})",
        m.samples,
        m.last,
        number(0),
        number(1)
    );
    assert_eq!((rows, m.samples, m.last, number(0), number(1)), (1, 1, 1, 1, 1));
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn count_all_anomalies() {
    let d = tempfile::tempdir().unwrap();
    let f = Fixture::new(Store::open(file(&d)).await.unwrap(), "base").await;
    let expected = MAX_FIND + 1;
    let snap = f.write(1, (0..expected).map(|s| (s as i64, f64::NAN))).await.unwrap();
    let actual = f.store.health(f.run, Some(snap)).await.unwrap().nans.count;
    let sql = trk_sql::Sql::new(f.store.clone());
    let query = SqlRequest {
        sql: "SELECT count(*) FROM anomalies".into(),
        run: Some("base".into()),
        snapshot: Some(snap),
        ..Default::default()
    };
    let ans = sql.query(&query).await.unwrap();
    let count = ans.batch.column(0).as_primitive::<Int64Type>().value(0) as usize;
    eprintln!("written={expected}, health={actual}, sql count={count}, truncated={}", ans.truncated);
    assert_eq!((actual, count), (expected, expected));
}
#[test]
fn straggler_matches_elapsed_step() {
    let span = |name: &str, category, track: &str, start: i64, duration: i64, parent| Span {
        name: name.into(),
        category,
        track: track.into(),
        start_ns: start * 1_000_000,
        dur_ns: duration * 1_000_000,
        parent,
    };
    let ranks = [
        RankTrace {
            rank: 0,
            spans: vec![
                span("step", Category::Ckpt, "main", 0, 100, None),
                span("compute", Category::Compute, "main", 0, 80, Some(0)),
                span("comm", Category::Comm, "nccl", 40, 60, Some(0)),
            ],
            ..Default::default()
        },
        RankTrace { rank: 1, spans: vec![span("step", Category::Ckpt, "main", 0, 120, None)], ..Default::default() },
    ];
    let report = Profile::fold(1, &ranks).unwrap().summary();
    eprintln!(
        "wall durations (100,120) reported ({},{}) slowest={}",
        report.ranks[0].total_ms, report.ranks[1].total_ms, report.straggler_rank
    );
    assert_eq!(report.straggler_rank, 1);
}

async fn cluster(name: &str) -> (tempfile::TempDir, PgSchema, StoreConfig) {
    assert_eq!(
        std::env::var("TRK_AUDIT_DISPOSABLE").as_deref(),
        Ok("1"),
        "set up isolated loopback test services first"
    );
    assert!(std::env::var("TRK_S3_ENDPOINT").unwrap().starts_with("http://127.0.0.1:"));
    assert!(std::env::var("TRK_DATABASE_URL").unwrap().contains("@127.0.0.1:"));
    let d = tempfile::tempdir().unwrap();
    let pg = PgSchema::cluster(name).await.expect("test resources unavailable");
    let cfg = StoreConfig { lease_ttl: Duration::from_secs(30), ..pg.node(d.path()) };
    (d, pg, cfg)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires dedicated loopback test services"]
async fn cluster_patch_preserves_other_fields() {
    let (d, pg, cfg) = cluster("patch").await;
    let a = Store::open(cfg.clone()).await.unwrap();
    let p = a.runs.ensure_project("local", "lab").await.unwrap();
    let r = a.create_run(p.id, CreateRun { name: "base".into(), ..Default::default() }).await.unwrap();
    let run = RunId(r.run_id);
    let b = Store::open(cfg).await.unwrap();
    let one =
        a.patch_run(run, PatchRun { notes: Some("keep".into()), ..Default::default() }, Some(r.version)).await.unwrap();
    let lag = b.runs.get_run_by_id(run).await.unwrap();
    assert_eq!(lag.version, r.version);
    let result =
        b.patch_run(run, PatchRun { tags: Some(vec!["later".into()]), ..Default::default() }, Some(one.version)).await;
    a.runs.sync().await.unwrap();
    let final_run = a.runs.get_run_by_id(run).await.unwrap();
    eprintln!(
        "A v{} notes={:?}, B read v{}, B patch result={:?}, current notes={:?} tags={:?}",
        one.version,
        one.notes,
        lag.version,
        result.as_ref().map(|x| x.version),
        final_run.notes,
        final_run.tags
    );
    drop((a, b));
    pg.close_cluster(d.path()).await;
    assert!(matches!(result, Ok(_) | Err(Error::Conflict(_))));
    assert_eq!(final_run.notes, one.notes);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires dedicated loopback test services"]
async fn cluster_new_pin_survives_compaction() {
    let (d, pg, cfg) = cluster("pins").await;
    let a = Store::open(cfg.clone()).await.unwrap();
    let f = Fixture::new(a.clone(), "base").await;
    let first = f.write(1, [(10, 1.)]).await.unwrap();
    a.seal(f.run).await.unwrap();
    f.write(2, [(10, 9.)]).await.unwrap();
    a.seal(f.run).await.unwrap();
    let b = Store::open(cfg.clone()).await.unwrap();
    let child = f.fork(&b, "child", first).await;
    let pins = a.runs.fork_pins(f.run).await.unwrap();
    let registered = b.runs.fork_pins(f.run).await.unwrap();
    assert_eq!(registered, vec![first]);
    let before = b.query(child, &f.scan(None)).await.unwrap().1.batch;
    assert_eq!(before.num_rows(), 1);
    let compact = a.metrics.compact(f.run, 2).await;
    let fresh = Store::open(cfg).await.unwrap();
    let read = fresh.query(child, &f.scan(None)).await.unwrap().1.batch;
    let inherited = read.column_by_name("value").unwrap().as_primitive::<Float64Type>().values().to_vec();
    eprintln!(
        "A pins={pins:?} B pins={registered:?} compact={compact:?} reopened child={inherited:?} parent={:?}",
        f.values(f.run, None).await
    );
    drop((a, b, fresh, f));
    pg.close_cluster(d.path()).await;
    assert_eq!(inherited, vec![1.]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires dedicated loopback test services"]
async fn cluster_follower_tail_is_reclaimable() {
    let (d, pg, mut cfg) = cluster("ring").await;
    let a = Store::open(cfg.clone()).await.unwrap();
    let f = Fixture::new(a.clone(), "base").await;
    f.write(1, (0..4096).map(|s| (s, 1.))).await.unwrap();
    cfg.engine.live_ring_bytes = 16 * 1024;
    cfg.background = true;
    let b = Store::open(cfg).await.unwrap();
    let g = Fixture::new(b.clone(), "other").await;
    let initial = b.metrics.stats().live_bytes;
    b.run_detail(f.run).await.unwrap();
    let after_read = b.metrics.stats().live_bytes;
    a.seal(f.run).await.unwrap();
    b.runs.sync().await.unwrap();
    let mut last = g.write(1, [(1, 2.)]).await;
    for _ in 0..4 {
        if last.is_ok() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(550)).await;
        last = g.write(1, [(1, 2.)]).await;
    }
    let after = b.metrics.stats().live_bytes;
    b.run_detail(f.run).await.unwrap();
    let relief = b.metrics.stats().live_bytes;
    let retry = g.write(1, [(1, 2.)]).await;
    eprintln!(
        "budget=16384, initial={initial}, read={after_read}, after remote seal and maintenance={after}, unrelated write={last:?}, revisit={relief}, retry={retry:?}"
    );
    b.close().await.unwrap();
    drop((a, b, f, g));
    pg.close_cluster(d.path()).await;
    assert!(last.is_ok());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires dedicated loopback test services"]
async fn cluster_table_only_wrong_bucket_is_rejected() {
    let (d, pg, cfg) = cluster("marker").await;
    let a = Store::open(cfg.clone()).await.unwrap();
    let f = Fixture::new(a.clone(), "base").await;
    let rank = RankTrace {
        rank: 0,
        spans: vec![Span {
            track: "main".into(),
            name: "step".into(),
            category: Category::Compute,
            start_ns: 0,
            dur_ns: 1_000_000,
            parent: None,
        }],
        ..Default::default()
    };
    a.put_trace(f.run, trk_core::trace::TraceUpload { step: 1, ranks: vec![rank] }).await.unwrap();
    assert!(a.runs.all_parts().await.unwrap().is_empty());
    let mut bad = cfg.clone();
    bad.s3.bucket = format!("other-audit-{}-{}", std::process::id(), trk_store::now_ms());
    bad.read_only = true;
    let read = Store::open(bad.clone()).await;
    eprintln!("read_only wrong bucket open={:?}", read.as_ref().map(|_| ()));
    if let Ok(view) = &read {
        let raw = view.rank_trace(f.run, Some(1), trk_core::trace::Pick::Rank(0)).await;
        eprintln!("reading the raw trace in wrong bucket succeeded={}", raw.is_ok());
    }
    bad.read_only = false;
    bad.s3.bucket.push_str("-rw"); // Distinct bucket so the first open cannot affect the second.
    let write = Store::open(bad).await;
    eprintln!("writable wrong bucket open={:?}", write.as_ref().map(|_| ()));
    let correct = Store::open(cfg).await.unwrap();
    assert!(correct.rank_trace(f.run, Some(1), trk_core::trace::Pick::Rank(0)).await.is_ok());
    let blocked = (read.is_err(), write.is_err());
    drop((a, f, read, write, correct));
    pg.close_cluster(d.path()).await;
    assert_eq!(blocked, (true, true));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
#[ignore = "requires dedicated loopback test services and 72 seconds"]
async fn cluster_idle_control_and_read_traffic() {
    let (d, pg, mut cfg) = cluster("idle").await;
    cfg.background = true;
    cfg.lease_ttl = Duration::from_secs(15);
    // Shorten the seal age to show the difference a read makes even past the documented idle interval.
    cfg.engine.seal_age_ms = 2_000;
    let a = Store::open(cfg.clone()).await.unwrap();
    let control = Fixture::new(a.clone(), "control").await;
    let polled = Fixture::new(a.clone(), "polled").await;
    let b = Store::open(cfg).await.unwrap();
    let start = std::time::Instant::now();
    while start.elapsed() < Duration::from_secs(72) {
        a.run_detail(polled.run).await.unwrap();
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    let on_b = async |f: &Fixture| {
        let mut columns = ScalarColumns::default();
        columns.push(f.metric, Some(0), None, None, 1.);
        b.append_columns(f.project, f.run, f.key, columns, FixedCountsBatch::default()).await.map(|r| r.snapshot)
    };
    let idle = on_b(&control).await;
    let reads = on_b(&polled).await;
    eprintln!("after {:?} on node B, idle control={idle:?}, polled by A every 500ms={reads:?}", start.elapsed());
    a.close().await.unwrap();
    b.close().await.unwrap();
    drop((a, b, control, polled));
    pg.close_cluster(d.path()).await;
    assert!(idle.is_ok() && reads.is_ok());
}
