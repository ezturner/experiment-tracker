use arrow_array::{
    Array, RecordBatch,
    cast::AsArray,
    types::{Float32Type, Float64Type, Int32Type, Int64Type, UInt64Type},
};
use std::{path::Path, sync::Arc};
use trk_core::{
    api::*,
    frame::Key,
    ingest::{JsonBatch, JsonCounts, MetricRef},
    *,
};
use trk_store::{ColumnId, Mode, Store, StoreConfig};

struct Lab {
    store: Arc<Store>,
    _dir: tempfile::TempDir,
    project: ProjectId,
    run: RunId,
    attempt: i32,
    writers: [i32; 2],
    loss: i32,
}

impl Lab {
    async fn init() -> Self {
        let dir = tempfile::tempdir_in(Path::new(file!()).parent().unwrap()).unwrap();
        let cfg = StoreConfig { background: false, ..StoreConfig::new(Mode::File, dir.path()) };
        let store = Store::open(cfg).await.unwrap();
        let project = store.runs.ensure_project("local", "lab").await.unwrap().id;
        let run = RunId(
            store.create_run(project, CreateRun { name: "base".into(), ..Default::default() }).await.unwrap().run_id,
        );
        let attempt = store.create_attempt(run, AttemptSpec::default()).await.unwrap().attempt_id;
        let loss = store.runs.intern_metrics(project, &[MetricSpec::scalar("train/loss")]).await.unwrap()[0].id.0;
        let mut writers = [0; 2];
        for rank in 0..2 {
            writers[rank] = store
                .runs
                .register_writer(
                    run,
                    &WriterSpec { label: format!("w{rank}"), rank: Some(rank as i32), ..Default::default() },
                )
                .await
                .unwrap()
                .id
                .0;
        }
        Self { store, _dir: dir, project, run, attempt, writers, loss }
    }

    async fn log(&self, rank: usize, seq: i64, points: impl IntoIterator<Item = (i64, f64)>) {
        let mut c = ScalarColumns::default();
        for (step, value) in points {
            c.push(self.loss, Some(step), None, None, value);
        }
        self.store
            .append_columns(
                self.project,
                self.run,
                Key { attempt: self.attempt, writer: self.writers[rank], seq },
                c,
                FixedCountsBatch::default(),
            )
            .await
            .unwrap();
    }

    async fn sql(&self, sql: &str) -> RecordBatch {
        trk_sql::Sql::new(self.store.clone())
            .query(&SqlRequest {
                sql: sql.into(),
                project: Some("lab".into()),
                run: Some("base".into()),
                snapshot: None,
            })
            .await
            .unwrap()
            .batch
    }

    async fn counts(&self, writer: usize, seq: i64, fixed_counts: Vec<JsonCounts>) {
        self.store
            .append_json(
                self.project,
                self.run,
                JsonBatch {
                    attempt: self.attempt,
                    writer: self.writers[writer],
                    seq,
                    points: vec![],
                    series: vec![],
                    fixed_counts,
                },
            )
            .await
            .unwrap();
    }

    fn query(&self, kind: QueryKind, steps: [i64; 2]) -> QueryRequest {
        QueryRequest { metrics: vec![MetricRef::Id(self.loss)], step_range: Some(steps), ..QueryRequest::new(kind) }
    }
}

#[tokio::test]
async fn sealed_scans_respect_memory_budget() {
    let lab = Lab::init().await;
    lab.log(0, 1, (0..4096).chain([1_000_000]).map(|s| (s, s as f64))).await;
    let req = lab.query(QueryKind::Scan, [0, 4096]);
    let scope = lab.store.resolve(lab.run, &req).await.unwrap().scope;
    let scan = |budget| lab.store.scan(scope.clone(), ColumnId::ALL.to_vec(), budget);
    assert!(matches!(scan(2048).await, Err(Error::TooLarge(_))));
    let live = scan(1 << 20).await.unwrap();
    assert_eq!(live.iter().map(RecordBatch::num_rows).sum::<usize>(), 4096);
    lab.store.metrics.seal(lab.run).await.unwrap();
    assert_eq!(scan(1 << 20).await.unwrap(), live);
    let sealed = scan(2048).await;
    eprintln!(
        "Sealed 2048-byte cap, rows and Arrow bytes {:?}",
        sealed.as_ref().map(|v| v.iter().map(|b| (b.num_rows(), b.get_array_memory_size())).collect::<Vec<_>>())
    );
    assert!(matches!(sealed, Err(Error::TooLarge(_))));
}

fn number(b: &RecordBatch, name: &str, row: usize) -> f64 {
    let c = b.column_by_name(name).unwrap();
    assert!(!c.is_null(row));
    if let Some(v) = c.as_primitive_opt::<Float64Type>() {
        v.value(row)
    } else {
        c.as_primitive::<Float32Type>().value(row) as f64
    }
}

#[tokio::test]
async fn lower_and_tied_samples_cannot_replace_sealed_latest() {
    let mut results = vec![];
    for (writer, step) in [(0, 5), (1, 10)] {
        let lab = Lab::init().await;
        lab.log(0, 1, [(10, 0.25)]).await;
        lab.store.seal(lab.run).await.unwrap();
        assert_eq!(number(&lab.sql("SELECT loss FROM runs").await, "loss", 0), 0.25);
        lab.log(writer, if writer == 0 { 2 } else { 1 }, [(step, 9.)]).await;
        lab.store.seal(lab.run).await.unwrap();
        let r = lab.store.runs.get_run_by_id(lab.run).await.unwrap();
        let b = lab.sql("SELECT step, loss FROM runs").await;
        let summary = lab.store.query(lab.run, &lab.query(QueryKind::Summary, [0, 11])).await.unwrap().1.batch;
        assert_eq!(number(&summary, "last", 0), 0.25);
        let raw = lab.store.query(lab.run, &lab.query(QueryKind::Scan, [10, 11])).await.unwrap().1.batch;
        assert_eq!(number(&raw, "value", 0), 0.25);
        assert_eq!(r.last_step, Some(10));
        let Lab { store, _dir, run, .. } = lab;
        store.close().await.unwrap();
        drop(store);
        let cfg = StoreConfig { background: false, ..StoreConfig::new(Mode::File, _dir.path()) };
        let reopened = Store::open(cfg).await.unwrap();
        let disk = reopened.runs.get_run_by_id(run).await.unwrap();
        results.push((r.summary["train/loss"].lst, number(&b, "loss", 0), disk.summary["train/loss"].lst));
    }
    assert_eq!(results, vec![(Some(0.25), 0.25, Some(0.25)); 2]);
}

#[tokio::test]
async fn histogram_bins_are_not_experts() {
    let lab = Lab::init().await;
    let hist = lab
        .store
        .runs
        .register_schema(lab.run, &SchemaOrPlacementSpec::Histogram { edges: vec![0., 1., 2.] })
        .await
        .unwrap();
    let moe = lab.store.runs.register_schema(lab.run, &SchemaOrPlacementSpec::Routing { experts: 2 }).await.unwrap();
    lab.counts(0, 1, vec![counts("grad_hist", 5, hist, 0, [15, 75]), counts(ROUTE, 5, moe, 0, [9, 1])]).await;
    let mut results = vec![];
    for seal in [false, true] {
        if seal {
            lab.store.seal(lab.run).await.unwrap();
        }
        assert_eq!(routing(&lab, [0, 6]).await, ([9, 1], 1));
        let b = lab.sql("SELECT tokens, share_pct FROM routing ORDER BY tokens").await;
        let tokens = b.column_by_name("tokens").unwrap().as_primitive::<Int64Type>();
        results.push((0..b.num_rows()).map(|i| (tokens.value(i), number(&b, "share_pct", i))).collect::<Vec<_>>());
    }
    assert_eq!(results, vec![vec![(1, 10.), (9, 90.)]; 2]);
}
const ROUTE: &str = "moe.layer_0.expert_counts";

fn counts(metric: &str, step: i64, schema_id: u32, placement_id: u32, values: [u64; 2]) -> JsonCounts {
    JsonCounts {
        metric: MetricRef::Name(metric.into()),
        step,
        time_ms: None,
        schema_id,
        placement_id,
        counts: values.into(),
    }
}

async fn routing(lab: &Lab, window: [i64; 2]) -> ([u64; 2], i64) {
    let q = QueryRequest {
        metrics: vec![MetricRef::Name(ROUTE.into())],
        step_range: Some(window),
        ..QueryRequest::new(QueryKind::RoutingSum)
    };
    let a = lab.store.query(lab.run, &q).await.unwrap().1;
    let c = a.batch.column_by_name("count").unwrap().as_primitive::<UInt64Type>();
    let n = a.batch.column_by_name("observed_steps").unwrap().as_primitive::<Int64Type>();
    assert_eq!(c.len(), 2);
    assert_eq!(n.value(0), n.value(1));
    ([c.value(0), c.value(1)], n.value(0))
}

#[tokio::test]
async fn corrected_routing_uses_logical_experts_and_distinct_steps() {
    let lab = Lab::init().await;
    let moe = lab.store.runs.register_schema(lab.run, &SchemaOrPlacementSpec::Routing { experts: 2 }).await.unwrap();
    let swap = lab
        .store
        .runs
        .register_schema(lab.run, &SchemaOrPlacementSpec::Placement { logical: vec![1, 0] })
        .await
        .unwrap();
    let sample = |step| counts(ROUTE, step, moe, if step >= 512 { swap } else { 0 }, [1, 4]);
    lab.counts(0, 1, (0..1024).map(sample).collect()).await;
    lab.counts(1, 1, (0..1024).step_by(3).map(sample).collect()).await;
    for stage in 0..5 {
        match stage {
            1 | 3 => {
                lab.store.metrics.seal(lab.run).await.unwrap();
            }
            2 => lab.counts(0, 2, vec![counts(ROUTE, 513, moe, 0, [40, 9])]).await,
            4 => {
                assert!(lab.store.metrics.compact(lab.run, 2).await.unwrap() > 0);
            }
            _ => {}
        }
        for [lo, hi] in [[0, 1024], [14, 995], [511, 514], [513, 514], [256, 800]] {
            let mut total = [0, 0];
            for step in lo..hi {
                let [x, y] = if step < 512 { [1, 4] } else { [4, 1] };
                if step % 3 == 0 {
                    total[0] += x;
                    total[1] += y;
                }
                let [x, y] = if stage >= 2 && step == 513 { [40, 9] } else { [x, y] };
                total[0] += x;
                total[1] += y;
            }
            assert_eq!(routing(&lab, [lo, hi]).await, (total, hi - lo), "stage {stage} range {lo}..{hi}");
        }
    }
}

fn equal_float(actual: f64, expected: f64) {
    assert!(actual == expected || (actual.is_nan() && expected.is_nan()), "got {actual} expected {expected}");
}

#[tokio::test]
async fn clipped_bands_match_raw_oracle_under_correction() {
    let lab = Lab::init().await;
    let mut values: Vec<Vec<f64>> = (0..2)
        .map(|w| {
            (0..8192)
                .map(|s| match s {
                    0..=255 => f64::NAN,
                    444 => f64::INFINITY,
                    1700 => f64::NEG_INFINITY,
                    _ if (s + w) % 83 == 0 => f64::NAN,
                    _ if s % 127 == 0 => 7.,
                    _ => ((s + w) % 31) as f64 * 0.1,
                })
                .collect()
        })
        .collect();
    for (w, data) in values.iter().enumerate() {
        lab.log(w, 1, data.iter().enumerate().map(|(s, v)| (s as i64, *v))).await;
    }
    for stage in 0..5 {
        match stage {
            1 | 3 => {
                lab.store.metrics.seal(lab.run).await.unwrap();
            }
            2 => {
                lab.log(0, 2, [(260, 100.), (260, 0.125), (999, f64::NAN)]).await;
                values[0][260] = 0.125;
                values[0][999] = f64::NAN;
            }
            4 => {
                assert!(lab.store.metrics.compact(lab.run, 2).await.unwrap() > 0);
            }
            _ => {}
        }
        let scan = lab.store.query(lab.run, &lab.query(QueryKind::Scan, [999, 1000])).await.unwrap().1.batch;
        assert_eq!(scan.num_rows(), 2);
        assert_eq!(scan.column_by_name("value").unwrap().is_null(0), stage >= 2);
        assert_eq!(scan.column_by_name("is_nan").unwrap().as_boolean().value(0), stage >= 2);
        for (lo, hi, cap) in
            [(0, 8192, 128), (31, 8065, 19), (221, 432, 400), (254, 1001, 16), (443, 1702, 4), (510, 8080, 1)]
        {
            let req = QueryRequest { max_buckets: cap, ..lab.query(QueryKind::Bands, [lo, hi]) };
            let a = lab.store.query(lab.run, &req).await.unwrap().1;
            let b = &a.batch;
            if lo == 0 {
                eprintln!("stage {stage} width {} path {:?}", a.width, a.path);
            }
            let mut width = 1;
            while ((hi - 1) / width - lo / width) >= cap as i64 {
                width *= 2;
            }
            assert_eq!(a.width, width);
            let int = |name: &str, i| b.column_by_name(name).unwrap().as_primitive::<Int64Type>().value(i);
            let buckets: Vec<_> = (lo / width..=(hi - 1) / width).map(|k| k * width).collect();
            assert_eq!(b.num_rows(), buckets.len());
            for (i, start) in buckets.into_iter().enumerate() {
                let (first, end) = (start.max(lo), (start + width).min(hi));
                let (mut min, mut max, mut median, mut nans, mut at, mut writer) =
                    (f64::NAN, f64::NAN, f64::NAN, 0, -1, -1);
                for step in first..end {
                    for (w, data) in values.iter().enumerate() {
                        let v = data[step as usize];
                        if v.is_nan() {
                            nans += 1;
                            continue;
                        }
                        min = min.min(v);
                        if max.is_nan() || v > max {
                            max = v;
                            at = step;
                            writer = lab.writers[w];
                        }
                        if step == end - 1 {
                            median = median.min(v);
                        }
                    }
                }
                assert_eq!((int("bucket", i), int("count", i), int("nan_count", i)), (start, 2 * (end - first), nans));
                assert_eq!(
                    (int("max_step", i), b.column_by_name("max_writer").unwrap().as_primitive::<Int32Type>().value(i)),
                    (at, writer)
                );
                for (name, target) in [("min", min), ("max", max), ("median", median)] {
                    equal_float(number(b, name, i), target);
                }
            }
        }
    }
}

// Spy on only the exact zeroed allocation predicted from the gap. The test binary is serial.
use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
static TARGET: AtomicUsize = AtomicUsize::new(0);
static SEEN: AtomicUsize = AtomicUsize::new(0);
#[global_allocator]
static ALLOC: Watch = Watch;
struct Watch;
// SAFETY: every allocation and release goes to System with unchanged arguments.
unsafe impl GlobalAlloc for Watch {
    unsafe fn alloc(&self, l: Layout) -> *mut u8 {
        unsafe { System.alloc(l) }
    }
    unsafe fn dealloc(&self, p: *mut u8, l: Layout) {
        unsafe { System.dealloc(p, l) }
    }
    unsafe fn alloc_zeroed(&self, l: Layout) -> *mut u8 {
        if l.size() == TARGET.load(Relaxed) {
            SEEN.fetch_add(1, Relaxed);
        }
        unsafe { System.alloc_zeroed(l) }
    }
}

#[tokio::test]
async fn recount_two_samples_should_not_allocate_by_gap() {
    let mut matches = vec![];
    for gap in [1 << 24, 1 << 26] {
        let lab = Lab::init().await;
        lab.log(0, 1, [(0, 1.), (gap, 1.)]).await;
        let bytes = ((gap / 256 + 1) * 4) as usize;
        for sealed in [false, true] {
            if sealed {
                lab.store.metrics.seal(lab.run).await.unwrap();
            }
            TARGET.store(bytes, Relaxed);
            SEEN.store(0, Relaxed);
            lab.store.recount(lab.run).await.unwrap();
            TARGET.store(0, Relaxed);
            if SEEN.load(Relaxed) != 0 {
                matches.push((gap, sealed, bytes));
            }
        }
    }
    assert!(matches.is_empty(), "allocations (step gap,sealed,bytes) {matches:?}");
}
