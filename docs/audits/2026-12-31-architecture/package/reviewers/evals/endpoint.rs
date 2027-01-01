// Distinguish Arrow batch size from timing and in-process storage costs.
use trk_core::{
    MetricSpec, RunId, ScalarColumns, WriterSpec,
    api::{CreateRun, QueryKind, QueryRequest},
    frame::Key,
    ingest::MetricRef,
};
use trk_store::{Mode, Store, StoreConfig};
const N: i64 = 16_384;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn endpoints() {
    let dir = tempfile::tempdir_in(std::path::Path::new(file!()).parent().unwrap()).unwrap();
    let s = Store::open(StoreConfig { background: false, ..StoreConfig::new(Mode::File, dir.path()) }).await.unwrap();
    let p = s.runs.ensure_project("local", "lab").await.unwrap().id;
    let req = CreateRun { name: "metrics".into(), ..Default::default() };
    let run = RunId(s.create_run(p, req).await.unwrap().run_id);
    let defs = s
        .runs
        .intern_metrics(p, &["eval/core/accuracy", "eval/core/mmlu", "eval/core/bbh"].map(MetricSpec::scalar))
        .await
        .unwrap();
    let attempt = s.create_attempt(run, Default::default()).await.unwrap().attempt_id;
    for rank in 0..4 {
        let writer = s
            .runs
            .register_writer(run, &WriterSpec { label: format!("r{rank}"), rank: Some(rank), ..Default::default() })
            .await
            .unwrap()
            .id
            .0;
        let mut rows = ScalarColumns::default();
        for step in 0..N {
            rows.push(defs[0].id.0, Some(step), None, None, step as f64 + rank as f64);
        }
        for step in 0..2 {
            rows.push(defs[1].id.0, Some(step), None, None, step as f64 + rank as f64);
        }
        if rank == 0 {
            rows.push(defs[2].id.0, Some(4), None, Some(2), 55.);
            rows.push(defs[2].id.0, Some(5), None, Some(3), f64::NAN);
        }
        s.append_columns(p, run, Key { attempt, writer, seq: 1 }, rows, Default::default()).await.unwrap();
    }
    s.seal(run).await.unwrap();
    let snapshot = Some(s.metrics.head(run).await.unwrap());
    let ask = async |kind: QueryKind, ids: &[usize], bounds: [i64; 2]| {
        let q = QueryRequest {
            snapshot,
            step_range: Some(bounds),
            max_buckets: if kind == QueryKind::Chart { 1 } else { 2048 },
            metrics: ids.iter().map(|&i| MetricRef::Id(defs[i].id.0)).collect(),
            ..QueryRequest::new(kind)
        };
        let ans = s.query(run, &q).await.unwrap().1;
        let ipc = trk_core::ipc::write_file(&ans.batch, trk_core::ipc::Compression::Lz4, &ans.metadata).unwrap();
        eprintln!(
            "{kind:?} {ids:?} {bounds:?} width={} rows={} Arrow bytes={} LZ4 IPC bytes={} path={:?}",
            ans.width,
            ans.batch.num_rows(),
            ans.batch.get_array_memory_size(),
            ipc.len(),
            ans.path
        );
        ans
    };
    use QueryKind::{Bands, Chart, Scan};
    let b = ask(Bands, &[0, 1], [0, N]).await;
    let bs =
        trk_viz_data::Bands::decode(&b.batch, &trk_viz_data::Meta { width: b.width, ..Default::default() }).unwrap();
    // Replicate the range merge used for final buckets in trk-mcp/src/tools/evals.rs.
    let ends: Vec<_> = bs
        .series
        .iter()
        .map(|ser| {
            let pos = ser.median.iter().rposition(|v| v.is_finite()).unwrap();
            assert!(ser.count[pos] > 1);
            let lo = ser.bucket[pos];
            [lo, (lo + bs.width).min(N)]
        })
        .collect();
    assert_eq!(ends, [[N - 8, N], [0, 8]]);
    let merged = [ends[0][0].min(ends[1][0]), ends[0][1].max(ends[1][1])];
    let scan = ask(Scan, &[0, 1], merged).await.batch;
    let chart = ask(Chart, &[0, 1], merged).await.batch;
    assert_eq!((scan.num_rows(), chart.num_rows()), (65_544, 8));
    let tails = ask(Scan, &[0], ends[0]).await.batch.num_rows() + ask(Scan, &[1], ends[1]).await.batch.num_rows();
    assert_eq!(tails, 40);
    let n = ask(Chart, &[2], [0, 6]).await.batch;
    let raw = ask(Scan, &[2], [0, 6]).await.batch;
    let last = trk_core::table::json(&n);
    let rows = trk_core::table::json(&raw);
    eprintln!("NaN at tail, Chart={last:?} Scan={rows:?}");
    assert_eq!(last[0]["last"], "NaN");
    assert_eq!(last[0]["last_step"], 5);
    assert_eq!(rows[0]["value"].as_f64(), Some(55.));
    assert_eq!(rows[0]["source_step"], 2);
    s.close().await.unwrap();
}
