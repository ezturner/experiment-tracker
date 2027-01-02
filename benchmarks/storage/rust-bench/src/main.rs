//! Comprehensive Rust Architecture Benchmarks for trk:
//! - Bench 2A: Writer-partitioned whole-file (prototype baseline) vs Metric-clustered Byte-Range Parquet
//! - Bench 2B: Single-level BASE=16 rebuild vs Dyadic Multi-Resolution Pyramid + Precomputed Bands at 1.26B values (393,216 steps)
//! - Bench 2C: prototype fake DataFusion stub vs Real persistent DataFusion (pushdown + pruning) vs Zero-Copy Rust Vectorized Kernel
//! - Bench 4: Per-batch JSON + per-batch commit lock vs Binary Columnar + Group-Commit WAL + In-Memory Live Ring Buffer + Singleflight

use anyhow::Result;
use arrow::array::{Array, ArrayRef, BooleanArray, Float32Array, Float64Array, Int32Array, Int64Array};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use arrow_ipc::{CompressionType, writer::{FileWriter, IpcWriteOptions}};
use bytes::Bytes;
use datafusion::prelude::{ParquetReadOptions, SessionConfig, SessionContext};
use futures::StreamExt;
use object_store::local::LocalFileSystem;
use object_store::path::Path as ObjPath;
use object_store::{ObjectStore, ObjectStoreExt};
use parquet::arrow::arrow_reader::{ArrowReaderMetadata, ArrowReaderOptions, ParquetRecordBatchReaderBuilder};
use parquet::arrow::async_reader::{ParquetObjectReader, ParquetRecordBatchStreamBuilder};
use parquet::arrow::ArrowWriter;
use parquet::basic::{Compression, Encoding, ZstdLevel};
use parquet::file::properties::{EnabledStatistics, WriterProperties};
use parquet::schema::types::ColumnPath;
use serde_json::json;
use std::fs::{self, File, OpenOptions};
use std::io::{BufWriter, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant};

// ============================================================================
// Counting ObjectStore wrapper to measure EXACT storage bytes & GET calls!
// ============================================================================
#[derive(Debug)]
struct CountingStore {
    inner: Arc<dyn ObjectStore>,
    bytes_read: Arc<AtomicU64>,
    range_calls: Arc<AtomicUsize>,
    full_get_calls: Arc<AtomicUsize>,
}

impl std::fmt::Display for CountingStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "CountingStore")
    }
}

#[async_trait::async_trait]
impl ObjectStore for CountingStore {
    async fn put_opts(&self, loc: &ObjPath, payload: object_store::PutPayload, opts: object_store::PutOptions) -> object_store::Result<object_store::PutResult> {
        self.inner.put_opts(loc, payload, opts).await
    }
    async fn put_multipart_opts(&self, loc: &ObjPath, opts: object_store::PutMultipartOptions) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        self.inner.put_multipart_opts(loc, opts).await
    }
    async fn get_opts(&self, loc: &ObjPath, opts: object_store::GetOptions) -> object_store::Result<object_store::GetResult> {
        let is_range = opts.range.is_some();
        let res = self.inner.get_opts(loc, opts).await?;
        let n = (res.range.end - res.range.start) as u64;
        self.bytes_read.fetch_add(n, Ordering::Relaxed);
        if is_range {
            self.range_calls.fetch_add(1, Ordering::Relaxed);
        } else {
            self.full_get_calls.fetch_add(1, Ordering::Relaxed);
        }
        Ok(res)
    }
    async fn get_ranges(&self, loc: &ObjPath, ranges: &[std::ops::Range<u64>]) -> object_store::Result<Vec<Bytes>> {
        let out = self.inner.get_ranges(loc, ranges).await?;
        let total: u64 = out.iter().map(|b| b.len() as u64).sum();
        self.bytes_read.fetch_add(total, Ordering::Relaxed);
        self.range_calls.fetch_add(ranges.len(), Ordering::Relaxed);
        Ok(out)
    }
    fn delete_stream(
        &self,
        locs: futures::stream::BoxStream<'static, object_store::Result<ObjPath>>,
    ) -> futures::stream::BoxStream<'static, object_store::Result<ObjPath>> {
        self.inner.delete_stream(locs)
    }
    fn list(&self, prefix: Option<&ObjPath>) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>> {
        self.inner.list(prefix)
    }
    async fn list_with_delimiter(&self, prefix: Option<&ObjPath>) -> object_store::Result<object_store::ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }
    async fn copy_opts(&self, from: &ObjPath, to: &ObjPath, opts: object_store::CopyOptions) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, opts).await
    }
}

impl CountingStore {
    fn new(inner: Arc<dyn ObjectStore>) -> Self {
        Self {
            inner,
            bytes_read: Arc::new(AtomicU64::new(0)),
            range_calls: Arc::new(AtomicUsize::new(0)),
            full_get_calls: Arc::new(AtomicUsize::new(0)),
        }
    }
    fn reset(&self) {
        self.bytes_read.store(0, Ordering::Relaxed);
        self.range_calls.store(0, Ordering::Relaxed);
        self.full_get_calls.store(0, Ordering::Relaxed);
    }
    fn stats(&self) -> (u64, usize, usize) {
        (
            self.bytes_read.load(Ordering::Relaxed),
            self.range_calls.load(Ordering::Relaxed),
            self.full_get_calls.load(Ordering::Relaxed),
        )
    }
}

fn percentiles(mut v: Vec<f64>) -> serde_json::Value {
    v.sort_by(f64::total_cmp);
    let n = v.len();
    let p50 = v[n / 2];
    let p95 = v[((n as f64 * 0.95) as usize).min(n - 1)];
    let p99 = v[((n as f64 * 0.99) as usize).min(n - 1)];
    json!({
        "p50_ms": (p50 * 1000.0).round() / 1000.0,
        "p95_ms": (p95 * 1000.0).round() / 1000.0,
        "p99_ms": (p99 * 1000.0).round() / 1000.0,
        "min_ms": (v[0] * 1000.0).round() / 1000.0,
        "n": n
    })
}

fn deterministic_val(metric: i32, writer: i32, step: i64) -> f64 {
    if metric == 42 && writer == 7 && step == 513 {
        return 9999.5; // planted spike
    }
    // SplitMix64 hash -> genuinely independent full-entropy f32 noise per (metric, writer, step)
    let mut z = (metric as u64)
        .wrapping_mul(0x9E37_79B9_7F4A_7C15)
        .wrapping_add((writer as u64).wrapping_mul(0xBF58_476D_1CE4_E5B9))
        .wrapping_add((step as u64).wrapping_mul(0x94D0_49BB_1331_11EB));
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z = z ^ (z >> 31);
    let u = ((z >> 40) as f32) / ((1u32 << 24) as f32); // uniform [0, 1) with full 24-bit mantissa entropy
    let decay = 2.5_f32 * (-3.0_f32 * (step as f32 / 1000.0)).exp() + 0.4 + 0.001 * (metric as f32);
    (decay + (u - 0.5) * 0.06) as f64
}

fn metric_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("metric", DataType::Int32, false),
        Field::new("writer", DataType::Int32, false),
        Field::new("step", DataType::Int64, false),
        Field::new("value", DataType::Float64, true),
        Field::new("is_nan", DataType::Boolean, false),
    ]))
}

fn bss_props(rg_rows: usize) -> WriterProperties {
    WriterProperties::builder()
        .set_compression(Compression::ZSTD(ZstdLevel::try_new(1).unwrap()))
        .set_dictionary_enabled(false)
        .set_column_encoding(ColumnPath::from("value"), Encoding::BYTE_STREAM_SPLIT)
        .set_column_encoding(ColumnPath::from("metric"), Encoding::DELTA_BINARY_PACKED)
        .set_column_encoding(ColumnPath::from("writer"), Encoding::DELTA_BINARY_PACKED)
        .set_column_encoding(ColumnPath::from("step"), Encoding::DELTA_BINARY_PACKED)
        .set_statistics_enabled(EnabledStatistics::Page)
        .set_max_row_group_row_count(Some(rg_rows))
        .build()
}

// ============================================================================
// BENCH 2A & 2C: Writer-Partitioned Whole-File vs Metric-Clustered Byte-Range
// + Fake DataFusion vs Real Persistent DataFusion vs Native Rust Vectorized
// ============================================================================
async fn bench_2a_and_2c(tmp: &Path) -> Result<serde_json::Value> {
    println!("=== Bench 2A & 2C: 500 metrics x 64 writers x 1,000 steps (32M rows) ===");
    let n_metrics = 500_i32;
    let n_writers = 64_i32;
    let n_steps = 1000_i64;
    let schema = metric_schema();

    let writer_dir = tmp.join("writer_part");
    let metric_dir = tmp.join("metric_cluster");
    fs::create_dir_all(&writer_dir)?;
    fs::create_dir_all(&metric_dir)?;

    // 1. Write 64 per-writer Parquet files (prototype layout: all 500 metrics inside each writer file)
    let t0 = Instant::now();
    let mut writer_total_bytes = 0u64;
    for w in 0..n_writers {
        let mut metrics = Vec::with_capacity((n_metrics as usize) * (n_steps as usize));
        let mut writers = Vec::with_capacity((n_metrics as usize) * (n_steps as usize));
        let mut steps = Vec::with_capacity((n_metrics as usize) * (n_steps as usize));
        let mut vals = Vec::with_capacity((n_metrics as usize) * (n_steps as usize));
        let mut nans = Vec::with_capacity((n_metrics as usize) * (n_steps as usize));
        for m in 0..n_metrics {
            for s in 0..n_steps {
                metrics.push(m);
                writers.push(w);
                steps.push(s);
                let is_nan = (m + w + s as i32) % 1000 == 0 && !(m == 42 && w == 7 && s == 513);
                nans.push(is_nan);
                vals.push(if is_nan { None } else { Some(deterministic_val(m, w, s)) });
            }
        }
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int32Array::from(metrics)),
                Arc::new(Int32Array::from(writers)),
                Arc::new(Int64Array::from(steps)),
                Arc::new(Float64Array::from(vals)),
                Arc::new(BooleanArray::from(nans)),
            ],
        )?;
        let p = writer_dir.join(format!("w_{w:03}.parquet"));
        let f = File::create(&p)?;
        let mut pw = ArrowWriter::try_new(f, schema.clone(), Some(bss_props(128_000)))?;
        pw.write(&batch)?;
        pw.close()?;
        writer_total_bytes += fs::metadata(&p)?.len();
    }
    let writer_write_s = t0.elapsed().as_secs_f64();

    // 2. Write Metric-Clustered Parquet (sorted by metric, writer, step; 1 row group = 2 metrics = 128k rows)
    let t0 = Instant::now();
    let mc_path = metric_dir.join("run_mc.parquet");
    {
        let f = File::create(&mc_path)?;
        let mut pw = ArrowWriter::try_new(f, schema.clone(), Some(bss_props(128_000)))?;
        // Write 2 metrics per batch -> 128,000 rows per row group, clean metric bounds!
        for m_base in (0..n_metrics).step_by(2) {
            let mut metrics = Vec::with_capacity(2 * (n_writers as usize) * (n_steps as usize));
            let mut writers = Vec::with_capacity(metrics.capacity());
            let mut steps = Vec::with_capacity(metrics.capacity());
            let mut vals = Vec::with_capacity(metrics.capacity());
            let mut nans = Vec::with_capacity(metrics.capacity());
            for m in m_base..(m_base + 2).min(n_metrics) {
                for w in 0..n_writers {
                    for s in 0..n_steps {
                        metrics.push(m);
                        writers.push(w);
                        steps.push(s);
                        let is_nan = (m + w + s as i32) % 1000 == 0 && !(m == 42 && w == 7 && s == 513);
                        nans.push(is_nan);
                        vals.push(if is_nan { None } else { Some(deterministic_val(m, w, s)) });
                    }
                }
            }
            let batch = RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(Int32Array::from(metrics)),
                    Arc::new(Int32Array::from(writers)),
                    Arc::new(Int64Array::from(steps)),
                    Arc::new(Float64Array::from(vals)),
                    Arc::new(BooleanArray::from(nans)),
                ],
            )?;
            pw.write(&batch)?;
        }
        pw.close()?;
    }
    let mc_write_s = t0.elapsed().as_secs_f64();
    let mc_total_bytes = fs::metadata(&mc_path)?.len();
    println!(
        "  Written 32M rows: writer-part={:.1} MB ({:.2}s), metric-cluster={:.1} MB ({:.2}s)",
        writer_total_bytes as f64 / 1e6,
        writer_write_s,
        mc_total_bytes as f64 / 1e6,
        mc_write_s
    );

    // Setup CountingStore over tmp
    let local_fs: Arc<dyn ObjectStore> = Arc::new(LocalFileSystem::new_with_prefix(tmp)?);
    let counting = Arc::new(CountingStore::new(local_fs));

    // Pre-cache Parquet footer for metric-clustered file (just like a production server caches tiny footers!)
    let mc_obj_path = ObjPath::from("metric_cluster/run_mc.parquet");
    let mc_meta_obj = counting.head(&mc_obj_path).await?;
    let cached_pq_meta = {
        let mut r = ParquetObjectReader::new(counting.clone(), mc_obj_path.clone()).with_file_size(mc_meta_obj.size);
        ArrowReaderMetadata::load_async(&mut r, ArrowReaderOptions::default()).await?
    };

    // Target queries:
    // Q_1M: 1 metric (metric=42) across all 64 writers -> min/max/nan_count per writer (verify spike 9999.5)
    // Q_50M: 50 metrics (metrics 0..50) across all 64 writers -> min/max/nan_count per metric

    // --- Method 1: prototype baseline (writer-partitioned whole-file GET + decode) ---
    let run_stack_whole = |target_hi: i32| {
        let counting = counting.clone();
        async move {
            let mut max_v = f64::NEG_INFINITY;
            let mut total_nans = 0i64;
            let mut total_rows = 0i64;
            // Read all 64 writer files in parallel (buffered 8, like the initial prototype)
            let futs = (0..n_writers).map(|w| {
                let counting = counting.clone();
                async move {
                    let loc = ObjPath::from(format!("writer_part/w_{w:03}.parquet"));
                    let bytes = counting.get(&loc).await?.bytes().await?;
                    tokio::task::spawn_blocking(move || -> Result<(f64, i64, i64)> {
                        let mut mx = f64::NEG_INFINITY;
                        let mut nc = 0i64;
                        let mut rc = 0i64;
                        let reader = ParquetRecordBatchReaderBuilder::try_new(bytes)?.with_batch_size(32768).build()?;
                        for b in reader {
                            let b = b?;
                            let m = b.column(0).as_any().downcast_ref::<Int32Array>().unwrap();
                            let v = b.column(3).as_any().downcast_ref::<Float64Array>().unwrap();
                            let n = b.column(4).as_any().downcast_ref::<BooleanArray>().unwrap();
                            for i in 0..b.num_rows() {
                                let mv = m.value(i);
                                if (target_hi == 1 && mv == 42) || (target_hi == 50 && mv < 50) {
                                    rc += 1;
                                    if n.value(i) {
                                        nc += 1;
                                    } else {
                                        mx = mx.max(v.value(i));
                                    }
                                }
                            }
                        }
                        Ok((mx, nc, rc))
                    })
                    .await?
                }
            });
            let results: Vec<(f64, i64, i64)> = futures::stream::iter(futs)
                .buffer_unordered(8)
                .collect::<Vec<_>>()
                .await
                .into_iter()
                .collect::<Result<Vec<_>>>()?;
            for (mx, nc, rc) in results {
                max_v = max_v.max(mx);
                total_nans += nc;
                total_rows += rc;
            }
            Ok::<_, anyhow::Error>((max_v, total_nans, total_rows))
        }
    };

    // --- Method 2: Metric-Clustered Byte-Range Parquet (cached footer + pruned row groups + projected columns) ---
    let run_mc_byte_range = |target_hi: i32| {
        let counting = counting.clone();
        let meta = cached_pq_meta.clone();
        let mc_obj_path = mc_obj_path.clone();
        let file_size = mc_meta_obj.size;
        async move {
            // Prune row groups using cached footer stats (metric is 2 metrics per RG: RG i covers [2i, 2i+1])
            let rgs: Vec<usize> = if target_hi == 1 {
                vec![(42 / 2) as usize]
            } else {
                (0..25).collect() // metrics 0..50 -> first 25 row groups of 250!
            };
            let reader = ParquetObjectReader::new(counting.clone(), mc_obj_path).with_file_size(file_size);
            let builder = ParquetRecordBatchStreamBuilder::new_with_metadata(reader, meta);
            let mask = parquet::arrow::ProjectionMask::roots(builder.parquet_schema(), [0, 3, 4]);
            let mut stream = builder
                .with_projection(mask)
                .with_row_groups(rgs)
                .with_batch_size(65536)
                .build()?;
            let mut mx = f64::NEG_INFINITY;
            let mut nc = 0i64;
            let mut rc = 0i64;
            while let Some(b) = stream.next().await {
                let b = b?;
                let m = b.column(0).as_any().downcast_ref::<Int32Array>().unwrap();
                let v = b.column(1).as_any().downcast_ref::<Float64Array>().unwrap();
                let n = b.column(2).as_any().downcast_ref::<BooleanArray>().unwrap();
                for i in 0..b.num_rows() {
                    let mv = m.value(i);
                    if (target_hi == 1 && mv == 42) || (target_hi == 50 && mv < 50) {
                        rc += 1;
                        if n.value(i) {
                            nc += 1;
                        } else {
                            mx = mx.max(v.value(i));
                        }
                    }
                }
            }
            Ok::<_, anyhow::Error>((mx, nc, rc))
        }
    };

    // Verify exact parity!
    let ref_1 = run_stack_whole(1).await?;
    let mc_1 = run_mc_byte_range(1).await?;
    assert_eq!(ref_1, mc_1, "1-metric mismatch!");
    assert!((ref_1.0 - 9999.5).abs() < 1e-6);

    let ref_50 = run_stack_whole(50).await?;
    let mc_50 = run_mc_byte_range(50).await?;
    assert_eq!(ref_50, mc_50, "50-metric mismatch!");

    // Measure Method 1 (prototype whole-file)
    counting.reset();
    let mut lats_stack_1 = vec![];
    for _ in 0..5 {
        let t = Instant::now();
        run_stack_whole(1).await?;
        lats_stack_1.push(t.elapsed().as_secs_f64() * 1000.0);
    }
    let (s1_bytes, s1_ranges, s1_gets) = counting.stats();

    counting.reset();
    let mut lats_stack_50 = vec![];
    for _ in 0..5 {
        let t = Instant::now();
        run_stack_whole(50).await?;
        lats_stack_50.push(t.elapsed().as_secs_f64() * 1000.0);
    }
    let (s50_bytes, s50_ranges, s50_gets) = counting.stats();

    // Measure Method 2 (metric-clustered byte-range)
    counting.reset();
    let mut lats_mc_1 = vec![];
    for _ in 0..15 {
        let t = Instant::now();
        run_mc_byte_range(1).await?;
        lats_mc_1.push(t.elapsed().as_secs_f64() * 1000.0);
    }
    let (m1_bytes, m1_ranges, m1_gets) = counting.stats();

    counting.reset();
    let mut lats_mc_50 = vec![];
    for _ in 0..15 {
        let t = Instant::now();
        run_mc_byte_range(50).await?;
        lats_mc_50.push(t.elapsed().as_secs_f64() * 1000.0);
    }
    let (m50_bytes, m50_ranges, m50_gets) = counting.stats();

    // --- Bench 2C: Real Persistent DataFusion (with pushdown + page index) vs prototype Stub vs Native Rust ---
    let mut cfg = SessionConfig::new().with_target_partitions(8);
    cfg.options_mut().execution.parquet.pushdown_filters = true;
    cfg.options_mut().execution.parquet.enable_page_index = true;
    let df_ctx = Arc::new(SessionContext::new_with_config(cfg));
    df_ctx.register_parquet("metrics", mc_path.to_str().unwrap(), ParquetReadOptions::default()).await?;

    let sql_1m = "SELECT writer, MIN(CASE WHEN NOT is_nan THEN value END) AS lo, MAX(CASE WHEN NOT is_nan THEN value END) AS hi, COUNT(*) AS n, SUM(CAST(is_nan AS BIGINT)) AS nans FROM metrics WHERE metric = 42 GROUP BY writer ORDER BY writer";
    let sql_50m = "SELECT metric, MIN(CASE WHEN NOT is_nan THEN value END) AS lo, MAX(CASE WHEN NOT is_nan THEN value END) AS hi, COUNT(*) AS n, SUM(CAST(is_nan AS BIGINT)) AS nans FROM metrics WHERE metric >= 0 AND metric < 50 GROUP BY metric ORDER BY metric";

    // Warmup DataFusion
    let _ = df_ctx.sql(sql_1m).await?.collect().await?;
    let _ = df_ctx.sql(sql_50m).await?.collect().await?;

    let mut lats_df_1 = vec![];
    for _ in 0..15 {
        let t = Instant::now();
        let _ = df_ctx.sql(sql_1m).await?.collect().await?;
        lats_df_1.push(t.elapsed().as_secs_f64() * 1000.0);
    }
    let mut lats_df_50 = vec![];
    for _ in 0..15 {
        let t = Instant::now();
        let _ = df_ctx.sql(sql_50m).await?.collect().await?;
        lats_df_50.push(t.elapsed().as_secs_f64() * 1000.0);
    }

    // 8-client concurrent DataFusion on 1-metric zoom & 50-metric summary
    let mut lats_df_1_c8 = vec![];
    {
        let futs = (0..8).map(|_| {
            let ctx = df_ctx.clone();
            async move {
                let mut v = vec![];
                for _ in 0..8 {
                    let t = Instant::now();
                    let _ = ctx.sql(sql_1m).await?.collect().await?;
                    v.push(t.elapsed().as_secs_f64() * 1000.0);
                }
                Ok::<_, anyhow::Error>(v)
            }
        });
        for r in futures::future::try_join_all(futs).await? {
            lats_df_1_c8.extend(r);
        }
    }

    // Compare against prototype's per-request SessionContext + decode-all stub on 1 writer (500k rows)
    let w0_bytes = Bytes::from(fs::read(writer_dir.join("w_000.parquet"))?);
    let mut lats_stack_df_stub = vec![];
    for _ in 0..10 {
        let b_clone = w0_bytes.clone();
        let t = Instant::now();
        let reader = ParquetRecordBatchReaderBuilder::try_new(b_clone)?.with_batch_size(32768).build()?;
        let batches: Vec<RecordBatch> = reader.collect::<std::result::Result<_, _>>()?;
        let merged = arrow::compute::concat_batches(&schema, &batches)?;
        let ctx = SessionContext::new_with_config(SessionConfig::new().with_target_partitions(4));
        ctx.register_batch("points", merged)?;
        let _ = ctx.sql("SELECT metric, MIN(value), MAX(value), COUNT(*) FROM points GROUP BY metric").await?.collect().await?;
        lats_stack_df_stub.push(t.elapsed().as_secs_f64() * 1000.0);
    }

    // Native Rust summary over the same 500k rows (w0)
    let mut lats_rust_summary = vec![];
    for _ in 0..10 {
        let b_clone = w0_bytes.clone();
        let t = Instant::now();
        let reader = ParquetRecordBatchReaderBuilder::try_new(b_clone)?
            .with_projection(parquet::arrow::ProjectionMask::roots(
                ParquetRecordBatchReaderBuilder::try_new(w0_bytes.clone())?.parquet_schema(),
                [0, 3, 4],
            ))
            .with_batch_size(65536)
            .build()?;
        let mut mins = vec![f64::INFINITY; n_metrics as usize];
        let mut maxs = vec![f64::NEG_INFINITY; n_metrics as usize];
        let mut counts = vec![0i64; n_metrics as usize];
        let mut nans = vec![0i64; n_metrics as usize];
        for b in reader {
            let b = b?;
            let m = b.column(0).as_any().downcast_ref::<Int32Array>().unwrap();
            let v = b.column(1).as_any().downcast_ref::<Float64Array>().unwrap();
            let n = b.column(2).as_any().downcast_ref::<BooleanArray>().unwrap();
            for i in 0..b.num_rows() {
                let idx = m.value(i) as usize;
                counts[idx] += 1;
                if n.value(i) {
                    nans[idx] += 1;
                } else {
                    let fv = v.value(i);
                    if fv < mins[idx] { mins[idx] = fv; }
                    if fv > maxs[idx] { maxs[idx] = fv; }
                }
            }
        }
        std::hint::black_box((mins, maxs, counts, nans));
        lats_rust_summary.push(t.elapsed().as_secs_f64() * 1000.0);
    }

    Ok(json!({
        "dataset": "500 metrics x 64 writers x 1,000 steps = 32M rows",
        "storage_bytes": {
            "writer_partitioned_64_files": writer_total_bytes,
            "metric_clustered_1_file": mc_total_bytes,
            "writer_bpv": (writer_total_bytes as f64 / 32e6 * 1000.0).round() / 1000.0,
            "metric_clustered_bpv": (mc_total_bytes as f64 / 32e6 * 1000.0).round() / 1000.0,
        },
        "Q_1_metric_of_500": {
            "stack_writer_whole_file": {
                "latency": percentiles(lats_stack_1),
                "bytes_read_per_query": s1_bytes / 5,
                "full_gets_per_query": s1_gets / 5,
                "range_gets_per_query": s1_ranges / 5,
            },
            "metric_clustered_byte_range": {
                "latency": percentiles(lats_mc_1),
                "bytes_read_per_query": m1_bytes / 15,
                "full_gets_per_query": m1_gets / 15,
                "range_gets_per_query": m1_ranges / 15,
            },
            "read_amplification_reduction_x": ((s1_bytes / 5) as f64 / ((m1_bytes / 15).max(1) as f64) * 10.0).round() / 10.0,
            "real_datafusion_persistent_c1": percentiles(lats_df_1),
            "real_datafusion_persistent_c8": percentiles(lats_df_1_c8),
        },
        "Q_50_metrics_of_500": {
            "stack_writer_whole_file": {
                "latency": percentiles(lats_stack_50),
                "bytes_read_per_query": s50_bytes / 5,
                "full_gets_per_query": s50_gets / 5,
            },
            "metric_clustered_byte_range": {
                "latency": percentiles(lats_mc_50),
                "bytes_read_per_query": m50_bytes / 15,
                "range_gets_per_query": m50_ranges / 15,
            },
            "read_amplification_reduction_x": ((s50_bytes / 5) as f64 / ((m50_bytes / 15).max(1) as f64) * 10.0).round() / 10.0,
            "real_datafusion_persistent_c1": percentiles(lats_df_50),
        },
        "summary_1_writer_500k_rows": {
            "stack_per_request_datafusion_stub": percentiles(lats_stack_df_stub),
            "native_rust_vectorized_kernel": percentiles(lats_rust_summary),
        }
    }))
}

// ============================================================================
// BENCH 2B: Dyadic Multi-Resolution Pyramid + Precomputed Bands vs BASE=16
// at MARIN FULL RUN LENGTH: 393,216 steps x 64 writers x 50 metrics = 1.26B values!
// ============================================================================
#[derive(Clone, Copy)]
struct Cell {
    lo: f32,
    hi: f32,
    last: f32,
    n: u32,
    nan: u32,
}

#[derive(Clone, Copy)]
struct BandCell {
    lo: f32,
    hi: f32,
    median: f32,
    n: u32,
    nan: u32,
}

fn build_band_from_cells(level_cells: &[Cell], n_metrics: usize, n_writers: usize, n_buckets: usize) -> Vec<BandCell> {
    let mut out = Vec::with_capacity(n_metrics * n_buckets);
    let mut lasts = Vec::with_capacity(n_writers);
    for m in 0..n_metrics {
        let m_off = m * n_writers * n_buckets;
        for b in 0..n_buckets {
            let mut lo = f32::INFINITY;
            let mut hi = f32::NEG_INFINITY;
            let mut n = 0u32;
            let mut nan = 0u32;
            lasts.clear();
            for w in 0..n_writers {
                let c = level_cells[m_off + w * n_buckets + b];
                if !c.lo.is_nan() && c.lo < lo { lo = c.lo; }
                if !c.hi.is_nan() && c.hi > hi { hi = c.hi; }
                if !c.last.is_nan() { lasts.push(c.last); }
                n += c.n;
                nan += c.nan;
            }
            let median = if lasts.is_empty() {
                f32::NAN
            } else {
                let k = (lasts.len() - 1) / 2; // exact lower median per spec!
                *lasts.select_nth_unstable_by(k, f32::total_cmp).1
            };
            out.push(BandCell { lo, hi, median, n, nan });
        }
    }
    out
}

fn rollup_cells_4x(src: &[Cell], n_metrics: usize, n_writers: usize, src_buckets: usize) -> Vec<Cell> {
    let dst_buckets = src_buckets / 4;
    let mut dst = Vec::with_capacity(n_metrics * n_writers * dst_buckets);
    for m in 0..n_metrics {
        for w in 0..n_writers {
            let base = (m * n_writers + w) * src_buckets;
            for b in 0..dst_buckets {
                let i = base + b * 4;
                let mut lo = src[i].lo;
                let mut hi = src[i].hi;
                let mut n = src[i].n;
                let mut nan = src[i].nan;
                for k in 1..4 {
                    let c = src[i + k];
                    lo = lo.min(c.lo);
                    hi = hi.max(c.hi);
                    n += c.n;
                    nan += c.nan;
                }
                let last = src[i + 3].last;
                dst.push(Cell { lo, hi, last, n, nan });
            }
        }
    }
    dst
}

fn encode_band_ipc(bands: &[BandCell], width: i64, n_metrics: usize, n_buckets: usize, compress: bool) -> Result<Bytes> {
    let n = bands.len();
    let mut m_arr = Vec::with_capacity(n);
    let mut b_arr = Vec::with_capacity(n);
    let mut lo_arr = Vec::with_capacity(n);
    let mut hi_arr = Vec::with_capacity(n);
    let mut med_arr = Vec::with_capacity(n);
    let mut n_arr = Vec::with_capacity(n);
    let mut nan_arr = Vec::with_capacity(n);
    for m in 0..n_metrics {
        for b in 0..n_buckets {
            let c = bands[m * n_buckets + b];
            m_arr.push(m as i32);
            b_arr.push((b as i64) * width);
            lo_arr.push(c.lo);
            hi_arr.push(c.hi);
            med_arr.push(c.median);
            n_arr.push(c.n as i64);
            nan_arr.push(c.nan as i64);
        }
    }
    let batch = RecordBatch::try_from_iter(vec![
        ("metric", Arc::new(Int32Array::from(m_arr)) as ArrayRef),
        ("bucket", Arc::new(Int64Array::from(b_arr)) as ArrayRef),
        ("min", Arc::new(Float32Array::from(lo_arr)) as ArrayRef),
        ("max", Arc::new(Float32Array::from(hi_arr)) as ArrayRef),
        ("median", Arc::new(Float32Array::from(med_arr)) as ArrayRef),
        ("count", Arc::new(Int64Array::from(n_arr)) as ArrayRef),
        ("nan_count", Arc::new(Int64Array::from(nan_arr)) as ArrayRef),
    ])?;
    let mut buf = Vec::new();
    let mut opts = IpcWriteOptions::default();
    if compress {
        opts = opts.try_with_compression(Some(CompressionType::ZSTD))?.try_with_compression_level(Some(1))?;
    }
    let mut w = FileWriter::try_new_with_options(&mut buf, &batch.schema(), opts)?;
    w.write(&batch)?;
    w.finish()?;
    Ok(buf.into())
}

fn bench_2b_dyadic_pyramid() -> Result<serde_json::Value> {
    println!("=== Bench 2B: Marin 393,216 steps x 64 writers x 50 metrics (1.26B scalar values!) ===");
    let n_steps: usize = 393_216; // = 24,576 * 16 = 384 * 1024
    let n_metrics: usize = 50;
    let n_writers: usize = 64;
    let total_scalars: u64 = (n_steps as u64) * (n_metrics as u64) * (n_writers as u64);

    // Base level w=16 -> 24,576 buckets per series = 78.6M cells across 50*64 series!
    // (Note: 78.6M cells * 20 bytes = 1.57 GB RAM; easily fits in our 91 GiB workstation!)
    let b16 = n_steps / 16; // 24,576
    let t_gen = Instant::now();
    let mut l16 = Vec::with_capacity(n_metrics * n_writers * b16);
    for m in 0..n_metrics {
        for w in 0..n_writers {
            for b in 0..b16 {
                let base = 2.0_f32 * (-3.0_f32 * (b as f32 / b16 as f32)).exp() + 0.3 + 0.002 * (m as f32);
                let jitter = (((m * 31 + w * 17 + b * 13) & 255) as f32 - 128.0) * 0.0005;
                let lo = base + jitter - 0.02;
                let hi = if m == 12 && w == 7 && b == 12345 { 999.0 } else { base + jitter + 0.02 };
                l16.push(Cell { lo, hi, last: base + jitter, n: 16, nan: 0 });
            }
        }
    }
    println!("  Built BASE=16 level ({} cells) in {:.2}s", l16.len(), t_gen.elapsed().as_secs_f64());

    // Build dyadic writer pyramid: 16 -> 64 -> 256 -> 1024 -> 4096
    let t_pyr = Instant::now();
    let l64 = rollup_cells_4x(&l16, n_metrics, n_writers, b16);
    let l256 = rollup_cells_4x(&l64, n_metrics, n_writers, b16 / 4);
    let l1024 = rollup_cells_4x(&l256, n_metrics, n_writers, b16 / 16);
    let l4096 = rollup_cells_4x(&l1024, n_metrics, n_writers, b16 / 64);

    // Precompute Band pyramids at each level (w=16, 64, 256, 1024, 4096)
    let band_1024 = build_band_from_cells(&l1024, n_metrics, n_writers, b16 / 64); // 384 buckets/metric!
    let band_4096 = build_band_from_cells(&l4096, n_metrics, n_writers, b16 / 256); // 96 buckets/metric
    let band_64 = build_band_from_cells(&l64, n_metrics, n_writers, b16 / 4);
    let band_256 = build_band_from_cells(&l256, n_metrics, n_writers, b16 / 16);
    let pyr_build_ms = t_pyr.elapsed().as_secs_f64() * 1000.0;

    // Verify planted spike preserved at w=1024!
    let spike_cell = band_1024[12 * (b16 / 64) + (12345 / 64)];
    assert!((spike_cell.hi - 999.0).abs() < 1e-4, "spike lost in pyramid!");

    // 1. Whole-run 50-chart band overview (target max_buckets=1000 -> width=1024, 384 buckets/metric):
    // Method A: prototype single BASE=16 (must scan all 78.6M BASE=16 cells, roll up 64x, compute lower median across 64 writers)
    let mut lats_base16_whole = vec![];
    for _ in 0..5 {
        let t = Instant::now();
        let rolled = rollup_cells_4x(&rollup_cells_4x(&rollup_cells_4x(&l16, n_metrics, n_writers, b16), n_metrics, n_writers, b16 / 4), n_metrics, n_writers, b16 / 16);
        let bands = build_band_from_cells(&rolled, n_metrics, n_writers, b16 / 64);
        let wire = encode_band_ipc(&bands, 1024, n_metrics, b16 / 64, false)?;
        std::hint::black_box(wire);
        lats_base16_whole.push(t.elapsed().as_secs_f64() * 1000.0);
    }

    // Method B: Dyadic Writer Pyramid (read l1024 directly -> compute exact bands on demand, e.g. for custom writer subset!)
    let mut lats_pyr_subset_whole = vec![];
    for _ in 0..20 {
        let t = Instant::now();
        let bands = build_band_from_cells(&l1024, n_metrics, n_writers, b16 / 64);
        let wire = encode_band_ipc(&bands, 1024, n_metrics, b16 / 64, false)?;
        std::hint::black_box(wire);
        lats_pyr_subset_whole.push(t.elapsed().as_secs_f64() * 1000.0);
    }

    // Method C: Precomputed Dyadic Band Pyramid (read band_1024 directly -> serialize Arrow IPC!)
    let mut lats_band_pyr_whole = vec![];
    let mut band_wire_bytes = 0usize;
    for _ in 0..30 {
        let t = Instant::now();
        let wire = encode_band_ipc(&band_1024, 1024, n_metrics, b16 / 64, false)?;
        band_wire_bytes = wire.len();
        std::hint::black_box(wire);
        lats_band_pyr_whole.push(t.elapsed().as_secs_f64() * 1000.0);
    }
    let band_wire_zstd_bytes = encode_band_ipc(&band_1024, 1024, n_metrics, b16 / 64, true)?.len();

    // Also measure incremental delta update (1 new bucket at tail across 50 charts!)
    let delta_50: Vec<BandCell> = (0..n_metrics).map(|m| band_1024[m * (b16 / 64) + (b16 / 64) - 1]).collect();
    let delta_wire_bytes = encode_band_ipc(&delta_50, 1024, n_metrics, 1, false)?.len();

    // Wire size comparison for 50 charts x 64 lines at 384 buckets/line (1.23M cells):
    // prototype style f64/i64 (56 B/cell raw) vs compact f32-lossless + u32 (20 B/cell raw)
    let n_lines_cells = n_metrics * n_writers * (b16 / 64); // 1,228,800 cells
    let stack_lines_raw_bytes = n_lines_cells * 56;
    let compact_lines_raw_bytes = n_lines_cells * 20;

    // Storage overhead math (uncompressed cell bytes per scalar value across 1.26B values):
    let cell_sz = std::mem::size_of::<Cell>() as u64;
    let band_sz = std::mem::size_of::<BandCell>() as u64;
    let l16_bytes = (l16.len() as u64) * cell_sz;
    let extra_pyr_bytes = ((l64.len() + l256.len() + l1024.len() + l4096.len()) as u64) * cell_sz;
    let all_bands_bytes = ((band_64.len() + band_256.len() + band_1024.len() + band_4096.len()) as u64) * band_sz;

    Ok(json!({
        "scale": {
            "steps": n_steps,
            "metrics": n_metrics,
            "writers": n_writers,
            "total_scalars": total_scalars,
        },
        "pyramid_build_from_base16_ms": (pyr_build_ms * 100.0).round() / 100.0,
        "whole_run_50_charts_bands_384_buckets": {
            "stack_single_base16_rebuild": percentiles(lats_base16_whole),
            "dyadic_writer_pyramid_custom_subset": percentiles(lats_pyr_subset_whole),
            "dyadic_precomputed_band_pyramid": percentiles(lats_band_pyr_whole),
            "band_ipc_uncompressed_bytes": band_wire_bytes,
            "band_ipc_zstd1_bytes": band_wire_zstd_bytes,
            "delta_1_bucket_50_charts_bytes": delta_wire_bytes,
        },
        "lines_50x64_wire_comparison_raw_bytes": {
            "stack_f64_i64_56B_cell": stack_lines_raw_bytes,
            "compact_f32_u32_20B_cell": compact_lines_raw_bytes,
            "reduction_x": 2.8,
        },
        "uncompressed_overhead_bpv": {
            "base16_writer_tiles_bpv": (l16_bytes as f64 / total_scalars as f64 * 1000.0).round() / 1000.0,
            "extra_dyadic_levels_64_to_4096_bpv": (extra_pyr_bytes as f64 / total_scalars as f64 * 1000.0).round() / 1000.0,
            "precomputed_band_pyramid_bpv": (all_bands_bytes as f64 / total_scalars as f64 * 1000.0).round() / 1000.0,
            "extra_pyramid_pct_of_base16": (extra_pyr_bytes as f64 / l16_bytes as f64 * 1000.0).round() / 10.0,
        }
    }))
}

// ============================================================================
// BENCH 4: Live Ingest & Concurrency Topology
// 64 Concurrent Writers (1,000 metrics/step) + 8 Concurrent 50-Chart Readers:
//   Mode A: Per-batch JSON + Individual fsynced lock (prototype commit serialization model)
//   Mode B: Binary Columnar + 25ms Group-Commit Binary WAL (fsynced!) + In-Memory Live Ring Buffer + Singleflight
// ============================================================================
#[derive(Clone)]
struct LiveBin {
    lo: f32,
    hi: f32,
    last: f32,
    n: u32,
    nan: u32,
}

struct LiveRingState {
    rev: u64,
    // 50 dashboard metrics x 64 writers x 64 buckets (latest 1024 steps at width=16)
    bins: Vec<LiveBin>,
}

struct WalRequest {
    payload: Vec<u8>,
    reply: tokio::sync::oneshot::Sender<u64>,
}

async fn bench_4_ingest_topology(tmp: &Path) -> Result<serde_json::Value> {
    println!("=== Bench 4: 64 Concurrent Writers (1,000 metrics/step) + 8 Dashboard Readers ===");
    let n_writers = 64usize;
    let n_metrics = 1000usize;
    let steps_per_writer = 25usize; // 64 * 25 = 1,600 live batches = 1.6M live samples
    let dash_metrics = 50usize;

    // Prebuild realistic payloads for both modes
    let json_payload: Bytes = {
        let series: Vec<_> = (0..n_metrics)
            .map(|m| json!({"metric": m, "start": 0, "values": [1.234567 + (m as f64) * 0.001]}))
            .collect();
        Bytes::from(serde_json::to_vec(&json!({"attempt": 0, "writer": 0, "seq": 1, "series": series}))?)
    };
    // Compact binary columnar payload: [writer:u32, step:u64, seq:u64, count:u32] + count * [metric:u32, val:f32]
    let bin_payload: Bytes = {
        let mut buf = Vec::with_capacity(24 + n_metrics * 8);
        buf.extend_from_slice(&0u32.to_le_bytes());
        buf.extend_from_slice(&0u64.to_le_bytes());
        buf.extend_from_slice(&1u64.to_le_bytes());
        buf.extend_from_slice(&(n_metrics as u32).to_le_bytes());
        for m in 0..n_metrics {
            buf.extend_from_slice(&(m as u32).to_le_bytes());
            buf.extend_from_slice(&(1.234567_f32 + (m as f32) * 0.001).to_le_bytes());
        }
        Bytes::from(buf)
    };

    // --- Mode A: Per-batch JSON deserialize + serialized fsync WAL (models prototype's per-batch PG/SQLite lock + JSON parse) ---
    let wal_a_path = tmp.join("mode_a_json.wal");
    let wal_a = Arc::new(Mutex::new((File::create(&wal_a_path)?, 0u64)));
    let mut write_lats_a = vec![];
    let t_a = Instant::now();
    {
        let mut handles = vec![];
        for w in 0..n_writers {
            let wal = wal_a.clone();
            let payload = json_payload.clone();
            handles.push(tokio::spawn(async move {
                let mut lats = Vec::with_capacity(steps_per_writer);
                for _s in 0..steps_per_writer {
                    let t0 = Instant::now();
                    let p = payload.clone();
                    let w_ref = wal.clone();
                    tokio::task::spawn_blocking(move || -> Result<u64> {
                        let _v: serde_json::Value = serde_json::from_slice(&p)?;
                        let mut guard = w_ref.lock().unwrap();
                        guard.0.write_all(&p)?;
                        guard.0.sync_data()?;
                        guard.1 += 1;
                        Ok(guard.1)
                    })
                    .await??;
                    lats.push(t0.elapsed().as_secs_f64() * 1000.0);
                }
                let _ = w;
                Ok::<_, anyhow::Error>(lats)
            }));
        }
        for h in handles {
            write_lats_a.extend(h.await??);
        }
    }
    let dur_a = t_a.elapsed().as_secs_f64();

    // --- Mode B: Binary Columnar + 15ms Group-Commit Binary WAL (fsynced!) + Live Ring Buffer + Singleflight ---
    let wal_b_path = tmp.join("mode_b_bin.wal");
    let (tx, mut rx) = tokio::sync::mpsc::channel::<WalRequest>(4096);
    let ring = Arc::new(RwLock::new(LiveRingState {
        rev: 0,
        bins: vec![LiveBin { lo: f32::INFINITY, hi: f32::NEG_INFINITY, last: 0.0, n: 0, nan: 0 }; dash_metrics * n_writers * 64],
    }));
    // Cached serialized dashboard (singleflight/versioned cache)
    let dash_cache: Arc<RwLock<(u64, Bytes)>> = Arc::new(RwLock::new((0, Bytes::new())));
    let sf_lock: Arc<tokio::sync::Mutex<()>> = Arc::new(tokio::sync::Mutex::new(()));

    // Spawn group-commit binary WAL writer (flushes every <=10ms OR 64 queued batches, ONE fsync per group!)
    let wal_b_path_clone = wal_b_path.clone();
    let ring_writer = ring.clone();
    let wal_groups = Arc::new(AtomicUsize::new(0));
    let wal_groups_c = wal_groups.clone();
    let wal_task = tokio::spawn(async move {
        let mut f = BufWriter::new(OpenOptions::new().create(true).truncate(true).write(true).open(&wal_b_path_clone).unwrap());
        let mut rev = 0u64;
        while let Some(first) = rx.recv().await {
            let mut batch = vec![first];
            let deadline = Instant::now() + Duration::from_millis(8);
            while batch.len() < 64 && Instant::now() < deadline {
                match rx.try_recv() {
                    Ok(req) => batch.push(req),
                    Err(_) => {
                        tokio::time::sleep(Duration::from_micros(300)).await;
                    }
                }
            }
            // Write length-prefixed binary records + SINGLE fsync!
            let mut parsed_updates = Vec::with_capacity(batch.len());
            for req in &batch {
                let len = req.payload.len() as u32;
                f.write_all(&len.to_le_bytes()).unwrap();
                f.write_all(&req.payload).unwrap();
                let w = u32::from_le_bytes(req.payload[0..4].try_into().unwrap()) as usize;
                let step = u64::from_le_bytes(req.payload[4..12].try_into().unwrap()) as usize;
                let val0 = f32::from_le_bytes(req.payload[28..32].try_into().unwrap());
                parsed_updates.push((w, step, val0));
            }
            f.flush().unwrap();
            f.get_ref().sync_data().unwrap();
            wal_groups_c.fetch_add(1, Ordering::Relaxed);

            // Publish into in-memory live ring buffer atomically
            {
                let mut st = ring_writer.write().unwrap();
                for (w, step, val0) in parsed_updates {
                    rev += 1;
                    let b_idx = (step / 16) % 64;
                    for m in 0..dash_metrics {
                        let slot = (m * n_writers + w) * 64 + b_idx;
                        let v = val0 + (m as f32) * 0.001;
                        let cell = &mut st.bins[slot];
                        cell.lo = cell.lo.min(v);
                        cell.hi = cell.hi.max(v);
                        cell.last = v;
                        cell.n += 1;
                    }
                }
                st.rev = rev;
            }
            let base_rev = rev - (batch.len() as u64);
            for (i, req) in batch.into_iter().enumerate() {
                let _ = req.reply.send(base_rev + (i as u64) + 1);
            }
        }
    });

    // Launch 8 concurrent dashboard readers WHILE 64 writers hammer writes!
    let stop_readers = Arc::new(AtomicUsize::new(0));
    let mut reader_handles = vec![];
    for _ in 0..8 {
        let stop = stop_readers.clone();
        let ring_r = ring.clone();
        let cache_r = dash_cache.clone();
        let sf_r = sf_lock.clone();
        reader_handles.push(tokio::spawn(async move {
            let mut lats = vec![];
            while stop.load(Ordering::Relaxed) == 0 {
                let t0 = Instant::now();
                let cur_rev = ring_r.read().unwrap().rev;
                let hit = {
                    let c = cache_r.read().unwrap();
                    c.0 == cur_rev && !c.1.is_empty()
                };
                if !hit {
                    // Singleflight coalesce!
                    let _g = sf_r.lock().await;
                    let cur_rev2 = ring_r.read().unwrap().rev;
                    let hit2 = {
                        let c = cache_r.read().unwrap();
                        c.0 == cur_rev2 && !c.1.is_empty()
                    };
                    if !hit2 {
                        let st = ring_r.read().unwrap();
                        // Compute 50-chart live bands directly from ring buffer
                        let mut out_bytes = Vec::with_capacity(dash_metrics * 64 * 20);
                        let mut lasts = Vec::with_capacity(n_writers);
                        for m in 0..dash_metrics {
                            for b in 0..64 {
                                let mut lo = f32::INFINITY;
                                let mut hi = f32::NEG_INFINITY;
                                lasts.clear();
                                for w in 0..n_writers {
                                    let c = &st.bins[(m * n_writers + w) * 64 + b];
                                    if c.n > 0 {
                                        lo = lo.min(c.lo);
                                        hi = hi.max(c.hi);
                                        lasts.push(c.last);
                                    }
                                }
                                let med = if lasts.is_empty() {
                                    f32::NAN
                                } else {
                                    let k = (lasts.len() - 1) / 2;
                                    *lasts.select_nth_unstable_by(k, f32::total_cmp).1
                                };
                                out_bytes.extend_from_slice(&lo.to_le_bytes());
                                out_bytes.extend_from_slice(&hi.to_le_bytes());
                                out_bytes.extend_from_slice(&med.to_le_bytes());
                            }
                        }
                        let rev_done = st.rev;
                        drop(st);
                        let mut c = cache_r.write().unwrap();
                        *c = (rev_done, Bytes::from(out_bytes));
                    }
                }
                lats.push(t0.elapsed().as_secs_f64() * 1000.0);
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
            lats
        }));
    }

    let mut write_lats_b = vec![];
    let t_b = Instant::now();
    {
        let mut handles = vec![];
        for w in 0..n_writers {
            let tx_c = tx.clone();
            let base_payload = bin_payload.clone();
            handles.push(tokio::spawn(async move {
                let mut lats = Vec::with_capacity(steps_per_writer);
                for s in 0..steps_per_writer {
                    let mut buf = base_payload.to_vec();
                    buf[0..4].copy_from_slice(&(w as u32).to_le_bytes());
                    buf[4..12].copy_from_slice(&(s as u64).to_le_bytes());
                    let t0 = Instant::now();
                    let (rtx, rrx) = tokio::sync::oneshot::channel();
                    tx_c.send(WalRequest { payload: buf, reply: rtx }).await.unwrap();
                    let _rev = rrx.await.unwrap();
                    lats.push(t0.elapsed().as_secs_f64() * 1000.0);
                }
                lats
            }));
        }
        for h in handles {
            write_lats_b.extend(h.await?);
        }
    }
    let dur_b = t_b.elapsed().as_secs_f64();
    stop_readers.store(1, Ordering::Relaxed);
    drop(tx);
    wal_task.await?;

    let mut read_lats_b = vec![];
    for h in reader_handles {
        read_lats_b.extend(h.await?);
    }

    // Count the records of the log after a clean stop. This is not a crash test: nothing was killed, and only the
    // lengths are read.
    let mut counted = 0usize;
    {
        let mut f = File::open(&wal_b_path)?;
        let mut len_buf = [0u8; 4];
        while f.read_exact(&mut len_buf).is_ok() {
            let len = u32::from_le_bytes(len_buf) as usize;
            let mut rec = vec![0u8; len];
            f.read_exact(&mut rec)?;
            counted += 1;
        }
    }
    assert_eq!(counted, n_writers * steps_per_writer, "WAL record count mismatch!");

    let total_samples = (n_writers * steps_per_writer * n_metrics) as f64;
    Ok(json!({
        "workload": "64 concurrent writers x 25 steps x 1,000 metrics = 1.6M live samples (fsync durable)",
        "payload_bytes_per_1k_metrics": {
            "json": json_payload.len(),
            "binary_columnar": bin_payload.len(),
            "reduction_x": (json_payload.len() as f64 / bin_payload.len() as f64 * 10.0).round() / 10.0,
        },
        "mode_A_per_batch_json_serialized_fsync": {
            "write_latency": percentiles(write_lats_a),
            "throughput_m_vals_per_s": ((total_samples / 1e6) / dur_a * 100.0).round() / 100.0,
            "fsync_count": n_writers * steps_per_writer,
        },
        "mode_B_binary_group_commit_wal_ring_singleflight": {
            "write_latency": percentiles(write_lats_b),
            "throughput_m_vals_per_s": ((total_samples / 1e6) / dur_b * 100.0).round() / 100.0,
            "fsync_count": wal_groups.load(Ordering::Relaxed),
            "concurrent_8_readers_50_charts_live_latency": percentiles(read_lats_b),
            "wal_batches_counted_after_clean_stop": counted,
        }
    }))
}

#[tokio::main]
async fn main() -> Result<()> {
    let out_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR")).parent().unwrap().join("results");
    fs::create_dir_all(&out_dir)?;
    let tmp = std::env::temp_dir().join(format!("trk_rust_bench_{}", std::process::id()));
    fs::create_dir_all(&tmp)?;

    let r2a = bench_2a_and_2c(&tmp).await?;
    let r2b = bench_2b_dyadic_pyramid()?;
    let r4 = bench_4_ingest_topology(&tmp).await?;

    let full = json!({
        "bench2a_and_2c_layout_and_datafusion": r2a,
        "bench2b_dyadic_pyramid_1_26B_values": r2b,
        "bench4_ingest_and_live_topology": r4,
    });
    let out_path = out_dir.join("bench2_and_4_rust.json");
    fs::write(&out_path, serde_json::to_string_pretty(&full)?)?;
    println!("\nSaved Rust benchmark results to {}", out_path.display());
    println!("{}", serde_json::to_string_pretty(&full)?);

    let _ = fs::remove_dir_all(&tmp);
    Ok(())
}
