# Data access layer

> The runnable [interface check](../tools/store-interface/README.md) covers the original traits. See [the production traits](../crates/trk-store/src/traits.rs) for the current implementation.

`trk-store` is the only crate that knows which database, file format, or object store is in use. Everything else asks it semantic questions, so swapping SQLite for PostgreSQL, Parquet for Vortex, or adding ClickHouse/Lance is a configuration change, not a rewrite.

```text
           server · CLI · importers · SQL/MCP (`trk-query`)
                                 │
                             trk-store
      shared code: ViewMode/lineage resolution, NaN rules, MVCC, defaults
   ┌───────────┬────────────┬────┴────────┬──────────────┬──────────────┐
RunStore   MetricStore  TraceStore    TableStore     BlobStore
SQLite     WAL+Parquet  Parquet       Parquet        local disk
Postgres   (+Pyramids,  Vortex        Lance v2       S3 / GCS
           Vortex opt.) ClickHouse                   (object_store)
```

[Data model](data-model.md) defines the semantic entities and invariants; [Storage](storage.md) covers the physical formats, engines, and benchmarks behind each backend.

## How it stays independent

1. **Methods answer domain questions, not raw database queries.** Callers ask for charts, bands, routing totals, or flame graphs; no SQL dialect or file path crosses `trk-store`.
2. **Minimal core + fast-path overrides.** A conforming metric or trace backend only needs `append`, `scan`, and `delete` to pass conformance tests; optimized backends override `chart`, `bands`, `heatmap`, `routing_sum`, `find`, `latest`, and columnar scans to meet speed targets.
3. **Optimizations cannot change the answer.** Conformance tests (`trk store check`) compare every fast path against the reference oracle over random rewinds, corrections, sparse steps, NaNs, and infinities.
4. **Lineage and `ViewMode` resolve once in shared code.** `RunStore` events and DAG links resolve into ordered, non-overlapping half-open `Piece` ranges once per snapshot; storage backends never implement fork/rewind business logic.
5. **Typed summary filtering stays consistent across SQLite and PostgreSQL.** Shared code manages the in-memory columnar summary cache and defines exact tie-breaking and null/NaN sort placement.

## Core compiled traits (verified by `store-interface`)

The [interface check](../tools/store-interface/README.md) compiles the three `rust` blocks in this section. It supplies the ID and result types and compares the memory, file and SQLite metric backends.

```rust
/// Data from one process. A higher `seq` wins when the same point is sent twice, so retries are safe.
pub struct Batch { pub attempt: AttemptId, pub writer: WriterId, pub seq: u64, pub points: Vec<Point> }

/// `at` is the step for training metrics, or milliseconds for hardware readings.
pub struct Point { pub metric: MetricId, pub at: u64, pub value: Value }

pub enum Value { Number(f64), Counts(Vec<u64>) } // Counts is a histogram on fixed bin edges

/// Part of a run's history: this range, taken from this attempt.
pub struct Piece { pub attempt: AttemptId, pub range: Range<u64> }

/// Pieces are in order and never overlap. `None` means all of them.
pub struct Select { pub pieces: Vec<Piece>, pub metrics: Option<Vec<MetricId>>, pub writers: Option<Vec<WriterId>> }

/// Values of one metric from one writer. A long series may arrive as several blocks.
pub struct Block { pub writer: WriterId, pub metric: MetricId, pub at: Vec<u64>, pub values: Vec<Value> }

#[async_trait]
pub trait MetricStore: Send + Sync {
    // Every backend writes these three.

    /// Returns once the batch would survive a crash.
    async fn append(&self, batch: &Batch) -> Result<()>;
    /// Exact values, ordered by writer, then metric, then position.
    fn scan<'a>(&'a self, select: &'a Select) -> BoxStream<'a, Result<Block>>;
    async fn delete(&self, attempt: AttemptId) -> Result<()>;

    // These work already. Backends replace them to go faster.

    /// Each metric in an attempt: number or histogram, how many writers, first and last position.
    async fn contents(&self, attempt: AttemptId) -> Result<Vec<MetricInfo>> {
        defaults::contents(self, attempt).await
    }
    /// Minimum, maximum, last value and NaN count per bucket.
    async fn chart(&self, select: &Select, max_buckets: u32) -> Result<Vec<Chart>> {
        defaults::chart(self, select, max_buckets).await
    }
    /// Minimum, median and maximum across writers, per bucket.
    async fn bands(&self, select: &Select, max_buckets: u32) -> Result<Vec<Bands>> {
        defaults::bands(self, select, max_buckets).await
    }
    /// Histogram counts added up per bucket.
    async fn heatmap(&self, select: &Select, max_buckets: u32) -> Result<Vec<Heatmap>> {
        defaults::heatmap(self, select, max_buckets).await
    }
    /// Spikes, NaNs and threshold crossings.
    async fn find(&self, select: &Select, test: Test, limit: usize) -> Result<Vec<Hit>> {
        defaults::find(self, select, test, limit).await
    }
    /// The newest value of one metric for each run, for the runs table.
    async fn latest(&self, runs: &[Vec<Piece>], metric: MetricId) -> Result<Vec<Option<f64>>> {
        defaults::latest(self, runs, metric).await
    }
}
```

```rust
#[async_trait]
pub trait RunStore: Send + Sync {
    /// Creates or updates. Fails with `Conflict` if someone else changed the run since `expected`.
    async fn put(&self, run: &RunRecord, expected: Option<Version>) -> Result<Version>;
    async fn get(&self, run: RunId) -> Result<(RunRecord, Version)>;
    async fn list(&self, project: ProjectId, after: Option<RunId>, limit: u32) -> Result<Vec<RunRecord>>;
    /// Config values as columns, for filtering and sorting the runs table.
    async fn config_columns(&self, project: ProjectId, keys: &[String]) -> Result<Vec<Column>>;
    /// The ID of each metric name. Names not seen before get a new one.
    async fn metric_ids(&self, project: ProjectId, names: &[String]) -> Result<Vec<MetricId>>;
    async fn metric_names(&self, project: ProjectId) -> Result<Vec<(MetricId, String)>>;
    /// Restarts, new writers, checkpoints, traces, alerts and notes.
    async fn add_event(&self, run: RunId, event: &Event) -> Result<()>;
    async fn events(&self, run: RunId) -> Result<Vec<Event>>;
    async fn delete(&self, run: RunId) -> Result<()>;
}
```

```rust
#[async_trait]
pub trait TraceStore: Send + Sync {
    async fn append(&self, trace: TraceId, seq: u64, events: &[TraceEvent]) -> Result<()>;
    fn scan<'a>(&'a self, select: &'a TraceSelect) -> BoxStream<'a, Result<Vec<TraceEvent>>>;
    async fn delete(&self, trace: TraceId) -> Result<()>;

    /// Events at least `shortest_ns` long, so a zoomed-out view stays small.
    async fn timeline(&self, select: &TraceSelect, shortest_ns: u64) -> Result<Vec<TraceEvent>> {
        defaults::timeline(self, select, shortest_ns).await
    }
    /// Time spent in each call path, added up over the selected GPUs and steps.
    async fn flame_graph(&self, select: &TraceSelect) -> Result<Vec<Frame>> {
        defaults::flame_graph(self, select).await
    }
}
```

## Authoritative Draft 4.1 `trk-store` DAL Contract

The proposed contract passes `QueryScope` into every read so a caller can select a snapshot and a view. The following `rust,no_run` example is a design sketch.

```rust,no_run
/// Dual-clock, MVCC-aware batch supporting both Scalars and FixedCounts (MoE routing / histograms).
pub struct BatchV4 {
    pub project: ProjectId,
    pub run: RunId,
    pub attempt: GlobalAttemptId,
    pub writer: WriterId,
    pub seq: i64,
    pub digest: [u8; 32],                        // BLAKE3 payload digest for idempotency
    pub scalars: Option<ArrowRecordBatch>,       // metric:i32, step:i64?, time_ms:i64?, source_step:i64?, value:f64?, is_nan:bool
    pub fixed_counts: Option<FixedCountsBatch>,  // metric:i32, schema_id:u32, placement_id:u32, width:u32, step:i64, counts:u32|u64
}
pub struct Receipt { pub snapshot: i64, pub duplicate: bool, pub watermarks: Watermarks }
pub struct Watermarks { pub received_step: Option<i64>, pub durable_step: Option<i64>, pub visible_step: Option<i64>, pub remote_step: Option<i64> }

/// Globally addressed Piece supporting forks across runs and dual clocks (step + wall_time).
pub struct PieceV4 {
    pub run: RunId,
    pub attempt: GlobalAttemptId,
    pub step_range: Option<Range<i64>>,          // half-open; inclusive fork_step -> end = fork_step + 1
    pub time_range_ms: Option<Range<i64>>,
}
pub enum ViewMode { Lineage, Execution(GlobalAttemptId), AllAttempts }
pub enum PrecisionMode { Exact, F32Display }

/// Every MetricStore read takes QueryScope so MVCC snapshot isolation holds uniformly.
pub struct QueryScope {
    pub project: ProjectId,
    pub run: RunId,
    pub snapshot: i64,                           // pinned once per request (returns 410 SnapshotExpired if past retention)
    pub view: ViewMode,
    pub pieces: Vec<PieceV4>,                    // resolved from RunStore DAG + view
    pub metrics: Option<Vec<MetricId>>,
    pub writers: Option<Vec<WriterId>>,
    pub since_snapshot: Option<i64>,             // incremental delta cursor
    pub precision: PrecisionMode,
}

pub struct ColumnarScanRequest {
    pub scope: QueryScope,
    pub projection: Vec<ColumnId>,               // only requested columns fetched via byte-range GETs
    pub ordered: bool,
    pub memory_budget_bytes: usize,              // charged per row returned, so the same live and sealed; `TooLarge` past it
    pub deadline: Duration,
}

#[async_trait]
pub trait MetricStoreV4: Send + Sync {
    async fn append(&self, batch: BatchV4) -> Result<Receipt>;
    async fn seal(&self, run: RunId) -> Result<usize>;
    fn scan_arrow(&self, req: ColumnarScanRequest) -> BoxStream<'_, Result<ArrowRecordBatch>>;
    async fn bands(&self, scope: &QueryScope, max_buckets: u32) -> Result<ArrowRecordBatch>;
    async fn chart(&self, scope: &QueryScope, max_buckets: u32) -> Result<ArrowRecordBatch>;
    async fn heatmap(&self, scope: &QueryScope, group_metrics: &[MetricId], max_buckets: u32) -> Result<ArrowRecordBatch>;
    async fn summary(&self, scope: &QueryScope) -> Result<ArrowRecordBatch>;
    /// Winning hits after `seq` dedup, strictly ordered `(metric, step, writer)` across DAL & API.
    async fn find(&self, scope: &QueryScope, test: Test, limit: usize) -> Result<ArrowRecordBatch>;
    /// Exact 256-step u64 prefix block sum + boundary reads + placement remap to source logical order.
    async fn routing_sum(&self, scope: &QueryScope, metric: MetricId) -> Result<ArrowRecordBatch>;
    async fn delete_attempt(&self, attempt: GlobalAttemptId) -> Result<()>;
}

/// Complete catalog & operational DAL (no raw Postgres SQL ever leaks into `trk-server`).
#[async_trait]
pub trait RunStoreV4: Send + Sync {
    // Projects, Runs, Attempts, Writers & Dictionaries
    async fn ensure_project(&self, org: &str, slug: &str) -> Result<ProjectRecord>;
    async fn put_run(&self, run: &RunRecordV4, expected: Option<Version>) -> Result<Version>;
    /// Merges the fields in `patch` in the transaction that checks the version.
    async fn patch_run(&self, run: RunId, patch: &PatchRun, expected: Option<Version>) -> Result<(RunState, RunRecordV4)>;
    async fn get_run(&self, project: ProjectId, name: &str) -> Result<(RunRecordV4, Version)>;
    async fn query_runs_columns(&self, project: ProjectId, q: &RunsTableQuery) -> Result<ArrowRecordBatch>;
    async fn create_or_join_attempt(&self, run: RunId, spec: &AttemptSpec) -> Result<AttemptRecord>;
    async fn register_writer(&self, attempt: GlobalAttemptId, spec: &WriterSpec) -> Result<WriterRecord>;
    async fn heartbeat(&self, writer: WriterId, step_finalized: Option<i64>) -> Result<()>;
    async fn intern_metrics(&self, project: ProjectId, specs: &[MetricSpec]) -> Result<Vec<MetricDef>>;
    async fn register_schema(&self, run: RunId, spec: &SchemaOrPlacementSpec) -> Result<u32>;
    async fn add_event(&self, run: RunId, event: &Event) -> Result<()>;
    async fn events(&self, run: RunId) -> Result<Vec<Event>>;
    // Manifests, Leases, Fork & Blob Ref-Counting (for tri-modal consistency & GC)
    async fn acquire_or_renew_lease(&self, run: RunId, owner: &str, ttl: Duration) -> Result<i64>;
    async fn release_lease(&self, run: RunId, owner: &str, epoch: i64) -> Result<()>;
    async fn list_parts(&self, run: RunId, snapshot: i64) -> Result<Vec<SegmentPart>>;
    async fn commit_seal(&self, run: RunId, epoch: i64, seal: &SealCommit) -> Result<()>;
    async fn commit_compaction(&self, run: RunId, epoch: i64, swap: &CompactionSwap) -> Result<()>;
    async fn pin_fork_lineage(&self, parent: RunId, child: RunId, pinned_snapshot: i64) -> Result<()>;
    async fn soft_delete_run(&self, run: RunId, force_detach: bool) -> Result<()>;
}

/// Columnar tables & RL rollouts (`prime-rl` trajectories) with fast random row take.
#[async_trait]
pub trait TableStore: Send + Sync {
    async fn append_table(&self, run: RunId, table: TableId, batch: ArrowRecordBatch) -> Result<Version>;
    async fn take_rows(&self, table: TableId, row_indices: &[u64], projection: &[&str]) -> Result<ArrowRecordBatch>;
    fn scan_table(&self, table: TableId, filter: Option<TablePredicate>, projection: &[&str]) -> BoxStream<'_, Result<ArrowRecordBatch>>;
}
```

## Files (`BlobStore`)

Media, checkpoints metadata, saved files, and sealed segments all go through the Rust [`object_store`](https://docs.rs/object_store) crate (local disk, S3, S3 Express One Zone, GCS, Azure). **Local disk and S3 are one backend**, supporting coalesced HTTP byte-range reads (`get_ranges`) and conditional PUT fencing (`If-None-Match`).

## Semantic conformance rules (what every backend must agree on)

Every backend passes `trk store check`, which verifies all rules from [data-model.md](data-model.md):

| Question | Rule |
| --- | --- |
| When is data safe? | When `append` returns, according to the configured durability policy (`local_wal` fsync or `cloud_group_commit` durable batch). |
| Can I read it straight away? | Yes. Every read at `snapshot >= receipt.snapshot` includes all acknowledged writes, including across cluster replicas. |
| Duplicate or conflicting retry? | Idempotency key `(project, run, attempt, writer, seq)` + BLAKE3 digest. Identical bytes return original `snapshot` with `duplicate = true`; different bytes fail with `Conflict`. |
| Late correction vs. value filter? | Highest `seq` visible at `revision <= snapshot` wins for each `(attempt, writer, metric, step)`. **Deduplicate by `seq` BEFORE evaluating any value predicate, aggregate, or `LIMIT`.** |
| NaN encoding in Parquet / Arrow / SQL? | Nullable `value` (`NULL` when NaN) + explicit `is_nan: bool`. All numeric comparisons/aggregates guard with `NOT is_nan`. Reconstruct IEEE `NaN` on exact export. |
| Missing vs. NaN vs. Inf vs. `-0`? | Missing has no row; NaN has `is_nan = true`, is counted in `count` and `nan_count`, and excluded from `min`/`max`. `±Inf` are valid extrema. `-0.0 == +0.0`. |
| Lossless `f32` storage? | Permitted per column chunk only when every non-NaN value round-trips bit-identically through `f32`. |
| Bucket width & median? | Narrowest power of two covering the span within `max_buckets`, zero-aligned. Band `median` is the **lower middle** (`(n - 1) / 2`) of non-NaN per-writer `last` values in that bucket. |
| Cut buckets (rewinds / forks)? | Include only positions inside the requested `pieces`. Bypass precomputed tiles only for affected writers/boundary buckets. |
| `latest` tie-breaking & `find` ordering? | Highest step wins; lowest `writer_id` breaks ties. `find` returns the first `limit` winning hits (after `seq` dedup) strictly ordered `(metric, step, writer)` across both DAL and `/v1` API. |
| Deleting a parent run with forks? | Rejected (`Conflict`) or soft-deleted while retaining parent segments referenced by child forks. Deleting an attempt is idempotent. |

**Errors** are normalized across all backends: `Unavailable` (retry with backoff), `NotFound`, `Conflict`, `Invalid`, `TooLarge`, `Busy` (`429`), `Unsupported`, and `Corrupt`. Raw driver/SQL errors never leak to callers.

## Configuration and backend matrix

```toml
[store]
mode    = "local"                       # "file" (in-mem+flat files) | "local" (Docker PG default) | "cluster" (sharded PG+S3) | "sqlite" (opt-in)
runs    = "postgres://trk:trk@localhost:5432/trk"  # or file:///data/catalog | sqlite:///data/trk.db
metrics = "file:///data/metrics"        # or s3://bucket/metrics (format: parquet | vortex)
traces  = "file:///data/traces"         # or s3://..., clickhouse://...
tables  = "file:///data/tables"         # or s3://... (format: parquet | lance)
blobs   = "file:///data/blobs"          # or s3://bucket/blobs
wal     = "local:///nvme/wal"           # or s3express://... / postgres-batch://...
```

```sh
trk store check <address>               # run full semantic + NaN + correction conformance suite
trk store copy --from <a> --to <b>      # stream exact history between any two backends and verify parity
```

| Storage / Engine | `RunStore` | `MetricStore` | `TraceStore` | `TableStore` |
| --- | --- | --- | --- | --- |
| **In-Memory + Atomic Flat-File Manifest** | **v1 (Mode 1, zero-DB)** | **v1 (live ring + WAL/Parquet)** | | |
| **PostgreSQL 17+ (Docker local & cluster)** | **v1 (Default local & cluster)** | *(batched binary WAL option only)* | | |
| **SQLite WAL** | Opt-in embedded DAL backend | Conformance oracle only | | |
| **Binary WAL + Metric-Clustered Parquet (`BSS+Delta+Zstd`) + Dyadic Pyramids** | | **v1 (authoritative)** | **v1 (Parquet)** | **v1 (Parquet)** |
| **Vortex Compact (ALP + Zstd)** | | Optional (post-1.0) | Optional | Optional |
| **Lance v2** | | *(unsuitable)* | | **Optional (RL rollouts / multimodal)** |
| **ClickHouse (SharedMergeTree)** | | Optional Tier 2 *(sealed blocks only)* | **Optional Tier 2** | |
| **CockroachDB** | Possible later | | | |

**VictoriaMetrics and Prometheus are external hardware sources, not `trk` stores.**

## Trade-offs accepted by this boundary

- **No cross-store distributed transactions:** Run creation commits in `RunStore` first, then segments publish via manifest commit. Startup/rebalance repair cleans half-finished writes, and segment GC uses grace windows + fork reference counts.
- **Sandboxed SQL:** `trk query` enforces memory, CPU, byte-read, and runtime budgets and disables arbitrary filesystem/network access when running server-side SQL (whether on DuckDB workers or DataFusion).
- **Zero-cost abstraction on hot paths:** Vectorized Rust kernels inside `trk-store` operate directly on Arrow buffers and cached byte ranges without per-row trait dispatch.
