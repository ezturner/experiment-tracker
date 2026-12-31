# Data access layer

`trk-store` is the only code that knows which storage is in use. Everything else asks it questions, so changing storage is a setting, not a rewrite.

```text
        server · CLI · importers · SQL queries
                        │
                    trk-store
        shared code: restarts, filtering, defaults
   ┌───────────┬────────┴──────┬───────────────┐
RunStore   MetricStore     TraceStore      BlobStore
SQLite     files on disk   Parquet         disk
Postgres   files on S3     ClickHouse      S3
```

[Storage](storage.md) covers what sits behind each one and why.

## How it stays independent

1. **Methods answer questions, not queries.** Callers ask for a chart or a flame graph. No SQL, file path or database type crosses this line.
2. **A new metric or trace backend needs only three methods:** write, read back and delete. The rest have working defaults built on those. A backend replaces a default only to go faster.
3. **Replacing a default can't change the answer.** The tests compare every replacement with the default.
4. **Restarts are worked out once, in shared code.** A backend receives a list of pieces, such as "attempt 3, steps 90,001 to 150,000", and never needs to know what a restart or fork is.
5. **Runs are filtered and sorted in shared code,** over columns that the stores hand back. SQLite and Postgres then can't disagree about sorting or missing values.

## Metrics

All the Rust on this page is compiled by the [interface check](../tools/store-interface/README.md). IDs and simple result types are left out.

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

## Runs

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

- **A run's history is its events.** Shared code reads the restarts and forks from them to build the list of pieces for `MetricStore`.
- **Metric names live here once per project.** The other stores use short IDs.
- **Projects, users, keys and saved views** follow the same `put`, `get`, `list`, `delete` pattern.

## Traces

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

Comparing two flame graphs is shared code, because it only needs two answers.

## Files

`BlobStore` holds media, artifacts and saved files. We don't need our own interface: the Rust [`object_store`](https://docs.rs/object_store) library already covers local disk, S3, Google Cloud and Azure. Our metric files and Parquet traces are written through it too, so **disk and S3 are one backend, not two**.

## What every backend must agree on

Databases differ on small things that would show up as wrong charts. These rules settle them.

| Question | Rule |
| --- | --- |
| When is data safe? | When `append` returns. It must survive a crash |
| Can I read it straight away? | Yes. Every read includes everything already confirmed |
| What if a batch is sent twice, or late? | One value per attempt, writer, metric and position. The highest `seq` wins, whatever order batches arrive in |
| How exact are values? | The same 64-bit number comes back. Storing it smaller is fine only when nothing is lost. Every NaN counts as the same, and so do -0 and 0 |
| What about NaN? | Counted, never dropped, and left out of the minimum and maximum. Infinity counts as a value |
| Where do buckets start? | Widths are powers of two and buckets start at multiples of the width. The store uses the narrowest width that fits `max_buckets` |
| What about a bucket cut by a restart? | It includes only positions inside the pieces |
| Which value is the median? | Take each writer's last value in the bucket. With an even number, use the lower of the middle two |
| Which value is the latest? | The one at the highest position. If several writers have one there, the lowest writer ID |
| Which hits does `find` return when there are too many? | The first ones, in the same order as `scan` |
| What does `delete` remove? | That attempt only, and it can be repeated safely |

NaN shows why this matters. In [our check](../tools/store-interface/README.md), SQLite stored it as NULL. Postgres [treats it as larger than every number](https://www.postgresql.org/docs/current/datatype-numeric.html#DATATYPE-FLOAT), so its `max` returns NaN.

**Errors** are the same everywhere: `Unavailable` (try again), `NotFound`, `Conflict`, `Unsupported` and `Corrupt`. Database errors never reach callers.

## Choosing a backend

```toml
[store]
runs    = "sqlite:///data/trk.db"     # or postgres://...
metrics = "file:///data/metrics"      # or s3://bucket/metrics
traces  = "file:///data/traces"       # or s3://..., clickhouse://...
blobs   = "file:///data/blobs"        # or s3://bucket/blobs
```

Each store is chosen separately when the server starts. The Helm chart sets the same four values.

```sh
trk store check <address>             # run the shared tests against any backend
trk store copy --from <a> --to <b>    # move data, then compare the two
```

`copy` reads with `scan` and writes with `append`, so it works between any two backends. Traces and runs copy the same way. It copies finished runs only, because a late batch could otherwise land in the old store.

## Adding a backend

1. Write the required methods and pass `trk store check`.
2. Run `trk bench` and replace the defaults that miss the [speed targets](architecture.md#speed-targets).
3. Add it to CI. It is **supported** once it passes both. Until then it is labelled experimental and the server says so at startup.

| Storage | Runs | Metrics | Traces |
| --- | --- | --- | --- |
| SQLite | **v1** | Tests only | |
| Postgres | **v1** | | |
| Our files, on disk or S3 | | **v1** | |
| Parquet, on disk or S3 | | Export format | **v1** |
| ClickHouse | | Possible | Optional |
| CockroachDB | Possible | | |
| RocksDB | | Possible | |

**VictoriaMetrics and Prometheus are sources, not stores.** We read hardware readings from them and line them up with runs. They can't meet the rules above, because they hold only numbers against timestamps.

## What this costs

- **No transaction covers two stores.** A run is created first, then its metrics. Every batch carries its attempt, so a startup check can repair what a crash leaves half-done. Deleting marks the run first and removes data afterwards.
- **Users' SQL goes through us.** `trk query` reads through `scan`, so it works on any backend, but it can't use one database's special features.
- **More testing.** CI runs the shared tests on every supported backend.
- **The layer itself is cheap.** The dashboard benchmarks for files, RocksDB, Postgres, CockroachDB and ClickHouse all went through one shared Rust interface, much like this one. The times in [Storage](storage.md) already include it.
