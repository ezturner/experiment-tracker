# Storage

Two main stores sit behind one data access layer, the `trk-store` crate, plus a small third one for profiler traces. The rest of the code never sees SQL, file paths or which backend is in use.

```text
                    server · CLI · importers
                               │
                           trk-store
        ┌──────────────────────┼──────────────────────┐
     RunStore              MetricStore            TraceStore
  small, related        huge, append-only      bursts of events
        │                      │                      │
 SQLite · Postgres     chart files + Parquet  Parquet · ClickHouse
                         on disk · on S3        on disk · on S3
```

| Store | Holds | On one machine | For a team |
| --- | --- | --- | --- |
| `RunStore` | Runs, configs, users, keys, saved views, and run events such as restarts, checkpoints and alerts | SQLite | Postgres |
| `MetricStore` | Every metric value, histograms, hardware readings, the precomputed charts, and the latest value of each metric per run | Files on disk | Files on disk or S3 |
| `TraceStore` | Profiler events: name, start, length, call path, GPU | Parquet on disk | Parquet on disk or S3, or ClickHouse |

Media and artifacts are ordinary deduplicated files on disk or in S3.

## The interface

A sketch, to show the level it works at:

```rust
trait MetricStore {
    /// Returns once the batch is safe on disk.
    fn append(&self, writer: WriterId, batch: &Batch) -> Result<()>;
    /// Minimum, maximum, last and NaN count per bucket. Includes the newest steps.
    fn chart(&self, series: &[SeriesId], steps: Range<u64>, buckets: u32) -> Result<Chart>;
    /// Spikes, NaNs and threshold crossings.
    fn find(&self, run: RunId, test: &Test) -> Result<Vec<Hit>>;
    /// Exact values, for export and close zoom.
    fn values(&self, series: SeriesId, steps: Range<u64>) -> Result<Values>;
    /// Latest value of these metrics for every run, to filter and sort the runs table.
    fn latest(&self, metrics: &[MetricId]) -> Result<Columns>;
    fn delete_run(&self, run: RunId) -> Result<()>;
}
```

`RunStore` is the same idea for runs: `create_run`, `add_event`, `find_runs(filter, sort, page)` and so on. `TraceStore` answers `timeline`, `flame_graph` and `compare`.

## Rules that keep it fast

1. **Ask for charts, not rows.** A layer that hands back rows forces every backend to work the slow way. The same Postgres took 1,184 ms for a dashboard from rows and 13 ms from precomputed chunks.
2. **No transaction covers both stores.** A run is created in `RunStore` first. Metric files carry their run ID, so a startup check can find and repair anything left half-done by a crash. Deleting marks the run first and removes files afterwards.
3. **Summaries stay out of SQL.** Marin's main project has 127,114 runs, and its largest runs carry 3,000 to 4,000 summary values. Filtering and sorting those took 514 ms as JSON in Postgres, 16 ms as one row per value (3.1 GB), and 2 ms as one file column per metric (0.3 GB).
4. **Every backend passes the same tests,** for correctness and for [speed](architecture.md#speed-targets). One that misses isn't shipped.
5. **Backends are added when someone needs one.** Version 1 has two for runs, one for metrics and one for traces.

## How the metric store works

- **Incoming data** goes to an append-only log first, then the server confirms receipt.
- **The newest steps** also stay in memory as precomputed charts. That is about 50 MB for 64,000 series. With 2.8 million live series (4,000 metrics from each of 704 GPUs) the test used 2.7 GB and still answered 50 charts in 0.5 ms.
- **Histograms** are stored as bucket counts and added together when zoomed out, then drawn as a heatmap. In Marin's largest run they hold over ten times as many numbers as the ordinary metrics.
- **Hardware readings** are keyed by time, not step, and linked to steps when shown.
- **Every 1,000 steps** a background job writes two sets of files, both sorted by metric:
  - **Chart files** hold minimum, maximum, last and NaN counts at several zoom levels. This is a small format of our own.
  - **Parquet** holds every value, one per row, so DuckDB, pandas and agents can read it directly. Chart files can be rebuilt from it.
- **Older files are merged** into large segments, so a run of 393,000 steps opens from a few files, not hundreds.
- **Bands across ranks are precomputed:** minimum, median and maximum for every metric. Working them out on demand for 704 GPUs took 120–180 ms per dashboard when zoomed in, against 0.2 ms from memory.
- **With S3,** the log stays on a local volume and recent files are cached on local disk.

## Restarts and forks

Precomputed charts make restarts tricky. If training rewinds from step 352,561 to 352,321, the bucket covering that range already includes 240 steps that no longer count.

- **Each attempt has its own files** and owns every bucket from its resume step onward.
- **Its first bucket at each zoom level is rebuilt** from the earlier steps that still count plus its own. Forks work the same way, so they share their parent's files instead of copying them.

With 12 restarts, simply merging the attempts got 282 of 24,192 buckets wrong. This rule got them all right.

## Why files are the metric store

They were the fastest store tested ([full results](../benchmarks/scale/README.md)). Time to answer a dashboard of 50 charts with 64 lines each, on finished data:

| Store | One row per value | Precomputed chunks |
| --- | ---: | ---: |
| Plain files | | 1 ms |
| RocksDB | | 2 ms |
| Postgres | 1,184 ms | 13 ms |
| CockroachDB | 1,568 ms, on a tenth of the data | 37 ms |
| ClickHouse | 140 ms | not tested |

While a run of 64 ranks × 1,000 metrics was being written:

| | Plain files | RocksDB |
| --- | ---: | ---: |
| 50 charts, at 10 steps a second | 0.5–0.6 ms | 1.2–1.3 ms |
| The same, slowest 1% | 0.6–3.3 ms | 1.7–4.4 ms |
| 50 charts, writing flat out | 0.7 ms | 4.0–4.1 ms |
| Fastest write speed, values per second | 31–56 million | 2.6–3.6 million |

- **There is little left to gain.** Reading precomputed charts from files is close to copying memory, so a faster store wouldn't be noticeable. Drawing them takes longer.
- **RocksDB** could be made faster by storing bigger blocks, but that means building the same log and chunks inside it.
- **ClickHouse** is the likeliest second backend, for a team that wants SQL over all its metrics or outgrows one server.

## VictoriaMetrics and ClickHouse

A week of hardware readings, 197 million samples from 176 machines:

| | Our files | VictoriaMetrics | ClickHouse | ClickHouse with rollups |
| --- | ---: | ---: | ---: | ---: |
| 50 charts | 5–14 ms | 617 ms | 538 ms | 56 ms |
| Find the machine with a one-sample spike | 14–35 ms | 95 ms | 4 ms | not tested |
| Bytes per sample | 2.3 | 0.8 | 1.8 | 1.9 |

One profiled step from 704 GPUs, 13.5 million events:

| | Parquet, read with DuckDB | ClickHouse |
| --- | ---: | ---: |
| Flame graph across all GPUs | 70–77 ms | 32 ms |
| What is different on the slow GPU | 60–80 ms | 30–31 ms |
| Timeline of one GPU | 11–13 ms | 3 ms |
| Size | 146 MB | 84 MB |

- **VictoriaMetrics doesn't fit as a store.** It keeps [numbers against timestamps](https://docs.victoriametrics.com/keyconcepts/), so it can't hold events, and training charts need steps, rewinds and forks. Precomputing older data ([downsampling](https://docs.victoriametrics.com/victoriametrics/enterprise/)) is only in its paid version. Labs often run it or Prometheus already, so we should read hardware data from there and line it up with runs.
- **Its compression is worth copying.** It stored these readings in about a third of our space.
- **ClickHouse is the best engine for trace events,** at two to four times the speed of Parquet. Parquet is still fast enough to be the default, because it needs no service. ClickHouse is an optional `TraceStore` for teams that already run it.
- **Marin reached a similar design.** Its event store, [Finelog](https://github.com/marin-community/marin/blob/main/lib/finelog/ARCHITECTURE.md), is Rust with Parquet files on object storage, SQLite as a local journal, and DataFusion for SQL. DataFusion is a Rust library, so it's the first engine to compare with DuckDB for our `TraceStore`.
- **Run events need neither.** A run has hundreds or thousands of them, which any SQL database handles.

## Why Postgres for runs

- Postgres was faster than CockroachDB at charts and at filtering the runs table. CockroachDB committed more small updates per second (about 700 against 470), but both are far above what run heartbeats need. This was one node; CockroachDB is built for many.
- CockroachDB isn't open source. Self-hosting needs its [Enterprise license](https://www.cockroachlabs.com/cockroachdb-enterprise-license), a poor default for an MIT project.
- It uses the Postgres connection protocol, so it could become a third `RunStore` backend. It would need its own testing: it rejected the bulk copy that Postgres accepted.

## Not tested yet

- S3, and how much a local cache hides its delay.
- Merging old files while a run is live. The [long run test](../benchmarks/scale/README.md#a-very-long-run) wrote merged files directly.
- The same live test with data arriving through the client adapter.
- SQLite with many runs updating at once.
- Traces from a large model or from JAX. The recorded one was a 12-layer PyTorch model on one GPU.
