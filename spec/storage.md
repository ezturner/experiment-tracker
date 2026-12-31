# Storage

Two stores sit behind one data access layer, the `trk-store` crate. The rest of the code never sees SQL, file paths or which backend is in use.

```text
        server · CLI · importers
                  │
             trk-store
         ┌────────┴─────────┐
     RunStore           MetricStore
   small, related      huge, append-only
         │                  │
  SQLite · Postgres    chart files + Parquet
                       on disk · on S3
```

| Store | Holds | On one machine | For a team |
| --- | --- | --- | --- |
| `RunStore` | Runs, configs, summaries, users, keys, saved views | SQLite | Postgres |
| `MetricStore` | Every metric value, and the precomputed charts | Files on disk | Files on disk or S3 |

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
    fn delete_run(&self, run: RunId) -> Result<()>;
}
```

`RunStore` is the same idea for runs: `create_run`, `update_summary`, `find_runs(filter, sort, page)` and so on.

## Rules that keep it fast

1. **Ask for charts, not rows.** A layer that hands back rows forces every backend to work the slow way. The same Postgres took 1,184 ms for a dashboard from rows and 13 ms from precomputed chunks.
2. **No transaction covers both stores.** A run is created in `RunStore` first. Metric files carry their run ID, so a startup check can find and repair anything left half-done by a crash. Deleting marks the run first and removes files afterwards.
3. **Summaries are batched.** The latest value of each metric is copied to `RunStore` every few seconds, not on every step, so busy runs can't flood the SQL database.
4. **Every backend passes the same tests,** for correctness and for [speed](architecture.md#speed-targets). One that misses isn't shipped.
5. **Backends are added when someone needs one.** Version 1 has two for runs and one for metrics.

## How the metric store works

- **Incoming data** goes to an append-only log first, then the server confirms receipt.
- **The newest steps** also stay in memory as precomputed charts. That is about 50 MB for 64,000 series.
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

## Why Postgres for runs

- Postgres was faster than CockroachDB at charts and at filtering the runs table. CockroachDB committed more small updates per second (about 700 against 470), but both are far above what run heartbeats need. This was one node; CockroachDB is built for many.
- CockroachDB isn't open source. Self-hosting needs its [Enterprise license](https://www.cockroachlabs.com/cockroachdb-enterprise-license), a poor default for an MIT project.
- It uses the Postgres connection protocol, so it could become a third `RunStore` backend. It would need its own testing: it rejected the bulk copy that Postgres accepted.

## Not tested yet

- S3, and how much a local cache hides its delay.
- Merging old files while a run is live. The [long run test](../benchmarks/scale/README.md#a-very-long-run) wrote merged files directly.
- All 1,000 metrics of the long run at once. That test charted 50.
- The same live test with data arriving through the client adapter.
- SQLite with many runs updating at once.
