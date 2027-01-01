# Storage, databases, and query engines

> The [storage modes](architecture.md#storage-and-ownership) are implemented with Parquet. Alternative formats and engines below describe experiments and proposals.

All persistence sits behind the `trk-store` crate ([data access layer](data-access.md)). No SQL dialect, object path, or engine type leaks into the HTTP server, CLI, or UI. For measurements, see the [architecture deep dive](../benchmarks/storage/README.md) and [scale benchmark](../benchmarks/scale/README.md).

```text
                        server · CLI · importers · SQL/MCP
                                        │
                                    trk-store
       ┌─────────────────┬──────────────┴───────┬─────────────────┬────────────────┐
   RunStore         MetricStore             TraceStore        TableStore       BlobStore
 small, ACID       huge, append-only       bursts of spans   RL rollouts /    media &
 (DuckLake cat.)   (WAL + Parquet + pyr.)  (13.5M/step)      rollout data     artifacts
       │                 │                      │                 │                │
 SQLite WAL        Binary Group-Commit    Parquet / Vortex  Parquet / Lance   local disk
 PostgreSQL 17+    WAL + Metric-Clustered  (DuckDB default;  (Lance for fast   or S3/GCS
 (+ in-mem Arrow   Parquet (BSS+Delta)     ClickHouse opt.)  random replay)    (object_store)
  summary cache)   + Dyadic Pyramids
                   (Vortex Compact opt.)
```

## Authoritative history vs. rebuildable caches

`trk` draws a hard line between **authoritative data** and **disposable acceleration caches**:

| Layer | Authoritative? | Format & storage | Rebuildable? |
| --- | :---: | --- | :---: |
| **Catalog & manifests** | **Yes** | **PostgreSQL 17+** (default local via Docker & team cluster; project-shardable), or **atomic flat-file manifest** (Mode 1 zero-daemon), or opt-in **SQLite WAL**: runs, DAG lineage, configs, events, metric dictionary, segment manifests, idempotency receipts | No (backed up with DB/files) |
| **Active unsealed tail** | **Yes** | Binary **group-commit WAL** (local NVMe WAL or 20–50 ms batched S3 Express / PG binary batch) | Retired once sealed to Parquet |
| **Sealed scalar & routing history** | **Yes** | Immutable **metric-clustered Parquet** (`BYTE_STREAM_SPLIT + DELTA_BINARY_PACKED + Zstd(1)` + Page Index) on local disk or S3/GCS | Source of truth (also directly readable by DuckDB, Polars, pandas, Spark) |
| **Dyadic pyramid & band tiles** | No | Precomputed zoom levels `w ∈ {16, 64, 256, 1024, 4096, 16384}` (per-writer tiles + cross-writer Band tiles) in Arrow IPC / compact binary | **Yes** — rebuilt from Parquet + WAL |
| **256-step MoE routing sum blocks** | No | Aligned `u64` prefix/block sums per `(layer, placement_id)` (`+0.78%` space) | **Yes** — rebuilt from exact `FixedCounts` Parquet |
| **In-memory live ring & summary cache** | No | Live tail Arrow/ring buffer + project-level typed columnar summary cache (127k runs) + NVMe segment/footer cache | **Yes** — rehydrated on startup from WAL/DB/S3 |
| **Optional analytical mirror (ClickHouse / native DuckDB)** | No | Sealed, already-deduplicated blocks only | **Yes** — fed from sealed Parquet |

## How the metric store works

### 1. Ingest: binary group-commit WAL + live ring buffer
- **Binary columnar ingest:** `trk-client` transmits compact binary columnar frames or Arrow IPC (`8.0 KB` per 1,000 metrics vs `46.5 KB` JSON). JSON stays supported for `curl` and `trk-compat`.
- **Group-commit WAL (two durability modes):**
  - `local_wal`: The run's affinity node batches concurrent rank writes for up to `8 ms` (or 64 batches / 4 MiB), appends length-prefixed binary frames, and performs **one `fdatasync`** (`64×` fewer fsyncs; `1.54 ms p50 / 2.59 ms p95` write ack at `37.4 M/s` across 64 concurrent writers in a [prototype](../benchmarks/storage/README.md#52-bench-4-results-binary-group-commit-wal--live-ring-buffer--singleflight) of this step alone, which did not test recovery).
  - `cloud_group_commit`: For zero-data-loss pod failure on ephemeral cloud nodes, the affinity owner coalesces batches for `20–50 ms` into **one** compressed binary WAL commit to **S3 Express One Zone** (single-digit ms PUT with `If-None-Match` fencing) or **one** PostgreSQL binary batch row + manifest commit — eliminating the early scalar prototype's per-batch `trk_heads` lock (`111–206 ms p95`) and JSON TOAST bloat.
- **In-memory live ring buffer:** Immediately after WAL commit, the affinity node updates its in-memory ring buffer and incremental dyadic rollups atomically. Concurrent dashboard readers hit the ring buffer with **singleflight miss coalescing**, serving 8 concurrent 50-chart readers in **0.57 ms p50 / 0.98 ms p95** while 64 writers ran, inside the same prototype and without HTTP.

### 2. Sealing, compaction, and metric-clustered byte-range Parquet
- **Byte and time triggers (never fixed step counts, single-run files in v1):** Seal active WAL tails when a run reaches **64–128 MiB** or **5–15 minutes** (or on run finish / explicit `POST /seal`), keeping each Parquet file strictly single-run in v1 so `DELETE /runs/{run}` purges cleanly without cross-run rewrites (L2 compacts finished runs to 1–4 files).
- **Metric-first clustering + optimal Parquet encoding:**
  - Cluster rows by **`(metric, writer, step)`** (8-column authoritative schema: `metric:i32, writer:i32, step:i64?, time_ms:i64?, seq:i64, revision:i64, value:f64?, is_nan:bool`, with `attempt_id` in segment manifest) with 64k–128k rows per row group so each row group spans a narrow contiguous set of metrics.
  - Encode floats with **`BYTE_STREAM_SPLIT`**, integers (`metric, writer, step, time_ms, seq, revision`) with **`DELTA_BINARY_PACKED`**, `value` as nullable `f32` when bit-exact (else `f64`) plus `is_nan: bool`, compressed with **`Zstd(1)`**, with **Page Indexes** enabled.
  - Empirically, this encoding beats `PLAIN + Zstd(1)` on every axis simultaneously: **18.5% smaller** (`5.31` vs `6.51 B/val` across 7 columns; `4.75 B/val` native `f32`), **1.6× faster to write** (`25.8` vs `16.1 M/s`), and **2.6× faster to full-scan** (`160` vs `410 ms`).
- **Cached footers + coalesced HTTP byte-range reads (`get_ranges`):** Never download whole Parquet files for selective metric queries. Cache tiny Parquet footers in RAM/NVMe, prune row groups by `metric` and `step` stats, and issue coalesced range reads. On 500 metrics × 64 writers (32M rows), a 1-metric zoom dropped from **98.8 MB / 64 full GETs / 43.4 ms** to **0.40 MB / 3 range GETs / 0.85 ms** (**247× less I/O, 51× faster**). At Marin's 4,000 metrics, 50-metric dashboards cut S3 bandwidth by **~80×**.
- **Asynchronous compaction & GC:** Background compaction (fenced by optimistic PG manifest `epoch` + snapshot watermarks; [data-management.md](data-management.md)) merges L0 segments into 64–256 MiB L1/L2 metric-clustered segments, refreshes pyramids, and marks replaced segments `retired_at = now()` for grace-window GC.

### 3. Dyadic multi-resolution pyramid + precomputed band tiles
Single-level `BASE=16` tiles fail at Marin's 393,216-step length (`233.9 ms p50 / 375.4 ms p95` rebuild for 50 charts across 64 writers). Instead, sealed segments emit a **dyadic pyramid** (L0 emits `w = 16, 64` per-writer tiles; L1/L2 emit full `w = 16, 64, 256, 1024, 4096, 16384` pyramids):
- **Per-writer pyramid cells** store `(min, max, last, last_step: i64, last_seq: i64, count, nan_count)` per writer (`f32` when lossless). Storing `(last_step, last_seq)` allows exact merging of buckets split across L0 segments or `out_of_order` batches (`10.4 ms` for custom writer-subset bands — **22.5× faster** than `BASE=16`).
- **Precomputed Band pyramid** (`min, max, lower_median_of_last, count, nan_count, max_step, max_writer` across all writers): Built **only for complete, non-overlapping buckets** (never merging cross-writer medians across overlapping L0 segments!). Costs **`+0.006 B/val`** uncompressed and serves a 1.26-billion-value whole-run 50-chart dashboard in **0.081 ms p50 / 0.139 ms p95** (**2,887× faster** than `BASE=16` rebuild).
- **Restarts, rewinds, and corrections:** Each attempt owns its own segments; each pyramid records `(min_rev, max_rev)`. A bucket cut by a restart, fork boundary, older snapshot (`query.snapshot < seg.max_rev`), or late correction bypasses the precomputed tile *only* for the affected `(writer, bucket)` and merges exact values from Parquet/WAL (merging writers across forks by `logical_slot`).
- **MoE routing & histograms:** `FixedCounts` vectors store packed `u32`/`u64` arrays plus aligned **256-step `u64` sum blocks** per `(metric_id, placement_id)`, delivering exact range sums over 48 layers × 384 experts in **1.17 ms** (`40×` faster than full scan, `+0.78%` space).

## Format comparison & next-gen roadmap (Parquet vs. Vortex vs. Lance)

Measured on 32M realistic full-entropy ML rows (50% noisy `f32`, 20% true `f64`, 20% decimal hardware, 10% NaN/spikes, all 7 columns; [bench1_formats.json](../benchmarks/storage/results/bench1_formats.json)):

| Format | Size (B/val, 7 cols) | Hardware Decimal (B/val) | Write (M/s) | 1-Metric Zoom (DDB) | 100 Random Rows | Full 32M Scan | Role in `trk` |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| **Parquet `PLAIN + Zstd(1)`** | 6.513 | 4.400 | 16.14 | 17.00 ms | — | 410.2 ms | Superseded |
| **Parquet `BSS + Delta + Zstd(1)`** | **5.306** *(4.75 f32)* | 3.613 | **25.84** | 21.88 ms *(10.3 DF)* | 48.92 ms | **159.8 ms** | **v1 authoritative default** (universal lakehouse interop) |
| **Vortex 0.99 Compact (ALP + Zstd)** | **4.076** | **2.016** *(1.13 val-only)* | **41.89** | **10.51 ms** | 20.35 ms *(7.1 default)* | 256.4 ms | **Optional high-density segment format** (versioned in manifest; promote once 1.0 stabilizes) |
| **Lance v2 (`15.0`)** | 13.289 | 7.620 | 52.32 | 117.64 ms | **2.15 ms** | 239.1 ms | **Optional `TableStore`** specifically for RL rollouts, multimodal tables, and random trajectory replay (`22.8×` faster random lookups) |

Because the manifest records `format: "parquet" | "vortex" | "lance"` per segment, `trk` ships universal Parquet in v1 and can adopt Vortex Compact or Lance per workload without migrating historical data.

## Databases & query engines: honest allocation by workload

No single database wins every workload. `trk` allocates each job to the fastest engine proven under concurrency ([bench3_engines_concurrency.json](../benchmarks/storage/results/bench3_engines_concurrency.json)):

| Workload | Chosen Engine | Measured Performance | Why |
| --- | --- | --- | --- |
| **Runs, configs, DAG lineage, manifests, auth** | **PostgreSQL 17+** *(default local Docker & team cluster)*; **Flat-file manifest** *(Mode 1 zero-DB)*; **SQLite WAL** *(opt-in embedded)* | `16 ms` PG covering index / `5.36 ms` SQLite on 127k runs | Using Postgres by default locally (via Docker) eliminates local-vs-prod dialect drift while keeping zero-DB flat-file mode and opt-in SQLite behind the same `RunStore` DAL. Never stores raw per-step JSON metrics. |
| **127,114-run project runs table (filter & sort)** | **In-memory columnar summary cache** (backed by SQLite/PG) | **0.17 ms p50 / 0.20 ms p95 (`5,764 QPS`)** | `32×` faster than indexed SQLite and `3,000×` faster than Postgres JSON (`514 ms`), with zero extra database service. |
| **Interactive charts, bands, summaries, heatmaps, MoE routing** | **Dedicated vectorized Rust kernels** | `0.08 ms` bands (1.26B vals); `0.85 ms` byte-range zoom; `1.17 ms` routing | Keeps the UI hot path completely off SQL planning overhead. |
| **Local/CLI SQL & 13.5M-event GPU profiler traces** | **DuckDB 2.0** (over Parquet/Vortex or ephemeral local cache) | Dedup `c=8`: **22.5 ms (`294 QPS`)**; 13.5M flame graph `c=8`: **54.6 ms native / 120.7 ms Parquet** | Beat DataFusion by **8.6×–10× QPS** on concurrent correction-safe dedup (`294–339` vs `34 QPS`) and **2×–4×** on 13.5M trace flame graphs (`55–121 ms` vs `164 ms p50 / 356 ms p95`). Run untrusted server SQL in a sandboxed read-only worker (`enable_external_access=false`, memory/CPU/time caps). |
| **Multi-tenant embedded Rust SQL over live WAL + Parquet** | **Apache DataFusion 56** (persistent `SessionContext` + real `TableProvider` + `ParquetAccessPlan`) | Pruned 1-metric zoom: **3.94 ms (`c=1`) / 21.3 ms (`c=8`)** | Pure Rust (no C++ FFI), clean row-level tenant isolation, and transparent live-WAL + sealed-Parquet union. Avoid for unpruned window dedup or high-concurrency raw traces without caching. |
| **Large shared team analytical & trace scale (100+ concurrent SQL users)** | **ClickHouse (SharedMergeTree)** *(optional Tier 2)* | `24.1 ms` 13.5M flame graph (`chDB`), `18.1 ms` 3,200 series maxima | Unnecessary in v1 (DuckDB matched chDB MergeTree at `23.8` vs `24.1 ms`). When enabled, feed **only terminal L2 archives** (or enforce `(attempt, step)` `Piece` predicates + `argMax(value, seq)` dedup) so late corrections/rewinds can never resurrect stale spikes. |
| **Existing cluster hardware metrics** | **VictoriaMetrics / Prometheus** *(external read source only)* | — | Timestamp-only stores cannot express steps, rewinds, forks, or events; query them as external sources aligned to run wall-time. |
| **CockroachDB** | *Not default* | Slower single-node filters/charts; Enterprise license for self-hosting | Postgres-wire compatibility leaves room for a community backend later. |

## Still to verify on cloud infrastructure

- Cold S3 and S3 Express One Zone `get_ranges` tail latency across real VPC/WAN links.
- Sustained multi-hour compaction under 704-rank ingestion (measuring RSS ceiling and tail read stalls).
- Live multi-pod failover and affinity rebalance under active native and external writers.
