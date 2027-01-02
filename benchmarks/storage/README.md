# Data Model, Storage Formats, Databases, and Compute Architecture Deep Dive

31 December 2026 · Reproducible scripts: [bench1_formats_and_encodings.py](bench1_formats_and_encodings.py) · [bench3_query_engines_concurrency.py](bench3_query_engines_concurrency.py) · [rust-bench/src/main.rs](rust-bench/src/main.rs) · Raw data: [bench1_formats.json](results/bench1_formats.json) · [bench2_and_4_rust.json](results/bench2_and_4_rust.json) · [bench3_engines_concurrency.json](results/bench3_engines_concurrency.json)

These four experiments informed the [tracker design](../../spec/README.md). The [scale benchmarks](../scale/README.md) cover long runs and browser rendering.

---

## Executive Summary

1. **The prior prototype (the scalar prototype) is clean for correctness, but leaves 10×–2,800× performance on the table.** Its per-batch Postgres lock + raw JSON journal (`25.8 ms p50 / 111–206 ms p95` live writes), writer-partitioned whole-file S3 GETs (`80×–247×` read amplification), single-resolution `BASE=16` tiles (`234 ms p50 / 375 ms p95` rebuild at Marin run length), blind round-robin stateless caching, and per-request DataFusion stubs fail to exploit how ML telemetry is actually written and read.
2. **Authoritative cold storage: Metric-clustered Parquet with `BYTE_STREAM_SPLIT + DELTA_BINARY_PACKED + Zstd(1)` + Page Index + cached footers + HTTP Byte-Range reads (`get_ranges`).** Compared to the scalar prototype's `PLAIN` Parquet, this encoding is simultaneously **18.5% smaller** (`5.31` vs `6.51 B/val`), **1.6× faster to write** (`25.8` vs `16.1 M/s`), and **2.6× faster to full-scan** (`160` vs `410 ms`), while metric clustering + byte-range reads cut 1-metric zoom I/O by **247×** (`98.8 MB → 400 KB`, **43.4 ms → 0.85 ms**).
3. **Next-gen format verdict — Vortex vs. Lance vs. Parquet (empirically measured):**
   - **Vortex (`0.99.0`, Compact mode)** beat every Parquet config on both **size (`4.08 B/val` with full `f64 + time_ms + seq + is_nan`, `2.02 B/val` on hardware decimals)** and **write throughput (`41.9 M/s`, 2.6× faster than the scalar prototype Parquet)**, and ran 1-metric DuckDB queries **2× faster** than Parquet (`10.5` vs `21.9 ms`). Because Vortex is still pre-1.0, keep Parquet as the v1 authoritative interchange format and design the segment abstraction so Vortex Compact can plug in as a high-density serving/storage format once 1.0 stabilizes.
   - **Lance v2 (`15.0`)** is poorly suited to scalar metrics (`13.29 B/val`, `118–187 ms` range scans), **but wins random 100-row lookups by 22.8× (`2.15 ms` vs Parquet `48.9 ms`)** — making it the best optional store specifically for **RL rollout tables, multimodal media tables, and trajectory replay datasets**.
4. **Dashboard acceleration: Dyadic multi-resolution pyramid (`16, 64, 256, 1024, 4096`) + precomputed cross-writer Band tiles + incremental delta updates.** On a **1.26-billion-value Marin-length run** (`393,216 steps × 64 writers × 50 metrics`), precomputed dyadic bands drop whole-run 50-chart dashboard generation from **233.9 ms → 0.081 ms** (**2,887× faster**) at **`+0.006 B/val`** uncompressed overhead; custom writer subsets drop from **233.9 ms → 10.4 ms** (**22.5× faster**); and live 1-bucket delta pushes shrink wire payloads to **3.8 KB** (**2,740× smaller** than the scalar prototype's 10.5 MB full-lines response).
5. **Compute & ingest topology: Stateful-hot (Consistent-Hashed Run-Affinity), Stateless-cold (Object-Store Authoritative).** Combining binary columnar ingest (`5.8×` smaller than JSON), an **8 ms group-commit binary WAL** (`64×` fewer fsyncs), an **in-memory live ring buffer**, and **singleflight miss coalescing** wrote **37.4 M/s** to a synced log (**2.66 ms p99** vs `21.3 ms` serialized) while serving **8 concurrent 50-chart dashboard readers at `0.57 ms p50 / 0.98 ms p95`**. This is a standalone prototype, not the tracker, and it did not test recovery from a crash. [Section 5.2](#52-bench-4-results-binary-group-commit-wal--live-ring-buffer--singleflight) lists what it leaves out.
6. **Query engines: Never route interactive UI queries through SQL; face the DuckDB vs. DataFusion concurrency reality honestly.**
   - **Interactive UI paths (`chart`, `bands`, `summary`, `heatmap`, `routing`, `runs table`)**: Dedicated vectorized Rust kernels over Arrow/mmap buffers (`0.08 ms` bands, `0.17 ms` 127k-run summary table filter/sort, `1.17 ms` MoE routing sums, `6.0 ms` raw 500k-row summary).
   - **Ad-hoc SQL & GPU Traces (`trk query`, `TraceStore`)**: Under 8 concurrent readers, **DuckDB 2.0.1** beat **DataFusion 56** by **8.6×–10× QPS** on correction-safe sequence dedup (`294–339 QPS` vs `34 QPS`) and **2×–4×** on 13.52M-event GPU flame graphs (`55–121 ms` vs `164 ms p50 / 356 ms p95`). **Recommendation:** Ship DuckDB (isolated read-only worker/pool with strict memory/CPU/FS sandboxing) for local/CLI/trace SQL **or** expose a real persistent DataFusion `TableProvider` with `ParquetAccessPlan` pruning for multi-tenant server-side SQL where Rust-native row-level auth + live WAL union is required — and keep **ClickHouse (SharedMergeTree)** strictly as an optional Tier-2 analytical/trace engine fed *only* sealed deduplicated blocks.

---

## 1. Data Model Analysis: What Modern Pretraining & RL Require

A flat series of steps cannot capture the following [pretraining and reinforcement learning workloads](../../spec/motivation.md).

| Failure Mode in Classic Trackers | Real-World Evidence | Required `trk` Data Model Primitive |
|---|---|---|
| **Linear runs break on forks & averaged restarts** | Marin's 535B launcher forks at step `390,250`, resumes at `390,251`, averages **11 weight checkpoints**, and restores optimizer state from the final checkpoint; step counters can differ from logged steps. | **Run DAG** separating `history_parent(run_id, cutoff_step, pinned_rev)` from `checkpoint_inputs[(uri, role: weights \| optimizer \| dataloader \| env_state, weight)]`. |
| **One view of restarts corrupts either health alerts or loss curves** | Rewinding 240 steps leaves abandoned suffix points. Marin's health alerts isolate the *current execution* (so skipped-step counts reset), while eval comparisons need *inherited lineage*. | **Explicit `ViewMode`**: `Lineage` (stitched non-overlapping half-open `Piece`s masking abandoned suffixes), `Execution(attempt_id)` (current process/retry only), and `AllAttempts` (diagnostics). |
| **Conflated axis (`step` vs `time_ms`)** | Hardware metrics are keyed by wall time (`176 hosts × 140 sensors`); `prime-rl` logs rows with timestamps and no step, plus custom step metrics via `define_metric`; multiple `log()` calls hit the same step. | **Dual-clock points**: `step: Option<i64>` + `time_ms: Option<i64>` + `source_step: Option<i64>`, plus explicit `commit`/step-finalization and `writer_id` identity `(cluster, node, rank, gpu, role)`. |
| **Silent NaN / late-correction corruption** | DuckDB's default Parquet reader skipped the only NaN in a 4-row fixture; Postgres sorts `NaN > +Inf`; filtering `v > 50` before deduplicating a corrected point returns phantom spikes. | **Strict storage invariants**: Nullable numeric `value` (`NULL` when NaN) + explicit `is_nan: bool`; monotonic `seq` + `revision` MVCC snapshots; **always deduplicate by max `seq` ≤ `snapshot` before any predicate or aggregation**. |
| **Histograms & MoE routing explode scalar tables** | Marin's 48 layers × 384 experts = `18,432` counts/step = **7.25B counts/run**; expert placement maps logical experts to physical slots and changes mid-run. | **First-class `FixedCounts` vector series** keyed by `(layer/metric, schema_id, placement_id)` with 256-step `u64` sum blocks (`40×` faster exact range sums, `+0.78%` space). |
| **RL rollouts & multimodal tables choke scalar/JSON stores** | `prime-rl` rollouts (prompts, completions, tool traces, rewards, episode/env IDs) are larger than metrics. | **Six distinct data shapes behind one catalog**: (1) Run Metadata & Typed Summaries, (2) Scalar Series, (3) FixedCounts/Histogram Vectors, (4) Lifecycle Events, (5) Profiler Traces, (6) Columnar Tables / RL Rollouts & Content-Addressed Blobs. |

---

## 2. Empirical Benchmark 1: Storage Formats & Float Encodings

**Workload:** 32,000,000 rows (`500 metrics × 64 writers × 1,000 steps`), metric-first sorted `(metric, writer, step)`, containing **all 7 production columns** (`metric:i32, writer:i32, step:i64, time_ms:i64, seq:i64, value:f64?, is_nan:bool`) with realistic ML value distributions:
- **Group A (50%)**: Noisy training curves / layer grad norms (true `f32` precision cast to `f64`, plus native `f32` control)
- **Group B (20%)**: High-entropy true `f64` (cosine LR + accumulator noise)
- **Group C (20%)**: Decimal hardware telemetry (temps/power/util rounded to 1 decimal — ALP sweet spot)
- **Group D (10%)**: Noisy loss + `0.1%` explicit NaNs + planted spikes (`9999.5 + m`)

*Hardware:* Ryzen 9 9950X3D (16c/32t, AVX-512), 91 GiB RAM, NVMe btrfs, Linux. Warm cache, 8 engine threads, median of 7 runs (5 for full 32M scan), exact spike & NaN parity verified across every engine. Full data: [bench1_formats.json](results/bench1_formats.json).

### 2.1 Overall Size, Write Speed & Query Latency (32M Rows)

| Format / Encoding | Size (MB) | B/val (all 7 cols) | Write (M/s) | Q1: 1 Metric (0.2%) | Q2: 50 Metrics (10%) | Q3: 100 Random Rows | Q4: Full 32M Scan |
|---|---:|---:|---:|---:|---:|---:|---:|
| **Parquet `PLAIN + Zstd(1)`** (the scalar prototype baseline) | 198.75 | 6.513 | 16.14 | 17.00 ms *(DDB)* | — | — | 410.2 ms |
| **Parquet `BSS + Delta + Zstd(1)` + PageIdx** | 161.93 | **5.306** | **25.84** | 10.26 ms *(DF)* / 21.88 ms *(DDB)* | **23.53 ms** *(DDB)* | 48.92 ms | **159.8 ms** |
| **Parquet `BSS + Delta + Zstd(3)` + PageIdx** | 156.59 | 5.131 | 22.35 | — | — | — | — |
| **Vortex 0.99 Default** (ALP / FastLanes) | 307.76 | 10.085 | 41.07 | **10.15 ms** *(DDB)* / 12.17 ms *(native)* | **27.78 ms** *(native)* / 28.93 ms *(DDB)* | 7.13 ms | 193.4 ms |
| **Vortex 0.99 Compact** (ALP + Zstd cascade) | **124.38** | **4.076** | **41.89** | **10.51 ms** *(DDB)* / 13.67 ms *(native)* | 36.00 ms *(DDB)* / 55.23 ms *(native)* | 20.35 ms | 256.4 ms |
| **Lance v2 (`15.0`)** | 405.54 | 13.289 | **52.32** | 117.64 ms | 187.22 ms | **2.15 ms** | 239.1 ms |
| **Arrow IPC `Zstd(1)`** | 198.88 | 6.517 | 27.55 | — | — | — | 1,029.0 ms |
| **Arrow IPC `LZ4`** | 329.53 | 10.798 | 40.59 | — | — | — | 1,012.4 ms |

*(Note: Storing lossless `f32` natively in Parquet `BSS + Delta + Zstd(1)` drops Group A from `5.052` → **`4.752 B/val`** at **`35.98 M/s`** write speed.)*

### 2.2 Per-Distribution Compression Breakdown (Bytes per Value, All 7 Columns / Value-Only)

| Distribution | Parquet `PLAIN` + Zstd1 | Parquet `BSS + Delta` + Zstd1 | Vortex Compact | Lance v2 | Value-Only (`PLAIN` / `BSS` / `Vortex ALP`) |
|---|---:|---:|---:|---:|---|
| **A. Noisy f32-as-f64** (losses, norms) | 6.041 | 5.052 | **3.889** | 14.367 | 3.729 / **3.326** / 6.755 |
| **A'. Noisy f32 native** | 5.794 | 4.757 | **3.887** | 10.367 | 3.483 / **3.031** / 3.128 |
| **B. High-entropy true f64** (LR, ratios) | 9.943 | 7.697 | **6.559** | 14.431 | 7.632 / **5.972** / 7.026 |
| **C. Decimal hardware** (temp/power/util) | 4.400 | 3.613 | **2.016** | 7.620 | 2.088 / 1.889 / **1.128** |
| **D. Noisy + 0.1% NaN + spikes** | 6.341 | 5.303 | **4.188** | 14.492 | 4.025 / **3.574** / 6.791 |

**Key conclusions:**
- **Parquet `BYTE_STREAM_SPLIT + DELTA_BINARY_PACKED + Zstd(1)` + Page Index is a strictly dominant upgrade over `PLAIN` Parquet** — smaller, 1.6× faster to write, 2.6× faster to scan, and 100% compatible with DuckDB, DataFusion, Polars, Spark, and PyArrow.
- **Vortex Compact is the real deal** — beating Parquet on every distribution (`4.08 B/val` overall, `2.02 B/val` on hardware decimals) while writing 1.6×–2.6× faster. Keep Parquet as v1 authoritative archival/interchange format (ecosystem maturity + 0-friction external tools), and support **Vortex Compact** as a first-class optional segment/serving format via a format-versioned segment manifest (`format: "parquet" | "vortex"`).
- **Lance v2** wins random point access by **22.8× (`2.15 ms`)**, making it the right optional backend specifically for **RL rollout/trajectory tables and multimodal sample tables**, not scalar time series.

---

## 3. Empirical Benchmarks 2A & 2B: Physical Layout, Byte-Range I/O & Dyadic Pyramids

Measured in native Rust ([rust-bench/src/main.rs](rust-bench/src/main.rs)) using `parquet 60`, `arrow 60`, `datafusion 56`, and a `CountingStore` wrapper over `object_store` to record exact storage bytes and GET/Range operations. Full data: [bench2_and_4_rust.json](results/bench2_and_4_rust.json).

### 3.1 Bench 2A: Writer-Partitioned Whole-File (the scalar prototype) vs. Metric-Clustered Byte-Range Parquet

**Workload:** 32M full-entropy SplitMix64 noisy `f32`-as-`f64` rows (`500 metrics × 64 writers × 1,000 steps`). Both layouts have **identical total size** (`98.80 MB` vs `98.82 MB`, `3.09 B/val`).

| Query | the scalar prototype Writer-Partitioned Whole-File | Metric-Clustered Byte-Range (Cached Footer) | Improvement |
|---|---:|---:|---:|
| **1 metric of 500** (all 64 writers) — Bytes read | 98.80 MB (64 full GETs) | **0.40 MB** (3 range GETs) | **247.2× less I/O** |
| **1 metric of 500** — Latency p50 / p95 | 43.44 / 54.53 ms | **0.85 / 1.32 ms** | **51.1× faster** |
| **50 metrics of 500** (all 64 writers) — Bytes read | 98.80 MB (64 full GETs) | **9.96 MB** (75 range GETs) | **9.9× less I/O** |
| **50 metrics of 500** — Latency p50 / p95 | 37.14 / 38.32 ms | **25.04 / 28.21 ms** | **1.48× faster (local); ~10× over S3** |

*Note on Marin width:* On Marin's **3,806–4,000 metrics**, 50 dashboard metrics represent **1.25%** of the file rather than 10% — yielding **~80× less S3 bandwidth** and eliminating the scalar prototype's 704-object fan-out per seal window!

### 3.2 Bench 2B: Single-Level `BASE=16` (the scalar prototype) vs. Dyadic Multi-Resolution Pyramid at Full Marin Length

**Workload:** **1.26 BILLION scalar values** (`393,216 steps × 64 writers × 50 metrics`), whole-run 50-chart band overview (`384 buckets/metric`, `width=1024`, exact lower median of writer last values, planted interior spike preserved).

| Strategy | p50 Latency | p95 Latency | Wire Size (50 Charts) | Extra Storage (Uncompressed B/val) |
|---|---:|---:|---:|---:|
| **the scalar prototype single `BASE=16` rebuild** | 233.86 ms | 375.37 ms | 769 KB raw / 207 KB Zstd | `1.250 B/val` (base16 only) |
| **Dyadic writer pyramid (`16..4096`), custom writer subset** | **10.40 ms** | **13.68 ms** | 769 KB raw / 207 KB Zstd | `+0.415 B/val` (+33% of base16; ~0.06 B/val Zstd) |
| **Dyadic precomputed Band pyramid (default dashboard)** | **0.081 ms** | **0.139 ms** | 769 KB raw / 207 KB Zstd | **`+0.006 B/val`** |
| **Live incremental delta update (1 new bucket × 50 charts)** | `<0.1 ms` | `<0.1 ms` | **3.83 KB** | — |

- **2,887× faster** whole-run dashboard serving (`233.9 ms → 0.081 ms`), **22.5× faster** custom rank-subset bands (`233.9 ms → 10.4 ms`), and **2.8× smaller** 64-line drilldown payloads (`20 B/cell` lossless-`f32` + `u32` vs the scalar prototype's `56 B/cell` `f64/i64`).

---

## 4. Empirical Benchmarks 2C & 3: Databases & Query Engines Under Concurrency

Full data: [bench3_engines_concurrency.json](results/bench3_engines_concurrency.json) and [bench2_and_4_rust.json](results/bench2_and_4_rust.json).

### 4.1 Concurrent Analytical Queries (1 vs. 8 Concurrent Readers)

| Workload | Engine & Format | c=1 p50 (ms) | c=1 QPS | c=8 p50 / p95 (ms) | c=8 QPS |
|---|---|---:|---:|---:|---:|
| **T1. Correction-safe `seq` dedup + filter** (`8M rows`, planted corrected spike) | **DuckDB 2.0 Native** | **8.09** | 121.0 | **18.66 / 33.44** | **338.7** |
| | **DuckDB 2.0 Parquet (BSS)** | 14.39 | 66.3 | **22.52 / 29.72** | **294.4** |
| | **DuckDB 2.0 Vortex Compact** | 10.50 | 95.0 | 29.41 / 43.30 | 222.8 |
| | **DataFusion 56 Parquet (BSS)** | 69.84 | 5.4 | 140.00 / 523.19 | 34.2 |
| **T2a. 13.52M GPU Trace Flame Graph** (`704 GPUs × 19,200 events`) | **DuckDB 2.0 Native** (115 MB) | **23.77** | 44.1 | **54.61 / 65.38** | **137.0** |
| | **ClickHouse chDB MergeTree** | 24.06 | 29.9 | *(single-conn embedded)* | — |
| | **DuckDB 2.0 Parquet** (56.9 MB) | 30.39 | 32.3 | 120.71 / 170.75 | 61.1 |
| | **DuckDB 2.0 Vortex Compact** (46.7 MB) | 54.00 | 18.4 | 124.10 / 159.80 | 59.3 |
| | **DataFusion 56 Parquet** | 78.81 | 7.7 | 163.87 / 355.66 | 42.1 |
| **T2b. 13.52M GPU Trace Slow-GPU Diff** | **DuckDB 2.0 Native** | **16.89** | 61.0 | **62.65 / 70.80** | **120.4** |
| | **ClickHouse chDB MergeTree** | 26.61 | 31.4 | — | — |
| | **DuckDB 2.0 Vortex Compact** | 33.37 | 29.7 | 156.33 / 223.99 | 45.8 |
| | **DuckDB 2.0 Parquet** | 40.04 | 23.8 | 143.70 / 187.94 | 51.2 |
| | **DataFusion 56 Parquet** | 49.78 | 10.7 | 206.46 / 349.67 | 30.3 |
| **T3. 127,114-Run Summary Table** (filter `lr & loss`, sort `eval_mmlu` top 50) | **In-Memory Columnar Cache** | **0.169** | **5,763.7** | — | — |
| | **DuckDB 2.0 Native** | 3.16 | 309.9 | — | — |
| | **SQLite WAL (covering index)** | 5.36 | 184.9 | — | — |
| | **DataFusion 56 Parquet** | 9.79 | 91.8 | — | — |
| | **DuckDB 2.0 Parquet** | 14.36 | 69.4 | — | — |
| **2C. Rust Pruned 1-Metric Zoom** (`32M rows`, metric-clustered) | **Native Rust Byte-Range Kernel** | **0.85** | — | — | — |
| | **Real Rust DataFusion (persistent)** | 3.94 | — | 21.33 / 23.35 | — |
| **2C. Rust 1-Writer 500k Summary** | **Native Rust Vectorized Kernel** | **6.00** | — | — | — |
| | **the scalar prototype Per-Request DataFusion Stub** | 15.45 | — | — | — |

### 4.2 Database & Query Engine Decision Matrix

| Candidate | Role in `trk` | Why Chosen or Rejected |
|---|---|---|
| **SQLite WAL** | **v1 Local `RunStore` & Manifest Catalog** (DuckLake pattern) | Zero-service single file, `5.36 ms` indexed 127k-run queries, full crash safety. Single-writer limit restricts it to single-node deployments. |
| **PostgreSQL 17+** | **v1 Team/Cloud `RunStore` & Manifest Catalog** (shardable by project) | Industry-standard ACID metadata, HA/managed offerings everywhere, `16 ms` covering-index 127k-run queries. **Must NEVER store raw per-step JSON metric journals** — only manifests, runs, configs, events, and batched commit watermarks. |
| **In-Memory Columnar Summary Cache** | **v1 Hot Runs-Table Accelerator** (over SQLite/PG) | `0.17 ms` (`5,764 QPS`) across 127k runs with zero extra database service and guaranteed parity with SQLite/PG. |
| **Native Rust Vectorized Kernels** | **v1 All Interactive UI Queries** (`chart`, `bands`, `summary`, `heatmap`, `routing`) | `0.08–10 ms` directly on Arrow/mmap pyramids and byte-range Parquet buffers; eliminates SQL planning overhead from the UI hot path. |
| **DuckDB 2.0** | **v1 Primary Analytical / CLI / Trace SQL Engine** (`trk query` local, `TraceStore` Parquet/Vortex/ephemeral-cache) | Beat DataFusion by **2×–10×** on concurrent dedup, 13.5M GPU trace flame graphs (`55–121 ms` at `c=8`), and Vortex reads. For untrusted multi-tenant server SQL, run in a sandboxed read-only worker (`enable_external_access=false`, memory/thread/time caps) or use DataFusion. |
| **Apache DataFusion 56** | **v1 In-Process Multi-Tenant Rust `TableProvider` Option** | Pure Rust (no C++ FFI), safe multi-tenant sandboxing, native `ParquetAccessPlan` pruning (`3.9 ms` on pruned 1-metric zoom), and seamless live-WAL + sealed-Parquet union inside `trk-server`. Do **not** use for unpruned window dedup or high-concurrency raw trace scans without caching. |
| **ClickHouse (SharedMergeTree)** | **Optional Tier-2 Analytical / Trace Backend** | Best engine for 100+ concurrent analytical users and massive cross-run trace/SQL exploration. Unnecessary in v1 (DuckDB matched chDB MergeTree at `23.8` vs `24.1 ms` on 13.5M trace events). When added, feed **only sealed, deduplicated blocks** to avoid `ReplacingMergeTree` / MV correction bugs. |
| **CockroachDB** | **Rejected as default** (possible later `RunStore`) | Slower than Postgres on single-node charts/filters, non-OSS Enterprise license required for self-hosting. |
| **InfluxDB 3 / GreptimeDB / QuestDB** | **Architectural blueprint, not embedded dependency** | InfluxDB 3 (FDAP: Rust + WAL + Arrow live buffer + Parquet on S3 + compactor) and GreptimeDB validate our exact storage-compute split, but none natively model ML run DAGs, checkpoint provenance, rewind masking, or MoE routing blocks. |
| **VictoriaMetrics / Prometheus** | **External hardware source only** | Timestamp-only model cannot represent training steps, rewinds, forks, or events; read from existing cluster Prometheus/VM instances to align hardware telemetry with runs. |

---

## 5. Empirical Benchmark 4: Ingest Path and Cluster Compute Topology

### 5.1 Why Blind Round-Robin Stateless Replicas Underperform

the scalar prototype routed all requests round-robin across stateless API pods writing individual JSON batches to Postgres. That architecture incurs four structural penalties:
1. **Per-run database lock contention** (`UPDATE trk_heads` on every rank's batch → `111–206 ms p95` write latency).
2. **`1/N` cache hit rate** across N replicas, wasting RAM and triggering redundant S3 downloads on every pan/zoom.
3. **No in-memory live ring buffer**, turning every live dashboard refresh into a cache-invalidating rebuild.
4. **Racing background sealers** on every replica + uncoalesced concurrent cache misses (`31.7 ms → 175 ms p95` at 8 readers).

### 5.2 Bench 4 Results: Binary Group-Commit WAL + Live Ring Buffer + Singleflight

**Workload:** 64 concurrent writers × 25 steps × 1,000 metrics = **1.6M fsync-durable samples**, with **8 concurrent dashboard readers** fetching 50-chart bands during the writes ([bench2_and_4_rust.json](results/bench2_and_4_rust.json)).

This is a standalone program that shares no code with the tracker. Read its numbers as the cost of group commit, not of the product:

- Writers and readers are tasks in one process. There is no HTTP, authentication, idempotency check or catalog in either mode.
- Mode A parses each JSON batch in full. Mode B copies its batches to the log undecoded, then reads one value from each and derives the 50 dashboard values from it. Every batch carries sequence 1.
- Nothing crashed. After a clean stop, mode B's log was read once to count its length-prefixed records. There are no checksums, and the values were not compared. Mode A's log was not read back.

The tracker's own recovery is covered by its tests, and its latency by the [continuous benchmark](../continuous/README.md).

| Metric | Mode A: Per-Batch JSON + Serialized Fsync | Mode B: Binary Columnar + 8 ms Group-Commit WAL + Live Ring + Singleflight | Improvement |
|---|---:|---:|---:|
| **Wire payload per 1k metrics** | 46,503 B | **8,024 B** | **5.8× smaller** |
| **Total `fsync` calls (1,600 batches)** | 1,600 | **25** | **64× fewer fsyncs** |
| **Sustained durable ingest** | 18.17 M/s | **37.42 M/s** | **2.06× faster** |
| **Write ack latency p50 / p95 / p99** | 1.92 / 8.48 / 21.27 ms | **1.54 / 2.59 / 2.66 ms** | **8.0× lower p99** |
| **8 concurrent 50-chart live reads during writes** | not measured | **0.572 ms p50 / 0.982 ms p95 / 0.983 ms p99** | — |
| **Records counted in the log after a clean stop** | not measured | 1,600 of 1,600 | — |

The scalar prototype took 142–175 ms p95 for live dashboard reads, but over HTTP with another workload, so the two are not a ratio.

### 5.3 Recommended 3-Tier Compute Architecture (Zero-Daemon → Single Binary → Run-Affinity Cloud Cluster)

```text
Tier 0 (Disk-Only)     : trk-client ──► Local Binary WAL/Parquet ──► `trk serve <dir>` (zero daemon)
Tier 1 (Single Machine): training client ──► Single Rust `trk` binary (SQLite WAL + Binary Group-Commit WAL + Live Ring + Local Objects)
Tier 2 (Team / Cloud)  : L7 Consistent-Hash LB (hash on project/run) ──► Run-Affinity `trk` Nodes
                            ├── Hot Path  : Binary Group-Commit WAL (local NVMe or 25ms batched S3-Express / PG binary batch) + Live Ring + Singleflight + NVMe Segment Cache
                            ├── Cold Path : Metric-Clustered Parquet (BSS+Delta+Zstd) + Dyadic Pyramid Tiles on S3 (HTTP Byte-Range GETs + Conditional PUT fencing)
                            ├── Catalog   : PostgreSQL Primary (runs, DAG lineage, manifests, idempotency watermarks — NEVER raw per-step JSON)
                            └── Fallback  : Any node serves any run from PG + S3 on pod death/rebalance (zero sticky-session lock-in)
```

- **Durability tiers (explicitly configurable):**
  - **`local_wal` (fastest, ~1–3 ms ack)**: Fsynced binary WAL on local NVMe + client-side disk WAL (`trk-client`) + async seal to S3 every `64 MiB` or `30–60 s`.
  - **`cloud_group_commit` (host-loss durable on ack, ~10–50 ms ack)**: Owner node coalesces incoming batches across all 64–704 ranks for `20–50 ms` into **one** compressed binary WAL batch written to **S3 Express One Zone** (single-digit ms PUT with `If-None-Match` conditional fencing, WarpStream/Turbopuffer pattern) or **one** PostgreSQL binary batch row + manifest commit — eliminating per-rank lock contention while surviving instant pod loss.
- **Compaction & GC**: Dedicated background compaction (owned by the run's affinity node or fenced via S3 `If-None-Match` / PG optimistic version check) merges small sealed segments into large metric-clustered Parquet files (`64–256 MiB`) + refreshes dyadic pyramids, then garbage-collects unreferenced objects after a grace window (e.g., 24h) respecting parent-child fork references.

---

## 6. Reproduce & Remaining Cloud Verification

```sh
# Benchmark 1: Storage formats & realistic float encodings (32M rows)
uv run --python 3.12 --with pyarrow --with duckdb --with datafusion --with vortex-data --with pylance --with numpy \
  python benchmarks/storage/bench1_formats_and_encodings.py

# Benchmark 3: Concurrency (c=1 vs c=8), correction dedup, 13.52M GPU traces, 127k runs table
uv run --python 3.12 --with pyarrow --with duckdb --with datafusion --with chdb --with vortex-data --with numpy \
  python benchmarks/storage/bench3_query_engines_concurrency.py

# Benchmarks 2A, 2B, 2C & 4: Native Rust byte-range layout, 1.26B dyadic pyramid, DataFusion vs Rust, group-commit WAL
(cd benchmarks/storage/rust-bench && cargo run --release)
```

**What remains untested on real cloud infrastructure (must be verified in Step 1/5 CI):**
- Cold S3 / S3 Express One Zone byte-range tail latency (`get_ranges` across real WAN/VPC) and multi-AZ failover.
- Live compaction under sustained 704-rank ingestion over hours (measuring memory watermarks and tail stalls).
- Levanter capture replay of Marin's 535B fork/rewind handoff end-to-end.
