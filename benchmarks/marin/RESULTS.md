# Real Marin 535B & 127k Catalog Benchmark Results

Empirical evaluation of `trk` (`trk import wandb-parquet`, `trk store`, `trk serve`, `trk query`) against **real public Marin datasets** fetched from W&B anonymous GraphQL (`entity: marin-community`) and `mtracker.oa.dev/hero-run-535b`.

All raw datasets were cached outside git under `~/.cache/trk-datasets/marin/` with a SHA-256 manifest (`benchmarks/marin/fetch_marin_datasets.py`).

## Test Environment & Dataset Scale

- **Hardware**: 32-core Linux x86_64 host, 91 GiB RAM, local NVMe SSD
- **Build**: `cargo build --release -p trk-cli` (`Mode::File`, `--mode file`)
- **Marin 535B Hero Lineage (`marin_moe`)**:
  - **14 public hero run segments** (`398,687` raw Parquet history rows across `1,202`–`4,236` columns per run, including 48×384 MoE routing histograms logged at **every step** plus `140`–`142` `system.*` hardware telemetry columns in `wandb-events`).
  - **Raw input**: **34.54 GiB** (`37.09 GB`) W&B Snappy Parquet (`34.23 GiB` `wandb-history` + `315.5 MiB` `wandb-events`) + `17.3 MiB` metadata JSON + `28 KiB` `mtracker` lifecycle events (`91` events).
  - **Stitched lineage**: 12-run main chain spanning **393,491 steps (`0..=393,490`)** with **0 step gaps**, 11 `HistoryParent` fork cutoffs masking ~1,941 abandoned tail steps, plus **both sibling 262K-context forks** (`hero-lce-global184-step390k` and `hero-lce-log65536sq-step390k`) sharing parent `hero-ctx65k-step372k` at `fork_step = 390,250`, plus early side branch `hero-ragged_a2a-ep-step81k`.
  - **Total values ingested**: **480,331,591 rows** (`397,677,417` scalar + `63,517,246` WallTime hardware + `19,136,928` 384-expert count vectors = **7.81 billion individual numeric values**).
- **Public Catalog Scale**:
  - `marin`: **127,117 runs** (`67.16 GiB` raw W&B GraphQL JSONL; `127,081` unique run slugs after deduplication)
  - `marin_moe`: **20,589 runs** (`1.42 GiB` raw W&B GraphQL JSONL)

---

## 1. Real-Data E2E Parity Verification (DuckDB Ground Truth)

Verified via [`verify_parity.py`](verify_parity.py) (comparing `trk serve` HTTP Arrow IPC responses and `trk query` SQL directly against DuckDB reading the raw W&B Parquet files) and `trk store check`:

- **Scalar bit-for-bit `f64` parity**: 100% exact bit-for-bit match across headline metrics (`train/loss`, `throughput/mfu`, `train/grad_norm`, `optim/learning_rate`) AND non-`f32`-representable true-`f64` metrics (`mixture/weight/c34q0`, `throughput/tokens_per_second`, `moe/sender_drop_fraction`) on Tier S (`hero-ragged_a2a-ep-step81k`, `hero-mix-996f4891-step108k`) and Tier M (`hero-ctx65k-step372k`, both `step390k` forks).
- **48×384 MoE Histogram → `FixedCounts` parity**: Exact to the single token across 384 experts per layer (e.g., `hero-ctx65k-step372k` layer 0 = `6,736,052,224,000` tokens across 18,251 steps; full stitched lineage layer 0 = `145,236,667,924,476` tokens across 393,491 steps, `0` dead experts, max load ratio `1.121`).
- **Hardware telemetry (`events.parquet`) parity**: 100% exact `Clock::WallTime` timestamp & value match under `WriterRole::Hardware` (`20,182` samples on `hero-ctx65k-step372k`, `6,445` on `hero-lce-global184-step390k`).
- **Sibling fork stitching parity**: Both `hero-lce-global184-step390k` and `hero-lce-log65536sq-step390k` stitched `hero-ctx65k-step372k` (`<= 390,250`) + child (`> 390,250`) with `21,491` exact bit-for-bit rows across the fork boundary.
- **Full 22.70 GiB store integrity check**: `trk store check --rounds 0` verified all **28 segments, 480.3 M rows, 23,246.6 MiB** (`every row, index and tile verified`) in `100.6 s` with 0 problems.
- **Synthetic CI parity tests** (`crates/trk-store/tests/wandb_import.rs`): Always-on tests verify intra-file `_step` rewind splitting (`Lineage` vs `AllAttempts`), explicit `NaN` preservation (`NULL + is_nan=true`), dot-flattened struct scalars, varying-bin histogram fallback (`> 16` distinct bin layouts), and catalog filtering.

---

## 2. Ingestion Throughput & Peak Memory

| Workload | Raw Input | Rows Ingested | Individual Values | Wall Time | Throughput | Peak RSS |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `hero-ctx65k-step372k` (standalone, idle) | 1.67 GiB (1,754 MB) | 22,686,187 | 358.2 M | **7.35 s** | **3.09 M rows/s** (48.7 M vals/s) | **1,393 MiB** |
| **Full 14-run 535B stitched lineage** | **34.54 GiB** (37.09 GB) | **480,331,591** | **7.81 B** | **318.71 s** | **1.51 M rows/s** (24.5 M vals/s) | **3,804 MiB** |
| Real `marin` catalog (10,000 runs) | ~5.3 GiB JSONL slice | 10,000 runs | — | **0.86 s** | **11,696 runs/s** | **498 MiB** |
| **Real `marin` catalog (full 127,081 runs)** | **67.16 GiB JSONL** | **127,081 runs** | — | **62.68 s** | **2,028 runs/s** (1.07 GiB/s JSON) | **9,828 MiB** |
| Synthetic `seed-marin` (same machine) | generated | 77.7 M pts + 10k runs | 77.7 M | 7.04 s | 11.0 M pts/s | 2,155 MiB |

Streaming Parquet column windows via `ProjectionMask` kept peak RSS at **3.80 GiB** while importing a **34.54 GiB** dataset (including the **8.65 GiB** / 99,069-row × 3,836-column `hero-ctx16k-step257k` run).

---

## 3. Real Compression & Storage Breakdown

Comparing raw W&B Snappy-compressed Parquet (`history.parquet` + `events.parquet`) against `trk` BSS+Delta+Zstd(1) Parquet segments plus pre-computed dyadic pyramids & cumulative routing prefix-sum sidecars (`.trkp`):

| Run Segment | Step Range | Raw W&B (MiB) | Scalars Pq (MiB) | Scalars `.trkp` | Counts Pq (MiB) | Counts `.trkp` | Ratio | Scalar Rows | Count Vecs | Import (s) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `hero-12d8b6f0-dee637` | `0..58020` | 5,147.1 | 194.0 | 69.2 | 3,060.4 | 32.0 | 1.53× | 44,295,899 | 2,785,008 | 48.16 |
| `hero-wd-gate-router-p02-step58k` | `58014..81919` | 2,108.4 | 98.9 | 27.6 | 1,248.3 | 13.3 | 1.52× | 24,674,797 | 1,147,488 | 19.70 |
| `hero-ragged_a2a-nccl2307-ep-step81k` | `81716..108257` | 2,366.9 | 120.3 | 28.9 | 1,386.5 | 14.7 | 1.53× | 27,397,042 | 1,274,016 | 18.68 |
| `hero-mix-996f4891-step108k` | `108000..108981` | 89.0 | 4.6 | 0.1 | 51.3 | 0.7 | 1.57× | 1,016,030 | 47,136 | 0.86 |
| `hero-nopdl-step108k` | `108778..121979` | 1,178.6 | 58.0 | 15.1 | 689.5 | 7.5 | 1.53× | 13,626,992 | 633,696 | 9.49 |
| `hero-main-step121638` | `121638..146344` | 2,204.2 | 112.4 | 27.1 | 1,289.5 | 13.7 | 1.53× | 25,652,316 | 1,185,936 | 15.93 |
| `hero-fa4sm100-nomask-step146k` | `146139..231665` | 7,540.2 | 358.0 | 128.4 | 4,448.0 | 47.3 | 1.51× | 88,797,754 | 4,105,296 | 68.56 |
| `hero-mfu30-step231k` | `231464..257625` | 2,294.8 | 108.4 | 24.5 | 1,355.4 | 14.5 | 1.53× | 27,161,779 | 1,255,776 | 14.71 |
| `hero-ctx16k-step257k` | `257553..356621` | 8,717.2 | 416.7 | 144.7 | 5,180.4 | 54.8 | 1.50× | 102,857,083 | 4,755,312 | 89.05 |
| `hero-gradclip-step356k` | `356531..372058` | 1,378.0 | 63.7 | 15.8 | 810.0 | 8.8 | 1.53× | 16,150,732 | 745,344 | 10.68 |
| `hero-ctx65k-step372k` | `372000..390250` | 1,672.8 | 80.7 | 20.0 | 975.3 | 10.2 | 1.54× | 18,984,664 | 876,000 | 13.11 |
| `hero-lce-global184-step390k` | `390251..393490` | 317.0 | 15.5 | 3.9 | 178.7 | 2.0 | 1.58× | 3,371,073 | 155,520 | 2.88 |
| `hero-lce-log65536sq-step390k` | `390251..393490` | 317.0 | 15.3 | 3.8 | 178.7 | 2.0 | 1.59× | 3,371,073 | 155,520 | 4.41 |
| `hero-ragged_a2a-ep-step81k` | `81716..82025` | 33.0 | 1.2 | 0.1 | 16.2 | 0.3 | 1.86× | 320,183 | 14,880 | 1.00 |
| **TOTAL (14 runs)** | **`0..393490`** | **35,364.1** | **1,647.6** | **509.3** | **20,868.1** | **221.7** | **1.52×** | **397,677,417** | **19,136,928** | **318.71** |

*Plus `63,517,246` WallTime hardware rows stored inside the scalar segments.*

### Key Storage Takeaway
- **Scalars + Hardware (`461.2M` lossless `f64` rows)**: compressed to **1,647.6 MiB** (**3.75 bytes/row**, including `metric`, `writer`, `step`, `time_ms`, `seq`, `revision`, `value`, `is_nan`) + **509.3 MiB** dyadic pyramid sidecars (**2.11 GiB total**).
- **MoE Routing Histograms (`7.35B` expert counts at stride=1)**: occupied **20,868.1 MiB** (`counts.parquet`, **2.98 bytes/count**) + **221.7 MiB** cumulative prefix-sum sidecars (**20.60 GiB total**, **91.9% of the entire `trk` store!**).
- **Catalog compression (`marin` 127,081 runs)**: `67.16 GiB` raw W&B JSONL compacted to **545.8 MiB** on disk (**126× smaller**).

---

## 4. Query & Dashboard Latency (Real Marin 535B vs Synthetic vs Finelog)

Measured against `trk serve --mode file` serving the full **22.70 GiB, 14-run stitched Marin 535B store** (querying head fork `hero-lce-global184-step390k` across all 12 stitched ancestors `0..=393,490`).

Server cold-open to `/readyz`: **393.0 ms** (default) / **152.4 ms** (`--no-cache`).

| Endpoint | Rows | Payload | Cold (ms) | Warm p50 (ms) | Warm p95 (ms) | `--no-cache` p50 (ms) | `--no-cache` p95 (ms) | Read Path |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| `hero_bands_overview_6x` (6 metrics, 393k steps) | 3,287 | 82.0 KiB | **6.23** | **1.80** | 3.12 | **6.70** | 14.49 | `pyramid_writer` |
| `hero_bands_all_attempts` (`AllAttempts`, 2 metrics) | 855 | 19.8 KiB | **2.16** | **0.85** | 2.95 | **3.64** | 10.47 | `pyramid_writer` |
| `hero_bands_zoom_ctx65k` (`[372k, 393.5k]`, 3 metrics) | 2,016 | 51.7 KiB | **1.96** | **0.84** | 2.23 | **1.99** | 3.96 | `pyramid_writer` |
| `sibling_fork_bands_overview_6x` (fork #2, 393k steps) | 3,287 | 82.0 KiB | **10.41** | **1.70** | 2.99 | **6.02** | 10.12 | `pyramid_writer` |
| `hero_heatmap_48_layers` (`grad/norm/...attn.w_o`) | 15,792 | 190.2 KiB | **10.40** | **0.84** | 2.29 | **29.02** | 41.84 | `mixed` |
| `hero_routing_sum_48x384_range` (`[380k, 390.25k]`) | 18,432 | 111.5 KiB | **8.76** | **0.80** | 2.08 | **26.59** | 41.71 | `pyramid_writer` |
| `hero_routing_sum_48x384_full` (**all 393k steps, 7.35B counts**) | 18,432 | 126.9 KiB | **62.75** | **0.92** | 1.83 | **72.25** | 82.32 | `pyramid_writer` |
| `hero_find_anomalies` (full 393k × ~4k metrics, top 500) | 500 | 6.6 KiB | **28.37** | **0.86** | 1.86 | **66.94** | 93.98 | `byte_range_exact` |
| `hero_find_nans` (full 393k × ~4k metrics) | 0 | 1.3 KiB | **41.34** | **1.03** | 2.81 | **36.00** | 56.75 | `byte_range_exact` |
| `hero_hardware_gpu_power_4x` (`Clock::WallTime`) | 3,244 | 71.5 KiB | **5.88** | **2.34** | 3.04 | **4.07** | 6.57 | `pyramid_writer` |
| `hero_run_detail` (12 ancestors, 4,373 metrics, 311 groups) | — | 1.27 MiB | 511.10 | **5.65** | 8.99 | 17.86 | 19.24 | metadata |
| `hero_health` (full lineage health verdict) | — | 493 B | 726.42 | **12.93** | 18.17 | 512.75 | 553.30 | health |

Cold CLI SQL (`trk query` opening the 22.70 GiB store from scratch per invocation):
- `sql_routing_worst_layers` (`SELECT ... FROM routing GROUP BY layer`, 393k steps): **809.6 ms** wall (`247.5 ms` query time after open), `550 MiB` RSS.
- `sql_anomalies_summary` (`SELECT ... FROM anomalies GROUP BY metric`, 63,613 spikes): **1,786.7 ms** wall, `989 MiB` RSS.

### Direct Comparison: Real Marin 535B vs Synthetic `seed-marin` vs Finelog

| Query | Real Marin 535B (Cold / Warm p50 / `--no-cache` p50) | Synthetic `seed-marin` (Cold / Warm p50) | Finelog Baseline |
| --- | --- | --- | --- |
| 6× Overview Bands (393k steps) | **6.23 ms / 1.80 ms / 6.70 ms** | 54.39 ms / 1.90 ms | 11,000–13,000 ms (**~1,800×–6,500× slower**) |
| `AllAttempts` Bands | **2.16 ms / 0.85 ms / 3.64 ms** | 6.54 ms / 0.33 ms | — |
| 48-Layer Folded Heatmap | **10.40 ms / 0.84 ms / 29.02 ms** | 32.76 ms / 0.49 ms | — |
| 48×384 MoE `routing_sum` (10k–13k step window) | **8.76 ms / 0.80 ms / 26.59 ms** | 13.11 ms / 0.48 ms | — |
| Full-Run Anomaly Search (`find`) | **28.37 ms / 0.86 ms / 66.94 ms** | 287.00 ms / 0.37 ms | — |

*(Note: synthetic `seed-marin` has 64 writers/ranks per run so `bands` uses `pyramid_band` and `find` scans 64× more writers per step, explaining synthetic's higher cold `find` time; real W&B exports are single-writer rank-0 aggregates across 12 stitched fork segments.)*

---

## 5. Catalog Scale Benchmarks: 10k vs Full 127,081 Real `marin` Runs

| Metric / Endpoint | Real `marin` 10k Runs | Real `marin` **127,081 Runs** | Synthetic `seed-marin` 10k |
| --- | ---: | ---: | ---: |
| Catalog Ingest Wall Time | 0.86 s | **62.68 s** (from 67.16 GiB JSONL) | 7.04 s (incl. segments) |
| Catalog On-Disk Size | 46.9 MiB | **545.8 MiB** | 285.8 MiB (incl. segments) |
| Import Peak RSS | 497.7 MiB | **9,828.2 MiB** | 2,154.5 MiB |
| `trk serve` Cold Open (`/readyz`) | 367.6 ms | **4,033.2 ms** | 398.5 ms |
| Default 10k page (`runs/columns`) | 3.02 ms cold / **1.36 ms** p50 | 3.62 ms cold / **1.95 ms** p50 | 7.11 ms cold / 4.45 ms p50 |
| Numeric filter+sort (`lr <= 3e-4 loss < 2.2`, `loss:asc`) | 0.17 ms cold / **0.12 ms** p50 | 1.15 ms cold / **0.69 ms** p50 | 1.58 ms cold / 0.83 ms p50 |
| State filter+sort (`state:finished`, `loss:asc`, top 1k) | 0.33 ms cold / **0.29 ms** p50 | 1.03 ms cold / **0.87 ms** p50 | — |
| Full-catalog sort (`loss:asc`, top 1,000) | 0.42 ms cold / **0.26 ms** p50 | 1.43 ms cold / **0.93 ms** p50 | — |
| Substring text search (`scaling`, `updated_at:desc`, top 1k) | 2.13 ms cold / **0.98 ms** p50 | 25.87 ms cold / **27.11 ms** p50 | — |

Numeric filtering and top-K sorting over **127,081 real runs** stay **sub-millisecond (`0.69–0.93 ms` p50)**!

---

## 6. Real-Data Bottlenecks & Regressions Exposed vs Synthetic

Testing against real Marin production data surfaced **seven concrete findings** that synthetic `seed-marin` did not reveal:

1. **Stride-1 MoE Routing Histograms Dominate Storage (91.9% of Disk, `2.98 B/count`)**:
   Synthetic `seed-marin` logs routing counts at `ROUTING_STRIDE = 128`, keeping counts tiny. Real Marin logs 48×384 histograms at **every single step** (`19.14 M` vectors = `7.35 B` counts). Because `trk`'s `counts.parquet` stores count vectors as opaque `Binary` (`u32` little-endian) with `Zstd(1)` and no byte-stream-split or cross-step delta encoding, noisy ~20-bit token counts (`~950k ± 50k`) compress only to `2.98 bytes/count` (**20.87 GiB** vs just **1.65 GiB** for all 461M scalar+hardware rows!). Adding byte-stream-split or per-expert delta/residual encoding to `write_counts` is the single highest-leverage storage optimization for real MoE runs.
2. **False-Positive `dead_layers` (48/48) in `trk query health`**:
   Running `trk query health` on the real stitched 535B run reported `dead_layers: 48 of 48` even though training converged smoothly (`frozen_loss: pass`, `step_gaps: 0`). Root cause: Marin uses auxiliary-loss-free MoE load balancing (`grad/norm/stacked_blocks.N.mlp.router_bias`), whose gradient norm is legitimately `0.0` at every step because router biases are updated via a non-gradient rule. `health` currently checks all `grad/norm/...` layer groups indiscriminately; excluding known non-differentiable/bias-only norms or checking whether *any* primary projection (`attn.w_o`, `mlp.w_down`) is active would eliminate this false positive.
3. **12-Deep Fork Chain Cold-Open & Health Cost (`340–511 ms` `RunDetail`, `512–726 ms` `health`)**:
   Synthetic `seed-marin` only has a 2-deep fork chain (`parent -> hero`). Real Marin's 393k-step run spans **12 consecutive W&B runs** (`24` segment files), making the first uncached `GET /runs/{run}` take `511 ms` (opening 24 sidecars + folding 4,373 metrics) and `--no-cache` `health` take `512.8 ms` (vs `12.9 ms` cached). Parallelizing sidecar opens across lineage links and caching per-segment metric summaries would cut cold `RunDetail` latency substantially.
4. **Mixed `f32`/`f64` Precision Disables Segment-Level `f32` Packing**:
   In real Marin (`hero-mix-996f4891-step108k`), `3,566` of `3,718` scalar columns are `f32`-exact while `152` columns (`mixture/weight/*`, `throughput/tokens_per_second`, `moe/sender_drop_fraction`) require full `f64` precision. Because `trk` sets `Float32` vs `Float64` at segment granularity, preserving exact `f64` parity disables `single = true`. Fortunately, `BYTE_STREAM_SPLIT` + `Zstd(1)` collapses the 4 trailing zero mantissa bytes of `f32`-exact values inside `f64`, achieving **3.75 bytes/row** on disk anyway!
5. **Short Fork Segments Fall Below `MIN_TILED = 4096` (`mixed` Read Path)**:
   Short operational segments (`hero-mix-996f4891-step108k`: 982 rows; `hero-lce-global184-step390k`: 3,240 rows) sit below `MIN_TILED`, causing 48-layer heatmaps over the stitched lineage to execute on the `mixed` path (`29.02 ms` `--no-cache` vs `0.84 ms` warm cached) rather than pure `pyramid_writer`.
6. **127k Catalog Memory (`9.83 GiB` Import RSS), Cold Startup (`4.03 s`), and Unindexed Text Search (`27.11 ms`)**:
   Real Marin's `marin` project contains 127,081 runs with heterogeneous configs and hundreds of eval keys per run (up to 1.5 MiB/run in raw W&B JSON). While numeric filter/sort stays sub-millisecond (`0.69 ms` p50), Mode 1 (`--mode file`) takes `4.03 s` to deserialize the `545.8 MiB` catalog snapshot on startup, peaks at `9.83 GiB` RSS during bulk import, and substring text search (`scaling`) scans all 127k strings linearly (`27.11 ms` p50, uncached). Adding a trigram/inverted index or result caching for `/runs/columns` text searches and streaming catalog snapshots would improve 100k+ catalog ergonomics.
7. **Zero IEEE `NaN`s in Real W&B Parquet Exports + 63,613 Real Spikes**:
   Across all 397.7M scalar rows of the 14 Marin hero runs, raw W&B `wandb-history` Parquet exports contained **0 IEEE `NaN` values** (diverged/failed steps were either omitted as Parquet `NULL` or rolled back before logging; `hero-ctx65k-step372k`'s final summary logged `train/loss = 0`). Meanwhile, `trk`'s anomaly detector surfaced **63,613 spikes**, peaking at `35,772,804` in `moe/dropped_assignments` at step `108,000` — the exact step of the second data mixture swap (`hero-mix-996f4891-step108k`).

---

## Reproducing These Benchmarks

```bash
# 1. Build release binary
cargo build --release -p trk-cli

# 2. Download datasets into ~/.cache/trk-datasets/marin (outside git)
python3 benchmarks/marin/fetch_marin_datasets.py --tier s          # ~140 MiB (fast validation)
python3 benchmarks/marin/fetch_marin_datasets.py --tier m          # ~2.5 GiB (+ ctx65k & step390k forks)
python3 benchmarks/marin/fetch_marin_datasets.py --tier l          # ~37.1 GiB + full 127k catalog

# 3. Run DuckDB ground-truth E2E parity check
uv run --with pyarrow --with duckdb python3 benchmarks/marin/verify_parity.py \
  --cache-dir ~/.cache/trk-datasets/marin

# 4. Run Rust opt-in real-data integration test
TRK_MARIN_CACHE_DIR=~/.cache/trk-datasets/marin \
  cargo test -p trk-store --test wandb_import -- --nocapture

# 5. Run full real-data ingestion, compression, query & 127k catalog benchmarks
python3 benchmarks/marin/bench_marin_real.py
```
