# `trk` Continuous Benchmark & Regression Loop

These measurements were recorded before extraction. Commit identifiers in the snapshots refer to the original builds. Use the same hardware and seed size for comparisons.

## Running a Snapshot

```sh
# Local Postgres 17 + Parquet/Pyramid store
python3 benchmarks/continuous/bench_loop.py --mode local --tag snapshot

# Zero-daemon flat-file store
python3 benchmarks/continuous/bench_loop.py --mode file --tag snapshot
```

Each run:
1. Launches `target/release/trk serve --mode <mode>` on an isolated loopback port.
2. Measures **cold** and **15-iteration warm p50/p95** client wall time (`ms`), server compute time (`X-Trk-Server-Us`), payload size (`bytes`), and execution path (`X-Trk-Path`) across 7 core Marin 535B + 10,005-run workloads.
3. Executes `verify_gpu` on the local hardware GPU (RTX 5070 Ti) to verify exact bit/pixel parity (`0/255` RGBA, `0.00e0` decimation & cross-run delta) and measure native `rust-gpu` vs CPU kernel speedups.
4. Checks that it measured the intended workload: the full sample (10,000 runs, 393,216 steps), enough rows from every endpoint, a first answer from the expected path, repeats from the cache, and a passing `verify_gpu`. If not, it lists the reasons, exits with an error and saves nothing.
5. Persists a timestamped JSON snapshot in `history/` tagged with the active git branch and commit SHA.

`python3 benchmarks/continuous/test_bench_loop.py` tests these checks without a server or a GPU.

## Longitudinal Server Performance (Warm Server p50, Postgres 17 + 76.6M-Row Marin 535B + 10,005 Runs)

| Workload | Rows | MVP (`200ec06`) | Wave 1 (`a65cc20`) | Wave 2 (`5c37519`) | Wave 3 (`6c79e65`) | Gain vs MVP |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `runs_columns_filtered_sorted` | 1,767 | 402 µs | 428 µs | 393 µs | 458 µs | ~1.0× |
| `hero_bands_overview_6x` | 4,046 | 56 µs | 47 µs | 42 µs | **33 µs** | **1.7×** |
| `hero_bands_all_attempts` | 1,560 | 29 µs | 36 µs | 36 µs | **32 µs** | ~1.0× |
| `hero_heatmap_48_layers` | 18,480 | 5,130 µs | 38 µs | **30 µs** | **34 µs** | **151×** |
| `hero_routing_sum_48x384` | 18,432 | 3,833 µs | 57 µs | **40 µs** | 72 µs | **53×–96×** |
| `hero_find_anomalies` | 17 | 49 µs | 94 µs | 67 µs | **47 µs** | ~1.0× |

*(Wave 1 identified and cached the 3,806-metric catalog lookup ahead of the query cache, cutting warm heatmap & MoE routing server latency by `53×–151×`; Wave 2 cut cold 2-run Compare latency from `1,019 ms` → `151 ms` (`6.7×`) and delivered `26 ms` cold 48-layer heatmaps over live RustFS S3 `get_ranges`.)*

## Hardware `rust-gpu` Compute Verification (RTX 5070 Ti, Vulkan + Chromium WebGPU)

- **`decimate_buckets_cs` (`16,384 -> 1,024`):** `max_err = 0.00e0` | CPU `35.5 µs` | GPU `24.5 µs`
- **`band_vertex_gen_cs` (`1,024` buckets, smooth=5):** `max_err = 1.19e-7` | CPU `9.0 µs` | GPU `13.5 µs`
- **`heatmap_quantize_cs` (`48×384 = 18,432` cells):** `max_rgba_diff = 0/255` | CPU `204.9 µs` | GPU `18.0 µs` (**11.4×**)
- **`compare_delta_cs` (`16,384` buckets):** `max_err = 0.00e0` | CPU `52.6 µs` | GPU `13.7 µs` (**3.8×**)

### End-to-End UI 100-Frame A/B Sweep (`Shift+P`, Batched Pass, Honest GPU Timestamp Queries)

| Screen | Renderer | GPU (`rust-gpu`) | CPU (`Rust/WASM`) | Speedup | Idle Upload |
| --- | --- | ---: | ---: | ---: | ---: |
| `2:Run` (47,847 pts) | Native Vulkan | **9.2 µs** | 381.2 µs | **41.2×** | `<5 µs` |
| `2:Run` (47,847 pts) | Browser WebGPU | **24.8 µs** | 490.0 µs | **19.8×** | `<5 µs` |
| `4:Compare` (`compare_delta_cs`) | Native Vulkan | **22.8 µs** | 118.0 µs | **5.2×** | `<5 µs` |
| `4:Compare` (`compare_delta_cs`) | Browser WebGPU | **40.8 µs** | 140.0 µs | **3.4×–6.2×** | `<5 µs` |
