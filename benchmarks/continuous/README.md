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
3. Executes `verify_gpu` on the local hardware GPU (RTX 5070 Ti) to verify exact bit/pixel parity (`0/255` RGBA, `0.00e0` decimation) and measure native `rust-gpu` vs CPU kernel speedups.
4. Persists a timestamped JSON snapshot in `history/` tagged with the active git branch and commit SHA.

## MVP Baseline (`200ec06`, Postgres 17 + 76.6M-row Marin 535B + 10,005 runs)

| Workload | Rows | Bytes | Cold (ms) | Warm p50 (ms) | Server p50 (µs) | Engine Path |
| --- | ---: | ---: | ---: | ---: | ---: | --- |
| `runs_columns_10k_all` | 10,000 | 543,498 | 7.13 | 2.75 | 1,964 | `cache` |
| `runs_columns_filtered_sorted` | 1,767 | 95,178 | 0.83 | 0.69 | 402 | `cache` |
| `hero_bands_overview_6x` | 4,039 | 61,738 | 60.11 | 0.97 | 56 | `pyramid_band` |
| `hero_bands_all_attempts` | 1,560 | 33,698 | 6.07 | 0.47 | 29 | `pyramid_band` |
| `hero_heatmap_48_layers` | 18,480 | 141,114 | 13.86 | 6.64 | 5,130 | `pyramid_writer` |
| `hero_routing_sum_48x384` | 18,432 | 91,906 | 18.21 | 5.47 | 3,833 | `pyramid_writer` |
| `hero_find_anomalies` | 17 | 1,938 | 384.54 | 1.11 | 49 | `byte_range_exact` |

### Hardware `rust-gpu` Compute Verification (RTX 5070 Ti, Vulkan)
- `decimate_buckets_cs` (`16,384 -> 1,024`): `max_err = 0.00e0` | CPU `34.5 µs` | GPU `28.1 µs`
- `band_vertex_gen_cs` (`1,024` buckets, smooth=5): `max_err = 1.19e-7` | CPU `4.8 µs` | GPU `12.7 µs`
- `heatmap_quantize_cs` (`48×384 = 18,432` cells): `max_rgba_diff = 0/255` | CPU `166.8 µs` | GPU `16.9 µs` (**9.9×–14.3×**)
- **Browser WebGPU 100-frame A/B sweep (`Shift+P`):** `38.2 µs` GPU (`rust-gpu`) vs `475.0 µs` CPU (`Rust/WASM`) (**12.4×–14.0× speedup**, `120 fps`, `<5 µs` idle upload)
