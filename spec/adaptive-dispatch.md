# Heterogeneous Compute & Adaptive Dispatch Research (`trk`)

> These measurements informed the initial design. See the [compute router](../crates/trk-viz-scene/src/router.rs) for thresholds in use today.

Empirical synthesis of CPU (Native Rust x86-64 / WASM32) vs GPU (`rust-gpu` v0.11.0 -> SPIR-V -> `naga` WGSL -> Vulkan / WebGPU) performance measured directly on this workstation (**AMD Ryzen 9950X3D + NVIDIA GeForce RTX 5070 Ti**), plus concrete architecture for **Expansion Wave 3**.

---

## 1. Observed Performance Matrix (Measured on Real `trk` Workloads)

| Workload | Elements | Native CPU (Rust) | Native GPU (`rust-gpu` Vulkan) | Browser CPU (WASM32) | Browser GPU (`rust-gpu` WebGPU) | Winner (Native / Web) |
| --- | ---: | ---: | ---: | ---: | ---: | --- |
| `band_vertex_gen_cs` (1 panel, smooth=5) | 1,024 | **4.1 µs** | 15.1 µs | ~78 µs | **~6 µs** *(batched)* | **CPU (3.7×) / GPU (13×)** |
| `decimate_buckets_cs` (16k → 1k) | 16,384 | 25.3 µs | **20.0 µs** | ~310 µs | **~18 µs** | **GPU (1.3×) / GPU (17×)** |
| `heatmap_quantize_cs` (48×384 MoE) | 18,432 | 166.8–200.5 µs | **14.0–16.9 µs** | ~1,800 µs | **~34 µs** | **GPU (10–14×) / GPU (53×)** |
| Full Screen 2 A/B Sweep (6 panels + 48L heatmap) | 47,830 | 232 µs | **48 µs** | 475–480 µs | **34–38.2 µs** | **GPU (4.8×) / GPU (12.4–14.0×)** |
| Idle frame buffer upload (dirty-cached) | — | — | **<5 µs** | — | **<5 µs** | Parity |

### Key Structural Findings
1. **Dispatch Floor vs Throughput Slope:**
   - Native Vulkan compute submission has a fixed floor of `~11–14 µs` per unbatched command buffer, whereas native x86-64 Rust processes ~250 buckets/µs on a single core. Thus on **Native Desktop**, the GPU crossover point sits near **`~3,500` scalar buckets** or **`~2,000` heatmap cells** (polynomial Inferno/Viridis colormap math is ~10× heavier per element than NDC projection).
   - On **Browser WASM32**, single-threaded scalar execution lacks host AVX-512 and carries bounds/JS boundary overhead (~10–15× slower than native Rust), while WebGPU compute dispatches on the exact same RTX 5070 Ti hardware in `34–38 µs`! Thus in **WebGPU browsers**, `rust-gpu` wins across virtually *all* multi-panel workloads (`12.4×–14.0×` median speedup).
   - On **WebGL2 fallback** (no compute shaders), our zero-storage-binding render shaders (`BAND_RENDER_WGSL`, `HEATMAP_RENDER_WGSL`) seamlessly accept CPU-computed buffers (`3.25 ms` total compute, `0` console errors, `<=1/255` pixel parity).
2. **Command-Buffer Batching Dominates Small Panels:**
   - Dispatching 6 overview band panels + 1 layer heatmap inside a **single** `wgpu::CommandEncoder` compute pass amortizes the `~12 µs` Vulkan/WebGPU submission floor across all 7 panels (`48 µs` native / `38.2 µs` WebGPU for `47,830` active points = **`0.80 ns/point`**!).

---

## 2. Expansion Wave 3 — Next-Gen Compute & Storage Proposals

### A. Adaptive Heterogeneous Compute Router (`Auto | GPU | CPU` via `g`)
Upgrade the binary `GPU ↔ CPU` toggle to a 3-state selector (**`Auto [Hybrid]` | `GPU [rust-gpu]` | `CPU [Rust/WASM]`**):
- **`Auto` routing rule (calibrated during startup 5-frame micro-probe):**
  - Batched multi-panel frames (`total_work_units >= threshold`, where `heatmap_cell = 8 units`, `bucket = 1 unit`): route to **`rust-gpu` compute pass**.
  - Tiny single-panel hover/cursor updates on Native Desktop (`< 3,000 units` without heatmap dirty): route directly to **Native CPU + `write_buffer`** (`4 µs`, avoiding Vulkan command submission latency).
  - Always route `>= 48×384` MoE heatmaps, `48×512` layer heatmaps, and multi-run `compare_delta_cs` to **`rust-gpu`**.
  - Expose per-frame routing breakdown in `Shift+P` (`GPU panels / CPU panels` + 3-way A/B/C sweep: `Auto` vs `GPU` vs `CPU`).

### B. 4th `rust-gpu` Compute Kernel: `compare_delta_cs`
Move Screen 4 (`4:Compare`) cross-run delta strip & divergence scoring into our single-source `shaders/trk-gpu-kernels` crate (compiled via on-disk `rust-gpu` -> SPIR-V -> `naga` `Capabilities::empty()`):
- **Inputs:** Rebased aligned bucket arrays `run_a: &[BandBucketGpu]`, `run_b: &[BandBucketGpu]`, `CompareUniforms { n, x_min, x_span, y_abs_max, goal_dir, window_half }`.
- **Outputs:**
  1. `delta_verts: &mut [Vec4]` (`x_ndc`, `delta_ndc`, `flags`, `goal_sign` — `1.0` improvement / `-1.0` regression / `0.0` neutral) rendered directly by a WebGL2-safe delta area shader.
  2. `zscore_out: &mut [f32]` (rolling sliding-window Welch Z-score across `window_half` buckets for instant `>2σ` divergence highlighting across 16k+ buckets!).

### C. Native MCP Server (`trk mcp`) for Autonomous ML Research Agents
Expose `trk`'s snapshot-pinned read-only engine directly over stdio MCP JSON-RPC so coding agents (Claude Code, Codex, Antigravity) can inspect live training runs programmatically without scraping screenshots:
- `trk_list_runs(project, filter, sort, limit)`
- `trk_run_health(project, run, snap)` (exact Run Integrity Ledger verdict + 5 silent-failure checks)
- `trk_query_sql(project, run, sql, snap)` (sandboxed read-only DataFusion SQL over `runs`, `anomalies`, `routing`, `metrics`, `rollouts`)
- `trk_find_anomalies(project, run, kind, limit)`
- `trk_compare_runs(project, run_a, run_b, align)` (config diff + first-divergence steps + post-fork delta summary)
- `trk_trace_stragglers(project, run, step)` (slowest-rank breakdown + top straggler spans)

### D. Optional Storage Backend Plugins (From Bench 1 Findings)
- **Vortex Compact (`4.08 B/val`, `41.9 M/s` write, `10.5 ms` 1-metric zoom):** Optional cold-tier segment format behind `MetricStoreV4` for archival Marin-scale projects (`23%` smaller than Parquet BSS+Zstd1).
- **Lance v2 (`2.15 ms` random lookup, `22.8×` faster than Parquet):** Optional `RolloutStore` backend for multi-million-episode `prime-rl` / RLVR trajectory tables with fast random episode fetch + full-text/embedding search.
