# Roadmap

Each milestone ends with runnable software and concrete verification drills.

## Generous MVP Build Scope (Steady Stable State — `main`)

Before opening the research-expansion branch, the MVP delivers a smooth, high-performance end-to-end slice across **ingestion, tri-modal storage, GPU/CPU rendering, and all 3 minimalist wireframe screens**:

- **Tri-modal DAL (`trk-store`):**
  - **Mode 1 (`--mode file`):** In-memory live ring + flat-file binary WAL + append-only `catalog.log`/`CURRENT` + metric-clustered Parquet (`BSS+Delta+Zstd1`) + dyadic pyramids (zero DB daemon).
  - **Mode 2 (`--mode local`, default):** Containerized **PostgreSQL 17** (`docker-compose.yml`, host `trk` on loopback) for `RunStore`/catalog + shared local binary WAL/Parquet/pyramid engine.
  - **Mode 3 (`--mode cluster` trait-ready):** Storage adapter boundary cleanly segmented behind `trk-store` (S3/RustFS + leases wired in Step 2/5).
- **Server & Ingest (`trk-server`, `trk-compat`):**
  - `/v1` HTTP + aligned binary columnar (`TRKB`) + JSON ingest + Arrow IPC (`LZ4` / uncompressed for WASM) + `since_snapshot` polling.
  - Full run/attempt/writer/metric/schema-placement registration endpoints, idempotency receipts, WAL recovery, snapshot-safe L0→L1 compaction, bounded ring + async backpressure, dry-run GC.
  - The logging adapter handles run setup and retries of overlapping history lines.
- **Rich Sample Seeder (`trk bench seed-marin`):** Generates a Marin 535B-shaped dataset (stitched fork@`390,250` with 11 averaged checkpoints, rewind@`352,321` with abandoned pre-rewind divergence crash, 64 ranks with outlier `rank 7`, 257 folded layer groups with exploding `L31`, 48×384 MoE routing counts across placement changes, planted NaNs & spikes, plus 10,000 filterable runs).
- **Minimalist Wireframe UI (`trk-ui` in `egui` + `egui_wgpu`) — Native Desktop & Web WASM:**
  - **Screen 1:** Virtualized 10k-run table with `< 1 ms` columnar filter/sort & summary provenance (`lst`/`sum`/`ckpt`).
  - **Screen 2:** Run Diagnostic Oscilloscope (6 curated overview panels with spike-preserving 64-rank bands, `Lineage | Execution | AllAttempts` toggle with dashed pre-rewind ghosts, `b` top-5 outlier rank drilldown, docked 48-layer Viridis/Inferno heatmap).
  - **Screen 3:** Interactive 48×384 MoE Routing Imbalance Inspector + clickable Spike/NaN jump table.
- **On-Disk `rust-gpu` Compute Shaders (`shaders/trk-gpu-kernels` + `trk-shaders`) & Live Toggle:**
  - Excluded SPIR-V guest crate built via the [shader builder](../shaders/build-shaders/) against `../rust-gpu` (`v0.11.0`, `nightly-2026-09-25`) → `.spv` → `naga` (`Capabilities::empty()`) → checked-in `.wgsl`.
  - Live `g` toggle switching **GPU (`rust-gpu` compute)** ↔ **CPU (`Rust/WASM` reference)** over identical render pipelines + honest microsecond timing HUD & 100-frame A/B sweep.

---

## Full Phased Roadmap

| Step | Build | Done when (acceptance criteria) |
| --- | --- | --- |
| **0. Foundations & Spec Lock** | Draft 4.1 specs (`spec/` + `spec/ux/`), `trk-shaders` `rust-gpu` → `naga` → WGSL smoke kernel verified natively & in Chrome WebGPU, `trk-store` DAL conformance tests | One `rust-gpu` compute shader runs natively and in Chrome WebGPU; `trk store check` passes across `file` and `local` Postgres backends |
| **1. Steady-State MVP (`main`)** | Tri-modal DAL (`file` + Docker PG 17 `local`), `/v1` + `TRKB` + scalar `trk-compat`, `seed-marin`, 3-screen `egui`/`egui_wgpu` wireframe (Native + WASM), GPU/CPU toggle + A/B HUD | All MVP drills pass: `kill -9` crash matrix, retry & late-correction after seal, fork/rewind oracle parity, Native & WASM builds verified in live browser + Mara UX visual audit |
| **2. Traces, SQL and RL** | `TraceStore` (13.5M-event GPU flame graphs + Perfetto), `TableStore` (Parquet/Lance RL rollouts), sandboxed `trk query` SQL (DuckDB/DataFusion) & MCP, Compare screen (Screen 4), SSE streaming | Hugging Face Trainer, PyTorch Lightning, `prime-rl`, and Marin Levanter capture replay pass end-to-end; 13.5M flame graph `<= 200 ms` at 8 readers |
| **3. Native Client & Frontier Scale** | `trk-client` PyO3 Python SDK (`every_rank=True`, `out_of_order=True`, `1.8 µs` disk-first WAL), Levanter plugin, WebGL2 certification, full 6.4B-value sustained soak | Zero steps lost across repeated `kill -9` client tests; all [speed targets](architecture.md#speed-targets) met under sustained 64-rank writes + live compaction |
| **4. Team Clusters & Tier-2 Scale** | Mode 3 (`cluster`): consistent-hashed run-affinity pods with PG epoch leases ([concurrency.md](concurrency.md)), `cloud_group_commit` WAL (S3 Express / PG batch), cold S3 `get_ranges` + NVMe cache, RBAC/share links, L2 archiving, optional ClickHouse Tier 2 & Vortex Compact format plugin | Multi-pod failover drill passes; 8-reader + long-SQL concurrency validated on real S3; optional Rune UI evaluation over unchanged `trk-viz-*` crates |

**Continuous research track (on `research-expansion`):** Automated benchmark & research loops exploring Vortex 1.0 promotion, Lance RL rollout indexing, GPU-accelerated EMA/FFT anomaly detection, and run-trust verification ("can I trust this run?" — silent-bug detection, locked eval checks, seed-noise significance).

## Mandatory Acceptance Drills

| Drill | Pass condition |
| --- | --- |
| **Marin Hero handoff replay** | Inclusive fork at `390,250` (`parent_end = 390,251`), resume at `390,251` with 11 averaged weights + 1 optimizer checkpoint; cross-fork logical writer slots keep `n=64` (not `128`); no abandoned spike leaks in `Lineage`; `AllAttempts` shows dashed pre-rewind crash; `Execution` resets health counts. |
| **Fault-injection crash matrix** | Kill `trk` between WAL append, fsync, ack, Parquet upload, manifest commit, and WAL retirement. Every acknowledged batch reappears once with bit-identical SQL, charts, bands, and summaries; late corrections to sealed buckets never leak old extrema; deleting a parent with a live child fork returns `409 Conflict`. |
| **Sustained ingest + live compaction** | 64 concurrent writers + 8 concurrent dashboard readers during L0→L1 compaction. Verify p50/p95/p99 latency, bounded live-ring RSS (70% async eviction), and zero `404` reader errors during GC. |
| **GPU (`rust-gpu`) vs. CPU parity & WebGPU check** | Identical bucket indices & counts, geometry within `0.5 px`, exact `f64` CPU hover readouts, verified on both Native Vulkan/Metal and headless Chrome WebGPU. |
