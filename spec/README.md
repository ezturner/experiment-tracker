# Experiment tracking specification

Draft 4 (Build-Ready), 31 December 2026. `trk` is a placeholder name.

This design draws on storage and scale benchmarks and on public training configurations from Marin, AI2, Prime Intellect and TorchTitan.

The desktop and web apps share the same plotting code. Keep a full-resolution record and fetch only the detail visible at the current zoom level.

## Core Architecture Choices (Draft 4)

1. **Formal ML/RL Data Model ([data-model.md](data-model.md)):** Six data shapes, Run DAG separating `history_parent` from multi-checkpoint provenance (`weights`/`optimizer`/`dataloader`/`env_state`), explicit `ViewMode` (`Lineage` vs `Execution` vs `AllAttempts`), dual clocks (`step` + `time_ms`), deterministic layer-group folding (3,806 Marin keys → 257 groups), 48×384 MoE `FixedCounts` vectors, explicit `is_nan` + nullable `value` + dedup-before-filter MVCC semantics, and full catalog schemas + Run state machine.
2. **Tri-Modal Storage behind a Strict DAL ([storage.md](storage.md), [data-access.md](data-access.md)):**
   - **Mode 1 (`file` / in-memory):** In-memory live ring + flat binary WAL & metric-clustered Parquet files on disk (zero database daemon).
   - **Mode 2 (`local` — default):** **PostgreSQL 17+ (via Docker)** for `RunStore`/catalog + local NVMe binary group-commit WAL + metric-clustered Parquet (`BSS+Delta+Zstd1`) + dyadic pyramids + DuckDB/DataFusion SQL *(opt-in `--mode sqlite` also conforms to the same DAL)*.
   - **Mode 3 (`cluster`):** Project-sharded PostgreSQL 17+ + S3/RustFS (`get_ranges` byte-range reads) + consistent-hashed run-affinity leased nodes ([concurrency.md](concurrency.md)) + optional ClickHouse Tier 2 and Vortex/Lance format plugins.
3. **High Performance at Every Layer:**
   - Binary columnar ingest (`5.8×` smaller than JSON) + group-commit binary WAL (`37.4 M/s`, `64×` fewer fsyncs, `2.6 ms p99`).
   - Metric-clustered Parquet (`BSS+Delta+Zstd1`) + cached footers + `get_ranges` (**247× less I/O** on 1-metric zoom, **~80×** at Marin's 4,000 metrics).
   - Dyadic multi-resolution pyramid (`16..16384`) + precomputed Band tiles (`0.081 ms` at 1.26B values, `+0.006 B/val`) + `3.8 KB` live deltas.
   - In-memory columnar summary cache (`0.17 ms` over 127,114 runs) + vectorized Rust hot paths + DuckDB/DataFusion/ClickHouse SQL allocation.
4. **Single Rust Native + WASM Wireframe UI + On-Disk `rust-gpu` Shaders ([frontends.md](frontends.md), [spec/ux/](ux/README.md)):**
   - **`egui` (`eframe` + `egui_wgpu`)** renders the strict minimalist wireframe on both Native Desktop (Vulkan/Metal/DX12) and Web WASM (WebGPU + WebGL2 fallback), with understated 1px hairline chrome and rich GPU-rendered charts/heatmaps.
   - **`trk-shaders`** compiles Rust compute/render shaders on disk via **`rust-gpu` → `.spv` → `naga` → `.wgsl`** and includes a live **`GPU (rust-gpu)` ↔ `CPU (Rust/WASM)` toggle + microsecond timing HUD** so GPU compute acceleration is directly measurable.
   - **`trk-viz-data`**, **`trk-viz-scene`**, and **`trk-shaders`** remain decoupled from `egui` so `anomalyco/rune` (or React) can be mounted later with zero data/shader rewrite.
5. **Complete Operational & Wire Contracts:** Full HTTP/Binary/Arrow/SSE/MCP APIs ([api.md](api.md)), lease-fenced run-affinity concurrency & recovery ([concurrency.md](concurrency.md)), and L0→L1→L2 compaction, fork/blob ref-counted GC, backup, and secret-redaction policies ([data-management.md](data-management.md)).

## Decided

- **License:** MIT.
- **Audience:** ML researchers, frontier pretraining teams (Marin, AI2), and RL teams (Prime Intellect) self-hosting locally or on their own cloud/cluster.
- **Default local DB:** PostgreSQL 17+ via Docker (eliminating local/prod SQLite-vs-Postgres drift), alongside zero-DB flat-file/in-memory mode and scaled cluster mode behind `trk-store`.
- **UI & Shaders:** `egui` (`eframe` + `egui_wgpu`) minimalist wireframe (Native + WASM) + on-disk `rust-gpu` compute shaders with live GPU/CPU toggle & benchmark HUD.

## Spec Index

### Core Design & Contracts
- [motivation.md](motivation.md): the problem, Marin & Prime Intellect evidence, and user validation plan
- [data-model.md](data-model.md): formal data model (6 shapes, Run DAG, checkpoint provenance, catalog entities, Run state machine, NaN/MVCC rules)
- [architecture.md](architecture.md): workspace crates, tri-modal topology, 3 CI reference workloads, and split speed targets
- [storage.md](storage.md): physical formats (Parquet BSS+Delta, Vortex, Lance), byte-range reads, dyadic pyramids, databases, and SQL engines
- [data-access.md](data-access.md): `trk-store` DAL boundary, compiled conformance traits, Draft 3/4 extensions, and backend matrix
- [api.md](api.md): `/v1` HTTP, binary columnar ingest (`TRKB`), Arrow IPC query schemas, SSE deltas, presigned artifacts, SQL/MCP, and `trk-compat` mapping
- [concurrency.md](concurrency.md): run-affinity epoch leases, split-brain fencing, group-commit read-your-writes, singleflight, backpressure, and crash recovery
- [data-management.md](data-management.md): L0→L1→L2 compaction, fork & blob reference-counted GC, schema/format versioning, backup/DR, and security/secret redaction

### Clients, Compatibility, UX & Roadmap
- [Client compatibility](compatibility.md) covers scalar logging and limits of the adapter.
- [clients.md](clients.md): `trk-client` Rust core, local crash-safe WAL, and language bindings
- [frontends.md](frontends.md): `egui` + `egui_wgpu` Native/WASM UI, `rust-gpu` on-disk shader pipeline, live GPU/CPU toggle, and modular crate layering
- [ux/README.md](ux/README.md) · [ux/personas-and-scenarios.md](ux/personas-and-scenarios.md) · [ux/site-map.md](ux/site-map.md) · [ux/flows.md](ux/flows.md): wireframe design tokens, public training config coverage, 3-screen MVP layout, keyboard map, and user flows
- [roadmap.md](roadmap.md): phased build order, mandatory acceptance drills, and risks
