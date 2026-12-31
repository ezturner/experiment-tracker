# Architecture

One Rust binary, `trk`, serves as the CLI, API server, cluster node, and host for the embedded `egui`/`wgpu` WASM web app (with a matching native desktop `trk-ui` binary sharing 100% of the UI, data, and `rust-gpu` shader crates). It scales cleanly across a **tri-modal storage architecture** behind one strict `trk-store` Data Access Layer (DAL).

```text
 trk-client (Rust core) ──► local disk WAL ──► [ L7 Consistent-Hash LB (cluster mode) ]
   (binary columnar frames, survives kill -9)                    │
                                                                 ▼
                                                trk node (stateful-hot / stateless-cold)
                                                 ├── Hot: Group-Commit Binary WAL + In-Memory Live Ring
                                                 │        + Singleflight + Warm NVMe/RAM Cache
                                                 ├── DAL (`trk-store` — Tri-Modal Storage):
                                                 │     Mode 1 (file):    In-Memory + Flat Binary WAL/Parquet (no DB)
                                                 │     Mode 2 (local*):  Docker PostgreSQL 17 + Local Parquet/Pyramids
                                                 │     Mode 3 (cluster): Sharded PostgreSQL + S3/RustFS (+ ClickHouse opt.)
                                                 └── Optional: `--mode sqlite` embedded DAL backend
                                                                 │
                                                                 ▼
                        trk-ui (egui + egui_wgpu + rust-gpu: Native Desktop & Web WASM) · `trk query` (SQL/MCP)
```

## Workspace crates

| Crate | Job |
| --- | --- |
| `trk-core` | Formal [data model](data-model.md), binary WAL framing, Arrow schemas, NaN/MVCC rules, and wire types |
| `trk-store` | Strict [data access layer](data-access.md) segmenting `RunStore`, `MetricStore`, `TraceStore`, `TableStore`, `BlobStore` across all tri-modal backends + vectorized Rust pyramid/summary kernels |
| `trk-client` | Linked Rust library (`PyO3`, Node/Bun, C ABI): local crash-safe WAL, hardware sampler, binary columnar uploader |
| `trk-compat` | Translate client logging requests at the HTTP boundary |
| `trk-server` | Axum `/v1` HTTP/Arrow/SSE server ([api.md](api.md)), run-affinity lease fencing ([concurrency.md](concurrency.md)), group-commit WAL, live ring buffer, singleflight, static WASM host |
| `trk-query` | Sandboxed read-only SQL engine (`trk query` & server SQL) and MCP agent interface |
| `trk-cli` | `serve`, `ui`, `sync`, `query`, `import`, `run`, `bench`, `store` |
| `trk-shaders` | On-disk `rust-gpu` (`spirv-builder` → `.spv` → `naga` → `.wgsl`) GPU compute & render shaders |
| `trk-viz-data` | Platform-agnostic Rust client data engine (`native + wasm32`): Arrow IPC/Zstd decode, delta merge, EMA/smoothing, 127k filter/sort, CPU fallback kernels |
| `trk-viz-scene` | Platform-agnostic Rust chart/heatmap viewport engine (`native + wasm32`): synced zoom, axes, hover index, GPU buffer packing |
| `trk-ui` | Minimalist wireframe UI in `egui` (`eframe` + `egui_wgpu`) for Native Desktop & Web WASM ([frontends.md](frontends.md), [spec/ux/](ux/README.md)) |

## Tri-modal storage & compute topology

Benchmarking the early scalar prototype showed that blind round-robin stateless replicas writing individual JSON batches to Postgres incur `111–206 ms p95` write latency, `1/N` cache hit rates, racing background sealers, and `175 ms p95` rebuilds under 8 concurrent readers. `trk` instead uses **stateful-hot (run-affinity), stateless-cold (object-store authoritative)** across a **tri-modal storage distribution** behind the `trk-store` DAL:

| Mode | CLI / Deployment | Routing & Compute | `RunStore` Catalog | Durable Write Path | Cold History & Caches |
| --- | --- | --- | --- | --- | --- |
| **Mode 1: In-Memory / Flat-File** (`--mode file`) | Zero-daemon local or `trk serve --mode file ./data` (also direct open in Native UI) | In-process | In-memory + atomic flat-file manifest (zero DB process) | Local NVMe **group-commit binary WAL** + live ring buffer | Local metric-clustered Parquet + dyadic pyramid files |
| **Mode 2: Local Database** (`--mode local`, **default**) | `docker compose up` (Postgres 17 + `trk`) or local `trk serve` against Docker Postgres | Loopback process | **PostgreSQL 17+** (Docker default; `--mode sqlite` opt-in embedded DAL backend) | Local NVMe **group-commit binary WAL** (`~1–3 ms` ack) + live ring buffer | Local disk metric-clustered Parquet + dyadic pyramids + DuckDB/DataFusion SQL |
| **Mode 3: Scaled Cluster** (`--mode cluster`) | 3–12 `trk` pods behind L7 consistent-hash LB (Helm chart) | **Run-affinity leased owner** ([concurrency.md](concurrency.md)) + **stateless fallback** on any pod | **Project-sharded PostgreSQL 17+** primary | **Cloud group-commit binary WAL** (8–30 ms batched binary frames to S3 Express One Zone or PG binary batch) + live ring buffer | S3/GCS metric-clustered Parquet (`get_ranges`) + dyadic pyramids + NVMe cache (+ optional ClickHouse Tier 2) |

### Why consistent-hashed run affinity with stateless fallback works

1. **Zero sticky-session data lock-in:** Every committed segment and manifest lives in PostgreSQL + object storage. If an affinity pod crashes, restarts, or scales, the LB hashes the run to another pod which immediately serves reads from PG + S3 and resumes ownership without manual failover.
2. **Eliminates database write contention:** Instead of 64–704 ranks locking a single Postgres `trk_heads` row on every step, the affinity owner coalesces all incoming batches for `8–50 ms` into **one** durable group-commit write (`64×` fewer fsyncs/commits in our benchmark, cutting p99 write latency `8×`).
3. **Sub-millisecond live dashboards:** Because writes for an active run land on its owner, the owner updates an **in-memory live ring buffer** and incremental dyadic rollups atomically on commit — serving 8 concurrent 50-chart live readers in **0.57 ms p50 / 0.98 ms p95** while 64 ranks write continuously.
4. **~100% cache locality & singleflight:** Panning/zooming a run hits the same warm NVMe/RAM segment cache and coalesces concurrent misses via singleflight so 8 readers never trigger 8 redundant S3 decodes.
5. **No racing sealers:** Only the affinity owner seals and compacts a run's tail by default; optimistic manifest versioning (PG CAS or S3 `If-None-Match` conditional PUT) still guarantees at-most-once publication if two nodes race during a rebalance.

## Wire protocol & query patterns

- **Binary columnar ingest (`/v1/.../batches`):** `trk-client` sends compact binary columnar frames or Arrow IPC (`8.0 KB` per 1,000 metrics vs `46.5 KB` JSON — **5.8× smaller**, zero `serde_json::Value` overhead). JSON remains supported for `curl`, debugging, and the `trk-compat` adapter.
- **Arrow IPC responses with lossless-`f32` compaction:** Queries return `application/vnd.apache.arrow.file`. Columns whose values round-trip bit-identically in `f32` ship as `f32` (`2.8×` smaller than the early scalar prototype's 56-byte `f64/i64` cells).
- **Bands first, drilldown on demand:** Opening a dashboard fetches **precomputed dyadic bands** (`~207 KB` Zstd for 50 charts over 393,216 steps) rather than 64 individual writer lines (`10.5 MB`). Individual lines load selectively when a user zooms or inspects an outlier rank.
- **Incremental delta updates (`since_snapshot`):** Open live dashboards subscribe or poll with `since_snapshot` and receive only modified tail buckets (**3.8 KB** per step across 50 charts) instead of re-fetching full chart payloads every 2 seconds.

## Reference workloads

CI separates three distinct real-world workloads (never conflating single-writer pretraining, host hardware, and 704-rank stress):

| Workload | Shape | Source |
| --- | --- | --- |
| **W1. Marin 535B pretraining** | 3,806 scalar metrics in 257 groups + 48 × 384 MoE routing histograms (7.25B counts) over 393,216 steps, 12 rewinds + 1 multi-checkpoint fork; project with 127,114 runs | [Marin public runs](motivation.md#what-marins-runs-show) |
| **W2. Cluster hardware telemetry** | 176 hosts × 140 sensors (24,640 time-keyed series) over 11 weeks, aligned to training steps | Marin cluster topology |
| **W3. Wide multi-rank stress** | 64 ranks × 1,000 metrics × 100,000 steps (6.4B values) for reference dashboard; 704 GPUs × 4,000 metrics (2.8M live series) for live-tail stress; 704 GPUs × 19,200 events (13.5M events) for one traced step | Flight recorder bar + Marin GPU count |

`trk bench` generates realistic full-entropy ML float distributions (noisy `f32` curves, high-entropy `f64` schedules, decimal hardware, sparse steps, explicit NaNs, and planted spikes) rather than easily compressible synthetic patterns.

## Speed targets

Server, wire, and browser budgets are measured separately so network transfer never masks server regressions. CI fails when a gate is missed.

| Metric | Target | Measured so far |
| --- | ---: | --- |
| **Client** `log()` time for 1,000 metrics (buffered WAL) | ≤ 0.15 ms | `1.8 µs` raw 4 KB WAL append; `0.13 ms` logging prototype |
| **Client** steps lost after `kill -9` | 0 | `0` across repeated `kill -9` WAL tests |
| **Storage** disk per scalar value (all 7 columns, realistic ML noise) | ≤ 5.5 B *(Parquet)* / ≤ 4.5 B *(Vortex)* | `5.31 B` Parquet `BSS+Delta+Zstd1` (`4.75 B` native `f32`); `4.08 B` Vortex Compact |
| **Server** durable live write ack (64 concurrent writers × 1k metrics) | ≤ 10 ms p95 *(local)* / ≤ 60 ms *(cloud GC)* | `1.54 ms p50 / 2.59 ms p95` local binary group-commit WAL (`37.4 M/s`) |
| **Server** 50-chart band overview (whole 393k-step Marin run, 1.26B values) | ≤ 10 ms p95 | `0.081 ms p50 / 0.139 ms p95` precomputed dyadic band pyramid; `10.4 ms` custom rank subset |
| **Server** 50-chart live dashboard under 64 concurrent writers + 8 readers | ≤ 15 ms p95 | `0.57 ms p50 / 0.98 ms p95` from live ring buffer + singleflight |
| **Server** 1-metric zoom (exact byte-range out of 500 metrics × 64 writers) | ≤ 10 ms p95 *(warm)* | `0.85 ms p50 / 1.32 ms p95` (`247×` less I/O than whole-file reads) |
| **Server** 127,114-run project table filter + sort (top 50) | ≤ 25 ms p95 | `0.17 ms p50 / 0.20 ms p95` in-memory columnar summary cache (`5.36 ms` indexed SQLite) |
| **Server** MoE expert routing exact range sum (48 layers × 384 experts) | ≤ 10 ms p95 | `1.17 ms` via 256-step `u64` prefix blocks (`46.3 ms` full scan) |
| **Server** 13.5M-event GPU trace flame graph (8 concurrent readers) | ≤ 200 ms p95 | `54.6 ms p50 / 65.4 ms p95` DuckDB native; `120.7 / 170.8 ms` DuckDB Parquet |
| **Wire** live incremental update (50 charts, 1 bucket delta) | ≤ 32 KB | `3.83 KB` Arrow IPC (`207 KB` Zstd for full 393k-step 50-chart band overview) |
| **Browser** first draw on localhost (50 charts) | ≤ 500 ms | `330–400 ms` bare shared-WebGL test page |
| **Browser** pan/zoom frame step & JS heap memory | ≤ 16 ms / ≤ 300 MB | `5.5 ms` / `14 MB` bare shared-WebGL page (Plotly: `6,586 ms` / `3.1 GB`) |
| **End-to-end** new value visible in open chart | ≤ 2 s | Not yet measured end-to-end with browser + SSE |

## Running it

| Mode | Command / manifest | Storage |
| --- | --- | --- |
| **Mode 1: Flat-file / In-Memory** | `trk serve --mode file ./data` (or open folder directly in `trk ui`) | In-memory + local binary WAL & Parquet files (zero DB daemon) |
| **Mode 2: Local Database (default)** | `docker compose up` (Postgres 17 + `trk`) | **PostgreSQL 17+ (Docker)** + local NVMe binary WAL + local Parquet/pyramids *(opt-in `--mode sqlite` also passes the same DAL tests)* |
| **Mode 3: Scaled Cluster** | Helm chart (`mode=cluster`, 3–12 pods + L7 consistent-hash ingress) | Sharded PostgreSQL 17+ primary + S3/RustFS (+ optional S3 Express WAL & ClickHouse Tier 2) |

- **Local default:** binds loopback (`127.0.0.1:8080`), requires no login.
- **Cluster / shared listener:** enforces TLS at edge, bearer tokens / user accounts, per-project RBAC, and read-only share links (finished immutable pyramid/Parquet objects are CDN-cacheable).
