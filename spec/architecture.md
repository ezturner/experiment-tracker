# Architecture

The `trk` binary hosts the HTTP server, runs local queries and provides a
read-only MCP interface. The `trk-ui` application uses the same visualization
code on desktop and in the browser.

```text
Training process ── HTTP /v1 ──┐
Optional client adapter ───────┤
                               ▼
                           trk-server ───── trk-sql
                               │               │
                               ▼               ▼
Desktop directory mode ─── trk-store ◄──── trk mcp / trk query
                               │
                      catalog and segments
```

## Workspace crates

| Crate | Responsibility |
| --- | --- |
| `trk-core` | [Data model](data-model.md), binary frames, Arrow schemas, filters and wire types |
| `trk-store` | Catalog, write-ahead log, segments, range queries, summaries and sample generation |
| `trk-server` | [HTTP endpoints](api.md), access control, cached responses and optional web assets |
| `trk-compat` | [Optional client interface](compatibility.md) in the separate `compat/` directory |
| `trk-sql` | Read-only DataFusion queries over a snapshot |
| `trk-mcp` | Read-only agent tools over standard input and output |
| `trk-cli` | `serve`, `query`, `mcp`, `bench` and `store` commands |
| `trk-viz-data` | Fetch and decode Arrow, read a local store and filter runs |
| `trk-viz-scene` | Track chart state, shared viewports, comparisons and deep links |
| `trk-shaders` | Shader assets, buffer layouts and CPU implementations of the compute kernels |
| `trk-ui` | Desktop and WebAssembly frontends built with egui and wgpu |

## Storage and ownership

All callers use the [data access layer](data-access.md). The storage mode
determines where the catalog and sealed files live.

| Mode | Catalog | Sealed data | Writer |
| --- | --- | --- | --- |
| `file` | Local files | Local disk | One process |
| `local` (default) | PostgreSQL | Local disk | One process |
| `cluster` | PostgreSQL | S3-compatible storage | One lease holder per run |

In cluster mode, send writes for a run to one node. A non-owner returns HTTP
503 with `Retry-After`. A new lease increments the epoch, fencing the old
owner out of later commits. See [concurrency](concurrency.md) for the design
and the [cluster guide](../docs/guide.md#run-a-cluster) for current limits.

## Read and write paths

- Register the run, attempt and writer before sending batches. A sequence number
  identifies a retry. A write receipt gives the snapshot for a subsequent read.
- The store groups durable writes, keeps the live tail in memory and seals
  older values into metric-clustered Parquet segments. Precomputed buckets
  preserve extrema as the chart zooms out.
- A dashboard loads bands across writers and fetches exact rows on demand.
  The client polls for changes to the visible range. Arrow IPC carries the
  results to both frontends.
- The [storage benchmarks](../benchmarks/storage/README.md) compare layouts,
  byte-range reads, concurrency and write latency.

## Reference workloads

Measure the following workloads separately. Each stresses a different part of the system.

| Workload | Shape | Source |
| --- | --- | --- |
| **W1. Marin 535B pretraining** | 3,806 scalar metrics in 257 groups + 48 × 384 MoE routing histograms (7.25B counts) over 393,216 steps, 12 rewinds + 1 multi-checkpoint fork; project with 127,114 runs | [Marin public runs](motivation.md#what-marins-runs-show) |
| **W2. Cluster hardware telemetry** | 176 hosts × 140 sensors (24,640 time-keyed series) over 11 weeks, aligned to training steps | Marin cluster topology |
| **W3. Wide multi-rank stress** | 64 ranks × 1,000 metrics × 100,000 steps (6.4B values) for reference dashboard; 704 GPUs × 4,000 metrics (2.8M live series) for live-tail stress; 704 GPUs × 19,200 events (13.5M events) for one traced step | Flight recorder bar + Marin GPU count |

The benchmark suite models realistic full-entropy ML float distributions (noisy `f32` curves, high-entropy `f64` schedules, decimal hardware, sparse steps, explicit NaNs, and planted spikes) rather than easily compressible synthetic patterns.

## Speed targets

Server, wire, and browser budgets are measured separately so network transfer never masks server regressions. The early prototype measurements below inform the design. Recheck them on the target hardware.

| Metric | Target | Measured so far |
| --- | ---: | --- |
| **Client** `log()` time for 1,000 metrics (buffered WAL) | ≤ 0.15 ms | `1.8 µs` raw 4 KB WAL append; `0.13 ms` logging prototype |
| **Client** steps lost after `kill -9` | 0 | `0` across repeated `kill -9` WAL tests |
| **Storage** disk per scalar value (all 7 columns, realistic ML noise) | ≤ 5.5 B *(Parquet)* / ≤ 4.5 B *(Vortex)* | `5.31 B` Parquet `BSS+Delta+Zstd1` (`4.75 B` native `f32`); `4.08 B` Vortex Compact |
| **Server** durable live write ack (64 concurrent writers × 1k metrics) | ≤ 10 ms p95 *(local)* / ≤ 60 ms *(cloud GC)* | `1.54 ms p50 / 2.59 ms p95` (`37.4 M/s`) for group commit alone, in a [prototype](../benchmarks/storage/README.md#52-bench-4-results-binary-group-commit-wal--live-ring-buffer--singleflight) without HTTP or receipts |
| **Server** 50-chart band overview (whole 393k-step Marin run, 1.26B values) | ≤ 10 ms p95 | `0.081 ms p50 / 0.139 ms p95` precomputed dyadic band pyramid; `10.4 ms` custom rank subset |
| **Server** 50-chart live dashboard under 64 concurrent writers + 8 readers | ≤ 15 ms p95 | `0.57 ms p50 / 0.98 ms p95` inside the same prototype, without HTTP |
| **Server** 1-metric zoom (exact byte-range out of 500 metrics × 64 writers) | ≤ 10 ms p95 *(warm)* | `0.85 ms p50 / 1.32 ms p95` (`247×` less I/O than whole-file reads) |
| **Server** 127,114-run project table filter + sort (top 50) | ≤ 25 ms p95 | `0.17 ms p50 / 0.20 ms p95` in-memory columnar summary cache (`5.36 ms` indexed SQLite) |
| **Server** MoE expert routing exact range sum (48 layers × 384 experts) | ≤ 10 ms p95 | `1.17 ms` via 256-step `u64` prefix blocks (`46.3 ms` full scan) |
| **Server** 13.5M-event GPU trace flame graph (8 concurrent readers) | ≤ 200 ms p95 | `54.6 ms p50 / 65.4 ms p95` DuckDB native; `120.7 / 170.8 ms` DuckDB Parquet |
| **Wire** live incremental update (50 charts, 1 bucket delta) | ≤ 32 KB | `3.83 KB` Arrow IPC (`207 KB` Zstd for full 393k-step 50-chart band overview) |
| **Browser** first draw on localhost (50 charts) | ≤ 500 ms | `330–400 ms` bare shared-WebGL test page |
| **Browser** pan/zoom frame step & JS heap memory | ≤ 16 ms / ≤ 300 MB | `5.5 ms` / `14 MB` bare shared-WebGL page (Plotly: `6,586 ms` / `3.1 GB`) |
| **End-to-end** new value visible in open chart | ≤ 2 s | Not yet measured end-to-end with browser + SSE |
