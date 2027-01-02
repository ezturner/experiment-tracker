# Live-Streaming & Concurrent Multi-Client E2E Benchmark Results

Empirical end-to-end benchmark driving the native PyO3 spooled Python SDK (`python/`, backed by `trk-client`'s BLAKE3 WAL spool and binary `TRKB` background uploader) against a live `trk serve --mode file` release server under sustained Marin-shaped 48-layer MoE writes and concurrent multi-client dashboard reads.

## Workload & Environment

- **Host**: Linux 6.18.69 (`x86_64`, 32 vCPUs), Python 3.13.12, `target/release/trk` (`--mode file`)
- **Shape**: 48 transformer layers, 64 MoE experts/layer, **298 wide scalar metrics/step** per writer (including `grad/norm/stacked_blocks.{0..47}.mlp.router_bias = 0.0` matching real auxiliary-loss-free Marin 535B), batched 48-layer MoE `Routing` counts with periodic physical-to-logical `placement` every 5 steps, and 32-bin `Histogram` every 10 steps.
- **Concurrent Writers (5 processes, 400 steps each @ 20 ms cadence, `flush_interval = 50 ms`)**:
  - `marin-535b-live`: 2 multi-rank processes (`rank-0` leader + `rank-1` worker) joining 1 attempt via shared `client_attempt_token` (with 2 planted `NaN`s and 2 planted gradient spikes past step 256)
  - `marin-535b-fork`: live forked child (`fork_from="marin-535b-parent"`, `fork_step=99`) inheriting a 100-step parent lineage
  - `marin-ablation-1`, `marin-ablation-2`: 2 concurrent background training runs
- **Concurrent Viewers (active throughout the entire live write window)**:
  - 12 concurrent HTTP dashboard workers issuing `bands`, `heatmap`, `routing_sum`, `find` (anomaly), `health`, `fork_bands`, and `runs/columns`
  - Live `POST /v1/watch` SSE subscriber (`min_interval_ms = 50`, subscribed to `fleet` + `marin-535b-live`)
- **Crash Recovery**: separate live writer process hit with `SIGKILL` (`kill -9`) mid-stream, followed by `trk sync --finish`.

### Reproduce

```sh
cargo build --release -p trk-cli
cd python && uv venv .venv && uv pip install --python .venv/bin/python pytest maturin
VIRTUAL_ENV="$(pwd)/.venv" .venv/bin/maturin develop --release
cd ..
python/.venv/bin/python benchmarks/marin/bench_live_e2e.py \
  --layers 48 --experts 64 --steps 400 --step-ms 20 --flush-ms 50 \
  --query-workers 12 --routing-every 5 --hist-every 10
```

## Summary Metrics

### 1. Local Training-Loop Append Latency (Non-Blocking WAL Spool)

| Operation | Payload per Call | Samples | p50 (µs) | p95 (µs) | p99 (µs) | Max (µs) |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| `run.log(...)` | 298 wide scalars (+ periodic 32-bin histogram) | 2,000 | **496.1** | **745.9** | **935.5** | 1,599.5 |
| `run.log_routing(...)` | 48 layers × 64 experts (3,072 counts, 1 WAL frame) | 400 | **86.5** | **143.0** | **169.5** | 236.0 |

- **Total live ingestion**: **615,400 points** uploaded across 5 concurrent writers in **8.08 s** (**76,175 points/s**), all writers drained with `0` errors.

### 2. End-to-End Write-to-Visible Lag (`flush_interval = 50 ms`, SSE `min_interval_ms = 50 ms`)

| Stage | Samples | p50 (ms) | p95 (ms) | p99 (ms) | Max (ms) |
| --- | ---: | ---: | ---: | ---: | ---: |
| `run.log()` return → SSE `/v1/watch` `run_tick` | 133 | **39.2** | **59.5** | **60.0** | 60.2 |
| `run.log()` return → Pinned `POST /query` (`bands`) | 133 | **40.7** | **62.1** | **63.6** | 64.1 |

End-to-end visibility lag tracks the configured `50 ms` uploader flush + `50 ms` SSE coalescing window tightly, with ~1–2 ms overhead from SSE tick receipt to pinned query completion.

### 3. Concurrent Dashboard Query Latency Under Active Live Writes (12 Workers)

**113,379 HTTP queries** executed during the 8.08 s live ingestion window (**14,034 QPS**, **0 HTTP errors**, **0 `dead_layers` false positives** across 16,228 live health checks):

| Endpoint | Queries | Client p50 (ms) | Client p95 (ms) | Client p99 (ms) | Server p50 (µs) | Server p99 (µs) | Errors |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `bands` (3 curves, 512 buckets) | 16,229 | **0.91** | **2.09** | **2.79** | 19 | 473 | 0 |
| `heatmap` (48 layers, 128 buckets) | 16,225 | **1.12** | **2.43** | **3.22** | 21 | 1,387 | 0 |
| `routing_sum` (48 × 64 = 3,072 rows) | 16,227 | **0.72** | **1.75** | **2.41** | 21 | 1,038 | 0 |
| `find` (`anomaly`: NaNs + spikes) | 16,228 | **0.71** | **1.90** | **3.01** | 19 | 1,986 | 0 |
| `health` (48 layers + NaNs + spikes + loss + gaps) | 16,228 | **0.41** | **3.11** | **5.79** | 74 | 5,087 | 0 |
| `fork_bands` (stitched parent + live child) | 16,014 | **0.73** | **1.81** | **2.46** | 20 | 276 | 0 |
| `runs/columns` (fleet table) | 16,228 | **0.36** | **1.11** | **1.67** | 32 | 93 | 0 |

### 4. Integrity & Real-Marin Health Checks

- **Multi-rank attempt joining (`marin-535b-live`)**: `1` attempt, `2` writers (`rank-0`, `rank-1`), `801 / 801` `train/loss` samples, `161` routing samples per layer (`3,072` `routing_sum` rows).
- **Fork lineage (`marin-535b-fork`)**: `parent = marin-535b-parent` at `fork_step = 99`, `500 / 500` stitched lineage scan rows (`100` inherited + `400` child).
- **Health (`marin-535b-live`)**: `dead_layers = []` (`48 / 48` layers updating despite `router_bias = 0.0`), `nans = 2`, `spikes = 2`.

### 5. Mid-Stream `SIGKILL` Crash Recovery (`trk sync --finish`)

| Metric | Result |
| --- | --- |
| Scalar steps logged before `SIGKILL` (`kill -9`) | 110 |
| Visible on server before `trk sync` | 105 |
| Recovered after `trk sync --finish` | **110 / 110** (**0 lost**) |
| MoE routing steps logged before `SIGKILL` | 22 |
| Recovered after `trk sync --finish` | **22 / 22** (**0 lost**) |
| Duplicate batches on server | **0** |
| `trk sync --finish` recovery wall time | **6.46 ms** |
| Final run state | `finished` |
