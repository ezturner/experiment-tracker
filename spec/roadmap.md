# Roadmap

## Available today

- The [native API](api.md) accepts scalar batches and routing counts, tracks
  attempts and rewinds, and queries a specific snapshot. Existing clients can
  use the [optional adapter](compatibility.md).
- The [three storage modes](architecture.md#storage-and-ownership) support a
  local directory, PostgreSQL with local segments, and leased cluster writers
  with object storage.
- The [desktop and browser UI](ux/README.md) includes runs, run detail, routing,
  comparison, traces and rollouts. It offers a run integrity ledger, a SQL
  drawer, CPU and GPU rendering paths, and a profiler.
- The CLI can generate sample data, run read-only SQL, serve MCP over standard
  input and output, and check a store.

## Proposed work

| Area | Next change | Evidence to collect |
| --- | --- | --- |
| Evaluation | [Checkpoint comparison](ux/wave4-research-frontier.md) with explicit score provenance | Detect regressions across domains while keeping the checkpoint and evaluation configuration visible |
| Logging | [Disk-backed client](clients.md) and Python bindings, then training library integrations | Check replay after termination, out-of-order steps and capture from multiple ranks |
| Long runs | Continue [scale tests](../benchmarks/scale/README.md) and the [continuous benchmark](../benchmarks/continuous/README.md) | Sustain 64 writers with 1,000 metrics over 100,000 steps while readers remain active |
| Cluster | Run-affinity routing, load testing during failover and multi-zone recovery | Bound recovery time and verify that acknowledged writes survive an ownership change |
| API | Streaming updates, general table queries and versioned artifacts | Verify retries, permissions and snapshot consistency before enabling each endpoint |
| Storage | Evaluate Vortex and Lance for archival and random access workloads | Compare against Parquet with the same input records and correctness checks |

Other design documents include these targets and additional backend proposals.
The [user guide](../docs/guide.md) documents what is currently runnable.

## Mandatory Acceptance Drills

| Drill | Pass condition |
| --- | --- |
| **Marin Hero handoff replay** | Inclusive fork at `390,250` (`parent_end = 390,251`), resume at `390,251` with 11 averaged weights + 1 optimizer checkpoint; cross-fork logical writer slots keep `n=64` (not `128`); no abandoned spike leaks in `Lineage`; `AllAttempts` shows dashed pre-rewind crash; `Execution` resets health counts. |
| **Fault-injection crash matrix** | Kill `trk` between WAL append, fsync, ack, Parquet upload, manifest commit, and WAL retirement. Every acknowledged batch reappears once with bit-identical SQL, charts, bands, and summaries; late corrections to sealed buckets never leak old extrema; deleting a parent with a live child fork returns `409 Conflict`. |
| **Sustained ingest + live compaction** | 64 concurrent writers + 8 concurrent dashboard readers during L0→L1 compaction. Verify p50/p95/p99 latency, bounded live-ring RSS (70% async eviction), and zero `404` reader errors during GC. |
| **GPU (`rust-gpu`) vs. CPU parity & WebGPU check** | Identical bucket indices & counts, geometry within `0.5 px`, exact `f64` CPU hover readouts, verified on both Native Vulkan/Metal and headless Chrome WebGPU. |
