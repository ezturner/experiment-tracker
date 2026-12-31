# Experiment Tracker specification

The tracker keeps the full history of a training job, including steps later
abandoned on a restart. It serves summaries for fast navigation and exact rows
for checking the underlying values.

These documents combine the original design with proposals for future work.
For commands that work today, see the [user guide](../docs/guide.md). The
[roadmap](roadmap.md) separates the current implementation from planned features.

## Follow a sample

1. A writer sends a metric for a particular run, attempt and step. The
   [data model](data-model.md) defines identities, counters, checkpoints and
   the rules for missing and non-finite values.
2. The [HTTP API](api.md) accepts JSON, binary batches or Arrow. The
   [compatibility layer](compatibility.md) handles an existing client protocol.
   The [client design](clients.md) describes a proposed disk-backed SDK.
3. The store acknowledges a write and tracks which snapshot includes it.
   [Data access](data-access.md), [storage](storage.md), [concurrency](concurrency.md)
   and [data management](data-management.md) describe the contracts, files,
   recovery and retention policies.
4. The UI requests a range of steps, then fetches more detail on zoom.
   [Frontends](frontends.md) and [UX](ux/README.md) cover rendering, navigation
   and the six diagnostic screens. [Adaptive dispatch](adaptive-dispatch.md)
   records the CPU and GPU experiments behind the compute policy.

## Design evidence

- [Motivation](motivation.md) describes public training workloads and open questions.
- [Architecture](architecture.md) maps the Rust crates, deployment modes and
  reference workloads.
- [Benchmarks](../benchmarks/README.md) includes the measurement programs and
  historical results. Performance targets in the design are workload-specific.
- The [interface check](../tools/store-interface/README.md) compiles the original
  trait examples from the data access draft. Production conformance tests live
  in [the storage crate](../crates/trk-store/tests/conformance.rs).
