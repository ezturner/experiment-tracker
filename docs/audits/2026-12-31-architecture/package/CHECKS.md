# What ran

[Open the findings](REVIEW.md) · [Rerun instructions](README.md)

## Existing checks

| Check | Result | Record |
|---|---|---|
| Rust formatting | Passed | `cargo fmt --all -- --check` returned 0 |
| Clippy workspace, all features and targets, warnings denied | Passed | [log](evidence/baseline/clippy.log) |
| Clippy UI, wasm32-unknown-unknown, warnings denied | Passed | [log](evidence/baseline/wasm.log) |
| Release workspace including required PostgreSQL and cluster tests | 321 passed, 0 failed, 0 ignored | [log](evidence/baseline/test.log) |
| Separate store-interface manifest | 5 passed | [log](evidence/baseline/interface.log) |
| Conformance rerun with `TRK_SEEDS=100..140` | 3 passed including 40 added file histories | [log](evidence/baseline/extended.log) |
| Helm 4.3.3 chart tests | 3 passed | [log](evidence/baseline/chart.log) |
| Docker image build from this checkout and example on loopback | 10 samples after restart | [log](evidence/baseline/docker2.log) |

The image used the local build cache. The example finished and the subsequent seal reported zero additional parts. This demonstrates restart and SQL visibility. R44 covers a stronger cold-read control.

## Focused checks added for this audit

These suites encode the behavior we would like to preserve or restore. A failed assertion usually records a reproduced discrepancy. Some express proposed contracts, such as the elapsed time definition, capacity policy or acceptance of an incomplete benchmark. Related checks can exercise the same cause. The counts below have no direct conversion to unique defects or incidence rates. See the individual logs for negative controls, scheduling, and fault conditions.

| Suite | Mode | Passed | Failed | Ignored | Test source |
|---|---|---:|---:|---:|---|
| [api](evidence/api.log) | primary | 1 | 5 | 0 | [Rust](reviewers/api/probe.rs) |
| [architecture](evidence/architecture.log) | primary | 2 | 5 | 0 | [Rust](reviewers/architecture/probe.rs) |
| [catalog](evidence/catalog.log) | primary | 2 | 6 | 0 | [Rust](reviewers/catalog/probe.rs) |
| [client_state](evidence/client_state.log) | primary | 1 | 8 | 0 | [Rust](reviewers/client_state/probe.rs) |
| [data_correctness](evidence/data_correctness.log) | primary | 2 | 4 | 0 | [Rust](reviewers/data_correctness/probe.rs) |
| [durability](evidence/durability.log) | primary | 5 | 6 | 0 | [Rust](reviewers/durability/probe.rs) |
| [evals](evidence/evals.log) | primary | 2 | 10 | 0 | [Rust](reviewers/evals/probe.rs) |
| [integrations](evidence/integrations.log) | primary | 2 | 7 | 0 | [Rust](reviewers/integrations/probe.rs) |
| [operations](evidence/operations.log) | primary | 2 | 3 | 0 | [Rust](reviewers/operations/probe.rs) |
| [sql](evidence/sql.log) | primary | 1 | 8 | 0 | [Rust](reviewers/sql/probe.rs) |
| [store](evidence/store.log) | primary + cluster | 0 | 10 | 0 | [Rust](reviewers/store/probe.rs) |
| [ui](evidence/ui.log) | primary | 0 | 11 | 0 | [Rust](reviewers/ui/probe.rs) |
| [boundary](evidence/boundary.log) | extra | 0 | 3 | 0 | [Rust](reviewers/api/boundary.rs) |
| [budget](evidence/budget.log) | extra | 0 | 2 | 0 | [Rust](reviewers/sql/budget.rs) |
| [canary](evidence/canary.log) | extra | 2 | 0 | 0 | [Rust](reviewers/operations/rollout.rs) |
| [compare](evidence/compare.log) | extra | 1 | 3 | 0 | [Rust](reviewers/evals/peer.rs) |
| [descendant](evidence/descendant.log) | extra | 0 | 1 | 0 | [Rust](reviewers/api/descendant.rs) |
| [endpoint](evidence/endpoint.log) | extra | 1 | 0 | 0 | [Rust](reviewers/evals/endpoint.rs) |
| [handoff](evidence/handoff.log) | extra | 1 | 1 | 0 | [Rust](reviewers/integrations/handoff.rs) |
| [identity](evidence/identity.log) | extra | 2 | 2 | 0 | [Rust](reviewers/integrations/identity.rs) |
| [ordering](evidence/ordering.log) | extra | 0 | 1 | 0 | [Rust](reviewers/client_state/ordering.rs) |
| [ownership](evidence/ownership.log) | extra | 0 | 3 | 0 | [Rust](reviewers/data_correctness/ownership.rs) |
| [parity](evidence/parity.log) | extra | 0 | 1 | 0 | [Rust](reviewers/store/parity.rs) |
| [provider](evidence/provider.log) | extra | 1 | 0 | 0 | [Rust](reviewers/sql/provider.rs) |
| [publication](evidence/publication.log) | extra | 2 | 3 | 0 | [Rust](reviewers/catalog/publication.rs) |
| [recount](evidence/recount.log) | extra | 0 | 1 | 0 | [Rust](reviewers/operations/recount.rs) |
| [slots](evidence/slots.log) | extra | 0 | 1 | 0 | [Rust](reviewers/ui/slots.rs) |
| [transcripts](evidence/transcripts.log) | extra | 0 | 4 | 0 | [Rust](reviewers/client_state/rollout.rs) |
| [upgrade](evidence/upgrade.log) | extra | 2 | 2 | 0 | [Rust](reviewers/durability/upgrade.rs) |
| **Total** | Rust audit checks | **32** | **111** | **0** | |

The counts exclude imported tests filtered out by the runner. The two additional Python experiments were the [dependency graph model](evidence/dependencies.log) and the [benchmark negative control](evidence/benchmark.log). The second intentionally fails when the workload validator accepts the fixture.

The audit used isolated temporary data. Timing is specific to this machine and to the injected conditions. The log paths are shortened relative to the checkout. No running deployment, production dataset, physical GPU, browser, live Kubernetes cluster, or non-Linux native build was evaluated.
