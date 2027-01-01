# Let the catalog authorize sample replacement

`publication.rs` shows why adding a marker to the generator alone would fall short. A new training attempt on the generated hero held an acknowledged sample after restart. The run version stayed at 1. Reseeding deleted that sample. An ordinary run carrying `sample=live` in host metadata acquired a heartbeat without its writer sending one (`crates/trk-store/src/catalog/state.rs:434–439,907–916`). Clients supply that field (`crates/trk-core/src/api.rs:286–287`).

In a shared file-mode `Store`, a user fork created during generation survived with a missing parent. Creating it earlier blocked replacement. This interleaving uses the library. File mode excludes a second CLI writer (`store.rs:149–156`), and PostgreSQL has a parent foreign key (`catalog/schema.sql:23`).

Start by rejecting unmarked replacements. Existing samples remain readable. Direct users to a fresh store, including an independent catalog for database modes. Record each generated run’s generation ID and simulated heartbeat setting privately in the catalog. Persist both through journal replay, `State::dump`, a forward PostgreSQL migration and cluster reload (`catalog/state.rs:373–398`, `catalog/pg.rs:28–29,76–110`, `cluster/mod.rs:410–428`). Treat missing legacy markers as unowned, including read-only opens. Upgrade all nodes before emitting new journal operations.

I would make generated runs read-only to clients and allow forks. Reject edits before the first WAL write, including the attempt revision bump (`store.rs:497–501`). Keep internal recounts and simulated heartbeats. Supporting editable examples would require revoking replacement eligibility before accepting a user’s first change through any write path.

Keep bulk segment writing inside `trk-store`. Move synthetic curves, traces, rollouts and benchmark scenarios into shared CLI and test tooling used by SQL and visualization tests (`crates/trk-sql/tests/sql.rs:20`, `crates/trk-viz-scene/src/session.rs:1047–1056`). Replace raw purge access through `import` with a typed operation that rechecks the exact project membership and generation inside `Catalog::write` after staging (`seed/mod.rs:535–546,611–657`, `catalog/mod.rs:118–126,394–405`). Commit replacement records and ownership together. Clean up only superseded files after success. Preserve ordinary bulk insertion (`crates/trk-store/tests/store.rs:530–553`).

Require both fork schedules to preserve the original parent after restart. Untouched six-run samples should still replace exactly six runs.
