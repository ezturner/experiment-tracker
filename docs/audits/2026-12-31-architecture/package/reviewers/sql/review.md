# SQL correctness and resource ownership

The standalone tests in `probe.rs` link the release libraries at `0af86bf` and use disposable file stores. HTTP tests call the real router in process. [`sql.log`](../../evidence/sql.log) records one run. Eight assertions expose defects and one tests an isolation strategy. All source paths below start in `crates/`.

## 1. Overlapping queries can answer for a different run

One synchronized run returned the wrong values in **9 of 128** calls through a shared `Sql`, versus zero with separate engines. The HTTP test varied both SQL and run. Twelve of 128 responses were wrong. One HTTP 200 paired alpha's snapshot 2 with beta's count of three and first metric, `beta_1`. Scheduling affects the counts. Production incidence is unknown.

`trk-sql/src/lib.rs:150–153,167–169,183,216–218` clones session state and registers each request's tables as `trk` in one shared catalog list. Another registration before planning can change table resolution. Snapshot metadata stays local. The server shares an engine (`trk-server/src/lib.rs:86`), as can concurrent MCP and desktop calls (`trk-mcp/src/source.rs:47–60`, `trk-viz-data/src/local.rs:62–68`). The CLI creates one per command (`trk-cli/src/query.rs:52`).

Install a fresh `MemoryCatalogProviderList` on each context before registration. The deterministic control registers both contexts before lookup and checks that each retains its catalog while sharing the same limited memory pool. Existing concurrency coverage checks only row count for one run (`trk-sql/tests/sql.rs:195–202`).

## 2. A snapshot cannot replay a join with live tables

The guide promises one snapshot across five tables (`../docs/guide.md:67–80`). Repeating a join at snapshot 2 after replacing an episode and editing the run changed reward from 0 to 1 and group from original to changed. The metric sample count stayed one. A runs-only query also echoed snapshot 3 when the head was 2.

`trk-sql/src/tables.rs:77–102,115–124` reads current project summaries and keys rollouts by current files (`trk-store/src/tables.rs:497–506,780–796`). Validate explicit pins. Identify live inputs in results and update the drawer that automatically sends pins (`trk-viz-scene/src/session.rs:368–395`). Full replay needs versioned summaries and file manifests. Test the join before and after corrections with warm and fresh engines.

## 3. Small answers can exceed the default 64 MiB limit

On 127,114 synthetic runs, `SELECT * FROM runs LIMIT 10000` failed. Raising only the byte ceiling produced a 1,425,880-byte Arrow batch. The source and one 2,048-row slice each reported 21,691,376 bytes. `trk-sql/src/lib.rs:208–212,228–247,257–275` sums retained capacity repeatedly before concatenation. Bound compacted output incrementally, including offsets and validity. Test shared slices and a genuinely oversized answer.

## 4. Cold reads escape the query timer

`trk-sql/src/lib.rs:156–181` starts timing after input loading. Even a one-step `LIMIT 1` loads every visible rollout file on a cold cache (`trk-sql/src/tables.rs:250–266`, `trk-store/src/tables.rs:675–685,780–786`). With the only blocking worker deliberately occupied, a 50 ms query succeeded after 751 ms, beyond its 500 ms grace. The warm control took under 1 ms. This tests deadline coverage under imposed contention. Start one deadline at slot acquisition and retain the slot until outstanding reads exit. Test cancellation during the delay.

## 5. JSON silently drops duplicate column names

`SELECT runs.name, metrics.name FROM runs CROSS JOIN metrics` returned both values in Arrow. HTTP 200 listed both columns but retained only the second value in each row. Object keys collide in `trk-core/src/table.rs:123–126`, used by `trk-server/src/routes.rs:611–615` and `trk-cli/src/query.rs:56`. Require aliases for duplicate JSON names or derive unique keys consistently for columns and rows. Test duplicate names, explicit aliases and suffix collisions. MCP already uses positional values (`trk-mcp/src/tools/sql.rs:36–44`).
