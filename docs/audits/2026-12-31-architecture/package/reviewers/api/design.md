# Which cached answers can still be served?

## Preserve the history first

`descendant.rs` sealed three generations with one step each. Hiding the middle run left the leaf readable. The next ancestor merge crossed revision 2. A warm scan still showed [0, 1, 2], while fresh and reopened scans showed [1, 2]. Cache eviction cannot recover step 0.

`crates/trk-store/src/catalog/state.rs:479-485,871-883` counts visible direct children. Keep UI visibility separate from retention. A hidden child still needs its parent's exact pin while a live descendant depends on it. Have the catalog follow hidden links and release each pin after its last dependent disappears. Use this rule for compaction (`crates/trk-store/src/engine/compact.rs:121-145`), rechecking at publication if pins could change during a merge.

## Validate once before lookup

As a small independent change, share snapshot validation across `crates/trk-store/src/store.rs:619-644,738-748`. These paths precede grouped queries, HTTP results, health and run-scoped SQL tables. Keep the engine head for unsealed writes. In `boundary.rs` it was 2 while the catalog reported 1. Read the floor under one catalog lock, checking exact pins only below that floor. Normal hits add one in-memory lookup and no segment reads (`crates/trk-store/src/catalog/mod.rs:303-304,362-363`). Keep the execution check at `crates/trk-store/src/engine/query.rs:113-120` for racing compaction.

## Key the data each consumer uses

Using the manifest version for all results would discard valid pinned hits on every seal. It misses both last-sibling deletion and writer relabeling ([`boundary.log`](../../evidence/boundary.log), `crates/trk-store/src/catalog/state.rs:232-238`). Derive canonical writer IDs once from the captured lineage graphs (`crates/trk-store/src/store.rs:581-599`, `crates/trk-store/src/engine/query.rs:77-94`). Share that mapping with execution and writer-sensitive cache keys, including in-flight work. Keep compression in HTTP and label identity in SQL anomalies alongside the existing independent rollout version (`crates/trk-sql/src/tables.rs:91-106,162-164,206`).

Require all three steps after reopen, 410 for expired history after the last pin disappears, and a new writer label on the next anomalies query. Preserve the valid pinned hit, zero extra range reads and one computation for 64 identical requests in `crates/trk-server/tests/api.rs:300-328,542-555`.
