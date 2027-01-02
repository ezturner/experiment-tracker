# Preserve acknowledged data across an upgrade

## Keep admission and replay compatible

The encoder and replay size check date to `1774940`. Binary uploads and persisted frames share a decoder (`crates/trk-store/src/store.rs:507-523`, `crates/trk-store/src/engine/mod.rs:282-290`). Raising its global limit would also expand public admission. Rejecting oversized requests before checking receipts would break existing retries. In `upgrade.rs`, retrying a sealed oversized batch returned its original revision 2, while a changed payload conflicted.

First, centralize byte, item and total point limits in `crates/trk-core/src/frame.rs:273-297`. Check the encoded frame for each new write after receipt lookup and before revision assignment in `crates/trk-store/src/engine/wal.rs:239-270`. Cluster commits share this function and tail reads share the decoder (`crates/trk-store/src/cluster/mod.rs:214-229,335-345`, code inspection only). Preserve the existing bytes and digest. Ship a bounded recovery decoder for previously persisted oversized v1 frames, retaining structural and integrity checks. Capture a fixture with the old binary before changing admission. Verify that the unsealed fixture recovers all 11,000 steps and its receipt, while a fresh equivalent upload returns 413 without advancing the head.

## Validate the entire store before changing it

Writable startup opens the catalog before checking the WAL (`crates/trk-store/src/store.rs:200-208,242-248`). With interior journal damage and an oversized WAL record, a failed open still shortened the journal by 207 bytes. Read-only open left it intact.

Under the writer lock, inspect the catalog and WAL together before enabling repairs. Require exactly one complete snapshot frame. An empty snapshot passed today. A legacy rotation could publish a valid snapshot before creating its journal (`crates/trk-store/src/catalog/file.rs:108-111,136-139`). If the previous journal may contain newer commits or an established store lacks its pointer, preserve all candidates, report offsets and block writes. The largest generation alone cannot establish which commits survived.

For new rotations, sync both files before switching `CURRENT` and record the previous journal’s covered offset in the pointer. Inject interruptions around journal creation, pointer rename and directory sync, including a failed retry. Reopen twice. Check each acknowledged revision and retry result against an external ledger, and require ambiguous opens to leave both logs byte-identical.
