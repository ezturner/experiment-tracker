# HTTP API and query lifecycle

The six tests in `probe.rs` use the release libraries with temporary file stores. Five failed on the asserted contract and one passed. [`api.log`](../../evidence/api.log) records the observations. All tests use the in-process router except the shutdown check, which uses ephemeral loopback. These results cover implemented endpoints. They make no claims about PostgreSQL or S3.

## High · An implicit rewind changes an earlier snapshot

After logging steps 0–99, I created an attempt without `resume_step` at snapshot 3, then logged step 50. A cached scan of 3 returned 100 rows and an uncached scan returned 50. The delta carried no truncation header. Applying it with the UI’s `Bands::merge` kept 100 buckets while a fresh view had 51.

`crates/trk-store/src/store.rs:581-591` reads the current minimum step. `crates/trk-store/src/lineage.rs:35-40,57-60,104-111` cuts history there and reports the change by attempt creation revision. Track inferred boundaries by the revision they take effect and compare them across polling snapshots. Extend `crates/trk-server/tests/api.rs:225-240` with the historical and merged results from `probe.rs:183`.

## High · Cached responses skip snapshot expiry

After correcting a step and compacting, the retention floor was 4. At snapshot 3, scan, health and SQL metrics all returned 200. Changing only Arrow compression produced a 410 scan. All three returned 410 after reopening. A fork protected revision 2 and revision 4 remained readable.

`crates/trk-store/src/engine/query.rs:113-120` enforces expiry during execution. `crates/trk-server/src/query.rs:86-89,167-169` and `crates/trk-store/src/store.rs:668-674,743-748` can use cached answers first. Validate the floor and protected pins in both store read entry points before lookup. Keep the execution check. Test the three responses and both controls in `probe.rs:82`.

## Medium · Cached scans can use a superseded writer ID

After I queried a fork and registered its own rank 0, both writer records designated ID 2 as canonical. The cached scan still returned ID 1. The uncached scan returned 2. The UI label helper yielded different names. The epoch stayed at 2.

`crates/trk-store/src/engine/query.rs:77-94` computes the current mapping. `crates/trk-server/src/query.rs:150-156` omits it from the cache key. Include mapping identity in both completed and in-flight keys, then check both against `WriterInfo::canonical` in `crates/trk-core/src/api.rs:405-409`. See `probe.rs:214`.

## Medium · Compressed scans retain excess buffer capacity

A 100,000-row constant loss scan encoded to 424,050 bytes. The cache charged 424,306 bytes. I confirmed the cache hit shared the original allocation, dropped the cache and measured 6,039,608 bytes of retained capacity, 14.23 times its weight. This measures buffer capacity only. Process residency depends on allocator and workload.

`crates/trk-core/src/ipc.rs:30-38` reserves uncompressed size. `crates/trk-server/src/query.rs:62-64` charges by encoded length. Trim spare capacity before caching or charge the retained capacity. Repeat `probe.rs:142` for both compression modes.

## Medium · Embedded shutdown can report success before an upload finishes

An accepted upload paused after HTTP 100 Continue. `Running::stop` returned success after 10.54 seconds. An immediate reopen failed with a lock conflict. Completing the upload then returned 200. Once the connection closed, the acknowledged row survived WAL replay.

`crates/trk-server/src/lib.rs:142-158` aborts the serving task at five seconds and returns success when its second wait expires. Drain or cancel outstanding handlers before closing storage and return an explicit timeout if that cannot finish. Assert immediate reopen and no late acknowledgement on successful shutdown in `probe.rs:286`. This observation depends on a continuing runtime. The CLI exits its runtime at `crates/trk-cli/src/main.rs:272-287`.

The cancellation control in `probe.rs:264` passed. Dropping the initiating viewer preserved the second viewer’s result, with one computation, one join and one cache hit, as described in `spec/concurrency.md:36`.
