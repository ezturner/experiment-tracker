# Experiment Tracker | Architecture and reliability audit

**Hold the release of `0af86bf` for shared or durable workloads.** The most urgent problems are incorrect results across concurrent queries, a successful write that can prevent restart, and three ways to discard or misattribute stored data. Each was reproduced with disposable fixtures. No production incident or frequency estimate is implied.

[47 findings as CSV](findings.csv) · [Test results](CHECKS.md) · [Replay instructions](README.md) · [Technical reviews](#technical-reviews)

This covers the whole `feat/wave4-evals-matrix` checkout, including earlier code. It does not attribute every finding to the current branch’s changes. For the evals feature itself, start with R19–R21. A score of **60 at step 3000** became **80** in both UI and MCP. Against a baseline of **70**, that changed a loss into a win. Fix that path before using the matrix for checkpoint decisions.

## Release decisions

| Priority | Count | Decision |
|---|---:|---|
| Hold | 5 | Fix or fully isolate the affected path before deploying with valuable data. |
| High | 23 | Require regressions and fixes before relying on the affected workflow. Prioritize recovery, history and decision accuracy. |
| Medium | 17 | Schedule targeted fixes for scoped failures, resource limits and missing checks. |
| Plan | 2 | Measure on supported native builds and real hardware before committing to a redesign. |

| Gate | Evidence | Temporary operating guidance |
|---|---|---|
| R01 · Concurrent SQL | 12 of 128 synchronized HTTP requests returned another run’s data with HTTP 200. | Serialize calls per shared engine or isolate engines until catalogs are request-local. |
| R02 · Write and replay | A 9.49 MB JSON batch received an acknowledgment. Its encoded record exceeded the replay limit. | Keep routing batches small. Verify restart on an isolated copy before upgrades. Preserve existing WAL files. |
| R03 · Sample data | Reseeding removed a manually created run and its Parquet file. | Use separate disposable stores for every seed operation. |
| R04 · Fork retention | A correction survived compaction but the child lost the pinned original in both storage modes. | Suspend lossy compaction and intermediate detach on forked data until pins are checked at publication. |
| R05 · Restore identity | Opening an incomplete restore reset the journal and later associated old samples with a new run. | Preserve the original. Verify the complete catalog generation on a copy before any writable open. The current checker can pass this state. |

## What the test results mean

All **321 existing workspace tests passed** with PostgreSQL and RustFS required. The interface suite, additional conformance histories, formatting, Clippy, WebAssembly Clippy, chart checks and a container restart example also passed. The new probes exercised interactions absent from those checks. Of **143 focused Rust checks**, 32 passed and 111 failed against the desired behavior. They include controls, repeated paths to the same root cause and proposed resource or metric contracts. **111 is an assertion count.** The 47 entries below group related outcomes and include two design risks.

Useful controls narrowed the causes. Separate SQL engines returned the expected rows, explicit sealing made the oversized write reopen, a preexisting pin protected the original during normal compaction, and a different group name protected the manually created run from reseeding. Independent band calculations also agreed across six zoom levels, multiple writers, corrections and compaction. Keep those checks when repairing nearby code.

## Recommended sequence

1. **Protect existing data first.** Pair R02 and R05 with R06 and R33. Validate recovery before changing write admission so existing acknowledged records remain recoverable. Test incomplete restores on byte-for-byte copies. For R03, treat ownership as recorded data and refuse to infer it from names.
2. **Isolate planning and make publication conditional.** Give each SQL query a catalog while retaining the common memory pool. Keep expensive file construction outside the catalog lock. Revalidate active pins, writer versions and covered revisions inside the lock before swapping inputs. Include R04, R07 and R12 in the same concurrency test plan. Resolve shutdown only after publication reaches a recoverable state.
3. **Give the store one definition of a read.** Have `Store::resolve` validate the head, retention floor and pins, then expose the lineage cuts, writer mapping and replacement boundary used for that read. Use the same resolution for detail, SQL, cache admission and polling. Label live-only metadata explicitly. Compare warm, cold and reopened answers after a rewind and a fork.
4. **Reuse one scoring implementation.** Compute exact checkpoint endpoints, metric goal, producing run, comparison operands and interpolation state in a shared, rendering-independent module. Let the UI and MCP consume it. Keep bands for drawing. Require copied calls, deep links and interactive views to give the same verdict even when candidates are reordered.
5. **Separate result limits from computation.** Pagination belongs at presentation boundaries. Totals and anomaly counts need complete inputs or an explicit incomplete status. Start the query budget before loading files. Keep permits until outstanding work stops. The planner and dependency experiments identify incremental changes that preserve the current command line and desktop workflows.

## Scope and confidence

Reviewed commit `0af86bf9b00a63e2780610c1eceba6b3aa914ec8` on Linux. The checkout has 284 tracked files, 160 Rust files, 61,290 Rust lines and 11 workspace packages. These counts describe the repository, not line-by-line coverage. Twelve GPT-6.3-Astra agents were launched at maximum reasoning effort. Eleven completed extended review and cross-checks. Authentication interrupted one cluster reviewer’s final response. Independent two-node probes covered the cluster findings reported here. The available agent interface provided no Fast mode selector.

The tests ran against temporary stores and local services. Some deliberately delayed notifications or workers, shortened timers, reduced budgets or injected disk errors. Counts from races are schedule-dependent. UI checks exercised real egui logic and paint output with device setup replaced. Physical GPU behavior, interactive browser and native windows, live Kubernetes, real external SDKs, other native operating systems and production workloads remain unverified. The findings describe this commit, with no product code changed.

## Findings

Each entry links to the reviewed revision, technical context and recorded observations. The priorities here supersede individual reviewers’ local rankings.

## Release holds

### R01 · Concurrent queries can return a different run

**Hold · SQL**

A shared engine returned another run’s metric names and count with the requested snapshot. The final synchronized run produced 12 wrong HTTP 200 responses in 128 calls. Separate engines produced 0 mismatches in the library control. Counts depend on scheduling.

**Next change**  
Create a new catalog list per query before registering tables. Keep the shared execution pool. Synchronize two registrations before planning in CI.

[`trk-sql/src/lib.rs:167`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/crates/trk-sql/src/lib.rs#L167) · [`trk-sql/src/lib.rs:216`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/crates/trk-sql/src/lib.rs#L216)  
[Review](reviewers/sql/review.md) · [Design](reviewers/sql/design.md) · [sql log](evidence/sql.log)

### R02 · An acknowledged batch can prevent restart

**Hold · Recovery**

An HTTP upload of 11,000 rows of 384 counts used 9,492,963 JSON bytes. It returned snapshot 2 and durable step 10,999. Unsealed restart failed because the canonical frame exceeded 16 MiB. Explicit sealing before restart passed.

**Next change**  
Apply the same encoded byte, item and point checks after duplicate lookup and before assigning a revision. Preserve a bounded recovery path for existing records.

[`trk-store/src/engine/mod.rs:282`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/crates/trk-store/src/engine/mod.rs#L282) · [`trk-store/src/engine/mod.rs:590`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/crates/trk-store/src/engine/mod.rs#L590) · [`trk-core/src/frame.rs:277`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/crates/trk-core/src/frame.rs#L277)  
[Review](reviewers/durability/review.md) · [Design](reviewers/durability/design.md) · [durability log](evidence/durability.log) · [upgrade log](evidence/upgrade.log)

### R03 · Sample generation can delete genuine training data

**Hold · Storage**

A manually created and sealed east/lr-sweep-00008 run in group lr-sweep disappeared on reseeding, including the Parquet file. Changing only the group protected it. Real appends to an existing sample also disappeared on reseed.

**Next change**  
Use a separate disposable store for sample generation. Replace only catalog-owned, unchanged examples. Recheck ownership, revisions and dependent forks at publication.

[`trk-store/src/seed/mod.rs:535`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/crates/trk-store/src/seed/mod.rs#L535) · [`trk-store/src/seed/mod.rs:623`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/crates/trk-store/src/seed/mod.rs#L623) · [`trk-store/src/seed/light.rs:72`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/crates/trk-store/src/seed/light.rs#L72)  
[Review](reviewers/catalog/review.md) · [Design](reviewers/catalog/design.md) · [catalog log](evidence/catalog.log) · [publication log](evidence/publication.log)

### R04 · Compaction can discard a fork’s pinned value

**Hold · Storage**

After value 1 was corrected to 9, a fork pinned the original. A file-mode merge already in progress and a cluster owner with delayed catalog updates both committed a replacement. The reopened child returned zero rows. Detaching an intermediate run can also release a live descendant’s pin.

**Next change**  
Under the catalog lock, validate the protected intervals of all retired inputs, including indirect dependents. Reject and replan on conflicts. Keep the existing control with a pin known before the merge.

[`trk-store/src/engine/compact.rs:134`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/crates/trk-store/src/engine/compact.rs#L134) · [`trk-store/src/engine/compact.rs:178`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/crates/trk-store/src/engine/compact.rs#L178) · [`trk-store/src/catalog/state.rs:479`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/crates/trk-store/src/catalog/state.rs#L479) · [`trk-store/src/catalog/state.rs:853`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/crates/trk-store/src/catalog/state.rs#L853)  
[Review](reviewers/store/review.md) · [Design](reviewers/store/design.md) · [store log](evidence/store.log) · [catalog log](evidence/catalog.log) · [descendant log](evidence/descendant.log)

### R05 · A partial restore can reset a known file store

**Hold · Recovery**

With store.json present but catalog/CURRENT missing, the checker succeeded on zero segments. Writable open truncated a 3,285-byte journal to zero. After ID reuse and restart, three retained samples appeared under an unrelated run. Empty snapshots also passed validation.

**Next change**  
Validate identity, generation, complete snapshot and WAL together before modifying files. Refuse ambiguous initialization. A missing file must never authorize ID reuse.

[`trk-store/src/store.rs:189`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/crates/trk-store/src/store.rs#L189) · [`trk-store/src/store.rs:202`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/crates/trk-store/src/store.rs#L202) · [`trk-store/src/catalog/file.rs:62`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/crates/trk-store/src/catalog/file.rs#L62) · [`trk-store/src/catalog/file.rs:84`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/crates/trk-store/src/catalog/file.rs#L84)  
[Review](reviewers/durability/review.md) · [Design](reviewers/durability/design.md) · [durability log](evidence/durability.log) · [upgrade log](evidence/upgrade.log)

## High priority

### R06 · Interior damage is mistaken for a torn suffix

**High · Recovery**

Changing one byte in record two of three hid the intact third record. The file journal shrank from 305 to 101 bytes. The newest metric WAL saved the remainder separately but replayed only one row. Older WAL files correctly stopped startup.

**Next change**  
Keep incomplete-final-write recovery. Stop before truncation on interior damage or ambiguous framing. Add three-frame fixtures to both paths.

[`trk-store/src/log.rs:46`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/crates/trk-store/src/log.rs#L46) · [`trk-store/src/log.rs:74`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/crates/trk-store/src/log.rs#L74) · [`trk-store/src/engine/wal.rs:144`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/crates/trk-store/src/engine/wal.rs#L144)  
[Review](reviewers/durability/review.md) · [Design](reviewers/durability/design.md) · [durability log](evidence/durability.log)

### R07 · A conditional patch can erase another replica’s edit

**High · Cluster**

B read v1, A saved notes at v2, then a tag-only update with expected version 2 on B committed v3 without the notes. The test held back the listener to model lag. The unconditional path can retry on version conflict.

**Next change**  
Merge under the synchronized catalog lock or compare against the exact version read. Test delayed notification and expect both fields or a conflict.

[`trk-store/src/store.rs:433`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/crates/trk-store/src/store.rs#L433) · [`trk-store/src/store.rs:450`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/crates/trk-store/src/store.rs#L450) · [`trk-store/src/catalog/mod.rs:119`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/crates/trk-store/src/catalog/mod.rs#L119)  
[Review](reviewers/store/review.md) · [Design](reviewers/store/design.md) · [store log](evidence/store.log)

### R08 · Restarts and nested forks change historical rows

**High · Snapshots**

A restart without a declared step followed by a new point at 50 cut an older 100-row snapshot and its child to 50. The delta reported no cutoff. Separately, forking at 79 then 49 inherited 80 rows instead of 50.

**Next change**  
Track the revision at which a boundary becomes effective, compute it at each pin and propagate the earliest applicable cutoff. Verify polling against a clean scan after restart.

[`trk-store/src/store.rs:581`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/crates/trk-store/src/store.rs#L581) · [`trk-store/src/store.rs:630`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/crates/trk-store/src/store.rs#L630) · [`trk-store/src/lineage.rs:35`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/crates/trk-store/src/lineage.rs#L35) · [`trk-store/src/lineage.rs:58`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/crates/trk-store/src/lineage.rs#L58)  
[Review](reviewers/catalog/review.md) · [Design](reviewers/catalog/design.md) · [store log](evidence/store.log) · [catalog log](evidence/catalog.log) · [api log](evidence/api.log)

### R09 · Historical metric metadata includes future samples

**High · Snapshots**

At snapshot 2 the scan contained one row at step 1. Cold detail and SQL metrics counted two through step 55 of a later revision, within the same attempt.

**Next change**  
Reuse full totals only for wholly visible nonoverlapping sources. Resolve winners at the requested revision for clipped and overlapping segments.

[`trk-store/src/engine/query.rs:1010`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/crates/trk-store/src/engine/query.rs#L1010) · [`trk-store/src/store.rs:737`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/crates/trk-store/src/store.rs#L737)  
[Review](reviewers/store/review.md) · [Design](reviewers/store/design.md) · [store log](evidence/store.log)

### R10 · Cache hits bypass expiry and writer changes

**High · Snapshots**

At floor 4, cached scan, health and SQL returned 200 for revision 3. A compression change or reopen produced 410. Registering a child writer also left cached scans returning ID 1 after a cold scan resolved ID 2.

**Next change**  
Check the live head, floor and surviving pins before cache lookup. Key writer-sensitive answers and in-flight work by the captured mapping and labels.

[`trk-server/src/query.rs:86`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/crates/trk-server/src/query.rs#L86) · [`trk-server/src/query.rs:150`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/crates/trk-server/src/query.rs#L150) · [`trk-store/src/engine/query.rs:113`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/crates/trk-store/src/engine/query.rs#L113)  
[Review](reviewers/api/review.md) · [Design](reviewers/api/design.md) · [api log](evidence/api.log) · [boundary log](evidence/boundary.log)

### R11 · A pinned join can mix different versions

**High · SQL**

At the same snapshot the same join changed reward from 0 to 1 and group from original to changed. A runs-only query echoed a future snapshot. The guide promises one snapshot for all five tables.

**Next change**  
Validate explicit pins. Version the project and file inputs or disclose current-only tables and reject unsupported historical reads. Test warm and cold replay.

[`trk-sql/src/tables.rs:77`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/crates/trk-sql/src/tables.rs#L77) · [`trk-sql/src/tables.rs:91`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/crates/trk-sql/src/tables.rs#L91) · [`trk-sql/src/tables.rs:115`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/crates/trk-sql/src/tables.rs#L115) · [`docs/guide.md:78`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/docs/guide.md#L78)  
[Review](reviewers/sql/review.md) · [Design](reviewers/sql/design.md) · [sql log](evidence/sql.log)

### R12 · Stopping during a seal can publish rows twice

**High · Storage**

Pausing the background worker at catalog commit and calling the server stop path produced two live parts for the same rows. Scan returned two, detail and SQL counted four. Compaction then expired an earlier snapshot. The uninterrupted control passed.

**Next change**  
Drain publication through the in-memory update. Reconcile an interrupted seal by covered revision before republishing. Assert unique parts and receipts after reopen.

[`trk-store/src/store.rs:353`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/crates/trk-store/src/store.rs#L353) · [`trk-store/src/engine/mod.rs:719`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/crates/trk-store/src/engine/mod.rs#L719) · [`trk-store/src/engine/mod.rs:970`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/crates/trk-store/src/engine/mod.rs#L970)  
[Review](reviewers/operations/review.md) · [Design](reviewers/operations/design.md) · [operations log](evidence/operations.log)

### R13 · A trace-only store accepts the wrong bucket

**High · Cluster**

A catalog with a stored trace and zero metric segments opened against separate empty buckets in both read-only and writable modes. The trace failed to load there and remained readable in the original. A local check also missed a missing trace file.

**Next change**  
Separate initial provisioning from subsequent connections. Verify binding for every manifest type, prevent reader writes and check active table objects during restore validation.

[`trk-store/src/store.rs:268`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/crates/trk-store/src/store.rs#L268) · [`trk-store/src/cluster/objects.rs:190`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/crates/trk-store/src/cluster/objects.rs#L190) · [`trk-store/src/check.rs:41`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/crates/trk-store/src/check.rs#L41)  
[Review](reviewers/operations/review.md) · [Design](reviewers/operations/design.md) · [store log](evidence/store.log) · [operations log](evidence/operations.log)

### R14 · Peer reads can block unrelated writes

**High · Cluster**

With a deliberately small 16 KiB follower budget, a detail read retained 196,608 bytes. Remote sealing, catalog sync and background maintenance did not free it. An unrelated write succeeded only after revisiting the original run.

**Next change**  
Account for reloadable peer tails separately. Evict those entries under pressure without evicting dirty owner data. Assert automatic recovery on an unrelated write.

[`trk-store/src/engine/mod.rs:384`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/crates/trk-store/src/engine/mod.rs#L384) · [`trk-store/src/engine/mod.rs:617`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/crates/trk-store/src/engine/mod.rs#L617) · [`trk-store/src/engine/mod.rs:956`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/crates/trk-store/src/engine/mod.rs#L956)  
[Review](reviewers/operations/review.md) · [Design](reviewers/operations/design.md) · [store log](evidence/store.log)

### R15 · Polling can prevent idle lease handoff

**High · Cluster**

After 72 seconds, node B accepted a control run but rejected one polled every 500 ms on A. Both attempts had no rows. The test used 15-second leases and shortened sealing to two seconds to isolate reads resetting the timestamp.

**Next change**  
Age pending revisions from the last write independently of reads. Check for concurrent appends when sealing and relinquishing an idle run.

[`trk-store/src/engine/mod.rs:366`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/crates/trk-store/src/engine/mod.rs#L366) · [`trk-store/src/engine/mod.rs:471`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/crates/trk-store/src/engine/mod.rs#L471) · [`trk-store/src/engine/mod.rs:625`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/crates/trk-store/src/engine/mod.rs#L625)  
[Review](reviewers/operations/review.md) · [Design](reviewers/operations/design.md) · [store log](evidence/store.log)

### R16 · Latest values can regress after a seal

**High · Metrics**

After sealing loss 0.25 at step 10, a backfill of 9 at step 5 replaced it in the catalog and SQL. Higher writer IDs, lower sequences and a rewind with no new loss exposed related drift. Raw history still identified the winner.

**Next change**  
Retain the winning clock, writer and sequence or recompute visible winners before publication. Include untouched metrics hidden by a rewind.

[`trk-store/src/engine/mod.rs:844`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/crates/trk-store/src/engine/mod.rs#L844) · [`trk-store/src/catalog/state.rs:920`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/crates/trk-store/src/catalog/state.rs#L920)  
[Review](reviewers/data_correctness/review.md) · [Design](reviewers/data_correctness/design.md) · [data_correctness log](evidence/data_correctness.log) · [ownership log](evidence/ownership.log)

### R17 · Diagnostic caps silently become totals

**High · Metrics**

100,001 distinct NaNs became 100,000 in health and SQL with truncated=false. Metric-ordered prefixes can also hide a later spike. At 200,001 runs, both clients missed the sole running job and SQL counted 200,000, even with a valid second page.

**Next change**  
Compute totals and top hits on complete data. Fail incomplete analytical inputs explicitly. Page UI results using a stable membership revision and show completeness.

[`trk-store/src/engine/find.rs:99`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/crates/trk-store/src/engine/find.rs#L99) · [`trk-store/src/summary.rs:273`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/crates/trk-store/src/summary.rs#L273) · [`trk-sql/src/tables.rs:124`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/crates/trk-sql/src/tables.rs#L124) · [`trk-sql/src/tables.rs:168`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/crates/trk-sql/src/tables.rs#L168)  
[Review](reviewers/architecture/review.md) · [Design](reviewers/architecture/design.md) · [store log](evidence/store.log) · [architecture log](evidence/architecture.log)

### R18 · Routing mixes histograms with expert counts

**High · Metrics**

Adding a histogram [15,75] to routing [9,1] produced four experts at 9%, 1%, 15%, 75% instead of two at 90% and 10%. Name-based UI selection preferred expert_weight_bins over a real router.

**Next change**  
Preserve schema kind and group identity through storage, summaries, SQL and UI selection. Request only routing observations and reject ambiguous layer collisions.

[`trk-sql/src/tables.rs:214`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/crates/trk-sql/src/tables.rs#L214) · [`trk-store/src/engine/routing.rs:52`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/crates/trk-store/src/engine/routing.rs#L52) · [`trk-viz-scene/src/session.rs:957`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/crates/trk-viz-scene/src/session.rs#L957)  
[Review](reviewers/data_correctness/review.md) · [Design](reviewers/data_correctness/design.md) · [data_correctness log](evidence/data_correctness.log) · [ownership log](evidence/ownership.log)

### R19 · Checkpoint lookup can reverse a verdict

**High · Evals**

For baseline 70 and a score of 60 at step 3000, both clients chose the earlier 80. A clipped final bucket was skipped. In a complete multiwriter bucket MCP’s exact fallback looked for metric_id while Scan emits metric. The UI provides no overrides.

**Next change**  
Share a checked endpoint resolver. Keep bands for curves. Test partial buckets, different writers, ties and nonfinite tails against the actual score and verdict.

[`trk-viz-scene/src/evals.rs:994`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/crates/trk-viz-scene/src/evals.rs#L994) · [`trk-mcp/src/tools/evals.rs:95`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/crates/trk-mcp/src/tools/evals.rs#L95) · [`trk-core/src/schema.rs:139`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/crates/trk-core/src/schema.rs#L139)  
[Review](reviewers/evals/review.md) · [Design](reviewers/evals/design.md) · [evals log](evidence/evals.log) · [endpoint log](evidence/endpoint.log)

### R20 · Optimization direction and drift can be wrong

**High · Evals**

An explicitly minimized Brier score rising from 0.10 to 0.20 counted as a win. When the baseline lacked a harness digest, reordering candidates flipped the same candidate’s held-out status from ok to failed.

**Next change**  
Carry the registered goal and producing run with each score. Compare known scored pairs to the chosen baseline. Expose unknown provenance, and test candidate permutations and inherited values.

[`trk-store/src/engine/query.rs:1041`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/crates/trk-store/src/engine/query.rs#L1041) · [`trk-viz-scene/src/evals.rs:383`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/crates/trk-viz-scene/src/evals.rs#L383) · [`trk-viz-scene/src/evals.rs:734`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/crates/trk-viz-scene/src/evals.rs#L734) · [`trk-viz-scene/src/evals.rs:813`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/crates/trk-viz-scene/src/evals.rs#L813)  
[Review](reviewers/evals/review.md) · [Design](reviewers/evals/design.md) · [evals log](evidence/evals.log)

### R21 · Pinned links and copied calls select other data

**High · Evals**

Screen 7 used the head at an older requested snapshot and dropped the pin on export. Copy MCP converted display steps into explicit pins, flipping one win to a loss. A previous screen’s snapshot also made a comparison fail outright.

**Next change**  
Serialize original checkpoint choices and the actual revisions used. Carry pins through detail and endpoint requests. Replay generated calls with unequal run heads.

[`trk-viz-scene/src/session/evals.rs:214`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/crates/trk-viz-scene/src/session/evals.rs#L214) · [`trk-viz-scene/src/session/evals.rs:305`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/crates/trk-viz-scene/src/session/evals.rs#L305) · [`trk-viz-scene/src/evals.rs:951`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/crates/trk-viz-scene/src/evals.rs#L951) · [`trk-ui/src/evals.rs:1075`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/crates/trk-ui/src/evals.rs#L1075)  
[Review](reviewers/evals/review.md) · [Design](reviewers/evals/design.md) · [evals log](evidence/evals.log) · [handoff log](evidence/handoff.log)

### R22 · Compare can present contradictory operands

**High · UI**

The header painted A=10, B=9, Δ=+1 for step 10. MCP separately reported A=2, B=1, Δ=+1 when interpolation would give B=3. Coarse buckets and gaps also failed.

**Next change**  
Choose the containing baseline bucket. Return its aligned operands, delta and interpolation status together. Suppress missing samples and use unrounded operands for the verdict.

[`trk-viz-scene/src/compare.rs:462`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/crates/trk-viz-scene/src/compare.rs#L462) · [`trk-viz-scene/src/compare.rs:493`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/crates/trk-viz-scene/src/compare.rs#L493) · [`trk-ui/src/compare.rs:734`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/crates/trk-ui/src/compare.rs#L734) · [`trk-mcp/src/tools/runs.rs:271`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/crates/trk-mcp/src/tools/runs.rs#L271)  
[Review](reviewers/ui/review.md) · [Design](reviewers/ui/design.md) · [ui log](evidence/ui.log) · [architecture log](evidence/architecture.log) · [compare log](evidence/compare.log)

### R23 · Valid windows and layout changes can panic

**High · UI**

Brushing between sparse expert samples or zooming an empty heatmap caused an empty-vector index. Resizing SQL at 600 points high triggered a reversed clamp on a resumed run with abandoned history.

**Next change**  
Handle loaded empty grids before ticks and hit tests. Omit the endpoint marker when fewer than 33 points remain. Test entering and leaving both states.

[`trk-ui/src/dock.rs:75`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/crates/trk-ui/src/dock.rs#L75) · [`trk-ui/src/dock.rs:203`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/crates/trk-ui/src/dock.rs#L203) · [`trk-ui/src/plot.rs:156`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/crates/trk-ui/src/plot.rs#L156)  
[Review](reviewers/ui/review.md) · [Design](reviewers/ui/design.md) · [ui log](evidence/ui.log)

### R24 · Live and pinned views can display the wrong attempt

**High · UI**

An old Lineage session kept 100 loss rows when a fresh one showed 60. Empty Exec after a restart showed 60 rows versus zero clean. A pinned All view later relabeled 40 active samples as abandoned. Some Exec drift healed after metadata refresh.

**Next change**  
Fetch details at the selected revision and replace data on scope changes. Compare the visible viewport against a fresh load across restarts on both transports.

[`trk-viz-scene/src/session.rs:480`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/crates/trk-viz-scene/src/session.rs#L480) · [`trk-viz-scene/src/session.rs:552`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/crates/trk-viz-scene/src/session.rs#L552) · [`trk-viz-data/src/series.rs:114`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/crates/trk-viz-data/src/series.rs#L114) · [`trk-viz-scene/src/panels.rs:130`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/crates/trk-viz-scene/src/panels.rs#L130)  
[Review](reviewers/client_state/review.md) · [Design](reviewers/client_state/design.md) · [client_state log](evidence/client_state.log) · [ui log](evidence/ui.log)

### R25 · Late responses can replace a cached selection

**High · UI**

Switching Lineage to Exec and back let the late Exec response replace a 120-row result with 60. A failed refetch prolonged it. Successful replies also caused a temporary flash.

**Next change**  
Record desired request identity before processing replies. Validate success and error publication even when a cache hit sent no request. Keep a compatible lower-resolution fallback.

[`trk-viz-scene/src/session.rs:125`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/crates/trk-viz-scene/src/session.rs#L125) · [`trk-viz-scene/src/session.rs:162`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/crates/trk-viz-scene/src/session.rs#L162)  
[Review](reviewers/client_state/review.md) · [Design](reviewers/client_state/design.md) · [client_state log](evidence/client_state.log) · [ordering log](evidence/ordering.log)

### R26 · Rollouts can show another run’s completion

**High · UI**

Switching between runs with identical step and episode IDs kept ORCHID on screen while Copy JSON correctly returned LILAC for the second run. Resizing or reopening corrected it.

**Next change**  
Key cached text and layout by project, run and file revision. Reject outdated responses before caching and invalidate same-size replacements.

[`trk-viz-scene/src/session/files.rs:107`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/crates/trk-viz-scene/src/session/files.rs#L107) · [`trk-viz-scene/src/session/files.rs:227`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/crates/trk-viz-scene/src/session/files.rs#L227) · [`trk-ui/src/rollouts.rs:448`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/crates/trk-ui/src/rollouts.rs#L448)  
[Review](reviewers/client_state/rollout.md) · [Design](reviewers/client_state/design.md) · [transcripts log](evidence/transcripts.log)

### R27 · Distinct external names can mutate the same run

**High · Compatibility**

team/demo and local/team--demo reused the same run. The second startup changed the display name and reopened a finished run. Native and adapter creation order changes the stored organization. Slug collisions also affect run names.

**Next change**  
Bind exact external names transactionally to stored IDs. Preserve existing unambiguous bindings and reject ambiguous ones before mutation. An organization check alone breaks valid legacy calls.

[`compat/src/lib.rs:91`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/compat/src/lib.rs#L91) · [`compat/src/lib.rs:103`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/compat/src/lib.rs#L103) · [`compat/src/api.rs:88`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/compat/src/api.rs#L88) · [`trk-store/src/catalog/mod.rs:171`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/crates/trk-store/src/catalog/mod.rs#L171)  
[Review](reviewers/integrations/review.md) · [Design](reviewers/integrations/design.md) · [integrations log](evidence/integrations.log) · [identity log](evidence/identity.log)

### R28 · Resume and startup retry cross attempt boundaries

**High · Compatibility**

Replaying an initialization before the first new line created a third attempt. Replacing three lines with one kept resume offset 3, making the next automatic step 3 instead of 1. Explicit steps and ordinary overlapping-stream retries passed.

**Next change**  
Use the current attempt’s writer receipts for resume and reuse an empty in-progress attempt on startup retry. Stronger deduplication after logging requires a stable startup ID.

[`compat/src/api.rs:88`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/compat/src/api.rs#L88) · [`compat/src/api.rs:128`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/compat/src/api.rs#L128) · [`compat/src/stream.rs:79`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/compat/src/stream.rs#L79)  
[Review](reviewers/integrations/review.md) · [Design](reviewers/integrations/design.md) · [integrations log](evidence/integrations.log)

## Medium priority

### R29 · Sparse scans defeat byte estimates

**Medium · Capacity**

At a 2 KiB cap the live scan rejected the request. With the same 4,096 rows and one distant point, the sealed path returned 248,248 Arrow bytes. A separate two-point test saw an allocation grow from 262,148 to 1,048,580 bytes as the step gap grew.

**Next change**  
Bound scans by located row ranges and charge arrays incrementally. Iterate occupied buckets for sparse ranges. Test identical limits before and after sealing.

[`trk-store/src/engine/scan.rs:31`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/crates/trk-store/src/engine/scan.rs#L31) · [`trk-store/src/engine/scan.rs:92`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/crates/trk-store/src/engine/scan.rs#L92) · [`trk-store/src/engine/write.rs:454`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/crates/trk-store/src/engine/write.rs#L454)  
[Review](reviewers/data_correctness/review.md) · [Design](reviewers/data_correctness/design.md) · [data_correctness log](evidence/data_correctness.log)

### R30 · Arrow memory accounting errs in opposite directions

**Medium · Capacity**

On 127,114 runs SQL rejected a 10,000-row selection under a 64 MiB cap. Compact output was 1,425,880 bytes. Meanwhile a compressed HTTP hit retained 6,039,608 buffer bytes against a charge of 424,306. These figures measure buffer capacity. Process memory depends on the allocator and workload.

**Next change**  
Count shared buffers once during execution, track compact result bytes separately and shrink or accurately charge cached allocations.

[`trk-sql/src/lib.rs:208`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/crates/trk-sql/src/lib.rs#L208) · [`trk-sql/src/lib.rs:228`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/crates/trk-sql/src/lib.rs#L228) · [`trk-core/src/ipc.rs:30`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/crates/trk-core/src/ipc.rs#L30) · [`trk-server/src/query.rs:62`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/crates/trk-server/src/query.rs#L62)  
[Review](reviewers/sql/review.md) · [Design](reviewers/sql/design.md) · [sql log](evidence/sql.log) · [api log](evidence/api.log)

### R31 · Input work escapes query time and concurrency limits

**Medium · SQL**

Delaying the blocking worker let a 50 ms query succeed after 751 ms. A one-step selection over 16 rollout files made 32 reads versus two directly. A cancelled query’s read also ran after its successor completed with a single permit.

**Next change**  
Start deadlines before loading. Account for outstanding work until completion. Push supported predicates into a lazy provider. The included planner experiment preserves residual filters and counts.

[`trk-sql/src/lib.rs:156`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/crates/trk-sql/src/lib.rs#L156) · [`trk-sql/src/lib.rs:174`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/crates/trk-sql/src/lib.rs#L174) · [`trk-sql/src/tables.rs:250`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/crates/trk-sql/src/tables.rs#L250) · [`trk-store/src/tables.rs:780`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/crates/trk-store/src/tables.rs#L780)  
[Review](reviewers/sql/review.md) · [Design](reviewers/sql/design.md) · [sql log](evidence/sql.log) · [budget log](evidence/budget.log) · [provider log](evidence/provider.log)

### R32 · A failed recount leaves published summaries stale

**Medium · Operations**

After the second seal published, an injected read failure prevented recounting. Retry and restart left the run reporting zero NaNs while the metric reported one. Explicit recount repaired the discrepancy.

**Next change**  
Track pending summary revision durably at publication. Retry it independently of sealing and expose the age and failure count.

[`trk-store/src/store.rs:830`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/crates/trk-store/src/store.rs#L830) · [`trk-store/src/store.rs:1035`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/crates/trk-store/src/store.rs#L1035) · [`trk-store/src/engine/mod.rs:713`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/crates/trk-store/src/engine/mod.rs#L713)  
[Review](reviewers/operations/review.md) · [Design](reviewers/operations/design.md) · [recount log](evidence/recount.log)

### R33 · Two rotation failures can hide a subsequent commit

**Medium · Recovery**

Blocking a new journal advanced CURRENT first. A successful retry preserved the next project. Blocking the snapshot retry too made an acknowledged project disappear on restart.

**Next change**  
Sync the new journal before publishing the generation pointer. Fence further commits on uncertain publication. Exercise both failure points.

[`trk-store/src/catalog/file.rs:108`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/crates/trk-store/src/catalog/file.rs#L108) · [`trk-store/src/catalog/file.rs:135`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/crates/trk-store/src/catalog/file.rs#L135) · [`trk-store/src/catalog/mod.rs:144`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/crates/trk-store/src/catalog/mod.rs#L144)  
[Review](reviewers/durability/review.md) · [Design](reviewers/durability/design.md) · [durability log](evidence/durability.log)

### R34 · A cloned writer can outlive its directory lock

**Medium · Embedding**

After dropping the Store with a cloned runs handle, reopening succeeded. Both handles issued project ID 1 and both names resolved to the second record after restart. This requires an embedding caller that retains a writer.

**Next change**  
Keep the lock alive until the last writable handle and pending commit are gone. Test reopen before and after that handle drops.

[`trk-store/src/store.rs:110`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/crates/trk-store/src/store.rs#L110) · [`trk-store/src/store.rs:149`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/crates/trk-store/src/store.rs#L149) · [`trk-store/src/store.rs:312`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/crates/trk-store/src/store.rs#L312)  
[Review](reviewers/durability/review.md) · [Design](reviewers/durability/design.md) · [durability log](evidence/durability.log)

### R35 · Server stop can succeed before the last request finishes

**Medium · Embedding**

An accepted upload paused at HTTP Continue. Stop returned success after 10.54 seconds, immediate file-store reopen failed and the upload then completed with HTTP 200. The row survived replay. The test kept the host runtime alive.

**Next change**  
Track connection tasks through shutdown. Report a drain timeout explicitly. Confirm successful stop permits immediate reopen and no subsequent acknowledgments.

[`trk-server/src/lib.rs:142`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/crates/trk-server/src/lib.rs#L142)  
[Review](reviewers/api/review.md) · [Design](reviewers/api/design.md) · [api log](evidence/api.log)

### R36 · Store and client filters select different runs

**Medium · UI**

With latest eval/bpb of 1.5 and no checkpoint, bpb below 2 matched one store run and zero UI runs. An explicit alias request restored the match. State ordering differed too.

**Next change**  
Resolve aliases and ordering in one shared definition. Test missing checkpoint columns, unrequested data and both sort directions.

[`trk-store/src/summary.rs:45`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/crates/trk-store/src/summary.rs#L45) · [`trk-viz-data/src/runs.rs:14`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/crates/trk-viz-data/src/runs.rs#L14) · [`trk-viz-data/src/runs.rs:121`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/crates/trk-viz-data/src/runs.rs#L121) · [`trk-viz-data/src/runs.rs:229`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/crates/trk-viz-data/src/runs.rs#L229)  
[Review](reviewers/architecture/review.md) · [Design](reviewers/architecture/design.md) · [architecture log](evidence/architecture.log)

### R37 · Slowest rank can mean most work instead of longest wait

**Medium · Metrics**

Overlapping 80 ms compute and 60 ms communication in a 100 ms step ranked slower than a 120 ms rank. The sum is valid as work. The intended straggler metric needs a definition.

**Next change**  
Label accumulated work and elapsed span separately. Define multiple-root behavior and test both metrics with overlap.

[`trk-core/src/trace.rs:232`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/crates/trk-core/src/trace.rs#L232) · [`trk-core/src/trace.rs:251`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/crates/trk-core/src/trace.rs#L251) · [`trk-core/src/trace.rs:271`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/crates/trk-core/src/trace.rs#L271) · [`trk-core/src/trace.rs:298`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/crates/trk-core/src/trace.rs#L298) · [`docs/guide.md:103`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/docs/guide.md#L103)  
[Review](reviewers/store/review.md) · [Design](reviewers/store/design.md) · [store log](evidence/store.log)

### R38 · JSON, TSV and the SQL grid can silently alter results

**Medium · Exports**

Two projected name columns survived Arrow but collapsed to one JSON key. Two trailing null-only rows vanished from CLI TSV. A fraction of 0.75 on row 201 rendered as zero while copied TSV retained it.

**Next change**  
Require unambiguous JSON column labels, remove exactly one trailing terminator in the CLI and format numbers independently of width sampling. Compare each representation to Arrow.

[`trk-core/src/table.rs:123`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/crates/trk-core/src/table.rs#L123) · [`trk-cli/src/query.rs:55`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/crates/trk-cli/src/query.rs#L55) · [`trk-ui/src/sql.rs:79`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/crates/trk-ui/src/sql.rs#L79) · [`trk-ui/src/sql.rs:91`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/crates/trk-ui/src/sql.rs#L91)  
[Review](reviewers/integrations/review.md) · [Design](reviewers/integrations/design.md) · [sql log](evidence/sql.log) · [integrations log](evidence/integrations.log) · [ui log](evidence/ui.log)

### R39 · Refresh depends on cached state and response speed

**Medium · UI**

A Created session stayed unchanged across 60 simulated seconds after the run started. Fast replies also let four brush requests through in 48 ms despite a 60 ms interval.

**Next change**  
Revalidate unpinned detail independently of live updates. Keep the last dispatch time separate from pending requests and coalesce the latest brush.

[`trk-viz-scene/src/session.rs:154`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/crates/trk-viz-scene/src/session.rs#L154) · [`trk-viz-scene/src/session.rs:552`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/crates/trk-viz-scene/src/session.rs#L552) · [`trk-viz-scene/src/session.rs:696`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/crates/trk-viz-scene/src/session.rs#L696)  
[Review](reviewers/client_state/review.md) · [Design](reviewers/client_state/design.md) · [client_state log](evidence/client_state.log)

### R40 · Panel selection and keyboard actions take inconsistent paths

**Medium · UI**

A grouped selection sent counts to a scalar query and received HTTP 400. Enter on a focused SQL control opened the first run. Palette Reset Zoom retained Compare bounds that the keyboard cleared.

**Next change**  
Filter scalar panels by schema, honor widget focus and dispatch each action through one screen-aware handler. Test keyboard and pointer paths with the same fixture.

[`trk-ui/src/run.rs:532`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/crates/trk-ui/src/run.rs#L532) · [`trk-ui/src/chrome.rs:855`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/crates/trk-ui/src/chrome.rs#L855) · [`trk-viz-scene/src/panels.rs:49`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/crates/trk-viz-scene/src/panels.rs#L49)  
[Review](reviewers/ui/review.md) · [Design](reviewers/ui/design.md) · [ui log](evidence/ui.log)

### R41 · Answer trimming can lose the row and exceed its budget

**Medium · MCP**

A multibyte rollout example produced 1,601 serialized bytes against a 1,500-byte promise, with zero result rows and one more available. An explicit limit of one yielded the row.

**Next change**  
Budget actual serialized UTF-8 bytes. Trim optional examples first, preserve one useful row or cursor, and test multibyte data.

[`trk-mcp/src/answer.rs:61`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/crates/trk-mcp/src/answer.rs#L61) · [`trk-mcp/src/answer.rs:112`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/crates/trk-mcp/src/answer.rs#L112) · [`trk-mcp/src/tools/files.rs:163`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/crates/trk-mcp/src/tools/files.rs#L163) · [`docs/guide.md:108`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/docs/guide.md#L108)  
[Review](reviewers/integrations/review.md) · [Design](reviewers/integrations/design.md) · [integrations log](evidence/integrations.log)

### R42 · Sample routing assumes contiguous metric IDs

**Medium · Fixtures**

Pre-registering layer 1 in an otherwise empty project reduced the routing output from 18,432 rows to 18,048. Layer 1 disappeared despite a successful integrity check.

**Next change**  
Retain returned metric IDs paired with logical layers. Check every layer against a fresh seed and a partially registered catalog.

[`trk-store/src/seed/mod.rs:319`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/crates/trk-store/src/seed/mod.rs#L319) · [`trk-store/src/seed/mod.rs:550`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/crates/trk-store/src/seed/mod.rs#L550) · [`trk-store/src/catalog/state.rs:760`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/crates/trk-store/src/catalog/state.rs#L760)  
[Review](reviewers/catalog/review.md) · [Design](reviewers/catalog/design.md) · [catalog log](evidence/catalog.log)

### R43 · The benchmark can save an invalid workload

**Medium · Benchmarks**

As a negative control, the quickstart fixture yielded zero routing rows and 15 warm cache hits. The loop still saved a snapshot after a simulated failed GPU verifier. The documented storage prototype also uses a distinct workload and recovery method.

**Next change**  
Validate row counts, fixture size, cache path and verifier exit before accepting a baseline. Keep prototype throughput separate from end-to-end evidence.

[`benchmarks/continuous/bench_loop.py:53`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/benchmarks/continuous/bench_loop.py#L53) · [`benchmarks/continuous/bench_loop.py:178`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/benchmarks/continuous/bench_loop.py#L178) · [`benchmarks/storage/rust-bench/src/main.rs:949`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/benchmarks/storage/rust-bench/src/main.rs#L949) · [`benchmarks/storage/rust-bench/src/main.rs:1082`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/benchmarks/storage/rust-bench/src/main.rs#L1082)  
[Review](reviewers/catalog/review.md) · [Design](reviewers/catalog/design.md) · [benchmark log](evidence/benchmark.log)

### R44 · Deployment smoke checks can miss broken segment storage

**Medium · Operations**

With segment creation blocked, the existing example and catalog readiness succeeded. An explicit seal returned 503. The healthy control reopened and read all ten values from a segment.

**Next change**  
Retain inexpensive catalog readiness. Add a rollout canary that seals before finish, then scans from a new reader and validates values and storage path.

[`.github/workflows/ci.yml:124`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/.github/workflows/ci.yml#L124) · [`examples/log_metrics.py:41`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/examples/log_metrics.py#L41) · [`trk-server/src/routes.rs:169`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/crates/trk-server/src/routes.rs#L169)  
[Review](reviewers/operations/review.md) · [Design](reviewers/operations/design.md) · [canary log](evidence/canary.log) · [operations log](evidence/operations.log)

### R45 · Parity assertions can overlook real row differences

**Medium · Testing**

The cluster test compares Arrow debug strings. Two unequal 20,000-row batches differing only in the middle produced identical strings. The randomized file checker also shares lineage resolution with production and checks the same store object after close.

**Next change**  
Compare all typed values with explicit NaN and time handling. Reopen independently, then compare a small generated history against a simple independent model.

[`trk-store/src/check.rs:688`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/crates/trk-store/src/check.rs#L688) · [`trk-store/tests/conformance.rs:13`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/crates/trk-store/tests/conformance.rs#L13) · [`trk-store/tests/cluster.rs:268`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/crates/trk-store/tests/cluster.rs#L268) · [`trk-store/tests/cluster.rs:277`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/crates/trk-store/tests/cluster.rs#L277)  
[Review](reviewers/store/review.md) · [Design](reviewers/store/design.md) · [parity log](evidence/parity.log) · [store log](evidence/store.log)

## Design risks to measure

### R46 · Native HTTP clients inherit the storage stack

**Plan · Build**

A manifest-only model removing directory access reduced distinct normal Linux UI package versions from 451 to 242. Windows went from 431 to 217, macOS from 431 to 214. WASM stayed at 156. File I/O uses Unix APIs. Cross-builds and build time were unmeasured.

**Next change**  
Default-enable directory access behind a feature. Build an HTTP-only desktop variant in CI and keep the existing local workflow covered. Measure binaries and compile time before choosing distribution defaults.

[`trk-viz-data/Cargo.toml:21`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/crates/trk-viz-data/Cargo.toml#L21) · [`trk-store/src/engine/io.rs:11`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/crates/trk-store/src/engine/io.rs#L11) · [`trk-store/src/engine/io.rs:96`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/crates/trk-store/src/engine/io.rs#L96)  
[Review](reviewers/architecture/review.md) · [Design](reviewers/architecture/design.md) · [dependencies log](evidence/dependencies.log)

### R47 · Renderer keys grow with selections

**Plan · UI**

Cycling 72 scalar pins created 73 curve callback IDs for two visible plot positions. Code retains per-key resources. The headless measurement establishes identifier growth. GPU memory impact is unmeasured.

**Next change**  
Bound retained resources by visible plots or evict unused keys after rendering. Exercise the real renderer and record buffer count and allocated bytes across repeated switches.

[`trk-ui/src/gpu/curves.rs:147`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/crates/trk-ui/src/gpu/curves.rs#L147) · [`trk-ui/src/gpu/curves.rs:242`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/crates/trk-ui/src/gpu/curves.rs#L242) · [`trk-ui/src/gpu/curves.rs:445`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/crates/trk-ui/src/gpu/curves.rs#L445) · [`trk-ui/src/plot.rs:462`](https://github.com/ezturner/experiment-tracker/blob/0af86bf9b00a63e2780610c1eceba6b3aa914ec8/crates/trk-ui/src/plot.rs#L462)  
[Review](reviewers/ui/review.md) · [Design](reviewers/ui/design.md) · [slots log](evidence/slots.log)

## Technical reviews

| Area | Evidence and controls | Implementation options | Primary test source |
|---|---|---|---|
| Storage and two-node checks | [Review](reviewers/store/review.md) | [Design](reviewers/store/design.md) | [Probe](reviewers/store/probe.rs) |
| Recovery and journaling | [Review](reviewers/durability/review.md) | [Design](reviewers/durability/design.md) | [Probe](reviewers/durability/probe.rs) |
| Catalog, fixtures and benchmarks | [Review](reviewers/catalog/review.md) | [Design](reviewers/catalog/design.md) | [Probe](reviewers/catalog/probe.rs) |
| SQL and input providers | [Review](reviewers/sql/review.md) | [Design](reviewers/sql/design.md) | [Probe](reviewers/sql/probe.rs) |
| HTTP and caching | [Review](reviewers/api/review.md) | [Design](reviewers/api/design.md) | [Probe](reviewers/api/probe.rs) |
| Metrics, routing and limits | [Review](reviewers/data_correctness/review.md) | [Design](reviewers/data_correctness/design.md) | [Probe](reviewers/data_correctness/probe.rs) |
| Project lists, filters and dependencies | [Review](reviewers/architecture/review.md) | [Design](reviewers/architecture/design.md) | [Probe](reviewers/architecture/probe.rs) |
| Evals and checkpoint choice | [Review](reviewers/evals/review.md) | [Design](reviewers/evals/design.md) | [Probe](reviewers/evals/probe.rs) |
| UI sessions and state | [Review](reviewers/client_state/review.md) | [Design](reviewers/client_state/design.md) | [Probe](reviewers/client_state/probe.rs) |
| Interaction and rendering | [Review](reviewers/ui/review.md) | [Design](reviewers/ui/design.md) | [Probe](reviewers/ui/probe.rs) |
| CLI, MCP and compatibility | [Review](reviewers/integrations/review.md) | [Design](reviewers/integrations/design.md) | [Probe](reviewers/integrations/probe.rs) |
| Operations and deployment | [Review](reviewers/operations/review.md) | [Design](reviewers/operations/design.md) | [Probe](reviewers/operations/probe.rs) |

See also the [transcript review](reviewers/client_state/rollout.md) and [supplemental tests with results](CHECKS.md).
