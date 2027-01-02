# Metric correctness and resource limits

The six file-mode tests in `probe.rs` use the release libraries at 0af86bf. Four assertions fail on the behavior described below. Two independent controls pass. All storage and SQL examples use disposable local runs with background maintenance disabled.

## P1. A backfill replaces the latest value across a seal

After sealing train/loss = 0.25 at step 10, logging 9 at step 5 and sealing again changed both the catalog and SQL runs.loss to 9. The same happened when a higher writer ID logged 9 at step 10. The incorrect value survived reopening. Raw scans and per-writer summary still showed 0.25 for the winning writer. This contradicts the winner rule in `crates/trk-core/src/model.rs:216`.

`crates/trk-store/src/engine/mod.rs:679–681,844–881` selects from only the active and sealing tables and discards the winning key. `crates/trk-store/src/catalog/state.rs:920–929` replaces the previous value unconditionally. `crates/trk-store/src/store.rs:838–877` refreshes extrema without repairing latest values. Retain the winning clock, writer and sequence or resolve each touched metric against visible history before publication. Test both cases plus a legitimate correction and a rewind that removes the old winner.

## P1. A sealed scan exceeds its memory budget

The same scope covering steps [0,4096) was rejected live at a 2,048-byte cap and returned 4,096 rows using 248,248 Arrow array bytes after sealing. The input added one point at 1,000,000. With a generous cap both answers matched. `crates/trk-store/src/traits.rs:125–126` promises rejection. `crates/trk-store/src/engine/scan.rs:30–36,52–56,92–101` estimates 17 rows by assuming uniform spacing and admits an entire series in the first batch. `crates/trk-store/src/engine/query.rs:394–430` also materializes some inputs before the check.

Use located row ranges already available at `crates/trk-store/src/engine/query.rs:497–514` for an upper bound. Split long series and charge decode and returned batches as they are built. Test skew before and after sealing, including a partial snapshot and sparse windows that touch only an edge page. The test measured output size only. Peak resident memory was outside its scope.

## P1. SQL counts histogram bins as routed tokens

A routing vector [9,1] and independent histogram [15,75] produced four SQL routing rows and shares of 9%, 1%, 15% and 75% live and sealed. Querying the routing metric directly returned the correct counts. `crates/trk-sql/src/tables.rs:214–243` selects every fixed-count group and normalizes by layer. `crates/trk-store/src/store.rs:643–655` restarts layer numbering per group. Ingestion distinguishes schema types at `crates/trk-store/src/engine/mod.rs:936–947`, but `crates/trk-store/src/engine/routing.rs:52–64` checks only the generic metric kind.

Carry schema type through routing selection and index lookup. Exclude histogram-only metrics from SQL routing. Preserve group identity or flag ambiguous layer collisions before computing shares. Test both schemas in one run and assert only the real experts appear with 90% and 10%.

## P2. Two sparse measurements can make a recount allocate by step gap

`crates/trk-store/src/store.rs:830–845` runs spike detection on seal. `crates/trk-store/src/engine/find.rs:24,295–310` and `crates/trk-store/src/engine/query.rs:805–812` rebuild bands at width 256. `crates/trk-store/src/engine/write.rs:454–466` allocates and walks one u32 per intervening bucket. A test allocator observed 262,148 and 1,048,580-byte requests for two samples separated by 2^24 and 2^26 steps respectively, live and sealed. A billion-step gap implies roughly 15 MiB for this array alone. This extrapolation excludes other working memory.

Keep the dense route for compact ranges. Merge the sorted nonempty buckets for sparse ranges. Hold sample count fixed and widen the gap, checking allocation growth, spike results and maximum ties.

## Counterchecks

Two writers over 8,192 steps matched an independent band calculation at six zooms across live, sealed, corrected, resealed and compacted states. The checks included infinities, all-NaN buckets, raw null flags, lower medians, maximum ties and clipped edges. A separate two-writer routing control matched logical expert totals and distinct observed steps with placement changes and a correction at five ranges through those states. These controls exercise a small sample of inputs. No production or cluster memory limits were tested.
