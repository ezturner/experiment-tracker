# Own the snapshot decision in storage

A caller can currently receive a revision number, admission to a snapshot, and an aggregate assembled from three different points in the run’s history. The mismatch shows up even without a race when a historical scan returns one row while the metadata for its snapshot describes two.

Begin in `Store::resolve` and `run_detail_at` (`crates/trk-store/src/store.rs:619–632,737–748`). Have the store verify the requested revision against the live head, floor and applicable pins. Return the immutable lineage pieces, a version for canonical writer mapping, and any delta replacement boundary as a single resolved read. Let transports carry that result consistently. Keep independent metadata, such as live notes or current file revisions, explicit in the response. Never promise historical replay for an unversioned input.

A global catalog revision is easy to cache against but invalidates unrelated active runs. A metric snapshot alone stays unchanged on writer registration, fork removal and file replacement. First enforce admission before cache lookup, retaining the execution recheck, then include just the dependencies of each answer. Check cold, warm and reopened answers at the same revision with a valid older pin next to an expired unprotected one.

The write side needs a separate rule. Validate the facts each publication used under the existing catalog writer lock. For a patch that means the version of the exact record merged. For compaction it means the current protected cuts within the input revision interval. Keep expensive Parquet work outside the lock and replan on conflict. Exercise the race by pausing the rewrite after reading pins and before publication.
