# Checkpoint evals at 0af86bf

I ran the adjacent `probe.rs` with the release `trk mcp` process, the desktop UI’s `Session` loader, and disposable file stores. Two controls passed and ten regression checks failed. The regression checks assert the proposed fixes. [`evals.log`](../../evidence/evals.log) records the observed results. I did not exercise the renderer, browser or cluster.

## P1 · Checkpoint lookup can reverse the verdict

Against a baseline of 70, both clients reported a win of 80 at step 3000. The run logged 80 at 2000, **60 at 3000**, then 90 at 3001. The store correctly returned a width-two final bucket with one value, 60. Both clients clip the range at 3001, yet `crates/trk-viz-scene/src/evals.rs:994-1002` favors an earlier full bucket. First add the `clipped_bucket` regression and accept the final singleton from a clipped query. Existing CLI assertions check the step labels alone (`crates/trk-cli/tests/mcp.rs:210-216`).

A separate failure occurs with **complete** buckets. With different writers logging 60 at 3000 and 80 at 3001, both clients returned 60 at 3001. The same values from one writer produced 80. MCP requests `metric_id` where Scan emits `metric`, silently skipping all overrides (`crates/trk-mcp/src/tools/evals.rs:95-115`, `crates/trk-core/src/schema.rs:139-147`). The UI always passes empty overrides (`crates/trk-viz-scene/src/session/evals.rs:308-309`).

Share a typed endpoint resolver. The control verified that a one-bucket Chart returns enough information for all four finite cases. Retain `last_step` in `crates/trk-viz-data/src/series.rs:154-188` and choose the highest step, breaking ties by lowest writer (`crates/trk-core/src/model.rs:216`). Keep Bands for curves and noise. Test nonfinite endpoints separately before replacing Scan.

## P1 · A historical link reads live data

At snapshot 2, MCP correctly returned 60 but labeled the column step 1200, which first appeared in revision 3. Screen 7 displayed revision 3’s 80 and discarded the pin when exporting the link. The session requests live details and uses their snapshots for bands and focus. The pin only disables summaries and changes a boolean cache input (`crates/trk-viz-scene/src/session/evals.rs:214-229,244,265,305-309`, `crates/trk-viz-scene/src/scene.rs:351`). Historical run details carry live watermarks (`crates/trk-store/src/store.rs:809-813`), used for step labels at `crates/trk-viz-scene/src/evals.rs:654-657`.

Carry the requested revision through run details, queries, cache keys and links. Derive step bounds from the selected revision. Repeat `pin` across a later append and check both value and step.

## P1 · Copy MCP changes the requested comparison

A checkpoint summary of 80 at step 900 survived a later scalar of 60 at 1000. Both clients gave the unpinned run a win against 70. Replaying the generated call gave it a loss. `crates/trk-viz-scene/src/evals.rs:951-975` turns display steps into explicit pins, disabling the summary at `crates/trk-mcp/src/tools/evals.rs:203-205`. After visiting another run, calling the same formatter with the footer’s inputs also produced snapshot 4 for runs at revisions 2 and 3 (`crates/trk-ui/src/evals.rs:1075`, `crates/trk-viz-scene/src/session.rs:436-438,469-474,795-797`).

Serialize the original run references, including the baseline, and only the pin actually applied to the matrix. Test both `copy_summary` and `previous_run_snapshot`.

## P1 · Registered optimization goals disappear

Both clients counted a rise from 0.10 to 0.20 in `eval/core/brier_score` as a win and omitted `eval/core/ece`. Both metrics were registered with `goal=minimize` through `MetricSpec` (`crates/trk-core/src/model.rs:98-107`). `crates/trk-store/src/engine/query.rs:1041-1052` drops the goal. `crates/trk-viz-scene/src/evals.rs:383,443-457,621` uses name inference for both inclusion and scoring. Expose optional goal metadata in `MetricInfo`, retain inference for unspecified goals, and require two losses in `goal`.

## P1 · Held-out status changes with candidate order

When the baseline lacks a harness digest and two candidates have different digests, swapping candidates changed the same run from `ok` to `failed`. The first scored candidate with a known digest substitutes for the baseline at `crates/trk-viz-scene/src/evals.rs:734-745`. A missing score with different run metadata also produced a failure, as did comparing a parent with its own inherited score at the inclusive fork. Each cell reads the selected run’s digest regardless of who produced the score (`crates/trk-viz-scene/src/evals.rs:714-715,813-845`, `crates/trk-core/src/model.rs:501-508`).

The guide (`docs/guide.md:105`) leaves the missing-digest policy open. Whatever policy is chosen, the result for a candidate should survive reordering. Keep row-wide disagreement separate from comparison against the baseline. Compare digests only for scored pairs with known sources. Resolve inherited ownership through the matching lineage piece or show unverifiable provenance. Preserve the positive control where two directly scored, known hashes differ.

Correct the existing fixture at `crates/trk-viz-scene/src/evals.rs:1213-1219` too. It starts band IDs at 0 while `crates/trk-viz-scene/src/panels.rs:331-334` assigns IDs from 1. The asserted missing row is ARC. The held-out metric at ID 4 receives no baseline sample and disappears. Assert the missing metric by name.
