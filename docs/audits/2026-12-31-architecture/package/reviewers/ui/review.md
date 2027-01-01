# UI review of 0af86bf

## P1 Empty intervals panic in Routing and Run

With counts logged only at steps 0 and 100, Routing drew a 4×4 matrix for `0..1` and panicked for `10..20`. With four scalar layers logged only at 0 and 10,000, Run drew the full heatmap and panicked when zoomed to `5000..5010`. Empty replies are valid (`crates/trk-store/src/engine/routing.rs:67–71,114`, `crates/trk-viz-data/src/series.rs:229–231,315–339`). Both paths reach `crates/trk-ui/src/dock.rs:75` and write `at[0]` on an empty vector. Handle a loaded empty result before hover, callbacks and ticks in `routing.rs:133–159` and `dock.rs:143–171`. Guard the tick helper too. Test both windows, a click on the empty plot and recovery after zooming out. The dock click also indexes the layer at `dock.rs:203`.

## P1 Compare can reverse the sign of a loss change

At steps 10 and 11, A logged 10 twice and B logged 9 then 11. Opening `align=step&hover_step=10` drew `A 10.0000`, `B 9.0000`, `Δ +1.0000`. The expected B − A is −1. The held cursor is 10.5 (`crates/trk-viz-scene/src/scene.rs:627`). A and B use the last bucket start, while the separate delta lookup admits the sample at 11 and drives the color (`crates/trk-ui/src/compare.rs:734–764`, `crates/trk-viz-scene/src/compare.rs:493–496`). Resolve both unrounded operands in the containing A bucket, including interpolation. Derive the header delta and color from that same pair. Suppress the result when either value is missing or invalid. Test both halves of a step and preserve the existing coarse interpolation test at `compare.rs:870–882`.

## P1 Opening or resizing SQL can panic on a resumed run

With All attempts and a visible abandoned endpoint, Shift+S at 1440×435 triggered a reversed clamp in `crates/trk-ui/src/plot.rs:156–160`. At the native minimum height of 600 points, dragging the SQL edge from y=358 to y=200 reproduced it too (`main.rs:139–140`, `sql.rs:20–22,125–129`). The plot reserves 25 points above the marker and eight below. Skip its cross and label below 33 points, retain the dashed series and exercise both drawer sizes plus the threshold.

## P2 SQL can display a nonzero reward as zero

In 201 episodes ordered by ID, rewards were zero except the final 0.75. Scrolling to episode 200 showed 0, while Copy TSV returned 0.75. `crates/trk-ui/src/sql.rs:91–101` chooses precision from the first 200 rows. `Fixed(0)` casts this value to an integer at line 79. The cell and export diverge at lines 315 and 176. Check fractional values across each numeric column once per result, keeping width sampling separate. Test row 201 after whole, null and zero prefixes.

## P2 Selecting expert counts breaks the scalar request

Clicking `moe/expert_counts [4]` or choosing `moe/layer_0/expert_counts` via Ctrl+K displayed a 400 error. Both pin counts (`crates/trk-ui/src/run.rs:532–541`, `chrome.rs:855–861,983–986`). The pinned path skips the scalar check in `crates/trk-viz-scene/src/panels.rs:49–75`. The combined bands request then fails for every requested metric (`session.rs:634–645`, `crates/trk-store/src/engine/query.rs:297–304`). Route supported expert counts to Routing and reuse the drawable check when accepting pins. Exercise both entry points on a run with loss and expert counts.

## Verification

The standalone `probe.rs` drives the real app, local file store and egui input. It substitutes device setup and inspects paint commands, copied text and generated links. Physical GPU, browser and native window behavior remain unmeasured. All 15 imported UI tests passed on the initial run. The packaged replay filters those out. All 11 added assertions or scenarios failed, including additional checks for keyboard navigation, palette zoom and the pinned snapshot issue covered by the client review. Keep the probe four directories below the repository root. With the supplied audit helper and release artifacts, run from that root.

```sh
python3 target/architecture-review-0af86bf/run.py ui
```
