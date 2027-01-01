# Share checkpoint resolution before scoring

Commit `0af86bf` added an MCP-only Scan. The matrix accepts overrides as bare floats keyed by display column and name. Screen 7 supplies an empty map (`crates/trk-viz-scene/src/evals.rs:583-600`, `crates/trk-viz-scene/src/session/evals.rs:305-309`). Even a corrected Scan decoder would leave the two callers with different policies and no record of which run supplied an inherited score.

Put a pure resolver beside `EvalMatrix`. Give it the original run reference, requested pin, applied revision and typed observations. Return each metric’s value with its source rule, actual sample step and owning run when known. Preserve summary precedence only for unpinned columns. A summary can lack a step. Resolve sampled ownership via the matching lineage piece (`crates/trk-core/src/model.rs:501-508`). Leave a missing ancestor digest unverified. Keep I/O, scheduling and display local.

First retain `last_step` in `Ranks::decode` and test it against the existing Chart schema (`crates/trk-viz-data/src/series.rs:166-188,485-504`). This adds eight bytes per decoded row, including ordinary rank charts. Have MCP replace its range merge (`crates/trk-mcp/src/tools/evals.rs:86-95`) with a single-bucket Chart for unresolved metrics. Add a matching session slot keyed by revision and range. Resolve both clients by latest step then lowest writer. Keep Bands for noise and curves.

In `endpoint.rs`, four writers logged one metric for 16,384 steps and another for two. The merged Scan returned 65,544 rows and 7,890,040 Arrow array bytes. Separate tail scans returned 40 rows. Chart returned eight rows and 1,280 bytes. These are sealed file-store results, without timing claims.

Scan retains attempt, revision and earlier finite values. Chart preserves a trailing NaN (`crates/trk-store/src/engine/rows.rs:141-146`). If the policy requires the previous finite score, scan bounded windows for those metrics alone. That fallback would require a typed Scan decoder for the UI (`crates/trk-viz-data/src/client.rs:419-424`). Add UI and MCP parity checks for clipped tails, writer ties, inherited scores and NaNs. Require eight Chart rows for this fixture.
