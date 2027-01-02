# Integration review at 0af86bf

I ran the release binary, its HTTP routes and stdio MCP tools against disposable file stores. Tests in `probe.rs` and `handoff.rs` assert the intended behavior, with results in [`integrations.log`](../../evidence/integrations.log) and [`handoff.log`](../../evidence/handoff.log). No external SDK or cloud store participated.

## High — Distinct projects can change the same run

`compat/src/lib.rs:91–93,103–111` maps both `team/demo` and `local/team--demo` to `team--demo`. The catalog reuses that slug regardless of organization and reuses run names within it (`crates/trk-store/src/catalog/mod.rs:171–177`, `crates/trk-store/src/store.rs:379–383`). After I finished `team/demo/r`, starting `local/team--demo/r` returned the original ID with `inserted=false`. It replaced the display name, added an attempt and reopened the finished run (`compat/src/api.rs:88–95,115–122`). Check an exact external identity binding before mutation. The follow-up in `design.md` explains why organization alone is insufficient. Test both orders, retaining native access to existing slugs as in `crates/trk-server/tests/compat.rs:242`.

## High — A resumed run can inherit stale offsets and extra restarts

`compat/src/api.rs:88–95,128–150` uses the maximum sequence across attempts for both startup and resume. The engine already supplies separate receipt ranges and derives visible steps from the latest attempt with steps (`crates/trk-store/src/engine/mod.rs:156–160,1056–1063`). I restarted a three-line history at offset zero, wrote one line and queried resume status. The tail was step 0, the line count was 3, and using that offset produced automatic step 3 instead of 1 (`compat/src/stream.rs:79`). Explicit steps still worked.

Replaying an identical startup before its first new line produced three attempts and two restart events in two sessions. Reuse a newly opened empty attempt on retry and separately derive resume offsets from the latest applicable writer receipts. Extend `crates/trk-server/tests/compat.rs:123–141` through a second resume and an initialization retry. Preserve the passing overlapping-stream and nonzero continuation cases.

## Medium — Copy MCP can request a snapshot a candidate never reached

Run → Evals displayed column snapshots 3 and 2. Copying the comparison supplied snapshot 3 for both. MCP returned Invalid. Omitting the global snapshot succeeded. The per-column requests use each run's own snapshot (`crates/trk-viz-scene/src/session/evals.rs:241–245`), while `crates/trk-ui/src/evals.rs:1075` copies the previous run's head through `crates/trk-viz-scene/src/session.rs:795–797`. MCP applies the argument to every run (`crates/trk-mcp/src/tools/evals.rs:171–176`). For live comparisons omit the inherited head and preserve explicit checkpoint choices. Exact reproduction of independent frozen heads needs per-column snapshots. Test replay after navigation with unequal heads using `handoff.rs`.

## Medium — CLI TSV loses trailing empty rows

For two ungrouped runs, `SELECT run_group FROM runs ORDER BY name` returned two nulls via HTTP, CLI JSON and MCP. CLI TSV reported two rows on stderr but emitted only the header. Adding a name column preserved both. `crates/trk-cli/src/query.rs:55` strips every trailing newline from the already terminated table (`crates/trk-core/src/table.rs:89–104`). Remove just the final terminator before printing and assert the exact bytes for a single nullable column.

## Medium — Default MCP output can drop every row and still exceed its budget

`docs/guide.md:108–110` promises under 1,500 bytes. A passed and failed rollout with three lines each in Chinese yielded 1,601 bytes of inner JSON, six diff lines, zero rows and `more=1`. An explicit `limit=1` returned the row. `crates/trk-mcp/src/answer.rs:61–78,112–115` trims one list and clips by characters. The example sits outside that list (`crates/trk-mcp/src/tools/files.rs:163–176,180–213`). Budget serialized UTF-8 bytes and shorten optional examples before dropping the last row. Assert the byte count, retained episode and omitted count together.
