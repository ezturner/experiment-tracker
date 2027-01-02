# Which layer owns the result?

Reviewed 0af86bf. Adjacent `probe.rs` uses release artifacts, disposable file stores, loopback HTTP and the local MCP binary. Five assertions exposed differences and two controls passed. [`architecture.log`](../../evidence/architecture.log) records the responses. No GUI, cluster or cross-platform builds ran in this review.

## High • One page becomes a project in SQL and Fleet

With 200,001 runs and only the highest ID running, the store returned that run on page two. HTTP and directory UI clients both loaded 200,000. The production active filter and Fleet summary counted zero active. SQL returned 200,000 for `SELECT count(*) FROM runs` with `truncated=false` (`probe.rs:68–123`, `crates/trk-viz-scene/src/scene.rs:425`, `crates/trk-viz-scene/src/fleet.rs:54–65`). The badge displays shown/total, but even the empty state can say zero match (`crates/trk-ui/src/runs.rs:57–73,157–160,365`).

The 200,000 cap exceeds the design workload of 127k (`spec/frontends.md:35–36`). The endpoint already returns a working cursor (`crates/trk-server/tests/api.rs:439–446`). HTTP requests one page and keeps only the total. Local and SQL request an unlimited page, which the same store clamps (`crates/trk-viz-data/src/client.rs:18,299–302,372–393`, `crates/trk-viz-data/src/local.rs:88–98`, `crates/trk-sql/src/tables.rs:115–124`, `crates/trk-store/src/summary.rs:273–285,310–312`).

First reject partial SQL input and label partial UI results. Give local and SQL a complete selected-column read under the catalog read guard (`crates/trk-store/src/catalog/mod.rs:153–155,205–206`). Keep bounded HTTP pages, detect membership changes and retry. A deletion followed by an insertion preserved total and skipped ID 2 with the current offset cursor (`probe.rs:180–190`). Assemble by ID before building name ranks and search offsets once (`crates/trk-viz-data/src/runs.rs:139–141,170–184`). Guard counts, filter matches and name sorting across a forced small page boundary.

## High • A comparison can contradict its own operands

A recorded loss 2 at steps 0 and 1. B recorded 1 and 5 at steps 0 and 2. At step 1, `compare_runs` returned A=2, B=1, B−A=+1. Adding the midpoint B=3 restored agreement (`probe.rs:220–262`). The direction implied by the printed values reversed.

`Delta` interpolates B and retains those operands privately. MCP looks B up again using a chart cursor that takes the preceding row (`crates/trk-viz-scene/src/compare.rs:462–491`, `crates/trk-viz-scene/src/panels.rs:172–176`, `crates/trk-mcp/src/tools/runs.rs:271–291,317`). The UI readout uses both paths too (`crates/trk-ui/src/compare.rs:734–764`, static inspection).

Expose an aligned sample from `Delta` and derive all three fields from it. Label interpolated values. Keep previous-observation lookup for ordinary chart hovers. Add sparse and dense cases to `crates/trk-cli/tests/mcp.rs:152–164` and check differences within display precision.

## High • The same filter loses a logged score in the UI

The promised shared grammar (`crates/trk-core/src/filter.rs:1–2`) still has two alias resolvers. After logging and sealing `eval/bpb=1.5` without a checkpoint, `bpb<2` matched one run in the store and zero in a directory UI session. Asking for `bpb` explicitly restored the match (`probe.rs:41–55,139–177`).

The store resolves `bpb` to a latest-value column when the project lacks a checkpoint column. The UI considers its loaded checkpoint-only column sufficient and never requests `bpb` (`crates/trk-store/src/summary.rs:45–50,259–263`, `crates/trk-viz-data/src/runs.rs:14–34,120–128,213–216`, `crates/trk-viz-scene/src/session.rs:532–543`). The probe also observed opposite `state:asc` orders from text vs enum sorting (`crates/trk-store/src/summary.rs:357–363,456`, `crates/trk-viz-data/src/runs.rs:229`, `probe.rs:58–66`).

Preserve the explicitly labeled checkpoint column (`crates/trk-ui/src/runs.rs:226–232`). Request exact alias names used by filters or sorts when fallback sets differ. Share alias equivalence and state ordering in core, retaining local optimized filtering. Compare IDs across both evaluators with latest-only, checkpoint-only, mixed and empty projects.

## Medium • Native HTTP clients inherit storage’s OS requirements

`--server` and `--dir` are selected at runtime (`crates/trk-ui/src/main.rs:103–126`). All native clients compile SQL and storage (`crates/trk-viz-data/Cargo.toml:21–25`). Windows lacks the Unix file extension used by `crates/trk-store/src/engine/io.rs:11,68`. The unguarded `libc::syncfs` call at line 96 is absent from the locked libc 0.2.192 Apple bindings (`Cargo.lock:3185–3186`). These are source-level blockers against the design goal in `spec/frontends.md:34`. Gate local access separately and check the HTTP-only package on both platforms. Keep Linux directory tests.

## Medium • Read-only cluster clients can initialize remote storage

The guide promises read-only MCP (`docs/guide.md:84–85`). Both MCP and CLI query pass the flag (`crates/trk-mcp/src/source.rs:42–43`, `crates/trk-cli/src/query.rs:42–44`). Cluster startup honors it for Postgres but opens objects without that mode. A listing error triggers a bucket creation attempt. With an existing cluster ID, no segments and a missing marker, startup writes the marker (`crates/trk-store/src/store.rs:264–289`, `crates/trk-store/src/cluster/objects.rs:174–197`). These are conditional paths verified by inspection. Successful listings against marked buckets need neither operation.

Separate reader connection from writer bootstrap. Test a recording fake object store with list failure, missing marker and existing marker. Require zero create or put requests for readers and retain empty-cluster initialization for writers.
