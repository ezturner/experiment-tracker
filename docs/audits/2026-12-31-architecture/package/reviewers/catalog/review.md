# Catalog, lineage and benchmark evidence

Release probes used disposable file stores. `probe.rs` asserts expected behavior. `bench_probe.py` exercised the actual HTTP requests on an ephemeral loopback server and simulated the GPU process returning 1. No cluster or GPU runs were performed here.

## Critical — Reseeding can delete a real sweep

The guide promises to refuse user runs (`docs/guide.md:40–43`). I created a three-sample run named `east/lr-sweep-00008`, sealed it and ran `bench seed-marin --mode file --runs 0 --steps 4096`. In group `my-study` the CLI refused and all samples survived. In group `lr-sweep` it reported success. After reopening, the name, ID and Parquet file were gone.

`crates/trk-store/src/seed/mod.rs:535–546` accepts six fixed names or the group and number pattern in `seed/light.rs:72–80`. The generator purges accepted IDs and deletes their files after publication (`seed/mod.rs:618–675`, `engine/mod.rs:647–651`). A later recount failure cannot undo that commit. Record generator ownership in the catalog, validate it at publication and refuse ambiguous legacy data. Extend `crates/trk-store/tests/seed.rs:295–309` with the collision and reopen cases.

## High — A fork can lose its pinned value during compaction

I sealed value 1 at revision 2 and its correction 9 at revision 3. Forking at 2 before compaction preserved 1. Committing that fork while the merge was building left pin 2 registered and advanced the floor to 3. The child changed from [1] to an empty successful scan and remained empty after restart.

`crates/trk-store/src/engine/compact.rs:121–178` reads pins before building. `catalog/state.rs:853–868` validates the input paths alone, and `engine/query.rs:114–120` trusts inherited pins. Under the catalog writer lock, reject and replan a lossy swap if a current pin splits the retired inputs’ revision span. Dropped rows can raise the output’s minimum revision. Keep both schedules in `fork_and_compact` as regression cases.

## High — An ancestor’s bounds can change after a fork

With steps 0 through 99, I restarted without a resume step and forked before the new attempt logged data. Writing step 50 cut both the historical parent and child from 100 rows to 50, including after reopening. Separately, forking at 79 then 49 returned 80 inherited rows instead of 50. Both violate `crates/trk-core/src/model.rs:179–182`.

`crates/trk-store/src/store.rs:581–593` reads current attempt minima and overwrites the inherited cutoff at each hop. `lineage.rs:30–40,99–112` applies those bounds even to older revisions. Derive implicit starts at the pinned revision and propagate the minimum cutoff. Assert exact steps independently because the reference checker reuses the resolved pieces (`check.rs:181–188,688–696`).

## Medium — Preexisting metric IDs change the generated data

Pre-registering `moe/layer_1/expert_counts` in empty `east` reduced the seeded hero’s routing result from 18,432 to 18,048 rows. Layer 1 returned zero. Seeding and segment integrity checks succeeded in both cases. The HTTP metric registration handler permits this setup (`crates/trk-server/src/routes.rs:204–211`).

`crates/trk-store/src/catalog/state.rs:760–771` reuses existing IDs. `seed/mod.rs:550–555,319–329` infers each ID by adding a layer offset to the first. Pass the actual ID and logical layer together, sorting by ID where required. Compare per-layer counts against a fresh seed.

## Medium — Benchmark success can hide missing work

The continuous suite specifies a full sample (`benchmarks/README.md:13–20`). As a negative control I used the quickstart fixture (`README.md:15`). The loop saved a normal snapshot with 46 runs, zero routing rows and the simulated failed GPU exit. The reported routing path was `byte_range_exact`. All 15 warm calls returned `cache`. Check fixture size and result shapes, record cold and warm paths separately and propagate verifier failures (`benchmarks/continuous/bench_loop.py:53–89,158–164,178–203`).

Separately, the 37.42M samples/s and recovery table in `benchmarks/storage/README.md:174–183` describes a standalone prototype. It syncs whole binary payloads but reads one value to synthesize 50 dashboard values, reuses sequence 1, cleanly joins its worker and counts length-prefixed records only for mode B (`benchmarks/storage/rust-bench/src/main.rs:861–878,949–979,1065–1104`). Production rejects changed payloads under a reused sequence (`crates/trk-store/src/engine/wal.rs:249–265`). Relabel the count and separately verify acknowledged data and retries after interrupting the real store, extending `crates/trk-store/tests/store.rs:171–214`.
