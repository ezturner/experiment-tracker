# What was run

[Report](README.md) · [Findings](findings.csv) · [The audit's own checks](package/CHECKS.md)

Everything ran on one Linux machine under heavy load, with Rust 1.99.0 (1.99.1 for the Rune app), PostgreSQL and RustFS
in containers, and no physical GPU. Nothing was run on Windows or macOS. The branch holds `main` up to `0fa87bf` (#9).

## The branch

| Check | Result |
|---|---|
| Workspace tests, release build, all features, PostgreSQL and cluster required | 25 suites, 498 passed, 0 failed, 0 ignored |
| Formatting, and Clippy with warnings as errors: workspace, web target, desktop app without the storage engine | passes |
| `tools/store-interface` | 5 passed |
| Rune app in `apps/trk-rune`: formatting, Clippy, tests | 10 passed |
| Benchmark controller (`test_bench_loop.py`) | 6 passed |
| Helm chart contract (`deploy/test_chart.py`) | 3 passed |
| Docker image: build, start, log and verify samples, restart, verify them again | passes |
| Web UI in headless Chromium, WebGPU on a software renderer: all seven screens, windows without samples, pinning a matrix | every screen draws, no error in the console or the server's log |

The audit counted 321 tests in the workspace. The tests that came with each fix are listed in `findings.csv`.

## The audit's probes, before and after

The probes say what the audit thought should hold, so most of them failed on purpose. *Before* is `main` at `2f9dc76`,
*after* is this branch. Each cell is passed / failed. Six suites ran from a copy whose setup was adapted to this branch,
as [adapted-probes.diff](adapted-probes.diff) shows. Every score, delta and count they expect is the audit's.

| Suite | Before | After | Notes |
|---|---|---|---|
| api | 1 / 5 | 6 / 0 |  |
| architecture | 2 / 5 | 7 / 0 |  |
| catalog | 2 / 6 | 8 / 0 |  |
| client_state | 1 / 8 | 9 / 0 |  |
| data_correctness | 2 / 4 | 6 / 0 |  |
| durability | 5 / 6 | 11 / 0 |  |
| evals | does not compile | 11 / 1 | Adapted to changed types. `single_writer_and_explicit_hash_controls` scores a checkpoint by the summary of its run. `main` scores logged samples only, has a test for that, and failed this probe too. |
| integrations | 2 / 7 | 9 / 0 |  |
| operations | 2 / 3 | 5 / 0 | Adapted: the first summary of a run now waits for the one thread that two probes hold, so it is taken before. Without that they stop in their setup. |
| sql | 1 / 8 | 8 / 1 | `pinned_join_replays_after_a_correction` asks for history in `runs`, which does not exist yet (R11). Answers name that table now. |
| store_cluster | 0 / 10 | 10 / 0 |  |
| ui | 0 / 11 | 11 / 0 | Adapted to #9, which renamed one button and moved the edge that another probe drags. |
| boundary | 0 / 3 | 3 / 0 |  |
| budget | 0 / 2 | 2 / 0 |  |
| canary | 2 / 0 | 2 / 0 |  |
| compare | 1 / 3 | 4 / 0 | Adapted to changed types. |
| descendant | 0 / 1 | 1 / 0 |  |
| endpoint | 1 / 0 | 1 / 0 |  |
| handoff | does not compile | 1 / 1 | Adapted to changed types and to the newer text of the copied call. `handoff_smoke_only_exercises_ingestion` shows that the smoke check misses broken segment storage. It no longer does (R44), so the probe fails. |
| identity | 2 / 2 | 3 / 1 | `identity_raw_run_and_literal_display_slug_distinct` wants a run of its own for the second of two names that share a slug. That name is refused instead (R27). |
| ordering | 0 / 1 | 1 / 0 |  |
| ownership | 0 / 3 | 3 / 0 |  |
| parity | 0 / 1 | 0 / 1 | It shows that comparing debug output misses a changed row. That is a property of Arrow. The repository compares values now (R45). |
| provider | 1 / 0 | 1 / 0 |  |
| publication | 2 / 3 | 5 / 0 |  |
| recount | 0 / 1 | 1 / 0 |  |
| slots | 0 / 1 | 1 / 0 |  |
| transcripts | 0 / 4 | 4 / 0 | Adapted to #9, which moved and renamed the button that copies an episode. |
| upgrade | 2 / 2 | 2 / 2 | `prior_sealed_ack_must_stay_idempotent` and `failed_open_must_preserve_both_logs` write a batch that is too large to replay. It is refused now (R02), so they stop in their setup. |
| **Total** | 29 / 100 | 136 / 7 | |

To replay them, copy `package/` to `target/architecture-review-0af86bf/` and follow [its instructions](package/README.md).
For the adapted suites, apply `adapted-probes.diff` in that copy with `patch -p0`.

## What the tests show, and how far

- Most new tests were run against the old code first and failed there. Where a test needs a type that `main` does not
  have, the audit's probe shows the failure instead.
- The workspace tests were repeated while other work kept the machine at a load of up to 270. That brought out X8 and five
  tests that depended on timing, which no longer do.
- Cluster tests start several nodes in one process against real PostgreSQL and S3. Crashes are simulated by dropping a
  node, aborting a task or cutting files, not by cutting power.
- The tests of the UI run without a window. In the browser, screens were opened by their links and looked at, and the
  matrix was pinned and let go again. Other keys and clicks were not tried there, and neither was the desktop window.

## Not run

- Any check on Windows or macOS. The HTTP-only desktop build was type-checked for Windows only.
- The Kubernetes commands in the deployment guide. The chart's contract tests ran.
- The benchmark's GPU verifier, which needs a GPU. It was stubbed.
- An upgrade of a real store with production data. Upgrades were tested on stores that tests made with the older format.
