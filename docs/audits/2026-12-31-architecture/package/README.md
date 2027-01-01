# Replay the architecture audit

Start with the [release assessment](REVIEW.md), [findings table](findings.csv) or [check results](CHECKS.md). Save a copy of the ZIP before running `cargo clean`. All artifacts are under the ignored Cargo target directory.

## Environment

The reference checkout was `0af86bf9b00a63e2780610c1eceba6b3aa914ec8`. The audit used Linux, Rust 1.99.0, Python 3, the locked dependencies and the native libraries needed by the workspace. Tests link to release artifacts. The audit harness targets this revision. Races, injected failures, allocation sizes and timings can vary.

Extract the ZIP into the checkout’s `target/` directory so this file lives at `target/architecture-review-0af86bf/README.md`. Several headless tests include the checkout’s actual UI modules by relative path. Run these commands from the repository root. The runner builds with Cargo, strips inherited `TRK_` variables for test runs and places disposable binaries in temporary directories. Allow space for a release build and synthetic fixtures.

## Run targeted regressions

```sh
audit=target/architecture-review-0af86bf
python3 "$audit/run.py" --help
python3 "$audit/run.py" sql durability catalog
python3 "$audit/run.py" evals ui client_state
python3 "$audit/run.py" --extra endpoint compare transcripts
```

Run each command independently. A nonzero exit is expected on this revision where an assertion detects the reported behavior. Compare actual values with the corresponding evidence log. A compiler or service startup error is a separate setup failure.

## Reproduce the full audit suites

```sh
python3 "$audit/run.py"
python3 "$audit/run.py" --extra
python3 "$audit/run.py" --cluster store
```

The first invocation skips five service-dependent tests. The third repeats five local store checks and includes five service checks. The published totals count the store suite once, using the cluster run. It requires Docker Compose and the project’s PostgreSQL and RustFS images. It provisions a unique project on loopback ports, waits for the services, then removes its own project and volumes. The lease case alone waits 72 seconds. The probes inject failures in disposable fixtures.

## Additional experiments

```sh
python3 -B "$audit/reviewers/architecture/dependency_graph.py"
python3 -B "$audit/reviewers/catalog/bench_probe.py"
```

The graph experiment uses offline Cargo metadata and a temporary manifest copy. The benchmark experiment requires the release `target/release/trk` binary from the earlier build. It uses a small local fixture and a simulated failed GPU verification. Its final assertion is expected to fail on this revision.

## Existing check commands

```sh
cargo fmt --all -- --check
cargo clippy --offline --locked --workspace --all-targets --all-features -j 6 -- -D warnings
cargo clippy --offline --locked -p trk-ui --target wasm32-unknown-unknown -j 6 -- -D warnings
cargo test --release --locked --offline --manifest-path tools/store-interface/Cargo.toml
python3 deploy/test_chart.py
```

The following two commands assume a fresh disposable cluster with the repository’s test connection variables set. The audit required both PostgreSQL and cluster mode to prevent silent skips. The extended run is a rerun of a subset of the workspace.

```sh
TRK_REQUIRE_PG=1 TRK_REQUIRE_CLUSTER=1 cargo test --release --locked --offline --workspace --all-features -j 8
TRK_REQUIRE_PG=1 TRK_REQUIRE_CLUSTER=1 TRK_SEEDS=100..140 cargo test --release --locked --offline --all-features --workspace --test conformance
```
