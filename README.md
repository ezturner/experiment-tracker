# Experiment Tracker

`trk` records machine learning runs and helps you investigate what changed
between steps, ranks and restarts. Zoom from an entire training run to a
single spike, compare a fork with its parent, or inspect a slow GPU alongside
the rest of the cluster. The desktop and browser apps share the same Rust UI.

## Try it locally

With [rustup](https://rustup.rs/) installed, run these commands from the repository
root. File mode stores the sample in `data/file` without a database service.

```sh
cargo build --release --locked -p trk-cli
target/release/trk bench seed-marin --mode file --runs 40 --steps 32768
target/release/trk serve --mode file
```

In a second terminal, inspect the sample over HTTP or open the desktop app.

```sh
curl -fsS http://127.0.0.1:8080/v1/projects/east/runs/marin-535b-hero/health
cargo run --release --locked -p trk-ui -- --server http://127.0.0.1:8080
```

The server exposes the API on loopback. For the browser app, follow the
[web build instructions](docs/guide.md#look-at-runs). The [user guide](docs/guide.md)
also covers PostgreSQL, cluster storage, SQL, traces, rollouts and MCP.

## Deploy the server

Build the [server and web UI image](Dockerfile) with `docker build -t experiment-tracker:0.1.0 .`
(or run `docker compose --profile app up --build -d` to build and serve locally).
The [deployment guide](docs/deployment.md) covers Docker, the [Helm chart](charts/experiment-tracker/)
and [k3s profiles](deploy/k3s/). Start with a single volume, add a PostgreSQL
catalog, or run multiple servers sharing PostgreSQL and S3-compatible storage.
All three modes use Parquet for metrics and DataFusion for read-only SQL.

## Log your own metrics

With the server still running, send ten points using the Python standard library.

```sh
python3 examples/log_metrics.py
```

The [example](examples/log_metrics.py) creates a run, starts an attempt and registers
a writer. It sends a batch with a sequence number, seals it into a Parquet segment, then
reads the count back through the SQL endpoint and the samples from the segment. A retry
of the same batch keeps the count at ten.

Existing scripts can use an [optional compatibility layer](spec/compatibility.md).
Build the CLI with `--features compat` to include it.

## Repository map

| Path | Contents |
| --- | --- |
| [`crates/`](crates/) | Native CLI, HTTP server, storage, SQL, MCP and visualization crates |
| [`compat/`](compat/) | Optional protocol adapter |
| [`shaders/`](shaders/) | GPU kernels and the standalone shader builder |
| [`spec/`](spec/README.md) | Data model, architecture, protocols, UX and proposed extensions |
| [`benchmarks/`](benchmarks/README.md) | Storage, scale and end-to-end experiments |
| [`tools/store-interface/`](tools/store-interface/README.md) | Conformance tests compiled from the data access specification |

## Development

```sh
cargo test --release --locked
cargo test --release --locked --workspace --all-features
cargo test --release --manifest-path tools/store-interface/Cargo.toml
```

File-mode tests run locally. To require the PostgreSQL and object storage tests,
[bring up the development services](docs/guide.md#test) and set `TRK_REQUIRE_PG=1`
and `TRK_REQUIRE_CLUSTER=1`. The generated shaders are checked in.

## License

[MIT](LICENSE). The bundled fonts have separate [notices](PROVENANCE.md#licensing).
[Project origins](PROVENANCE.md) describes how the history was extracted.
