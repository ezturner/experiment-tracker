# Benchmarks

| Experiment | What it measures |
| --- | --- |
| [Storage](storage/README.md) | File formats, column encodings, range reads, query engines and group commit |
| [Scale](scale/README.md) | Long histories, many writers, metadata filters, traces and browser rendering |
| [Continuous](continuous/README.md) | HTTP queries against a seeded tracker and hardware checks of the four compute shaders |
| [Marin Real Data](marin/RESULTS.md) | Real public Marin 535B (14 runs, 37.1 GB, 480M rows) + 127k catalog ingestion, compression, parity and query benchmarks |

The recorded numbers describe specific hardware and workload sizes. The
[continuous snapshots](continuous/history/) retain the source branch and revision
at measurement time. See [project origins](../PROVENANCE.md) for the history change.

Run the continuous workload from the repository root with the full sample.
Stop any existing server that has the same data directory open. The hardware
verification step needs the [shader build environment](../docs/guide.md#test).

```sh
cargo build --release --locked -p trk-cli
target/release/trk bench seed-marin --mode file
python3 benchmarks/continuous/bench_loop.py --mode file --tag baseline
```

A run over a smaller sample, or one whose answers or hardware checks are not as
expected, prints the reasons and exits with an error. It saves no snapshot.

The storage and scale harnesses have standalone dependencies. Read their
resource requirements before running them.
