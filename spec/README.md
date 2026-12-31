# Experiment tracking specification

Draft 2, 30 December 2026. Nothing is built yet. `trk` is a placeholder name.

[Motivation](motivation.md) describes the workloads and open questions.

The server and storage are Rust, the main website is React, and the native apps are Rust using Rune.

## What was asked for

| Request | How this spec reads it |
| --- | --- |
| The whole thing | Logging, storage, server, a website for comparing and sharing runs, and native apps |
| Don't reinvent Kubernetes or MLflow | No job scheduling, pipelines, model serving or model registry |
| Snappy, great ergonomics | Speed targets that fail the build when missed ([architecture](architecture.md#speed-targets)) |
| Existing scripts | Set the client’s server URL to use the [compatibility layer](compatibility.md) |
| Rust, with React for the front end | One Rust binary that serves the React app |
| A Rust WASM web front end as a test | A second web UI, judged against React on the same screens ([front ends](frontends.md)) |
| Native apps with Rune | [anomalyco/rune](https://github.com/anomalyco/rune), a Rust UI framework that draws on the GPU |
| Responsive at sizes that lock up other tools | A [reference dashboard](architecture.md#reference-dashboard) that CI must keep fast |
| Docker and k3s locally, a Helm chart for teams | One image for both ([running it](architecture.md#running-it)) |
| Postgres or CockroachDB, whichever is faster | Postgres, for runs and users only ([why](storage.md#why-postgres-for-runs)) |
| Two stores behind one data access layer | A SQL store and a metric store, each replaceable ([data access layer](data-access.md)) |
| Several languages using a Rust library | One Rust client core with thin bindings ([clients](clients.md)) |

## What I think

1. **Keep the client protocol at the server boundary.** A logging client sent all 50 test values to a local prototype.
2. **The native app and the WASM test should be one codebase.** Rune compiles to both. That makes two UIs to maintain (React and Rune), not three.
3. **Capture every rank.** The proposed client buffers values on disk before upload.
4. **The client needs no helper process.** A linked Rust library that appends to a file kept every record through `kill -9` in my test, at about 2 µs per write.
5. **Python first, then JavaScript.** Both can use a common Rust library.
6. **The database is not what makes this fast.** Precomputing zoomed-out data and drawing on the GPU are. In [our benchmark](../benchmarks/scale/README.md), precomputing made Postgres about 90 times faster at charts. Moving the same data out of Postgres into plain files saved about one more millisecond per chart.
7. **Rune is the riskiest choice.** It has no releases and takes no outside pull requests. Keep the Rune app thin so we could replace it.

## Decided

- **License:** MIT.
- **Audience:** ML researchers, and teams like Prime Intellect and Marin, running their own server. No public hosting in v1.
- **Storage:** two main stores behind one [data access layer](data-access.md), so either can be swapped by changing a setting. Runs and users go in SQLite locally or Postgres for teams. Metric history goes in our own files, the fastest option tested.

## Still open

1. **What is it called?**
2. **Are rollout traces in v1?** They're the largest data `prime-rl` records. I've left them out until someone there tells us what they need.

## Files

- [motivation.md](motivation.md): the problem, the evidence, and what we still don't know
- [Client compatibility](compatibility.md) covers scalar logging and limits of the adapter.
- [architecture.md](architecture.md): the Rust parts, speed targets, ways to run it
- [data-access.md](data-access.md): the data access layer, what every storage backend must agree on, and how to add one
- [storage.md](storage.md): what is behind it, and why
- [clients.md](clients.md): the Rust client core and language bindings
- [frontends.md](frontends.md): React, Rune and the WASM test
- [roadmap.md](roadmap.md): build order, how each step is proven, main risks
