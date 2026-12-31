# Experiment tracking specification

Draft 1, 30 December 2026. Nothing is built yet. `trk` is a placeholder name.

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
| Several languages using a Rust library | One Rust client core with thin bindings ([clients](clients.md)) |

## What I think

1. **Keep the client protocol at the server boundary.** A logging client sent all 50 test values to a local prototype.
2. **The native app and the WASM test should be one codebase.** Rune compiles to both. That makes two UIs to maintain (React and Rune), not three.
3. **Capture every rank.** The proposed client buffers values on disk before upload.
4. **The client needs no helper process.** A linked Rust library that appends to a file kept every record through `kill -9` in my test, at about 2 µs per write.
5. **Python first, then JavaScript.** Both can use a common Rust library.
6. **Rune is the riskiest choice.** It has no releases and takes no outside pull requests. Keep the Rune app thin so we could replace it.

## Decisions needed

1. **Who is v1 for?** I assume one person or a small team running their own server. Hosting it for the public adds accounts, billing and abuse handling.
2. **Which license?** I suggest Apache 2.0 throughout, so companies can adopt it easily. AGPL for the server would discourage closed hosted copies.
3. **What is it called?**

## Files

- [Client compatibility](compatibility.md) covers scalar logging and limits of the adapter.
- [architecture.md](architecture.md): the Rust parts, storage, speed targets
- [clients.md](clients.md): the Rust client core and language bindings
- [frontends.md](frontends.md): React, Rune and the WASM test
- [roadmap.md](roadmap.md): build order, how each step is proven, main risks
