# Let desktop builds opt out of directory access

The quick start uses HTTP (`README.md:23`). The desktop guide also promises direct access (`docs/guide.md:123–127`). Commits `37618ce` and `1650eb9` added the local store and SQL to every native build. Yet the HTTP client posts SQL and decodes Arrow independently (`crates/trk-viz-data/src/client.rs:314–319,373–376,451–454`). Only `crates/trk-viz-data/src/local.rs:126–130` executes SQL inside the client.

Adjacent `dependency_graph.py` first checked for identical UI dependency sets in a temporary manifest copy. Suppressing only `crates/trk-viz-data/Cargo.toml:21–25` gave these locked, offline Cargo counts of distinct package versions including the root, normal edges only.

| UI target | Current | Modeled HTTP only |
|---|---:|---:|
| Linux x86-64 | 451 | 242 |
| Windows MSVC x86-64 | 431 | 217 |
| macOS ARM64 | 431 | 214 |
| WASM | 156 | 156 |

These are resolver results. Build times, binary sizes and cross-platform compilation remain unmeasured. Linux CLI, server and MCP dependency sets stayed identical. MCP reaches shaders through the scene crate without pulling in wgpu. The scene’s server dependency is test-only (`crates/trk-viz-scene/Cargo.toml:10–21`). MCP does prepare unused draw buffers (`crates/trk-mcp/src/tools/runs.rs:265–272`). One 2,048-bucket strip packed 65,536 bytes on CPU. Clearing the GPU vector preserved the control’s deltas (`probe.rs:193–217`). Defer packing until rendering as a separate change.

Make local SQL, storage and Tokio optional together. Forward a default-on directory feature from `trk-ui` and enable it explicitly for scene tests (`crates/trk-viz-scene/src/session.rs:1082–1099`). Keep it off by default in `trk-viz-data` so the scene’s normal dependency cannot re-enable it. Gate both `--dir` and its Clap conflict, plus launch and client branches (`crates/trk-ui/src/main.rs:67–74,103–126`, `crates/trk-viz-data/src/client.rs:228–254,276–289`).

Porting storage first would leave HTTP users compiling DataFusion and Postgres. Windows server support also needs separate signal handling (`crates/trk-server/src/lib.rs:218–223`). Start with isolated `cargo check --locked -p trk-ui --no-default-features` on Windows and macOS. Require zero normal paths to store or SQL, verify HTTP SQL remains available, and retain Linux’s seeded directory test (`crates/trk-viz-data/src/local.rs:173–189,229–237`).
