# Front ends

> See the [user guide](../docs/guide.md#look-at-runs) for current screens, shortcuts and build commands.

One Rust UI codebase — **`egui` (`eframe` + `egui_wgpu`)** — renders the strict minimalist wireframe on **both Native Desktop (Vulkan/Metal/DX12) and Web WASM (WebGPU + WebGL2 fallback)**, powered by custom on-disk **`rust-gpu`** compute shaders with a live **GPU vs. CPU/WASM toggle and honest microsecond timing HUD**.

All data handling, scene math, and shaders live in decoupled Rust crates (`trk-viz-data`, `trk-viz-scene`, `trk-shaders`), so the UI shell stays thin and swappable (e.g., for testing `anomalyco/rune` later without rewriting any data or shader logic).

```text
 ┌─────────────────────────────────────────────────────────────────────────┐
 │  trk-ui (egui + eframe + egui_wgpu — Native Desktop + Web WASM)         │
 │  Minimalist wireframe chrome (hairlines, monospace, virtualized tables) │
 │  + custom `egui_wgpu::CallbackTrait` (compute in `prepare`, draw in     │
 │    `paint`, per-viewport state keyed by `egui::Id`)                     │
 └───────────────────────────┬─────────────────────────────────────────────┘
                             │
      ┌──────────────────────┴──────────────────────┐
      ▼                                             ▼
 ┌──────────────────────────────────────┐  ┌────────────────────────────────────┐
 │ trk-shaders (checked-in `.wgsl` built│  │ trk-viz-scene + trk-viz-data       │
 │ via the [shader builder](../shaders/build-shaders/) from       │  │ (pure Rust, native + wasm32)       │
 │ excluded `shaders/trk-gpu-kernels`   │  │ Arrow IPC (LZ4/raw) decode, deltas,│
 │ using on-disk `rust-gpu` v0.11.0)    │  │ CPU reference kernels, `f64` hover │
 └──────────────────────────────────────┘  └────────────────────────────────────┘
                             │
                             ▼
                    trk-core (Data model & Arrow schemas)
```

See [spec/ux/](ux/README.md) for the wireframe design tokens, anti-AI-slop rules, public training config coverage, 3-screen MVP site map, keyboard map, and interactive flows.

## Why `egui` + `egui_wgpu` + `rust-gpu`

1. **Proven Native + WASM single codebase:** The exact rendering architecture behind **Rerun**. One `eframe` app runs identically on Linux/macOS/Windows and in browsers via WebAssembly.
2. **Minimalist wireframe + rich GPU graphics:** Flat hairline chrome, monospace `tabular-nums`, virtualized 10k–127k run tables (`egui_extras::TableBuilder`), and zero dashboard-config clutter — while `wgpu` renders anti-aliased min/max/median band envelopes, spike markers, 48-layer heatmaps, and 48×384 MoE routing matrices at 60–120 FPS.
3. **Arbitrary client-side WASM data handling:** Decoding Arrow IPC (LZ4 via pure-Rust `lz4_flex` or uncompressed — **never** C `zstd-sys` on `wasm32`), merging `since_snapshot` deltas, evaluating derived expressions, and filtering 127k runs all execute natively in Rust/WASM.

## On-Disk `rust-gpu` Shader Pipeline & Hard WGSL Guardrails

Browser WebGPU consumes **WGSL**, while native `wgpu` consumes SPIR-V or WGSL. To avoid nightly toolchain collisions with the main workspace and WebGPU validation failures, `trk` enforces **six non-negotiable shader guardrails**:

1. **Isolated SPIR-V guest crate:** `shaders/trk-gpu-kernels` (with its own `rust-toolchain.toml` pinned to `nightly-2026-09-25` matching `../rust-gpu` `v0.11.0`) is **excluded** from the root Cargo `[workspace]`.
2. **On-disk build + checked-in WGSL:** the [shader builder](../shaders/build-shaders/) invokes `spirv-builder` → `.spv` → translates via `naga` (matching `egui_wgpu::wgpu`'s naga version) → validates with **`naga::valid::Validator` under `Capabilities::empty()`** (zero native-only extensions) → writes `crates/trk-shaders/generated/*.wgsl` on disk and commits them. Normal `cargo build` and `trunk build` (`wasm32-unknown-unknown`) run on stable Rust using `include_str!` with zero nightly dependency. *(Each kernel may also retain a handwritten `.wgsl` fallback if `naga` rejects a specific `rust-gpu` SPIR-V pattern; CI verifies parity.)*
3. **Strictly 32-bit WGSL-portable primitives & Uniforms only:**
   - **Forbidden in shaders:** `f64`, `i64`, `u64`, `#[spirv(push_constant)]`, and `bool` in storage/uniform buffers.
   - **Required inputs:** `f32`, `u32`, `i32`, `vec2<f32>`, `vec4<f32>`, and 16-byte-aligned `#[spirv(uniform)]` structs.
   - `trk-viz-scene` rebases `step: i64` / `time_ms: i64` relative to `viewport_origin_i64` into `f32` (`(x - origin) as f32`), passes explicit `nan_inf_mask: u32` flags (since WGSL implementations may assume fast-math without NaN/Inf), and normalizes `u64` MoE routing counts to `f32` density on CPU before upload.
4. **WebGL2-safe render pipelines (`prepare` vs. `paint`):**
   - **All compute passes run strictly inside `egui_wgpu::CallbackTrait::prepare()`** on `egui_encoder`, NEVER inside `paint()`.
   - Per-viewport resources and uniform buffers are **keyed by `egui::Id`** inside `CallbackResources` (preventing multi-panel uniform clobbering across 6–50 charts). Compute dispatches **only when data, viewport, or compute mode changes** (dirty flag).
   - **Render shaders (`vertex`/`fragment` in `paint()`) bind ONLY Uniforms, Vertex Attributes (`VERTEX`), and 2D Textures (`TEXTURE_BINDING`) — ZERO `STORAGE` bindings** — so the exact same render pipeline runs cleanly on Vulkan, Metal, DX12, WebGPU, **and** WebGL2!
5. **Exact parity contract (GPU vs. CPU):**
   - The `g` toggle switches **only who populates the vertex / texture buffer** (`GPU [rust-gpu]` compute pass vs `CPU [Rust/WASM]` reference kernel). The active `wgpu::Device` and render pipeline never change mid-frame.
   - Bucket indices and counts match **bit-exact**; plotted screen geometry matches within **`<= 0.5 px`**; all numeric hover/crosshair readouts use exact **CPU `f64`** values.
   - When a browser starts on WebGL2 (no WebGPU compute), GPU compute mode is disabled at startup and labeled `CPU [WASM] · WebGL2` honestly.
6. **WASM runtime hygiene & honest GPU timing:**
   - Use **`web_time::Instant`** everywhere (never `std::time::Instant`, which panics on `wasm32-unknown-unknown`).
   - Browser WebGPU quantizes hardware timestamps to `100 µs` (or hides `TIMESTAMP_QUERY`). The HUD separately labels **CPU encode/upload µs** and **GPU execute µs** (displaying `n/a` when hardware timestamp queries are unavailable, or averaged per-dispatch time across repeated dispatches in the 100-frame A/B sweep).
   - MVP keeps WASM single-threaded / transferable-`ArrayBuffer` without requiring `COOP`/`COEP` headers, avoiding cross-origin embed conflicts with Perfetto.

## Navigation chrome across frontends

- **`trk-ui` (egui desktop & web):** uses a full-height collapsible left navigation rail (`Panel::left("trk_sidebar")`) with vendored SVG icons (Screens 1–7, SQL drawer, bottom-docked expand toggle and full-page Settings), a simplified context top bar (page title, project/run selector, `Display ▾`, command palette pill), and `REM`-derived sizing tokens (`crates/trk-ui/src/theme.rs`).
- **`trk-rune` (native Rune desktop):** currently retains top-bar screen tabs, SQL, and Settings button over the shared `trk_viz_scene::theme::size` tokens (`apps/trk-rune/src/chrome.rs`); both frontends share `trk_viz_scene::Scene` and full-page Settings semantics.

## Traces and Perfetto

- **Cross-GPU flame graphs & slow-GPU diffs** render natively in the `wgpu` canvas via `trk-viz-data`.
- **Single-GPU timelines** open in self-hosted [Perfetto](https://perfetto.dev/docs) (Apache 2.0) served same-origin from `trk-server`.

## Judging the WASM test

The same `trk-ui` binary is measured side by side on Native Desktop vs. Browser WASM (WebGPU & WebGL2) against these gates:

| Measure | Target |
| --- | --- |
| Uncached WASM bundle size (Brotli) & localhost first chart | Tracked in CI; target `<= 500 ms` localhost first draw |
| Frame time on Marin overview + 48-layer heatmap + 48×384 MoE routing | `<= 16 ms` (60+ FPS), `<= 8 ms` on desktop GPU |
| 10k–127k virtualized Runs Table scroll & filter | `<= 16 ms` frame time, `< 5 ms` filter |
| `GPU (rust-gpu)` vs `CPU (Rust/WASM)` parity & speedup | Exact bucket/count parity, `<= 0.5 px` geometry parity, honest CPU-encode vs GPU-exec timing table across Native Vulkan/Metal and Chrome WebGPU |
