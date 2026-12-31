# Core User Flows, Interaction State Machines & Failure Contracts

This document specifies exact client–server choreography, `egui`/`wgpu` interaction state machines, and edge-state contracts so Native Desktop (`trk ui`) and Web WASM (`trk serve`) behave identically with zero ambiguity.

---

## Flow 1: First-Run & Tri-Modal Ingestion

1. **Startup mode selection:**
   - **Mode 1 (`--mode file`):** `trk serve --mode file ./data` (zero DB daemon, flat WAL/Parquet + in-memory summary cache) or direct local folder open in Native Desktop (`trk ui ./data`).
   - **Mode 2 (`--mode local`, default):** `docker compose up -d postgres && trk serve --mode local` (Postgres 17 catalog + local Parquet/dyadic pyramids).
   - **Mode 3 (`--mode cluster`):** `trk serve --mode cluster` (project-sharded Postgres + S3/RustFS behind consistent-hash LB).
2. Seed a sample with `trk bench seed-marin --mode file` or send records to `/v1` from a training script.
3. **Bootstrap fetch:** On launch, `trk-ui` calls `GET /v1/projects`.
   - If `>= 1` project exists and URL has no route, navigate to `/projects/{first_project}/runs` (Screen 1) and display active storage mode (`File | PG+Local | Cluster`) in the 32px top bar.
   - If `0` projects exist, render the single-line actionable empty state on Screen 1 (see State Contracts below).

---

## Flow 2: 10k–127k Runs Table Triage (Screen 1)

1. **Columnar fetch:** UI requests `GET /v1/projects/{project}/runs/columns?sort=updated_at:desc&limit=10000` (`application/vnd.apache.arrow.file`).
   - `trk-viz-data` decodes Arrow IPC directly into typed contiguous column slices (`run_id`, `state`, `step`, `loss_lst`, `bpb_ckpt`, `grad_max`, `spike_count`, `nan_count`, `last_visible_ms`, plus config/summary columns).
   - Footer records `X-Trk-Server-Us` as `srv=0.18ms`.
2. **Instant filter & sort:**
   - Pressing `/` focuses the 28px filter input. Expressions like `lr <= 3e-4 loss < 2.2 state:run` parse synchronously in `trk-viz-data` (`< 2 ms` across 127k rows client-side when loaded, or delegated to `?filter=...` server-side for >10k paginated projects).
   - Clicking any column header toggles `DESC` → `ASC`; header displays explicit provenance suffix `(lst)` / `(sum)` / `(ckpt)`.
3. **Transition to Screen 2 or Screen 3:**
   - Clicking a run row (or `j`/`k` + `Enter`) transitions to `/projects/{project}/runs/{run}?view=lineage&gpu=on&snap=live`.
   - Clicking a non-zero `⚠N` or `▲N` cell jumps directly to `/projects/{project}/runs/{run}/routing?kind=nan` (Screen 3) pre-filtered to that anomaly class.

---

## Flow 3: 5-Second Health & 30-Second Root-Cause Triage (Screen 2)

### Stage A: Cold Open & Auto-Overview (`< 5 s` visual verdict)
1. **Metadata + Catalog fetch:** `GET /v1/projects/{project}/runs/{run}` returns `attempts`, `writers`, `history_parent`, `checkpoint_inputs`, `watermarks`, `git_sha`, `git_dirty`, and the metric catalog.
   - `trk-viz-data` deterministically folds indexed keys (`blocks.N`, `layer_N`, `cNqN`, `>= 4` siblings) into collapsed layer groups (turning Marin's 3,806 keys into 257 groups).
   - `trk-viz-data` matches available metrics against the priority vocabulary (`Marin / OLMo / prime-rl / TorchTitan`) to pick the 6 overview panels and selects the first anomalous layer group (or `grad/norm/stacked_blocks.N.attn.w_o`) for the docked heatmap.
2. **Snapshot-pinned overview query:** UI issues two parallel requests pinned to the head `snapshot`:
   - `POST /v1/.../query` (`kind: "bands"`, `view: "lineage"`, 6 overview metrics, `max_buckets: viewport_px`). Server returns dyadic bands (`< 1 ms`, `~50–200 KB` Arrow IPC, header `X-Trk-Snapshot: 1428`, `X-Trk-Path: pyramid_band`).
   - `POST /v1/.../query` (`kind: "heatmap"`, `view: "lineage"`, active 48-layer group, `max_buckets: viewport_px`).
3. **First frame:** `trk-viz-scene` uploads buffers to `wgpu` (or runs CPU kernel if `gpu=off`) and draws all 6 overview bands + 48-layer heatmap + Trust Strip (`fork@390,250`, `rewind@352,321`, `▲ 3 spikes`, `⚠ 14 NaNs`, `dur/vis` watermarks).

### Stage B: Rewind & Fork Archaeology (`v` key)
1. Pressing `v` (or clicking `[Lineage | Exec | All]` in the top bar) updates `view` and re-queries at the **same pinned `snapshot`**:
   - **`Lineage`:** Stitched parent + surviving attempt pieces; vertical dotted `┆ fork@390,250` hairline (hovering shows all 11 averaged checkpoint URIs & blend weights) and dashed amber `┆ rewind@352,321` hairline.
   - **`Execution`:** Clips viewport to current `attempt_id` (`[resume_step .. max_step]`), isolating live attempt health.
   - **`AllAttempts`:** Renders active lineage at `100%` opacity and draws every abandoned pre-rewind suffix as a **dashed `55%` alpha amber/slate ghost** terminating in an `×` exit marker.

### Stage C: Synchronized Zoom, Crosshair & Outlier Rank Drilldown
1. **Hover Crosshair State Machine:**
   - Moving pointer inside any overview plot or the docked layer heatmap computes `cursor_step = screen_x_to_step(x)` in `trk-viz-scene`.
   - Every visible chart + the layer heatmap renders a synced 1px vertical crosshair at `cursor_step` in the exact same frame (`0` network calls).
   - Each plot's 20px inline header updates its right-aligned monospace readout (`med 1.8421 [1.81..1.92]`); the heatmap header updates (`L31 · step 352,318 · 14.82 · 9.4× med`).
2. **Coarse → Fine Zoom State Machine:**
   - **Drag-brush (`Left-Drag`):** Draws translucent `10%` slate curtain `[step_a, step_b)` with live `Δ steps` readout. On mouse-up, sets `viewport = [step_a, step_b)` immediately; GPU/CPU shader re-projects existing cached data at 120 FPS (zero blank frame).
   - **Wheel zoom:** Scales `[step_min, step_max)` around `cursor_step` (`1.2×` per notch) immediately at 120 FPS.
   - **Background refinement:** Debounced `40 ms` after zoom settles (cancelling any stale in-flight request via sequence token), UI fetches finer resolution at pinned `snapshot`:
     - If `span > 2,048` steps → `kind: "bands"` (or `"chart"` in Rank mode) hitting finer dyadic pyramid width (`X-Trk-Path: pyramid_band | pyramid_writer`).
     - If `span <= 2,048` steps → `kind: "scan"` exact byte-range read (`X-Trk-Path: byte_range_exact`), rendering true raw `f64`/`f32` points with explicit dot markers on NaN/spike steps.
   - When the Arrow response arrives, `trk-viz-scene` swaps the GPU storage buffer atomically between frames.
3. **Band ↔ Outlier Rank Drilldown (`b` key or click `▲` spike marker):**
   - Pressing `b` switches `band=env` → `band=ranks` and issues `POST /query { kind: "chart", step_range: viewport }` (or `kind: "scan"` if zoomed in).
   - `trk-viz-scene` ranks writers by maximum absolute deviation from cross-rank median inside `[step_min, step_max)`, draws the **top 5 outlier writers** in Okabe-Ito foreground colors (e.g., `r07/gpu3`), and draws remaining writers at `15%` alpha slate so the guilty rank pops immediately without spaghetti.
   - Clicking any `▲` spike marker along a chart's top rail executes a 1-click compound action: zooms to `[spike_step - 200, spike_step + 200]`, switches to `band=ranks`, and pins the offending `max_writer` in the header readout.

### Stage D: Layer-Axis Pathology Hunt
1. Clicking any folded layer group in the left sidebar (e.g., `grad/norm/attn.w_o [48] ▲`, or `j`/`k` + `Enter`) issues `POST /query { kind: "heatmap", group: ..., step_range: viewport, snapshot }` and updates the docked 48×step GPU heatmap.
2. Clicking row `L31` inside the heatmap pins a 1px horizontal hairline highlight on `L31` and offers `[Pin L31 to Overview]` inline so the user can inspect `L31`'s exact band/rank curve alongside `train/loss`.

---

## Flow 4: MoE 48×384 Routing & Spike/NaN Jump (Screen 3)

1. **Enter Screen 3:** User presses `3` (or clicks `▲ 3 spikes` / `⚠ 14 NaNs` in Screen 2's Trust Strip).
2. **Parallel queries (pinned to `snapshot`):**
   - `POST /v1/.../query { kind: "routing_sum", step_range: [a, b), view }` → exact `48 × 384` `u64` totals remapped across placement epochs via 256-step prefix blocks (`~1.2 ms` server time) + `observed_steps`, `missing_layers`, and placement epoch boundaries.
   - `POST /v1/.../query { kind: "find", view, limit: 1000 }` → all winning spike and NaN hits after `seq` deduplication.
3. **Interactive brush:** Dragging the 32px Step-Window Brush handles above the 48×384 heatmap throttles `routing_sum` requests (`60 ms` throttle, cancel stale) and swaps the GPU `u64 → RGBA` Inferno/Viridis texture atomically while updating the Imbalance Strip (`max/mean`, `dead_experts`, `hot_expert`, `drop_frac`).
4. **Spike/NaN Jump Back to Screen 2:**
   - Clicking any row in the bottom Anomaly Jump Table (e.g., `⚠ NaN · step 352,320 · att #4 · grad/norm/blocks.31.attn.w_o · r07/gpu3`) navigates immediately to Screen 2 with:
     - `step=352070..352570`
     - `view=all` (automatically activated if `att #4` is a rewound attempt so the crashed suffix is visible!)
     - `band=ranks` with `r07/gpu3` highlighted
     - `layer=grad/norm/stacked_blocks.N.attn.w_o` pinned in the heatmap with row `L31` selected.

---

## Flow 5: Live `rust-gpu` vs. CPU Compute Toggle & 100-Frame A/B Sweep

### Instant Mid-Frame Toggle (`g` key or Top-Bar Segmented Control)
1. Pressing `g` toggles `ComputeMode::GpuRustGpu` ↔ `ComputeMode::CpuRustWasm` without reloading data or resetting zoom.
2. **GPU Path (`ComputeMode::GpuRustGpu`):**
   - Keeps raw/dyadic Arrow series resident in `wgpu::Buffer` (`STORAGE`).
   - Dispatches `trk-shaders` compute passes (`rust-gpu` → `.spv` → `naga` → `.wgsl`):
     1. Viewport culling + parallel min/max/band decimation & optional EMA smoothing.
     2. Direct vertex/instance strip generation into `STORAGE | VERTEX` buffers (`0` CPU readback).
     3. Heatmap quantization (`f32`/`u64` → RGBA texture/quads) for 48-layer norms and 48×384 MoE matrices.
3. **CPU Path (`ComputeMode::CpuRustWasm`):**
   - Executes the exact bit-consistent mathematical kernels in `trk-viz-data` / `trk-viz-scene` on CPU (native Rust or WASM32 SIMD), writes the resulting vertex/texture buffers via `queue.write_buffer`, and draws with the identical render pass.
4. **Stage Timing Instrumentation (22px Footer):**
   - Every frame records monotonic timestamps (CPU wall `Instant` / `performance.now()` + `wgpu` timestamp queries where supported) into a 120-frame ring buffer:
     - `srv`: last `X-Trk-Server-Us` from HTTP response header.
     - `up`: buffer upload microsecond cost (`queue.write_buffer` / staging copy).
     - `cmp`: compute dispatch (GPU pass) or CPU kernel execution time in `µs`.
     - `drw`: render pass submission + draw time in `µs`.
     - `frame` & `fps`: full `eframe` update+render duration in `ms` and rolling FPS.

### Deterministic 100-Frame A/B Benchmark Sweep (`Shift+P` → `[Run 100-Frame A/B Sweep]`)
1. Freezes live SSE/poll updates and locks the current active viewport (`step_min..step_max`, active series, active heatmap).
2. Runs **10 warm-up frames** + **100 measured frames** on `GPU (rust-gpu)` applying a deterministic subtle horizontal pan oscillation (`±1%` viewport per frame so culling/decimation compute passes execute genuinely every frame rather than hitting a static cache).
3. Switches automatically to `CPU (Rust/WASM)` and executes the **exact same 10 warm-up + 100 measured frames** with identical pan offsets.
4. Restores the original `viewport` and `ComputeMode`, updates the profiler popover with p50/p95 per stage (`upload`, `compute`, `draw`, `frame`), computes `speedup_x = cpu_p50_frame / gpu_p50_frame`, and enables `[Copy TSV]` for direct inclusion in benchmarks and PRs.

---

## State Contracts (Loading, Streaming, Live/Stale, Empty, Fallback, Error)

Every non-happy state obeys strict anti-AI-slop rules: **zero blocking modals, zero giant spinners, zero blank canvas flashes, terse engineering tokens only**.

| State | Trigger | Exact Wireframe Behavior |
| --- | --- | --- |
| **1. Cold Load (first fetch)** | Opening a run or screen before first Arrow payload arrives | Render full wireframe shell, axes, and step bounds immediately; show terse `fetching snap=head...` in panel header (`#8A93A2`). Never block input or show centered spinner overlays. |
| **2. Coarse → Fine Zoom** | Drag-brush or wheel zoom triggers background Arrow fetch | Keep coarse dyadic curve rendered continuously at 60–120 FPS; display tiny pulsing `·` dot next to `srv` timing in footer while in-flight; swap buffer atomically on arrival. |
| **3. Live Tail (`snap=live`)** | Active `running` run; SSE (`GET /v1/.../stream`) or 1–2s `since_snapshot` poll | Merge incremental delta (`~3.8 KB`) into `trk-viz-data` live ring; increment footer `snap=1429 · dur=393,217 · vis=393,217`. If user manually zoomed away from the right edge, **do not yank the viewport** — show subtle `[Live →]` button in step bar to re-snap. |
| **4. Stale Running Watermark** | `state == running` AND `now - last_visible_ms > 30,000` | Do **not** falsely label as `crashed`. Highlight footer watermark and Screen 1 state glyph in amber (`◐ stale 42s · dur=393,216 · vis=393,216`). |
| **5. Pinned Historical Snapshot** | User clicked `snap=1428` to freeze or opened a shared URL with explicit `snap=` | Freeze SSE merges; show amber lock token `snap=1428 [pinned · Resume Live]` in footer so every query/screen remains bit-reproducible. |
| **6. Empty Project / Empty Filter** | `0` runs in project, or filter matches `0` rows | Single-line inline message inside the empty table body:<br>• Empty project: `No runs found. Seed Marin sample: trk bench seed-marin   [Copy]`<br>• Empty filter: `0 / 127,114 runs match filter.   [Reset Filter (Esc)]` |
| **7. Non-MoE Run on Screen 3** | Run has no `FixedCounts` routing series | Collapse top MoE heatmap to one 28px hairline bar (`No FixedCounts MoE routing series in this run`) and expand the Spike/NaN Jump Table to `100%` workspace height. |
| **8. WebGPU Unavailable (WebGL2)** | Browser lacks `navigator.gpu` or adapter creation fails | Auto-select `ComputeMode::CpuRustWasm` + `WebGL2` renderer; disable `GPU rust-gpu` radio with tooltip `WebGPU unavailable: CPU/WASM + WebGL2 active`; label footer explicitly `CPU [WASM] · WebGL2`. Full 60+ FPS interactivity preserved. |
| **9. Server Unreachable / 429 / 503** | Network drop, server busy (`429`), or unavailable (`503`) | Keep last good `snapshot` rendered and interactive (pan/zoom cached data still works!). Show a single non-blocking 24px amber/vermilion inline strip directly under the top bar: `503 Unavailable — retrying in 3s (last good snap=1428)  [Retry Now]`. |
| **10. Deleted/Detached Parent or 404** | URL points to unknown run or evicted snapshot | Show crisp inline 2-line error inside CentralPanel naming the exact HTTP code (`404 NotFound: run 'foo' not found`) + single action `[Back to Runs (1)]`. |
