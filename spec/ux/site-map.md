# Site Map, `egui` Wireframe Architecture, and Interaction Map

Both Native Desktop (`trk ui`) and Web WASM (`trk serve`) compile from the single `trk-ui` crate (`egui` + `eframe` + `egui_wgpu`) and share the exact same screen graph, layout proportions, and deterministic URL/deep-link state grammar.

MVP builds **3 surgical wireframe screens** (zero drag-and-drop dashboard layout editor, zero marketing chrome) plus two lightweight transient overlays (`Cmd+K` Command Bar and `Shift+P` Compute A/B Benchmark Popover).

---

## 1. Route & State Serialization Grammar

Every user-visible state serializes deterministically into a URL (Web WASM) or copyable deep link (`trk://...` on Native Desktop). Refreshing or sharing a link reproduces the exact viewport, snapshot pin, and compute mode.

| Route | Screen | Scope | Query Parameters (Exact Keys) |
| --- | --- | :---: | --- |
| `/projects/{project}/runs` | **1. Runs Table** | **MVP** | `q=<expr>`, `sort=<col:asc\|desc>`, `cols=<c1,c2>`, `sel=<r1,r2>` |
| `/projects/{project}/runs/{run}` | **2. Run View** | **MVP** | `view=lineage\|exec\|all`, `attempt=<id>`, `step=<a..b>`, `x=step\|time`, `band=env\|ranks`, `layer=<group_key>`, `gpu=on\|off`, `snap=<i64\|live>` |
| `/projects/{project}/runs/{run}/routing` | **3. MoE Routing & Spikes** | **MVP** | `step=<a..b>`, `layer=<all\|0..47>`, `kind=all\|spike\|nan`, `gpu=on\|off`, `snap=<i64\|live>` |
| `/projects/{project}/compare` | **4. Compare Runs** | v1 | `runs=<r1,r2,...>`, `align=step\|fork\|tokens`, `diff=changed\|all` |
| `/projects/{project}/runs/{run}/traces/{trace}` | **5. Traces & Flame Graph** | v1 | `gpu=<all\|id>`, `diff=<gpu_a,gpu_b>`, `t=<ns_a..ns_b>` |
| `/projects/{project}/runs/{run}/tables` | **6. Tables, Rollouts & Artifacts** | v1 | `table=<name>`, `step=<i64>`, `q=<expr>` |

---

## 2. Exact `egui` Frame Shell & Pixel Proportions

> **Current implementation note:** `trk-ui` now uses a full-height collapsible left navigation rail (`Panel::left("trk_sidebar")`, compact `48 pt` / expanded `163 pt` at the standard `12.5 pt` `REM` breakpoint) for Screens 1–7, SQL, and bottom-docked Settings, paired with a context top bar (`trk_top`, `32 pt`) carrying the active page title, project/run selector, `Display ▾`, and command palette pill. Authoritative sizing tokens live in [`crates/trk-ui/src/theme.rs`](../../crates/trk-ui/src/theme.rs) and [`crates/trk-viz-scene/src/theme.rs`](../../crates/trk-viz-scene/src/theme.rs).

Every screen mounts inside the exact same outer frame so switching Tabs `1` / `2` / `3` never shifts the header or telemetry footer.

| Region | `egui` Container | Exact Dimension | Padding / Hairline Rule |
| --- | --- | --- | --- |
| **Global Top Bar** | `TopBottomPanel::top("trk_top")` | **Fixed `28 px` height** (`1` single compact horizontal row; drops optional secondary labels gracefully below `1100 px`) | `bg.panel` (`#14171C`), `1 px` bottom `#262B33` hairline, `6 px` horizontal padding, `4 px` item gap |
| **Global Telemetry Footer** | `TopBottomPanel::bottom("trk_footer")` | **Fixed `22 px` height** | `bg.panel` (`#14171C`), `1 px` top `#262B33` hairline, `11 px` monospace `tabular-nums` |
| **Left Metric Tree (Screen 2 only)** | `SidePanel::left("trk_metrics")` | **Default `240 px`**, resizable clamp `190 px .. 320 px`, collapsible (`[`) | `bg.panel` (`#14171C`), `1 px` right `#262B33` hairline, `0 px` corner radius |
| **Main Workspace** | `CentralPanel::default()` | Remainder (`>= 780 px` target width at `1024 px` min) | `bg.canvas` (`#0E1013`), `0 px` outer frame margin (inner panes separated strictly by `1 px` hairlines) |

### Typography & Spacing Tokens (`egui::Visuals` override — see [wireframe-tokens.md](wireframe-tokens.md) for exact `Color32` structs)
- **Window/Panel rounding:** `0.0 px` on panels, tables, and plot viewports; `2.0 px` max on segmented toggles and filter inputs.
- **Fonts:** UI labels `12 px` crisp sans (`Inter` / system sans); all numerals, steps, timestamps, IDs, table cells, axis ticks, and HUD timings `11.5 px` monospace with `tabular-nums` (`JetBrains Mono` / `IBM Plex Mono`).
- **Row heights:** Runs Table row `22 px` fixed (`egui_extras::TableBuilder::body` with `row_height = 22.0`); Metric Tree row `20 px`; Spike/NaN Jump Table row `22 px`.
- **Chart internal padding:** Top header strip `18 px` inline inside each plot cell (`metric_name` left, live crosshair readout right); Y-axis gutter `52 px` left; X-axis gutter `16 px` bottom; `4 px` top/right inner margin.

---

## 3. MVP Screen 1: Virtualized 10k–127k Runs Table (`/projects/{project}/runs`)

Built for P3 (Sweep Lead) and P1/P4 triage. Columnar filter + sort runs in `< 1 ms` on the server summary cache (`GET /v1/projects/{project}/runs/columns`) or client-side in `trk-viz-data` WASM once fetched.

```text
┌─────────────────────────────────────────────────────────────────────────────────────────────────┐
│ trk │ [east/marin-535b ▾] │ [1:Runs*] [2:Run] [3:Routing] │ Mode: PG+Local │ [● GPU | ○ CPU]    │ 32px
├─────────────────────────────────────────────────────────────────────────────────────────────────┤
│ Filter [/]: [ lr <= 3e-4 loss < 2.2                              ]  412 / 127,114 runs (0.18ms) │ 28px
│             [State: All ▾]  [Compare selected (2) →]  [Cols ▾]  [Seed Sample]                   │
├────┬─────────────────────────┬──────────┬──────────┬──────────┬──────────┬──────────┬───────────┤
│ [ ]│ RUN                     │ STATE    │ STEP     │ LOSS(lst)│ BPB(ckpt)│ GRAD(max)│ ANOMALIES │ 24px hdr
├────┼─────────────────────────┼──────────┼──────────┼──────────┼──────────┼──────────┼───────────┤
│ [x]│ marin-535b-hero         │ ● run    │  393,216 │   1.8421 │   0.6142 │    1.482 │ ▲3  ⚠14  │ 24px row
│ [x]│ marin-535b-fork-lr2e4   │ ● run    │  390,450 │   1.8394 │   0.6138 │    0.941 │ ▲0  ⚠0   │
│ [ ]│ marin-535b-v2-parent    │ ○ fin    │  390,250 │   1.8460 │   0.6155 │    1.104 │ ▲1  ⚠0   │
│ [ ]│ marin-535b-moe-rebal    │ ◐ stale  │  388,110 │   1.8512 │   0.6190 │    2.310 │ ▲7  ⚠2   │
│ [ ]│ marin-535b-ablation-41  │ × fail   │  352,321 │   4.9102 │        — │   84.210 │ ▲19 ⚠88  │
│    │ ... (egui_extras::TableBuilder virtualized over 127,114 Arrow rows — 120 FPS scroll)       │
├─────────────────────────────────────────────────────────────────────────────────────────────────┤
│ project=east/marin-535b │ rows=412/127,114 │ srv=0.18ms │ frame=0.52ms (120fps) │ WebGPU  │ [?] │ 22px
└─────────────────────────────────────────────────────────────────────────────────────────────────┘
```

### Screen 1 Exact Rules
- **Summary provenance suffix in column headers:** `(lst)` = `latest_sample`, `(sum)` = `explicit_summary`, `(ckpt)` = `checkpoint_score`. Never hide which rule produced a number.
- **State glyphs (1-token, zero pill chrome):** `● run` (cool white/muted green dot), `◐ stale` (amber dot if `now - last_visible > 30s`), `○ fin` (muted slate), `× fail` / `× crash` (vermilion), `‖ pre` (preempted, amber).
- **Anomaly column:** Monospace right-aligned `▲N` (amber if `> 0`, muted if `0`) and `⚠N` (vermilion if `> 0`, muted if `0`). Clicking the row opens Screen 2; clicking `⚠14` directly opens Screen 3 filtered to `kind=nan`.
- **Keyboard:** `/` focuses filter bar; `j`/`k` moves active highlight row; `Space` toggles compare checkbox; `Enter` opens highlighted run in Screen 2.

---

## 4. MVP Screen 2: Run Diagnostic Oscilloscope (`/projects/{project}/runs/{run}`)

The centerpiece screen. Anchored to the **5-Second Health / 30-Second Root-Cause** loop with zero vertical scrolling required at `1440×900` (and clean scroll below `800 px` height).

```text
┌─────────────────────────────────────────────────────────────────────────────────────────────────┐
│ trk │ [marin-535b-hero ▾] │ [1:Runs] [2:Run*] [3:Routing] │ [Lineage*|Exec|All] │ [● GPU |○ CPU]│ 32px
├────────────────────┬────────────────────────────────────────────────────────────────────────────┤
│ METRICS (3,806)    │ STEP [0 ═══════════════════●════════════════════ 393,216]  Δ 3.8KB  [step▾]│ 24px
│ [/ filter...     ] │ ┆ fork@390,250 (11-avg) · ┆ rewind@352,321 · ▲ 3 spikes · ⚠ 14 NaNs · git* │ 22px
│                    ├─────────────────────────────────────┬──────────────────────────────────────┤
│ ▾ Overview (6)     │ train/loss          [env] 1.8421    │ train/grad_norm       [env] 0.941 ▲3 │
│   ● train/loss     │ ┌─────────────────────────────────┐ │ ┌──────────────────────────────────┐ │
│   ● grad_norm   ▲3 │ │ [wgpu Callback: 64-rank min/max │ │ │ [wgpu Callback: 64-rank band +   │ │ 22%
│   ● learning_rate  │ │  18% envelope + median line +   │ │ │  amber ▲ spike markers + red |   │ │ H
│   ● throughput/mfu │ │  fork/rewind hairlines + dashed │ │ │  NaN bottom ticks + synced       │ │
│   ● eval/bpb       │ │  pre-rewind ghost in All mode]  │ │ │  1px vertical hover crosshair]   │ │
│   ● moe/drop_frac  │ └─────────────────────────────────┘ │ └──────────────────────────────────┘ │
│                    ├─────────────────────────────────────┼──────────────────────────────────────┤
│ ▾ Layer Groups     │ optim/learning_rate       3.00e-4   │ throughput/mfu               48.2%   │
│   (257 folded)     │ ┌─────────────────────────────────┐ │ ┌──────────────────────────────────┐ │ 22%
│  ▸ grad/norm/      │ │ [wgpu Callback: exact schedule] │ │ │ [wgpu Callback: MFU band]        │ │ H
│  * attn.w_o   [48]▲│ └─────────────────────────────────┘ │ └──────────────────────────────────┘ │
│    mlp.w_up   [48] ├─────────────────────────────────────┼──────────────────────────────────────┤
│    rms_norm   [48] │ eval_dropless/bpb         0.6142    │ moe/drop_fraction            0.018   │
│  ▸ router/         │ ┌─────────────────────────────────┐ │ ┌──────────────────────────────────┐ │ 22%
│    entropy    [48] │ │ [wgpu Callback: eval markers]   │ │ │ [wgpu Callback: drop frac]       │ │ H
│    z_loss     [48] │ └─────────────────────────────────┘ │ └──────────────────────────────────┘ │
│  ▸ params/norm/    ├─────────────────────────────────────┴──────────────────────────────────────┤
│    attn.w_q   [48] │ LAYER HEATMAP: grad/norm/stacked_blocks.[0..47].attn.w_o   L31: 14.82 (9×) │ 20px
│                    │ ┌────────────────────────────────────────────────────────────────────────┐ │
│ ▾ Hardware (140)   │ │ L00 ░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░ │ │ 34%
│   memory/peak_gib  │ │ L15 ▒▒▒▒▒▒▒▒▒▒▒▒▒▒▒▒▒▒▒▒▒▒▒▒▒▒▒▒▒▒▒▒▒▒▒▒▒▒▒▒▒▒▒▒▒▒▒▒▒▒▒▒▒▒▒▒▒▒▒▒▒▒▒▒▒▒ │ │ H
│   hbm_temp_c       │ │ L31 ▒▒▒▒▒▒▒▒▒▒▒▒▒▒▒▒▒▒▒▒▓▓▓▓█████▓▒▒▒▒▒▒▒▒▒▒▒▒▒▒▒▒▒▒▒▒▒▒▒▒▒▒▒▒▒▒▒▒▒▒▒▒ │ │
│                    │ │ L47 ░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░ │ │
│                    │ └────────────────────────────────────────────────────────────────────────┘ │
├────────────────────┴────────────────────────────────────────────────────────────────────────────┤
│ snap=1428 │ dur=393,216 vis=393,216 │ srv 0.42ms │ up 18µs cmp 41µs drw 220µs │ 0.84ms 120fps [?]│ 22px
└─────────────────────────────────────────────────────────────────────────────────────────────────┘
```

### Screen 2 Exact Proportions & Pane Behavior
- **Global Trust & Timeline Strip (`46 px` total = two compact `24 px` + `22 px` rows):**
  - **Row 1 (`24 px`):** Interactive global step minimap/scrubber `[0 .. max_step]` showing current zoom window bracket, live incremental delta byte indicator (`Δ 3.8 KB`), and X-axis mode toggle (`[step ▾]` → `step | time`).
  - **Row 2 (`22 px`, Trust/Integrity Strip):** Clickable lifecycle markers (`┆ fork@390,250`, `┆ rewind@352,321`), clickable anomaly counts (`▲ 3 spikes`, `⚠ 14 NaNs`), provenance token (`git:8f3a2c1*`, `writers:64/64`), and current band mode indicator (`[b] Bands` / `[b] Top-5 Ranks`).
- **Overview Plot Grid (`66%` of remaining workspace height, `3 rows × 2 columns`):**
  - Auto-populated via the deterministic vocabulary matcher in [personas-and-scenarios.md](personas-and-scenarios.md#workload-coverage) (6 curated panels; expands cleanly to 4 panels if a run has `< 6` matching keys).
  - Every plot viewport is a custom `egui_wgpu::Callback` sharing **one synchronized X-axis viewport** (`step_min..step_max`) and **one synchronized vertical hover crosshair**.
  - **Inline Plot Header (`20 px`):** Left = metric name; Right = live cursor value at crosshair (`med 1.8421 [1.81..1.92]` in Bands mode, or `r7: 4.91 · med: 1.84` in Rank Drilldown mode) + anomaly glyph (`▲3` / `⚠2`).
  - **Right-click or double-click any plot:** Double-click resets zoom (`0`); clicking a spike `▲` marker zooms to `[spike_step - 200, spike_step + 200]` and toggles `b` (Rank Drilldown) highlighting the offending writer.
- **Docked Layer-Axis Heatmap Pane (`34%` of remaining workspace height, collapsible via `h`):**
  - Locked horizontally to the exact same `step_min..step_max` axis and vertical hover crosshair as the 6 overview plots above it.
  - Displays the currently selected folded layer group (`[48]` rows, Viridis/Inferno GPU shader). Defaults on open to the first layer group containing a spike/NaN (or `grad/norm/stacked_blocks.N.attn.w_o` if clean).
  - Clicking a horizontal layer row (`L31`) pins a crisp hairline highlight on that layer and overlays `L31` in the readout header (`L31 · step 352,318 · 14.82 · 9.4× layer median`).

---

## 5. MVP Screen 3: MoE 48×384 Routing & Spike/NaN Inspector (`/projects/{project}/runs/{run}/routing`)

Dedicated precision diagnostic screen for Marin's 48×384 MoE routing counts (`FixedCounts` 256-step `u64` prefix blocks) and cross-run anomaly triage.

```text
┌─────────────────────────────────────────────────────────────────────────────────────────────────┐
│ trk │ [marin-535b-hero ▾] │ [1:Runs] [2:Run] [3:Routing*] │ [Lineage*|Exec|All] │ [● GPU |○ CPU]│ 32px
├─────────────────────────────────────────────────────────────────────────────────────────────────┤
│ STEP WINDOW BRUSH: [0 ═════════════┆ P0 ═════════════┆ P1 ═════[380,000 ████ 393,216]]  1.17ms  │ 32px
├─────────────────────────────────────────────────────────────────────────────────────────────────┤
│ MOE ROUTING (48 layers × 384 logical experts) │ obs=13,216 │ max/mean=3.42× │ dead=4 │ drop=1.8%│ 22px
│ Hover: L19 · E214 (phys #088) · tokens=18,412,990 (4.81× layer mean · 1.25% share)  [Inferno ▾] │ 20px
│ ┌─────────────────────────────────────────────────────────────────────────────────────────────┐ │
│ │ L00 ░▒▓▒░▒░░▓▒░░▒░▓▒░▒░░▓▒░▒░▓▒░▒░░▓▒░░▒░▓▒░▒░░▓▒░▒░▓▒░▒░░▓▒░░▒░▓▒░▒░░▓▒░▒░▓▒░▒░░▓▒░░▒░▓▒░░ │ │ 58%
│ │ L19 ░▒▓▒░▒░░▓▒░░▒░▓▒░▒░░▓█▓▒░▓▒░▒░░▓▒░░▒░▓▒░▒░░▓▒░▒░▓▒░▒░░▓▒░░▒░▓▒░▒░░▓▒░▒░▓▒░▒░░▓▒░░▒░▓▒░░ │ │ H
│ │ L31 ░▒▓▒░▒░░▓▒░░▒░▓▒░▒░░▓▒░▒░▓▒░▒░░▓▒░░▒░▓▒░▒░░▓▒░▒░▓▒░▒░░▓▒░░▒░▓▒░▒░░▓▒░▒░▓▒░▒░░▓▒░░▒░▓▒░░ │ │
│ │ L47 ░▒▓▒░▒░░▓▒░░▒░▓▒░▒░░▓▒░▒░▓▒░▒░░▓▒░░▒░▓▒░▒░░▓▒░▒░▓▒░▒░░▓▒░░▒░▓▒░▒░░▓▒░▒░▓▒░▒░░▓▒░░▒░▓▒░░ │ │
│ │     E000            E096            E192            E288                            E383    │ │
│ └─────────────────────────────────────────────────────────────────────────────────────────────┘ │
├─────────────────────────────────────────────────────────────────────────────────────────────────┤
│ ANOMALIES: [All (17)*] [Spikes ▲ (3)] [NaNs ⚠ (14)]  │ Filter: [                         ]      │ 24px
├──────┬──────────┬──────────┬──────────────────────────────┬────────────┬──────────┬─────────────┤
│ KIND │ STEP     │ ATTEMPT  │ METRIC                       │ WRITER     │ VALUE    │ ACTION      │ 22px
├──────┼──────────┼──────────┼──────────────────────────────┼────────────┼──────────┼─────────────┤
│ ⚠ NaN│  352,320 │ att #4   │ grad/norm/blocks.31.attn.w_o │ r07/gpu3   │ NaN      │ [Jump →]    │ 22px
│ ▲ Spk│  352,318 │ att #4   │ train/grad_norm              │ r07/gpu3   │  84.2100 │ [Jump →]    │
│ ▲ Spk│  352,315 │ att #4   │ train/loss                   │ r07/gpu3   │   4.9102 │ [Jump →]    │ 42%
│ ⚠ NaN│  310,044 │ att #2   │ train/router/layer_19/z_loss │ r42/gpu2   │ NaN      │ [Jump →]    │ H
│      │ ... (virtualized Spike/NaN jump table; click or Enter jumps to Screen 2 at step & rank)  │
├─────────────────────────────────────────────────────────────────────────────────────────────────┤
│ snap=1428 │ dur=393,216 vis=393,216 │ srv 1.17ms │ up 12µs cmp 29µs drw 180µs │ 0.61ms 120fps [?]│ 22px
└─────────────────────────────────────────────────────────────────────────────────────────────────┘
```

### Screen 3 Exact Rules
- **Top Step-Window Brush (`32 px`):** Displays placement epoch boundaries (`┆ P0`, `┆ P1`) and lets the user drag left/right handles or shift-drag a new `[a, b)` interval. Updates issue `POST /query { kind: "routing_sum", step_range: [a, b) }`; previous matrix stays visible until the new `48×384` `u64` array swaps atomically (`~1.2 ms` server time).
- **MoE 48×384 Matrix (`58%` of workspace height):** Rendered via `rust-gpu` colormap shader (`Inferno` default, toggleable `Viridis` or `Log-Ratio vs Layer Mean`). Displays a thin 16px color legend bar on the right edge (`0× .. 1× .. 5× mean`).
- **Non-MoE Runs Graceful State:** If the active run has no `FixedCounts` routing series (e.g., dense OLMo or `prime-rl`), the top MoE pane collapses cleanly to a single 28px hairline bar (`No FixedCounts MoE routing series logged in this run`) and the Spike/NaN Jump Table expands to occupy `100%` of the workspace.
- **Bottom Anomaly Jump Table (`42%` of workspace height):** Backed by `POST /query { kind: "find" }`. Clicking any row (or pressing `Enter`) switches immediately to **Screen 2**, centers the viewport on `[step - 250, step + 250]`, switches `view=all` if the anomaly occurred in a rewound attempt, sets `band=ranks` highlighting the offending `writer`, and pins the metric's layer group in the heatmap if it belongs to a folded group.

---

## 6. Transient Overlays (Zero Blocking Modals)

### A. Compute Telemetry & 100-Frame A/B Benchmark Popover (`Shift+P` or click footer timing)
Anchored above the right side of the 22px footer (`380 px × 240 px`, flat `#14171C` panel, `1 px` `#262B33` hairline border, zero drop shadow):
```text
┌────────────────────────────────────────────────────────┐
│ COMPUTE PIPELINE PROFILER (rolling 120 frames)    [×]  │
├──────────────────┬──────────────┬──────────────────────┤
│ STAGE            │ GPU rust-gpu │ CPU Rust/WASM        │
├──────────────────┼──────────────┼──────────────────────┤
│ upload (p50/p95) │  18 /  24 µs │  142 /  210 µs       │
│ encode/cpu (p50) │  14 /  19 µs │ 1840 / 2310 µs       │
│ gpu exec (avg)   │  41 µs (avg) │   n/a                │
│ draw   (p50/p95) │ 220 / 290 µs │  235 /  310 µs       │
│ frame  (p50/p95) │ 0.84/1.12 ms │ 2.41 / 3.08 ms       │
│ active points    │   1,240,000  │   1,240,000          │
│ active backend   │ WebGPU (same device; toggle swaps   │
│                  │ vertex/texture buffer producer only)│
├──────────────────┴──────────────┴──────────────────────┤
│ [Run 100-Frame A/B Sweep]   [Copy TSV]   speedup: 2.9× │
└────────────────────────────────────────────────────────┘
```

### B. Command Palette (`Cmd+K` / `Ctrl+K`)
Single `480 px` flat hairline overlay centered at top (`y = 64 px`) for instant keyboard jumping across runs, metrics, view modes, storage mode diagnostics, deep-link copying, and SQL query snippets (`trk query`).

---

## 7. Complete Keyboard & Pointer Interaction Map

| Input | Context | Exact Behavior |
| --- | --- | --- |
| `1` / `2` / `3` | Global (when filter unfocused) | Switch to **1: Runs Table**, **2: Run View**, **3: Routing & Spikes** |
| `/` | Global | Focus active screen's filter input (Runs filter / Metric tree filter / Anomaly filter) |
| `Cmd+K` / `Ctrl+K` | Global | Open/close Command Palette |
| `Esc` | Global | Clear active filter if focused; close popover/palette; or clear active brush selection |
| `g` | Global | Toggle **`GPU (rust-gpu)` ↔ `CPU (Rust/WASM)`** compute path instantaneously mid-frame |
| `v` | Screens 2 & 3 | Cycle `ViewMode`: `Lineage` → `Execution` → `AllAttempts` |
| `b` | Screen 2 | Toggle **Bands (`min/med/max`)** ↔ **Drilldown (`Top-5 outlier ranks` + muted background)** |
| `h` | Screen 2 | Collapse/expand docked Layer-Axis Heatmap pane |
| `[` | Screen 2 | Collapse/expand left Metric Tree sidebar |
| `0` or `Double-Click` | Any chart / brush | Reset horizontal step zoom to full run span `[0 .. max_step]` |
| `j` / `k` (or `↑` / `↓`) | Tables & Metric Tree | Move row highlight down/up |
| `Enter` | Tables & Metric Tree | Open highlighted run (Screen 1), pin layer group (Screen 2), or jump to `(step, rank)` (Screen 3) |
| `Shift+P` | Global | Toggle Compute Pipeline Profiler & 100-Frame A/B Benchmark Popover |
| `?` | Global | Toggle compact 1-line inline hotkey strip above footer |
| **Hover** | Any chart / heatmap | Synchronize 1px vertical crosshair across all overview charts + layer heatmap; update inline header numeric readouts |
| **Left-Drag** | Any chart canvas | Horizontal brush-zoom (`[step_a, step_b)`) across all synced panels; renders translucent `10%` slate selection curtain with live `Δ steps` token |
| **Wheel / Pinch** | Any chart canvas | Zoom horizontally anchored around cursor step (`1.2×` per notch); `Shift+Wheel` pans horizontally |
| **Middle-Drag / Space+Drag** | Any chart canvas | Smooth horizontal pan across step axis at 60–120 FPS |
| **Click `▲` / `⚠` marker** | Chart rail or Trust Strip | Jump directly to exact `(step, writer)` anomaly in zoomed Rank Drilldown (or open Screen 3 table from Trust Strip) |
