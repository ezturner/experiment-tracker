# Wireframe Design Tokens, Screen Layout Spec & Phase D Visual Audit Rubric

Implementation-ready specification for `crates/trk-ui` (`egui` + `eframe` + `egui_wgpu` + `trk-shaders`). Every color, pixel dimension, column width, HUD format, and audit gate is concrete and copy-pasteable.

---

## 1. Exact `egui::Color32` Palette (Dark Primary + Light Toggle)

Chrome is strictly flat neutral grayscale/slate. High-chroma color is **100% reserved for data semantics**.

```rust
use egui::Color32;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ThemeMode {
    Dark,  // Default (oscilloscope darkroom)
    Light, // Toggleable (`Shift+T` or top-bar glyph) — Tufte drafting-paper mode
}

#[derive(Clone, Copy, Debug)]
pub struct WireframeTheme {
    // Surfaces (flat, zero gradients, zero shadows)
    pub bg_canvas: Color32,      // Plot & workspace background
    pub bg_panel: Color32,       // Top bar, footer, sidebar, table header, popovers
    pub bg_row_alt: Color32,     // Optional subtle zebra (<= 2% luma delta)
    pub bg_hover: Color32,       // Row/button hover fill
    pub bg_selected: Color32,    // Active row/tab fill
    pub bg_input: Color32,       // Filter text box fill

    // Hairlines & plot guides (strictly 1.0 px)
    pub hairline: Color32,       // Primary pane & cell border
    pub hairline_strong: Color32,// Focused input / active segmented border
    pub grid_subtle: Color32,    // Plot axis tick guide (<= 6% contrast)
    pub crosshair: Color32,      // Synced 1px vertical/horizontal cursor line

    // Ink hierarchy
    pub ink_primary: Color32,    // Primary labels, active numerals
    pub ink_secondary: Color32,  // Column headers, unit suffixes, inactive tab text
    pub ink_muted: Color32,      // Zero-anomalies, disabled controls, axis ticks

    // Semantic accents (NEVER decorative chrome)
    pub accent_active: Color32,  // Active tab underline, focus ring, GPU-on indicator
    pub spike_amber: Color32,    // 1-step spikes (`▲`), stale >30s watermark, preempted
    pub nan_vermilion: Color32,  // Explicit NaN ticks (`|`), NaN counters (`⚠`), failed/crash
    pub annotation_cyan: Color32,// Fork (`┆ fork@`), rewind (`┆ rewind@`), placement epochs (`┆ P1`)
    pub ghost_attempt: Color32,  // Pre-rewind abandoned curve in `AllAttempts` (55% alpha, dashed 6/4px)
    pub healthy_green: Color32,  // Healthy live writer dot (`● run`), 0-lag watermark ok

    // Data series (Okabe-Ito colorblind-safe; band fill uses `with_alpha(46)` = ~18%)
    pub series: [Color32; 8],
    pub band_fill_alpha: u8,     // 46 (~18% opacity for min..max envelope)
    pub muted_rank_alpha: u8,    // 38 (~15% opacity for non-outlier ranks in `b` drilldown)
}

impl WireframeTheme {
    pub const DARK: Self = Self {
        bg_canvas:       Color32::from_rgb(0x0E, 0x10, 0x13), // #0E1013
        bg_panel:        Color32::from_rgb(0x14, 0x17, 0x1C), // #14171C
        bg_row_alt:      Color32::from_rgb(0x11, 0x14, 0x18), // #111418
        bg_hover:        Color32::from_rgb(0x1A, 0x1F, 0x27), // #1A1F27
        bg_selected:     Color32::from_rgb(0x1E, 0x26, 0x33), // #1E2633
        bg_input:        Color32::from_rgb(0x0B, 0x0D, 0x10), // #0B0D10

        hairline:        Color32::from_rgb(0x26, 0x2B, 0x33), // #262B33
        hairline_strong: Color32::from_rgb(0x3B, 0x43, 0x51), // #3B4351
        grid_subtle:     Color32::from_rgba_premultiplied(0xE6, 0xE9, 0xEF, 0x0D), // ~5%
        crosshair:       Color32::from_rgba_premultiplied(0xE6, 0xE9, 0xEF, 0x70), // ~44%

        ink_primary:     Color32::from_rgb(0xE6, 0xE9, 0xEF), // #E6E9EF
        ink_secondary:   Color32::from_rgb(0xA3, 0xAC, 0xBA), // #A3ACBA
        ink_muted:       Color32::from_rgb(0x6B, 0x74, 0x84), // #6B7484

        accent_active:   Color32::from_rgb(0x3B, 0x82, 0xF6), // #3B82F6
        spike_amber:     Color32::from_rgb(0xF5, 0x9E, 0x0B), // #F59E0B
        nan_vermilion:   Color32::from_rgb(0xEF, 0x44, 0x44), // #EF4444
        annotation_cyan: Color32::from_rgb(0x22, 0xD3, 0xEE), // #22D3EE
        ghost_attempt:   Color32::from_rgba_unmultiplied(0xF5, 0x9E, 0x0B, 0xBF), // #F59E0B @ 75%
        healthy_green:   Color32::from_rgb(0x22, 0xC5, 0x5E), // #22C55E

        series: [
            Color32::from_rgb(0x56, 0xB4, 0xE9), // 0: Sky Blue (primary loss/signal)
            Color32::from_rgb(0xE6, 0x9F, 0x00), // 1: Orange
            Color32::from_rgb(0x00, 0x9E, 0x73), // 2: Bluish Green
            Color32::from_rgb(0xCC, 0x79, 0xA7), // 3: Reddish Purple
            Color32::from_rgb(0xF0, 0xE4, 0x42), // 4: Yellow
            Color32::from_rgb(0x00, 0x72, 0xB2), // 5: Deep Blue
            Color32::from_rgb(0xD5, 0x5E, 0x00), // 6: Vermilion-Orange
            Color32::from_rgb(0xC0, 0xC6, 0xD0), // 7: Light Slate
        ],
        band_fill_alpha:  46, // 18%
        muted_rank_alpha: 38, // 15%
    };

    pub const LIGHT: Self = Self {
        bg_canvas:       Color32::from_rgb(0xFA, 0xFB, 0xFC), // #FAFBFC
        bg_panel:        Color32::from_rgb(0xF2, 0xF4, 0xF7), // #F2F4F7
        bg_row_alt:      Color32::from_rgb(0xF6, 0xF7, 0xF9), // #F6F7F9
        bg_hover:        Color32::from_rgb(0xE8, 0xEC, 0xF1), // #E8ECF1
        bg_selected:     Color32::from_rgb(0xDC, 0xE5, 0xF2), // #DCE5F2
        bg_input:        Color32::from_rgb(0xFF, 0xFF, 0xFF), // #FFFFFF

        hairline:        Color32::from_rgb(0xD5, 0xDA, 0xE2), // #D5DAE2
        hairline_strong: Color32::from_rgb(0x98, 0xA2, 0xB3), // #98A2B3
        grid_subtle:     Color32::from_rgba_premultiplied(0x11, 0x18, 0x27, 0x0F), // ~6%
        crosshair:       Color32::from_rgba_premultiplied(0x11, 0x18, 0x27, 0x80), // ~50%

        ink_primary:     Color32::from_rgb(0x11, 0x18, 0x27), // #111827
        ink_secondary:   Color32::from_rgb(0x47, 0x54, 0x67), // #475467
        ink_muted:       Color32::from_rgb(0x88, 0x92, 0xA2), // #8892A2

        accent_active:   Color32::from_rgb(0x25, 0x63, 0xEB), // #2563EB
        spike_amber:     Color32::from_rgb(0xB4, 0x53, 0x09), // #B45309 (5.0:1 on #F2F4F7)
        nan_vermilion:   Color32::from_rgb(0xDC, 0x26, 0x26), // #DC2626
        annotation_cyan: Color32::from_rgb(0x0E, 0x74, 0x90), // #0E7490 (5.4:1 on #FAFBFC)
        ghost_attempt:   Color32::from_rgba_unmultiplied(0xB4, 0x53, 0x09, 0xBF), // #B45309 @ 75%
        healthy_green:   Color32::from_rgb(0x16, 0xA3, 0x4A), // #16A34A

        series: [
            Color32::from_rgb(0x00, 0x72, 0xB2), // 0: Deep Blue
            Color32::from_rgb(0xD5, 0x5E, 0x00), // 1: Vermilion-Orange
            Color32::from_rgb(0x00, 0x87, 0x64), // 2: Dark Teal
            Color32::from_rgb(0xA6, 0x4D, 0x79), // 3: Deep Plum
            Color32::from_rgb(0xB8, 0x86, 0x0B), // 4: Dark Gold
            Color32::from_rgb(0x2E, 0x90, 0xC8), // 5: Cerulean
            Color32::from_rgb(0xC2, 0x41, 0x0C), // 6: Rust
            Color32::from_rgb(0x52, 0x58, 0x66), // 7: Slate
        ],
        band_fill_alpha:  41, // 16%
        muted_rank_alpha: 38, // 15%
    };
}
```

### Mandatory `egui::Visuals` Overrides (Zero Slop Chrome)
- `visuals.window_shadow = egui::epaint::Shadow::NONE;`
- `visuals.popup_shadow = egui::epaint::Shadow::NONE;`
- `visuals.window_corner_radius = egui::CornerRadius::ZERO;`
- `visuals.menu_corner_radius = egui::CornerRadius::ZERO;`
- `visuals.widgets.*.corner_radius = egui::CornerRadius::same(2);` (never `> 2.0 px`)
- `visuals.widgets.*.bg_stroke = egui::Stroke::new(1.0, theme.hairline);`
- `visuals.selection.stroke = egui::Stroke::new(1.0, theme.accent_active);`
- `visuals.panel_fill = theme.bg_panel;` / `visuals.extreme_bg_color = theme.bg_input;`
- **Zero gradients, zero radial glows, zero `window_shadow`, zero rounded cards.**

---

## 2. Exact Typography & Density Tokens

> **Current implementation note:** Shared `trk-rune` layout constants live in [`crates/trk-viz-scene/src/theme.rs`](../../crates/trk-viz-scene/src/theme.rs) (`size::*`), while `trk-ui` derives its typography (`REM = 12.5 pt`), chrome `Metrics` (narrow `< 84 rem`, standard `84..132 rem`, wide `>= 132 rem`), and `size::*` tokens in [`crates/trk-ui/src/theme.rs`](../../crates/trk-ui/src/theme.rs).

| Token | Value | Exact Application |
| --- | --- | --- |
| `font.ui` | `12.0 px` Proportional (Inter / system sans) | Tab names, button labels, section headers, filter placeholders |
| `font.ui_small` | `11.0 px` Proportional | Secondary labels, provenance tooltips, axis titles |
| `font.mono` | `11.5 px` Monospace (`tabular-nums`, JetBrains Mono / egui mono) | **All numerals**, steps, metrics, table cells, crosshair HUD, footer timings, run IDs |
| `font.mono_tick` | `10.5 px` Monospace (`tabular-nums`) | Chart X/Y axis ticks, provenance suffixes `(lst)/(sum)/(ckpt)`, `[48]` counts |
| `h.top_bar` | `28.0 px` fixed | `TopBottomPanel::top("trk_top")` — single row, `1px` bottom hairline |
| `h.footer` | `22.0 px` fixed | `TopBottomPanel::bottom("trk_footer")` — single row, `1px` top hairline |
| `h.toolbar_strip` | `26.0 px` fixed | Screen 1 filter bar; Screen 3 anomaly filter bar |
| `h.trust_strip` | `42.0 px` fixed (`22 px` scrubber + `20 px` trust tokens) | Screen 2 global step scrubber + lifecycle/anomaly/provenance row |
| `h.table_header` | `24.0 px` fixed | Sticky header in Runs Table & Spike/NaN Jump Table |
| `h.table_row` | `22.0 px` fixed | `egui_extras::TableBuilder::body` row height (Runs & Spike/NaN tables) |
| `h.tree_row` | `20.0 px` fixed | Screen 2 left Metric Tree rows |
| `h.plot_header` | `18.0 px` fixed | Inline top strip inside each overview plot & heatmap |
| `w.metric_sidebar` | `240.0 px` default (`190.0 .. 320.0 px` clamp) | Screen 2 collapsible left `SidePanel` (`[` hotkey) |
| `pad.panel` | `6.0 px` horizontal, `4.0 px` vertical | Toolbars, sidebars, popovers |
| `pad.cell` | `6.0 px` horizontal, `0.0 px` vertical | Table cells (vertically centered in `22 px` row) |
| `gap.item` | `4.0 px` inline, `8.0 px` group separator (`│` hairline) | Top bar, trust strip, footer |
| `radius.pane` / `radius.ctrl` | `0.0 px` / `2.0 px` max | Panes/charts/tables `0 px`; segmented controls/inputs `2 px` |
| `stroke.hairline` / `stroke.curve` | `1.0 px` / `1.5 px` | Hairlines strictly `1.0 px`; median/rank curves `1.5 px`; ghost curve `1.5 px` dashed `5px/3px` (`75%` alpha, drawn above cut hairlines) |

---

## 3. Exact Wireframe Layout Spec — All 3 MVP Screens & Global Chrome

### Global Top Bar (`28 px` fixed, identical across all screens)
Left → Right inside a single horizontal row separated by `1px` vertical hairlines (`theme.hairline`):
1. `trk` (`12px` mono bold, `ink_primary`)
2. Project/Run selector token: `[east/marin-535b ▾]` (Screen 1) or `[east/marin-535b / marin-535b-hero ▾]` (Screens 2–3)
3. Screen tabs (`2px` bottom `accent_active` indicator on active tab): `[1:Runs] [2:Run] [3:Routing]`
4. *(Screens 2–3 only)* ViewMode segmented toggle (`v`): `[Lineage | Exec | All]`
5. *(Right-aligned)* Storage mode token (`Mem/File` | `PG+Local` | `Cluster`, `ink_muted`), Theme toggle (`☾`/`☀`, `Shift+T`), and Live Compute Toggle (`g`):
   - Active GPU: `[● GPU rust-gpu]` (`accent_active` dot + `ink_primary` text)
   - Active CPU: `[○ CPU Rust/WASM]` (`ink_secondary`)
   - WebGL2 fallback: `[○ CPU WASM · WebGL2]` (GPU disabled, muted tooltip)

---

### Screen 1: Virtualized Runs Table (`/projects/{project}/runs`)

- **Filter Bar (`26 px`, `bg_panel`, `1px` bottom hairline):**
  - Left: `[/]` prompt + `360 px` monospace `TextEdit` (`bg_input`, `1px` hairline; placeholder: `lr <= 3e-4 loss < 2.2 state:run`).
  - Syntax supported in `trk-viz-data`: `col <= val`, `col >= val`, `col < val`, `col > val`, `col = val`, `state:<run|fin|fail|crash|pre|stale>` (comma-separated lists like `state:run,stale` match any listed state), bare substrings match `run_id`, `group`, `tags`. Space-separated = logical `AND`.
  - Right of input: live match count `412 / 10,000 runs (0.18 ms)` (`font.mono`, `ink_secondary`), `[State: All ▾]`, `[Reset (Esc)]` (visible only when filter non-empty), `[Compare (N)]` (v1 hook, disabled if `< 2` checked).
- **Virtualized Table (`egui_extras::TableBuilder`, `row_height = 22.0 px`, `header = 24.0 px`):**

| # | Column Header | Width | Align | Format & Visual Rules |
| --- | --- | --- | :---: | --- |
| 1 | `[ ]` | `26 px` fixed | Center | Checkbox (`Space` toggles on highlighted row) |
| 2 | `RUN` | `Remainder (min 200 px)` | Left | `font.mono` `ink_primary`; append subtle `↳` prefix (`annotation_cyan`) if run has `history_parent` |
| 3 | `STATE` | `78 px` fixed | Left | 1-token glyph only (zero pill backgrounds): `● run` (`healthy_green`), `◐ stale` (`spike_amber`), `○ fin` (`ink_muted`), `× fail` / `× crash` (`nan_vermilion`), `‖ pre` (`spike_amber`) |
| 4 | `STEP` | `86 px` fixed | Right | `font.mono` comma-grouped integer (`393,216`) |
| 5 | `LOSS (lst)` | `92 px` fixed | Right | `font.mono` `4` decimals (`1.8421`); `(lst)` suffix in `ink_muted` `10.5px` |
| 6 | `BPB (ckpt)` | `94 px` fixed | Right | `font.mono` `4` decimals (`0.6142`) or `—` (`ink_muted`); `(ckpt)` provenance suffix |
| 7 | `GRAD (max)` | `94 px` fixed | Right | `font.mono` `3` decimals (`1.482`); turns `spike_amber` if above spike threshold |
| 8 | `LR (sum)` | `82 px` fixed | Right | `font.mono` scientific (`3.00e-4`); `(sum)` = `explicit_summary` provenance |
| 9 | `ANOMALIES` | `104 px` fixed | Right | Two fixed-width monospace slots: `▲3` (`spike_amber` if `>0`, `ink_muted` if `0`) + `⚠14` (`nan_vermilion` if `>0`, `ink_muted` if `0`) |

- **Click & Key Targets:**
  - Click anywhere on row (columns 2–8) or press `Enter` → navigate to **Screen 2** (`/projects/{project}/runs/{run}?view=lineage&snap=live`).
  - Click `▲N` or `⚠N` cell in column 9 → navigate directly to **Screen 3** (`/projects/{project}/runs/{run}/routing?kind=spike|nan`).
  - Click any column header → toggle `DESC` / `ASC` with `▾`/`▴` glyph (`< 1 ms` sort).

---

### Screen 2: Run Diagnostic Oscilloscope (`/projects/{project}/runs/{run}`)

1. **Left Metric Tree (`SidePanel::left`, `240 px` default, clamp `190..320 px`, toggle `[`):**
   - Top (`24 px`): `METRICS (3,806 → 257 grp)` + `22 px` filter input `[/ filter metrics...]`.
   - Scrollable tree (`20 px` fixed row height, `font.mono`):
     - `▾ Overview (6)` — shows active 6 overview keys with Okabe-Ito `6px` square swatch + inline `▲`/`⚠` glyph.
     - `▾ Layer Groups (257)` — collapsed deterministic templates (`grad/norm/attn.w_o [48]`, `router/entropy [48]`). Active pinned heatmap group highlighted with `bg_selected` + `2px` left `accent_active` bar. Inline `▲` (`spike_amber`) or `⚠` (`nan_vermilion`) marks any group with anomalies.
     - `▾ Hardware (140)` / `▾ Eval` / `▾ Other`.
   - Clicking any Layer Group row (or `j`/`k` + `Enter`) loads that group into the docked 48-layer heatmap immediately.

2. **Top Trust & Global Step Strip (`42 px` total, docked across top of `CentralPanel`):**
   - **Row 1 (`22 px`):** Global step scrubber `[0 ═══[step_a ████ step_b]═══ 393,216]` with hairline event ticks (`annotation_cyan` forks/rewinds, `spike_amber` spikes, `nan_vermilion` NaNs), right-aligned live delta byte badge (`Δ 3.8 KB`), `[step ▾]` (`step | time`), and `[0:Reset]` (visible when zoomed).
   - **Row 2 (`20 px`, Trust/Integrity Strip):**
     - `┆ fork@390,250` (`annotation_cyan`) — **hovering opens Checkpoint Lineage Provenance Popover** (flat `#14171C`, `1px` hairline, `340 px` wide): shows `parent_run_id`, `fork_step`, `pinned_snapshot`, and tabular list of `checkpoint_inputs` (`role`, `weight`, `source_step`, truncated URI, e.g., `11 averaged weights + optimizer@390,250`).
     - `┆ rewind@352,321` (`annotation_cyan`, clickable → switches `v` to `AllAttempts` and zooms to `[352,121..352,521]`).
     - `▲ 3 spikes` (`spike_amber`, clickable → Screen 3 `kind=spike`).
     - `⚠ 14 NaNs` (`nan_vermilion`, clickable → Screen 3 `kind=nan`).
     - `git:8f3a2c1*` (`*` in `spike_amber` if `git_dirty_blob` present; hover shows commit + dirty status).
     - `writers:64/64` (`healthy_green` if all heartbeating, `spike_amber` if any stale).
     - Right-aligned mode toggles: `[b] Bands` / `[b] Top-5 Ranks` and `[h] Heatmap`.

3. **Overview 2×3 Widescreen Plot Grid (`66%` of workspace height below Trust Strip — `100%` when heatmap collapsed via `h`):**
   - 6 equal cells (`2 rows × 3 columns` at `>= 1200 px` widescreen; wraps cleanly to `3×2` below `1200 px`) separated strictly by `1px` `theme.hairline` (zero inter-card gaps or margins).
   - Auto-populated via priority matcher: Marin default = `train/loss`, `train/grad_norm`, `optim/learning_rate`, `throughput/mfu`, `eval_dropless/bpb`, `moe/drop_fraction`.
   - **Y-Axis Headroom & Envelope Discipline:** All plots apply `15%` vertical headroom/footroom (`y_pad = 0.15 * span`) so envelopes and plateaus (like `optim/learning_rate`) float cleanly inside the canvas. When a band fills `> 50%` of plot height, cap `band_fill_alpha` at `26` (`~10%`) with crisp `1px` min/max hairline rails.
   - **Inline Header (`18 px`, `bg_panel` or transparent over `bg_canvas` with `1px` bottom hairline):**
     - Left: metric key (`font.mono` `11.5px` `ink_primary`).
     - Right (Synced Crosshair HUD format when hovering, or latest bucket when idle):
       - **Bands mode (`b` = env):** `352,318 │ med 1.8421 │ 1.810..4.910 │ Δ +3.068 │ ⚠ 2`
       - **Rank Drilldown mode (`b` = ranks):** `352,318 │ r07 4.9102 │ med 1.8421 │ Δ +3.068 │ ⚠ 2`
       - (`Δ` = `max - med` in Bands or `outlier - med` in Ranks, colored `spike_amber` when elevated; `⚠ N` omitted when `0`, colored `nan_vermilion` when `> 0`.)
   - **Plot Canvas (`egui_wgpu::Callback`, `band_vertex_gen_cs` / `decimate_buckets_cs`):**
     - Left Y-axis gutter `52 px` (`4` monospace ticks, `10.5px` `ink_muted`); bottom X-axis gutter `16 px` (`5` monospace step ticks).
     - **Bands (`b` = env):** `18%` alpha min..max band polygon (capped at `10%` if `> 50%` height) + `1.5 px` median polyline + crisp `1px` upper/lower spike extrema edges.
     - **Top-5 Outlier Ranks (`b` = ranks):** Top 5 writers ranked by max `|val - med|` in `[step_min, step_max)` rendered at `1.5 px` in `series[0..5]`; remaining writers at `1.0 px` in `ink_muted` (`15%` alpha).
     - **Rewind Ghost (`v` = `AllAttempts`):** Abandoned pre-rewind attempt suffixes rendered **above** vertical cyan cut hairlines at `1.5 px` in `ghost_attempt` (`75%` alpha amber, `5 px` dash / `3 px` gap) terminating in a `5 px` `×` + `att#N` crash glyph.
     - **Spike & NaN Rail Marks:** Top inner rail displays `5 px` `spike_amber` `▲` ticks at spike buckets (clickable → zoom `±200` steps + switch `b` to Ranks highlighting `max_writer`); bottom inner rail displays `4 px` `nan_vermilion` `|` ticks wherever `nan_count > 0` (never interpolated away).
     - **Vertical Annotations:** `1 px` `annotation_cyan` dotted (`fork`) and dashed (`rewind`) vertical hairlines.

4. **Docked 48-Layer Pathology Heatmap Drawer (`34%` of workspace height, collapsible via `h`):**
   - `1px` top `theme.hairline` separator.
   - **Header (`18 px`):** Left: `LAYER HEATMAP: grad/norm/stacked_blocks.[0..47].attn.w_o` (`ink_primary`); Right (synced hover): `L31 · step 352,318 │ val 14.82 │ 9.4× med │ [Inferno ▾] [×]`.
   - **GPU Canvas (`egui_wgpu::Callback`, `heatmap_quantize_cs`):**
     - Locked horizontally to the exact same `52 px` left Y-axis gutter (`L00`, `L15`, `L31`, `L47` monospace ticks) and exact same `[step_min, step_max)` X-axis + synced vertical crosshair as the 6 overview plots above.
     - Right edge: `14 px` vertical colormap scale bar (`min`..`max` ticks).
     - Clicking any row pins a `1 px` `ink_primary` horizontal selection hairline on that layer (`L31`) and displays `[Pin L31]` inline.

---

### Screen 3: MoE 48×384 Routing & Spike/NaN Jump Inspector (`/projects/{project}/runs/{run}/routing`)

- **Top Step-Window Brush (`30 px`, `bg_panel`, `1px` bottom hairline):**
  - Full-width horizontal step track `[0 .. max_step]` showing subtle `moe/drop_fraction` sparkline, vertical `annotation_cyan` placement-epoch boundary lines (`┆ P0`, `┆ P1`, `┆ P2`), and draggable `[step_a .. step_b)` window handles (`accent_active` `2px` edge bars, `12%` fill).
- **MoE KPI & Hover Strip (`38 px` = `20 px` KPI row + `18 px` hover row):**
  - **KPI Row (`20 px`, `font.mono`):** `MOE 48×384 │ win=[380,000..393,216] │ obs=104 │ dead=4 (<1%) │ avg_max=1.70× │ hot=L19:E214 (4.82×) │ drop=1.71% │ epoch=P1` (`avg_max > 2.5×`, `hot > 3.0×`, or `dead > 0` highlighted in `spike_amber`).
  - **Hover Row (`18 px`, `font.mono`):** `Hover: L19 · E214 (phys #088) │ tokens=18,412,990 │ 4.81× layer mean │ 1.25% share` + right-aligned `[Inferno | Viridis | LogRatio ▾]`.
- **MoE 48×384 GPU Matrix (`58%` of remaining height, `heatmap_quantize_cs`):**
  - `52 px` left Y-axis gutter (`L00`, `L15`, `L31`, `L47`), `16 px` bottom X-axis gutter (`E000`, `E096`, `E192`, `E288`, `E383`), `14 px` right colorbar (`0× .. 1× .. 5×`).
  - Pointer hover snaps `1 px` crosshairs across both the hovered layer row and expert column.
  - **Non-MoE Run Fallback:** Collapses top MoE region to one `24 px` bar (`No FixedCounts MoE routing series logged in this run`) and expands the Anomaly Jump Table to `100%` height.
- **Anomaly Filter Bar (`26 px`) + Virtualized Spike/NaN Jump Table (`42%` of remaining height, `row_height = 22.0 px`):**
  - Filter bar: segmented `[All (17)] [Spikes ▲ (3)] [NaNs ⚠ (14)]` + `[/ filter metric or writer...]`.

| # | Column | Width | Align | Format |
| --- | --- | --- | :---: | --- |
| 1 | `KIND` | `66 px` | Left | `▲ Spk` (`spike_amber`) or `⚠ NaN` (`nan_vermilion`) |
| 2 | `STEP` | `86 px` | Right | `font.mono` `352,320` |
| 3 | `ATTEMPT` | `72 px` | Left | `att #4` (`annotation_cyan` suffix `(rew)` if from a rewound attempt) |
| 4 | `METRIC` | `Remainder (min 220 px)` | Left | `font.mono` `grad/norm/stacked_blocks.31.attn.w_o` |
| 5 | `WRITER` | `96 px` | Left | `font.mono` `r07/gpu3` |
| 6 | `VALUE` | `96 px` | Right | `font.mono` `84.2100` or `NaN` (`nan_vermilion`) |
| 7 | `ACTION` | `70 px` | Right | `[Jump →]` (`accent_active` on hover) |

- **Click-to-Jump Behavior (Row click or `Enter`):**
  Navigates immediately to **Screen 2** with:
  1. `step = [max(0, step - 250) .. step + 250]`
  2. `view = AllAttempts` if anomaly belongs to a rewound attempt (else preserves current `view`)
  3. `band = Ranks` with offending `writer` pinned as `series[0]`
  4. If `metric` belongs to a folded layer group, pins that group in the docked heatmap and selects the exact layer row (`L31`).

---

### Global Telemetry Footer (`22 px` fixed) + `Shift+P` 100-Frame A/B Profiler Popover

- **Footer (`22 px`, `font.mono` `11.0 px`, `bg_panel`, `1 px` top hairline):**
  - **Left (Trust/Watermarks):** `snap=1428` (click to toggle pin/live) `│ dur=393,216 · vis=393,216` (`healthy_green` dot; switches to `spike_amber` `◐ stale 42s` if `now - last_visible > 30s` on a `running` run).
  - **Right (Live Compute Telemetry — clickable to open `Shift+P` popover):**
    `[● GPU rust-gpu] │ srv 0.42ms │ up 18µs · cmp 41µs · drw 220µs │ 0.84ms (120fps) │ WebGPU │ [?]`
    *(On CPU mode: `[○ CPU Rust/WASM] │ ... │ 2.41ms (120fps) │ WebGPU`; on WebGL2 fallback: `[○ CPU WASM] │ ... │ WebGL2`.)*
- **`Shift+P` Compute Profiler & A/B Sweep Popover (`380 px × 236 px`, anchored bottom-right `4 px` above footer, flat `bg_panel`, `1px` `hairline_strong`, `0` shadow):**
  - Rolling 120-frame table (`STAGE` | `GPU rust-gpu (p50/p95)` | `CPU Rust/WASM (p50/p95)`) for `upload µs`, `compute µs`, `draw µs`, `frame ms`, `active_pts`, `backend`.
  - Bottom action bar (`28 px`): `[Run 100-Frame A/B Sweep]` (executes `10` warm-up + `100` measured GPU frames and `10` warm-up + `100` measured CPU frames with deterministic `±1%` viewport pan oscillation so compute shaders never cache-bypass), `[Copy TSV]`, and `speedup: 14.3×` (`accent_active` mono token).

---

## 4. Phase D — 12-Point Visual Audit Rubric (Live Chromium Screenshot Gate)

Every Chromium screenshot of Screens 1, 2, 3 (plus Dark/Light and `Shift+P` popover) will be graded strictly **PASS / FAIL** against these 12 checks before Phase D sign-off:

| # | Audit Check | PASS Criteria | Automatic FAIL |
| --- | --- | --- | --- |
| **1** | **Zero AI-Slop Chrome** | Strictly flat matte surfaces, `1 px` hairlines, `<= 2 px` control radius, `0` drop shadows, `0` gradients, `0` decorative icons or marketing prose. | Any rounded SaaS card, glow, gradient, drop shadow, welcome banner, or explanatory paragraph. |
| **2** | **Color Restraint** | All chrome is neutral charcoal/slate (Dark) or paper/slate (Light); saturation appears **only** on curves, bands, spikes (`#F59E0B`), NaNs (`#EF4444`), annotations (`#22D3EE`), heatmaps, and single active tab/focus hairline. | Colored KPI cards, rainbow status pills, tinted panel headers, or unmotivated accent colors. |
| **3** | **Tabular Numerals & Alignment** | Every numeric column, axis tick, crosshair HUD value, and footer timing uses monospace `tabular-nums`, right-aligned in tables, with consistent decimal formatting. | Proportional digits, jagged right edges, or horizontally jittering live counters. |
| **4** | **Above-the-Fold 1440×900 Fit (Screen 2)** | All 6 overview plots (3×2) + Trust Strip + docked 48-layer heatmap + 240px sidebar + 28px top bar + 22px footer fit cleanly at `1440×900` with zero clipped labels or vertical scrollbars. | Cut-off plot axes, vertical scroll required to see the 6th plot or heatmap, or overlapping text. |
| **5** | **Data-Ink Ratio >= 85%** | Plot canvases dominate every cell; inline `18 px` header holds title + synced readout without redundant legends or multi-row toolbars; subtle ticks, no heavy grid webs. | Redundant chart legends, chunky chart toolbars, oversized margins, or dense bright gridlines. |
| **6** | **Spike & NaN Honesty** | 1-step spikes are razor-visible in the 64-rank min/max envelope with amber `▲` top-rail markers; NaNs render explicit vermilion `|` bottom-rail ticks and non-zero counters (never interpolated across). | Smooth/averaged curves hiding spikes, or missing NaN gaps without explicit tick marks. |
| **7** | **Rewind Ghost & Provenance Clarity** | `AllAttempts` (`v`) renders abandoned pre-rewind curves as crisp `55%` alpha dashed ghosts ending in `×`; fork/rewind vertical hairlines are legible without occluding curve peaks; checkpoint popover lists blended inputs cleanly. | Solid indistinguishable overlapping attempts, unlabeled cut lines, or clipped tooltip text. |
| **8** | **Layer-Axis & MoE Heatmap Sharpness** | 48-layer norm heatmap (Screen 2) and 48×384 MoE matrix (Screen 3) render razor-sharp pixel-aligned GPU cells (`max_rgba_diff = 0/255`), aligned X-axis ticks, legible colorbar, and exploding layer / hot expert pops visually in `< 1 s`. | Blurry bilinear smear across 48 rows, misaligned X-axis vs overview plots, or missing colorbar/labels. |
| **9** | **Screen 1 Table Density & Provenance** | `22 px` rows virtualized cleanly over 10k+ runs; explicit `(lst)` / `(sum)` / `(ckpt)` header provenance suffixes; 1-token state glyphs (no rounded pill tags); `▲`/`⚠` anomaly counts right-aligned cleanly. | Tall SaaS table rows (`> 32 px`), colored pill badges, missing provenance labels, or truncated run names without room. |
| **10** | **Crosshair & Drilldown Legibility** | Synced `1 px` crosshair aligns vertically across all 6 plots + 48-layer heatmap; `step │ med │ min..max │ Δ │ ⚠` readout never clips or wraps; `b` Rank Drilldown clearly separates Top-5 outliers over muted `15%` background ranks. | Unsynced crosshairs, wrapping/overflowing plot headers, or 64-line unreadable spaghetti. |
| **11** | **Honest Compute Telemetry & A/B HUD** | `22 px` footer prints live non-zero `srv`, `up`, `cmp`, `drw`, `ms`, `fps`, and true backend (`WebGPU` vs `WebGL2`); `g` toggles seamlessly without blanking; `Shift+P` popover aligns p50/p95 GPU vs CPU columns cleanly. | Blank/hardcoded `0 µs` timings, fake `GPU` label on WebGL2 fallback, or blank flash on `g` toggle. |
| **12** | **Dark & Light Wireframe Parity** | Both Dark and Light palettes preserve contrast (`>= 4.5:1` primary text, crisp hairlines, readable curves/bands/amber/vermilion/cyan on both `#0E1013` and `#FAFBFC`). | Washed-out yellow/cyan lines on Light mode, invisible hairlines, or untransitioned dark fragments in Light mode. |
