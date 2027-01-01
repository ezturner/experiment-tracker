# Expansion Wave 1 Wireframe Spec: Screen 4 (`Compare`), Run Integrity Ledger & SQL Drawer

Implementation-ready wireframe specification for Wave 1 in `crates/trk-ui`. All colors, typography, hairlines, and zero-slop rules inherit strictly from [wireframe-tokens.md](wireframe-tokens.md).

---

## 1. Global Top Bar & Keyboard Extensions

Top bar stays **strictly `28.0 px` fixed, single row**:
`trk │ [east ▾] │ [1:Runs] [2:Run] [3:Routing] [4:Compare] │ ... │ [SQL] │ PG+Local │ ☾ │ [● GPU rust-gpu]`

| Key | Context | Action |
| --- | --- | --- |
| `4` | Global (input unfocused) | Switch to **Screen 4 (`4:Compare`)** |
| `a` | Screen 4 | Cycle Alignment: `Step` → `Fork Δ=0` → `Tokens` |
| `d` | Screen 4 | Toggle per-panel **`B − A` Delta Strips** |
| `c` | Screen 4 | Collapse/expand top **Config-Diff Strip** |
| `i` | Screen 2 | Toggle **Run Integrity Ledger Popover** (`[Can I Trust This Run?]`) |
| `Shift+S` | Global | Toggle docked **Read-Only SQL Query Drawer** (`Ctrl+Enter` executes query; `Esc` closes) |

---

## 2. Screen 4 (`4:Compare`) — Fork-Aligned Compare & Config-Diff-Only View

**Route & URL State:** `/projects/{project}/compare?runs=r1,r2&align=step|fork|tokens&diff=changed|all&delta=1|0&step=a..b&gpu=on|off`
- **Entry:** Click `[Compare (N)]` on Screen 1 after checking `>= 2` runs, OR press `4` / click `4:Compare` (if `< 2` runs selected, auto-load default pair `marin-535b-hero` (A, baseline) vs `marin-535b-fork-lr2e4` (B) so Screen 4 is immediately live and inspectable).

```text
┌─────────────────────────────────────────────────────────────────────────────────────────────────┐
│ trk │ [east ▾] │ [1:Runs] [2:Run] [3:Routing] [4:Compare*] │ [SQL] │ PG+Local │ ☾ │[● GPU rust]│ 28px
├─────────────────────────────────────────────────────────────────────────────────────────────────┤
│ ■ A: marin-535b-hero (base)  ■ B: marin-535b-fork-lr2e4  [+Run] │ Align:[Step|Fork Δ=0*|Tokens] │ 26px
│                                                                 │ [Diff: Changed(4)*|All] [ΔOn] │
├─────────────────────────────────────────────────────────────────────────────────────────────────┤
│ CONFIG DIFF (4 / 312 keys differ)                                                    [c:Hide]   │ 20px
├───────────────────────────┬──────────────────────────────────┬──────────────────────────────────┤
│ KEY                       │ ■ A: marin-535b-hero (base)      │ ■ B: marin-535b-fork-lr2e4       │ 22px
├───────────────────────────┼──────────────────────────────────┼──────────────────────────────────┤
│ optim.learning_rate       │ 3.00e-4                          │ 2.00e-4  (-33.3%)                │ 20px
│ history_parent            │ marin-535b-v2 @ 390,250          │ marin-535b-hero @ 390,250        │ 20px
│ checkpoint_inputs         │ 11-avg (ckpt-390250) + optim     │ 11-avg (ckpt-390250) + ema       │ 20px
│ git_sha                   │ 8f3a2c1* (dirty)                 │ 9b4e10d  (clean)                 │ 20px
├───────────────────────────┴───────┬──────────────────────────┴───────┬──────────────────────────┤
│ train/loss   +180 │ A 1.842 │ B 1.839 │ B-A -0.0027 │ div@+62  │ train/grad_norm ... │ optim/lr │ 18px
│ ┌─────────────────────────────────┐ │ ┌────────────────────────────┐ │ ┌──────────────────────┐ │
│ │ [Overlay: A (series[0]) + B     │ │ │ [Overlay + cyan ┆ div@+62] │ │ │ [Overlay]            │ │ 74%
│ │  (series[1]) aligned at Δ=0]    │ │ │                            │ │ │                      │ │ cell
│ ├─────────────────────────────────┤ │ ├────────────────────────────┤ │ ├──────────────────────┤ │
│ │ [Delta B-A: 0 line, green/red]  │ │ │ [Delta B-A]                │ │ │ [Delta B-A]          │ │ 26%
│ └─────────────────────────────────┘ │ └────────────────────────────┘ │ └──────────────────────┘ │
├─────────────────────────────────────┼────────────────────────────────┼──────────────────────────┤
│ throughput/mfu ...                  │ eval_dropless/bpb ...          │ moe/drop_fraction ...    │ Row 2
│ [Overlay 74% + Delta B-A 26%]       │ [Overlay 74% + Delta B-A 26%]  │ [Overlay 74% + Delta 26%]│
├─────────────────────────────────────┴────────────────────────────────┴──────────────────────────┤
│ compare=2 runs │ align=fork (Δ=0@390,250) │ div=4/6 │ [● GPU] srv 0.14ms │ up <5µs cmp 42µs [?] │ 22px
└─────────────────────────────────────────────────────────────────────────────────────────────────┘
```

### Exact Proportions & Rules (Screen 4)
1. **Compare Control Bar (`26 px` fixed, single horizontal row, `bg_panel`, `1px` bottom hairline):**
   - Left: Flat `2px`-radius run tokens (`1px` `hairline` border, `6×6 px` Okabe-Ito swatch `series[0..4]`): `■ A: marin-535b-hero (base)` and `■ B: marin-535b-fork-lr2e4` (`×` removes when `>2` runs; clicking a run promotes it to Baseline `A`; `[+Run]` opens inline filter dropdown up to 5 runs).
   - Right: Segmented `[Step | Fork Δ=0 | Tokens]` (`a`), `[Changed (N) | All]`, and `[Δ Strip]` (`d`).
2. **Top Config-Diff-Only Strip (`22%` of workspace height, clamped `110 px .. 190 px`, collapsible via `c`):**
   - `egui_extras::TableBuilder`: `22 px` header, `20 px` fixed rows, `font.mono` `11.0 px`.
   - Columns: `KEY` (`230 px` fixed, left, `ink_secondary`) | `■ A: <run_a> (base)` (`Remainder`, left, `ink_secondary`) | `■ B: <run_b>` (`Remainder`, left, `ink_primary` + `2px` left `series[1]` accent tick on differing cells; optional numeric delta suffix e.g. `(-33.3%)` in `spike_amber`).
   - **Strict Zero-Noise Rule:** `Changed` mode renders **only** keys where at least one compared run differs (including `history_parent`, `checkpoint_inputs` summary, `git_sha`, and flattened hyperparams). Never dump 300 identical YAML keys unless user explicitly clicks `All`.
   - Empty diff state (`0` differing keys): single centered hairline row `0 / 312 config keys differ (identical config)`.
3. **Bottom `78%` — 2×3 Synced GPU Overlay Grid (`6` curated overview panels):**
   - Same 2×3 widescreen layout and `15%` Y-headroom as Screen 2, separated by `1px` `theme.hairline`.
   - **Inline Header (`18 px`, `font.mono` `11.0 px`):**
     - Left: metric name (`train/loss`).
     - Right (synced hover or tail): `+180 │ A 1.8421 │ B 1.8394 │ Δ -0.0027` (`-0.0027` in `healthy_green` if moving in improvement direction per metric goal `minimize|maximize`, `nan_vermilion` if regressing, `ink_secondary` if neutral). A, B and Δ come from one aligned sample: `B ~1.8394` if B is interpolated there, `Δ —` if either has no value.
   - **Primary Overlay Sub-Pane (`74%` of cell height, `egui_wgpu::Callback`):**
     - Draws Run A (`series[0]`, `1.5 px`) and Run B (`series[1]`, `1.5 px`) + optional subtle `10%` band fill; shared synced vertical crosshair (`theme.crosshair`) across all 6 overlays + all 6 delta strips.
     - **Alignment modes:**
       - `Step`: raw step axis `[min_step .. max_step]`, cyan dotted `┆ fork@390,250`.
       - `Fork Δ=0`: shifts X-axis to `step - common_fork_step` (`Δ=0` hairline in `annotation_cyan`), defaulting initial viewport to `[-1,500 .. +max_post_fork]` so post-fork divergence is immediately zoomed and readable.
       - `Tokens`: X-axis scaled to tokens seen (`T` / `B` suffix).
     - **Automatic First-Divergence Marker (`┆ div@step`):** First post-fork bucket where `|B - A| > 2.0 × σ_base` sustained for `>= 2` consecutive buckets. Rendered as `1px` `annotation_cyan` dashed vertical line with `div@+62` (or `div@390,312` in Step mode) placed at `plot_top + 16px` cleanly below the 18px header (`0` collision with `fork` line by offsetting `+14px` vertically when within `40px` horizontally).
   - **Integrated `B − A` Delta Sub-Pane (`26%` of cell height, `1px` top `theme.hairline`, hidden if `d` = Off):**
     - Shares exact `52 px` left Y-axis gutter (`+`, `0`, `-` monospace ticks) and synced X-axis & crosshair.
     - Draws `0` baseline (`grid_subtle`), `1.25 px` signed difference curve (`B − A`), and `16%` alpha fill between curve and `0` (`healthy_green` on goal-improving side, `nan_vermilion` on regressing side).

---

## 3. Inline Run Integrity Ledger Popover (`[Can I Trust This Run?]`)

**Trigger (Screen 2):** Click `git:8f3a2c1*` or `writers:64/64` on Screen 2's Trust Strip, OR press **`i`**.
**Container:** Flat `egui::Area` anchored `4 px` below Screen 2's Trust Strip (`380 px` fixed width, auto height clamped `<= 460 px`, `bg_panel`, `1px` `hairline_strong` border, `0 px` radius, **`Shadow::NONE`**). `Esc` or `[×]` closes.

```text
┌────────────────────────────────────────────────────────────────┐
│ RUN INTEGRITY LEDGER                     ▲ WARN (2)      [×]   │ 24px hdr
├────────────────────────────────────────────────────────────────┤
│ PROVENANCE                                                     │ 18px sec
│   git_sha      8f3a2c1  DIRTY (+3 files)                       │ 18px
│   snapshot     snap=4 (live) · mode=PG+Local                   │ 18px
│   command      torchrun --nproc=8 train.py --recipe=hero...    │ 18px
├────────────────────────────────────────────────────────────────┤
│ WRITERS & WATERMARKS                                           │ 18px sec
│   writers      ● 64 / 64 active (last hb 1.2s ago)             │ 18px
│   watermarks   dur=393,216 · vis=393,216 · lag=0 steps         │ 18px
├────────────────────────────────────────────────────────────────┤
│ SILENT-FAILURE CHECKS                                          │ 18px sec
│   NaN samples          ⚠ 14 (att #2, #4)          [Inspect →]  │ 18px
│   Loss / Grad spikes   ▲ 3  (max 84.21 @ 352,318) [Inspect →]  │ 18px
│   Frozen loss (>500st) ✓ pass (σ=0.014)                        │ 18px
│   Dead / zero-grad     ✓ pass (48/48 layers updating)          │ 18px
│   Skipped step gaps    ✓ 0 gaps in Lineage                     │ 18px
├────────────────────────────────────────────────────────────────┤
│ CHECKPOINT BLEND DAG  (fork_from: marin-535b-v2 @ 390,250)     │ 18px sec
│   ROLE       WEIGHT   STEP     URI                             │ 18px hdr
│   weights    11-avg   390,250  s3://marin/535b/ckpt-390250..   │ 18px
│   optimizer  1.00     390,250  s3://marin/535b/opt-390250      │ 18px
│   dataloader 1.00     390,250  s3://marin/535b/dl-390250       │ 18px
├────────────────────────────────────────────────────────────────┤
│ AGENT / CLI VERIFICATION                  [Copy CLI] [Copy SQL]│ 20px
│   trk query --run marin-535b-hero --snap 4 health              │ 22px box
└────────────────────────────────────────────────────────────────┘
```

### Exact Ledger Semantic Rules
- **Overall Verdict Token (top-right):**
  - `× ANOMALY` (`nan_vermilion`) if `nan_count > 0` OR frozen loss OR dead layer OR skipped gaps.
  - `▲ WARN` (`spike_amber`) if `0` NaNs/silent failures, but `git_dirty` OR `spikes > 0` OR stale watermark.
  - `● VERIFIED` (`healthy_green`) if all checks pass cleanly.
- **Interactive Links:** `[Inspect →]` on `NaN samples` / `Spikes` jumps directly to Screen 3 pre-filtered (`kind=nan` / `kind=spike`) and closes the ledger.
- **Copy Buttons:** `[Copy CLI]` copies `trk query --run <run> --snap <snap> health`; `[Copy SQL]` copies a ready-to-run `SELECT` check and optionally opens the SQL Drawer.

---

## 4. Minimalist Read-Only SQL Query Drawer (`Shift+S` or Top Bar `[SQL]`)

**Container:** Docked bottom pane (`TopBottomPanel::bottom("trk_sql_drawer")`) mounted **above** the `22 px` telemetry footer so the telemetry bar stays permanently visible. Default height **`36%`** of window height (`220 px .. 380 px` resizable clamp, `1px` top `hairline_strong` divider, `bg_canvas`). Works on **any** screen without clearing charts.

```text
┌─────────────────────────────────────────────────────────────────────────────────────────────────┐
│ SQL> [ SELECT run_id, state, step, loss, eval_bpb FROM runs ORDER BY eval_bpb ASC LIMIT 50    ] │ 26px
│      [Run (Ctrl+Enter)]   50 rows · 1.4ms · snap=4 · RO (cap 10k)          [Copy TSV]      [×]  │ 22px
├─────────────────────────────────────────────────────────────────────────────────────────────────┤
│ Presets: [1: Top Runs by eval_bpb]  [2: Worst MoE Layers]  [3: Anomaly Summary]                 │ 22px
├──────────────────────────┬──────────┬──────────┬──────────┬──────────┬──────────────────────────┤
│ run_id                   │ state    │ step     │ loss     │ eval_bpb │ grad_max                 │ 22px hdr
├──────────────────────────┼──────────┼──────────┼──────────┼──────────┼──────────────────────────┤
│ marin-535b-fork-lr2e4    │ running  │  390,450 │   1.8394 │   0.6138 │                   84.210 │ 22px row
│ marin-535b-hero          │ running  │  393,216 │   1.8421 │   0.6142 │                   84.210 │ 22px row
│ ... (virtualized 22px Arrow rows; numeric columns right-aligned tabular-nums; NaN vermilion)    │
└─────────────────────────────────────────────────────────────────────────────────────────────────┘
```

### Exact SQL Drawer Rules
1. **3 One-Click Researcher Presets:** Clicking a preset populates the SQL input AND immediately fires `POST /v1/query/sql` pinned to active `snapshot`:
   - **`[1: Top Runs by eval_bpb]`:** top 50 runs sorted by lowest `eval_bpb` (`checkpoint_score`).
   - **`[2: Worst MoE Layers]`:** per-layer `max/mean` imbalance and dead-expert count across the active run's 48 layers.
   - **`[3: Anomaly Summary]`:** grouped NaN count and peak spike value by `(metric, writer)` across the active run.
2. **Virtualized Result Table:** `egui_extras::TableBuilder` (`22 px` fixed row height, `22 px` header, `font.mono` `11.5 px`). Auto right-aligns `Int*`/`Float*` Arrow columns (`tabular-nums`), left-aligns `Utf8`, renders `NULL` as muted `—` and IEEE `NaN` in `nan_vermilion`.
3. **Read-Only Error Honesty:** On HTTP `400`/`403`/`429` (e.g., syntax error or blocked `DROP`/`UPDATE`), render a single `22 px` inline vermilion strip directly under the Preset row (`403 Forbidden: read-only SQL engine rejects write statements`) without clearing the user's SQL query text.

---

## 5. Expansion Wave 1 — 6-Point Visual Audit Rubric (Phase D Screenshot Gate)

Every Chromium WebGPU + Native Desktop screenshot of Expansion Wave 1 will be graded strictly **PASS / FAIL** against these 6 checks (in addition to zero regressions on the existing 12-point MVP rubric):

| # | Audit Check | PASS Criteria | Automatic FAIL |
| --- | --- | --- | --- |
| **1** | **Config-Diff Zero-Noise** | Screen 4's top strip (`<= 22%` height) displays **only differing keys** (`4 / 312 keys differ`), crisp `20 px` monospace rows, swatch-matched `A (base)` vs `B` columns, and zero identical-YAML clutter. | Dumping all 300+ identical keys by default, tall SaaS cards, or clipped run-name headers. |
| **2** | **Fork-Aligned (`Δ=0`) Overlay & `B − A` Delta Strip** | `Align: Fork Δ=0` aligns both curves cleanly at `Δ=0` (`annotation_cyan` hairline); each panel's bottom `26%` `B − A` delta strip shares exact X-axis, `52 px` Y-gutter, and synced crosshair with bi-directional `healthy_green`/`nan_vermilion` fill around `0`. | Misaligned X-axis between overlay and delta strip, missing `0` guide, or inverted green/red goal direction (e.g., lower loss colored red). |
| **3** | **First-Divergence Marker (`div@`) Clarity** | `┆ div@step` cyan dashed hairline + label renders cleanly inside plots without colliding with the `18 px` header, `fork@` label, or curve peaks; inline header delta readout (`A \| B \| Δ`) never truncates. | Overlapping `div@` / `fork@` labels, header overflow, or unlabeled vertical lines. |
| **4** | **Run Integrity Ledger (`i`) Wireframe Discipline** | Flat `380 px` popover (`Shadow::NONE`, `0 px` radius, `1px` `hairline_strong`) cleanly renders Verdict (`VERIFIED`/`WARN`/`ANOMALY`), Provenance, Writers/Watermarks, all 5 Silent-Failure checks, Checkpoint Blend DAG, and `[Copy CLI]`/`[Copy SQL]` without clipping or prose walls. | Drop shadows, rounded modal styling, verbose paragraph explanations, or clipped rows. |
| **5** | **SQL Drawer (`Shift+S`) Usability & Tabular Honesty** | Docked cleanly above the `22 px` footer without breaking active charts; 3 clickable presets work live; virtualized `22 px` Arrow result table right-aligns numerics, highlights `NaN` vermilion / `NULL` `—`, shows `rows · ms · snap · RO`, and `[Copy TSV]` works. | Blocking full-screen SQL modal, misaligned columns, missing `RO` / timing feedback, or blank error state on invalid SQL. |
| **6** | **1440×900 Fit, Dark/Light Parity & Zero MVP Regression** | Screen 4, Integrity Ledger, and SQL Drawer all fit cleanly at `1440×900` in both Dark and Light (`#0E7490`/`#B45309`) themes with zero top-bar wrap (`28 px` single row) and zero regression on Screens 1–3. | Wrapped top bar (`>28 px`), Light-mode dark leaks, or footer occlusion. |
