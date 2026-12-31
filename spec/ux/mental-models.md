# Research workflows and diagnostic tools

`trk`'s mental model is a **Training Flight Recorder & Diagnostic Oscilloscope** (inspired by Perfetto, Tracy Profiler, Rerun, and Edward Tufte's small multiples):
- **Flight Recorder:** Every rank, every step, every attempt, every NaN, every checkpoint input, and every visibility watermark is recorded durably without blocking training (`0` lost steps on `kill -9`, explicit `is_nan`, MVCC `snapshot` consistency).
- **Diagnostic Oscilloscope:** Calm, flat, 1px hairline wireframe chrome surrounds razor-sharp, GPU-rendered diagnostic viewports. The chrome gets out of the way; the signal — spikes, bands, exploding layers, abandoned pre-rewind trajectories, and MoE routing hotspots — owns 100% of the visual saturation.

---

## 1. Researcher Mental Models Across All 5 Personas

Every claim below is tagged **`[Observed]`** (verified in Marin, AI2 OLMo, `prime-rl`, TorchTitan, or tracker benchmarks) or **`[Hypothesis]`** (requires live screen-share confirmation before locking v1 workflows).

### P1. Frontier Pretraining Engineer *(Marin 535B / AI2 OLMo)*
- **Mental Model:** *"I am piloting a $2M+ multi-week distributed job across 64–704 GPUs. One silent numerical pathology or bad checkpoint handoff wastes days of compute. I think in terms of **lineage across forks/rewinds**, **layer depth (`0..47`)**, **cross-rank variance**, and **expert load balance** — never flat scalar keys."* `[Observed]`
- **First 5-Second Questions:**
  1. Is the current attempt alive and advancing (`visible_step` fresh, `mfu` nominal, `grad_norm` bounded)? `[Observed]`
  2. Did any rank emit a `NaN` or 1-step spike since I last looked? `[Observed]`
  3. After last night's rewind or fork (`fork_from=390,250`), is the stitched lineage smoothly continuing the parent loss curve? `[Observed]`
- **Problems to avoid:**
  - Splits one 11-week training effort into ~10 disconnected runs; drops repeated steps on rewind (`step < current_step` rejected). `[Observed]`
  - Spawns 3,806 separate scalar panels for Marin's 257 groups, hiding the single exploding layer (`stacked_blocks.31`) inside a multi-minute scroll. `[Observed]`
  - Averages or downsamples away 1-step spikes and hides which GPU rank diverged. `[Observed]`

### P2. RL Post-Training Researcher *(`prime-rl` / GRPO / Async Multi-Writer)*
- **Mental Model:** *"My training loop is an asynchronous coupled system: **orchestrator + vLLM samplers + trainer** writing to one shared run on dual clocks (`step` and wall `time_ms`). I don't care about 2,000 raw metrics — I care about **reward vs. entropy collapse**, **truncation spikes**, **trainer-vs-sampler stalls (`wait_side`)**, and inspecting the actual rollout trajectories when reward drops."* `[Observed]`
- **First 5-Second Questions:**
  1. Is `reward` rising without `entropy` collapsing or `truncation` spiking? `[Observed]`
  2. Which side of the async loop is stalled (`wait_side`, `step_time`)? `[Observed]`
  3. Are both `Trainer` and `Orchestrator` writers still heartbeating on the shared run? `[Observed]`
- **Problems to avoid:**
  - Auto-generates a panel per key, burying the 6–7 metrics that actually matter. `[Observed]`
  - Shared-mode multi-writer runs suffer partial-step ambiguity and premature finish states when a secondary writer exits. `[Observed]`
  - Jumping from a reward-drop step to exact rollout samples requires leaving the chart context or waiting on slow table UIs. `[Hypothesis]`

### P3. Sweep / Mega-Project Lead *(10k–127k Runs)*
- **Mental Model:** *"My project is a **columnar database of experiments** (`127,114` runs in Marin). I think in typed SQL-like predicates (`lr <= 3e-4 AND loss < 2.2 ORDER BY eval/bpb ASC`), **config diffs** (show me only the 2 keys that changed, never 300 identical YAML keys), and **fork-aligned comparisons** (did the 200-step ablation diverge from the parent?)."* `[Observed]`
- **First 5-Second Questions:**
  1. Which 5 runs out of 127k beat the baseline on `eval_dropless/bpb` without blowing up `grad_norm`? `[Observed]`
  2. Which exact hyperparameters or checkpoint inputs differ between candidate B and parent A? `[Observed]`
  3. Did candidate B actually win after `fork_step`, or is the summary column showing a stale/explicit override? `[Hypothesis]`
- **Problems to avoid:**
  - Browser DOM slows to a crawl or locks up on multi-thousand-run tables; filtering/sorting feels sluggish. `[Observed]`
  - Conflates `latest_sample`, manual summary overrides, and checkpoint-bound eval scores into one opaque summary column. `[Observed]`

### P4. Solo / HPC / Flight-Recorder Researcher
- **Mental Model:** *"My logger is a **zero-daemon local black box** on NVMe/shared filesystem. It must never stall Rank 0, never trigger NCCL watchdog timeouts, never leak `/tmp` staging files, and never drop the final crash steps when SLURM sends `SIGKILL` or OOM-killer hits. When I inspect or plot for a paper, I want **100% exact unsampled values**."* `[Observed]`
- **First 5-Second Questions:**
  1. Can I open `./data` right now (`trk ui ./data` or `trk serve --mode file ./data`) with zero Docker, login, or cloud account? `[Observed]`
  2. Are the final 10 steps before the `SIGKILL` crash intact on disk? `[Observed]`
  3. Can I zoom to exact raw floats (`f64` / lossless `f32`) with zero hidden 500-point sampling? `[Observed]`
- **Problems to avoid:**
  - Expensive logging can stall training. Buffered samples can also be lost on abrupt shutdown.
  - Hosted vendor shutdowns (e.g., Neptune) and bespoke local formats threaten permanent run history ownership. `[Observed]`

### P5. Autonomous Coding / Research Agent *(Claude Code, Codex, `autoresearch`)*
- **Mental Model:** *"I have no eyes and a strict context budget. I need **deterministic, snapshot-pinned, schema-exact answers** (`trk query`, `POST /v1/mcp`) that tell me: (a) is this run trustworthy (`0` NaNs, clean git SHA, locked eval set, verified checkpoints), and (b) did my hypothesis beat baseline beyond run-to-run noise — without dumping 50 KB of noisy JSON into my context window."* `[Observed]`
- **First 5-Second Questions (per tool call):**
  1. `run_health(run, snapshot)`: any NaNs, silent frozen losses, stalled watermarks, or unfinalized steps? `[Observed]`
  2. `find_spikes(run, metric, threshold)`: exact `(step, writer, value)` anomalies after `seq` dedup. `[Observed]`
  3. `diff_runs(a, b)`: exact config diff + post-fork metric deltas at pinned snapshots. `[Hypothesis]`
- **Problems to avoid:**
  - Slow, rate-limited GraphQL/CLI APIs produce verbose payloads that cause context rot, and lack built-in trust/provenance verdicts (`git_dirty`, NaN counts, explicit vs. latest summary separation). `[Observed]`

---

## 2. The "5-Second Health / 30-Second Root-Cause" Diagnostic Loop

Every interaction in `trk` is budgeted around a two-stage clinical triage loop. If a screen forces configuration before delivering Stage 1, or loses context when drilling into Stage 2, the design has failed.

```text
  [0s] Open Run / Project
        │
        ▼
  ┌───────────────────────────────────────────────────────────────────────────┐
  │ STAGE 1: 5-SECOND HEALTH VERDICT  ("Is it alive, clean, and on-track?")  │
  │  • Pinned snapshot + 4 watermarks (durable/vis/stale) in Trust Strip     │
  │  • Auto-curated 6-panel overview (never 3,806 auto-spawned charts)       │
  │  • Exact spike ▲ and NaN ⚠ counters visible in the global step timeline  │
  │  • 64-rank min/med/max envelopes rendered at 60–120 FPS (<10 ms server)  │
  └───────────────────────────────────┬───────────────────────────────────────┘
                                      │ Anomaly spotted (spike, NaN, drift, rewind, imbalance)
                                      ▼
  ┌───────────────────────────────────────────────────────────────────────────┐
  │ STAGE 2: 30-SECOND ROOT-CAUSE ISOLATION  ("Which rank, layer, or step?") │
  │  • Press `v` → `AllAttempts` reveals dashed pre-rewind crash trajectory  │
  │  • Click folded layer group → 48×step GPU heatmap exposes layer 31       │
  │  • Drag-zoom + press `b` → expands 64-rank envelope to guilty `rank 7`   │
  │  • Press `3` → 48×384 MoE heatmap + clickable Spike/NaN jump table       │
  └───────────────────────────────────────────────────────────────────────────┘
```

### Diagnostic tasks

| Researcher Question | How `trk` Answers Directly | Target Budget |
| --- | --- | --- |
| *"Is my 393k-step run healthy right now?"* | Auto-selects 6–8 curated overview panels matching Marin/OLMo/`prime-rl`/TorchTitan vocabulary; Trust Strip distinguishes `durable`, `visible`, and `stale >30s` watermarks. | **`< 5 s` visual verdict** (`< 10 ms` server) |
| *"Why did we rewind at step 352,321?"* | Press `v` to switch `Lineage` → `AllAttempts`: abandoned pre-rewind divergence overlays as a **dashed amber ghost** directly behind the clean recovery curve. | **`1 keypress` (`< 16 ms`)** |
| *"Which transformer layer exploded?"* | Deterministic `blocks.N` / `layer_N` folding collapses 3,806 keys into 257 groups; 1 click renders a **48 × step Viridis/Inferno GPU heatmap** where layer 31 burns bright immediately. | **`1 click` (`< 10 ms`)** |
| *"Was that loss spike global or 1 bad GPU rank?"* | Default view shows a crisp **spike-preserving 64-rank min/med/max envelope**; clicking a spike marker or pressing `b` isolates the exact outlier rank lines (`rank 7`) with step-exact byte-range zoom. | **`1 drag + 1 key` (`b`)** |
| *"Are MoE experts imbalanced after placement change?"* | Tab `3` renders the interactive **48 × 384 GPU routing matrix** over any brushed `[a, b)` step window via exact 256-step `u64` prefix blocks (`~1.2 ms`), displaying `max/mean` imbalance and placement boundaries. | **`1 tab + brush` (`< 10 ms`)** |
| *"Can I trust this run's numbers (or an agent's claim)?"* | Trust Strip surfaces exact `nan_count` (with red bottom-axis tick marks), pinned MVCC `snapshot`, `git_sha` (+ dirty flag), multi-checkpoint blend inputs, and explicit summary provenance (`latest` vs `explicit` vs `checkpoint`). | **Always visible (`0 clicks`)** |

---

## 3. Interaction design

These six primitives define `trk`'s product identity. Every one of them exists directly in the MVP (`Screens 1–3`) and is powered by the formal data model (`spec/data-model.md`) and `rust-gpu` shader pipeline (`spec/frontends.md`).

### Primitive 1: Rewind & Fork Archaeology (Dashed Pre-Rewind Ghosts)
- **Visual Grammar:**
  - Every `fork` (`history_parent`) renders as a crisp 1px vertical hairline (`#8A93A2`, dotted) annotated at top margin: `┆ fork@390,250`. Hovering reveals the exact **checkpoint blend manifest** (e.g., `11 averaged weights · optim: ckpt-390250 · parent: marin-535b-v2@snap=912`).
  - Every `rewind` (attempt rollback) renders as a 1px vertical hairline (`#F59E0B`, dashed) annotated `┆ rewind@352,321`.
  - **`Lineage` (default):** Seamless stitched curve across parent forks and surviving attempt segments; abandoned suffixes are masked cleanly.
  - **`Execution`:** Clips strictly to the active attempt (`attempt_id`), showing fresh live-health framing without parent scale distortion.
  - **`AllAttempts`:** Renders the active lineage in full saturation (`100%` alpha) and overlays **every abandoned pre-rewind suffix as a dashed ghost curve (`55%` alpha, amber/slate dash pattern)** with an `×` crash/exit marker at its terminal step. Researchers see *what failed* and *how the recovery diverged* in the same coordinate frame.

### Primitive 2: Layer-Axis Pathology Heatmaps (`blocks.N` / `layer_N` Folding)
- **Rule:** Any metric namespace with `>= 4` numeric-indexed siblings (`grad/norm/stacked_blocks.[0..47].attn.w_o`, `train/router/layer_[0..47]/routing_entropy`) is **never** expanded into 48 separate line panels by default. It appears as a single collapsed row in the left metric tree with a count tag (`attn.w_o [48]`) and a tiny inline health glyph (`▲` if any layer spiked, `⚠` if any layer emitted NaN).
- **Rendering:** Selecting a layer group renders a **48 × step GPU-accelerated Viridis/Inferno heatmap** locked to the exact same horizontal step axis and crosshair as the overview charts above it.
  - Y-axis: layer index `0` (top) to `N-1` (bottom), tabular monospace ticks (`L00`, `L15`, `L31`, `L47`).
  - Hovering any `(step, layer)` cell highlights the row/column hairline and prints exact `L31 · step 352,318 · val 14.82 (9.4× median)` in the panel header.
  - Clicking a layer row pins that single layer's exact curve into a comparison overlay without losing the heatmap context.

### Primitive 3: Spike-Preserving 64-Rank Envelopes + Click-to-Outlier-Rank
- **Rule:** Decimation **never** uses mean-only downsampling. Every dyadic bucket stores exact `(min, median, max, count, nan_count)` plus click-through extrema `(max_step, max_writer)` / `(min_step, min_writer)`.
- **Visual Grammar:**
  - **Envelope mode (`b` = Bands, default):** Draws the cross-rank `median` as a razor-sharp 1.5px anti-aliased line (`data.series[i]`) and the exact `[min, max]` cross-rank envelope as an `18%` alpha shaded band with subtle 1px upper/lower extrema edges so 1-step spikes remain razor-visible at 393,216-step zoom-out.
  - **Spike callouts:** Buckets exceeding the run's spike threshold (or containing an extreme rank outlier) display crisp amber `▲` markers along the top plot rail; buckets with `nan_count > 0` display vermilion `|` tick marks along the bottom plot rail (never silently omitted as whitespace).
  - **Drilldown mode (`b` = Ranks, or click any spike `▲`):** Smoothly transitions the viewport to show the top-K outlier ranks (`rank 7`, `rank 42`, etc.) as distinct foreground lines over muted (`20%` alpha) background ranks, automatically snapping the legend readout to the guilty writer (`node-03 / rank 7 / gpu 3`).

### Primitive 4: MoE 48×384 Routing Imbalance Inspector
- **Visual Grammar:** A full-bleed GPU-rendered **48-row (layers) × 384-column (logical experts)** intensity matrix inside Screen 3 (`Tab 3`).
  - **Interactive Step-Window Brush:** A compact timeline scrubber sits directly above the matrix showing `moe/drop_fraction` and placement epoch boundaries (`┆ P0`, `┆ P1`, `┆ P2`). Dragging `[a, b)` queries exact 256-step `u64` prefix blocks (`~1.2 ms`) and remaps across placement permutations into stable logical expert order.
  - **Imbalance Strip:** Immediately alongside the matrix header (no card chrome): `window=[380,000..393,216]`, `obs_steps=13,216`, `max/mean=3.42×`, `dead_experts=4 (<1% mean)`, `hot_expert=L19:E214 (4.81×)`, `drop_frac=0.018`.
  - **Cell Hover & Selection:** Hovering any `(layer, expert)` pixel snaps a 1px crosshair across row `L19` and column `E214` and reads out exact `u64` routed token count, share of layer tokens, and physical-to-logical placement slot.

### Primitive 5: Trust & Integrity Strip ("Can I Trust This Run?")
- **Purpose:** Directly addresses the #1 2026 practitioner complaint (silent training failures, partial-step stalls, dropped crashes, and agent-gamed results) without adding clutter or prose.
- **Location:** Permanently anchored across the **Global Step Timeline Strip** (top of Screen 2 workspace) and the **22px Bottom Telemetry Bar**.
- **Exact Tokens Exposed:**
  - **MVCC Pin:** `snap=1428` (guarantees every panel, heatmap, and table row came from the identical consistent revision; click to refresh/lock).
  - **Watermarks:** `dur=393,216 · vis=393,216` (and `rem=392,960` in cluster mode). Turns amber `stale 42s` if `now - last_visible > 30s` on a `running` run, distinguishing buffered/stalled writers from crashed runs.
  - **Anomaly Counters (clickable jump triggers):** `▲ 3 spikes` (amber) · `⚠ 14 NaNs` (vermilion) · `○ 0 frozen` (muted). Clicking jumps straight to Screen 3's Spike/NaN table pre-filtered to that anomaly class.
  - **Provenance Token (hoverable):** `git:8f3a2c1*` (`*` amber if `git_dirty_blob` present) · `ckpt:11-avg` · `writers:64/64 ok`.
  - **Summary Provenance (Screen 1 Runs Table):** Column headers or subtle monospace suffix mark whether a value is `last` (`latest_sample`), `sum` (`explicit_summary`), or `ckpt` (`checkpoint_score`), preventing silent conflation.

### Primitive 6: Live `rust-gpu` vs. CPU Compute Telemetry HUD
- **Purpose:** Makes `trk`'s rendering and compute performance observable in real time — never a black box, and immediately provable to skeptical systems engineers on both Native Desktop (Vulkan/Metal/DX12) and Web WASM (WebGPU/WebGL2).
- **Always-Visible Compact Strip (22px footer, right-aligned):**
  `[● GPU rust-gpu] srv 0.42ms │ up 18µs · cmp 41µs · drw 220µs │ 0.84ms (120fps) │ WebGPU`
  Pressing `g` (or clicking the top-bar segmented toggle `Compute: [● GPU rust-gpu | ○ CPU]`) switches the active compute pipeline **mid-frame with zero visual glitch** and immediately reveals the real microsecond delta (`cpu_eq 2.41ms · 2.9×`).
- **Expandable Micro-Bench Popover (click timing strip or press `Shift+P`):**
  Shows rolling 120-frame p50/p95 histograms for `upload µs`, `compute µs`, `draw µs`, `total ms`, active point/bucket count, and a 1-click **`[Run 100-Frame A/B Sweep]`** action that executes 100 deterministic frames on `GPU (rust-gpu)` and 100 frames on `CPU (Rust/WASM)` over the exact active viewport and prints a copyable monospace TSV comparison table.

---

## 4. Strict Anti-AI-Slop Checklist (Auditable Gate for `egui` / `egui_wgpu`)

Before any PR or milestone in `trk-ui` is approved, every screen is audited against these **12 binary pass/fail rules**. Middle-path minimalism means **crisp, readable, functional wireframe precision** — never bloated with SaaS chrome, never so barren that core diagnostic actions are hidden.

| # | Category | Rule (PASS) | Violation / Anti-Pattern (FAIL) |
| --- | --- | --- | --- |
| **1** | **Surfaces & Depth** | Flat matte surfaces (`#0E1013` canvas, `#14171C` panels, `#1A1F27` subtle hover/active fill) separated strictly by **1px solid `#262B33` hairlines**. Corner radius `<= 2px` on controls, `0px` on panes and plot frames. | Drop shadows, glassmorphism, frosted blur, multi-layered floating cards, `8px–16px` rounded SaaS containers, or nested bordered boxes inside bordered boxes. |
| **2** | **Color Discipline** | Chrome is strictly monochromatic cool charcoal + slate (`#0E1013`..`#8A93A2`). **High-chroma color is reserved 100% for data semantics** (Okabe-Ito series `0..7`, amber `#F59E0B` spikes/rewinds/stale, vermilion `#EF4444` NaNs/errors, Viridis/Inferno heatmaps, single muted focus hairline `#3B82F6` on active input/tab). | Decorative accent gradients, rainbow status badges, neon purple/cyan "AI glow" highlights, tinted hero headers, or colored KPI stat cards. |
| **3** | **Typography & Numerals** | All metrics, steps, timings, run IDs, shapes, and table numerics use **monospace with `tabular-nums`** (`JetBrains Mono` / `IBM Plex Mono` / egui monospace fallback) and right-aligned columns so digits never jitter during live 1s updates. UI labels use clean compact sans-serif (`11px–13px`). | Proportional fonts for changing numbers (causes horizontal jitter), oversized `24px+` metric callout numbers, or mixed inconsistent decimal precision in the same column. |
| **4** | **Copy & Zero Filler** | Every string is a terse engineering token (`step 390,251`, `64 ranks`, `max/mean 3.42×`, `p95 0.98ms`). Empty states give **one** concise line + exact copyable CLI/hotkey action. | Marketing taglines, welcome hero banners, onboarding wizards, multi-sentence explanations of what a chart shows, or conversational AI-style copy ("Welcome back! Here's an overview of your training performance..."). |
| **5** | **Data-Ink Ratio** | Inside every plot/heatmap viewport, `>= 85%` of pixels belong to the data canvas. Axes use thin 1px hairlines, `<= 5` clean ticks, no heavy grid webs (subtle `4%` alpha ticks or hairlines only), and inline compact headers (`metric_name` left, live hover readout right). | Bulky multi-row chart toolbars above every plot, redundant legends repeating the panel title, thick bright gridlines, or giant padding margins wasting viewport area. |
| **6** | **No Modal / Popover Spam** | Navigation and triage happen in-place via the 3 wireframe tabs, left sidebar tree, inline filter bar, and `Cmd+K` command bar. Only the micro-bench popover (`Shift+P`) and hover tooltips float transiently. | Full-screen modal dialogs for run details, multi-step settings wizards, blocking loading spinners, or floating toast stacks that cover data. |
| **7** | **Never Blank on Motion** | Panning, brushing, wheel-zooming, toggling `g` (GPU↔CPU), or cycling `v` (`Lineage|Exec|All`) keeps the canvas continuously rendered at `60–120 FPS`; finer dyadic or exact byte-range data swaps in atomically behind the coarse curve. | Flashing blank white/dark canvases, skeleton shimmer animations on every zoom step, or blocking the UI thread while decoding Arrow IPC. |
| **8** | **High-Density Honesty** | Every anomaly (`NaN`, `Inf`, `rewind`, `fork`, `stale watermark`, `git dirty`) is rendered explicitly with its dedicated glyph. Never silently interpolate over NaNs or drop spikes during decimation. | Smooth spline interpolation that hides NaN gaps, mean-only downsampling that erases 1-step spikes, or hiding stale-run lag behind a generic green "Running" dot. |
| **9** | **No Fake Layout Editors** | MVP fixes a crisp, deterministic 2-column overview grid + docked layer heatmap pane. Zero drag-and-drop dashboard rearrangement, zero widget resize handles, zero panel-config drawers in v1. | Panel grid customization chrome, "Add Section / Edit Panel / Save Workspace" button clutter, or floating gear icons on every chart. |
| **10** | **Keyboard-First Parity** | Every primary triage transition (`1/2/3`, `/`, `Cmd+K`, `j/k`, `Enter`, `v`, `b`, `g`, `0`, `Esc`, `Shift+P`) works cleanly without touching the mouse, with terse single-character hotkey hints (`[g]`, `[v]`, `[b]`) visible on hover or in the `?` cheatsheet strip. | Mouse-only hidden context menus or unlabelled icon-only buttons without crisp text tokens. |
| **11** | **Deterministic State URL** | Screen, run, step window, view mode, active metric/layer group, band/rank mode, and GPU/CPU compute mode serialize cleanly into URL query params (WASM) and copyable deep links (Native). | Ephemeral UI state that loses zoom window, view mode, or active layer heatmap on refresh or link share. |
| **12** | **Honest Performance HUD** | The 22px footer always prints real measured timings (`srv`, `up`, `cmp`, `drw`, `ms`, `fps`, backend). If WebGPU is unavailable (WebGL2 fallback), the UI explicitly labels `CPU [WASM] · WebGL2` rather than faking a GPU label. | Unmeasured or hardcoded performance badges, or hiding fallback paths from the engineer. |

---

## 5. Open Research Hypotheses to Validate in Step 0 Screen-Shares

To maintain research honesty (`Observed` vs. `Hypothesis`), the following UX bets should be tested explicitly in our first 5 researcher screen-shares:

1. **`[Hypothesis]` Overview Panel Count (6 vs. 8):** Defaulting Screen 2 to 6 overview panels (3×2 grid) + 1 docked Layer Heatmap pane below keeps everything visible above the fold on a 1440p laptop/monitor without vertical scroll. Validate whether `prime-rl` and Marin engineers prefer 4+heatmap (2×2 + taller heatmap) or 6+heatmap.
2. **`[Hypothesis]` Click-Through from Reward Drop to Rollouts (`prime-rl`):** Confirm whether RL researchers want an inline rollout-text drawer inside `trk` Screen 2 or a 1-click deep link / `trk query` command into their custom 200-line domain viewer.
3. **`[Hypothesis]` Default X-Axis (`step` vs. `tokens` vs. `wall_time`):** Pretraining engineers often compare across runs by `tokens_seen` rather than `step` when batch sizes change; confirm how prominent the X-axis switcher (`step | tokens | time`) needs to be in MVP vs. v1 Compare.
4. **`[Hypothesis]` Outlier Rank Count in Drilldown (`b`):** When expanding a 64-rank band, highlighting the top `5` outlier ranks (by max absolute deviation in the visible window) while muting the remaining 59 ranks at `15%` alpha avoids spaghetti. Validate if engineers ever need an explicit rank checklist vs. auto-top-K outliers.
