# Expansion Wave 2 Wireframe & Research Spec: Screen 5 (`Traces`) & Screen 6 (`Rollouts`)

Grounded in real frontier distributed-training bottlenecks (Marin 535B, TorchTitan, AI2 OLMo-3) and async post-training / RLVR failure modes (`prime-rl`, GRPO). All visual tokens, hairlines, typography, and zero-slop rules inherit strictly from [wireframe-tokens.md](wireframe-tokens.md).

---

## 1. Mental Models & Anti-Clone Boundary (`[Observed]` vs `[Hypothesis]`)

Start with the rank or episode that needs attention. Hand detailed single-rank timeline inspection to Perfetto.

| Screen | The 5-Second Question Existing Tools Fumble | What `trk` Builds (High-Signal Primitive) | Clean Specialist Handoff |
| --- | --- | --- | --- |
| **5: Traces** | *"Which 1 GPU out of 64–704 stalled the step, and was it NCCL `AllToAll`/`AllReduce`, H2D dataloader, thermal throttle, or checkpointing?"* `[Observed]` | **Rank-Duration Strip** (all ranks vs cluster `p50`) + **Slowest − Median Diff Flame Graph** (only straggler deltas glow amber/vermilion). | **1-click `[Open gpu_N in Perfetto →]`** for microsecond single-GPU CUDA stream inspection. |
| **6: Rollouts** | *"Reward just crashed / truncation spiked at step 1,420 — did the policy break formatting, hit a repetition loop, hack the verifier, or break tool calls?"* `[Observed]` | **Keyboard-driven (`j`/`k`) Monospace Trajectory Inspector** linked straight from Screen 2 steps + **`d` Healthy-Step Diff** on the same `prompt_hash`/`env_id`. | **1-click `[Export Parquet]`** (+ `trk query` SQL) into bespoke 200-line custom domain viewers (`marimo` / FastHTML). |

---

## 2. Screen 5 (`5:Traces`) — Cross-GPU Straggler Flame Diff & Perfetto Handoff

**Route & URL State:** `/projects/{project}/runs/{run}/traces/{trace}?target=slowest|gpu:N&ref=median|gpu:M&mode=diff|abs&min_pct=0.5`
- **Entry:** Click any trace lifecycle marker (`┆ trace@390,100`) on Screen 2's Trust Strip / step scrubber, OR Top Bar **`5:Traces`** (`5` hotkey; auto-loads the most recent captured trace).
- **Backend API:** `POST /v1/projects/{project}/runs/{run}/traces/{trace}/query` (`kind: "flame_graph" | "diff_gpu" | "timeline"`, `13.5M` events/step served in `~55–120 ms` via DuckDB/Parquet per `spec/architecture.md`).

```text
┌─────────────────────────────────────────────────────────────────────────────────────────────────┐
│ trk │ [marin-535b-hero ▾] │ [1:Runs][2:Run][3:Routing][4:Compare][5:Traces*][6:Rollouts]│[● GPU]│ 28px
├─────────────────────────────────────────────────────────────────────────────────────────────────┤
│ Trace: [step 390,100 · 64 GPUs · 13.5M spans ▾]  Tgt:[gpu_07 842ms ▾] Ref:[median 618ms ▾]      │ 26px
│ Δ +224ms (+36.2%) │ nccl::AllToAll +168ms · H2D_wait +41ms │ [Diff*|Abs] [Open gpu_07 Perfetto→]│ 22px
├─────────────────────────────────────────────────────────────────────────────────────────────────┤
│ RANK DURATION STRIP (64 GPUs · click=Target, Shift+click=Ref)  p50=618ms  p99=842ms  max=gpu_07 │ 18px
│   [█Compute  █NCCL Comm  █Dataloader/H2D  █Ckpt/Idle]                 ┆p50       ┆p99           │ 16px
│   g00 ████████████████████▓▓▓▓▓░░                                     ┆          ┆              │
│   g07 ████████████████████▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓░░░░░  ▲ 842ms (+36.2%) ┆          ┆◄── outlier   │ 24%
│   g15 █████████████████████▓▓▓▓░░                                     ┆          ┆              │ H
│   ... (all 64–704 GPUs rendered in GPU canvas; outliers >p50+15% cap in spike_amber/vermilion)  │
├────────────────────────────────────────────────────────────────────┬────────────────────────────┤
│ DIFF FLAME GRAPH: gpu_07 − median  (hover: nccl_AllToAll +168.3ms) │ TOP STRAGGLER SPANS        │ 18px
│ ┌────────────────────────────────────────────────────────────────┐ ├──────────────┬──────┬──────┤
│ │ [step_390100: +224ms]                                          │ │ SPAN         │ Δ ms │ CAT  │ 20px
│ │ ┌─────────────────────┬───────────────────────────────┬──────┐ │ ├──────────────┼──────┼──────┤
│ │ │ forward (+12ms)     │ moe_dispatch (+174ms) [AMBER] │ bwd  │ │ │ nccl_AllToAl │+168.3│ COMM │ 22px
│ │ │ ┌─────────┬───────┐ │ ┌───────────────────────────┐ │      │ │ │ H2D_prefetch │ +41.2│ IO   │ 22px
│ │ │ │ attn    │ H2D   │ │ │ ncclKernel_AllToAll       │ │      │ │ │ cutlass_gemm │ +11.4│ COMP │ 22px
│ │ │ │ (+2ms)  │ +41ms │ │ │ +168.3ms (+210%) [RED]    │ │      │ │ │ ckpt_barrier │  +3.1│ CKPT │ 22px
│ │ │ └─────────┴───────┘ │ └───────────────────────────┘ │      │ │ │ ...          │      │      │ 76%
│ │ └─────────────────────┴───────────────────────────────┴──────┘ │ │ (click row highlights span │ H
│ └────────────────────────────────────────────────────────────────┘ │ │  across flame graph)       │
├────────────────────────────────────────────────────────────────────┴────────────────────────────┤
│ trace=step_390100 │ gpus=64 │ spans=13.5M │ srv 58.2ms │ up <5µs cmp 18µs drw 95µs │ 120fps [?] │ 22px
└─────────────────────────────────────────────────────────────────────────────────────────────────┘
```

### Exact Proportions & Interaction Rules (Screen 5)
1. **Trace Context & Bottleneck Summary Strip (`48 px` total = `26 px` selectors + `22 px` diagnosis & Perfetto handoff):**
   - Auto-selects `Target = slowest rank` (`gpu_07`) and `Ref = cluster median` on open so the straggler answer appears at `0` clicks.
   - Auto-summarizes top 2 positive delta categories (`nccl::AllToAll +168ms · H2D_wait +41ms` in `spike_amber`) and thermal/clock anomaly if host hardware telemetry shows throttling (`therm 83°C`).
   - **`[Open gpu_07 in Perfetto →]`:** Launches self-hosted Perfetto (or downloads/streams single-GPU `.pftrace` slice via `/v1/.../traces/{trace}/export?gpu=7`) without blocking `trk`.
2. **Top `24%` (`130..180 px` clamp) — Rank-Duration Strip (`egui_wgpu::Callback`):**
   - For `<= 64` ranks: horizontal stacked bars sorted by rank ID (or toggle `[Sort: Rank | Slowest ↓]`). For `> 64` ranks (e.g., 256–704 GPUs): vertical compact column strip (`1–3 px` per rank grouped by node hairlines) with horizontal `p50` / `p99` reference lines so all 704 GPUs fit at once with zero scrolling!
   - Phase palette (muted, zero neon): `Compute` (`series[0] @ 65%`), `NCCL Comm` (`series[1] @ 80%`), `Dataloader / H2D` (`series[3] @ 80%`), `Checkpoint / Idle` (`ink_muted @ 50%`). Ranks exceeding `p50 × 1.15` display a crisp `2 px` `spike_amber` / `nan_vermilion` outlier cap.
   - **Click mechanics:** Left-click any GPU selects it as `Target`; `Shift+Click` selects it as `Ref`; hover shows `gpu_07 (node-01) │ elapsed 842ms (+36.2% vs p50) │ comm 412ms │ comp 360ms │ io 70ms`, with the accumulated work in front of its parts when calls overlapped.
   - **What a bar measures:** its length is the rank's elapsed time, from the start of its first call to the end of its last, and ranks are ordered and flagged by it. The colors split it the way the work was split. A profile from before elapsed time was kept shows work instead, and the strip says `work`.
3. **Bottom `76%` — Split `72%` Diff Flame Graph / `28%` Top Straggler Spans Table:**
   - **Diff Flame Graph (`egui_wgpu::Callback`):**
     - Bar width = `target_dur_ns` (shows real wall-time share); bar fill color encodes signed delta `Δ = target_self_ns − ref_self_ns`:
       - `|Δ| < 2%` → flat neutral `bg_hover` (`1px` `hairline` border) so healthy unchanged spans recede completely.
       - `+2% .. +20%` → `spike_amber` (`35%..75%` alpha).
       - `> +20%` → `nan_vermilion` (`65%..90%` alpha) — straggler kernels jump out visually in `< 1 s`.
       - `< -5%` → muted `healthy_green` (`35%` alpha).
     - Click any span zooms horizontally into that call subtree; double-click or `0` resets to full step; `/` filters spans by substring (dimming non-matches to `15%` alpha).
   - **Top Straggler Spans Table (`28%` width, `260..360 px` clamp, collapsible via `]`):**
     - `22 px` virtualized rows sorted by `Δ ms DESC`: `SPAN` (`Remainder`), `Δ ms` (`64 px` R, `spike_amber`/`nan_vermilion`), `CAT` (`46 px`: `COMM | COMP | IO | CKPT`). Clicking a row pins & highlights that call path in the Diff Flame Graph.

---

## 3. Screen 6 (`6:Rollouts`) — `prime-rl` / RLVR Rollout Trajectory Inspector

**Route & URL State:** `/projects/{project}/runs/{run}/rollouts?step=S&status=all|pass|fail|trunc&sort=reward_asc|kl_desc|len_desc&ep=E&diff=0|1`
- **Entry:** Click any reward-drop, KL-spike, or truncation-spike step on Screen 2 (auto-pins `step=S` and `status=fail`), OR Top Bar **`6:Rollouts`** (`6` hotkey).
- **Backend API:** `POST /v1/projects/{project}/runs/{run}/tables/{table}/query` (`TableStore` columnar rollout segments per `spec/data-model.md`).

```text
┌─────────────────────────────────────────────────────────────────────────────────────────────────┐
│ trk │ [prime-rl-grpo-7b ▾]│ [1:Runs][2:Run][3:Routing][4:Compare][5:Traces][6:Rollouts*]│[● GPU]│ 28px
├─────────────────────────────────────────────────────────────────────────────────────────────────┤
│ Step: [◀][1,420 ▾][▶] │ [0:All 512][1:Pass 184][2:Fail 241*][3:Trunc 87] │ Sort:[reward ↑ ▾]    │ 26px
│ [/ filter env/verifier/text...]   pass=35.9% · trunc=17.0% · kl=0.142 · len=3,812 │ [Export Pq] │ 22px
├──────────────────────────────────────────┬──────────────────────────────────────────────────────┤
│ ST EP     ENV      REW    KL    LEN VERI │ ep=#1042 │ step 1,420 │ rew=0.00 │ kl=0.318▲ │ 4096✂ │ 22px
├──────────────────────────────────────────┤ verifier=boxed_parse_fail │ [d:Diff vs step 900(✓)]  │ 20px
│ ✂  #1042  math500  0.00  0.318 4096 box_ ├──────────────────────────────────────────────────────┤
│ ×  #1048  math500  0.00  0.284 2104 wrng │ TOKEN KL / ENTROPY [0 ══════▲▲▲▲▲▲══════════ 4,096]  │ 28px
│ ×  #1051  code_v2  0.00  0.191 1820 tool ├──────────────────────────────────────────────────────┤
│ ✂  #1055  math500  0.00  0.412 4096 rep_ │ ─── PROMPT (148 tok · env=math-500 · hash=7a2e) ──── │
│ ✓  #1060  math500  1.00  0.041  812 ok   │ 001  Find all real values of x satisfying ...        │
│ ... (42% width, 22px virtualized rows,   │ ─── COMPLETION (3,948 tok · TRUNCATED @ 4,096) ───── │
│  j/k navigation — zero chat bubbles!)    │ 001  <think>                                         │
│                                          │ 002  Let us substitute u = x^2 - 1 ...               │
│                                          │ ...                                                  │
│                                          │ 142│ Therefore wait let me recheck wait let me recheck │
│                                          │    │ [▲ repeat ×14 @ tok 3,412 · kl=0.49]            │
│                                          │ ─── VERIFIER OUTPUT (exit=1 · 12ms) ──────────────── │
│                                          │ 001  ParseError: missing closing \boxed{...}         │
├──────────────────────────────────────────┴──────────────────────────────────────────────────────┤
│ table=rollouts │ step=1,420 │ 241/512 shown │ srv 2.4ms │ [Export Parquet] [Copy JSON]    │ [?] │ 22px
└─────────────────────────────────────────────────────────────────────────────────────────────────┘
```

### Exact Proportions & Interaction Rules (Screen 6)
1. **Strict Anti-Chat-Bubble Rule:** Zero rounded speech bubbles, zero user/assistant avatars, zero padded cards. Pure flat `bg_canvas` monospace text (`font.mono` `11.5 px`) with a `38 px` line-number gutter so researchers can scan 50 failures in 2 minutes using keyboard muscle memory.
2. **Filter & Step Summary Header (`48 px` = `26 px` controls + `22 px` filter/aggregates):**
   - Step stepper `[◀][1,420 ▾][▶]` (`[` / `]` shifts to adjacent logged rollout steps).
   - Segmented Status Filter (`0`/`1`/`2`/`3` when filter unfocused, or clickable): `All`, `Pass (✓)`, `Fail (×)`, `Truncated (✂)`.
   - **`[Export Parquet]`:** Downloads/writes exact filtered `(step, status, filter)` Arrow/Parquet slice so teams can immediately feed it into bespoke 200-line custom viewers (`marimo`, FastHTML, DuckDB) without vendor lock-in.
3. **Left `42%` (`380..540 px` clamp) — Virtualized Episode Table (`egui_extras::TableBuilder`, `22 px` rows):**
   - `ST` (`24 px`: `✓` `healthy_green`, `×` `nan_vermilion`, `✂` `spike_amber` truncated at max_len)
   - `EP` (`56 px` R, `#1042`)
   - `ENV` (`82 px` L, `math-500`)
   - `REW` (`54 px` R, `0.00` / `1.00`)
   - `KL` (`54 px` R, `spike_amber` if `> 0.20`)
   - `LEN` (`54 px` R, `spike_amber` if `>= max_len`)
   - `VERIFIER` (`Remainder`, terse reason token: `ok`, `wrong_ans`, `boxed_parse`, `tool_parse`, `repeat_loop`, `timeout`)
   - `j`/`k` (or `↑`/`↓`) moves selection instantaneously (`< 2 ms` text swap); `x` marks/flags an episode for export/SQL tagging.
4. **Right `58%` — Monospace Trajectory & Healthy-Step Diff Pane:**
   - **Episode Header (`42 px` = `22 px` metrics + `20 px` verifier & diff bar):** `ep=#1042 │ step 1,420 │ rew=0.00 │ kl=0.318▲ │ len=4,096 ✂` + **`[d: Diff vs step 900 (✓)]`** (automatically locates the nearest earlier passing rollout matching `prompt_hash` or `env_id`).
   - **Token KL / Entropy Sparkstrip (`28 px`, optional if per-token logprobs logged):** Compact 1D GPU sparkline (`0 .. len`) showing KL spikes (`spike_amber`); clicking any spike scrolls the completion pane straight to that token offset. *(Collapses to `0 px` cleanly when per-token arrays are absent.)*
   - **Monospace Content Pane:**
     - `1px` hairline section dividers (`─── PROMPT ───`, `─── COMPLETION / TURN N ───`, `─── VERIFIER OUTPUT ───`).
     - Structural tags (`<think>`, `</think>`, `<tool_call>`, `\boxed{}`) colored in `annotation_cyan`; truncated/failing lines marked with a `2 px` `nan_vermilion` left gutter bar; detected n-gram repetition loops annotated inline (`[▲ repeat ×14 @ tok 3,412]`).
     - **Healthy-Step Diff Mode (`d` hotkey):** Unified monospace diff (`-` muted `healthy_green` from healthy `step 900 (✓)` vs `+` `nan_vermilion`/`spike_amber` from broken `step 1,420 (×)`) so formatting regressions, broken tool-call schemas, and reward-hacking shortcuts jump out immediately.

---

## 4. Keyboard Extensions (Screens 5 & 6)

| Key | Context | Action |
| --- | --- | --- |
| `5` / `6` | Global (input unfocused) | Switch to **5: Traces** / **6: Rollouts** |
| `f` | Screen 5 | Toggle Diff Flame Graph `Diff (T − R)` ↔ `Abs` |
| `p` | Screen 5 | Open active `Target` GPU slice in Perfetto |
| `]` | Screen 5 | Collapse/expand right Top Straggler Spans table |
| `j` / `k` | Screen 6 | Next / previous rollout episode |
| `d` | Screen 6 | Toggle **Healthy-Step Diff** against nearest earlier passing rollout on same prompt/env |
| `[` / `]` | Screen 6 | Jump to previous / next rollout step |
| `e` | Screen 6 | Export filtered rollout slice to Parquet |

---

## 5. Step-0 Researcher Validation Questions (Before Locking Wave 2 Scope)

Run these 5 falsifiable questions in 30-minute screen-shares with Marin, TorchTitan, and `prime-rl` engineers (`[Hypothesis]` gates):

1. **Trace Capture Cadence & Diff Baseline (`[Hypothesis]`):** *"When a 256-GPU step slows down by 20%, do you compare `slowest vs median` within the same step, or `this step vs an earlier fast step` on the same GPU?"* → Validates whether Screen 5 needs a cross-step `Ref` selector in addition to cross-rank `Ref`.
2. **Perfetto Handoff Friction (`[Hypothesis]`):** *"If `trk` isolates `gpu_07` as the straggler in 5 seconds, do you want `[Open in Perfetto]` to launch a hosted Perfetto tab pointing to our `/export?gpu=7` URL, or copy a local CLI command?"*
3. **Inline Rollouts vs. Custom 200-Line Domain Viewers (`[Hypothesis]`):** *"When `prime-rl` reward drops, is a monospace prompt/completion/verifier diff inside `trk` enough for 80% of triage, or is 1-click `[Export Parquet]` + `trk query` into your own `marimo`/domain viewer higher value for multi-turn coding/tool-use environments?"*
4. **Per-Token KL Availability (`[Hypothesis]`):** *"Do your rollout logs store per-token KL/entropy arrays, or only episode-level scalar `kl`/`reward`/`len`?"* → Determines whether the `28 px` Token KL Sparkstrip is P0 or opt-in when column present.
5. **Verifier Failure Taxonomy (`[Hypothesis]`):** *"What top 5 verifier failure tokens do you filter by most (`timeout`, `format_err`, `tool_parse`, `repeat_loop`, `wrong_ans`) — and are they already structured columns in your rollout Parquet?"*

---

## 6. Expansion Wave 2 — 6-Point Visual Audit Rubric (Phase D Gate)

| # | Audit Check | PASS Criteria | Automatic FAIL |
| --- | --- | --- | --- |
| **1** | **Straggler Isolation in `< 5 s` (Screen 5)** | Rank-Duration Strip shows cluster `p50`/`p99` lines and flags the outlier GPU (`gpu_07`) immediately; handles both 64-GPU bars and 256–704 GPU packed columns with zero overlap. | Unreadable cramped labels at 256+ GPUs, missing `p50` line, or equal-weight rainbow colors hiding the straggler. |
| **2** | **Diff Flame Graph Color Discipline** | Unchanged spans (`|Δ| < 2%`) stay neutral flat slate; only slower straggler deltas (`+2%..+200%`) glow `spike_amber` → `nan_vermilion`; hover header never clips. | Rainbow random-colored flame graph where healthy spans compete visually with the actual straggler bottleneck. |
| **3** | **Clean Perfetto Handoff** | Single-GPU `[Open gpu_N in Perfetto →]` button is crisp, always reachable, and exports/opens cleanly without attempting to duplicate Perfetto's timeline UI inside `trk`. | Rebuilding broken half-Perfetto timeline tracks inside `egui` or burying the export action. |
| **4** | **Zero Chat-Bubble Slop (Screen 6)** | Monospace line-numbered prompt/completion/verifier inspector on flat `bg_canvas` with `1px` section dividers and `22 px` virtualized left episode table (`j`/`k` smooth at 60+ FPS). | Rounded chat bubbles, user/bot avatars, markdown card bloat, or tall (`>32 px`) episode list rows. |
| **5** | **Healthy-Step Diff & Verifier Signal** | `d` toggle clearly diffs broken step vs earlier passing step on the same prompt/env; `✓`/`×`/`✂` status glyphs, `kl` amber flags, `len` truncation flags, and `[Export Parquet]` are crisp and honest. | Missing diff context, truncated verifier tokens without hover/width, or missing Parquet handoff. |
| **6** | **1440×900 Fit & Zero Top-Bar Wrap** | `28 px` top bar cleanly fits `1:Runs..6:Rollouts` + `[SQL]` + compute toggle at `1440×900` in both Dark & Light modes with zero wrap and zero MVP regression. | Top bar wrapping to 2 rows, clipped tabs, or Light-mode contrast failures (`#0E7490`/`#B45309`). |
