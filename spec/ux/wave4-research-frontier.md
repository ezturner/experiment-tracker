# Researcher QoL Gap Analysis & Wave 4 UX Proposal (`Evals`, `Fleet`, `Scaling Laws`)

With MVP + Waves 1–3 covering all 6 diagnostic screens (`1:Runs`, `2:Run`, `3:Routing`, `4:Compare`, `5:Traces`, `6:Rollouts`), `SQL`, `Run Integrity Ledger`, `Auto|GPU|CPU` compute routing, and `trk mcp`, the next risk is **feature bloat** (becoming a cluttered SaaS portal). This analysis evaluates 3 frontier researcher QoL gaps strictly on observed pain, frequency, and architectural fit — recommending **one** clear Wave 4 flagship primitive (`7:Evals` Checkpoint Eval Matrix) plus a zero-bloat Screen 1 Fleet upgrade.

---

## 1. Brutally Grounded Evaluation of 3 Frontier QoL Gaps

| Candidate | Observed Evidence (`[Observed]` vs `[Hypothesis]`) | Frequency & Breadth | Design constraint | Verdict |
| --- | --- | --- | --- | --- |
| **1. Checkpoint Eval Matrix (`7:Evals`)** | **`[Observed]`** Marin logs 40+ `eval_dropless/{paloma/*, uncheatable_eval/*}` domains + averages **11 checkpoints** (`11-avg`); OLMo-2/3 evaluates checkpoints across `mmlu, gsm8k, arc, hellaswag, bbh, humaneval`; `prime-rl` tracks `eval/<env>/*` across math/code/tool envs. Agents cherry-pick 1 eval while regressing 5 others (`[Observed]` in 2026 autoresearch reports). | **Daily / Weekly** across **ALL 5 personas** (P1, P2, P3, P4, P5). | Separate charts make it hard to compare domains and track the exact checkpoint or evaluation configuration. | **#1 WAVE 4 FLAGSHIP** *(Highest daily ROI, zero overlap with Screens 1–6, already backed by `checkpoint_score` in `spec/data-model.md`)* |
| **2. Live Cluster Fleet Triage ("Morning Coffee View")** | **`[Observed]`** Teams running 10–50 concurrent jobs (Marin sweeps, AI2 ablations, `prime-rl` multi-env runs) need a 10-second check for stalls, MFU drops, spikes, and stragglers before burning $50k of GPU-hours. | **Daily** for P1, P2, P3. | Run status, utilization and alerts belong together in the existing table. | **FOLD INTO SCREEN 1** *(1-click `[Active Fleet]` filter preset + `MFU%` & `HB AGE` columns + `20 px` inline Fleet Health Strip — 95% value, 0 new tabs)* |
| **3. Scaling-Law / `μP` Coordinate Check & Iso-Loss Explorer** | **`[Observed]`** Frontier teams run `μP` width-transfer checks and fit Chinchilla IsoFLOP curves before launching a 535B hero run. **`[Hypothesis]`** Researchers prefer exploratory curve fitting in 50-line Python/`marimo` notebooks over rigid GUI fitters. | **Quarterly** (pre-launch recipe phase only) for P1. | Researchers need flexible fitting and plotting choices when testing scaling laws. | **DEFER / KEEP COMPOSABLE (Wave 5)** *(Ship as `trk query` Parquet/SQL preset + optional `Log-Log` / `IsoFLOP` toggle inside Screen 4 `Compare` + `μP` check in Integrity Ledger)* |

---

## 2. Recommended Wave 4 Flagship: Screen 7 (`7:Evals`) — Checkpoint Eval Matrix

**Core Mental Model:** Answers the single highest-stakes release/iteration question in ML in **3 seconds**:
> *"Across 40–60 downstream benchmarks and held-out domains, does `fork-lr2e4@396k` or `hero-11-avg` genuinely beat `v2-parent@390k` — or did it silently regress 4 domains / drift the eval harness?"*

**Route & URL State:** `/projects/{project}/evals?runs=r1@ckpt,r2@11avg,r3@ckpt&base=0&group=all|core|math|paloma|heldout&mode=delta|zscore|raw&sort=delta_asc`
- **Top Bar Budget (`28 px`, single row):** Adds `7:Evals` (`7` hotkey) cleanly within `1440 px` (`~160 px` free space remaining alongside `Auto|GPU|CPU`). Below `1200 px`, tab labels compact gracefully to `1:Runs 2:Run 3:MoE 4:Cmp 5:Trc 6:RL 7:Eval` so the top bar **never wraps**.

```text
┌─────────────────────────────────────────────────────────────────────────────────────────────────┐
│ trk │ [east ▾] │ [1:Runs][2:Run][3:Routing][4:Compare][5:Traces][6:Rollouts][7:Evals*]│[Auto▾] │ 28px
├─────────────────────────────────────────────────────────────────────────────────────────────────┤
│ Columns: [■ A: v2-parent@390k (base)] [■ B: hero-11-avg] [■ C: fork-lr2e4@396k] [+Ckpt]        │ 26px
│ Filter: [All(46)*][Core(8)][Math/Code(8)][Paloma(22)][🔒Held-Out(8)] │ [Δ vs Base*|z-σ|Raw]    │ 22px
├────────────────────────────┬─────────┬───────────────────┬───────────────────┬──────────────────┤
│ BENCHMARK (goal)           │ HASH    │ A: v2-parent@390k │ B: hero-11-avg    │ C: fork-lr2e4    │ 24px hdr
│   [SUMMARY SCORECARD]      │ 46/46 ✓ │ BASELINE (ckpt)   │ 28W·14T·4L +0.29σ │ 39W·5T·2L +0.61σ │ 22px pin
├────────────────────────────┼─────────┼───────────────────┼───────────────────┼──────────────────┤
│ ▾ CORE & REASONING (8)     │         │                   │                   │                  │ 20px grp
│   mmlu_5shot           (↑) │ ✓ 9a1f  │  74.20            │  74.85   +0.65    │  75.42   +1.22   │ 22px row
│   arc_challenge        (↑) │ ✓ 4c20  │  86.10            │  86.40   +0.30    │  86.90   +0.80   │ 22px row
│   bbh_cot              (↑) │ ✓ 7e02  │  68.40            │  69.10   +0.70    │  70.05   +1.65   │ 22px row
│ ▾ MATH & CODE (8)          │         │                   │                   │                  │ 20px grp
│ * math_500             (↑) │ ✓ 2b88  │  62.40            │  63.80   +1.40    │  65.20   +2.80   │ 22px row
│   humaneval_plus       (↑) │ ⚠ drift │  71.30            │  71.60   +0.30    │  68.90   -2.40   │ 22px row
│ ▾ PALOMA DROPLESS BPB (22) │         │                   │                   │                  │ 20px grp
│   paloma/c4_en         (↓) │ ✓ 11d4  │  0.6155           │  0.6142  -0.0013  │  0.6138  -0.0017 │ 22px row
│   paloma/code_python   (↓) │ ✓ 88a0  │  0.4120           │  0.4108  -0.0012  │  0.4149  +0.0029 │ 22px row
│ ▾ 🔒 HELD-OUT / UNCHEATABLE│         │                   │                   │                  │ 20px grp
│   uncheatable/2026_q4  (↓) │ 🔒 a4c9 │  0.7012           │  0.6991  -0.0021  │  0.6974  -0.0038 │ 22px row
├────────────────────────────┴─────────┴───────────────────┴───────────────────┴──────────────────┤
│ BENCHMARK PROGRESSION: math_500 (↑)  [Align: Step | Fork Δ=0*]     [Inspect Failed Rollouts →]  │ 20px
│ ┌─────────────────────────────────────────────────────────────────────────────────────────────┐ │
│ │ [Synced GPU overlay across A/B/C checkpoints + 11-avg diamond markers + B−A delta readout]  │ │ 28%
│ └─────────────────────────────────────────────────────────────────────────────────────────────┘ │
├─────────────────────────────────────────────────────────────────────────────────────────────────┤
│ evals=46 │ base=v2-parent@390k │ best=fork-lr2e4 (+0.61σ, 1 hash drift ⚠) │ [Copy TSV] [Copy MCP]│ 22px
└─────────────────────────────────────────────────────────────────────────────────────────────────┘
```

### Exact Wireframe Tokens & Layout Rules (`7:Evals`)
All colors inherit strictly from [wireframe-tokens.md](wireframe-tokens.md) (`WireframeTheme::DARK` & `WireframeTheme::LIGHT`):
1. **Top Control Strip (`48 px` = `26 px` Checkpoint Column Selector + `22 px` Domain Filter & Mode Strip):**
   - Each column token shows its `6×6 px` Okabe-Ito swatch (`series[0..5]`), run + checkpoint/average tag (`hero-11-avg`, `fork-lr2e4@396k`), provenance cue (`ckpt` vs `11-avg` vs `dirty*`), and click-to-set-Baseline (`A`).
   - Mode segmented toggle (`m` hotkey): **`Δ vs Base`** (raw score + signed delta), **`z-σ`** (standardized delta in σ units), or **`Raw`** (scores only).
   - Sort (`s` hotkey or click column header): **`Worst Regressions First`** (surfaces broken domains at the very top immediately!), `Best Gains First`, or `Grouped`.
2. **Primary Matrix (`72%` of workspace height below controls; `egui_extras::TableBuilder`, `24 px` header, `22 px` sticky Scorecard row, `22 px` benchmark rows):**
   - **Which sample is the score:** the one with the highest step at or before the checkpoint, and the lowest writer's where several logged that step (the `latest_sample` rule). If it is NaN or infinite, the benchmark is missing for that column; an older score never stands in. Screen 7 and `eval_matrix` share this lookup (`evals::endpoint_query`, `evals::endpoints`); bands only draw curves and estimate the noise floor.
   - **Which way is better:** the goal the metric was registered with (`MetricInfo.goal`). Its name is only asked when there is none.
   - **Which harness stands behind a score:** the digest of the run that logged it, so a fork's score from before the fork goes by its parent's, if the parent is compared. Every column is held against the baseline alone. Held-out status is `failed` on a loss or a digest known to differ, `missing` without a score on either side, `unverified` if either digest is unknown, and `ok` only if none of these apply. The order of the columns changes none of it.
   - **Sticky Summary Scorecard Row (`bg_panel`, `1px` bottom `hairline_strong`):** Displays `WIN · TIE · LOSS` count (threshold `|Δ| > noise_floor`), mean goal-aligned `z-Δ`, and held-out pass status — giving the 3-second ship/no-ship verdict at zero scroll.
   - **Exact Columns:**
     - `BENCHMARK (goal)` (`240 px` fixed, left): `font.mono` `11.5 px` + muted `(↑)` maximize / `(↓)` minimize direction indicator; `🔒` (`annotation_cyan`) prefix on locked held-out suites.
     - `HASH` (`76 px` fixed, left): 4-char eval-harness lock digest (`✓ 9a1f` in `ink_muted`, or **`⚠ drift`** in `nan_vermilion` if any compared column ran with a modified eval set/prompt — directly stopping autonomous-agent eval gaming!).
     - `Column A (Baseline)` (`140 px`, right): `font.mono` exact score (`74.20`).
     - `Columns B..F` (`164 px` each, right): Two fixed-width tabular slots inside one cell (`75.42` in `ink_primary` + `+1.22` in `healthy_green` or `-2.40` in `nan_vermilion`) over a **subtle goal-aware heatmap cell tint** (`healthy_green` or `nan_vermilion` scaled `0% .. 22%` alpha by `|z-Δ|`, capped at `22%` so dark/light text contrast stays `>= 7:1`!).
3. **Docked Benchmark Progression Drawer (`28%` of workspace height, collapsible via `h`):**
   - Clicking any row (e.g., `math_500` or `paloma/code_python`) plots that benchmark's exact step-by-step curve across the compared runs using `compare_delta_cs`, marking checkpoint-average points (`11-avg`) with crisp cyan `◆` diamonds.
   - Right-aligned cross-screen handoff: **`[Inspect Failed Rollouts →]`** (jumps straight to Screen 6 filtered to `env=math_500` & `status=fail` when rollout tables exist) or **`[Open in Compare →]`** (Screen 4).
4. **MCP Anti-Cherry-Picking Integration (`trk mcp`):**
   - Add `eval_matrix(project, runs, baseline, snapshot)` returning compact `< 1.5 KB` JSON: `{ snapshot, baseline, summary: { wins, ties, losses, mean_z_delta, heldout_ok, hash_drifts }, top_regressions: [...], top_gains: [...] }`. Prevents autonomous coding agents from shipping a change that improves 1 benchmark while quietly breaking 3 held-out domains.

---

## 3. Zero-Bloat Screen 1 Upgrade: `[Active Fleet]` Morning-Coffee Preset

Instead of creating a redundant "Fleet Dashboard" screen, add 3 surgical elements directly to **Screen 1 (`1:Runs`)**:
1. **Filter Preset Chip (`26 px` filter bar):** 1-click **`[Active Fleet]`** toggle (`state:run,stale`, sorted by anomaly severity → staleness → MFU drop).
2. **Inline `20 px` Fleet Triage Strip (visible only when `[Active Fleet]` active):**
   `FLEET: 14 active · ● 12 healthy · ◐ 2 stale (>30s) · ▲ 1 spike · ⚠ 1 NaN · avg MFU 46.8% (-1.4 pp vs peak)`
3. **Two Compact Tabular Columns (opt-in or auto-shown in Fleet mode):** `MFU` (`64 px` R, `48.2%`, amber if dropped `>10%` vs run peak) and `HB AGE` (`64 px` R, `1.2s` green / `42s` amber).

---

## 4. Why Scaling Laws / `μP` Stays Composable (Wave 5 Path)

- **Don't build a separate rigid Scaling-Law GUI screen in Wave 4.** Instead:
  1. Ship a 1-click SQL preset in `Shift+S` (`[4: Scaling / IsoFLOP Export]`) returning `(run_id, params_n, tokens_d, flops, final_loss, eval_bpb, lr, d_model)` + `[Export Parquet]` so researchers fit custom Chinchilla / `μP` models in Python/`marimo` with exact unsampled floats.
  2. Add a **`[Log-Log]`** X/Y axis toggle on Screen 4 (`Compare`) in Wave 5 so multi-scale loss curves can be inspected on a power-law slope directly inside the existing GPU viewport.
  3. Add an optional `μP width-invariance` automated check row inside Screen 2's Run Integrity Ledger (`i`).

---

## 5. Wave 4 — 6-Point Visual Audit Rubric (Phase D Gate)

| # | Audit Check | PASS Criteria | Automatic FAIL |
| --- | --- | --- | --- |
| **1** | **3-Second Ship/No-Ship Verdict (`7:Evals`)** | Sticky Scorecard row (`WIN·TIE·LOSS`, `mean z-Δ`) sits immediately under headers; goal-aware heatmap cell tints (`<= 22%` alpha) make regressions pop in `< 1 s` without hurting text legibility. | Oversaturated cell backgrounds ruining contrast, missing `↑`/`↓` goal indicators, or scrolling required to see aggregate verdict. |
| **2** | **Eval Provenance & Anti-Gaming Honesty** | `HASH` column flags `⚠ drift` in vermilion on harness mismatches; held-out suites show `🔒`; columns clearly distinguish `ckpt`, `11-avg`, and `dirty*`. | Hiding checkpoint-average vs single-checkpoint provenance or silently comparing mismatched eval sets. |
| **3** | **Tabular Alignment & Zero Overflow** | All score + signed-delta columns align cleanly in `tabular-nums` (`22 px` rows, right-aligned) across `>= 4` checkpoint columns at `1440×900`. | Wrapping cell values, jagged decimals, or clipped column headers. |
| **4** | **Docked Progression & Cross-Screen Handoff** | Clicking any benchmark row renders its synced progression curve in the bottom `28%` drawer with `11-avg` `◆` markers and working `[Inspect Failed Rollouts →]` / `[Open in Compare →]` links. | Dead rows, static mock charts, or missing drilldown to Screen 6/4. |
| **5** | **Screen 1 `[Active Fleet]` Zero-Bloat Upgrade** | `[Active Fleet]` filters live/stale jobs cleanly, reveals the `20 px` inline Fleet Strip + `MFU`/`HB AGE` columns with zero KPI cards or new tabs. | Introducing rounded SaaS stat cards or breaking Screen 1's `22 px` density. |
| **6** | **Single-Row `28 px` Top Bar & Dark/Light Parity** | `1:Runs..7:Evals` + `[SQL]` + storage + theme + `[Auto\|GPU\|CPU]` fit on **one `28 px` row** at `1440×900` in both Dark & Light modes with zero wrap and zero regression on Screens 1–6. | Top bar wrapping to 2 rows or Light-mode cell tint washout. |
