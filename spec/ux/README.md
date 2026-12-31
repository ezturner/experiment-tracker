# UX & Wireframe Specification (`spec/ux/`)

Use narrow controls, quiet backgrounds and fine dividers to keep the data easy to read. The same layouts apply to desktop and web.

## Design discipline (anti-AI-slop rules)

Every screen in both Native Desktop and Web WASM (`egui` + `egui_wgpu` + `rust-gpu`) must obey:

1. **Wireframe chrome, rich data graphics:** UI panels, tables, selectors, and toolbars use flat backgrounds, 1px hairline dividers, and monospace tabular numerals (`tabular-nums`). Reserve color saturation strictly for **data meaning**: curve series, min/max band fills, spike markers, NaN flags, divergence callouts, and heatmap colormaps.
2. **Zero filler prose or decorative UI:** No hero banners, no marketing taglines, no explanatory paragraphs inside empty space, no rounded glassmorphic stat cards, no gratuitous icons/badges/gradients. Every label is a terse engineering token (`step 390,251`, `64 ranks`, `p95 0.98 ms`, `GPU: rust-gpu`).
3. **Middle-path density — simple, not barren:** Keep core controls immediately reachable without hiding essential triage actions behind nested menus, while refusing to build a drag-and-drop dashboard layout editor in v1.
4. **Never blank on interaction:** Panning, zooming, switching `Lineage`/`Execution`/`AllAttempts`, or toggling `GPU [rust-gpu]` vs `CPU [Rust/WASM]` renders continuously at 60–120 FPS; finer dyadic detail swaps in seamlessly behind the coarse curve.
5. **URL / state parity:** Every screen, active run, step window, view mode, selected metric group, and compute mode serializes into a deterministic route/state string (URL query params on WASM, copyable deep link on Native).

## Color & visual hierarchy tokens

| Token | Role | Rule |
| --- | --- | --- |
| `bg.canvas` / `bg.panel` | Deep neutral charcoal (`#0E1013` / `#14171C`) | Flat surfaces, zero drop shadows |
| `border.hairline` | 1px structural divider (`#262B33`) | Separates panes, table headers, chart frames |
| `text.primary` / `text.muted` | High-contrast off-white (`#E6E9EF`) / cool slate (`#8A93A2`) | Monospace for all numbers, steps, IDs, timings |
| `data.series[0..7]` | Colorblind-safe categorical palette (Okabe-Ito derived) | Primary curves & band medians; 18% alpha fill for min–max envelopes |
| `data.spike` / `data.nan` | High-contrast amber/vermilion (`#F59E0B` / `#EF4444`) | Exact 1-step spikes, NaN tick marks, rewind cut lines |
| `data.heatmap` | Perceptually uniform Viridis / Inferno ramp | Layer-norm heatmaps and 48×384 MoE routing matrices |

## Files in `spec/ux/`

- [Research workflows](mental-models.md) covers five user roles, diagnostic tasks and design review criteria.
- [personas-and-scenarios.md](personas-and-scenarios.md): target personas, public training config/metric coverage (Marin, AI2 OLMo, Prime Intellect `prime-rl`, TorchTitan), and `Observed` vs `Hypothesis` evidence tags.
- [site-map.md](site-map.md): exact `egui` pane proportions, pixel layout wireframes for all 3 MVP screens + transient overlays, deterministic route/URL grammar, and complete keyboard/pointer interaction map.
- [flows.md](flows.md): step-by-step interactive user flows, crosshair/zoom/rank-drilldown state machines, live `rust-gpu` vs CPU compute HUD + 100-frame A/B sweep contract, and 10 non-happy state contracts.
- [wireframe-tokens.md](wireframe-tokens.md): copy-pasteable `egui::Color32` Dark/Light palette, exact pixel density & typography tokens, all-3-screen wireframe layout tables, and the 12-point Phase D visual audit rubric.
- [screen4-compare-and-trust.md](screen4-compare-and-trust.md): Expansion Wave 1 wireframe spec for Screen 4 (`4:Compare` fork-aligned overlay + config-diff-only + `B − A` delta strip + `div@` marker), Run Integrity Ledger popover (`i`), Read-Only SQL Query Drawer (`Shift+S`), and the 6-point Wave 1 visual audit rubric.
- [screen5-traces-and-rollouts.md](screen5-traces-and-rollouts.md): Expansion Wave 2 wireframe & research spec for Screen 5 (`5:Traces` Cross-GPU Rank-Duration Strip + Slowest−Median Diff Flame Graph + Perfetto handoff), Screen 6 (`6:Rollouts` zero-chat-bubble `prime-rl`/RLVR trajectory inspector + Healthy-Step Diff + Parquet handoff), Step-0 validation questions, and the 6-point Wave 2 audit rubric.
- [wave4-research-frontier.md](wave4-research-frontier.md): Researcher QoL gap analysis across Checkpoint Eval Matrix, Live Fleet Triage, and Scaling Laws/`μP`, recommending **Screen 7 (`7:Evals` Checkpoint Eval Matrix)** + Screen 1 `[Active Fleet]` zero-bloat upgrade, with exact wireframe tokens and the 6-point Wave 4 audit rubric.
