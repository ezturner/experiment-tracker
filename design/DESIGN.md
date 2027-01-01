---
version: alpha
colors:
  accent-active: '#3B82F6'
  annotation-cyan: '#22D3EE'
  bg-canvas: '#0E1013'
  bg-hover: '#1A1F27'
  bg-input: '#0B0D10'
  bg-panel: '#14171C'
  bg-selected: '#1E2633'
  hairline: '#262B33'
  hairline-strong: '#3B4351'
  healthy-green: '#22C55E'
  ink-muted: '#6B7484'
  ink-primary: '#E6E9EF'
  ink-secondary: '#A3ACBA'
  nan-vermilion: '#EF4444'
  spike-amber: '#F59E0B'
---

# Design system

Tracked in [`design/trk-ui.fig`](trk-ui.fig) (OpenPencil / Figma-compatible document with **Dark** default mode and **Light** alternate mode, linted with `0 errors, 0 warnings`).

## Theme Modes

The YAML frontmatter above exports the default **Dark** mode tokens (`Palette::DARK`). The **Light** mode (`Palette::LIGHT`, toggled via **Settings → Appearance → Theme** or `Shift+T`) maps the same semantic tokens verbatim to `crates/trk-viz-scene/src/theme.rs`:

| Token | Dark (Default) | Light |
| --- | --- | --- |
| `bg-canvas` | `#0E1013` | `#FAFBFC` |
| `bg-panel` | `#14171C` | `#F2F4F7` |
| `bg-hover` | `#1A1F27` | `#E8ECF1` |
| `bg-input` | `#0B0D10` | `#FFFFFF` |
| `bg-selected` | `#1E2633` | `#DCE5F2` |
| `hairline` | `#262B33` | `#D5DAE2` |
| `hairline-strong` | `#3B4351` | `#98A2B3` |
| `ink-primary` | `#E6E9EF` | `#111827` |
| `ink-secondary` | `#A3ACBA` | `#475467` |
| `ink-muted` | `#6B7484` | `#8892A2` |
| `accent-active` | `#3B82F6` | `#2563EB` |
| `annotation-cyan` | `#22D3EE` | `#0E7490` |
| `healthy-green` | `#22C55E` | `#16A34A` |
| `spike-amber` | `#F59E0B` | `#B45309` |
| `nan-vermilion` | `#EF4444` | `#DC2626` |

## Intended Chrome Components

- **`TopBar` (`32 px`)**: Brand `trk`, `project / run ▾` context breadcrumb, 7 screen tabs (`Runs`, `Curves`, `Routing`, `Compare`, `Traces`, `Rollouts`, `Evals`), and right-side actions (`SQL`, contextual `Display ▾`, `Settings`).
- **`RunContextBar` (`28 px`)**: Replaces the stacked scrubber and trust strips with a single priority-budgeted bar: `Tree` sidebar toggle, step scrubber, zoom controls (`−` / `+` in Rune; wheel/drag brush in egui; `Reset` when zoomed), collapsed `fork@` / `rewind@` marks, clickable spike/NaN anomaly jump chips, and the verdict-backed Integrity Ledger pill (always pinned inside the bar even at `960 px` or with many rewinds).
- **`SettingsModal` (`,` / `Ctrl+,`)**: Appearance (Theme, Heatmap palette with `LogRatio` noted for MoE), Performance & Compute, Workspace & Snapshot, and Developer & Shortcuts (opt-in Render telemetry footer, Keyboard shortcuts bar).
- **`DisplayPopover` (`Display ▾`)**: Screen-contextual view controls for `Curves`, `Routing`, `Compare`, and `Evals`.
