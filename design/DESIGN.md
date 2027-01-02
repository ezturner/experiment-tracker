---
version: alpha
colors:
  accent-active: '#3B82F6'
  accent-tint: '#172554'
  annotation-cyan: '#22D3EE'
  bg-canvas: '#0E1013'
  bg-hover: '#1A1F27'
  bg-input: '#0B0D10'
  bg-panel: '#14171C'
  bg-row-alt: '#111418'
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

## Theme Modes (Zed-Normalized Flat Wireframe Tokens)

The YAML frontmatter above exports the default **Dark** mode tokens (`Palette::DARK`). Both modes map verbatim to `crates/trk-viz-scene/src/theme.rs`:

| Token | Dark (Default) | Light |
| --- | --- | --- |
| `bg-canvas` | `#0E1013` | `#FAFBFC` |
| `bg-panel` | `#14171C` | `#F2F4F7` |
| `bg-row-alt` | `#111418` | `#F6F7F9` |
| `bg-hover` | `#1A1F27` | `#E8ECF1` |
| `bg-selected` | `#1E2633` | `#DCE5F2` |
| `bg-input` | `#0B0D10` | `#FFFFFF` |
| `hairline` | `#262B33` | `#D5DAE2` |
| `hairline-strong` | `#3B4351` | `#98A2B3` |
| `ink-primary` | `#E6E9EF` | `#111827` |
| `ink-secondary` | `#A3ACBA` | `#475467` |
| `ink-muted` | `#6B7484` | `#8892A2` |
| `accent-active` | `#3B82F6` | `#2563EB` |
| `accent-tint` | `#172554` | `#DBEAFE` |
| `annotation-cyan` | `#22D3EE` | `#0E7490` |
| `healthy-green` | `#22C55E` | `#16A34A` |
| `spike-amber` | `#F59E0B` | `#B45309` |
| `nan-vermilion` | `#EF4444` | `#DC2626` |

## Shared Geometry & Control Normalization (`trk-ui` & `trk-rune`)

- **Corner radii (`trk_viz_scene::theme::radius`):** `CONTROL = 4 px` (buttons, inputs, segmented controls, keycaps), `COMPACT = 2 px` (badges, swatches, tight pills), `PILL = 12 px` (flat Zed toggle switches).
- **Active segmented / tab states:** `accent-tint` fill with a `2 px` bottom `accent-active` underline (no bold width shift); origin screen tab uses a muted `hairline-strong` `2 px` underline while in full-page Settings mode.
- **No ASCII bracketed buttons:** Interactive buttons across all 7 screens use clean bordered/tinted controls with inline keycaps rather than `[Bracketed]` text.
- **Option A Full-Page Settings (`Scene.settings = true`):** `224 px` left rail (`← Back to <Screen> [Esc]`, live `Search settings… /`, `General`, `Keyboard Shortcuts`, `Environment`, runtime footer) + flat cardless Zed-inspired `bg-canvas` content pane with `1 px` hairline row dividers, inline colormap swatches, `↺ — Modified` reset indicators, flat toggle switches, and separated Snapshot status/action controls.
