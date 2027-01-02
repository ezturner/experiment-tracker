//! Toolkit-agnostic wireframe design tokens: flat neutral chrome, color only where data has it.

use crate::link::Theme;

/// Unmultiplied sRGB + alpha byte tuple.
pub type Rgba = [u8; 4];

#[inline]
pub const fn rgb(r: u8, g: u8, b: u8) -> Rgba {
    [r, g, b, 0xFF]
}

#[inline]
pub const fn rgba(r: u8, g: u8, b: u8, a: u8) -> Rgba {
    [r, g, b, a]
}

/// Complete wireframe color palette, shared by native desktop, browser WASM, and Rune frontends.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Palette {
    pub bg_canvas: Rgba,
    pub bg_panel: Rgba,
    pub bg_row_alt: Rgba,
    pub bg_hover: Rgba,
    pub bg_selected: Rgba,
    pub bg_input: Rgba,

    pub hairline: Rgba,
    pub hairline_strong: Rgba,
    pub grid_subtle: Rgba,
    pub crosshair: Rgba,

    pub ink_primary: Rgba,
    pub ink_secondary: Rgba,
    pub ink_muted: Rgba,

    pub accent_active: Rgba,
    pub accent_tint: Rgba,
    pub spike_amber: Rgba,
    pub nan_vermilion: Rgba,
    pub annotation_cyan: Rgba,
    pub ghost_attempt: Rgba,
    pub healthy_green: Rgba,

    pub series: [Rgba; 8],
    pub band_fill_alpha: u8,
    /// For a band that would otherwise tint most of its plot.
    pub band_wide_alpha: u8,
    pub muted_rank_alpha: u8,
    /// Shares of amber and vermilion in slower flame blocks, from the slightest to the strongest.
    /// Text on them must stay easy to read.
    pub flame_slower: [f32; 2],
    pub flame_hot: [f32; 2],
    /// A hot block too pale to stand out by its fill gets a border.
    pub flame_hot_border: bool,
}

/// Root typographic unit (`1.0 rem`) in logical points (`egui` and the host OS handle physical DPI).
pub const REM: f32 = 12.5;

/// Responsive, `rem`-derived layout dimensions for `trk-ui` chrome.
///
/// Breakpoints classify viewport width in logical points (`width / REM`, where `84 rem = 1050 pt`
/// and `132 rem = 1650 pt`) so chrome density adapts to narrow, standard, and wide windows.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Metrics {
    /// Active root `rem` unit for this viewport class.
    pub rem: f32,
    pub pad_xs: f32,
    pub pad_sm: f32,
    pub pad_md: f32,
    pub gap_sm: f32,
    pub gap_md: f32,
    pub rail_compact: f32,
    pub rail_expanded: f32,
    pub rail_btn: f32,
    pub icon: f32,
    pub icon_sm: f32,
    pub top_bar: f32,
    pub footer: f32,
    pub narrow: bool,
}

impl Metrics {
    pub fn for_viewport(viewport_width_pt: f32) -> Self {
        let width = if viewport_width_pt.is_finite() { viewport_width_pt.max(0.0) } else { 0.0 };
        let vw_rem = width / REM;
        let narrow = vw_rem < 84.0;
        let rem = if narrow {
            12.0
        } else if vw_rem >= 132.0 {
            13.0
        } else {
            REM
        };
        Self {
            rem,
            pad_xs: (rem * 0.35).round(),
            pad_sm: (rem * 0.55).round(),
            pad_md: (rem * 0.80).round(),
            gap_sm: (rem * 0.40).round(),
            gap_md: (rem * 0.65).round(),
            rail_compact: (rem * 3.84).round(),
            rail_expanded: (rem * 13.0).round(),
            rail_btn: (rem * 2.56).round(),
            icon: (rem * 1.36).round(),
            icon_sm: (rem * 1.12).round(),
            top_bar: (rem * 2.56).round(),
            footer: (rem * 2.00).round(),
            narrow,
        }
    }
}

/// Shared bar heights and gutters, in logical points (consumed by `apps/trk-rune`).
pub mod size {
    pub const TOP_BAR: f32 = 32.0;
    pub const FOOTER: f32 = 22.0;
    pub const TOOLBAR: f32 = 26.0;
    pub const SCRUBBER: f32 = 28.0;
    pub const FLEET_STRIP: f32 = 20.0;
    pub const TABLE_HEADER: f32 = 24.0;
    pub const TABLE_ROW: f32 = 22.0;
    pub const TREE_ROW: f32 = 20.0;
    pub const PLOT_HEADER: f32 = 18.0;
    pub const GUTTER_LEFT: f32 = 52.0;
    pub const GUTTER_BOTTOM: f32 = 16.0;
    /// Space right of a plot, so its last tick label has room.
    pub const GUTTER_RIGHT: f32 = 6.0;
    pub const COLOR_BAR: f32 = 14.0;
    pub const PAD: f32 = 6.0;
}

/// Shared corner radii (Zed-inspired flat wireframe geometry).
pub mod radius {
    /// Standard interactive controls: buttons, inputs, segmented controls, keycaps.
    pub const CONTROL: f32 = 4.0;
    /// Compact inline badges, swatches, and tight toolbar pills.
    pub const COMPACT: f32 = 2.0;
    /// Flat toggle switch track pill.
    pub const PILL: f32 = 12.0;
}

impl Palette {
    pub const DARK: Self = Self {
        bg_canvas: rgb(0x0E, 0x10, 0x13),   // #0E1013
        bg_panel: rgb(0x14, 0x17, 0x1C),    // #14171C
        bg_row_alt: rgb(0x11, 0x14, 0x18),  // #111418
        bg_hover: rgb(0x1A, 0x1F, 0x27),    // #1A1F27
        bg_selected: rgb(0x1E, 0x26, 0x33), // #1E2633
        bg_input: rgb(0x0B, 0x0D, 0x10),    // #0B0D10

        hairline: rgb(0x26, 0x2B, 0x33),           // #262B33
        hairline_strong: rgb(0x3B, 0x43, 0x51),    // #3B4351
        grid_subtle: rgba(0xE6, 0xE9, 0xEF, 0x0D), // ~5%
        crosshair: rgba(0xE6, 0xE9, 0xEF, 0x70),   // ~44%

        ink_primary: rgb(0xE6, 0xE9, 0xEF),   // #E6E9EF
        ink_secondary: rgb(0xA3, 0xAC, 0xBA), // #A3ACBA
        ink_muted: rgb(0x6B, 0x74, 0x84),     // #6B7484

        accent_active: rgb(0x3B, 0x82, 0xF6),        // #3B82F6
        accent_tint: rgb(0x17, 0x25, 0x54),          // #172554
        spike_amber: rgb(0xF5, 0x9E, 0x0B),          // #F59E0B
        nan_vermilion: rgb(0xEF, 0x44, 0x44),        // #EF4444
        annotation_cyan: rgb(0x22, 0xD3, 0xEE),      // #22D3EE
        ghost_attempt: rgba(0xF5, 0x9E, 0x0B, 0xBF), // #F59E0B @ 75%
        healthy_green: rgb(0x22, 0xC5, 0x5E),        // #22C55E

        series: [
            rgb(0x56, 0xB4, 0xE9), // 0: Sky Blue (primary loss/signal)
            rgb(0xE6, 0x9F, 0x00), // 1: Orange
            rgb(0x00, 0x9E, 0x73), // 2: Bluish Green
            rgb(0xCC, 0x79, 0xA7), // 3: Reddish Purple
            rgb(0xF0, 0xE4, 0x42), // 4: Yellow
            rgb(0x00, 0x72, 0xB2), // 5: Deep Blue
            rgb(0xD5, 0x5E, 0x00), // 6: Vermilion-Orange
            rgb(0xC0, 0xC6, 0xD0), // 7: Light Slate
        ],
        band_fill_alpha: 46,  // 18%
        band_wide_alpha: 26,  // 10%
        muted_rank_alpha: 38, // 15%
        flame_slower: [0.35, 0.70],
        flame_hot: [0.65, 0.90],
        flame_hot_border: false,
    };

    pub const LIGHT: Self = Self {
        bg_canvas: rgb(0xFA, 0xFB, 0xFC),   // #FAFBFC
        bg_panel: rgb(0xF2, 0xF4, 0xF7),    // #F2F4F7
        bg_row_alt: rgb(0xF6, 0xF7, 0xF9),  // #F6F7F9
        bg_hover: rgb(0xE8, 0xEC, 0xF1),    // #E8ECF1
        bg_selected: rgb(0xDC, 0xE5, 0xF2), // #DCE5F2
        bg_input: rgb(0xFF, 0xFF, 0xFF),    // #FFFFFF

        hairline: rgb(0xD5, 0xDA, 0xE2),           // #D5DAE2
        hairline_strong: rgb(0x98, 0xA2, 0xB3),    // #98A2B3
        grid_subtle: rgba(0x11, 0x18, 0x27, 0x0F), // ~6%
        crosshair: rgba(0x11, 0x18, 0x27, 0x80),   // ~50%

        ink_primary: rgb(0x11, 0x18, 0x27),   // #111827
        ink_secondary: rgb(0x47, 0x54, 0x67), // #475467
        ink_muted: rgb(0x88, 0x92, 0xA2),     // #8892A2

        accent_active: rgb(0x25, 0x63, 0xEB),        // #2563EB
        accent_tint: rgb(0xDB, 0xEA, 0xFE),          // #DBEAFE
        spike_amber: rgb(0xB4, 0x53, 0x09),          // #B45309
        nan_vermilion: rgb(0xDC, 0x26, 0x26),        // #DC2626
        annotation_cyan: rgb(0x0E, 0x74, 0x90),      // #0E7490
        ghost_attempt: rgba(0xB4, 0x53, 0x09, 0xBF), // #B45309 @ 75%
        healthy_green: rgb(0x16, 0xA3, 0x4A),        // #16A34A

        series: [
            rgb(0x00, 0x72, 0xB2), // 0: Deep Blue
            rgb(0xD5, 0x5E, 0x00), // 1: Vermilion-Orange
            rgb(0x00, 0x87, 0x64), // 2: Dark Teal
            rgb(0xA6, 0x4D, 0x79), // 3: Deep Plum
            rgb(0xB8, 0x86, 0x0B), // 4: Dark Gold
            rgb(0x2E, 0x90, 0xC8), // 5: Cerulean
            rgb(0xC2, 0x41, 0x0C), // 6: Rust
            rgb(0x52, 0x58, 0x66), // 7: Slate
        ],
        band_fill_alpha: 41,  // 16%
        band_wide_alpha: 26,  // 10%
        muted_rank_alpha: 38, // 15%
        flame_slower: [0.20, 0.45],
        flame_hot: [0.25, 0.40],
        flame_hot_border: true,
    };

    pub const fn of(theme: Theme) -> &'static Self {
        match theme {
            Theme::Dark => &Self::DARK,
            Theme::Light => &Self::LIGHT,
        }
    }
}

/// WCAG relative contrast ratio between two opaque sRGB colors.
pub fn contrast(a: Rgba, b: Rgba) -> f64 {
    let luminance = |c: Rgba| {
        let f = |v: u8| {
            let v = f64::from(v) / 255.0;
            if v <= 0.04045 { v / 12.92 } else { ((v + 0.055) / 1.055).powf(2.4) }
        };
        0.2126 * f(c[0]) + 0.7152 * f(c[1]) + 0.0722 * f(c[2])
    };
    let (a, b) = (luminance(a), luminance(b));
    (a.max(b) + 0.05) / (a.min(b) + 0.05)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn text_and_marks_stay_readable_in_both_themes() {
        for t in [&Palette::DARK, &Palette::LIGHT] {
            for bg in [t.bg_canvas, t.bg_panel, t.bg_row_alt, t.bg_hover, t.bg_selected, t.bg_input, t.accent_tint] {
                assert!(contrast(t.ink_primary, bg) >= 4.5, "ink_primary over {bg:?}");
                assert!(contrast(t.ink_secondary, bg) >= 4.5, "ink_secondary over {bg:?}");
            }
            // Non-text UI state indicators (active accent & underlying screen marker) must meet WCAG 1.4.11 (>= 3:1).
            for indicator in [t.accent_active, t.ink_secondary] {
                for bg in [t.bg_panel, t.bg_hover, t.accent_tint] {
                    assert!(contrast(indicator, bg) >= 3.0, "indicator {indicator:?} over {bg:?}");
                }
            }
            for mark in [t.spike_amber, t.nan_vermilion, t.annotation_cyan, t.series[0], t.series[1], t.series[2]] {
                assert!(contrast(mark, t.bg_canvas) >= 3.0, "{mark:?}");
            }
            for ink in [t.spike_amber, t.annotation_cyan] {
                assert!(contrast(ink, t.bg_canvas) >= 4.5, "{ink:?}");
            }
        }
    }

    #[test]
    fn shared_size_tokens_stay_pinned_and_whole() {
        assert_eq!(size::TOP_BAR, 32.0);
        assert_eq!(size::FOOTER, 22.0);
        assert_eq!(size::TOOLBAR, 26.0);
        assert_eq!(size::SCRUBBER, 28.0);
        assert_eq!(size::FLEET_STRIP, 20.0);
        assert_eq!(size::TABLE_HEADER, 24.0);
        assert_eq!(size::TABLE_ROW, 22.0);
        assert_eq!(size::TREE_ROW, 20.0);
        assert_eq!(size::PLOT_HEADER, 18.0);
        assert_eq!(size::GUTTER_LEFT, 52.0);
        assert_eq!(size::GUTTER_BOTTOM, 16.0);
        assert_eq!(size::GUTTER_RIGHT, 6.0);
        assert_eq!(size::COLOR_BAR, 14.0);
        assert_eq!(size::PAD, 6.0);
    }

    #[test]
    fn guides_are_faint_and_the_ghost_is_see_through() {
        for t in [&Palette::DARK, &Palette::LIGHT] {
            assert!(t.grid_subtle[3] <= 0x0F, "at most 6 %");
            assert!((0x70..=0x80).contains(&t.crosshair[3]));
            assert_eq!(t.ghost_attempt[3], 0xBF);
            assert!(t.band_wide_alpha < t.band_fill_alpha);
        }
    }

    #[test]
    fn responsive_metrics_scale_monotonically_across_rem_breakpoints() {
        // Exact breakpoint boundaries: 84 rem = 1050 pt, 132 rem = 1650 pt.
        let narrow_edge = Metrics::for_viewport(1049.9);
        let std_edge = Metrics::for_viewport(1050.0);
        let wide_before = Metrics::for_viewport(1649.9);
        let wide_edge = Metrics::for_viewport(1650.0);

        assert!(narrow_edge.narrow && !std_edge.narrow && !wide_before.narrow && !wide_edge.narrow);
        assert_eq!(narrow_edge.rem, 12.0);
        assert_eq!(std_edge.rem, REM);
        assert_eq!(wide_before.rem, REM);
        assert_eq!(wide_edge.rem, 13.0);

        for m in [narrow_edge, std_edge, wide_edge] {
            for val in [
                m.pad_xs,
                m.pad_sm,
                m.pad_md,
                m.gap_sm,
                m.gap_md,
                m.rail_compact,
                m.rail_expanded,
                m.rail_btn,
                m.icon,
                m.icon_sm,
                m.top_bar,
                m.footer,
            ] {
                assert_eq!(val.fract(), 0.0, "non-integer metric {val} in {m:?}");
            }
        }
        assert!(narrow_edge.rail_compact <= std_edge.rail_compact && std_edge.rail_compact <= wide_edge.rail_compact);
        assert!(narrow_edge.icon <= std_edge.icon && std_edge.icon <= wide_edge.icon);
        assert!(std_edge.rail_expanded > std_edge.rail_compact);
        assert!(std_edge.rail_btn > std_edge.icon);
        assert_eq!(Metrics::for_viewport(f32::NAN), Metrics::for_viewport(0.0));
        assert_eq!(Metrics::for_viewport(-100.0), Metrics::for_viewport(0.0));
    }
}
