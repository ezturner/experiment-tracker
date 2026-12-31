//! Wireframe design tokens bridged from [`trk_viz_scene::theme`] into Rune colors and text styles.

use rune::Color;
use rune::tok::{Family, TextStyle};
use trk_viz_scene::link::Theme;
use trk_viz_scene::theme::{Palette, Rgba};

pub use trk_viz_scene::theme::size;

/// Converts an sRGB `[r, g, b, a]` byte tuple from [`Palette`] into Rune's linear sRGB [`Color`].
#[inline]
pub fn color(rgba: Rgba) -> Color {
    Color::srgba_u8(rgba[0], rgba[1], rgba[2], rgba[3])
}

/// Converts an opaque sRGB `[r, g, b, _]` byte tuple with an overridden alpha byte.
#[inline]
pub fn with_alpha(rgba: Rgba, alpha: u8) -> Color {
    Color::srgba_u8(rgba[0], rgba[1], rgba[2], alpha)
}

/// Wireframe color set ready for Rune elements and vector shapes.
#[derive(Clone, Copy, Debug)]
pub struct Colors {
    pub palette: &'static Palette,
    pub bg_canvas: Color,
    pub bg_panel: Color,
    pub bg_row_alt: Color,
    pub bg_hover: Color,
    pub bg_selected: Color,
    pub bg_input: Color,

    pub hairline: Color,
    pub hairline_strong: Color,
    pub grid_subtle: Color,

    pub ink_primary: Color,
    pub ink_secondary: Color,
    pub ink_muted: Color,

    pub accent_active: Color,
    pub spike_amber: Color,
    pub nan_vermilion: Color,
    pub annotation_cyan: Color,
    pub ghost_attempt: Color,
    pub healthy_green: Color,

    pub series: [Color; 8],
}

impl Colors {
    pub fn of(theme: Theme) -> Self {
        let p = Palette::of(theme);
        Self {
            palette: p,
            bg_canvas: color(p.bg_canvas),
            bg_panel: color(p.bg_panel),
            bg_row_alt: color(p.bg_row_alt),
            bg_hover: color(p.bg_hover),
            bg_selected: color(p.bg_selected),
            bg_input: color(p.bg_input),

            hairline: color(p.hairline),
            hairline_strong: color(p.hairline_strong),
            grid_subtle: color(p.grid_subtle),

            ink_primary: color(p.ink_primary),
            ink_secondary: color(p.ink_secondary),
            ink_muted: color(p.ink_muted),

            accent_active: color(p.accent_active),
            spike_amber: color(p.spike_amber),
            nan_vermilion: color(p.nan_vermilion),
            annotation_cyan: color(p.annotation_cyan),
            ghost_attempt: color(p.ghost_attempt),
            healthy_green: color(p.healthy_green),

            series: p.series.map(color),
        }
    }

    pub fn series_color(&self, idx: usize) -> Color {
        self.series[idx % self.series.len()]
    }

    pub fn band_fill(&self, idx: usize, wide: bool) -> Color {
        let alpha = if wide { self.palette.band_wide_alpha } else { self.palette.band_fill_alpha };
        with_alpha(self.palette.series[idx % self.palette.series.len()], alpha)
    }
}

/// Compact technical typography matching the wireframe spec.
pub mod font {
    use super::*;

    pub const BRAND: TextStyle = TextStyle::new(13.0, 700.0).family(Family::Mono).lh(16.0);
    pub const UI: TextStyle = TextStyle::new(11.5, 500.0).family(Family::Sans).lh(15.0);
    pub const UI_BOLD: TextStyle = TextStyle::new(11.5, 650.0).family(Family::Sans).lh(15.0);
    pub const SMALL: TextStyle = TextStyle::new(10.5, 500.0).family(Family::Sans).lh(14.0);
    pub const MONO: TextStyle = TextStyle::new(11.0, 450.0).family(Family::Mono).lh(15.0).features("'tnum' 1");
    pub const MONO_BOLD: TextStyle = TextStyle::new(11.0, 650.0).family(Family::Mono).lh(15.0).features("'tnum' 1");
    pub const TICK: TextStyle = TextStyle::new(10.0, 450.0).family(Family::Mono).lh(13.0).features("'tnum' 1");
    pub const READOUT: TextStyle = TextStyle::new(9.5, 450.0).family(Family::Mono).lh(12.0).features("'tnum' 1");
}
