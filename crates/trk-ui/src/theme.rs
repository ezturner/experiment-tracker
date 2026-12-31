//! The wireframe's design tokens: flat neutral chrome, and color only where data has it.

use eframe::egui::{
    self, Color32, CornerRadius, FontData, FontDefinitions, FontFamily, FontId, Margin, Stroke, Vec2, Visuals,
    epaint::Shadow, style::WidgetVisuals,
};
use std::sync::Arc;
use trk_viz_scene::link::Theme;

#[derive(Clone, Copy, Debug)]
pub struct WireframeTheme {
    pub bg_canvas: Color32,
    pub bg_panel: Color32,
    pub bg_row_alt: Color32,
    pub bg_hover: Color32,
    pub bg_selected: Color32,
    pub bg_input: Color32,

    pub hairline: Color32,
    pub hairline_strong: Color32,
    pub grid_subtle: Color32,
    pub crosshair: Color32,

    pub ink_primary: Color32,
    pub ink_secondary: Color32,
    pub ink_muted: Color32,

    pub accent_active: Color32,
    pub spike_amber: Color32,
    pub nan_vermilion: Color32,
    pub annotation_cyan: Color32,
    pub ghost_attempt: Color32,
    pub healthy_green: Color32,

    pub series: [Color32; 8],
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

/// Bar heights and gutters, in points.
pub mod size {
    pub const TOP_BAR: f32 = 28.0;
    pub const FOOTER: f32 = 22.0;
    pub const TOOLBAR: f32 = 26.0;
    pub const SCRUBBER: f32 = 22.0;
    pub const TRUST: f32 = 20.0;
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

/// Type sizes.
pub mod font {
    use super::{FontFamily, FontId};

    pub fn ui() -> FontId {
        FontId::proportional(12.0)
    }
    pub fn small() -> FontId {
        FontId::proportional(11.0)
    }
    pub fn mono() -> FontId {
        FontId::monospace(11.5)
    }
    pub fn footer() -> FontId {
        FontId::monospace(11.0)
    }
    /// The readout above a plot. Digits are exactly six pixels wide.
    pub fn readout() -> FontId {
        FontId::monospace(10.0)
    }
    pub fn tick() -> FontId {
        FontId::monospace(10.5)
    }
    pub fn brand() -> FontId {
        FontId::new(12.0, FontFamily::Name("bold".into()))
    }
}

impl WireframeTheme {
    pub const DARK: Self = Self {
        bg_canvas: Color32::from_rgb(0x0E, 0x10, 0x13),   // #0E1013
        bg_panel: Color32::from_rgb(0x14, 0x17, 0x1C),    // #14171C
        bg_row_alt: Color32::from_rgb(0x11, 0x14, 0x18),  // #111418
        bg_hover: Color32::from_rgb(0x1A, 0x1F, 0x27),    // #1A1F27
        bg_selected: Color32::from_rgb(0x1E, 0x26, 0x33), // #1E2633
        bg_input: Color32::from_rgb(0x0B, 0x0D, 0x10),    // #0B0D10

        hairline: Color32::from_rgb(0x26, 0x2B, 0x33),        // #262B33
        hairline_strong: Color32::from_rgb(0x3B, 0x43, 0x51), // #3B4351
        grid_subtle: Color32::from_rgba_unmultiplied_const(0xE6, 0xE9, 0xEF, 0x0D), // ~5%
        crosshair: Color32::from_rgba_unmultiplied_const(0xE6, 0xE9, 0xEF, 0x70), // ~44%

        ink_primary: Color32::from_rgb(0xE6, 0xE9, 0xEF),   // #E6E9EF
        ink_secondary: Color32::from_rgb(0xA3, 0xAC, 0xBA), // #A3ACBA
        ink_muted: Color32::from_rgb(0x6B, 0x74, 0x84),     // #6B7484

        accent_active: Color32::from_rgb(0x3B, 0x82, 0xF6), // #3B82F6
        spike_amber: Color32::from_rgb(0xF5, 0x9E, 0x0B),   // #F59E0B
        nan_vermilion: Color32::from_rgb(0xEF, 0x44, 0x44), // #EF4444
        annotation_cyan: Color32::from_rgb(0x22, 0xD3, 0xEE), // #22D3EE
        ghost_attempt: Color32::from_rgba_unmultiplied_const(0xF5, 0x9E, 0x0B, 0xBF), // #F59E0B @ 75%
        healthy_green: Color32::from_rgb(0x22, 0xC5, 0x5E), // #22C55E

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
        band_fill_alpha: 46,  // 18%
        band_wide_alpha: 26,  // 10%
        muted_rank_alpha: 38, // 15%
        flame_slower: [0.35, 0.70],
        flame_hot: [0.65, 0.90],
        flame_hot_border: false,
    };

    pub const LIGHT: Self = Self {
        bg_canvas: Color32::from_rgb(0xFA, 0xFB, 0xFC),   // #FAFBFC
        bg_panel: Color32::from_rgb(0xF2, 0xF4, 0xF7),    // #F2F4F7
        bg_row_alt: Color32::from_rgb(0xF6, 0xF7, 0xF9),  // #F6F7F9
        bg_hover: Color32::from_rgb(0xE8, 0xEC, 0xF1),    // #E8ECF1
        bg_selected: Color32::from_rgb(0xDC, 0xE5, 0xF2), // #DCE5F2
        bg_input: Color32::from_rgb(0xFF, 0xFF, 0xFF),    // #FFFFFF

        hairline: Color32::from_rgb(0xD5, 0xDA, 0xE2),        // #D5DAE2
        hairline_strong: Color32::from_rgb(0x98, 0xA2, 0xB3), // #98A2B3
        grid_subtle: Color32::from_rgba_unmultiplied_const(0x11, 0x18, 0x27, 0x0F), // ~6%
        crosshair: Color32::from_rgba_unmultiplied_const(0x11, 0x18, 0x27, 0x80), // ~50%

        ink_primary: Color32::from_rgb(0x11, 0x18, 0x27),   // #111827
        ink_secondary: Color32::from_rgb(0x47, 0x54, 0x67), // #475467
        ink_muted: Color32::from_rgb(0x88, 0x92, 0xA2),     // #8892A2

        accent_active: Color32::from_rgb(0x25, 0x63, 0xEB), // #2563EB
        spike_amber: Color32::from_rgb(0xB4, 0x53, 0x09),   // #B45309
        nan_vermilion: Color32::from_rgb(0xDC, 0x26, 0x26), // #DC2626
        annotation_cyan: Color32::from_rgb(0x0E, 0x74, 0x90), // #0E7490
        ghost_attempt: Color32::from_rgba_unmultiplied_const(0xB4, 0x53, 0x09, 0xBF), // #B45309 @ 75%
        healthy_green: Color32::from_rgb(0x16, 0xA3, 0x4A), // #16A34A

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
        band_fill_alpha: 41,  // 16%
        band_wide_alpha: 26,  // 10%
        muted_rank_alpha: 38, // 15%
        flame_slower: [0.20, 0.45],
        flame_hot: [0.25, 0.40],
        flame_hot_border: true,
    };

    pub fn of(theme: Theme) -> &'static Self {
        match theme {
            Theme::Dark => &Self::DARK,
            Theme::Light => &Self::LIGHT,
        }
    }

    /// `wide` for a band that takes most of its plot.
    pub fn band_fill(&self, series: usize, wide: bool) -> Color32 {
        self.faded(self.series[series % 8], if wide { self.band_wide_alpha } else { self.band_fill_alpha })
    }
    /// `share` of a color, for fills that must recede.
    pub fn alpha(&self, c: Color32, share: f32) -> Color32 {
        c.gamma_multiply(share)
    }
    pub fn muted_rank(&self) -> Color32 {
        self.faded(self.ink_muted, self.muted_rank_alpha)
    }
    fn faded(&self, c: Color32, alpha: u8) -> Color32 {
        Color32::from_rgba_unmultiplied(c.r(), c.g(), c.b(), alpha)
    }

    /// No shadows, no gradients, no rounded panes.
    pub fn apply(&self, ctx: &egui::Context, theme: Theme) {
        let mut v = if theme == Theme::Dark { Visuals::dark() } else { Visuals::light() };
        v.window_shadow = Shadow::NONE;
        v.popup_shadow = Shadow::NONE;
        v.window_corner_radius = CornerRadius::ZERO;
        v.menu_corner_radius = CornerRadius::ZERO;
        v.panel_fill = self.bg_panel;
        v.window_fill = self.bg_panel;
        v.window_stroke = Stroke::new(1.0, self.hairline_strong);
        v.extreme_bg_color = self.bg_input;
        v.faint_bg_color = self.bg_row_alt;
        v.weak_text_color = Some(self.ink_muted);
        v.selection.bg_fill = self.bg_selected;
        v.selection.stroke = Stroke::new(1.0, self.accent_active);
        v.table.header_fill = self.bg_panel;
        v.table.hovered_row_fill = Some(self.bg_hover);
        v.table.selected_row_fill = Some(self.bg_selected);
        v.table.outer_stroke = Stroke::NONE;
        v.table.column_stroke = Stroke::NONE;
        v.table.cell_margin = Margin::ZERO;
        v.text_cursor.stroke = Stroke::new(1.0, self.ink_primary);
        let widget = |fill: Color32, line: Color32, ink: Color32| WidgetVisuals {
            bg_fill: fill,
            weak_bg_fill: fill,
            bg_stroke: Stroke::new(1.0, line),
            corner_radius: CornerRadius::same(2),
            fg_stroke: Stroke::new(1.0, ink),
            expansion: 0.0,
        };
        v.widgets.noninteractive = widget(self.bg_panel, self.hairline, self.ink_primary);
        v.widgets.inactive = widget(self.bg_panel, self.hairline, self.ink_secondary);
        v.widgets.hovered = widget(self.bg_hover, self.hairline_strong, self.ink_primary);
        v.widgets.active = widget(self.bg_selected, self.accent_active, self.ink_primary);
        v.widgets.open = widget(self.bg_selected, self.hairline_strong, self.ink_primary);
        // Both of egui's own themes: the browser's preference must not swap this one out.
        for t in [egui::Theme::Dark, egui::Theme::Light] {
            ctx.set_visuals_of(t, v.clone());
        }
        ctx.all_styles_mut(|s| {
            s.spacing.item_spacing = Vec2::ZERO;
            s.spacing.button_padding = Vec2::new(4.0, 1.0);
            s.spacing.interact_size = Vec2::new(16.0, 16.0);
            s.spacing.scroll.bar_width = 6.0;
            s.spacing.scroll.floating = true;
            s.spacing.scroll.floating_width = 3.0;
            // No gradient over the last row: a table ends where its rows do.
            s.spacing.scroll.fade.strength = 0.0;
            s.interaction.tooltip_delay = 0.2;
            s.animation_time = 0.0;
        });
    }
}

/// Inter and JetBrains Mono, cut down to the characters the UI uses, plus two symbols neither has.
pub fn install_fonts(ctx: &egui::Context) {
    let mut fonts = FontDefinitions::empty();
    let files: [(&str, &'static [u8]); 5] = [
        ("inter", include_bytes!("../fonts/Inter-Regular.ttf")),
        ("mono", include_bytes!("../fonts/JetBrainsMono-Regular.ttf")),
        ("bold", include_bytes!("../fonts/JetBrainsMono-Bold.ttf")),
        ("symbols", include_bytes!("../fonts/Symbols.ttf")),
        ("dingbats", include_bytes!("../fonts/Dingbats.ttf")),
    ];
    for (name, bytes) in files {
        fonts.font_data.insert(name.into(), Arc::new(FontData::from_static(bytes)));
    }
    for (family, order) in [
        (FontFamily::Proportional, ["inter", "mono", "symbols", "dingbats"]),
        (FontFamily::Monospace, ["mono", "inter", "symbols", "dingbats"]),
        (FontFamily::Name("bold".into()), ["bold", "mono", "symbols", "dingbats"]),
    ] {
        fonts.families.insert(family, order.map(String::from).to_vec());
    }
    ctx.set_fonts(fonts);
}

#[cfg(test)]
mod tests {
    use super::*;

    /// WCAG contrast ratio.
    fn contrast(a: Color32, b: Color32) -> f64 {
        let luminance = |c: Color32| {
            let f = |v: u8| {
                let v = f64::from(v) / 255.0;
                if v <= 0.04045 { v / 12.92 } else { ((v + 0.055) / 1.055).powf(2.4) }
            };
            0.2126 * f(c.r()) + 0.7152 * f(c.g()) + 0.0722 * f(c.b())
        };
        let (a, b) = (luminance(a), luminance(b));
        (a.max(b) + 0.05) / (a.min(b) + 0.05)
    }

    #[test]
    fn text_and_marks_stay_readable_in_both_themes() {
        for t in [&WireframeTheme::DARK, &WireframeTheme::LIGHT] {
            for bg in [t.bg_canvas, t.bg_panel, t.bg_row_alt, t.bg_hover, t.bg_selected] {
                assert!(contrast(t.ink_primary, bg) >= 4.5);
                assert!(contrast(t.ink_secondary, bg) >= 4.5);
            }
            for mark in [t.spike_amber, t.nan_vermilion, t.annotation_cyan, t.series[0], t.series[1], t.series[2]] {
                assert!(contrast(mark, t.bg_canvas) >= 3.0, "{mark:?}");
            }
            // These are written out as small text too.
            for ink in [t.spike_amber, t.annotation_cyan] {
                assert!(contrast(ink, t.bg_canvas) >= 4.5, "{ink:?}");
            }
        }
    }

    #[test]
    fn flame_blocks_carry_readable_text() {
        let over = |c: Color32, bg: Color32| {
            let mix =
                |c: u8, bg: u8, a: u8| (f64::from(c) + f64::from(bg) * (1.0 - f64::from(a) / 255.0)).round() as u8;
            Color32::from_rgb(mix(c.r(), bg.r(), c.a()), mix(c.g(), bg.g(), c.a()), mix(c.b(), bg.b(), c.a()))
        };
        for (t, least) in [(&WireframeTheme::LIGHT, 7.0), (&WireframeTheme::DARK, 3.0)] {
            let fills = [(t.spike_amber, t.flame_slower), (t.nan_vermilion, t.flame_hot), (t.healthy_green, [0.35; 2])];
            for (c, shares) in fills {
                for share in shares {
                    let fill = over(t.alpha(c, share), t.bg_canvas);
                    let got = contrast(t.ink_primary, fill);
                    assert!(got >= least, "{c:?} at {share}: {got:.2}");
                }
            }
        }
    }

    #[test]
    fn guides_are_faint_and_the_ghost_is_see_through() {
        for t in [&WireframeTheme::DARK, &WireframeTheme::LIGHT] {
            assert!(t.grid_subtle.a() <= 0x0F, "at most 6 %");
            assert!((0x70..=0x80).contains(&t.crosshair.a()));
            assert_eq!(t.ghost_attempt.a(), 0xBF);
            assert!(t.band_wide_alpha < t.band_fill_alpha);
        }
    }
}
