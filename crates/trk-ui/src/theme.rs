//! The wireframe's design tokens: flat neutral chrome, and color only where data has it.
//!
//! Raw RGBA tokens and bar sizes live in [`trk_viz_scene::theme`] so all frontends share them.

use eframe::egui::{
    self, Color32, CornerRadius, FontData, FontDefinitions, FontFamily, FontId, Margin, Stroke, Vec2, Visuals,
    epaint::Shadow, style::WidgetVisuals,
};
use std::sync::Arc;
use trk_viz_scene::{
    link::Theme,
    theme::{Palette, Rgba},
};

pub use trk_viz_scene::theme::{Metrics, REM, radius};

/// `trk-ui` bar heights, gutters, and padding expressed as whole-point `REM` ratios (`REM = 12.5 pt`).
///
/// Kept separate from `trk_viz_scene::theme::size` so `apps/trk-rune` retains its own density tokens.
pub mod size {
    pub const TOP_BAR: f32 = 32.0; // 2.56 rem
    pub const TOOLBAR: f32 = 30.0; // 2.40 rem
    pub const SCRUBBER: f32 = 28.0; // 2.24 rem
    pub const FLEET_STRIP: f32 = 22.0; // 1.76 rem
    pub const TABLE_HEADER: f32 = 28.0; // 2.24 rem
    pub const TABLE_ROW: f32 = 26.0; // 2.08 rem
    pub const TREE_ROW: f32 = 24.0; // 1.92 rem
    pub const PLOT_HEADER: f32 = 23.0; // 1.84 rem
    pub const GUTTER_LEFT: f32 = 56.0; // 4.48 rem
    pub const GUTTER_BOTTOM: f32 = 18.0; // 1.44 rem
    /// Space right of a plot, so its last tick label has room.
    pub const GUTTER_RIGHT: f32 = 8.0; // 0.64 rem
    pub const COLOR_BAR: f32 = 14.0; // 1.12 rem
    pub const PAD: f32 = 10.0; // 0.80 rem
}

const fn c32(c: Rgba) -> Color32 {
    Color32::from_rgba_unmultiplied_const(c[0], c[1], c[2], c[3])
}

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

    pub ink_primary: Color32,
    pub ink_secondary: Color32,
    pub ink_muted: Color32,

    pub accent_active: Color32,
    pub accent_tint: Color32,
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

/// Type sizes derived as ratios of the root `REM` unit (scales natively with OS UI DPI).
pub mod font {
    use super::{FontFamily, FontId, REM};

    pub fn ui() -> FontId {
        FontId::proportional(REM)
    }
    pub fn small() -> FontId {
        FontId::proportional(REM * 0.90)
    }
    pub fn mono() -> FontId {
        FontId::monospace(REM * 0.96)
    }
    pub fn footer() -> FontId {
        FontId::monospace(REM * 0.90)
    }
    /// The readout above a plot: compact yet crisp above the hairline.
    pub fn readout() -> FontId {
        FontId::monospace(REM * 0.88)
    }
    pub fn tick() -> FontId {
        FontId::monospace(REM * 0.88)
    }
    pub fn brand() -> FontId {
        FontId::new(REM * 1.08, FontFamily::Name("bold".into()))
    }
}

impl WireframeTheme {
    const fn from_palette(p: Palette) -> Self {
        Self {
            bg_canvas: c32(p.bg_canvas),
            bg_panel: c32(p.bg_panel),
            bg_row_alt: c32(p.bg_row_alt),
            bg_hover: c32(p.bg_hover),
            bg_selected: c32(p.bg_selected),
            bg_input: c32(p.bg_input),
            hairline: c32(p.hairline),
            hairline_strong: c32(p.hairline_strong),
            grid_subtle: c32(p.grid_subtle),
            ink_primary: c32(p.ink_primary),
            ink_secondary: c32(p.ink_secondary),
            ink_muted: c32(p.ink_muted),
            accent_active: c32(p.accent_active),
            accent_tint: c32(p.accent_tint),
            spike_amber: c32(p.spike_amber),
            nan_vermilion: c32(p.nan_vermilion),
            annotation_cyan: c32(p.annotation_cyan),
            ghost_attempt: c32(p.ghost_attempt),
            healthy_green: c32(p.healthy_green),
            series: [
                c32(p.series[0]),
                c32(p.series[1]),
                c32(p.series[2]),
                c32(p.series[3]),
                c32(p.series[4]),
                c32(p.series[5]),
                c32(p.series[6]),
                c32(p.series[7]),
            ],
            band_fill_alpha: p.band_fill_alpha,
            band_wide_alpha: p.band_wide_alpha,
            muted_rank_alpha: p.muted_rank_alpha,
            flame_slower: p.flame_slower,
            flame_hot: p.flame_hot,
            flame_hot_border: p.flame_hot_border,
        }
    }

    pub const DARK: Self = Self::from_palette(Palette::DARK);
    pub const LIGHT: Self = Self::from_palette(Palette::LIGHT);
    /// Maximum alpha for eval matrix heatmap cells (`22%`), guaranteeing >= 7:1 WCAG AAA contrast.
    pub const EVAL_TINT_MAX: f32 = 0.22;

    pub fn of(theme: Theme) -> &'static Self {
        match theme {
            Theme::Dark => &Self::DARK,
            Theme::Light => &Self::LIGHT,
        }
    }

    /// Subtle goal-aware cell tint for Screen 7 (`<= 22%` alpha), or `None` within the tie band.
    pub fn eval_tint(&self, z_delta: f64) -> Option<Color32> {
        if !z_delta.is_finite() || z_delta.abs() <= trk_viz_scene::evals::TIE_SIGMA {
            return None;
        }
        let intensity = ((z_delta.abs() - trk_viz_scene::evals::TIE_SIGMA) / 5.0).clamp(0.0, 1.0) as f32;
        let share = (0.06 + 0.16 * intensity).min(Self::EVAL_TINT_MAX);
        let c = if z_delta > 0.0 { self.healthy_green } else { self.nan_vermilion };
        Some(self.alpha(c, share))
    }

    /// High-contrast ink for Screen 7 signed delta / z-score text over tinted cells (>= 7:1 WCAG AAA).
    pub fn eval_delta_ink(&self, verdict: trk_viz_scene::evals::EvalVerdict) -> Color32 {
        let dark = self.bg_canvas.r() < 128;
        match verdict {
            trk_viz_scene::evals::EvalVerdict::Win => {
                if dark {
                    Color32::from_rgb(0x86, 0xEF, 0xAC)
                } else {
                    Color32::from_rgb(0x08, 0x3D, 0x22)
                }
            }
            trk_viz_scene::evals::EvalVerdict::Loss => {
                if dark {
                    Color32::from_rgb(0xFD, 0xB4, 0xB4)
                } else {
                    Color32::from_rgb(0x6B, 0x10, 0x16)
                }
            }
            trk_viz_scene::evals::EvalVerdict::Tie => self.ink_secondary,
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
            corner_radius: CornerRadius::same(radius::CONTROL as u8),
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
            s.spacing.button_padding = Vec2::new((REM * 0.50).round(), (REM * 0.24).round());
            s.spacing.interact_size = Vec2::splat((REM * 1.75).round());
            s.spacing.scroll.bar_width = (REM * 0.50).round();
            s.spacing.scroll.floating = true;
            s.spacing.scroll.floating_width = (REM * 0.25).round();
            // No gradient over the last row: a table ends where its rows do.
            s.spacing.scroll.fade.strength = 0.0;
            s.interaction.tooltip_delay = 0.18;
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
    use trk_viz_scene::theme::contrast;

    fn rgba(c: Color32) -> Rgba {
        [c.r(), c.g(), c.b(), c.a()]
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
                    let got = contrast(rgba(t.ink_primary), rgba(fill));
                    assert!(got >= least, "{c:?} at {share}: {got:.2}");
                }
            }
        }
    }

    #[test]
    fn eval_heatmap_cells_stay_readable_at_max_tint() {
        use trk_viz_scene::evals::EvalVerdict;
        let over = |c: Color32, bg: Color32| {
            let mix =
                |c: u8, bg: u8, a: u8| (f64::from(c) + f64::from(bg) * (1.0 - f64::from(a) / 255.0)).round() as u8;
            Color32::from_rgb(mix(c.r(), bg.r(), c.a()), mix(c.g(), bg.g(), c.a()), mix(c.b(), bg.b(), c.a()))
        };
        for t in [&WireframeTheme::DARK, &WireframeTheme::LIGHT] {
            for bg in [t.bg_canvas, t.bg_hover] {
                for (z, verdict) in [(10.0, EvalVerdict::Win), (-10.0, EvalVerdict::Loss)] {
                    let tint = t.eval_tint(z).unwrap();
                    assert!(f32::from(tint.a()) / 255.0 <= WireframeTheme::EVAL_TINT_MAX + 0.01);
                    let fill = over(tint, bg);
                    let val_ratio = contrast(rgba(t.ink_primary), rgba(fill));
                    assert!(val_ratio >= 7.0, "primary contrast {val_ratio:.2} < 7:1 for z={z} over {bg:?}");
                    let delta_ink = t.eval_delta_ink(verdict);
                    let delta_ratio = contrast(rgba(delta_ink), rgba(fill));
                    assert!(delta_ratio >= 7.0, "delta contrast {delta_ratio:.2} < 7:1 for z={z} over {bg:?}");
                }
            }
        }
    }

    #[test]
    fn bundled_fonts_contain_ui_symbols_and_secondary_ink_meets_aa_contrast() {
        let ctx = egui::Context::default();
        install_fonts(&ctx);
        let mut out = ctx.run_ui(egui::RawInput::default(), |ui| {
            let glyphs = ['←', '→', '—', '–', '×', '·', '▾', '●', '▲', '✓', 'µ', 'Δ', 'σ', '−', '…'];
            ui.ctx().fonts_mut(|f| {
                for ch in glyphs {
                    assert!(f.has_glyph(&font::ui(), ch), "missing proportional glyph U+{:04X} ({ch})", ch as u32);
                    assert!(f.has_glyph(&font::mono(), ch), "missing monospace glyph U+{:04X} ({ch})", ch as u32);
                }
            });
        });
        out.textures_delta.clear();

        // Secondary ink used for Settings descriptions, subtitles, and rail navigation must pass WCAG AA (>= 4.5:1).
        for t in [&WireframeTheme::DARK, &WireframeTheme::LIGHT] {
            for bg in [t.bg_canvas, t.bg_panel, t.bg_hover, t.bg_input] {
                let ratio = contrast(rgba(t.ink_secondary), rgba(bg));
                assert!(ratio >= 4.5, "ink_secondary contrast {ratio:.2} < 4.5:1 over {bg:?}");
            }
        }
    }

    #[test]
    fn trk_ui_size_tokens_are_whole_and_match_standard_metrics() {
        for val in [
            size::TOP_BAR,
            size::TOOLBAR,
            size::SCRUBBER,
            size::FLEET_STRIP,
            size::TABLE_HEADER,
            size::TABLE_ROW,
            size::TREE_ROW,
            size::PLOT_HEADER,
            size::GUTTER_LEFT,
            size::GUTTER_BOTTOM,
            size::GUTTER_RIGHT,
            size::COLOR_BAR,
            size::PAD,
        ] {
            assert_eq!(val.fract(), 0.0, "size token {val} must be an integer logical point");
        }
        let std_m = Metrics::for_viewport(1280.0);
        assert_eq!(std_m.top_bar, size::TOP_BAR);
        assert_eq!(std_m.footer, 25.0);
    }
}
