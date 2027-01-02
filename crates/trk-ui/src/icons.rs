//! Scalable SVG icons vendored from Lucide (ISC), Tabler (MIT), and Phosphor (MIT).
//!
//! All three sets live under `crates/trk-ui/icons/{lucide,tabler,phosphor}/` so individual slots
//! can pick the clearest icon from any set. Icons are normalized to white strokes/fills once and
//! tinted dynamically by `egui`'s SVG loader (`egui_extras` / `resvg`) at the active OS DPI.

use crate::paint;
use eframe::egui::{Color32, Image, Rect, Ui, Vec2};
use std::sync::OnceLock;
use trk_viz_scene::link::Screen;

macro_rules! icon_asset {
    ($rel:literal) => {
        (concat!("bytes://icons/", $rel), include_str!(concat!("../icons/", $rel)))
    };
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[repr(usize)]
pub enum Icon {
    Runs = 0,
    Run = 1,
    Routing = 2,
    Compare = 3,
    Traces = 4,
    Rollouts = 5,
    Evals = 6,
    Sql = 7,
    Settings = 8,
    SidebarExpand = 9,
    SidebarCollapse = 10,
    Search = 11,
}

impl Icon {
    pub const ALL: [Self; 12] = [
        Self::Runs,
        Self::Run,
        Self::Routing,
        Self::Compare,
        Self::Traces,
        Self::Rollouts,
        Self::Evals,
        Self::Sql,
        Self::Settings,
        Self::SidebarExpand,
        Self::SidebarCollapse,
        Self::Search,
    ];

    pub const fn for_screen(screen: Screen) -> Self {
        match screen {
            Screen::Runs => Self::Runs,
            Screen::Run => Self::Run,
            Screen::Routing => Self::Routing,
            Screen::Compare => Self::Compare,
            Screen::Traces => Self::Traces,
            Screen::Rollouts => Self::Rollouts,
            Screen::Evals => Self::Evals,
        }
    }

    /// Single source of truth for each slot's cache URI and vendored SVG source.
    /// Swap any path to any SVG under `crates/trk-ui/icons/{lucide,tabler,phosphor}/`.
    const fn asset(self) -> (&'static str, &'static str) {
        match self {
            Self::Runs => icon_asset!("lucide/table-2.svg"),
            // Phosphor's chart-line is the clearest axes+curve glyph across the 3 vendored sets.
            Self::Run => icon_asset!("phosphor/chart-line.svg"),
            Self::Routing => icon_asset!("tabler/layout-grid.svg"),
            Self::Compare => icon_asset!("lucide/git-compare-arrows.svg"),
            Self::Traces => icon_asset!("lucide/flame.svg"),
            Self::Rollouts => icon_asset!("tabler/terminal-2.svg"),
            Self::Evals => icon_asset!("tabler/checklist.svg"),
            Self::Sql => icon_asset!("lucide/database.svg"),
            Self::Settings => icon_asset!("lucide/settings.svg"),
            Self::SidebarExpand => icon_asset!("lucide/panel-left-open.svg"),
            Self::SidebarCollapse => icon_asset!("lucide/panel-left-close.svg"),
            Self::Search => icon_asset!("lucide/search.svg"),
        }
    }

    const fn uri(self) -> &'static str {
        self.asset().0
    }

    const fn raw_svg(self) -> &'static str {
        self.asset().1
    }

    /// Cached white-normalized SVG bytes so `Image::tint` colors strokes and fills cleanly.
    fn white_bytes(self) -> &'static [u8] {
        static CACHE: [OnceLock<Vec<u8>>; Icon::ALL.len()] = [const { OnceLock::new() }; Icon::ALL.len()];
        CACHE[self as usize]
            .get_or_init(|| {
                self.raw_svg()
                    .replace("currentColor", "#FFFFFF")
                    .replace("stroke-width=\"2\"", "stroke-width=\"1.75\"")
                    .into_bytes()
            })
            .as_slice()
    }
}

/// Paints `icon` centered inside `rect` at logical `size_pt`, snapped to exact physical pixels.
pub fn paint(ui: &Ui, rect: Rect, icon: Icon, size_pt: f32, tint: Color32) {
    let ppp = ui.painter().pixels_per_point();
    let px = (size_pt * ppp).round().max(1.0);
    let snapped = px / ppp;
    let min = paint::snap(ui.painter(), rect.center() - Vec2::splat(snapped * 0.5));
    let box_rect = Rect::from_min_size(min, Vec2::splat(snapped));
    Image::from_bytes(icon.uri(), icon.white_bytes())
        .fit_to_exact_size(Vec2::splat(snapped))
        .tint(tint)
        .paint_at(ui, box_rect);
}

#[cfg(test)]
mod tests {
    use super::*;
    use eframe::egui::{self, ImageData, load::TexturePoll};
    use std::collections::{HashMap, HashSet};

    #[test]
    fn all_icons_have_unique_uris_and_valid_white_normalized_svg() {
        let mut uris = HashSet::new();
        for (i, icon) in Icon::ALL.iter().copied().enumerate() {
            assert_eq!(icon as usize, i, "discriminant mismatch for {icon:?}");
            assert!(uris.insert(icon.uri()), "duplicate URI {}", icon.uri());
            let svg = std::str::from_utf8(icon.white_bytes()).expect("UTF-8 SVG");
            assert!(svg.contains("<svg"), "{icon:?} missing <svg");
            assert!(svg.contains("viewBox="), "{icon:?} missing viewBox=");
            assert!(svg.contains("#FFFFFF"), "{icon:?} missing white normalization");
            assert!(!svg.contains("currentColor"), "{icon:?} still contains currentColor");
        }
        assert_eq!(Icon::for_screen(Screen::Compare).uri(), "bytes://icons/lucide/git-compare-arrows.svg");
    }

    #[test]
    fn resvg_rasterizes_every_icon_at_1x_and_2x_dpi_with_white_pixels() {
        let mut sizes_by_ppp: HashMap<u32, HashMap<Icon, [usize; 2]>> = HashMap::new();
        for ppp in [1.0_f32, 2.0_f32] {
            let ctx = egui::Context::default();
            egui_extras::install_image_loaders(&ctx);
            let mut raw = egui::RawInput::default();
            raw.viewports.entry(egui::ViewportId::ROOT).or_default().native_pixels_per_point = Some(ppp);
            let mut ids: HashMap<Icon, egui::TextureId> = HashMap::new();
            let mut out = ctx.run_ui(raw, |ui| {
                for icon in Icon::ALL {
                    let img = Image::from_bytes(icon.uri(), icon.white_bytes()).fit_to_exact_size(Vec2::splat(17.0));
                    let polled = img
                        .load_for_size(ui.ctx(), Vec2::splat(17.0))
                        .unwrap_or_else(|e| panic!("SVG load failed for {icon:?} at {ppp}x: {e}"));
                    match polled {
                        TexturePoll::Ready { texture } => {
                            assert!(
                                texture.size.x > 0.0 && texture.size.y > 0.0,
                                "empty raster for {icon:?} at {ppp}x: {:?}",
                                texture.size
                            );
                            ids.insert(icon, texture.id);
                        }
                        TexturePoll::Pending { .. } => {
                            panic!("expected synchronous rasterization for {icon:?} at {ppp}x");
                        }
                    }
                }
            });
            let mut per_icon = HashMap::new();
            let mut missing_white = Vec::new();
            for icon in Icon::ALL {
                let tid = ids[&icon];
                let deltas = out
                    .textures_delta
                    .set
                    .get(&tid)
                    .unwrap_or_else(|| panic!("missing texture delta for {icon:?} at {ppp}x"));
                let ImageData::Color(img) = &deltas[0].image;
                // ColorImage stores premultiplied Color32: white pixels have r == g == b == a > 0.
                let has_white = img.pixels().iter().any(|p| {
                    let [r, g, b, a] = p.to_srgba_unmultiplied();
                    a >= 64 && r >= 250 && g >= 250 && b >= 250
                });
                if !has_white {
                    missing_white.push(icon);
                }
                per_icon.insert(icon, img.resolution());
            }
            out.textures_delta.clear();
            assert!(missing_white.is_empty(), "icons at {ppp}x lack white pixels for tinting: {missing_white:?}");
            sizes_by_ppp.insert(ppp as u32, per_icon);
        }
        for icon in Icon::ALL {
            let [w1, h1] = sizes_by_ppp[&1][&icon];
            let [w2, h2] = sizes_by_ppp[&2][&icon];
            assert!(
                (w2 as f32 / w1 as f32 - 2.0).abs() < 0.1 && (h2 as f32 / h1 as f32 - 2.0).abs() < 0.1,
                "{icon:?} did not scale 2x across DPI: 1x=({w1}x{h1}), 2x=({w2}x{h2})"
            );
        }
    }
}
