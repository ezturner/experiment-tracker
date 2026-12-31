//! The browser's side: one canvas over the whole page, the address bar as state.

use crate::{
    app::{App, Launch},
    graphics,
};
use eframe::{
    egui::{Event, Key},
    wasm_bindgen::{JsCast as _, JsValue},
};
use trk_viz_data::Client;
use trk_viz_scene::Link;

pub fn start() {
    console_error_panic_hook::set_once();
    wasm_bindgen_futures::spawn_local(async {
        if let Err(e) = run().await {
            let text = e.as_string().unwrap_or_else(|| format!("{e:?}"));
            web_sys::console::error_1(&e);
            say(&format!("trk cannot start: {text}"));
        }
    });
}

/// Before there is a canvas to draw on, or when there never will be.
fn say(text: &str) {
    let status = web_sys::window().and_then(|w| w.document()).and_then(|d| d.get_element_by_id("status"));
    if let Some(s) = status {
        s.set_text_content(Some(text));
    }
}

async fn run() -> Result<(), JsValue> {
    let window = web_sys::window().ok_or("no window")?;
    let document = window.document().ok_or("no document")?;
    let canvas = document.get_element_by_id("trk").ok_or("no canvas")?.dyn_into::<web_sys::HtmlCanvasElement>()?;
    let location = window.location();
    let query = location.search()?;
    let link = Link::parse(&query);
    // Another server for development; otherwise the page's own.
    let param = |name: &str| web_sys::UrlSearchParams::new_with_str(&query).ok().and_then(|p| p.get(name));
    let base = param("server").unwrap_or_default();
    let token = window.local_storage()?.and_then(|s| s.get_item("trk_token").ok().flatten());

    let gl = link.webgl || !has_webgpu(&window).await;
    let page = format!("{}{}", location.origin()?, location.pathname()?);
    let kept: String = param("server").map(|s| format!("&server={s}")).unwrap_or_default();
    let launch = Launch {
        client: Box::new(move |ctx| Client::http(&base, token, move || ctx.request_repaint())),
        direct: false,
        provenance: param("provenance").as_deref() == Some("1"),
        link,
        copy: Box::new(move |l| format!("{page}?{}", l.write())),
        visit: Box::new(move |link| {
            // Replaced, not pushed: Back leaves the page instead of undoing every zoom.
            let history = web_sys::window().and_then(|w| w.history().ok());
            if let Some(h) = history {
                let _ = h.replace_state_with_url(&JsValue::NULL, "", Some(&format!("?{link}{kept}")));
            }
        }),
    };
    let options = eframe::WebOptions {
        wgpu_options: graphics(gl),
        dithering: false,
        // The browser's own shortcuts for these would take over the page.
        should_prevent_default: Box::new(|e| match e {
            Event::Key { key, modifiers, .. } => {
                matches!(key, Key::Tab | Key::Slash | Key::Backspace | Key::Space | Key::ArrowDown | Key::ArrowUp)
                    || (modifiers.command && *key == Key::K)
            }
            _ => false,
        }),
        ..eframe::WebOptions::default()
    };
    eframe::WebRunner::new().start(canvas, options, Box::new(|cc| Ok(Box::new(App::new(cc, launch)?)))).await?;
    if let Some(s) = document.get_element_by_id("status") {
        s.remove();
    }
    Ok(())
}

/// Whether asking for WebGPU would get a device. `navigator.gpu` can exist without any adapter.
async fn has_webgpu(window: &web_sys::Window) -> bool {
    let get = |of: &JsValue, name: &str| {
        js_sys::Reflect::get(of, &name.into()).ok().filter(|v| !v.is_undefined() && !v.is_null())
    };
    let Some(gpu) = get(&window.navigator(), "gpu") else { return false };
    let Some(request) = get(&gpu, "requestAdapter").and_then(|f| f.dyn_into::<js_sys::Function>().ok()) else {
        return false;
    };
    let Ok(promise) = request.call0(&gpu).map(js_sys::Promise::from) else { return false };
    matches!(wasm_bindgen_futures::JsFuture::from(promise).await, Ok(a) if !a.is_null() && !a.is_undefined())
}
