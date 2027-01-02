//! The browser's side: one canvas over the whole page, the address bar as state.

use crate::{
    app::{App, Launch},
    graphics,
};
use eframe::{
    egui::{Event, Key},
    wasm_bindgen::{JsCast as _, JsValue},
};
use trk_viz_data::{Client, File};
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
    let site = base.clone();
    let kept: String = param("server").map(|s| format!("&server={s}")).unwrap_or_default();
    let launch = Launch {
        client: Box::new(move |ctx| {
            let client = Client::http(&base, token, {
                let ctx = ctx.clone();
                move || ctx.request_repaint()
            });
            // Pause SSE when the browser tab is hidden so background tabs never hold HTTP/1.1 sockets.
            if let Some(doc) = web_sys::window().and_then(|w| w.document()) {
                let pauser = client.watch_pauser();
                if doc.hidden() {
                    pauser(true);
                }
                let doc_clone = doc.clone();
                let ctx_wake = ctx.clone();
                let cb = wasm_bindgen::closure::Closure::<dyn FnMut()>::new(move || {
                    pauser(doc_clone.hidden());
                    ctx_wake.request_repaint();
                });
                let _ = doc.add_event_listener_with_callback("visibilitychange", cb.as_ref().unchecked_ref());
                cb.forget();
            }
            client
        }),
        direct: false,
        data_dir: None,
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
        page: Box::new(move |path| {
            let url = format!("{site}{path}");
            if path.starts_with("/auth/") {
                return web_sys::window().is_some_and(|w| {
                    let target = if path == "/auth/login" {
                        let loc = w.location();
                        let cur_path = loc.pathname().unwrap_or_else(|_| "/".into());
                        let cur_search = loc.search().unwrap_or_default();
                        let next = format!("{cur_path}{cur_search}");
                        let encoded = js_sys::encode_uri_component(&next).as_string().unwrap_or_else(|| "%2F".into());
                        format!("{url}?next={encoded}")
                    } else {
                        url
                    };
                    w.location().assign(&target).is_ok()
                });
            }
            // Nothing comes back when the browser blocks the tab.
            web_sys::window().and_then(|w| w.open_with_url_and_target(&url, "_blank").ok()).flatten().is_some()
        }),
        save: Box::new(|f| save(f).map_err(|e| e.as_string().unwrap_or_else(|| format!("{e:?}")))),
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

/// Hands a file to the browser's downloads.
fn save(f: &File) -> Result<String, JsValue> {
    let parts = js_sys::Array::of1(&js_sys::Uint8Array::from(f.bytes.as_slice()));
    let kind = web_sys::BlobPropertyBag::new();
    kind.set_type(f.mime);
    let blob = web_sys::Blob::new_with_u8_array_sequence_and_options(&parts, &kind)?;
    let url = web_sys::Url::create_object_url_with_blob(&blob)?;
    let document = web_sys::window().and_then(|w| w.document()).ok_or("no document")?;
    let link = document.create_element("a")?.dyn_into::<web_sys::HtmlAnchorElement>()?;
    link.set_href(&url);
    link.set_download(&f.name);
    link.click();
    // The download has its own hold on the data by now, but some browsers only take it a moment later.
    wasm_bindgen_futures::spawn_local(async move {
        let wait = js_sys::Promise::new(&mut |done, _| {
            if let Some(w) = web_sys::window() {
                let _ = w.set_timeout_with_callback_and_timeout_and_arguments_0(&done, 10_000);
            }
        });
        let _ = wasm_bindgen_futures::JsFuture::from(wait).await;
        let _ = web_sys::Url::revoke_object_url(&url);
    });
    Ok(format!("saved {}", f.name))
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
