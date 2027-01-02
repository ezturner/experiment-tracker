//! trk's UI: one codebase for the desktop and the browser.

#![cfg_attr(all(windows, not(debug_assertions)), windows_subsystem = "windows")]

mod app;
mod artifacts;
mod brush;
mod chrome;
mod compare;
mod dock;
mod evals;
#[cfg(not(target_arch = "wasm32"))]
mod files;
mod gpu;
#[cfg(all(test, not(target_arch = "wasm32")))]
mod headless;
mod icons;
mod ledger;
mod logs;
mod paint;
mod plot;
mod rollouts;
mod routing;
mod run;
mod runs;
mod settings;
mod sql;
mod tables;
mod theme;
mod traces;
#[cfg(target_arch = "wasm32")]
mod web;

use eframe::egui_wgpu::{WgpuConfiguration, WgpuSetup, WgpuSetupCreateNew, wgpu};
use std::sync::Arc;

/// `gl` leaves only the backend without compute shaders.
fn graphics(gl: bool) -> WgpuConfiguration {
    let mut setup = WgpuSetupCreateNew::without_display_handle();
    if gl {
        setup.instance_descriptor.backends = wgpu::Backends::GL;
    }
    setup.device_descriptor = Arc::new(gpu::device);
    WgpuConfiguration { wgpu_setup: WgpuSetup::CreateNew(setup), ..WgpuConfiguration::default() }
}

#[cfg(target_arch = "wasm32")]
fn main() {
    web::start();
}

#[cfg(not(target_arch = "wasm32"))]
fn main() -> eframe::Result {
    native::main()
}

#[cfg(not(target_arch = "wasm32"))]
mod native {
    use super::graphics;
    use crate::{
        app::{App, Launch},
        files,
    };
    use clap::Parser;
    use std::path::PathBuf;
    use trk_viz_data::Client;
    use trk_viz_scene::Link;

    /// trk's desktop UI.
    #[derive(Parser)]
    #[command(version)]
    struct Args {
        /// Server to read from.
        #[arg(long, env = "TRK_SERVER", default_value = "http://127.0.0.1:8080", conflicts_with = "dir")]
        server: String,
        /// Token of a server that asks for one.
        #[arg(long, env = "TRK_TOKEN", hide_env_values = true)]
        token: Option<String>,
        /// Read a data directory directly, without any server.
        #[arg(long, value_name = "DIR", hide = cfg!(not(feature = "directory")))]
        dir: Option<PathBuf>,
        /// runs, run, routing, compare, traces, rollouts or evals
        #[arg(long)]
        screen: Option<String>,
        #[arg(long)]
        project: Option<String>,
        #[arg(long)]
        run: Option<String>,
        /// Any other part of a link, as in `view=all&band=ranks&theme=light`.
        #[arg(long, value_name = "QUERY")]
        link: Option<String>,
        /// Use OpenGL, which has no compute shaders, to see the fallback.
        #[arg(long)]
        gl: bool,
    }

    pub fn main() -> eframe::Result {
        let filter = tracing_subscriber::EnvFilter::try_from_default_env()
            .unwrap_or_else(|_| "warn,wgpu_hal=error,wgpu_core=error,egui_winit=error".into());
        tracing_subscriber::fmt().with_env_filter(filter).with_writer(std::io::stderr).init();
        let args = Args::parse();
        // The page after `?`, wherever the link came from.
        let query = args.link.as_deref().map_or("", |l| l.split_once('?').map_or(l, |(_, q)| q));
        let mut link = Link::parse(query);
        let flags = Link::parse(&args.screen.map(|s| format!("screen={s}")).unwrap_or_default());
        link.screen = flags.screen.or(link.screen);
        link.project = args.project.or(link.project);
        link.run = args.run.or(link.run);

        // Before the window opens, so a wrong path fails in the terminal it was typed in.
        let (dir, server, token) = (args.dir.clone(), args.server.trim_end_matches('/').to_owned(), args.token);
        if let Some(d) = &dir
            && let Err(e) = Client::<trk_viz_scene::session::Tag>::open(d, || ())
        {
            eprintln!("cannot open {}: {e}", d.display());
            std::process::exit(1);
        }
        let base = match &dir {
            Some(d) => format!("trk-ui --dir '{}' --link '", d.display()),
            None => format!("{server}/?"),
        };
        let quote = if dir.is_some() { "'" } else { "" };
        let gl = args.gl || link.webgl;
        // A token must not end up in a browser's history, so a server that wants one gets no page opened.
        let site = (dir.is_none() && token.is_none()).then(|| server.clone());
        let data_dir = dir.as_ref().map(|d| d.display().to_string());
        let launch = Launch {
            direct: dir.is_some(),
            data_dir,
            client: Box::new(move |ctx| {
                let wake = move || ctx.request_repaint();
                match &dir {
                    Some(d) => Client::open(d, wake).unwrap_or_else(|e| panic!("cannot open {}: {e}", d.display())),
                    None => Client::http(&server, token, wake),
                }
            }),
            provenance: query.split('&').any(|p| p == "provenance=1"),
            link,
            copy: Box::new(move |l| format!("{base}{}{quote}", l.write())),
            visit: Box::new(|_| ()),
            page: Box::new(move |path| site.as_ref().is_some_and(|s| files::browse(&format!("{s}{path}")))),
            save: Box::new(files::save),
        };
        let options = eframe::NativeOptions {
            viewport: eframe::egui::ViewportBuilder::default()
                .with_title("trk")
                .with_app_id("trk")
                .with_inner_size([1440.0, 900.0])
                .with_min_inner_size([960.0, 600.0]),
            renderer: eframe::Renderer::Wgpu,
            wgpu_options: graphics(gl),
            // Flat colors stay exactly the ones asked for.
            dithering: false,
            ..eframe::NativeOptions::default()
        };
        eframe::run_native("trk", options, Box::new(|cc| Ok(Box::new(App::new(cc, launch)?))))
    }
}
