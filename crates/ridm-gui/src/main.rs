#![cfg_attr(not(debug_assertions), windows_subsystem = "windows")]

mod app;

use std::path::PathBuf;

use directories::UserDirs;
use eframe::egui;
use ridm_core::{DownloadConfig, DownloadManager};

use crate::app::RidmApp;

fn main() -> eframe::Result {
    // We own a multi-threaded tokio runtime explicitly on main so background
    // download tasks outlive individual egui frames cleanly.
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .thread_name("ridm-worker")
        .build()
        .expect("Failed to initialize tokio runtime");

    let manager = DownloadManager::new(runtime.handle().clone(), DownloadConfig::default())
        .expect("Failed to initialize R-IDM DownloadManager");

    let default_save_dir = UserDirs::new()
        .and_then(|u| u.download_dir().map(PathBuf::from))
        .unwrap_or_else(|| PathBuf::from("."));

    let mut viewport = egui::ViewportBuilder::default()
        .with_inner_size([980.0, 640.0])
        .with_min_inner_size([760.0, 480.0]);

    // We embed a 64x64 RGBA PNG directly in the binary so the window/taskbar
    // shows our app icon without external asset files, falling back cleanly
    // to the default icon if PNG decoding ever fails.
    if let Ok(icon) = eframe::icon_data::from_png_bytes(include_bytes!("../../../assets/icon.png")) {
        viewport = viewport.with_icon(std::sync::Arc::new(icon));
    }

    let options = eframe::NativeOptions {
        renderer: eframe::Renderer::Glow,
        viewport,
        ..Default::default()
    };

    let result = eframe::run_native(
        "R-IDM — Rust Internet Download Manager",
        options,
        Box::new(move |cc| {
            // Use a clean dark engineering theme with crisp corner radii.
            cc.egui_ctx.set_visuals(egui::Visuals::dark());
            Ok(Box::new(RidmApp::new(manager, default_save_dir)))
        }),
    );
    // Shut down active background tasks without blocking window exit on stalled sockets.
    runtime.shutdown_background();
    result
}
