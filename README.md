<p align="center">
  <img src="assets/logo.png" alt="R-IDM Logo" width="160" />
</p>

<h1 align="center">RustyIDM — Internet Download Manager build with RUST</h1>

RustyIDM is a multi-segment HTTP/HTTPS download manager written in pure Rust (`tokio` + `egui`/`eframe`). We built it to capture the core speed mechanism of classic IDM—dynamic byte-range splitting with work-stealing—inside a memory-safe, single-binary desktop application.

## Architecture

- **`crates/ridm-core`**: Async download engine (`tokio` + `reqwest`). Handles URL probing (`HEAD` with `Range: bytes=0-0` fallback), dynamic segment allocation, tail work-stealing when fast workers finish early, OS positional file writes (`seek_write` on Windows, `write_at` on Unix), and atomic `.ridm.json` sidecar checkpoints for pause/resume.
- **`crates/ridm-gui`**: Native desktop GUI (`eframe` / `egui` over `glow`). Renders the download queue, toolbar actions, category filters, Add URL dialog, and a live visual byte-map showing each segment's progress and dynamic splits in real time.

## Design Trade-offs

- **Windows SChannel (`native-tls`) over `rustls`/`aws-lc-rs`**: We chose `native-tls` so Windows builds link directly against SChannel without requiring CMake or NASM in the build environment. *Trade-off*: TLS behavior relies on the host OS TLS stack rather than a uniform bundled stack across platforms.
- **Atomic `.ridm.json` sidecar + queue index over embedded SQLite**: Storing per-download segment state in `.ridm.json` alongside `<file>.ridm.part` keeps resume metadata portable and avoids compiling a C SQLite dependency on MinGW. *Trade-off*: If your download folder has thousands of paused files, enumerating or cleaning sidecar files is slightly less tidy than a single database file.
- **Pure Rust `egui` (`glow`) over Tauri / WebView2**: Compiling to one native `ridm.exe` avoids shipping a web runtime or maintaining a separate TypeScript frontend. *Trade-off*: Custom table layouts and multi-window OS popups require more manual UI code than HTML/CSS.
- **Current v1 Scope**: Direct HTTP/HTTPS URLs are supported. Cookie-authenticated browser downloads and segmented video streams (HLS/DASH) will require a future Manifest V3 browser extension and playlist muxer.

## Building & Running

```powershell
# Run unit and integration tests (includes local HTTP range & work-stealing tests)
cargo test --workspace

# Build and launch the desktop GUI
cargo run -p ridm-gui --release
```
