use std::path::PathBuf;
use std::sync::mpsc;
use std::time::Duration;

use eframe::egui;
use eframe::egui::{Color32, CornerRadius, Frame, Margin, Pos2, Rect, RichText, Stroke, Vec2};
use ridm_core::{DownloadId, DownloadJobSnapshot, DownloadManager, DownloadStatus};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CategoryFilter {
    All,
    Active,
    Paused,
    Completed,
    Failed,
}

impl CategoryFilter {
    fn label(self) -> &'static str {
        match self {
            Self::All => "All Downloads",
            Self::Active => "Active",
            Self::Paused => "Paused",
            Self::Completed => "Completed",
            Self::Failed => "Failed / Cancelled",
        }
    }

    fn matches(self, status: &DownloadStatus) -> bool {
        match self {
            Self::All => true,
            Self::Active => status.is_active(),
            Self::Paused => matches!(status, DownloadStatus::Paused),
            Self::Completed => matches!(status, DownloadStatus::Completed),
            Self::Failed => matches!(status, DownloadStatus::Failed(_) | DownloadStatus::Cancelled),
        }
    }
}

struct AddDialogState {
    open: bool,
    url: String,
    save_dir: String,
    file_name_override: String,
    max_connections: usize,
    error_message: Option<String>,
    folder_rx: Option<mpsc::Receiver<Option<PathBuf>>>,
}

pub struct RidmApp {
    manager: DownloadManager,
    default_save_dir: PathBuf,
    selected_id: Option<DownloadId>,
    filter: CategoryFilter,
    add_dialog: AddDialogState,
    status_banner: Option<String>,
}

impl RidmApp {
    pub fn new(manager: DownloadManager, default_save_dir: PathBuf) -> Self {
        Self {
            manager,
            selected_id: None,
            filter: CategoryFilter::All,
            add_dialog: AddDialogState {
                open: false,
                url: String::new(),
                save_dir: default_save_dir.to_string_lossy().into_owned(),
                file_name_override: String::new(),
                max_connections: 8,
                error_message: None,
                folder_rx: None,
            },
            default_save_dir,
            status_banner: None,
        }
    }

    fn open_add_dialog(&mut self) {
        self.add_dialog.open = true;
        self.add_dialog.url.clear();
        self.add_dialog.file_name_override.clear();
        self.add_dialog.save_dir = self.default_save_dir.to_string_lossy().into_owned();
        self.add_dialog.error_message = None;
    }

    fn render_toolbar(&mut self, ui: &mut egui::Ui, snapshots: &[DownloadJobSnapshot]) {
        let selected_snap = self
            .selected_id
            .and_then(|id| snapshots.iter().find(|s| s.id == id));

        let total_speed: u64 = snapshots
            .iter()
            .filter(|s| s.status == DownloadStatus::Downloading)
            .map(|s| s.speed_bps)
            .sum();

        egui::Panel::top("top_toolbar")
            .frame(
                Frame::new()
                    .fill(ui.visuals().window_fill())
                    .inner_margin(Margin::symmetric(10, 8)),
            )
            .show(ui, |ui| {
                ui.horizontal(|ui| {
                    if ui
                        .button(RichText::new("+ Add URL").strong())
                        .clicked()
                    {
                        self.open_add_dialog();
                    }

                    ui.separator();

                    let can_resume = selected_snap
                        .map(|s| matches!(s.status, DownloadStatus::Paused | DownloadStatus::Failed(_)))
                        .unwrap_or(false);
                    if ui
                        .add_enabled(can_resume, egui::Button::new("Resume"))
                        .clicked()
                    {
                        if let Some(id) = self.selected_id {
                            if let Err(err) = self.manager.resume(id) {
                                self.status_banner = Some(err.to_string());
                            }
                        }
                    }

                    let can_pause = selected_snap
                        .map(|s| s.status.is_active())
                        .unwrap_or(false);
                    if ui
                        .add_enabled(can_pause, egui::Button::new("Pause"))
                        .clicked()
                    {
                        if let Some(id) = self.selected_id {
                            if let Err(err) = self.manager.pause(id) {
                                self.status_banner = Some(err.to_string());
                            }
                        }
                    }

                    let can_cancel = selected_snap
                        .map(|s| {
                            s.status.is_active()
                                || matches!(s.status, DownloadStatus::Paused | DownloadStatus::Failed(_))
                        })
                        .unwrap_or(false);
                    if ui
                        .add_enabled(can_cancel, egui::Button::new("Cancel"))
                        .clicked()
                    {
                        if let Some(id) = self.selected_id {
                            if let Err(err) = self.manager.cancel(id) {
                                self.status_banner = Some(err.to_string());
                            }
                        }
                    }

                    let has_selection = selected_snap.is_some();
                    if ui
                        .add_enabled(has_selection, egui::Button::new("Remove"))
                        .clicked()
                    {
                        if let Some(id) = self.selected_id {
                            if let Err(err) = self.manager.remove(id) {
                                self.status_banner = Some(err.to_string());
                            } else {
                                self.selected_id = None;
                            }
                        }
                    }

                    if ui
                        .add_enabled(has_selection, egui::Button::new("Open Folder"))
                        .clicked()
                    {
                        if let Some(snap) = selected_snap {
                            if let Err(err) = open::that(&snap.save_dir) {
                                self.status_banner = Some(format!("Could not open folder: {err}"));
                            }
                        }
                    }

                    ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                        let speed_color = if total_speed > 0 {
                            Color32::from_rgb(80, 210, 140)
                        } else {
                            ui.visuals().weak_text_color()
                        };
                        ui.label(
                            RichText::new(format!("Total Speed: {}", format_speed(total_speed)))
                                .color(speed_color)
                                .monospace(),
                        );
                    });
                });

                let mut dismiss_banner = false;
                if let Some(msg) = &self.status_banner {
                    ui.add_space(4.0);
                    ui.horizontal(|ui| {
                        ui.colored_label(Color32::from_rgb(240, 110, 100), msg);
                        if ui.small_button("Dismiss").clicked() {
                            dismiss_banner = true;
                        }
                    });
                }
                if dismiss_banner {
                    self.status_banner = None;
                }
            });
    }

    fn render_sidebar(&mut self, ui: &mut egui::Ui, snapshots: &[DownloadJobSnapshot]) {
        egui::Panel::left("category_sidebar")
            .resizable(true)
            .default_size(175.0)
            .size_range(140.0..=250.0)
            .show(ui, |ui| {
                ui.add_space(6.0);
                ui.label(RichText::new("Categories").strong());
                ui.separator();

                let categories = [
                    CategoryFilter::All,
                    CategoryFilter::Active,
                    CategoryFilter::Paused,
                    CategoryFilter::Completed,
                    CategoryFilter::Failed,
                ];

                for cat in categories {
                    let count = snapshots.iter().filter(|s| cat.matches(&s.status)).count();
                    let label = format!("{} ({count})", cat.label());
                    if ui.selectable_label(self.filter == cat, label).clicked() {
                        self.filter = cat;
                    }
                }
            });
    }

    fn render_inspector(&self, ui: &mut egui::Ui, snapshots: &[DownloadJobSnapshot]) {
        let selected_snap = self
            .selected_id
            .and_then(|id| snapshots.iter().find(|s| s.id == id));

        egui::Panel::bottom("segment_inspector")
            .resizable(true)
            .default_size(190.0)
            .size_range(130.0..=340.0)
            .show(ui, |ui| {
                ui.add_space(4.0);
                let Some(snap) = selected_snap else {
                    ui.vertical_centered(|ui| {
                        ui.add_space(24.0);
                        ui.label(
                            RichText::new("Select a download above to inspect live segments and byte ranges.")
                                .weak(),
                        );
                    });
                    return;
                };

                ui.horizontal(|ui| {
                    ui.label(RichText::new(&snap.file_name).strong());
                    ui.separator();
                    let mode_label = if snap.supports_ranges {
                        format!("Multi-Segment HTTP 206 ({} segments)", snap.segments.len())
                    } else {
                        "Single-Stream (Server omits Range support)".to_string()
                    };
                    ui.label(RichText::new(mode_label).weak());
                    ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                        let eta_text = snap
                            .eta_seconds()
                            .map(format_duration)
                            .unwrap_or_else(|| "--".to_string());
                        ui.label(
                            RichText::new(format!(
                                "Speed: {}  |  ETA: {}",
                                format_speed(snap.speed_bps),
                                eta_text
                            ))
                            .monospace(),
                        );
                    });
                });

                ui.label(
                    RichText::new(format!("URL: {}  ->  {}", snap.url, snap.final_path().display()))
                        .small()
                        .weak(),
                );

                ui.add_space(6.0);
                render_segment_byte_map(ui, snap);
                ui.add_space(6.0);

                egui::ScrollArea::vertical()
                    .auto_shrink([false, false])
                    .show(ui, |ui| {
                        if snap.segments.is_empty() {
                            ui.label(RichText::new("Waiting for segment allocation...").weak());
                            return;
                        }
                        egui::Grid::new("segment_detail_grid")
                            .striped(true)
                            .num_columns(5)
                            .spacing([14.0, 4.0])
                            .show(ui, |ui| {
                                ui.label(RichText::new("Segment").strong());
                                ui.label(RichText::new("Byte Range").strong());
                                ui.label(RichText::new("Downloaded").strong());
                                ui.label(RichText::new("Size").strong());
                                ui.label(RichText::new("State").strong());
                                ui.end_row();

                                for seg in &snap.segments {
                                    ui.label(format!("#{}", seg.id + 1));
                                    ui.label(
                                        RichText::new(format!("{} .. {}", seg.start, seg.end))
                                            .monospace()
                                            .small(),
                                    );
                                    ui.label(format_bytes(seg.downloaded_bytes()));
                                    ui.label(format_bytes(seg.total_bytes()));
                                    let (state_txt, state_col) = if seg.current >= seg.end && seg.end > seg.start {
                                        ("Done", Color32::from_rgb(90, 200, 130))
                                    } else if seg.active {
                                        ("Downloading", Color32::from_rgb(90, 175, 250))
                                    } else {
                                        ("Idle", ui.visuals().weak_text_color())
                                    };
                                    ui.colored_label(state_col, state_txt);
                                    ui.end_row();
                                }
                            });
                    });
            });
    }

    fn render_queue(&mut self, ui: &mut egui::Ui, snapshots: &[DownloadJobSnapshot]) {
        egui::CentralPanel::default().show(ui, |ui| {
            let filtered: Vec<&DownloadJobSnapshot> = snapshots
                .iter()
                .filter(|s| self.filter.matches(&s.status))
                .collect();

            if filtered.is_empty() {
                ui.vertical_centered(|ui| {
                    ui.add_space(80.0);
                    ui.heading("R-IDM Queue is Empty");
                    ui.add_space(6.0);
                    ui.label("Click '+ Add URL' in the toolbar to start a multi-segment download.");
                });
                return;
            }

            egui::ScrollArea::vertical()
                .auto_shrink([false, false])
                .show(ui, |ui| {
                    for snap in filtered {
                        let is_selected = self.selected_id == Some(snap.id);
                        let row_bg = if is_selected {
                            Color32::from_rgb(38, 52, 72)
                        } else {
                            Color32::from_rgb(28, 30, 36)
                        };
                        let border_col = if is_selected {
                            Color32::from_rgb(90, 160, 240)
                        } else {
                            Color32::from_rgb(50, 54, 64)
                        };

                        let resp = Frame::new()
                            .fill(row_bg)
                            .stroke(Stroke::new(1.0, border_col))
                            .corner_radius(CornerRadius::same(5))
                            .inner_margin(Margin::symmetric(10, 8))
                            .outer_margin(Margin::symmetric(0, 3))
                            .show(ui, |ui| {
                                ui.horizontal(|ui| {
                                    let display_name = if snap.file_name.is_empty() {
                                        snap.url.as_str()
                                    } else {
                                        snap.file_name.as_str()
                                    };
                                    ui.label(RichText::new(display_name).strong());

                                    ui.with_layout(
                                        egui::Layout::right_to_left(egui::Align::Center),
                                        |ui| {
                                            let (status_str, status_col) = status_badge(&snap.status);
                                            ui.colored_label(status_col, RichText::new(status_str).strong());
                                        },
                                    );
                                });

                                ui.add_space(4.0);

                                let progress = snap.progress_fraction().unwrap_or(0.0);
                                let size_text = match snap.total_size {
                                    Some(total) => format!(
                                        "{} / {} ({:.1}%)",
                                        format_bytes(snap.downloaded_bytes),
                                        format_bytes(total),
                                        progress * 100.0
                                    ),
                                    None => format!("{} / Unknown", format_bytes(snap.downloaded_bytes)),
                                };

                                ui.add(
                                    egui::ProgressBar::new(progress)
                                        .text(size_text)
                                        .desired_height(16.0),
                                );

                                ui.add_space(4.0);
                                ui.horizontal(|ui| {
                                    ui.label(
                                        RichText::new(format!("Speed: {}", format_speed(snap.speed_bps)))
                                            .small()
                                            .monospace(),
                                    );
                                    ui.separator();
                                    let eta = snap
                                        .eta_seconds()
                                        .map(format_duration)
                                        .unwrap_or_else(|| "--".to_string());
                                    ui.label(RichText::new(format!("ETA: {eta}")).small().monospace());
                                    ui.separator();
                                    ui.label(
                                        RichText::new(format!(
                                            "Segments: {} (max {})",
                                            snap.segments.len(),
                                            snap.max_connections
                                        ))
                                        .small()
                                        .weak(),
                                    );
                                });
                            });

                        // Make the entire card clickable to select the download job.
                        if resp.response.interact(egui::Sense::click()).clicked() {
                            self.selected_id = Some(snap.id);
                        }
                    }
                });
        });
    }

    fn render_add_dialog(&mut self, ui: &mut egui::Ui) {
        if let Some(rx) = &self.add_dialog.folder_rx {
            if let Ok(picked) = rx.try_recv() {
                if let Some(path) = picked {
                    self.add_dialog.save_dir = path.to_string_lossy().into_owned();
                }
                self.add_dialog.folder_rx = None;
            }
        }

        if !self.add_dialog.open {
            return;
        }

        let mut keep_open = self.add_dialog.open;
        let mut trigger_start = false;
        let mut trigger_cancel = false;

        egui::Window::new("Add New Download")
            .open(&mut keep_open)
            .collapsible(false)
            .resizable(false)
            .default_width(480.0)
            .show(ui.ctx(), |ui| {
                ui.label("HTTP / HTTPS URL:");
                ui.add(
                    egui::TextEdit::singleline(&mut self.add_dialog.url)
                        .hint_text("https://example.com/file.zip")
                        .desired_width(f32::INFINITY),
                );

                ui.add_space(6.0);
                ui.label("Save Folder:");
                ui.horizontal(|ui| {
                    ui.add(
                        egui::TextEdit::singleline(&mut self.add_dialog.save_dir)
                            .desired_width(355.0),
                    );
                    if ui.button("Browse...").clicked() && self.add_dialog.folder_rx.is_none() {
                        let (tx, rx) = mpsc::channel();
                        let ctx = ui.ctx().clone();
                        let initial = PathBuf::from(&self.add_dialog.save_dir);
                        // We run the native folder picker on a dedicated thread so it never stalls egui.
                        std::thread::spawn(move || {
                            let picked = rfd::FileDialog::new().set_directory(initial).pick_folder();
                            let _ = tx.send(picked);
                            ctx.request_repaint();
                        });
                        self.add_dialog.folder_rx = Some(rx);
                    }
                });

                ui.add_space(6.0);
                ui.label("Filename Override (optional):");
                ui.add(
                    egui::TextEdit::singleline(&mut self.add_dialog.file_name_override)
                        .hint_text("Leave blank to detect from server headers or URL")
                        .desired_width(f32::INFINITY),
                );

                ui.add_space(6.0);
                ui.add(
                    egui::Slider::new(&mut self.add_dialog.max_connections, 1..=16)
                        .text("Max Connections"),
                );

                if let Some(err) = &self.add_dialog.error_message {
                    ui.add_space(4.0);
                    ui.colored_label(Color32::from_rgb(240, 110, 100), err);
                }

                ui.add_space(10.0);
                ui.horizontal(|ui| {
                    if ui.button(RichText::new("Start Download").strong()).clicked() {
                        trigger_start = true;
                    }
                    if ui.button("Cancel").clicked() {
                        trigger_cancel = true;
                    }
                });
            });

        if trigger_cancel {
            keep_open = false;
        }

        if trigger_start {
            let save_dir = PathBuf::from(self.add_dialog.save_dir.trim());
            let preferred_name = {
                let trimmed = self.add_dialog.file_name_override.trim();
                if trimmed.is_empty() {
                    None
                } else {
                    Some(trimmed.to_string())
                }
            };

            match self.manager.add_download(
                self.add_dialog.url.clone(),
                save_dir,
                preferred_name,
                Some(self.add_dialog.max_connections),
            ) {
                Ok(new_id) => {
                    self.selected_id = Some(new_id);
                    keep_open = false;
                }
                Err(err) => {
                    self.add_dialog.error_message = Some(err.to_string());
                }
            }
        }

        self.add_dialog.open = keep_open;
    }
}

impl eframe::App for RidmApp {
    fn ui(&mut self, ui: &mut egui::Ui, _frame: &mut eframe::Frame) {
        let snapshots = self.manager.snapshots();

        if snapshots.iter().any(|s| s.status.is_active()) {
            ui.ctx().request_repaint_after(Duration::from_millis(100));
        }

        self.render_toolbar(ui, &snapshots);
        self.render_sidebar(ui, &snapshots);
        self.render_inspector(ui, &snapshots);
        // CentralPanel must always be added after top/left/bottom panels.
        self.render_queue(ui, &snapshots);
        self.render_add_dialog(ui);
    }
}

/// Draws a live horizontal byte-map showing each segment's assigned span and completed fill.
fn render_segment_byte_map(ui: &mut egui::Ui, snap: &DownloadJobSnapshot) {
    let avail_width = ui.available_width().max(120.0);
    let bar_height = 22.0;
    let (response, painter) =
        ui.allocate_painter(Vec2::new(avail_width, bar_height), egui::Sense::hover());
    let rect = response.rect;

    painter.rect_filled(rect, CornerRadius::same(3), Color32::from_rgb(24, 28, 36));
    painter.rect_stroke(
        rect,
        CornerRadius::same(3),
        Stroke::new(1.0, Color32::from_rgb(65, 72, 86)),
        egui::StrokeKind::Inside,
    );

    let Some(total) = snap.total_size else {
        return;
    };
    if total == 0 || snap.segments.is_empty() {
        return;
    }

    let width = rect.width();
    let total_f = total as f32;

    for seg in &snap.segments {
        let x0 = rect.left() + (seg.start as f32 / total_f) * width;
        let x_curr = rect.left() + (seg.current.min(seg.end) as f32 / total_f) * width;
        let x1 = rect.left() + (seg.end as f32 / total_f) * width;

        if x_curr > x0 {
            let filled_rect = Rect::from_min_max(
                Pos2::new(x0, rect.top() + 2.0),
                Pos2::new(x_curr, rect.bottom() - 2.0),
            );
            let fill_color = if seg.active {
                Color32::from_rgb(55, 175, 245)
            } else if seg.current >= seg.end {
                Color32::from_rgb(70, 195, 125)
            } else {
                Color32::from_rgb(215, 165, 65)
            };
            painter.rect_filled(filled_rect, CornerRadius::ZERO, fill_color);
        }

        // Draw subtle segment boundary ticks so dynamic work-stealing splits are visible.
        if seg.start > 0 && x0 < rect.right() {
            painter.line_segment(
                [Pos2::new(x0, rect.top() + 1.0), Pos2::new(x0, rect.bottom() - 1.0)],
                Stroke::new(1.0, Color32::from_rgb(15, 18, 22)),
            );
        }
        let _ = x1;
    }
}

fn status_badge(status: &DownloadStatus) -> (String, Color32) {
    match status {
        DownloadStatus::Queued => ("Queued".to_string(), Color32::from_rgb(170, 175, 190)),
        DownloadStatus::Probing => ("Probing...".to_string(), Color32::from_rgb(235, 195, 85)),
        DownloadStatus::Downloading => ("Downloading".to_string(), Color32::from_rgb(80, 180, 250)),
        DownloadStatus::Paused => ("Paused".to_string(), Color32::from_rgb(230, 175, 70)),
        DownloadStatus::Completed => ("Completed".to_string(), Color32::from_rgb(85, 205, 130)),
        DownloadStatus::Failed(err) => (format!("Failed: {err}"), Color32::from_rgb(240, 100, 95)),
        DownloadStatus::Cancelled => ("Cancelled".to_string(), Color32::from_rgb(150, 150, 160)),
    }
}

fn format_bytes(bytes: u64) -> String {
    const KIB: f64 = 1024.0;
    const MIB: f64 = KIB * 1024.0;
    const GIB: f64 = MIB * 1024.0;
    let b = bytes as f64;
    if b >= GIB {
        format!("{:.2} GiB", b / GIB)
    } else if b >= MIB {
        format!("{:.2} MiB", b / MIB)
    } else if b >= KIB {
        format!("{:.1} KiB", b / KIB)
    } else {
        format!("{bytes} B")
    }
}

fn format_speed(bps: u64) -> String {
    format!("{}/s", format_bytes(bps))
}

fn format_duration(secs: u64) -> String {
    let h = secs / 3600;
    let m = (secs % 3600) / 60;
    let s = secs % 60;
    if h > 0 {
        format!("{h}h {m:02}m {s:02}s")
    } else if m > 0 {
        format!("{m}m {s:02}s")
    } else {
        format!("{s}s")
    }
}
