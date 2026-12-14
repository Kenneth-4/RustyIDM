use std::fs::File;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant};

use reqwest::header::RANGE;
use reqwest::{Client, StatusCode};
use tokio::sync::{mpsc, watch};

use crate::probe::probe_url;
use crate::storage::{
    cleanup_partial_files, finalize_part_file, prepare_part_file, save_sidecar_atomic,
    write_all_at,
};
use crate::types::{DownloadConfig, DownloadJobSnapshot, DownloadStatus, SegmentSnapshot};

/// Control signal sent from `DownloadManager` to an active job coordinator.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ControlSignal {
    Run,
    Pause,
    Cancel,
}

/// Internal per-segment state protected by a short-lived synchronous mutex.
#[derive(Debug)]
struct SegmentBounds {
    id: usize,
    start: u64,
    current: u64,
    reserved_up_to: u64,
    end: u64,
    active: bool,
}

impl SegmentBounds {
    fn to_snapshot(&self) -> SegmentSnapshot {
        SegmentSnapshot {
            id: self.id,
            start: self.start,
            current: self.current,
            end: self.end,
            active: self.active,
        }
    }
}

/// Runs a download job (fresh or resumed) until it completes, pauses, cancels, or fails.
pub async fn run_download_job(
    client: Client,
    snapshot_lock: Arc<RwLock<DownloadJobSnapshot>>,
    config: DownloadConfig,
    mut control_rx: watch::Receiver<ControlSignal>,
    on_state_change: Option<Arc<dyn Fn() + Send + Sync>>,
) {
    let notify_change = || {
        if let Some(cb) = &on_state_change {
            cb();
        }
    };

    let (raw_url, preferred_name, is_existing_resume, existing_segments, max_conn) = {
        let mut snap = snapshot_lock.write().unwrap();
        snap.status = DownloadStatus::Probing;
        snap.speed_bps = 0;
        let has_valid_part = snap.part_path().exists() && !snap.segments.is_empty();
        (
            snap.url.clone(),
            Some(snap.file_name.clone()).filter(|s| !s.is_empty()),
            has_valid_part && snap.supports_ranges,
            snap.segments.clone(),
            snap.max_connections.max(1),
        )
    };
    notify_change();

    if *control_rx.borrow() == ControlSignal::Cancel {
        handle_cancel(&snapshot_lock);
        notify_change();
        return;
    }
    if *control_rx.borrow() == ControlSignal::Pause {
        handle_early_pause(&snapshot_lock);
        notify_change();
        return;
    }

    // Re-probe on resume as well so we catch expired CDN links or changed ETags
    // before writing mismatched bytes into an existing `.ridm.part` file.
    let probe = match probe_url(&client, &raw_url, preferred_name.as_deref()).await {
        Ok(info) => info,
        Err(err) => {
            let mut snap = snapshot_lock.write().unwrap();
            snap.status = DownloadStatus::Failed(format!("Probe failed: {err}"));
            snap.speed_bps = 0;
            notify_change();
            return;
        }
    };

    // Check whether existing segments from `.ridm.part` are still valid to resume.
    let can_resume_segments = {
        let snap = snapshot_lock.read().unwrap();
        let etag_matches = match (&snap.etag, &probe.etag) {
            (Some(old), Some(new)) => old == new,
            _ => true,
        };
        is_existing_resume
            && probe.supports_ranges
            && probe.total_size.is_some()
            && snap.total_size == probe.total_size
            && etag_matches
            && segments_tile_size(&existing_segments, probe.total_size.unwrap_or(0))
    };

    let (part_path, sidecar_path, final_path, total_size, supports_ranges, final_url) = {
        let mut snap = snapshot_lock.write().unwrap();
        snap.final_url = probe.final_url.clone();
        // Only overwrite file_name from probe if this is a fresh download;
        // keeping the original name on resume preserves `.ridm.part` continuity.
        if !can_resume_segments && snap.file_name.is_empty() {
            snap.file_name = probe.file_name.clone();
        }
        snap.total_size = probe.total_size;
        snap.supports_ranges = probe.supports_ranges;
        snap.etag = probe.etag.clone();
        snap.last_modified = probe.last_modified.clone();
        snap.status = DownloadStatus::Downloading;
        (
            snap.part_path(),
            snap.sidecar_path(),
            snap.final_path(),
            snap.total_size,
            snap.supports_ranges,
            snap.final_url.clone(),
        )
    };
    notify_change();

    // Handle zero-byte files cleanly without requesting invalid `bytes=0--1` ranges.
    if total_size == Some(0) {
        match prepare_part_file(&part_path, Some(0), false) {
            Ok(file) => drop(file),
            Err(err) => {
                set_failed(&snapshot_lock, format!("Disk error: {err}"));
                notify_change();
                return;
            }
        }
        match finalize_part_file(&part_path, &final_path, &sidecar_path) {
            Ok(actual_final) => {
                let mut snap = snapshot_lock.write().unwrap();
                if let Some(name) = actual_final.file_name().and_then(|n| n.to_str()) {
                    snap.file_name = name.to_string();
                }
                snap.status = DownloadStatus::Completed;
                snap.speed_bps = 0;
                snap.downloaded_bytes = 0;
            }
            Err(err) => {
                set_failed(&snapshot_lock, format!("Finalize failed: {err}"));
            }
        }
        notify_change();
        return;
    }

    let file = match prepare_part_file(&part_path, total_size, can_resume_segments) {
        Ok(f) => Arc::new(f),
        Err(err) => {
            set_failed(&snapshot_lock, format!("Failed to open part file: {err}"));
            notify_change();
            return;
        }
    };

    if supports_ranges {
        if let Some(total) = total_size {
            run_multi_segment(
                client,
                snapshot_lock,
                file,
                final_url,
                total,
                max_conn,
                config,
                can_resume_segments,
                existing_segments,
                control_rx,
                on_state_change,
            )
            .await;
            return;
        }
    }

    run_single_stream(
        client,
        snapshot_lock,
        file,
        final_url,
        total_size,
        control_rx,
        on_state_change,
    )
    .await;
}

#[allow(clippy::too_many_arguments)]
async fn run_multi_segment(
    client: Client,
    snapshot_lock: Arc<RwLock<DownloadJobSnapshot>>,
    file: Arc<File>,
    final_url: String,
    total_size: u64,
    max_connections: usize,
    config: DownloadConfig,
    can_resume: bool,
    existing_segments: Vec<SegmentSnapshot>,
    mut control_rx: watch::Receiver<ControlSignal>,
    on_state_change: Option<Arc<dyn Fn() + Send + Sync>>,
) {
    let initial_bounds: Vec<Arc<Mutex<SegmentBounds>>> = if can_resume {
        existing_segments
            .into_iter()
            .map(|s| {
                Arc::new(Mutex::new(SegmentBounds {
                    id: s.id,
                    start: s.start,
                    current: s.current.min(s.end),
                    reserved_up_to: s.current.min(s.end),
                    end: s.end,
                    active: false,
                }))
            })
            .collect()
    } else {
        partition_initial_segments(total_size, max_connections, config.min_split_size)
    };

    let mut next_seg_id = initial_bounds
        .iter()
        .map(|s| s.lock().unwrap().id)
        .max()
        .map(|id| id + 1)
        .unwrap_or(0);

    let segments = Arc::new(Mutex::new(initial_bounds));
    let bytes_counter = Arc::new(AtomicU64::new(0));
    let (done_tx, mut done_rx) = mpsc::unbounded_channel::<(usize, Result<(), String>)>();

    // Spawn initial workers up to `max_connections` for incomplete segments.
    let mut active_workers = 0usize;
    {
        let seg_list = segments.lock().unwrap();
        for seg_lock in seg_list.iter() {
            if active_workers >= max_connections {
                break;
            }
            let should_start = {
                let mut seg = seg_lock.lock().unwrap();
                if seg.current < seg.end && !seg.active {
                    seg.active = true;
                    true
                } else {
                    false
                }
            };
            if should_start {
                active_workers += 1;
                spawn_segment_worker(
                    client.clone(),
                    final_url.clone(),
                    seg_lock.clone(),
                    file.clone(),
                    bytes_counter.clone(),
                    control_rx.clone(),
                    done_tx.clone(),
                );
            }
        }
    }

    sync_snapshot_from_segments(&snapshot_lock, &segments, 0);
    if let Some(cb) = &on_state_change {
        cb();
    }

    let mut speed_window_start = Instant::now();
    let mut bytes_at_window_start = 0u64;
    let mut last_speed_bps = 0u64;
    let mut tick = tokio::time::interval(Duration::from_millis(150));
    let mut fatal_error: Option<String> = None;

    while active_workers > 0 {
        tokio::select! {
            Some((finished_id, result)) = done_rx.recv() => {
                active_workers = active_workers.saturating_sub(1);

                // Mark the finished segment inactive.
                {
                    let seg_list = segments.lock().unwrap();
                    if let Some(seg_lock) = seg_list.iter().find(|s| s.lock().unwrap().id == finished_id) {
                        seg_lock.lock().unwrap().active = false;
                    }
                }

                if let Err(err) = result {
                    if *control_rx.borrow() == ControlSignal::Run && fatal_error.is_none() {
                        fatal_error = Some(err);
                    }
                }

                // Only assign new work or steal remaining bytes while running normally.
                if *control_rx.borrow() == ControlSignal::Run && fatal_error.is_none() {
                    while active_workers < max_connections {
                        if let Some(pending_seg) = find_inactive_incomplete_segment(&segments) {
                            active_workers += 1;
                            spawn_segment_worker(
                                client.clone(),
                                final_url.clone(),
                                pending_seg,
                                file.clone(),
                                bytes_counter.clone(),
                                control_rx.clone(),
                                done_tx.clone(),
                            );
                        } else if let Some(stolen_seg) = try_steal_segment(
                            &segments,
                            &mut next_seg_id,
                            config.min_split_size,
                        ) {
                            active_workers += 1;
                            spawn_segment_worker(
                                client.clone(),
                                final_url.clone(),
                                stolen_seg,
                                file.clone(),
                                bytes_counter.clone(),
                                control_rx.clone(),
                                done_tx.clone(),
                            );
                        } else {
                            break;
                        }
                    }
                }
            }
            _ = tick.tick() => {
                let elapsed = speed_window_start.elapsed().as_secs_f64();
                let current_total_written = bytes_counter.load(Ordering::Relaxed);
                if elapsed >= 0.5 {
                    let delta = current_total_written.saturating_sub(bytes_at_window_start);
                    last_speed_bps = (delta as f64 / elapsed) as u64;
                    if elapsed >= 1.2 {
                        speed_window_start = Instant::now();
                        bytes_at_window_start = current_total_written;
                    }
                }
                sync_snapshot_from_segments(&snapshot_lock, &segments, last_speed_bps);
                if let Some(cb) = &on_state_change {
                    cb();
                }
            }
            changed = control_rx.changed() => {
                if changed.is_err() {
                    break;
                }
            }
        }
    }

    // Drop the backing file handle before attempting Windows `fs::rename` or delete.
    drop(file);

    sync_snapshot_from_segments(&snapshot_lock, &segments, 0);
    let signal = *control_rx.borrow();

    if signal == ControlSignal::Cancel {
        handle_cancel(&snapshot_lock);
        if let Some(cb) = &on_state_change {
            cb();
        }
        return;
    }

    if signal == ControlSignal::Pause {
        let (sidecar_path, snap_clone) = {
            let mut snap = snapshot_lock.write().unwrap();
            snap.status = DownloadStatus::Paused;
            snap.speed_bps = 0;
            (snap.sidecar_path(), snap.clone())
        };
        let _ = save_sidecar_atomic(&sidecar_path, &snap_clone);
        if let Some(cb) = &on_state_change {
            cb();
        }
        return;
    }

    if let Some(err) = fatal_error {
        let (sidecar_path, snap_clone) = {
            let mut snap = snapshot_lock.write().unwrap();
            snap.status = DownloadStatus::Failed(err);
            snap.speed_bps = 0;
            (snap.sidecar_path(), snap.clone())
        };
        // Saving the sidecar on failure lets the user resume from committed bytes later.
        let _ = save_sidecar_atomic(&sidecar_path, &snap_clone);
        if let Some(cb) = &on_state_change {
            cb();
        }
        return;
    }

    let (part_path, final_path, sidecar_path) = {
        let snap = snapshot_lock.read().unwrap();
        (snap.part_path(), snap.final_path(), snap.sidecar_path())
    };

    match finalize_part_file(&part_path, &final_path, &sidecar_path) {
        Ok(actual_final) => {
            let mut snap = snapshot_lock.write().unwrap();
            if let Some(name) = actual_final.file_name().and_then(|n| n.to_str()) {
                snap.file_name = name.to_string();
            }
            snap.status = DownloadStatus::Completed;
            snap.speed_bps = 0;
            snap.downloaded_bytes = total_size;
        }
        Err(err) => {
            set_failed(&snapshot_lock, format!("Finalize failed: {err}"));
        }
    }

    if let Some(cb) = &on_state_change {
        cb();
    }
}

async fn run_single_stream(
    client: Client,
    snapshot_lock: Arc<RwLock<DownloadJobSnapshot>>,
    file: Arc<File>,
    final_url: String,
    total_size: Option<u64>,
    mut control_rx: watch::Receiver<ControlSignal>,
    on_state_change: Option<Arc<dyn Fn() + Send + Sync>>,
) {
    let response = match client.get(&final_url).send().await {
        Ok(r) => match r.error_for_status() {
            Ok(ok) => ok,
            Err(err) => {
                drop(file);
                set_failed(&snapshot_lock, format!("HTTP error: {err}"));
                if let Some(cb) = &on_state_change {
                    cb();
                }
                return;
            }
        },
        Err(err) => {
            drop(file);
            set_failed(&snapshot_lock, format!("Request error: {err}"));
            if let Some(cb) = &on_state_change {
                cb();
            }
            return;
        }
    };

    let mut resp = response;
    let mut offset = 0u64;
    let mut buf: Vec<u8> = Vec::with_capacity(128 * 1024);
    let mut window_start = Instant::now();
    let mut bytes_at_window = 0u64;
    let mut last_speed = 0u64;

    loop {
        if *control_rx.borrow() != ControlSignal::Run {
            break;
        }

        let next_chunk = tokio::select! {
            chunk_res = resp.chunk() => chunk_res,
            _ = control_rx.changed() => break,
        };

        match next_chunk {
            Ok(Some(bytes)) => {
                buf.extend_from_slice(&bytes);
                if buf.len() >= 128 * 1024 {
                    if let Err(err) = write_buf_blocking(&file, &mut buf, &mut offset).await {
                        drop(file);
                        set_failed(&snapshot_lock, format!("Disk write error: {err}"));
                        if let Some(cb) = &on_state_change {
                            cb();
                        }
                        return;
                    }
                    let elapsed = window_start.elapsed().as_secs_f64();
                    if elapsed >= 0.4 {
                        last_speed = ((offset - bytes_at_window) as f64 / elapsed) as u64;
                        if elapsed >= 1.2 {
                            window_start = Instant::now();
                            bytes_at_window = offset;
                        }
                    }
                    update_single_stream_snapshot(&snapshot_lock, offset, total_size, last_speed);
                    if let Some(cb) = &on_state_change {
                        cb();
                    }
                }
            }
            Ok(None) => {
                if !buf.is_empty() {
                    if let Err(err) = write_buf_blocking(&file, &mut buf, &mut offset).await {
                        drop(file);
                        set_failed(&snapshot_lock, format!("Disk write error: {err}"));
                        if let Some(cb) = &on_state_change {
                            cb();
                        }
                        return;
                    }
                }
                break;
            }
            Err(err) => {
                drop(file);
                set_failed(&snapshot_lock, format!("Stream error: {err}"));
                if let Some(cb) = &on_state_change {
                    cb();
                }
                return;
            }
        }
    }

    if !buf.is_empty() {
        let _ = write_buf_blocking(&file, &mut buf, &mut offset).await;
    }
    drop(file);

    let signal = *control_rx.borrow();
    if signal == ControlSignal::Cancel {
        handle_cancel(&snapshot_lock);
        if let Some(cb) = &on_state_change {
            cb();
        }
        return;
    }

    if signal == ControlSignal::Pause {
        // Servers without Range support cannot resume mid-stream; we mark Paused
        // and restart cleanly from byte 0 when the user hits Resume.
        let mut snap = snapshot_lock.write().unwrap();
        snap.status = DownloadStatus::Paused;
        snap.speed_bps = 0;
        snap.downloaded_bytes = 0;
        snap.segments.clear();
        if let Some(cb) = &on_state_change {
            cb();
        }
        return;
    }

    let (part_path, final_path, sidecar_path) = {
        let snap = snapshot_lock.read().unwrap();
        (snap.part_path(), snap.final_path(), snap.sidecar_path())
    };
    match finalize_part_file(&part_path, &final_path, &sidecar_path) {
        Ok(actual_final) => {
            let mut snap = snapshot_lock.write().unwrap();
            if let Some(name) = actual_final.file_name().and_then(|n| n.to_str()) {
                snap.file_name = name.to_string();
            }
            snap.total_size = Some(offset);
            snap.downloaded_bytes = offset;
            snap.speed_bps = 0;
            snap.status = DownloadStatus::Completed;
            snap.segments = vec![SegmentSnapshot {
                id: 0,
                start: 0,
                current: offset,
                end: offset,
                active: false,
            }];
        }
        Err(err) => {
            set_failed(&snapshot_lock, format!("Finalize failed: {err}"));
        }
    }
    if let Some(cb) = &on_state_change {
        cb();
    }
}

async fn write_buf_blocking(
    file: &Arc<File>,
    buf: &mut Vec<u8>,
    offset: &mut u64,
) -> Result<(), String> {
    let data = std::mem::take(buf);
    let len = data.len() as u64;
    let write_at = *offset;
    let file_clone = file.clone();
    tokio::task::spawn_blocking(move || write_all_at(&file_clone, &data, write_at))
        .await
        .map_err(|e| e.to_string())?
        .map_err(|e| e.to_string())?;
    *offset += len;
    Ok(())
}

fn spawn_segment_worker(
    client: Client,
    url: String,
    seg_lock: Arc<Mutex<SegmentBounds>>,
    file: Arc<File>,
    bytes_counter: Arc<AtomicU64>,
    mut control_rx: watch::Receiver<ControlSignal>,
    done_tx: mpsc::UnboundedSender<(usize, Result<(), String>)>,
) {
    tokio::spawn(async move {
        let seg_id = seg_lock.lock().unwrap().id;
        let mut attempts = 0usize;

        let outcome = loop {
            if *control_rx.borrow() != ControlSignal::Run {
                break Ok(());
            }

            let (req_start, req_end_exclusive) = {
                let seg = seg_lock.lock().unwrap();
                (seg.current, seg.end)
            };

            if req_start >= req_end_exclusive {
                break Ok(());
            }

            let range_header = format!("bytes={}-{}", req_start, req_end_exclusive - 1);
            let resp_res = tokio::select! {
                res = client.get(&url).header(RANGE, &range_header).send() => res,
                _ = control_rx.changed() => break Ok(()),
            };

            let mut resp = match resp_res {
                Ok(r) => {
                    if r.status() != StatusCode::PARTIAL_CONTENT {
                        break Err(format!(
                            "Expected 206 Partial Content for {range_header}, got {}",
                            r.status()
                        ));
                    }
                    r
                }
                Err(err) => {
                    attempts += 1;
                    if attempts <= 2 && *control_rx.borrow() == ControlSignal::Run {
                        tokio::time::sleep(Duration::from_millis(250 * attempts as u64)).await;
                        continue;
                    }
                    break Err(format!("Segment #{seg_id} request error: {err}"));
                }
            };

            let mut buf: Vec<u8> = Vec::with_capacity(128 * 1024);
            let mut stream_err: Option<String> = None;
            let mut segment_complete = false;

            loop {
                if *control_rx.borrow() != ControlSignal::Run {
                    break;
                }

                // If another worker stole our tail and shrank `end`, stop reading
                // early so we don't waste bandwidth past our new boundary.
                {
                    let seg = seg_lock.lock().unwrap();
                    if seg.current + buf.len() as u64 >= seg.end {
                        break;
                    }
                }

                let next_chunk = tokio::select! {
                    chunk = resp.chunk() => chunk,
                    _ = control_rx.changed() => break,
                };

                match next_chunk {
                    Ok(Some(bytes)) => {
                        buf.extend_from_slice(&bytes);
                        if buf.len() >= 128 * 1024 {
                            match flush_segment_buffer(&seg_lock, &file, &mut buf, &bytes_counter)
                                .await
                            {
                                Ok(done) => {
                                    if done {
                                        segment_complete = true;
                                        break;
                                    }
                                }
                                Err(err) => {
                                    stream_err = Some(err);
                                    break;
                                }
                            }
                        }
                    }
                    Ok(None) => {
                        segment_complete = true;
                        break;
                    }
                    Err(err) => {
                        stream_err = Some(format!("Segment #{seg_id} read error: {err}"));
                        break;
                    }
                }
            }

            if !buf.is_empty() {
                if let Err(err) =
                    flush_segment_buffer(&seg_lock, &file, &mut buf, &bytes_counter).await
                {
                    break Err(err);
                }
            }

            if let Some(err) = stream_err {
                attempts += 1;
                if attempts <= 2 && *control_rx.borrow() == ControlSignal::Run {
                    tokio::time::sleep(Duration::from_millis(250 * attempts as u64)).await;
                    continue;
                }
                break Err(err);
            }

            if *control_rx.borrow() != ControlSignal::Run {
                break Ok(());
            }

            let reached_end = {
                let seg = seg_lock.lock().unwrap();
                seg.current >= seg.end
            };

            if reached_end {
                break Ok(());
            }
            if segment_complete {
                // Server closed the range response early before `end`; retry from `current`.
                attempts += 1;
                if attempts > 3 {
                    break Err(format!("Segment #{seg_id} ended prematurely"));
                }
            }
        };

        let _ = done_tx.send((seg_id, outcome));
    });
}

/// Flushes buffered network bytes to disk safely even if a work-stealer shrinks
/// `seg.end` while the blocking disk write is in flight.
async fn flush_segment_buffer(
    seg_lock: &Arc<Mutex<SegmentBounds>>,
    file: &Arc<File>,
    buf: &mut Vec<u8>,
    bytes_counter: &AtomicU64,
) -> Result<bool, String> {
    let (write_offset, to_write) = {
        let mut seg = seg_lock.lock().unwrap();
        let remaining = seg.end.saturating_sub(seg.current);
        let to_write = (buf.len() as u64).min(remaining) as usize;
        if to_write == 0 {
            buf.clear();
            return Ok(seg.current >= seg.end);
        }
        let offset = seg.current;
        // We reserve the byte range before yielding to `spawn_blocking` so a
        // thief worker cannot steal into our in-flight disk write window.
        seg.reserved_up_to = offset + to_write as u64;
        (offset, to_write)
    };

    let payload = buf[..to_write].to_vec();
    buf.clear();
    let file_clone = file.clone();

    tokio::task::spawn_blocking(move || write_all_at(&file_clone, &payload, write_offset))
        .await
        .map_err(|e| format!("Blocking write task panicked: {e}"))?
        .map_err(|e| format!("Disk write error: {e}"))?;

    let reached_end = {
        let mut seg = seg_lock.lock().unwrap();
        seg.current = write_offset + to_write as u64;
        seg.reserved_up_to = seg.reserved_up_to.max(seg.current);
        seg.current >= seg.end
    };
    bytes_counter.fetch_add(to_write as u64, Ordering::Relaxed);
    Ok(reached_end)
}

fn find_inactive_incomplete_segment(
    segments: &Arc<Mutex<Vec<Arc<Mutex<SegmentBounds>>>>>,
) -> Option<Arc<Mutex<SegmentBounds>>> {
    let list = segments.lock().unwrap();
    for seg_lock in list.iter() {
        let mut seg = seg_lock.lock().unwrap();
        if !seg.active && seg.current < seg.end {
            seg.active = true;
            return Some(seg_lock.clone());
        }
    }
    None
}

/// Splits the tail of the segment with the largest unreserved byte span in half.
fn try_steal_segment(
    segments: &Arc<Mutex<Vec<Arc<Mutex<SegmentBounds>>>>>,
    next_seg_id: &mut usize,
    min_split_size: u64,
) -> Option<Arc<Mutex<SegmentBounds>>> {
    let list_snapshot: Vec<Arc<Mutex<SegmentBounds>>> = {
        let list = segments.lock().unwrap();
        list.clone()
    };

    let mut best_victim: Option<(Arc<Mutex<SegmentBounds>>, u64)> = None;
    for seg_lock in &list_snapshot {
        let seg = seg_lock.lock().unwrap();
        if !seg.active {
            continue;
        }
        let stealable = seg.end.saturating_sub(seg.reserved_up_to);
        if stealable >= 2 * min_split_size {
            let is_larger = best_victim
                .as_ref()
                .map(|(_, best_len)| stealable > *best_len)
                .unwrap_or(true);
            if is_larger {
                best_victim = Some((seg_lock.clone(), stealable));
            }
        }
    }

    let (victim_lock, _) = best_victim?;
    let new_segment = {
        let mut victim = victim_lock.lock().unwrap();
        let stealable = victim.end.saturating_sub(victim.reserved_up_to);
        if stealable < 2 * min_split_size {
            return None;
        }
        let split_at = victim.reserved_up_to + (stealable / 2);
        let old_end = victim.end;
        victim.end = split_at;

        let new_id = *next_seg_id;
        *next_seg_id += 1;

        Arc::new(Mutex::new(SegmentBounds {
            id: new_id,
            start: split_at,
            current: split_at,
            reserved_up_to: split_at,
            end: old_end,
            active: true,
        }))
    };

    let mut list = segments.lock().unwrap();
    list.push(new_segment.clone());
    Some(new_segment)
}

fn partition_initial_segments(
    total_size: u64,
    max_connections: usize,
    min_split_size: u64,
) -> Vec<Arc<Mutex<SegmentBounds>>> {
    let min_split = min_split_size.max(1);
    let count = ((total_size / min_split).max(1) as usize).min(max_connections.max(1));
    let base_chunk = total_size / count as u64;
    let remainder = total_size % count as u64;

    let mut segments = Vec::with_capacity(count);
    let mut cursor = 0u64;
    for id in 0..count {
        let extra = if (id as u64) < remainder { 1 } else { 0 };
        let len = base_chunk + extra;
        let start = cursor;
        let end = start + len;
        cursor = end;
        segments.push(Arc::new(Mutex::new(SegmentBounds {
            id,
            start,
            current: start,
            reserved_up_to: start,
            end,
            active: false,
        })));
    }
    segments
}

fn segments_tile_size(segments: &[SegmentSnapshot], total_size: u64) -> bool {
    if segments.is_empty() {
        return false;
    }
    let mut sorted = segments.to_vec();
    sorted.sort_by_key(|s| s.start);
    let mut cursor = 0u64;
    for seg in sorted {
        if seg.start != cursor || seg.end < seg.start || seg.current > seg.end {
            return false;
        }
        cursor = seg.end;
    }
    cursor == total_size
}

fn sync_snapshot_from_segments(
    snapshot_lock: &Arc<RwLock<DownloadJobSnapshot>>,
    segments: &Arc<Mutex<Vec<Arc<Mutex<SegmentBounds>>>>>,
    speed_bps: u64,
) {
    let seg_snaps: Vec<SegmentSnapshot> = {
        let list = segments.lock().unwrap();
        let mut snaps: Vec<SegmentSnapshot> =
            list.iter().map(|s| s.lock().unwrap().to_snapshot()).collect();
        snaps.sort_by_key(|s| s.start);
        snaps
    };
    let downloaded: u64 = seg_snaps.iter().map(|s| s.downloaded_bytes()).sum();

    let mut snap = snapshot_lock.write().unwrap();
    snap.downloaded_bytes = downloaded;
    snap.speed_bps = speed_bps;
    snap.segments = seg_snaps;
}

fn update_single_stream_snapshot(
    snapshot_lock: &Arc<RwLock<DownloadJobSnapshot>>,
    downloaded: u64,
    total_size: Option<u64>,
    speed_bps: u64,
) {
    let mut snap = snapshot_lock.write().unwrap();
    snap.downloaded_bytes = downloaded;
    snap.speed_bps = speed_bps;
    snap.segments = vec![SegmentSnapshot {
        id: 0,
        start: 0,
        current: downloaded,
        end: total_size.unwrap_or(downloaded),
        active: true,
    }];
}

fn set_failed(snapshot_lock: &Arc<RwLock<DownloadJobSnapshot>>, reason: String) {
    let mut snap = snapshot_lock.write().unwrap();
    snap.status = DownloadStatus::Failed(reason);
    snap.speed_bps = 0;
}

fn handle_early_pause(snapshot_lock: &Arc<RwLock<DownloadJobSnapshot>>) {
    let (sidecar_path, snap_clone) = {
        let mut snap = snapshot_lock.write().unwrap();
        snap.status = DownloadStatus::Paused;
        snap.speed_bps = 0;
        (snap.sidecar_path(), snap.clone())
    };
    let _ = save_sidecar_atomic(&sidecar_path, &snap_clone);
}

fn handle_cancel(snapshot_lock: &Arc<RwLock<DownloadJobSnapshot>>) {
    let (part_path, sidecar_path) = {
        let mut snap = snapshot_lock.write().unwrap();
        snap.status = DownloadStatus::Cancelled;
        snap.speed_bps = 0;
        snap.downloaded_bytes = 0;
        snap.segments.clear();
        (snap.part_path(), snap.sidecar_path())
    };
    cleanup_partial_files(&part_path, &sidecar_path);
}
