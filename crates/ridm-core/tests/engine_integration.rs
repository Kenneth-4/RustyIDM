use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use ridm_core::{DownloadConfig, DownloadManager, DownloadStatus};
use tempfile::TempDir;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};

struct ServerMode {
    supports_ranges: bool,
    throttle_first_segment: bool,
    throttle_all: Arc<AtomicBool>,
    payload: Arc<Vec<u8>>,
    range_req_count: AtomicUsize,
}

fn generate_payload(size: usize) -> Vec<u8> {
    (0..size)
        .map(|i| ((i.wrapping_mul(31).wrapping_add(7)) & 0xFF) as u8)
        .collect()
}

async fn start_test_server(
    supports_ranges: bool,
    throttle_first_segment: bool,
    throttle_all_initial: bool,
    payload: Vec<u8>,
) -> (SocketAddr, Arc<AtomicBool>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let throttle_all = Arc::new(AtomicBool::new(throttle_all_initial));

    let mode = Arc::new(ServerMode {
        supports_ranges,
        throttle_first_segment,
        throttle_all: throttle_all.clone(),
        payload: Arc::new(payload),
        range_req_count: AtomicUsize::new(0),
    });

    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let mode = mode.clone();
            tokio::spawn(async move {
                let _ = handle_connection(stream, mode).await;
            });
        }
    });

    (addr, throttle_all)
}

async fn handle_connection(mut stream: TcpStream, mode: Arc<ServerMode>) -> std::io::Result<()> {
    let (reader_half, mut writer_half) = stream.split();
    let mut reader = BufReader::new(reader_half);

    loop {
        let mut request_line = String::new();
        let n = reader.read_line(&mut request_line).await?;
        if n == 0 {
            return Ok(());
        }

        let mut parts = request_line.split_whitespace();
        let method = parts.next().unwrap_or("");
        let _path = parts.next().unwrap_or("/");

        let mut range_header: Option<String> = None;
        loop {
            let mut line = String::new();
            let read = reader.read_line(&mut line).await?;
            if read == 0 || line == "\r\n" || line == "\n" {
                break;
            }
            if let Some((k, v)) = line.split_once(':') {
                if k.trim().eq_ignore_ascii_case("Range") {
                    range_header = Some(v.trim().to_string());
                }
            }
        }

        let total = mode.payload.len();

        if method.eq_ignore_ascii_case("HEAD") {
            let mut headers = format!(
                "HTTP/1.1 200 OK\r\nContent-Length: {total}\r\nETag: \"test-etag-v1\"\r\nContent-Disposition: attachment; filename=\"payload.bin\"\r\nConnection: keep-alive\r\n"
            );
            if mode.supports_ranges {
                headers.push_str("Accept-Ranges: bytes\r\n");
            }
            headers.push_str("\r\n");
            writer_half.write_all(headers.as_bytes()).await?;
            continue;
        }

        if mode.supports_ranges {
            if let Some(rh) = range_header {
                if let Some((start, end_incl)) = parse_range(&rh, total) {
                    let slice = &mode.payload[start..=end_incl];
                    let len = slice.len();
                    let header = format!(
                        "HTTP/1.1 206 Partial Content\r\nContent-Length: {len}\r\nContent-Range: bytes {start}-{end_incl}/{total}\r\nAccept-Ranges: bytes\r\nETag: \"test-etag-v1\"\r\nConnection: keep-alive\r\n\r\n"
                    );
                    writer_half.write_all(header.as_bytes()).await?;

                    let is_probe = start == 0 && end_incl == 0;
                    let req_idx = if is_probe {
                        999
                    } else {
                        mode.range_req_count.fetch_add(1, Ordering::SeqCst)
                    };

                    let slow_first = mode.throttle_first_segment && req_idx == 0;
                    let slow_all = mode.throttle_all.load(Ordering::Relaxed);

                    if slow_first || slow_all {
                        for chunk in slice.chunks(16 * 1024) {
                            writer_half.write_all(chunk).await?;
                            tokio::time::sleep(Duration::from_millis(12)).await;
                        }
                    } else {
                        writer_half.write_all(slice).await?;
                    }
                    continue;
                }
            }
        }

        let header = format!(
            "HTTP/1.1 200 OK\r\nContent-Length: {total}\r\nContent-Disposition: attachment; filename=\"single.bin\"\r\nConnection: close\r\n\r\n"
        );
        writer_half.write_all(header.as_bytes()).await?;
        writer_half.write_all(&mode.payload).await?;
        return Ok(());
    }
}

fn parse_range(header: &str, total: usize) -> Option<(usize, usize)> {
    let spec = header.strip_prefix("bytes=")?;
    let (s, e) = spec.split_once('-')?;
    let start: usize = s.parse().ok()?;
    let end: usize = if e.is_empty() {
        total.saturating_sub(1)
    } else {
        e.parse::<usize>().ok()?.min(total.saturating_sub(1))
    };
    if start <= end && end < total {
        Some((start, end))
    } else {
        None
    }
}

async fn wait_for_status(
    manager: &DownloadManager,
    id: uuid::Uuid,
    timeout: Duration,
    pred: impl Fn(&ridm_core::DownloadJobSnapshot) -> bool,
) -> ridm_core::DownloadJobSnapshot {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        let snap = manager.snapshot(id).expect("job should exist");
        if pred(&snap) {
            return snap;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "Timed out waiting for job condition; last status: {:?}",
            snap.status
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn multi_segment_and_work_stealing_produces_exact_file() {
    let payload = generate_payload(4 * 1024 * 1024);
    let (addr, _) = start_test_server(true, true, false, payload.clone()).await;

    let tmp_save = TempDir::new().unwrap();
    let tmp_state = TempDir::new().unwrap();
    let manager = DownloadManager::with_state_dir(
        tokio::runtime::Handle::current(),
        DownloadConfig {
            max_connections: 4,
            min_split_size: 256 * 1024,
            ..Default::default()
        },
        tmp_state.path().to_path_buf(),
    )
    .unwrap();

    let url = format!("http://{addr}/payload.bin");
    let id = manager
        .add_download(url, tmp_save.path().to_path_buf(), None, Some(4))
        .unwrap();

    let done = wait_for_status(&manager, id, Duration::from_secs(15), |s| {
        matches!(s.status, DownloadStatus::Completed | DownloadStatus::Failed(_))
    })
    .await;

    assert_eq!(done.status, DownloadStatus::Completed);
    assert_eq!(done.downloaded_bytes, payload.len() as u64);
    // Proves dynamic tail-stealing created additional segments beyond the initial 4.
    assert!(
        done.segments.len() > 4,
        "Expected work-stealing to split slow segment (>4 segments), got {}",
        done.segments.len()
    );

    let actual = std::fs::read(done.final_path()).unwrap();
    assert_eq!(actual.len(), payload.len());
    assert_eq!(actual, payload);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pause_and_resume_preserves_downloaded_bytes() {
    let payload = generate_payload(2 * 1024 * 1024);
    let (addr, throttle_all) = start_test_server(true, false, true, payload.clone()).await;

    let tmp_save = TempDir::new().unwrap();
    let tmp_state = TempDir::new().unwrap();
    let manager = DownloadManager::with_state_dir(
        tokio::runtime::Handle::current(),
        DownloadConfig {
            max_connections: 4,
            min_split_size: 128 * 1024,
            ..Default::default()
        },
        tmp_state.path().to_path_buf(),
    )
    .unwrap();

    let url = format!("http://{addr}/payload.bin");
    let id = manager
        .add_download(url, tmp_save.path().to_path_buf(), None, Some(4))
        .unwrap();

    let mid = wait_for_status(&manager, id, Duration::from_secs(10), |s| {
        s.downloaded_bytes >= 256 * 1024
    })
    .await;
    assert!(mid.downloaded_bytes >= 256 * 1024);

    manager.pause(id).unwrap();
    let paused = wait_for_status(&manager, id, Duration::from_secs(10), |s| {
        s.status == DownloadStatus::Paused
    })
    .await;

    assert!(paused.sidecar_path().exists(), "Sidecar .ridm.json must exist when paused");
    assert!(paused.part_path().exists(), "Part file .ridm.part must exist when paused");
    let paused_bytes = paused.downloaded_bytes;
    assert!(paused_bytes >= 256 * 1024);

    // Speed up the second half after verifying resume checkpoint.
    throttle_all.store(false, Ordering::Relaxed);
    manager.resume(id).unwrap();

    let done = wait_for_status(&manager, id, Duration::from_secs(15), |s| {
        matches!(s.status, DownloadStatus::Completed | DownloadStatus::Failed(_))
    })
    .await;

    assert_eq!(done.status, DownloadStatus::Completed);
    assert!(!done.sidecar_path().exists(), "Sidecar should be removed on completion");
    let actual = std::fs::read(done.final_path()).unwrap();
    assert_eq!(actual, payload);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn single_stream_fallback_when_ranges_unsupported() {
    let payload = generate_payload(512 * 1024);
    let (addr, _) = start_test_server(false, false, false, payload.clone()).await;

    let tmp_save = TempDir::new().unwrap();
    let tmp_state = TempDir::new().unwrap();
    let manager = DownloadManager::with_state_dir(
        tokio::runtime::Handle::current(),
        DownloadConfig::default(),
        tmp_state.path().to_path_buf(),
    )
    .unwrap();

    let url = format!("http://{addr}/single.bin");
    let id = manager
        .add_download(url, tmp_save.path().to_path_buf(), None, Some(8))
        .unwrap();

    let done = wait_for_status(&manager, id, Duration::from_secs(10), |s| {
        matches!(s.status, DownloadStatus::Completed | DownloadStatus::Failed(_))
    })
    .await;

    assert_eq!(done.status, DownloadStatus::Completed);
    assert!(!done.supports_ranges);
    assert_eq!(done.segments.len(), 1);
    let actual = std::fs::read(done.final_path()).unwrap();
    assert_eq!(actual, payload);
}
