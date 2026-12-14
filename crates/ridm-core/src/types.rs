use std::path::PathBuf;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

/// Unique identifier assigned to each download job across sessions.
pub type DownloadId = Uuid;

/// Lifecycle state of a download job shown in the queue and persisted on disk.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum DownloadStatus {
    Queued,
    Probing,
    Downloading,
    Paused,
    Completed,
    Failed(String),
    Cancelled,
}

impl DownloadStatus {
    /// Returns true while the job holds active tokio tasks or awaits network I/O.
    pub fn is_active(&self) -> bool {
        matches!(self, Self::Queued | Self::Probing | Self::Downloading)
    }
}

/// Half-open `[start, end)` byte interval representing one connection's slice.
///
/// We use half-open intervals instead of inclusive HTTP `Range` bounds internally
/// so `end - start` is always the exact segment length without off-by-one math.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SegmentSnapshot {
    pub id: usize,
    pub start: u64,
    pub current: u64,
    pub end: u64,
    pub active: bool,
}

impl SegmentSnapshot {
    /// Bytes committed to disk for this segment so far.
    pub fn downloaded_bytes(&self) -> u64 {
        self.current.saturating_sub(self.start)
    }

    /// Total byte span currently assigned to this segment.
    pub fn total_bytes(&self) -> u64 {
        self.end.saturating_sub(self.start)
    }
}

/// Serializable state snapshot shared between the async engine, `.ridm.json`
/// sidecars, and the immediate-mode GUI.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DownloadJobSnapshot {
    pub id: DownloadId,
    pub url: String,
    pub final_url: String,
    pub file_name: String,
    pub save_dir: PathBuf,
    pub total_size: Option<u64>,
    pub downloaded_bytes: u64,
    pub supports_ranges: bool,
    pub etag: Option<String>,
    pub last_modified: Option<String>,
    pub max_connections: usize,
    pub status: DownloadStatus,
    pub speed_bps: u64,
    pub segments: Vec<SegmentSnapshot>,
    pub created_at: DateTime<Utc>,
}

impl DownloadJobSnapshot {
    /// Computes completion ratio in `[0.0, 1.0]` when the server reported total size.
    pub fn progress_fraction(&self) -> Option<f32> {
        let total = self.total_size?;
        if total == 0 {
            return Some(if self.status == DownloadStatus::Completed {
                1.0
            } else {
                0.0
            });
        }
        Some((self.downloaded_bytes as f64 / total as f64).clamp(0.0, 1.0) as f32)
    }

    /// Estimates remaining seconds from the rolling download speed.
    pub fn eta_seconds(&self) -> Option<u64> {
        let total = self.total_size?;
        if self.speed_bps == 0 || self.downloaded_bytes >= total {
            return None;
        }
        let remaining = total.saturating_sub(self.downloaded_bytes);
        Some(remaining / self.speed_bps)
    }

    /// Final target path once the `.ridm.part` suffix is stripped on completion.
    pub fn final_path(&self) -> PathBuf {
        self.save_dir.join(&self.file_name)
    }

    /// Temporary partial file written during active/paused downloads.
    pub fn part_path(&self) -> PathBuf {
        self.save_dir.join(format!("{}.ridm.part", self.file_name))
    }

    /// Atomic JSON checkpoint storing segment bounds for crash-safe resume.
    pub fn sidecar_path(&self) -> PathBuf {
        self.save_dir.join(format!("{}.ridm.json", self.file_name))
    }
}

/// Engine tuning parameters for a download job.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DownloadConfig {
    pub max_connections: usize,
    pub min_split_size: u64,
    pub user_agent: String,
}

impl Default for DownloadConfig {
    fn default() -> Self {
        Self {
            max_connections: 8,
            // We avoid splitting chunks smaller than 256 KiB because TLS + TCP
            // handshake overhead outweighs the gain on tiny tail ranges.
            min_split_size: 256 * 1024,
            user_agent: format!("R-IDM/{}", env!("CARGO_PKG_VERSION")),
        }
    }
}

/// Metadata discovered from probing the remote URL before spawning workers.
#[derive(Debug, Clone)]
pub struct ProbeInfo {
    pub final_url: String,
    pub file_name: String,
    pub total_size: Option<u64>,
    pub supports_ranges: bool,
    pub etag: Option<String>,
    pub last_modified: Option<String>,
}
