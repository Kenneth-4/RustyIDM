use std::collections::HashMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};

use chrono::Utc;
use directories::ProjectDirs;
use reqwest::Client;
use thiserror::Error;
use tokio::runtime::Handle;
use tokio::sync::watch;
use uuid::Uuid;

use crate::engine::{run_download_job, ControlSignal};
use crate::storage::cleanup_partial_files;
use crate::types::{DownloadConfig, DownloadId, DownloadJobSnapshot, DownloadStatus};

#[derive(Debug, Error)]
pub enum RidmError {
    #[error("Invalid URL: {0}")]
    InvalidUrl(String),
    #[error("Download job not found: {0}")]
    NotFound(DownloadId),
    #[error("HTTP client error: {0}")]
    Http(#[from] reqwest::Error),
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
}

struct ManagedJob {
    snapshot: Arc<RwLock<DownloadJobSnapshot>>,
    control_tx: Option<watch::Sender<ControlSignal>>,
}

/// Coordinates multiple download jobs, persists queue history across restarts,
/// and exposes a synchronous-friendly API for the `egui` desktop UI.
#[derive(Clone)]
pub struct DownloadManager {
    inner: Arc<ManagerInner>,
}

struct ManagerInner {
    runtime: Handle,
    client: Client,
    config: DownloadConfig,
    state_dir: PathBuf,
    jobs: RwLock<Vec<ManagedJob>>,
    index_map: RwLock<HashMap<DownloadId, usize>>,
}

impl DownloadManager {
    /// Creates a manager storing its queue index in the OS user data directory.
    pub fn new(runtime: Handle, config: DownloadConfig) -> Result<Self, RidmError> {
        let state_dir = ProjectDirs::from("com", "ridm", "R-IDM")
            .map(|dirs| dirs.data_local_dir().to_path_buf())
            .unwrap_or_else(|| PathBuf::from(".ridm_state"));
        Self::with_state_dir(runtime, config, state_dir)
    }

    /// Creates a manager using an explicit directory for queue persistence (useful for tests).
    pub fn with_state_dir(
        runtime: Handle,
        config: DownloadConfig,
        state_dir: PathBuf,
    ) -> Result<Self, RidmError> {
        fs::create_dir_all(&state_dir)?;
        let client = Client::builder()
            .user_agent(&config.user_agent)
            .build()?;

        let mut loaded_jobs = Self::load_persisted_jobs(&state_dir);
        for job in &mut loaded_jobs {
            // Any job interrupted by an unexpected app exit cannot hold live sockets
            // anymore, so we downgrade active states to Paused for safe user resume.
            if job.status.is_active() {
                job.status = DownloadStatus::Paused;
                job.speed_bps = 0;
            }
            // If a crash-safe sidecar has fresher segment progress than queue.json, prefer it.
            let sidecar = job.sidecar_path();
            if sidecar.exists() {
                if let Ok(bytes) = fs::read(&sidecar) {
                    if let Ok(sidecar_snap) = serde_json::from_slice::<DownloadJobSnapshot>(&bytes) {
                        if sidecar_snap.id == job.id {
                            *job = sidecar_snap;
                            if job.status.is_active() {
                                job.status = DownloadStatus::Paused;
                                job.speed_bps = 0;
                            }
                        }
                    }
                }
            }
        }

        let mut managed = Vec::with_capacity(loaded_jobs.len());
        let mut index_map = HashMap::with_capacity(loaded_jobs.len());
        for (idx, snap) in loaded_jobs.into_iter().enumerate() {
            index_map.insert(snap.id, idx);
            managed.push(ManagedJob {
                snapshot: Arc::new(RwLock::new(snap)),
                control_tx: None,
            });
        }

        Ok(Self {
            inner: Arc::new(ManagerInner {
                runtime,
                client,
                config,
                state_dir,
                jobs: RwLock::new(managed),
                index_map: RwLock::new(index_map),
            }),
        })
    }

    /// Enqueues a new download and immediately starts probing/fetching in the background.
    pub fn add_download(
        &self,
        raw_url: String,
        save_dir: PathBuf,
        preferred_name: Option<String>,
        max_connections: Option<usize>,
    ) -> Result<DownloadId, RidmError> {
        let parsed = url::Url::parse(raw_url.trim())
            .map_err(|e| RidmError::InvalidUrl(format!("{raw_url}: {e}")))?;
        if parsed.scheme() != "http" && parsed.scheme() != "https" {
            return Err(RidmError::InvalidUrl(
                "Only http:// and https:// URLs are supported".to_string(),
            ));
        }

        let id = Uuid::new_v4();
        let initial_name = preferred_name
            .map(|s| crate::probe::sanitize_filename(s.trim()))
            .filter(|s| !s.is_empty() && s != "download.bin")
            .unwrap_or_default();

        let snap = DownloadJobSnapshot {
            id,
            url: parsed.to_string(),
            final_url: parsed.to_string(),
            file_name: initial_name,
            save_dir,
            total_size: None,
            downloaded_bytes: 0,
            supports_ranges: false,
            etag: None,
            last_modified: None,
            max_connections: max_connections
                .unwrap_or(self.inner.config.max_connections)
                .clamp(1, 16),
            status: DownloadStatus::Queued,
            speed_bps: 0,
            segments: Vec::new(),
            created_at: Utc::now(),
        };

        let snap_arc = Arc::new(RwLock::new(snap));
        let (tx, rx) = watch::channel(ControlSignal::Run);

        {
            let mut jobs = self.inner.jobs.write().unwrap();
            let mut map = self.inner.index_map.write().unwrap();
            let idx = jobs.len();
            jobs.push(ManagedJob {
                snapshot: snap_arc.clone(),
                control_tx: Some(tx),
            });
            map.insert(id, idx);
        }

        self.persist_queue();
        self.spawn_job_task(snap_arc, rx);
        Ok(id)
    }

    /// Signals an active download to flush in-flight disk writes and checkpoint `.ridm.json`.
    pub fn pause(&self, id: DownloadId) -> Result<(), RidmError> {
        let jobs = self.inner.jobs.read().unwrap();
        let idx = self.lookup_index(id)?;
        let job = &jobs[idx];
        if let Some(tx) = &job.control_tx {
            let _ = tx.send(ControlSignal::Pause);
        }
        Ok(())
    }

    /// Resumes a paused or failed download using its existing `.ridm.part` and segment offsets.
    pub fn resume(&self, id: DownloadId) -> Result<(), RidmError> {
        let snap_arc = {
            let mut jobs = self.inner.jobs.write().unwrap();
            let idx = self.lookup_index(id)?;
            let job = &mut jobs[idx];

            let status = job.snapshot.read().unwrap().status.clone();
            if status.is_active() || status == DownloadStatus::Completed {
                return Ok(());
            }

            let (tx, rx) = watch::channel(ControlSignal::Run);
            job.control_tx = Some(tx);
            let snap_arc = job.snapshot.clone();
            drop(jobs);
            self.spawn_job_task(snap_arc.clone(), rx);
            snap_arc
        };
        let _ = snap_arc;
        self.persist_queue();
        Ok(())
    }

    /// Cancels a download and deletes any temporary `.ridm.part` / `.ridm.json` files.
    pub fn cancel(&self, id: DownloadId) -> Result<(), RidmError> {
        let jobs = self.inner.jobs.read().unwrap();
        let idx = self.lookup_index(id)?;
        let job = &jobs[idx];
        let is_active = job.snapshot.read().unwrap().status.is_active();

        if is_active {
            if let Some(tx) = &job.control_tx {
                let _ = tx.send(ControlSignal::Cancel);
                return Ok(());
            }
        }

        let (part_path, sidecar_path) = {
            let mut snap = job.snapshot.write().unwrap();
            if snap.status == DownloadStatus::Completed {
                return Ok(());
            }
            snap.status = DownloadStatus::Cancelled;
            snap.speed_bps = 0;
            snap.downloaded_bytes = 0;
            snap.segments.clear();
            (snap.part_path(), snap.sidecar_path())
        };
        cleanup_partial_files(&part_path, &sidecar_path);
        drop(jobs);
        self.persist_queue();
        Ok(())
    }

    /// Removes a non-active (or cancelled) entry from the queue list without deleting completed files.
    pub fn remove(&self, id: DownloadId) -> Result<(), RidmError> {
        let mut jobs = self.inner.jobs.write().unwrap();
        let mut map = self.inner.index_map.write().unwrap();
        let idx = *map.get(&id).ok_or(RidmError::NotFound(id))?;

        let (is_active, status, part_path, sidecar_path) = {
            let snap = jobs[idx].snapshot.read().unwrap();
            (
                snap.status.is_active(),
                snap.status.clone(),
                snap.part_path(),
                snap.sidecar_path(),
            )
        };

        if is_active {
            if let Some(tx) = &jobs[idx].control_tx {
                let _ = tx.send(ControlSignal::Cancel);
            }
        } else if status != DownloadStatus::Completed {
            cleanup_partial_files(&part_path, &sidecar_path);
        }

        jobs.remove(idx);
        map.clear();
        for (new_idx, job) in jobs.iter().enumerate() {
            let jid = job.snapshot.read().unwrap().id;
            map.insert(jid, new_idx);
        }
        drop(map);
        drop(jobs);
        self.persist_queue();
        Ok(())
    }

    /// Returns a cloned snapshot list for immediate UI rendering.
    pub fn snapshots(&self) -> Vec<DownloadJobSnapshot> {
        let jobs = self.inner.jobs.read().unwrap();
        jobs.iter()
            .map(|j| j.snapshot.read().unwrap().clone())
            .collect()
    }

    /// Returns a single job's current snapshot.
    pub fn snapshot(&self, id: DownloadId) -> Option<DownloadJobSnapshot> {
        let jobs = self.inner.jobs.read().unwrap();
        let idx = *self.inner.index_map.read().unwrap().get(&id)?;
        jobs.get(idx).map(|j| j.snapshot.read().unwrap().clone())
    }

    fn lookup_index(&self, id: DownloadId) -> Result<usize, RidmError> {
        self.inner
            .index_map
            .read()
            .unwrap()
            .get(&id)
            .copied()
            .ok_or(RidmError::NotFound(id))
    }

    fn spawn_job_task(
        &self,
        snap_arc: Arc<RwLock<DownloadJobSnapshot>>,
        control_rx: watch::Receiver<ControlSignal>,
    ) {
        let client = self.inner.client.clone();
        let config = self.inner.config.clone();
        let manager_for_cb = self.clone();
        let snap_for_cb = snap_arc.clone();
        let last_status = std::sync::Mutex::new(None::<DownloadStatus>);

        // We only rewrite queue.json on lifecycle status transitions rather than
        // every 150ms progress tick so high-speed downloads avoid needless disk I/O.
        let on_change: Arc<dyn Fn() + Send + Sync> = Arc::new(move || {
            let current_status = snap_for_cb.read().unwrap().status.clone();
            let mut guard = last_status.lock().unwrap();
            if guard.as_ref() != Some(&current_status) {
                *guard = Some(current_status);
                drop(guard);
                manager_for_cb.persist_queue();
            }
        });

        self.inner.runtime.spawn(async move {
            run_download_job(client, snap_arc, config, control_rx, Some(on_change)).await;
        });
    }

    fn queue_file_path(state_dir: &Path) -> PathBuf {
        state_dir.join("queue.json")
    }

    fn load_persisted_jobs(state_dir: &Path) -> Vec<DownloadJobSnapshot> {
        let path = Self::queue_file_path(state_dir);
        let Ok(bytes) = fs::read(path) else {
            return Vec::new();
        };
        serde_json::from_slice(&bytes).unwrap_or_default()
    }

    pub fn persist_queue(&self) {
        let snaps = self.snapshots();
        let path = Self::queue_file_path(&self.inner.state_dir);
        let tmp = self.inner.state_dir.join("queue.json.tmp");
        if let Ok(json) = serde_json::to_vec_pretty(&snaps) {
            if fs::write(&tmp, json).is_ok() {
                let _ = fs::remove_file(&path);
                let _ = fs::rename(&tmp, &path);
            }
        }
    }
}
