//! Core download engine for R-IDM.
//!
//! We separate the async HTTP/disk engine from the GUI crate so the core
//! state machine, dynamic work-stealing scheduler, and sidecar persistence
//! can be tested headlessly without initializing any windowing stack.

pub mod engine;
pub mod manager;
pub mod probe;
pub mod storage;
pub mod types;

pub use manager::{DownloadManager, RidmError};
pub use types::{
    DownloadConfig, DownloadId, DownloadJobSnapshot, DownloadStatus, ProbeInfo, SegmentSnapshot,
};
