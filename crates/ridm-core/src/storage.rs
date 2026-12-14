use std::fs::{self, File, OpenOptions};
use std::io;
use std::path::{Path, PathBuf};

use crate::types::DownloadJobSnapshot;

/// Opens or pre-allocates the `.ridm.part` backing file for concurrent positional writes.
///
/// We avoid `truncate(true)` when `is_resume` is true so already-flushed byte
/// ranges remain intact on disk.
pub fn prepare_part_file(
    part_path: &Path,
    total_size: Option<u64>,
    is_resume: bool,
) -> io::Result<File> {
    if let Some(parent) = part_path.parent() {
        fs::create_dir_all(parent)?;
    }

    let mut opts = OpenOptions::new();
    opts.read(true).write(true).create(true);
    if !is_resume {
        opts.truncate(true);
    }

    let file = opts.open(part_path)?;
    if let Some(size) = total_size {
        let current_len = file.metadata()?.len();
        // We pre-allocate on Windows/Unix up front so concurrent segment writes
        // at high offsets don't race to extend the file size repeatedly.
        if !is_resume || current_len != size {
            file.set_len(size)?;
        }
    }

    Ok(file)
}

/// Writes an entire buffer at `offset` without moving a shared file cursor.
///
/// Using OS positional write primitives lets multiple segment workers flush to
/// disjoint ranges in parallel through a single `Arc<File>` without a mutex.
pub fn write_all_at(file: &File, mut buf: &[u8], mut offset: u64) -> io::Result<()> {
    #[cfg(windows)]
    {
        use std::os::windows::fs::FileExt;
        while !buf.is_empty() {
            let written = file.seek_write(buf, offset)?;
            if written == 0 {
                return Err(io::Error::new(
                    io::ErrorKind::WriteZero,
                    "seek_write returned 0 bytes",
                ));
            }
            buf = &buf[written..];
            offset += written as u64;
        }
        Ok(())
    }

    #[cfg(unix)]
    {
        use std::os::unix::fs::FileExt;
        while !buf.is_empty() {
            let written = file.write_at(buf, offset)?;
            if written == 0 {
                return Err(io::Error::new(
                    io::ErrorKind::WriteZero,
                    "write_at returned 0 bytes",
                ));
            }
            buf = &buf[written..];
            offset += written as u64;
        }
        Ok(())
    }

    #[cfg(not(any(windows, unix)))]
    {
        use std::io::{Seek, SeekFrom, Write};
        let mut cloned = file.try_clone()?;
        cloned.seek(SeekFrom::Start(offset))?;
        cloned.write_all(buf)
    }
}

/// Persists resume metadata via temp-file + rename so a crash mid-save never
/// leaves a truncated `.ridm.json` file.
pub fn save_sidecar_atomic(sidecar_path: &Path, snapshot: &DownloadJobSnapshot) -> io::Result<()> {
    if let Some(parent) = sidecar_path.parent() {
        fs::create_dir_all(parent)?;
    }
    let tmp_path = sidecar_path.with_extension("json.tmp");
    let json = serde_json::to_vec_pretty(snapshot)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
    fs::write(&tmp_path, json)?;
    if sidecar_path.exists() {
        // Windows `rename` can fail when replacing if destination has sharing
        // issues or older attributes; removing prior sidecar first is safe
        // because `.json.tmp` is already flushed.
        let _ = fs::remove_file(sidecar_path);
    }
    fs::rename(&tmp_path, sidecar_path)?;
    Ok(())
}

/// Promotes a completed `.ridm.part` file to its final name and removes its sidecar.
///
/// If a file with the same name already exists in `save_dir`, we pick a unique
/// `name (1).ext` path instead of silently clobbering existing user files.
pub fn finalize_part_file(
    part_path: &Path,
    desired_final_path: &Path,
    sidecar_path: &Path,
) -> io::Result<PathBuf> {
    let target = unique_available_path(desired_final_path);
    fs::rename(part_path, &target)?;
    if sidecar_path.exists() {
        let _ = fs::remove_file(sidecar_path);
    }
    Ok(target)
}

/// Removes temporary partial and sidecar files on user cancellation.
pub fn cleanup_partial_files(part_path: &Path, sidecar_path: &Path) {
    if part_path.exists() {
        let _ = fs::remove_file(part_path);
    }
    if sidecar_path.exists() {
        let _ = fs::remove_file(sidecar_path);
    }
}

fn unique_available_path(desired: &Path) -> PathBuf {
    if !desired.exists() {
        return desired.to_path_buf();
    }

    let parent = desired.parent().unwrap_or_else(|| Path::new("."));
    let stem = desired
        .file_stem()
        .and_then(|s| s.to_str())
        .unwrap_or("download");
    let ext = desired.extension().and_then(|s| s.to_str());

    for index in 1..10_000 {
        let candidate_name = match ext {
            Some(e) if !e.is_empty() => format!("{stem} ({index}).{e}"),
            _ => format!("{stem} ({index})"),
        };
        let candidate = parent.join(candidate_name);
        if !candidate.exists() {
            return candidate;
        }
    }
    desired.to_path_buf()
}
