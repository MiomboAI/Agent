//! Time, hashing, `.env` loading, and atomic `0600`/`0700` filesystem primitives.

use crate::error::{Error, Result};
use serde::Serialize;
use std::ffi::OsString;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

static TEMP_SEQ: AtomicU64 = AtomicU64::new(0);
static ID_SEQ: AtomicU64 = AtomicU64::new(0);

pub(super) fn next_seq() -> u64 {
    ID_SEQ.fetch_add(1, Ordering::Relaxed)
}

#[cfg(test)]
pub(super) fn next_temp_seq() -> u64 {
    TEMP_SEQ.fetch_add(1, Ordering::Relaxed)
}

/// Current Unix timestamp in milliseconds.
#[must_use]
pub fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

/// Generate a monotonic, process-unique ID.
#[must_use]
pub fn next_id(prefix: &str) -> String {
    let ts = now_ms();
    let pid = std::process::id();
    let seq = next_seq();
    format!("{prefix}-{ts:013}-{pid}-{seq}")
}

/// Format Unix milliseconds as ISO-8601 UTC (`2026-12-05T23:55:00.000Z`).
#[must_use]
pub fn iso_utc(ms: u64) -> String {
    let days = (ms / 86_400_000) as i64;
    let rem = ms % 86_400_000;
    let hour = (rem / 3_600_000) as u32;
    let minute = (rem % 3_600_000 / 60_000) as u32;
    let second = (rem % 60_000 / 1_000) as u32;
    let millis = (rem % 1_000) as u32;
    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = if m <= 2 { y + 1 } else { y };
    format!("{year:04}-{m:02}-{d:02}T{hour:02}:{minute:02}:{second:02}.{millis:03}Z")
}

/// Stable 64-bit FNV-1a hex digest for filesystem-safe address filenames.
#[must_use]
pub fn fnv1a_hex(input: &str) -> String {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for byte in input.as_bytes() {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    format!("{hash:016x}")
}

/// Load key=value pairs from `.env` without overriding existing environment variables.
pub fn load_env_file(path: &Path) {
    let Ok(text) = fs::read_to_string(path) else {
        return;
    };
    for line in text.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            continue;
        }
        let Some((key, rest)) = trimmed.split_once('=') else {
            continue;
        };
        let key = key.trim();
        if key.is_empty()
            || !key
                .chars()
                .all(|c| c.is_ascii_uppercase() || c.is_ascii_digit() || c == '_')
            || std::env::var_os(key).is_some()
        {
            continue;
        }
        let mut val = rest.trim();
        if val.len() >= 2
            && ((val.starts_with('"') && val.ends_with('"'))
                || (val.starts_with('\'') && val.ends_with('\'')))
        {
            val = &val[1..val.len() - 1];
        }
        std::env::set_var(key, val);
    }
}

/// Create `path` and missing parent directories with mode `0700`.
///
/// # Errors
///
/// Returns an I/O error if directory creation fails.
pub fn create_private_dirs(path: &Path) -> Result<()> {
    fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(path)
        .map_err(|err| Error::io(format!("creating private dir {}", path.display()), err))
}

/// Atomically write `bytes` to `path` with mode `0600` (rejecting symlinks/non-regular files).
///
/// # Errors
///
/// Returns an error if `path` is not a regular file or persistence fails.
pub fn write_private_atomic(path: &Path, bytes: &[u8]) -> Result<()> {
    match fs::symlink_metadata(path) {
        Ok(meta) if meta.file_type().is_file() => {}
        Ok(_) => {
            return Err(Error::msg(format!(
                "destination must be a regular file: {}",
                path.display()
            )))
        }
        Err(err) if err.kind() == io::ErrorKind::NotFound => {}
        Err(err) => return Err(Error::io(format!("inspecting {}", path.display()), err)),
    }
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    create_private_dirs(parent)?;
    let name = path
        .file_name()
        .ok_or_else(|| Error::msg("destination path has no filename"))?;

    let (tmp_path, mut file) = loop {
        let mut tmp_name = OsString::from(".");
        tmp_name.push(name);
        tmp_name.push(format!(
            ".{}.{}.tmp",
            std::process::id(),
            TEMP_SEQ.fetch_add(1, Ordering::Relaxed)
        ));
        let candidate = parent.join(tmp_name);
        match OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&candidate)
        {
            Ok(file) => break (candidate, file),
            Err(err) if err.kind() == io::ErrorKind::AlreadyExists => continue,
            Err(err) => return Err(Error::io(format!("creating {}", candidate.display()), err)),
        }
    };

    let res = (|| -> io::Result<()> {
        file.write_all(bytes)?;
        file.sync_all()?;
        fs::set_permissions(&tmp_path, fs::Permissions::from_mode(0o600))?;
        drop(file);
        fs::rename(&tmp_path, path)?;
        if let Ok(dir) = File::open(parent) {
            let _ = dir.sync_all();
        }
        Ok(())
    })();
    if let Err(err) = res {
        let _ = fs::remove_file(&tmp_path);
        return Err(Error::io(format!("atomic write {}", path.display()), err));
    }
    Ok(())
}

/// Serialize `value` as pretty JSON and persist via [`write_private_atomic`].
///
/// # Errors
///
/// Returns an error if serialization or atomic persistence fails.
pub fn write_json_atomic<T: Serialize>(path: &Path, value: &T) -> Result<()> {
    let mut bytes = serde_json::to_vec_pretty(value)?;
    bytes.push(b'\n');
    write_private_atomic(path, &bytes)
}

/// Atomically replace a symlink at `link` pointing to `target`.
///
/// # Errors
///
/// Returns an error if symlink creation or rename fails.
pub fn replace_symlink_atomic(link: &Path, target: &Path) -> Result<()> {
    let parent = link
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    create_private_dirs(parent)?;
    let name = link
        .file_name()
        .ok_or_else(|| Error::msg("symlink path has no filename"))?;
    let mut tmp_name = OsString::from(".");
    tmp_name.push(name);
    tmp_name.push(format!(
        ".{}.{}.lnk",
        std::process::id(),
        TEMP_SEQ.fetch_add(1, Ordering::Relaxed)
    ));
    let tmp = parent.join(tmp_name);
    std::os::unix::fs::symlink(target, &tmp)
        .map_err(|err| Error::io(format!("creating symlink {}", tmp.display()), err))?;
    if let Err(err) = fs::rename(&tmp, link) {
        let _ = fs::remove_file(&tmp);
        return Err(Error::io(
            format!("swapping symlink {}", link.display()),
            err,
        ));
    }
    if let Ok(dir) = File::open(parent) {
        let _ = dir.sync_all();
    }
    Ok(())
}

/// List non-hidden `.json` files in `dir` sorted lexicographically by path.
pub(super) fn list_sorted_json(dir: &Path) -> Result<Vec<PathBuf>> {
    if !dir.exists() {
        return Ok(Vec::new());
    }
    let mut files: Vec<PathBuf> = fs::read_dir(dir)
        .map_err(|err| Error::io(format!("reading {}", dir.display()), err))?
        .filter_map(|e| e.ok().map(|entry| entry.path()))
        .filter(|p| {
            p.extension().is_some_and(|ext| ext == "json")
                && !p
                    .file_name()
                    .and_then(|n| n.to_str())
                    .is_some_and(|n| n.starts_with('.'))
        })
        .collect();
    files.sort();
    Ok(files)
}

/// Sanitize an identifier for safe inclusion in spool filenames.
pub(super) fn sanitize_stem(id: &str) -> String {
    id.chars()
        .filter(|c| c.is_ascii_alphanumeric() || *c == '-' || *c == '_')
        .take(48)
        .collect()
}
