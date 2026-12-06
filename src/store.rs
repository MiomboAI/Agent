//! Private atomic persistence, `.env` loading, UTC formatting, and kernel state stores.
//!
//! All state files are written atomically with mode `0600` inside `0700` directories;
//! symlinks and non-regular destinations are rejected.

use crate::error::{Error, Result};
use crate::protocol::{Address, Event};
use serde::{Deserialize, Serialize};
use std::ffi::OsString;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

static TEMP_SEQ: AtomicU64 = AtomicU64::new(0);
static ID_SEQ: AtomicU64 = AtomicU64::new(0);

/// Maximum delay accepted by [`TimerStore::schedule`] (7 days).
pub const MAX_TIMER_DELAY_SECS: u64 = 7 * 24 * 60 * 60;
/// Maximum pending timers per agent.
pub const MAX_PENDING_TIMERS: usize = 32;
/// Maximum prompt characters in a scheduled wake-up.
pub const MAX_TIMER_PROMPT_CHARS: usize = 4000;

/// Standard directory layout for an agent instance rooted at `root`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Layout {
    root: PathBuf,
    socket_override: Option<PathBuf>,
    env_override: Option<PathBuf>,
}

impl Layout {
    /// Construct an isolated layout rooted at `root` (ignores process env overrides).
    #[must_use]
    pub fn new(root: PathBuf) -> Self {
        Self {
            root,
            socket_override: None,
            env_override: None,
        }
    }

    /// Resolve `AGENT_ROOT`, `AGENT_SOCK`, and `AGENT_ENV_FILE` from the process environment.
    #[must_use]
    pub fn from_env() -> Self {
        let root = std::env::var_os("AGENT_ROOT")
            .filter(|v| !v.is_empty())
            .map(PathBuf::from)
            .unwrap_or_else(|| std::env::current_dir().unwrap_or_else(|_| PathBuf::from(".")));
        let socket_override = std::env::var_os("AGENT_SOCK")
            .filter(|v| !v.is_empty())
            .map(PathBuf::from);
        let env_override = std::env::var_os("AGENT_ENV_FILE")
            .filter(|v| !v.is_empty())
            .map(PathBuf::from);
        Self {
            root,
            socket_override,
            env_override,
        }
    }

    /// Root directory of this agent instance.
    #[must_use]
    pub fn root(&self) -> &Path {
        &self.root
    }

    /// Path to `identity.md`.
    #[must_use]
    pub fn identity_path(&self) -> PathBuf {
        self.root.join("identity.md")
    }

    /// Path to `system.md`.
    #[must_use]
    pub fn system_path(&self) -> PathBuf {
        self.root.join("system.md")
    }

    /// Path to `.env` (overridable by `AGENT_ENV_FILE` via [`Layout::from_env`]).
    #[must_use]
    pub fn env_path(&self) -> PathBuf {
        self.env_override
            .clone()
            .unwrap_or_else(|| self.root.join(".env"))
    }

    /// Runtime socket directory (`run/`).
    #[must_use]
    pub fn run_dir(&self) -> PathBuf {
        self.root.join("run")
    }

    /// Comms Bus Unix socket (`run/agent.sock`, overridable by `AGENT_SOCK` via [`Layout::from_env`]).
    #[must_use]
    pub fn socket_path(&self) -> PathBuf {
        self.socket_override
            .clone()
            .unwrap_or_else(|| self.run_dir().join("agent.sock"))
    }

    /// Boot readiness handshake file (`run/ready`).
    #[must_use]
    pub fn ready_path(&self) -> PathBuf {
        self.run_dir().join("ready")
    }

    /// Binary release directory (`bin/`).
    #[must_use]
    pub fn bin_dir(&self) -> PathBuf {
        self.root.join("bin")
    }

    /// Staged immutable release binaries (`bin/releases/`).
    #[must_use]
    pub fn releases_dir(&self) -> PathBuf {
        self.bin_dir().join("releases")
    }

    /// Active kernel binary symlink (`bin/current`).
    #[must_use]
    pub fn current_bin(&self) -> PathBuf {
        self.bin_dir().join("current")
    }

    /// Previous known-good kernel binary symlink (`bin/previous`).
    #[must_use]
    pub fn previous_bin(&self) -> PathBuf {
        self.bin_dir().join("previous")
    }

    /// State root (`state/`).
    #[must_use]
    pub fn state_dir(&self) -> PathBuf {
        self.root.join("state")
    }

    /// Durable inbound event spool (`state/inbox/`).
    #[must_use]
    pub fn inbox_dir(&self) -> PathBuf {
        self.state_dir().join("inbox")
    }

    /// Per-address conversation files (`state/threads/`).
    #[must_use]
    pub fn threads_dir(&self) -> PathBuf {
        self.state_dir().join("threads")
    }

    /// Pending wake-up timer store (`state/timers.json`).
    #[must_use]
    pub fn timers_path(&self) -> PathBuf {
        self.state_dir().join("timers.json")
    }

    /// Metadata about the last promotion/reload (`state/last-promote.json`).
    #[must_use]
    pub fn promote_meta_path(&self) -> PathBuf {
        self.state_dir().join("last-promote.json")
    }

    /// Create all runtime and state directories with private `0700` permissions.
    ///
    /// # Errors
    ///
    /// Returns an I/O error if any directory cannot be created.
    pub fn ensure_dirs(&self) -> Result<()> {
        for dir in [
            self.run_dir(),
            self.bin_dir(),
            self.releases_dir(),
            self.state_dir(),
            self.inbox_dir(),
            self.threads_dir(),
        ] {
            create_private_dirs(&dir)?;
        }
        Ok(())
    }
}

/// Current Unix time in milliseconds.
#[must_use]
pub fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

/// Generate a monotonic, process-unique ID suitable for events and timers.
#[must_use]
pub fn next_id(prefix: &str) -> String {
    let ts = now_ms();
    let pid = std::process::id();
    let seq = ID_SEQ.fetch_add(1, Ordering::Relaxed);
    format!("{prefix}-{ts:013}-{pid}-{seq}")
}

/// Convert Unix milliseconds to UTC civil components `(y, mo, d, h, mi, s, ms)`.
#[must_use]
pub fn utc_civil(ms: u64) -> (i64, u32, u32, u32, u32, u32, u32) {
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
    (year, m as u32, d as u32, hour, minute, second, millis)
}

/// Format Unix milliseconds as ISO-8601 UTC (`2026-12-05T23:55:00.000Z`).
#[must_use]
pub fn iso_utc(ms: u64) -> String {
    let (y, mo, d, h, mi, s, milli) = utc_civil(ms);
    format!("{y:04}-{mo:02}-{d:02}T{h:02}:{mi:02}:{s:02}.{milli:03}Z")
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

/// Load key=value pairs from `.env` into the process environment without overwriting
/// variables already set. Missing files are ignored.
pub fn load_env_file(path: &Path) {
    let Ok(text) = fs::read_to_string(path) else {
        return;
    };
    for line in text.lines() {
        let Some((key, value)) = parse_env_line(line) else {
            continue;
        };
        if std::env::var_os(key).is_none() {
            std::env::set_var(key, value);
        }
    }
}

fn parse_env_line(line: &str) -> Option<(&str, &str)> {
    let trimmed = line.trim();
    if trimmed.is_empty() || trimmed.starts_with('#') {
        return None;
    }
    let (key, rest) = trimmed.split_once('=')?;
    let key = key.trim();
    if key.is_empty()
        || !key
            .chars()
            .all(|c| c.is_ascii_uppercase() || c.is_ascii_digit() || c == '_')
    {
        return None;
    }
    let mut value = rest.trim();
    if value.len() >= 2
        && ((value.starts_with('"') && value.ends_with('"'))
            || (value.starts_with('\'') && value.ends_with('\'')))
    {
        value = &value[1..value.len() - 1];
    }
    Some((key, value))
}

/// Create `path` and any missing parent directories with mode `0700`.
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

fn require_regular_or_missing(path: &Path) -> io::Result<()> {
    match fs::symlink_metadata(path) {
        Ok(meta) if meta.file_type().is_file() => Ok(()),
        Ok(_) => Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "destination must be a regular file",
        )),
        Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(err) => Err(err),
    }
}

/// Atomically write `bytes` to `path` with mode `0600`, fsyncing both file and parent dir.
///
/// # Errors
///
/// Returns an error if `path` is a symlink/non-regular file or if any filesystem step fails.
pub fn write_private_atomic(path: &Path, bytes: &[u8]) -> Result<()> {
    require_regular_or_missing(path)
        .map_err(|err| Error::io(format!("validating {}", path.display()), err))?;
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    create_private_dirs(parent)?;
    let name = path
        .file_name()
        .ok_or_else(|| Error::invalid_input("destination has no filename"))?;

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
            Err(err) => {
                return Err(Error::io(
                    format!("creating temp file {}", candidate.display()),
                    err,
                ));
            }
        }
    };

    let write_res = (|| -> io::Result<()> {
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

    if let Err(err) = write_res {
        let _ = fs::remove_file(&tmp_path);
        return Err(Error::io(format!("atomic write {}", path.display()), err));
    }
    Ok(())
}

/// Atomically serialize `value` as pretty JSON with mode `0600`.
///
/// # Errors
///
/// Returns an error if serialization or atomic persistence fails.
pub fn write_json_atomic<T: Serialize>(path: &Path, value: &T) -> Result<()> {
    let mut bytes = serde_json::to_vec_pretty(value)?;
    bytes.push(b'\n');
    write_private_atomic(path, &bytes)
}

/// Atomically replace a symlink at `link` so it points to `target`.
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
        .ok_or_else(|| Error::invalid_input("symlink path has no filename"))?;
    let mut tmp_name = OsString::from(".");
    tmp_name.push(name);
    tmp_name.push(format!(
        ".{}.{}.lnk",
        std::process::id(),
        TEMP_SEQ.fetch_add(1, Ordering::Relaxed)
    ));
    let tmp = parent.join(tmp_name);
    std::os::unix::fs::symlink(target, &tmp)
        .map_err(|err| Error::io(format!("creating temp symlink {}", tmp.display()), err))?;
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

/// Durable file-backed event spool in `state/inbox/`.
///
/// Each event is written atomically before acknowledgment and deleted only after the
/// corresponding turn completes, ensuring zero lost events across crashes or reloads.
#[derive(Debug, Clone)]
pub struct InboxSpool {
    dir: PathBuf,
}

/// One spooled event on disk paired with its spool file path.
#[derive(Debug, Clone)]
pub struct SpooledEvent {
    /// Path to remove once processed.
    pub path: PathBuf,
    /// Deserialized event.
    pub event: Event,
}

impl InboxSpool {
    /// Open an inbox spool rooted at `dir`.
    #[must_use]
    pub fn new(dir: PathBuf) -> Self {
        Self { dir }
    }

    /// Persist `event` atomically and return its spool path.
    ///
    /// # Errors
    ///
    /// Returns an error if the file cannot be written.
    pub fn push(&self, event: &Event) -> Result<PathBuf> {
        create_private_dirs(&self.dir)?;
        let seq = ID_SEQ.fetch_add(1, Ordering::Relaxed);
        let safe_id: String = event
            .id
            .chars()
            .filter(|c| c.is_ascii_alphanumeric() || *c == '-' || *c == '_')
            .take(48)
            .collect();
        let filename = format!("{:013}-{:06}-{}.json", event.ts_ms, seq, safe_id);
        let path = self.dir.join(filename);
        write_json_atomic(&path, event)?;
        Ok(path)
    }

    /// Load all pending spooled events in chronological filename order.
    ///
    /// # Errors
    ///
    /// Returns an error if the inbox directory cannot be read.
    pub fn load_pending(&self) -> Result<Vec<SpooledEvent>> {
        if !self.dir.exists() {
            return Ok(Vec::new());
        }
        let mut entries: Vec<PathBuf> = fs::read_dir(&self.dir)
            .map_err(|err| Error::io(format!("reading inbox {}", self.dir.display()), err))?
            .filter_map(|entry| entry.ok().map(|e| e.path()))
            .filter(|p| {
                p.extension().is_some_and(|ext| ext == "json")
                    && !p
                        .file_name()
                        .and_then(|n| n.to_str())
                        .is_some_and(|n| n.starts_with('.'))
            })
            .collect();
        entries.sort();

        let mut events = Vec::with_capacity(entries.len());
        for path in entries {
            let raw = match fs::read_to_string(&path) {
                Ok(raw) => raw,
                Err(err) => {
                    eprintln!("inbox: skipping unreadable {}: {err}", path.display());
                    continue;
                }
            };
            match serde_json::from_str::<Event>(&raw) {
                Ok(event) => events.push(SpooledEvent { path, event }),
                Err(err) => {
                    eprintln!("inbox: skipping corrupt {}: {err}", path.display());
                }
            }
        }
        Ok(events)
    }

    /// Remove a processed spool file. Missing files are ignored.
    pub fn complete(&self, path: &Path) {
        if let Err(err) = fs::remove_file(path) {
            if err.kind() != io::ErrorKind::NotFound {
                eprintln!("inbox: could not remove {}: {err}", path.display());
            }
        }
    }
}

/// Persisted state for one conversation address (`state/threads/<hash>.json`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ThreadRecord {
    /// Conversation address.
    pub addr: Address,
    /// Engine session/conversation ID for resuming turns.
    pub session_id: Option<String>,
    /// Last model name reported by the engine, if any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_model: Option<String>,
    /// Unix milliseconds of the last completed turn.
    pub updated_ms: u64,
}

/// Per-address conversation store backed by one file per address.
#[derive(Debug, Clone)]
pub struct ThreadStore {
    dir: PathBuf,
}

impl ThreadStore {
    /// Open a thread store rooted at `dir`.
    #[must_use]
    pub fn new(dir: PathBuf) -> Self {
        Self { dir }
    }

    /// Compute the deterministic file path for `addr`.
    #[must_use]
    pub fn path_for(&self, addr: &Address) -> PathBuf {
        self.dir.join(format!("{}.json", fnv1a_hex(addr.as_str())))
    }

    /// Compute the latest reply archive path for system addresses without an adapter.
    #[must_use]
    pub fn last_reply_path(&self, addr: &Address) -> PathBuf {
        self.dir
            .join(format!("{}.last_reply.txt", fnv1a_hex(addr.as_str())))
    }

    /// Load the thread record for `addr`, or `None` if this is a fresh conversation.
    ///
    /// # Errors
    ///
    /// Returns an error if the file exists but cannot be read or parsed.
    pub fn load(&self, addr: &Address) -> Result<Option<ThreadRecord>> {
        let path = self.path_for(addr);
        match fs::read_to_string(&path) {
            Ok(raw) => Ok(Some(serde_json::from_str(&raw)?)),
            Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(err) => Err(Error::io(format!("reading thread {}", path.display()), err)),
        }
    }

    /// Persist `record` atomically.
    ///
    /// # Errors
    ///
    /// Returns an error if writing fails.
    pub fn save(&self, record: &ThreadRecord) -> Result<()> {
        let path = self.path_for(&record.addr);
        write_json_atomic(&path, record)
    }

    /// Count stored threads on disk.
    #[must_use]
    pub fn count(&self) -> usize {
        fs::read_dir(&self.dir)
            .ok()
            .map(|iter| {
                iter.filter_map(|e| e.ok())
                    .filter(|e| e.path().extension().is_some_and(|ext| ext == "json"))
                    .count()
            })
            .unwrap_or(0)
    }
}

/// One durable scheduled wake-up stored in `state/timers.json`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TimerEntry {
    /// Unique timer identifier.
    pub id: String,
    /// Conversation address to wake up.
    pub addr: Address,
    /// Prompt delivered as a wake-up signal.
    pub prompt: String,
    /// Unix milliseconds when this timer becomes due.
    pub fire_at_ms: u64,
    /// Unix milliseconds when this timer was created.
    pub created_ms: u64,
}

/// Durable one-shot wake-up timer store backed by `state/timers.json`.
#[derive(Debug, Clone)]
pub struct TimerStore {
    path: PathBuf,
}

impl TimerStore {
    /// Open a timer store at `path`.
    #[must_use]
    pub fn new(path: PathBuf) -> Self {
        Self { path }
    }

    /// Load all pending timers sorted by `fire_at_ms`.
    ///
    /// # Errors
    ///
    /// Returns an error if the file exists but is unreadable or malformed JSON.
    pub fn load(&self) -> Result<Vec<TimerEntry>> {
        match fs::read_to_string(&self.path) {
            Ok(raw) => {
                let mut entries: Vec<TimerEntry> = serde_json::from_str(&raw)?;
                entries.sort_by_key(|t| (t.fire_at_ms, t.created_ms));
                Ok(entries)
            }
            Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(Vec::new()),
            Err(err) => Err(Error::io(
                format!("reading timers {}", self.path.display()),
                err,
            )),
        }
    }

    /// Validate and schedule a new one-shot wake-up timer.
    ///
    /// # Errors
    ///
    /// Returns an error if `delay_secs` is out of bounds, `prompt` is empty or too long,
    /// the pending timer cap is reached, or persistence fails.
    pub fn schedule(
        &self,
        addr: Address,
        delay_secs: u64,
        prompt: &str,
        now: u64,
    ) -> Result<TimerEntry> {
        if !(1..=MAX_TIMER_DELAY_SECS).contains(&delay_secs) {
            return Err(Error::invalid_input(format!(
                "delay_secs must be between 1 and {MAX_TIMER_DELAY_SECS}"
            )));
        }
        let prompt = prompt.trim();
        if prompt.is_empty() || prompt.chars().count() > MAX_TIMER_PROMPT_CHARS {
            return Err(Error::invalid_input(format!(
                "prompt must be non-empty and at most {MAX_TIMER_PROMPT_CHARS} chars"
            )));
        }
        let mut timers = self.load()?;
        if timers.len() >= MAX_PENDING_TIMERS {
            return Err(Error::invalid_input(format!(
                "at most {MAX_PENDING_TIMERS} timers may be pending"
            )));
        }
        let delay_ms = delay_secs
            .checked_mul(1_000)
            .ok_or_else(|| Error::invalid_input("delay overflow"))?;
        let fire_at_ms = now
            .checked_add(delay_ms)
            .ok_or_else(|| Error::invalid_input("fire_at overflow"))?;
        let entry = TimerEntry {
            id: next_id("tmr"),
            addr,
            prompt: prompt.to_string(),
            fire_at_ms,
            created_ms: now,
        };
        timers.push(entry.clone());
        timers.sort_by_key(|t| (t.fire_at_ms, t.created_ms));
        write_json_atomic(&self.path, &timers)?;
        Ok(entry)
    }

    /// Remove and return all timers with `fire_at_ms <= now`, committing remaining timers
    /// durably before returning (at-most-once delivery).
    ///
    /// # Errors
    ///
    /// Returns an error if loading or committing the updated file fails.
    pub fn pop_due(&self, now: u64) -> Result<Vec<TimerEntry>> {
        let timers = self.load()?;
        let (due, remaining): (Vec<_>, Vec<_>) = timers
            .into_iter()
            .partition(|entry| entry.fire_at_ms <= now);
        if !due.is_empty() {
            write_json_atomic(&self.path, &remaining)?;
        }
        Ok(due)
    }

    /// Cancel one pending timer by ID. Returns `true` if a timer was removed.
    ///
    /// # Errors
    ///
    /// Returns an error if reading or committing fails.
    pub fn cancel(&self, id: &str) -> Result<bool> {
        let mut timers = self.load()?;
        let before = timers.len();
        timers.retain(|t| t.id != id);
        let removed = timers.len() != before;
        if removed {
            write_json_atomic(&self.path, &timers)?;
        }
        Ok(removed)
    }

    /// Return the earliest pending `fire_at_ms`, if any.
    ///
    /// # Errors
    ///
    /// Returns an error if the store is corrupt.
    pub fn next_deadline_ms(&self) -> Result<Option<u64>> {
        Ok(self.load()?.first().map(|t| t.fire_at_ms))
    }
}

/// Metadata recorded by `agent ctl promote` so Layer 0 knows which address to report
/// a rollback crash to if the promoted binary fails boot.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PromoteMeta {
    /// Target address to notify on rollback.
    pub notify_addr: Address,
    /// Release binary path that was promoted.
    pub release_path: String,
    /// Unix timestamp in milliseconds when promoted.
    pub promoted_ms: u64,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::EventKind;

    fn temp_dir(tag: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "agent-v2-store-{tag}-{}-{}",
            std::process::id(),
            TEMP_SEQ.fetch_add(1, Ordering::Relaxed)
        ));
        create_private_dirs(&dir).expect("temp dir");
        dir
    }

    #[test]
    fn private_atomic_writes_reject_symlinks_and_set_0600() {
        let dir = temp_dir("atomic");
        let file = dir.join("secret.json");
        write_private_atomic(&file, b"hello").expect("write");
        let mode = fs::metadata(&file).expect("meta").permissions().mode() & 0o777;
        assert_eq!(mode, 0o600);

        let link = dir.join("link.json");
        std::os::unix::fs::symlink(&file, &link).expect("symlink");
        assert!(write_private_atomic(&link, b"nope").is_err());
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn inbox_spool_persists_chronologically_and_deletes_cleanly() {
        let dir = temp_dir("inbox");
        let spool = InboxSpool::new(dir.join("inbox"));
        let addr = Address::try_new("cli:local").expect("addr");
        let e2 = Event {
            id: "two".into(),
            addr: addr.clone(),
            kind: EventKind::Message,
            sender: "user".into(),
            text: "second".into(),
            ts_ms: 2_000,
            from_bot: false,
            ambient: false,
            addressed_to_other: false,
        };
        let e1 = Event {
            id: "one".into(),
            ts_ms: 1_000,
            text: "first".into(),
            ..e2.clone()
        };
        let p2 = spool.push(&e2).expect("push 2");
        let p1 = spool.push(&e1).expect("push 1");

        let pending = spool.load_pending().expect("load");
        assert_eq!(pending.len(), 2);
        assert_eq!(pending[0].event.id, "one");
        assert_eq!(pending[1].event.id, "two");

        spool.complete(&p1);
        spool.complete(&p2);
        assert!(spool.load_pending().expect("empty").is_empty());
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn timers_validate_pop_due_and_cancel() {
        let dir = temp_dir("timers");
        let store = TimerStore::new(dir.join("timers.json"));
        let addr = Address::try_new("slack:dm:D1").expect("addr");

        assert!(store.schedule(addr.clone(), 0, "bad", 1_000).is_err());
        assert!(store.schedule(addr.clone(), 10, "   ", 1_000).is_err());

        let t1 = store.schedule(addr.clone(), 5, "soon", 1_000).expect("t1");
        let t2 = store
            .schedule(addr.clone(), 60, "later", 1_000)
            .expect("t2");
        assert_eq!(store.next_deadline_ms().expect("next"), Some(6_000));

        let due = store.pop_due(6_000).expect("pop");
        assert_eq!(due, vec![t1]);
        assert_eq!(store.load().expect("rest"), vec![t2.clone()]);

        assert!(store.cancel(&t2.id).expect("cancel"));
        assert!(!store.cancel(&t2.id).expect("cancel again"));
        assert!(store.load().expect("empty").is_empty());
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn utc_formatting_matches_iso_8601() {
        assert_eq!(iso_utc(1_793_450_096_789), "2026-10-31T12:34:56.789Z");
    }
}
