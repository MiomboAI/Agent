//! Lock-free file spools (`inbox/`, `outbox/`, `threads/`, `timers/`) and L2 `EventLog`.

use super::fs::{
    create_private_dirs, fnv1a_hex, iso_utc, list_sorted_json, next_id, next_seq, now_ms,
    sanitize_stem, write_json_atomic, write_private_atomic,
};
use super::{Address, Event, EventKind, Outbound, TrustTier};
use crate::error::{Error, Result};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::HashSet;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::time::Duration;

/// Maximum timer delay (7 days).
pub const MAX_TIMER_DELAY_SECS: u64 = 7 * 24 * 60 * 60;
/// Maximum pending timers per instance.
pub const MAX_PENDING_TIMERS: usize = 32;
/// Maximum characters in a timer prompt.
pub const MAX_TIMER_PROMPT_CHARS: usize = 4_000;
const CORRUPT_QUARANTINE_GRACE: Duration = Duration::from_millis(500);

/// One spooled inbound event on disk paired with its file path.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SpooledEvent {
    /// File path to unlink once processed.
    pub path: PathBuf,
    /// Deserialized event.
    pub event: Event,
}

/// Durable inbound event directory (`state/inbox/`).
#[derive(Debug, Clone)]
pub struct InboxSpool {
    dir: PathBuf,
}

impl InboxSpool {
    /// Open an inbox spool at `dir`.
    #[must_use]
    pub fn new(dir: PathBuf) -> Self {
        Self { dir }
    }

    /// Persist `event` atomically and return its path.
    ///
    /// # Errors
    ///
    /// Returns an error if persistence fails.
    pub fn push(&self, event: &Event) -> Result<PathBuf> {
        let seq = next_seq();
        let pid = std::process::id();
        let filename = format!(
            "{:013}-{:06}-{}-{}.json",
            event.ts_ms,
            seq,
            pid,
            sanitize_stem(&event.id)
        );
        let path = self.dir.join(filename);
        write_json_atomic(&path, event)?;
        Ok(path)
    }

    /// Load all pending events in chronological filename order.
    ///
    /// # Errors
    ///
    /// Returns an error if the directory cannot be listed.
    pub fn scan(&self) -> Result<Vec<SpooledEvent>> {
        self.scan_excluding(&HashSet::new())
    }

    /// Load only newly arrived pending events whose paths are not in `already_seen`.
    /// Corrupt files older than the quarantine grace window are moved to `.corrupt/` once so
    /// malformed payloads cannot cause an infinite poll/log storm.
    ///
    /// # Errors
    ///
    /// Returns an error if the directory cannot be listed.
    pub fn scan_excluding(&self, already_seen: &HashSet<PathBuf>) -> Result<Vec<SpooledEvent>> {
        let mut out = Vec::new();
        for path in list_sorted_json(&self.dir)? {
            if already_seen.contains(&path) {
                continue;
            }
            match fs::read_to_string(&path) {
                Ok(raw) => match serde_json::from_str::<Event>(&raw) {
                    Ok(event) => out.push(SpooledEvent { path, event }),
                    Err(err) => {
                        if is_older_than(&path, CORRUPT_QUARANTINE_GRACE) {
                            eprintln!("inbox: quarantining corrupt {} ({err})", path.display());
                            quarantine_corrupt_file(&self.dir, &path);
                        }
                    }
                },
                Err(err) if err.kind() == io::ErrorKind::NotFound => {}
                Err(err) => {
                    if is_older_than(&path, CORRUPT_QUARANTINE_GRACE) {
                        eprintln!("inbox: quarantining unreadable {} ({err})", path.display());
                        quarantine_corrupt_file(&self.dir, &path);
                    }
                }
            }
        }
        Ok(out)
    }

    /// Count pending files in `state/inbox/`.
    #[must_use]
    pub fn count(&self) -> usize {
        list_sorted_json(&self.dir).map(|v| v.len()).unwrap_or(0)
    }

    /// Increment and persist the delivery-attempt counter for `path`, returning the new count (`1` on first attempt).
    #[must_use]
    pub fn record_attempt(&self, path: &Path) -> u32 {
        let Some(sidecar) = attempt_sidecar_path(path) else {
            return 1;
        };
        let prev = fs::read_to_string(&sidecar)
            .ok()
            .and_then(|s| s.trim().parse::<u32>().ok())
            .unwrap_or(0);
        let next = prev.saturating_add(1);
        let _ = write_private_atomic(&sidecar, format!("{next}\n").as_bytes());
        next
    }

    /// Quarantine a repeatedly failing/poison event into `state/inbox/.poison/` and clean up its attempt marker.
    pub fn quarantine_poison(&self, path: &Path) {
        let poison_dir = self.dir.join(".poison");
        if create_private_dirs(&poison_dir).is_ok() {
            if let Some(name) = path.file_name() {
                let _ = fs::rename(path, poison_dir.join(name));
            }
        }
        if let Some(sidecar) = attempt_sidecar_path(path) {
            let _ = fs::remove_file(sidecar);
        }
    }

    /// Remove a processed event file and its attempt sidecar (ignores `NotFound`).
    pub fn complete(&self, path: &Path) {
        if let Err(err) = fs::remove_file(path) {
            if err.kind() != io::ErrorKind::NotFound {
                eprintln!("inbox: could not remove {}: {err}", path.display());
            }
        }
        if let Some(sidecar) = attempt_sidecar_path(path) {
            let _ = fs::remove_file(sidecar);
        }
    }
}

fn attempt_sidecar_path(path: &Path) -> Option<PathBuf> {
    let parent = path.parent()?;
    let name = path.file_name()?.to_str()?;
    Some(parent.join(format!(".attempts.{name}")))
}

fn is_older_than(path: &Path, age: Duration) -> bool {
    fs::metadata(path)
        .and_then(|m| m.modified())
        .ok()
        .and_then(|mtime| mtime.elapsed().ok())
        .is_some_and(|elapsed| elapsed >= age)
}

fn quarantine_corrupt_file(dir: &Path, path: &Path) {
    let quarantine_dir = dir.join(".corrupt");
    if create_private_dirs(&quarantine_dir).is_err() {
        return;
    }
    let Some(name) = path.file_name() else {
        return;
    };
    let dest = quarantine_dir.join(name);
    let _ = fs::rename(path, dest);
}

/// Durable outbound reply spool (`state/outbox/<plugin>/`).
#[derive(Debug, Clone)]
pub struct OutboxSpool {
    root: PathBuf,
}

impl OutboxSpool {
    /// Open an outbox spool rooted at `root`.
    #[must_use]
    pub fn new(root: PathBuf) -> Self {
        Self { root }
    }

    /// Persist an [`Outbound`] reply atomically into `state/outbox/<plugin>/`.
    ///
    /// # Errors
    ///
    /// Returns an error if persistence fails.
    pub fn push(&self, msg: &Outbound) -> Result<PathBuf> {
        let seq = next_seq();
        let pid = std::process::id();
        let dir = self.root.join(msg.addr.plugin());
        let filename = format!(
            "{:013}-{:06}-{}-{}.json",
            msg.ts_ms,
            seq,
            pid,
            sanitize_stem(&msg.id)
        );
        let path = dir.join(filename);
        write_json_atomic(&path, msg)?;
        Ok(path)
    }
}

/// Persisted session state for one [`Address`] (`state/threads/<hash>.json`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ThreadRecord {
    /// Conversation address.
    pub addr: Address,
    /// Engine session/conversation ID for resuming turns.
    pub session_id: Option<String>,
    /// Last model name reported by the engine plugin, if any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_model: Option<String>,
    /// Unix milliseconds of the last completed turn.
    pub updated_ms: u64,
    /// Optional cumulative + last-turn token/cache/cost telemetry (populated for CLI & API engines).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub usage: Option<serde_json::Value>,
    /// Monotonic revision bumped by control-plane mutations (`reset`, `compact`, `fork`) so an
    /// active turn never overwrites a mid-turn session change.
    #[serde(default)]
    pub revision: u64,
    /// Engine kind owning `session_id` (e.g. `"openai"`, `"anthropic"`, `"claude"`), if known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub engine: Option<String>,
    /// FNV-1a hash of the last system prompt successfully delivered to this session (persisted across restarts).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prompt_hash: Option<u64>,
}

/// Per-address conversation store (`state/threads/`).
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

    /// Deterministic JSON path for `addr`.
    #[must_use]
    pub fn path_for(&self, addr: &Address) -> PathBuf {
        self.dir.join(format!("{}.json", fnv1a_hex(addr.as_str())))
    }

    /// Latest reply path for `system:*` addresses without an external comms plugin.
    #[must_use]
    pub fn last_reply_path(&self, addr: &Address) -> PathBuf {
        self.dir
            .join(format!("{}.last_reply.txt", fnv1a_hex(addr.as_str())))
    }

    /// Load an existing thread record, or `None` for a new conversation.
    ///
    /// # Errors
    ///
    /// Returns an error if the file exists but cannot be read or parsed.
    pub fn load(&self, addr: &Address) -> Result<Option<ThreadRecord>> {
        let path = self.path_for(addr);
        match fs::read_to_string(&path) {
            Ok(raw) => serde_json::from_str(&raw)
                .map(Some)
                .map_err(|err| Error::json(format!("parsing {}", path.display()), err)),
            Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(err) => Err(Error::io(format!("reading {}", path.display()), err)),
        }
    }

    /// Persist `record` atomically.
    ///
    /// # Errors
    ///
    /// Returns an error if writing fails.
    pub fn save(&self, record: &ThreadRecord) -> Result<()> {
        write_json_atomic(&self.path_for(&record.addr), record)
    }

    /// Drop the engine session for `addr` so its next turn starts a fresh conversation
    /// (re-sending `identity.md` + system prompt). Keeps `last_model`; clears usage and `prompt_hash`.
    /// Returns the previous session ID, if any.
    ///
    /// # Errors
    ///
    /// Returns an error if the existing record cannot be read or the new one cannot be written.
    pub fn reset_session(&self, addr: &Address) -> Result<Option<String>> {
        let prev = self.load(addr)?;
        let previous_sid = prev.as_ref().and_then(|r| r.session_id.clone());
        let next_rev = prev.as_ref().map_or(1, |r| r.revision.saturating_add(1));
        self.save(&ThreadRecord {
            addr: addr.clone(),
            session_id: None,
            last_model: prev.as_ref().and_then(|r| r.last_model.clone()),
            updated_ms: now_ms(),
            usage: None,
            revision: next_rev,
            engine: prev.and_then(|r| r.engine),
            prompt_hash: None,
        })?;
        Ok(previous_sid)
    }

    /// Count stored threads on disk.
    #[must_use]
    pub fn count(&self) -> usize {
        list_sorted_json(&self.dir).map(|v| v.len()).unwrap_or(0)
    }

    /// List all stored thread records sorted by most recently updated first.
    ///
    /// # Errors
    ///
    /// Returns an error if the directory cannot be read.
    pub fn list(&self) -> Result<Vec<ThreadRecord>> {
        let mut out = Vec::new();
        for path in list_sorted_json(&self.dir)? {
            if let Ok(raw) = fs::read_to_string(&path) {
                if let Ok(rec) = serde_json::from_str::<ThreadRecord>(&raw) {
                    out.push(rec);
                }
            }
        }
        out.sort_by(|a, b| {
            b.updated_ms
                .cmp(&a.updated_ms)
                .then_with(|| a.addr.cmp(&b.addr))
        });
        Ok(out)
    }
}

/// One durable wake-up timer stored as its own file in `state/timers/`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TimerEntry {
    /// Unique timer identifier.
    pub id: String,
    /// Conversation address to wake up.
    pub addr: Address,
    /// Prompt delivered as a wake-up signal.
    pub prompt: String,
    /// Unix milliseconds when this timer fires.
    pub fire_at_ms: u64,
    /// Unix milliseconds when scheduled.
    pub created_ms: u64,
    /// Optional recurrence interval in seconds (`None` = one-shot).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub interval_secs: Option<u64>,
}

/// Lock-free one-file-per-timer store (`state/timers/<fire_at_ms>-<id>.json`).
#[derive(Debug, Clone)]
pub struct TimerStore {
    dir: PathBuf,
}

impl TimerStore {
    /// Open a timer store rooted at `dir`.
    #[must_use]
    pub fn new(dir: PathBuf) -> Self {
        Self { dir }
    }

    /// Count pending timer files without reading or parsing their JSON bodies.
    #[must_use]
    pub fn count(&self) -> usize {
        list_sorted_json(&self.dir).map(|v| v.len()).unwrap_or(0)
    }

    /// Earliest scheduled `fire_at_ms` parsed from sorted timer filenames, if any.
    #[must_use]
    pub fn next_fire_at_ms(&self) -> Option<u64> {
        list_sorted_json(&self.dir)
            .ok()?
            .into_iter()
            .find_map(|p| parse_timer_filename_ts(&p))
    }

    /// List all pending timers sorted by `(fire_at_ms, created_ms)`.
    ///
    /// # Errors
    ///
    /// Returns an error if the directory cannot be listed.
    pub fn list(&self) -> Result<Vec<TimerEntry>> {
        let mut timers = Vec::new();
        for path in list_sorted_json(&self.dir)? {
            if let Ok(raw) = fs::read_to_string(&path) {
                if let Ok(entry) = serde_json::from_str::<TimerEntry>(&raw) {
                    timers.push(entry);
                }
            }
        }
        timers.sort_by_key(|t| (t.fire_at_ms, t.created_ms));
        Ok(timers)
    }

    /// Validate and atomically create a new one-shot wake-up file.
    ///
    /// # Errors
    ///
    /// Returns an error if arguments are out of range, the pending cap is reached, or I/O fails.
    pub fn schedule(
        &self,
        addr: Address,
        delay_secs: u64,
        prompt: &str,
        now: u64,
    ) -> Result<TimerEntry> {
        self.schedule_with_interval(addr, delay_secs, None, prompt, now)
    }

    /// Validate and atomically create a one-shot or recurring (`interval_secs = Some(s)`) wake-up file.
    ///
    /// # Errors
    ///
    /// Returns an error if arguments are out of range, the pending cap is reached, or I/O fails.
    pub fn schedule_with_interval(
        &self,
        addr: Address,
        delay_secs: u64,
        interval_secs: Option<u64>,
        prompt: &str,
        now: u64,
    ) -> Result<TimerEntry> {
        if !(1..=MAX_TIMER_DELAY_SECS).contains(&delay_secs) {
            return Err(Error::invalid_input(format!(
                "delay_secs must be between 1 and {MAX_TIMER_DELAY_SECS}"
            )));
        }
        if let Some(every) = interval_secs {
            if !(1..=MAX_TIMER_DELAY_SECS).contains(&every) {
                return Err(Error::invalid_input(format!(
                    "interval_secs must be between 1 and {MAX_TIMER_DELAY_SECS}"
                )));
            }
        }
        let prompt = prompt.trim();
        if prompt.is_empty() || prompt.chars().count() > MAX_TIMER_PROMPT_CHARS {
            return Err(Error::invalid_input(format!(
                "prompt must be non-empty and at most {MAX_TIMER_PROMPT_CHARS} chars"
            )));
        }
        if self.count() >= MAX_PENDING_TIMERS {
            return Err(Error::msg(format!(
                "at most {MAX_PENDING_TIMERS} timers may be pending"
            )));
        }
        let fire_at_ms = delay_secs
            .checked_mul(1_000)
            .and_then(|ms| now.checked_add(ms))
            .ok_or_else(|| Error::invalid_input("timer timestamp overflow"))?;
        let entry = TimerEntry {
            id: next_id("tmr"),
            addr,
            prompt: prompt.to_string(),
            fire_at_ms,
            created_ms: now,
            interval_secs,
        };
        let path = self
            .dir
            .join(format!("{:013}-{}.json", entry.fire_at_ms, entry.id));
        write_json_atomic(&path, &entry)?;
        Ok(entry)
    }

    /// List all due timer files (`fire_at_ms <= now`) using filename timestamps to skip future files.
    ///
    /// # Errors
    ///
    /// Returns an error if the directory cannot be listed.
    pub fn list_due(&self, now: u64) -> Result<Vec<(PathBuf, TimerEntry)>> {
        let mut due = Vec::new();
        for path in list_sorted_json(&self.dir)? {
            if let Some(prefix_ts) = parse_timer_filename_ts(&path) {
                if prefix_ts > now {
                    break;
                }
            }
            let Ok(raw) = fs::read_to_string(&path) else {
                continue;
            };
            let Ok(entry) = serde_json::from_str::<TimerEntry>(&raw) else {
                continue;
            };
            if entry.fire_at_ms <= now {
                due.push((path, entry));
            }
        }
        Ok(due)
    }

    /// Recover any `.claiming-<pid>-<seq>-<orig>` timer files left behind by a crashed kernel.
    #[must_use]
    pub fn recover_abandoned_claims(&self) -> usize {
        let Ok(entries) = fs::read_dir(&self.dir) else {
            return 0;
        };
        let mut recovered = 0usize;
        for entry in entries.flatten() {
            let path = entry.path();
            let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
                continue;
            };
            let Some(rest) = name.strip_prefix(".claiming-") else {
                continue;
            };
            let mut parts = rest.splitn(3, '-');
            let (_pid, _seq, orig) = match (parts.next(), parts.next(), parts.next()) {
                (Some(p), Some(s), Some(o))
                    if !p.is_empty() && !s.is_empty() && o.ends_with(".json") =>
                {
                    (p, s, o)
                }
                _ => continue,
            };
            let target = self.dir.join(orig);
            if !target.exists() && fs::rename(&path, &target).is_ok() {
                recovered += 1;
            }
        }
        recovered
    }

    /// Atomically claim `path` via hidden-file rename before delivering/rescheduling.
    ///
    /// Returns `Ok(None)` if the timer was already cancelled or claimed by another worker
    /// (preventing recurring timer resurrection), or `Ok(Some(claim_path))` when owned by caller.
    ///
    /// # Errors
    ///
    /// Returns an I/O error on unexpected filesystem failures other than `NotFound`.
    pub fn claim(&self, path: &Path) -> Result<Option<PathBuf>> {
        let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
            return Ok(None);
        };
        let claimed = self.dir.join(format!(
            ".claiming-{}-{}-{name}",
            std::process::id(),
            next_seq()
        ));
        match fs::rename(path, &claimed) {
            Ok(()) => Ok(Some(claimed)),
            Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(err) => Err(Error::io(format!("claiming timer {}", path.display()), err)),
        }
    }

    /// Complete a fired (or claimed) timer: reschedules recurring timers before unlinking `path`.
    ///
    /// # Errors
    ///
    /// Returns an error if rescheduling a recurring timer fails.
    pub fn finish_fired(&self, path: &Path, entry: &TimerEntry, now: u64) -> Result<()> {
        if let Some(every) = entry.interval_secs.filter(|&s| s > 0) {
            let next_fire = now.saturating_add(every.saturating_mul(1_000));
            let next_entry = TimerEntry {
                fire_at_ms: next_fire,
                ..entry.clone()
            };
            let next_path = self.dir.join(format!(
                "{:013}-{}.json",
                next_entry.fire_at_ms, next_entry.id
            ));
            write_json_atomic(&next_path, &next_entry)?;
        }
        if let Err(err) = fs::remove_file(path) {
            if err.kind() != io::ErrorKind::NotFound {
                return Err(Error::io(
                    format!("removing fired timer {}", path.display()),
                    err,
                ));
            }
        }
        Ok(())
    }

    /// Atomically claim and return all timers with `fire_at_ms <= now`.
    /// Recurring timers (`interval_secs = Some(s)`) are atomically rescheduled only when claimed.
    ///
    /// # Errors
    ///
    /// Returns an error if the directory cannot be listed.
    pub fn pop_due(&self, now: u64) -> Result<Vec<TimerEntry>> {
        let mut due = Vec::new();
        for (path, entry) in self.list_due(now)? {
            let Ok(Some(claimed)) = self.claim(&path) else {
                continue;
            };
            if self.finish_fired(&claimed, &entry, now).is_ok() {
                due.push(entry);
            }
        }
        Ok(due)
    }

    /// Cancel one pending timer by ID. Returns `true` if removed.
    ///
    /// # Errors
    ///
    /// Returns an error if listing fails.
    pub fn cancel(&self, id: &str) -> Result<bool> {
        let suffix = format!("-{id}.json");
        let files = list_sorted_json(&self.dir)?;
        for path in &files {
            if path
                .file_name()
                .and_then(|n| n.to_str())
                .is_some_and(|n| n.ends_with(&suffix))
            {
                return Ok(fs::remove_file(path).is_ok());
            }
        }
        for path in files {
            let Ok(raw) = fs::read_to_string(&path) else {
                continue;
            };
            let Ok(entry) = serde_json::from_str::<TimerEntry>(&raw) else {
                continue;
            };
            if entry.id == id {
                return Ok(fs::remove_file(&path).is_ok());
            }
        }
        Ok(false)
    }
}

fn parse_timer_filename_ts(path: &Path) -> Option<u64> {
    let name = path.file_name()?.to_str()?;
    let (prefix, _) = name.split_once('-')?;
    prefix.parse::<u64>().ok()
}

/// Direction of an immutable L2 [`MemoryRecord`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LogDirection {
    /// Inbound user/bot message or system signal.
    In,
    /// Outbound agent reply.
    Out,
}

/// One verbatim record appended to the L2 immutable event log (`state/memory/events.jsonl`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MemoryRecord {
    /// Monotonic 1-based sequence number across the agent's lifetime.
    pub seq: u64,
    /// Unix timestamp in milliseconds.
    pub ts_ms: u64,
    /// ISO-8601 UTC timestamp for human and SQL readability.
    pub iso_utc: String,
    /// Conversation address.
    pub addr: Address,
    /// Direction (`in` or `out`).
    pub direction: LogDirection,
    /// Event kind (`message` or `signal`).
    pub kind: EventKind,
    /// Sender identifier (`derek`, `agent`, `timer`, `boot`, etc.).
    pub sender: String,
    /// Optional locally verified sender trust tier (`owner` > `lead` > `peer` > `external`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trust: Option<TrustTier>,
    /// Engine session ID active for this turn, if known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_id: Option<String>,
    /// Model reported by the engine plugin, if known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    /// Verbatim message text (never summarized or truncated at ingest).
    pub text: String,
}

#[derive(Serialize)]
struct BorrowedMemoryRecord<'a> {
    seq: u64,
    ts_ms: u64,
    iso_utc: &'a str,
    addr: &'a Address,
    direction: LogDirection,
    kind: EventKind,
    sender: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    trust: Option<TrustTier>,
    #[serde(skip_serializing_if = "Option::is_none")]
    session_id: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    model: Option<&'a str>,
    text: &'a str,
}

#[derive(Debug)]
struct EventLogState {
    next_seq: u64,
    file: Option<File>,
}

/// Append-only L2 verbatim event log (`state/memory/events.jsonl`) with monotonic sequence IDs.
#[derive(Debug)]
pub struct EventLog {
    path: PathBuf,
    state: Mutex<EventLogState>,
}

/// Borrowed fields passed to [`EventLog::append`].
#[derive(Debug, Clone, Copy)]
pub struct NewMemoryEntry<'a> {
    /// Conversation address.
    pub addr: &'a Address,
    /// Direction (`in` or `out`).
    pub direction: LogDirection,
    /// Event kind (`message` or `signal`).
    pub kind: EventKind,
    /// Sender identifier.
    pub sender: &'a str,
    /// Optional locally verified sender trust tier.
    pub trust: Option<TrustTier>,
    /// Active engine session ID, if known.
    pub session_id: Option<&'a str>,
    /// Model name reported by the engine, if known.
    pub model: Option<&'a str>,
    /// Verbatim message text.
    pub text: &'a str,
    /// Unix timestamp in milliseconds.
    pub ts_ms: u64,
}

impl EventLog {
    /// Open or create an immutable event log at `path`, resuming sequence numbers in O(1) RAM
    /// by reading only the tail of the file.
    #[must_use]
    pub fn open(path: PathBuf) -> Self {
        let last_seq = read_last_event_seq(&path).unwrap_or(0);
        Self {
            path,
            state: Mutex::new(EventLogState {
                next_seq: last_seq + 1,
                file: None,
            }),
        }
    }

    /// Highest `seq` persisted in the event log (0 if empty or missing).
    #[must_use]
    pub fn last_seq(&self) -> u64 {
        let guard = self.state.lock().expect("event log lock poisoned");
        guard.next_seq.saturating_sub(1)
    }

    /// Append one verbatim record atomically as a single JSONL line (`0600`) and return its `seq`.
    ///
    /// # Errors
    ///
    /// Returns an error if the parent directory or log file cannot be opened or written.
    pub fn append(&self, entry: NewMemoryEntry<'_>) -> Result<u64> {
        let mut guard = self.state.lock().expect("event log lock poisoned");
        if guard.file.is_none() {
            if let Some(parent) = self.path.parent() {
                if !parent.is_dir() {
                    create_private_dirs(parent)?;
                }
            }
            if let Ok(meta) = fs::symlink_metadata(&self.path) {
                if !meta.file_type().is_file() {
                    return Err(Error::invalid_input(format!(
                        "event log must be a regular file: {}",
                        self.path.display()
                    )));
                }
            }
            let needs_leading_newline = fs::File::open(&self.path)
                .ok()
                .and_then(|mut f| {
                    let len = f.metadata().ok()?.len();
                    if len == 0 {
                        return Some(false);
                    }
                    f.seek(SeekFrom::End(-1)).ok()?;
                    let mut last = [0u8; 1];
                    f.read_exact(&mut last).ok()?;
                    Some(last[0] != b'\n')
                })
                .unwrap_or(false);
            let mut file = OpenOptions::new()
                .create(true)
                .append(true)
                .mode(0o600)
                .open(&self.path)
                .map_err(|err| {
                    Error::io(format!("opening event log {}", self.path.display()), err)
                })?;
            if needs_leading_newline {
                let _ = file.write_all(b"\n");
            }
            guard.file = Some(file);
        }

        let seq = guard.next_seq;
        let iso = iso_utc(entry.ts_ms);
        let record = BorrowedMemoryRecord {
            seq,
            ts_ms: entry.ts_ms,
            iso_utc: &iso,
            addr: entry.addr,
            direction: entry.direction,
            kind: entry.kind,
            sender: entry.sender,
            trust: entry.trust,
            session_id: entry.session_id,
            model: entry.model,
            text: entry.text,
        };
        let mut line = serde_json::to_vec(&record)?;
        line.push(b'\n');

        let file = guard.file.as_mut().expect("event log file opened");
        if let Err(err) = file.write_all(&line).and_then(|()| file.sync_data()) {
            guard.file = None;
            return Err(Error::io(
                format!("appending event log {}", self.path.display()),
                err,
            ));
        }
        guard.next_seq = seq + 1;
        Ok(seq)
    }
}

/// Read the last valid `seq` from a JSONL event log in O(1) memory by seeking backward from EOF.
fn read_last_event_seq(path: &Path) -> Option<u64> {
    let mut file = File::open(path).ok()?;
    let len = file.metadata().ok()?.len();
    if len == 0 {
        return None;
    }
    let mut window: u64 = 64 * 1024;
    loop {
        let start = len.saturating_sub(window);
        file.seek(SeekFrom::Start(start)).ok()?;
        let mut buf = Vec::new();
        file.read_to_end(&mut buf).ok()?;
        let text = String::from_utf8_lossy(&buf);
        let slice = if start > 0 {
            match text.find('\n') {
                Some(idx) => &text[idx + 1..],
                None => {
                    if window >= len {
                        return None;
                    }
                    window = window.saturating_mul(2).min(len);
                    continue;
                }
            }
        } else {
            text.as_ref()
        };
        if let Some(seq) = slice.lines().rev().find_map(|l| {
            let t = l.trim();
            if t.is_empty() {
                return None;
            }
            serde_json::from_str::<Value>(t)
                .ok()
                .and_then(|v| v.get("seq").and_then(Value::as_u64))
        }) {
            return Some(seq);
        }
        if start == 0 {
            return None;
        }
        window = window.saturating_mul(2).min(len);
    }
}
