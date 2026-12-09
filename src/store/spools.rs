//! Lock-free file spools (`inbox/`, `outbox/`, `threads/`, `timers/`) and L2 `EventLog`.

use super::fs::{
    create_private_dirs, fnv1a_hex, iso_utc, list_sorted_json, next_id, next_seq, now_ms,
    sanitize_stem, write_json_atomic,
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

/// Maximum timer delay (7 days).
pub const MAX_TIMER_DELAY_SECS: u64 = 7 * 24 * 60 * 60;
/// Maximum pending timers per instance.
pub const MAX_PENDING_TIMERS: usize = 32;
/// Maximum characters in a timer prompt.
pub const MAX_TIMER_PROMPT_CHARS: usize = 4_000;

/// One spooled inbound event on disk paired with its file path.
#[derive(Debug, Clone)]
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
        let filename = format!(
            "{:013}-{:06}-{}.json",
            event.ts_ms,
            seq,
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
    /// Avoids repeatedly reading and parsing already-queued files during active polling.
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
            match fs::read_to_string(&path)
                .ok()
                .and_then(|s| serde_json::from_str::<Event>(&s).ok())
            {
                Some(event) => out.push(SpooledEvent { path, event }),
                None => eprintln!("inbox: skipping unreadable/corrupt {}", path.display()),
            }
        }
        Ok(out)
    }

    /// Count pending files in `state/inbox/`.
    #[must_use]
    pub fn count(&self) -> usize {
        list_sorted_json(&self.dir).map(|v| v.len()).unwrap_or(0)
    }

    /// Remove a processed event file (ignores `NotFound`).
    pub fn complete(&self, path: &Path) {
        if let Err(err) = fs::remove_file(path) {
            if err.kind() != io::ErrorKind::NotFound {
                eprintln!("inbox: could not remove {}: {err}", path.display());
            }
        }
    }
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
        let dir = self.root.join(msg.addr.plugin());
        let filename = format!(
            "{:013}-{:06}-{}.json",
            msg.ts_ms,
            seq,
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
            Ok(raw) => Ok(Some(serde_json::from_str(&raw)?)),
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
    /// (re-sending `identity.md` + system prompt). Keeps `last_model`; clears usage.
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
            return Err(Error::msg(format!(
                "delay_secs must be between 1 and {MAX_TIMER_DELAY_SECS}"
            )));
        }
        if let Some(every) = interval_secs {
            if !(1..=MAX_TIMER_DELAY_SECS).contains(&every) {
                return Err(Error::msg(format!(
                    "interval_secs must be between 1 and {MAX_TIMER_DELAY_SECS}"
                )));
            }
        }
        let prompt = prompt.trim();
        if prompt.is_empty() || prompt.chars().count() > MAX_TIMER_PROMPT_CHARS {
            return Err(Error::msg(format!(
                "prompt must be non-empty and at most {MAX_TIMER_PROMPT_CHARS} chars"
            )));
        }
        if self.list()?.len() >= MAX_PENDING_TIMERS {
            return Err(Error::msg(format!(
                "at most {MAX_PENDING_TIMERS} timers may be pending"
            )));
        }
        let fire_at_ms = delay_secs
            .checked_mul(1_000)
            .and_then(|ms| now.checked_add(ms))
            .ok_or_else(|| Error::msg("timer timestamp overflow"))?;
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

    /// List all due timer files (`fire_at_ms <= now`) without removing them yet.
    ///
    /// # Errors
    ///
    /// Returns an error if the directory cannot be listed.
    pub fn list_due(&self, now: u64) -> Result<Vec<(PathBuf, TimerEntry)>> {
        let mut due = Vec::new();
        for path in list_sorted_json(&self.dir)? {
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

    /// Complete a fired timer after its inbox event has been durably spooled:
    /// reschedules recurring timers before removing `path`.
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

    /// Atomically claim (remove) and return all timers with `fire_at_ms <= now`.
    /// Recurring timers (`interval_secs = Some(s)`) are atomically rescheduled before removal.
    ///
    /// # Errors
    ///
    /// Returns an error if the directory cannot be listed.
    pub fn pop_due(&self, now: u64) -> Result<Vec<TimerEntry>> {
        let mut due = Vec::new();
        for (path, entry) in self.list_due(now)? {
            if self.finish_fired(&path, &entry, now).is_ok() {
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
        for path in list_sorted_json(&self.dir)? {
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

/// Append-only L2 verbatim event log (`state/memory/events.jsonl`) with monotonic sequence IDs.
#[derive(Debug)]
pub struct EventLog {
    path: PathBuf,
    next_seq: Mutex<u64>,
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
            next_seq: Mutex::new(last_seq + 1),
        }
    }

    /// Highest `seq` persisted in the event log (0 if empty or missing).
    #[must_use]
    pub fn last_seq(&self) -> u64 {
        let next = *self.next_seq.lock().expect("event log lock poisoned");
        next.saturating_sub(1)
    }

    /// Append one verbatim record atomically as a single JSONL line (`0600`) and return its `seq`.
    ///
    /// # Errors
    ///
    /// Returns an error if the parent directory or log file cannot be opened or written.
    pub fn append(&self, entry: NewMemoryEntry<'_>) -> Result<u64> {
        if let Some(parent) = self.path.parent() {
            create_private_dirs(parent)?;
        }
        let mut seq_guard = self.next_seq.lock().expect("event log lock poisoned");
        let seq = *seq_guard;
        let record = MemoryRecord {
            seq,
            ts_ms: entry.ts_ms,
            iso_utc: iso_utc(entry.ts_ms),
            addr: entry.addr.clone(),
            direction: entry.direction,
            kind: entry.kind,
            sender: entry.sender.to_string(),
            trust: entry.trust,
            session_id: entry.session_id.map(str::to_string),
            model: entry.model.map(str::to_string),
            text: entry.text.to_string(),
        };
        let mut line = serde_json::to_string(&record)?;
        line.push('\n');
        let mut file = OpenOptions::new()
            .create(true)
            .append(true)
            .mode(0o600)
            .open(&self.path)
            .map_err(|err| Error::io(format!("opening event log {}", self.path.display()), err))?;
        file.write_all(line.as_bytes())
            .and_then(|()| file.sync_data())
            .map_err(|err| {
                Error::io(format!("appending event log {}", self.path.display()), err)
            })?;
        *seq_guard = seq + 1;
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
