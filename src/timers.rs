//! Durable, one-shot wake-ups, consumed before the daemon queues their turns.

use crate::state::write_json_atomic;
use serde::{Deserialize, Serialize};
use std::collections::HashSet;
use std::error::Error;
use std::fmt;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

/// Minimum delay prevents a wake-up turn from scheduling an immediate loop.
pub const MIN_DELAY_MINUTES: f64 = 1.0;
/// Timers may be scheduled at most seven days ahead.
pub const MAX_DELAY_MINUTES: f64 = 10_080.0;
/// Bound each stored wake-up prompt by its Unicode scalar character count.
pub const MAX_PROMPT_CHARS: usize = 2_000;
/// All conversations share this per-agent pending-timer cap.
pub const MAX_PENDING_TIMERS: usize = 10;

static NEXT_ID: AtomicU64 = AtomicU64::new(0);

/// A persisted wake-up and the conversation in which it was requested.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Timer {
    /// Opaque identifier for finding or removing a timer in the JSON file.
    pub id: String,
    /// Earliest heartbeat time at which the timer is eligible to fire.
    pub fire_at_unix_secs: u64,
    /// The agent's own reminder text, without the wake-up prefix.
    pub prompt: String,
    /// The daemon's conversation key, captured from the turn setting the timer.
    pub conversation_key: String,
    /// Time the agent requested this timer.
    pub created_at_unix_secs: u64,
}

/// Invalid timer input, unreadable state, or a failed durable state change.
#[derive(Debug)]
pub enum TimerError {
    /// Delay is non-finite or outside the allowed range.
    InvalidDelay,
    /// Prompt is blank or longer than the character limit.
    InvalidPrompt,
    /// A timer must return to a non-empty conversation key.
    MissingConversation,
    /// The agent already has the maximum number of pending timers.
    Capacity,
    /// A timestamp cannot be represented without overflowing.
    TimeOverflow,
    /// A manually edited store violates the persisted timer invariants.
    InvalidStore(String),
    /// Reading or atomically replacing the store failed.
    Io(io::Error),
    /// The store does not contain a JSON list of complete timer records.
    Json(serde_json::Error),
}

impl fmt::Display for TimerError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidDelay => write!(f, "delay_minutes must be a finite number from 1 to 10080"),
            Self::InvalidPrompt => write!(f, "prompt must be non-empty and at most {MAX_PROMPT_CHARS} characters"),
            Self::MissingConversation => write!(f, "timer requires a conversation key"),
            Self::Capacity => write!(f, "at most {MAX_PENDING_TIMERS} pending timers are allowed; edit state/timers.json through tmux to remove one"),
            Self::TimeOverflow => write!(f, "timer fire time exceeds the supported timestamp range"),
            Self::InvalidStore(reason) => write!(f, "invalid timer store: {reason}"),
            Self::Io(error) => write!(f, "timer store I/O failed: {error}"),
            Self::Json(error) => write!(f, "invalid timer store JSON: {error}"),
        }
    }
}

impl Error for TimerError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Io(error) => Some(error),
            Self::Json(error) => Some(error),
            _ => None,
        }
    }
}

impl From<io::Error> for TimerError {
    fn from(error: io::Error) -> Self { Self::Io(error) }
}

impl From<serde_json::Error> for TimerError {
    fn from(error: serde_json::Error) -> Self { Self::Json(error) }
}

/// Validate the timer's delay and prompt before changing any persistent state.
///
/// # Errors
/// Rejects non-finite or out-of-range delays, blank prompts, and oversized prompts.
pub fn validate(delay_minutes: f64, prompt: &str) -> Result<(), TimerError> {
    if !delay_minutes.is_finite()
        || !(MIN_DELAY_MINUTES..=MAX_DELAY_MINUTES).contains(&delay_minutes)
    {
        return Err(TimerError::InvalidDelay);
    }
    validate_prompt(prompt)
}

fn validate_prompt(prompt: &str) -> Result<(), TimerError> {
    if prompt.trim().is_empty() || prompt.chars().count() > MAX_PROMPT_CHARS {
        return Err(TimerError::InvalidPrompt);
    }
    Ok(())
}

/// File-backed timer state, serialized by the owning application's mutex.
///
/// Every operation rereads the file so edits through tmux take effect. External
/// editors should replace the file atomically and avoid concurrent daemon writes.
#[derive(Debug)]
pub struct TimerStore {
    path: PathBuf,
    pending: Vec<Timer>,
}

impl TimerStore {
    /// Load and validate the timer file at boot; a missing file is an empty store.
    ///
    /// # Errors
    /// Returns an error for unreadable, malformed, or invalid existing state.
    pub fn load(path: PathBuf) -> Result<Self, TimerError> {
        let pending = read_timers(&path)?;
        Ok(Self { path, pending })
    }

    /// The last successfully loaded or persisted snapshot of pending timers.
    pub fn pending(&self) -> &[Timer] {
        &self.pending
    }

    /// Persist a new timer before reporting success to the requesting turn.
    ///
    /// Fractional-minute delays are rounded up to the next whole second.
    ///
    /// # Errors
    /// Rejects invalid input, a full store, timestamp overflow, or a failed read/write.
    pub fn set(
        &mut self,
        delay_minutes: f64,
        prompt: &str,
        conversation_key: &str,
        now_unix_secs: u64,
    ) -> Result<Timer, TimerError> {
        validate(delay_minutes, prompt)?;
        if conversation_key.trim().is_empty() {
            return Err(TimerError::MissingConversation);
        }
        let fire_at_unix_secs = now_unix_secs
            .checked_add((delay_minutes * 60.0).ceil() as u64)
            .ok_or(TimerError::TimeOverflow)?;
        let mut pending = read_timers(&self.path)?;
        if pending.len() >= MAX_PENDING_TIMERS {
            return Err(TimerError::Capacity);
        }
        let id = loop {
            let candidate = format!(
                "{now_unix_secs}-{}-{}",
                std::process::id(),
                NEXT_ID.fetch_add(1, Ordering::Relaxed)
            );
            if pending.iter().all(|timer| timer.id != candidate) {
                break candidate;
            }
        };
        let timer = Timer {
            id,
            fire_at_unix_secs,
            prompt: prompt.to_owned(),
            conversation_key: conversation_key.to_owned(),
            created_at_unix_secs: now_unix_secs,
        };
        pending.push(timer.clone());
        write_json_atomic(&self.path, &pending)?;
        self.pending = pending;
        Ok(timer)
    }

    /// Remove due timers durably before returning them to the daemon for queuing.
    ///
    /// This is at-most-once delivery: a crash after removal can lose a wake-up,
    /// but cannot fire it again after restart. Future timers remain in the file.
    ///
    /// # Errors
    /// Returns an error without releasing any timers if reading or persistence fails.
    pub fn take_due(&mut self, now_unix_secs: u64) -> Result<Vec<Timer>, TimerError> {
        let pending = read_timers(&self.path)?;
        let (due, future): (Vec<_>, Vec<_>) = pending.into_iter()
            .partition(|timer| timer.fire_at_unix_secs <= now_unix_secs);
        if !due.is_empty() {
            write_json_atomic(&self.path, &future)?;
        }
        self.pending = future;
        Ok(due)
    }
}

fn read_timers(path: &Path) -> Result<Vec<Timer>, TimerError> {
    match fs::symlink_metadata(path) {
        Ok(metadata) if metadata.file_type().is_file() => {},
        Ok(_) => return Err(TimerError::InvalidStore("expected a regular file".into())),
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(error) => return Err(error.into()),
    }
    let timers: Vec<Timer> = serde_json::from_slice(&fs::read(path)?)?;
    if timers.len() > MAX_PENDING_TIMERS {
        return Err(TimerError::Capacity);
    }
    let mut ids = HashSet::new();
    for timer in &timers {
        validate_prompt(&timer.prompt)?;
        if timer.conversation_key.trim().is_empty() {
            return Err(TimerError::MissingConversation);
        }
        if timer.id.trim().is_empty() || !ids.insert(&timer.id) {
            return Err(TimerError::InvalidStore("timer IDs must be non-empty and unique".into()));
        }
    }
    Ok(timers)
}
