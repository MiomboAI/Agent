//! File-spool domain types, private atomic persistence, and plugin discovery.
//!
//! Everything in `state/` uses one atomic `0600` JSON file per item (`inbox/`,
//! `outbox/<comms>/`, `threads/`, `timers/`) so separate processes (kernel, comms
//! plugins, `krill ctl`, Layer 0) collaborate cleanly without sockets or locks.

mod fs;
mod plugins;
mod spools;

pub use self::fs::{
    create_private_dirs, fnv1a_hex, iso_utc, load_env_file, next_id, now_ms,
    replace_symlink_atomic, write_json_atomic, write_private_atomic,
};
pub use self::plugins::{
    discover_plugins, discover_tool_plugins, find_plugin, find_tool_plugin, PluginInfo, PluginKind,
};
pub use self::spools::{
    EventLog, InboxSpool, LogDirection, MemoryRecord, NewMemoryEntry, OutboxSpool, SpooledEvent,
    ThreadRecord, ThreadStore, TimerEntry, TimerStore, MAX_PENDING_TIMERS, MAX_TIMER_DELAY_SECS,
    MAX_TIMER_PROMPT_CHARS,
};

use crate::error::{Error, Result};
use serde::{Deserialize, Serialize};
use std::fmt;
use std::path::{Path, PathBuf};
use std::str::FromStr;

// ---------------------------------------------------------------------------
// Core domain types: Address, Event, Outbound, PromoteMeta
// ---------------------------------------------------------------------------

/// Namespaced conversation handle of the form `<comms>:<scope>` (e.g. `slack:dm:D123`).
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct Address(String);

impl Address {
    /// Validate and construct an [`Address`] of the form `<plugin>:<scope>`.
    ///
    /// # Errors
    ///
    /// Returns an error if the plugin prefix or scope is empty or contains invalid characters.
    pub fn try_new(raw: impl Into<String>) -> Result<Self> {
        let raw = raw.into();
        let trimmed = raw.trim();
        let Some((plugin, scope)) = trimmed.split_once(':') else {
            return Err(Error::msg(format!(
                "address must be <plugin>:<scope>, got {trimmed:?}"
            )));
        };
        if plugin.is_empty()
            || !plugin
                .chars()
                .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-' || c == '_')
        {
            return Err(Error::msg(format!(
                "invalid plugin prefix in address: {trimmed:?}"
            )));
        }
        if scope.is_empty() {
            return Err(Error::msg(format!(
                "address scope must not be empty: {trimmed:?}"
            )));
        }
        Ok(Self(trimmed.to_string()))
    }

    /// Construct an internal system address (`system:<scope>`).
    #[must_use]
    pub fn system(scope: &str) -> Self {
        let clean = scope.trim();
        Self(format!(
            "system:{}",
            if clean.is_empty() { "default" } else { clean }
        ))
    }

    /// Plugin prefix before the first `:`.
    #[must_use]
    pub fn plugin(&self) -> &str {
        self.0.split_once(':').map_or("", |(p, _)| p)
    }

    /// Scope after the first `:`.
    #[must_use]
    pub fn scope(&self) -> &str {
        self.0.split_once(':').map_or("", |(_, s)| s)
    }

    /// Full string representation.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// Whether this targets the kernel-internal `system` namespace.
    #[must_use]
    pub fn is_system(&self) -> bool {
        self.plugin() == "system"
    }
}

impl fmt::Display for Address {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl FromStr for Address {
    type Err = Error;
    fn from_str(s: &str) -> Result<Self> {
        Self::try_new(s)
    }
}

impl TryFrom<String> for Address {
    type Error = Error;
    fn try_from(value: String) -> Result<Self> {
        Self::try_new(value)
    }
}

impl From<Address> for String {
    fn from(value: Address) -> Self {
        value.0
    }
}

/// Classification of an inbound [`Event`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EventKind {
    /// Human or bot chat message from a comms plugin.
    Message,
    /// Non-human wake-up: timer, worker hook, Layer 0 rollback, or webhook.
    Signal,
}

/// Locally verified sender trust tier (`owner` > `lead` > `peer` > `external`),
/// stamped by comms plugins from local configuration or transport auth.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum TrustTier {
    /// Human operator / owner of this agent instance.
    Owner,
    /// Designated lead / coordinator agent.
    Lead,
    /// Collaborating peer agent or allowlisted teammate.
    Peer,
    /// Unprivileged or external participant.
    External,
}

impl TrustTier {
    /// Canonical lowercase label for prompts and logs.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Owner => "owner",
            Self::Lead => "lead",
            Self::Peer => "peer",
            Self::External => "external",
        }
    }
}

/// One normalized inbound event dropped into `state/inbox/`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Event {
    /// Unique event identifier.
    pub id: String,
    /// Conversation address.
    pub addr: Address,
    /// Event kind (`message` or `signal`).
    pub kind: EventKind,
    /// Sender name or source (`"derek"`, `"timer"`, `"boot"`).
    pub sender: String,
    /// Optional locally verified sender trust tier (`owner` > `lead` > `peer` > `external`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trust: Option<TrustTier>,
    /// Event text body.
    pub text: String,
    /// Creation time in Unix milliseconds.
    pub ts_ms: u64,
    /// Whether originated from an allowlisted bot (activates one-hop loop guard).
    #[serde(default)]
    pub from_bot: bool,
    /// Whether this arrived in an ambient bridge room where silence is expected unless relevant.
    #[serde(default)]
    pub ambient: bool,
    /// Whether the message explicitly addressed someone else.
    #[serde(default)]
    pub addressed_to_other: bool,
}

/// One outbound reply dropped by the kernel into `state/outbox/<plugin>/`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Outbound {
    /// Unique outbound message ID.
    pub id: String,
    /// Destination address.
    pub addr: Address,
    /// Raw reply text (the target comms plugin owns rendering and chunking).
    pub text: String,
    /// Creation time in Unix milliseconds.
    pub ts_ms: u64,
    /// Whether replying to a bot-triggered turn (activates plugin loop guard).
    #[serde(default)]
    pub reply_to_bot: bool,
    /// Optional stream correlation ID for progressive in-place message updates.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stream_id: Option<String>,
    /// True when this payload is an intermediate streaming snapshot (not final).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub partial: bool,
}

/// Metadata recorded by `krill ctl promote` so Layer 0 knows where to send rollback reports.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PromoteMeta {
    /// Target address for rollback notifications.
    pub notify_addr: Address,
    /// Promoted release path.
    pub release_path: String,
    /// Promotion timestamp in Unix milliseconds.
    pub promoted_ms: u64,
}

// ---------------------------------------------------------------------------
// Instance directory layout
// ---------------------------------------------------------------------------

/// Standard on-disk layout for one agent instance.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Layout {
    root: PathBuf,
    env_override: Option<PathBuf>,
    plugins_override: Option<PathBuf>,
}

impl Layout {
    /// Construct an isolated layout rooted at `root` (ignores process env overrides).
    #[must_use]
    pub fn new(root: PathBuf) -> Self {
        Self {
            root,
            env_override: None,
            plugins_override: None,
        }
    }

    /// Resolve `KRILL_ROOT`, `KRILL_ENV_FILE`, and `KRILL_PLUGINS_DIR` from environment.
    #[must_use]
    pub fn from_env() -> Self {
        let env_path = |key: &str| {
            std::env::var_os(key)
                .filter(|v| !v.is_empty())
                .map(PathBuf::from)
        };
        let root = env_path("KRILL_ROOT")
            .unwrap_or_else(|| std::env::current_dir().unwrap_or_else(|_| PathBuf::from(".")));
        Self {
            root,
            env_override: env_path("KRILL_ENV_FILE"),
            plugins_override: env_path("KRILL_PLUGINS_DIR"),
        }
    }

    /// Instance root directory.
    #[must_use]
    pub fn root(&self) -> &Path {
        &self.root
    }

    /// Path to `identity.md`.
    #[must_use]
    pub fn identity_path(&self) -> PathBuf {
        self.root.join("identity.md")
    }

    /// Path to optional editable `system.md`.
    #[must_use]
    pub fn system_path(&self) -> PathBuf {
        self.root.join("system.md")
    }

    /// Path to optional L0 hot-cache markdown file (`memory.md`).
    #[must_use]
    pub fn memory_cache_path(&self) -> PathBuf {
        self.root.join("memory.md")
    }

    /// Directory holding the L2 lossless event log and derived L1 FTS5 index (`state/memory/`).
    #[must_use]
    pub fn memory_dir(&self) -> PathBuf {
        self.root.join("state").join("memory")
    }

    /// Path to the immutable L2 verbatim event log (`state/memory/events.jsonl`).
    #[must_use]
    pub fn event_log_path(&self) -> PathBuf {
        self.memory_dir().join("events.jsonl")
    }

    /// Path to `.env`.
    #[must_use]
    pub fn env_path(&self) -> PathBuf {
        self.env_override
            .clone()
            .unwrap_or_else(|| self.root.join(".env"))
    }

    /// Runtime marker directory (`run/`).
    #[must_use]
    pub fn run_dir(&self) -> PathBuf {
        self.root.join("run")
    }

    /// Private shim directory (`run/bin/`) prepended to `PATH` so bare `krill` always
    /// resolves to this microkernel binary (never shadowed by unrelated CLIs on `PATH`).
    #[must_use]
    pub fn run_bin_dir(&self) -> PathBuf {
        self.run_dir().join("bin")
    }

    /// Boot readiness handshake file (`run/ready`).
    #[must_use]
    pub fn ready_path(&self) -> PathBuf {
        self.run_dir().join("ready")
    }

    /// Live snapshot of currently in-flight turns across all addresses (`run/active.json`).
    #[must_use]
    pub fn active_turns_path(&self) -> PathBuf {
        self.run_dir().join("active.json")
    }

    /// Graceful reload trigger file (`run/reload`).
    #[must_use]
    pub fn reload_path(&self) -> PathBuf {
        self.run_dir().join("reload")
    }

    /// Optional declarative daemon supervision config (`daemons.json`).
    #[must_use]
    pub fn daemons_config_path(&self) -> PathBuf {
        self.root.join("daemons.json")
    }

    /// Live status snapshot of daemons supervised by Layer 0 (`run/daemons.json`).
    #[must_use]
    pub fn daemons_state_path(&self) -> PathBuf {
        self.run_dir().join("daemons.json")
    }

    /// Per-daemon log directory (`run/logs/`).
    #[must_use]
    pub fn logs_dir(&self) -> PathBuf {
        self.run_dir().join("logs")
    }

    /// Hot-restart marker file watched by Layer 0 (`run/restart.<name>`).
    #[must_use]
    pub fn restart_marker_path(&self, name: &str) -> PathBuf {
        self.run_dir()
            .join(format!("restart.{}", fs::sanitize_stem(name)))
    }

    /// Live mid-turn cancel marker file watched by kernel/api_engine (`run/cancel.<hash>`).
    #[must_use]
    pub fn cancel_marker_path(&self, addr: &Address) -> PathBuf {
        self.run_dir()
            .join(format!("cancel.{}", fnv1a_hex(addr.as_str())))
    }

    /// Release binaries directory (`bin/releases/`).
    #[must_use]
    pub fn releases_dir(&self) -> PathBuf {
        self.root.join("bin").join("releases")
    }

    /// Active kernel binary symlink (`bin/current`).
    #[must_use]
    pub fn current_bin(&self) -> PathBuf {
        self.root.join("bin").join("current")
    }

    /// Previous known-good kernel binary symlink (`bin/previous`).
    #[must_use]
    pub fn previous_bin(&self) -> PathBuf {
        self.root.join("bin").join("previous")
    }

    /// Durable inbound event spool (`state/inbox/`).
    #[must_use]
    pub fn inbox_dir(&self) -> PathBuf {
        self.root.join("state").join("inbox")
    }

    /// Outbound reply spool root (`state/outbox/`).
    #[must_use]
    pub fn outbox_root(&self) -> PathBuf {
        self.root.join("state").join("outbox")
    }

    /// Outbound reply spool for one comms plugin (`state/outbox/<plugin>/`).
    #[must_use]
    pub fn outbox_dir(&self, plugin: &str) -> PathBuf {
        self.outbox_root().join(plugin)
    }

    /// Per-address thread files (`state/threads/`).
    #[must_use]
    pub fn threads_dir(&self) -> PathBuf {
        self.root.join("state").join("threads")
    }

    /// Native direct-API session transcripts (`state/sessions/`).
    #[must_use]
    pub fn sessions_dir(&self) -> PathBuf {
        self.root.join("state").join("sessions")
    }

    /// One-file-per-timer spool (`state/timers/`).
    #[must_use]
    pub fn timers_dir(&self) -> PathBuf {
        self.root.join("state").join("timers")
    }

    /// Last promotion metadata (`state/last-promote.json`).
    #[must_use]
    pub fn promote_meta_path(&self) -> PathBuf {
        self.root.join("state").join("last-promote.json")
    }

    /// Ordered search directories for plugins (override → instance-local → bundled).
    #[must_use]
    pub fn plugin_search_dirs(&self) -> Vec<PathBuf> {
        let mut dirs = Vec::new();
        if let Some(ref custom) = self.plugins_override {
            dirs.push(custom.clone());
        }
        dirs.push(self.root.join("plugins"));
        if let Ok(exe) = std::env::current_exe() {
            if let Some(exe_dir) = exe.parent() {
                dirs.push(exe_dir.join("plugins"));
                if let Some(repo_root) = exe_dir.parent().and_then(Path::parent) {
                    dirs.push(repo_root.join("plugins"));
                }
            }
        }
        dirs
    }

    /// Create all private (`0700`) runtime and state directories.
    ///
    /// # Errors
    ///
    /// Returns an I/O error if any directory cannot be created.
    pub fn ensure_dirs(&self) -> Result<()> {
        for dir in [
            self.run_dir(),
            self.releases_dir(),
            self.inbox_dir(),
            self.outbox_root(),
            self.threads_dir(),
            self.timers_dir(),
            self.memory_dir(),
        ] {
            create_private_dirs(&dir)?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;

    fn temp_dir(tag: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "agent-v3-store-{tag}-{}-{}",
            std::process::id(),
            self::fs::next_temp_seq()
        ));
        create_private_dirs(&dir).expect("temp dir");
        dir
    }

    #[test]
    fn address_validation_and_namespace_splitting() {
        let dm = Address::try_new("slack:dm:D123").expect("valid");
        assert_eq!(dm.plugin(), "slack");
        assert_eq!(dm.scope(), "dm:D123");
        assert!(!dm.is_system());
        assert!(Address::system("boot").is_system());
        for bad in ["", "slack", "slack:", ":x", "Slack:x", "a b:x"] {
            assert!(Address::try_new(bad).is_err(), "expected invalid: {bad:?}");
        }
    }

    #[test]
    fn atomic_writes_set_0600_and_reject_symlinks() {
        let dir = temp_dir("atomic");
        let path = dir.join("secret.json");
        write_private_atomic(&path, b"ok").expect("write");
        assert_eq!(
            std::fs::metadata(&path).expect("meta").permissions().mode() & 0o777,
            0o600
        );
        let link = dir.join("link.json");
        std::os::unix::fs::symlink(&path, &link).expect("symlink");
        assert!(write_private_atomic(&link, b"nope").is_err());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn lock_free_timers_schedule_pop_and_cancel() {
        let dir = temp_dir("timers");
        let store = TimerStore::new(dir.join("timers"));
        let addr = Address::try_new("cli:local").expect("addr");
        assert!(store.schedule(addr.clone(), 0, "bad", 1_000).is_err());
        let t1 = store.schedule(addr.clone(), 5, "first", 1_000).expect("t1");
        let t2 = store
            .schedule_with_interval(addr.clone(), 10, Some(30), "recurring", 1_000)
            .expect("t2");
        assert_eq!(store.pop_due(6_000).expect("pop"), vec![t1]);
        assert_eq!(store.list().expect("rest"), vec![t2.clone()]);
        // Popping recurring timer emits it and atomically schedules next occurrence +30s out.
        let due2 = store.pop_due(11_000).expect("pop recurring");
        assert_eq!(due2, vec![t2.clone()]);
        let after = store.list().expect("rescheduled");
        assert_eq!(after.len(), 1);
        assert_eq!(after[0].id, t2.id);
        assert_eq!(after[0].fire_at_ms, 41_000);
        assert_eq!(after[0].interval_secs, Some(30));
        assert!(store.cancel(&t2.id).expect("cancel"));
        assert!(store.list().expect("empty").is_empty());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn event_log_tail_seek_resumes_seq_past_64kb_boundary() {
        let dir = temp_dir("evlog");
        let path = dir.join("events.jsonl");
        let log = EventLog::open(path.clone());
        let addr = Address::try_new("sim:dm:D1").expect("addr");
        let payload = "x".repeat(4_000);
        for _ in 0..30 {
            log.append(NewMemoryEntry {
                addr: &addr,
                direction: LogDirection::In,
                kind: EventKind::Message,
                sender: "u",
                trust: None,
                session_id: None,
                model: None,
                text: &payload,
                ts_ms: 1_000,
            })
            .expect("append");
        }
        assert!(std::fs::metadata(&path).expect("meta").len() > 100_000);
        let reopened = EventLog::open(path);
        assert_eq!(reopened.last_seq(), 30);
        let next = reopened
            .append(NewMemoryEntry {
                addr: &addr,
                direction: LogDirection::Out,
                kind: EventKind::Message,
                sender: "agent",
                trust: None,
                session_id: None,
                model: Some("test"),
                text: "done",
                ts_ms: 2_000,
            })
            .expect("append next");
        assert_eq!(next, 31);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
