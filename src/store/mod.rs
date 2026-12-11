//! File-spool domain types, private atomic persistence, OS primitives, and plugin discovery.
//!
//! Everything in `state/` uses one atomic `0600` JSON file per item (`inbox/`,
//! `outbox/<comms>/`, `threads/`, `timers/`) so separate processes (kernel, comms
//! plugins, `krill ctl`, Layer 0) collaborate cleanly without sockets or locks.

mod fs;
mod os;
mod plugins;
mod spools;

pub(crate) use self::fs::next_seq;
pub use self::fs::{
    build_fresh_child_env, build_path_with_shim, create_private_dirs, fnv1a_hex, fnv1a_u64,
    is_executable_file, is_safe_identifier, iso_utc, next_id, now_ms, parse_env_file,
    replace_symlink_atomic, sanitize_endpoint_url, sanitize_session_id, write_json_atomic,
    write_json_atomic_ephemeral, write_json_compact_atomic, write_private_atomic,
    write_private_atomic_ephemeral, KRILL_ENV_FRESH_VAR,
};
pub use self::os::{host_name, is_pid_alive, signal_pgid, signal_pid, DirWatcher};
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
    pub fn try_new(raw: impl AsRef<str>) -> Result<Self> {
        let trimmed = raw.as_ref().trim();
        let Some((plugin, scope)) = trimmed.split_once(':') else {
            return Err(Error::invalid_input(format!(
                "address must be <plugin>:<scope>, got {trimmed:?}"
            )));
        };
        if !is_safe_identifier(plugin) {
            return Err(Error::invalid_input(format!(
                "invalid plugin prefix in address: {trimmed:?}"
            )));
        }
        if scope.is_empty()
            || scope
                .chars()
                .any(|c| c.is_control() || c.is_whitespace() || matches!(c, '"' | '\\'))
        {
            return Err(Error::invalid_input(format!(
                "invalid address scope: {trimmed:?}"
            )));
        }
        Ok(Self(trimmed.to_string()))
    }

    /// Construct an internal system address (`system:<scope>`).
    #[must_use]
    pub fn system(scope: &str) -> Self {
        let clean: String = scope
            .trim()
            .chars()
            .filter(|c| !c.is_control() && !c.is_whitespace() && !matches!(c, '"' | '\\'))
            .collect();
        Self(format!(
            "system:{}",
            if clean.is_empty() { "default" } else { &clean }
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
    /// Optional raw transport-level sender ID (e.g. Slack user ID `"U0123ABC"`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sender_id: Option<String>,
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

impl Event {
    /// Construct a non-ambient internal signal event with standard defaults.
    #[must_use]
    pub fn signal(
        id: impl Into<String>,
        addr: Address,
        sender: impl Into<String>,
        text: impl Into<String>,
        ts_ms: u64,
    ) -> Self {
        Self {
            id: id.into(),
            addr,
            kind: EventKind::Signal,
            sender: sender.into(),
            sender_id: None,
            trust: None,
            text: text.into(),
            ts_ms,
            from_bot: false,
            ambient: false,
            addressed_to_other: false,
        }
    }
}

/// Execution state of one streamed progress step.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TaskStatus {
    /// Planned step not yet started.
    Pending,
    /// Currently executing step.
    InProgress,
    /// Completed step.
    Complete,
    /// Failed step.
    Error,
}

/// One structured progress step surfaced during a live turn (e.g. a tool call or plan step).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProgressTask {
    /// Stable identifier within the turn so updates mutate the same row in place.
    pub id: String,
    /// Short human-readable description shown in live UIs.
    pub title: String,
    /// Current lifecycle status.
    pub status: TaskStatus,
    /// Optional extra context or detail line.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub details: Option<String>,
    /// Optional short result summary.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output: Option<String>,
}

/// Comms-agnostic live turn progress snapshot (collapsible plan title + ordered task list).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TurnProgress {
    /// Optional overarching plan title (e.g. `"2/2 complete"`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    /// Ordered progress tasks in the active turn.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tasks: Vec<ProgressTask>,
}

impl TurnProgress {
    /// Return `true` when there are no tasks and no plan title to render.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.tasks.is_empty() && self.title.as_deref().is_none_or(|t| t.trim().is_empty())
    }

    /// Finalize unfinished tasks with `terminal_status` (`Complete` or `Error`) and set the
    /// summary header (`"N/N complete"` or `"Failed"`).
    pub fn finalize(&mut self, terminal_status: TaskStatus) {
        for task in &mut self.tasks {
            if matches!(task.status, TaskStatus::Pending | TaskStatus::InProgress) {
                task.status = terminal_status;
            }
        }
        if !self.tasks.is_empty() {
            let done = self
                .tasks
                .iter()
                .filter(|t| t.status == TaskStatus::Complete)
                .count();
            let total = self.tasks.len();
            self.title = Some(match terminal_status {
                TaskStatus::Error => "Failed".to_string(),
                _ => format!("{done}/{total} complete"),
            });
        }
    }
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
    /// Optional transport-level recipient user ID copied from the triggering [`Event::sender_id`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub recipient_id: Option<String>,
    /// Optional structured live task/plan progress snapshot for comms plugins with native cards.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub progress: Option<TurnProgress>,
}

/// Metadata recorded by `krill ctl promote` so Layer 0 knows where to send rollback reports
/// and whether the current release is still awaiting its post-promotion health gate.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PromoteMeta {
    /// Target address for rollback notifications.
    pub notify_addr: Address,
    /// Promoted release path.
    pub release_path: String,
    /// Promotion timestamp in Unix milliseconds.
    pub promoted_ms: u64,
    /// `true` while this promotion has not yet survived `min_uptime`; cleared once verified healthy.
    #[serde(default)]
    pub pending_verify: bool,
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

    /// Canonical path to a native API session transcript file (`state/sessions/<safe>.json`).
    #[must_use]
    pub fn session_path(&self, session_id: &str) -> PathBuf {
        self.sessions_dir()
            .join(format!("{}.json", sanitize_session_id(session_id)))
    }

    /// Canonical path to a native API session archive file (`state/sessions/<safe>.archive.jsonl`).
    #[must_use]
    pub fn archive_path(&self, session_id: &str) -> PathBuf {
        self.sessions_dir()
            .join(format!("{}.archive.jsonl", sanitize_session_id(session_id)))
    }

    /// One-file-per-timer spool (`state/timers/`).
    #[must_use]
    pub fn timers_dir(&self) -> PathBuf {
        self.root.join("state").join("timers")
    }

    /// Default agent workspace directory (`<KRILL_ROOT>/workspace`).
    #[must_use]
    pub fn workspace_dir(&self) -> PathBuf {
        self.root.join("workspace")
    }

    /// Last promotion metadata (`state/last-promote.json`).
    #[must_use]
    pub fn promote_meta_path(&self) -> PathBuf {
        self.root.join("state").join("last-promote.json")
    }

    /// Ordered, deduplicated search directories for plugins (override → instance-local → bundled).
    #[must_use]
    pub fn plugin_search_dirs(&self) -> Vec<PathBuf> {
        let mut dirs = Vec::with_capacity(4);
        let mut push_unique = |p: PathBuf| {
            if !dirs.contains(&p) {
                dirs.push(p);
            }
        };
        if let Some(ref custom) = self.plugins_override {
            push_unique(custom.clone());
        }
        push_unique(self.root.join("plugins"));
        if let Ok(exe) = std::env::current_exe() {
            if let Some(exe_dir) = exe.parent() {
                push_unique(exe_dir.join("plugins"));
                if let Some(repo_root) = exe_dir.parent().and_then(Path::parent) {
                    push_unique(repo_root.join("plugins"));
                }
            }
        }
        dirs
    }

    /// Resolve the first non-empty trimmed value from process env, falling back to `<KRILL_ROOT>/.env`.
    #[must_use]
    pub fn resolve_env(&self, keys: &[&str]) -> Option<String> {
        for key in keys {
            if let Ok(val) = std::env::var(key) {
                let trimmed = val.trim();
                if !trimmed.is_empty() {
                    return Some(trimmed.to_string());
                }
            }
        }
        let dotenv = parse_env_file(&self.env_path());
        for key in keys {
            if let Some(val) = dotenv.get(*key) {
                let trimmed = val.trim();
                if !trimmed.is_empty() {
                    return Some(trimmed.to_string());
                }
            }
        }
        None
    }

    /// Resolve the active working directory (`KRILL_WORKDIR` in process env or `.env`, falling back to `<KRILL_ROOT>/workspace`).
    #[must_use]
    pub fn resolve_workdir(&self) -> PathBuf {
        match self.resolve_env(&["KRILL_WORKDIR"]) {
            Some(raw) => {
                let p = PathBuf::from(&raw);
                if p.is_absolute() {
                    p
                } else {
                    self.root.join(p)
                }
            }
            None => self.workspace_dir(),
        }
    }

    /// Secret-safe configured subagent defaults (`SUBAGENT_ENGINE`, `SUBAGENT_MODEL`, `SUBAGENT_EFFORT`).
    #[must_use]
    pub fn subagent_config(&self) -> serde_json::Value {
        serde_json::json!({
            "engine": self.resolve_env(&["SUBAGENT_ENGINE", "KRILL_SUBAGENT_ENGINE"]),
            "model": self.resolve_env(&["SUBAGENT_MODEL", "KRILL_SUBAGENT_MODEL"]),
            "effort": self.resolve_env(&["SUBAGENT_EFFORT", "KRILL_SUBAGENT_EFFORT"]),
        })
    }

    /// Create all private (`0700`) runtime and state directories.
    ///
    /// # Errors
    ///
    /// Returns an I/O error if any directory cannot be created.
    pub fn ensure_dirs(&self) -> Result<()> {
        for dir in [
            self.run_dir(),
            self.run_bin_dir(),
            self.logs_dir(),
            self.releases_dir(),
            self.inbox_dir(),
            self.outbox_root(),
            self.threads_dir(),
            self.sessions_dir(),
            self.timers_dir(),
            self.memory_dir(),
            self.workspace_dir(),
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
            "krill-store-{tag}-{}-{}",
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
        for bad in [
            "",
            "slack",
            "slack:",
            ":x",
            "Slack:x",
            "a b:x",
            "slack:a\nb",
            "slack:a\"b",
            "slack:a b",
        ] {
            assert!(Address::try_new(bad).is_err(), "expected invalid: {bad:?}");
        }
    }

    #[test]
    fn find_tool_plugin_rejects_traversal_and_reserved_dirs() {
        let dir = temp_dir("plugin-sec");
        let evil = dir.join("evil");
        create_private_dirs(&evil).expect("evil dir");
        let script = evil.join("listen");
        std::fs::write(&script, "#!/bin/sh\necho hi\n").expect("write");
        std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o700)).expect("chmod");
        let layout = Layout::new(dir.join("inst"));
        layout.ensure_dirs().expect("dirs");
        assert!(find_tool_plugin(&layout, evil.to_str().unwrap(), "listen").is_none());
        assert!(find_tool_plugin(&layout, "../evil", "listen").is_none());
        assert!(find_tool_plugin(&layout, "engines", "run").is_none());
        assert!(find_tool_plugin(&layout, "comms", "listen").is_none());
        assert!(find_tool_plugin(&layout, "lib", "ctl").is_none());
        assert!(find_tool_plugin(&layout, "memory", "../evil/listen").is_none());
        let _ = std::fs::remove_dir_all(&dir);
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
    fn parse_env_file_handles_export_and_quotes() {
        let dir = temp_dir("dotenv");
        let p = dir.join(".env");
        std::fs::write(
            &p,
            "# comment\nFOO=bar\nexport BAZ=\"hello world\"\nQUX='single'\nempty=\n",
        )
        .expect("write");
        let map = parse_env_file(&p);
        assert_eq!(map.get("FOO").map(String::as_str), Some("bar"));
        assert_eq!(map.get("BAZ").map(String::as_str), Some("hello world"));
        assert_eq!(map.get("QUX").map(String::as_str), Some("single"));
        assert_eq!(map.get("empty"), None);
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
        assert_eq!(store.count(), 2);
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
    fn dir_watcher_wakes_promptly_on_file_creation() {
        let dir = temp_dir("watch");
        let mut watcher = DirWatcher::new();
        assert!(watcher.is_active());
        assert!(watcher.watch(&dir));
        let target = dir.join("hello.json");
        let writer = std::thread::spawn(move || {
            std::thread::sleep(std::time::Duration::from_millis(20));
            std::fs::write(target, b"{}").expect("write");
        });
        let started = std::time::Instant::now();
        let woke = watcher.wait(std::time::Duration::from_secs(2));
        writer.join().expect("join");
        assert!(woke);
        assert!(started.elapsed() < std::time::Duration::from_millis(500));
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
