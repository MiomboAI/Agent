//! File-spool domain types, private atomic persistence, and plugin discovery.
//!
//! Everything in `state/` uses one atomic `0600` JSON file per item (`inbox/`,
//! `outbox/<comms>/`, `threads/`, `timers/`) so separate processes (kernel, comms
//! plugins, `agent ctl`, Layer 0) collaborate cleanly without sockets or locks.

use crate::error::{Error, Result};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;
use std::ffi::OsString;
use std::fmt;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

static TEMP_SEQ: AtomicU64 = AtomicU64::new(0);
static ID_SEQ: AtomicU64 = AtomicU64::new(0);

/// Maximum timer delay (7 days).
pub const MAX_TIMER_DELAY_SECS: u64 = 7 * 24 * 60 * 60;
/// Maximum pending timers per instance.
pub const MAX_PENDING_TIMERS: usize = 32;
/// Maximum characters in a timer prompt.
pub const MAX_TIMER_PROMPT_CHARS: usize = 4_000;

// ---------------------------------------------------------------------------
// Core domain types: Address, Event, Outbound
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
    /// Non-human wake-up: timer, tmux hook, Layer 0 rollback, or webhook.
    Signal,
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

// ---------------------------------------------------------------------------
// Instance directory layout & plugin discovery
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

    /// Resolve `AGENT_ROOT`, `AGENT_ENV_FILE`, and `AGENT_PLUGINS_DIR` from environment.
    #[must_use]
    pub fn from_env() -> Self {
        let env_path = |key: &str| {
            std::env::var_os(key)
                .filter(|v| !v.is_empty())
                .map(PathBuf::from)
        };
        let root = env_path("AGENT_ROOT")
            .unwrap_or_else(|| std::env::current_dir().unwrap_or_else(|_| PathBuf::from(".")));
        Self {
            root,
            env_override: env_path("AGENT_ENV_FILE"),
            plugins_override: env_path("AGENT_PLUGINS_DIR"),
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

    /// Private shim directory (`run/bin/`) prepended to `PATH` so bare `agent` always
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

    /// Graceful reload trigger file (`run/reload`).
    #[must_use]
    pub fn reload_path(&self) -> PathBuf {
        self.run_dir().join("reload")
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

/// Plugin category (`engines` or `comms`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PluginKind {
    /// Engine runner plugin (`plugins/engines/<name>/run`).
    Engine,
    /// Comms adapter plugin (`plugins/comms/<name>/listen` and optional `ctl`).
    Comms,
}

impl PluginKind {
    /// Directory name under `plugins/`.
    #[must_use]
    pub const fn dir_name(self) -> &'static str {
        match self {
            Self::Engine => "engines",
            Self::Comms => "comms",
        }
    }
}

/// Discovered plugin directory and optional `plugin.json` manifest.
#[derive(Debug, Clone)]
pub struct PluginInfo {
    /// Plugin name (directory basename).
    pub name: String,
    /// Plugin directory on disk.
    pub dir: PathBuf,
    /// Parsed `plugin.json` metadata if present.
    pub manifest: Value,
}

impl PluginInfo {
    /// Locate an executable entrypoint inside this plugin folder (e.g. `"run"`, `"listen"`, `"ctl"`).
    #[must_use]
    pub fn entrypoint(&self, name: &str) -> Option<PathBuf> {
        let path = self.dir.join(name);
        is_executable_file(&path).then_some(path)
    }
}

/// Discover all plugins of `kind` across [`Layout::plugin_search_dirs`] (first match wins).
#[must_use]
pub fn discover_plugins(layout: &Layout, kind: PluginKind) -> Vec<PluginInfo> {
    let mut found: BTreeMap<String, PluginInfo> = BTreeMap::new();
    for base in layout.plugin_search_dirs() {
        let dir = base.join(kind.dir_name());
        let Ok(entries) = fs::read_dir(&dir) else {
            continue;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if !path.is_dir() {
                continue;
            }
            let Some(name) = path
                .file_name()
                .and_then(|n| n.to_str())
                .map(str::to_string)
            else {
                continue;
            };
            if name.starts_with('.') || found.contains_key(&name) {
                continue;
            }
            let manifest = fs::read_to_string(path.join("plugin.json"))
                .ok()
                .and_then(|s| serde_json::from_str(&s).ok())
                .unwrap_or(Value::Null);
            found.insert(
                name.clone(),
                PluginInfo {
                    name,
                    dir: path,
                    manifest,
                },
            );
        }
    }
    found.into_values().collect()
}

/// Resolve one named plugin of `kind`.
///
/// # Errors
///
/// Returns an error if the plugin name is invalid or not found.
pub fn find_plugin(layout: &Layout, kind: PluginKind, name: &str) -> Result<PluginInfo> {
    let clean = name.trim();
    if clean.is_empty()
        || !clean
            .chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-' || c == '_')
    {
        return Err(Error::msg(format!("invalid plugin name: {name:?}")));
    }
    discover_plugins(layout, kind)
        .into_iter()
        .find(|p| p.name == clean)
        .ok_or_else(|| Error::msg(format!("{} plugin not found: {clean}", kind.dir_name())))
}

fn is_executable_file(path: &Path) -> bool {
    fs::metadata(path)
        .map(|m| m.is_file() && (m.permissions().mode() & 0o111 != 0))
        .unwrap_or(false)
}

// ---------------------------------------------------------------------------
// Time, hashing, .env, and atomic 0600/0700 filesystem primitives
// ---------------------------------------------------------------------------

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
    let seq = ID_SEQ.fetch_add(1, Ordering::Relaxed);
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

// ---------------------------------------------------------------------------
// File spools: Inbox, Outbox, Threads, Timers
// ---------------------------------------------------------------------------

fn list_sorted_json(dir: &Path) -> Result<Vec<PathBuf>> {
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

fn sanitize_stem(id: &str) -> String {
    id.chars()
        .filter(|c| c.is_ascii_alphanumeric() || *c == '-' || *c == '_')
        .take(48)
        .collect()
}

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
        let seq = ID_SEQ.fetch_add(1, Ordering::Relaxed);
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
        let mut out = Vec::new();
        for path in list_sorted_json(&self.dir)? {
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
        let seq = ID_SEQ.fetch_add(1, Ordering::Relaxed);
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

    /// Count stored threads on disk.
    #[must_use]
    pub fn count(&self) -> usize {
        list_sorted_json(&self.dir).map(|v| v.len()).unwrap_or(0)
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

    /// Atomically claim (remove) and return all timers with `fire_at_ms <= now`.
    /// Recurring timers (`interval_secs = Some(s)`) are atomically rescheduled before removal.
    ///
    /// # Errors
    ///
    /// Returns an error if the directory cannot be listed.
    pub fn pop_due(&self, now: u64) -> Result<Vec<TimerEntry>> {
        let mut due = Vec::new();
        for path in list_sorted_json(&self.dir)? {
            let Ok(raw) = fs::read_to_string(&path) else {
                continue;
            };
            let Ok(entry) = serde_json::from_str::<TimerEntry>(&raw) else {
                continue;
            };
            if entry.fire_at_ms <= now {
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
                    let _ = write_json_atomic(&next_path, &next_entry);
                }
                if fs::remove_file(&path).is_ok() {
                    due.push(entry);
                }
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

/// Discover standalone tool plugins directly under `plugins/<name>/` (such as `plugins/memory/`).
///
/// Ignores the built-in category folders (`engines`, `comms`, `lib`) and requires a `plugin.json`
/// manifest so helper folders are not misreported as plugins.
#[must_use]
pub fn discover_tool_plugins(layout: &Layout) -> Vec<PluginInfo> {
    let mut found: BTreeMap<String, PluginInfo> = BTreeMap::new();
    for base in layout.plugin_search_dirs() {
        let Ok(entries) = fs::read_dir(&base) else {
            continue;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if !path.is_dir() {
                continue;
            }
            let Some(name) = path
                .file_name()
                .and_then(|n| n.to_str())
                .map(str::to_string)
            else {
                continue;
            };
            if name.starts_with('.')
                || matches!(name.as_str(), "engines" | "comms" | "lib")
                || found.contains_key(&name)
            {
                continue;
            }
            let manifest_path = path.join("plugin.json");
            let Ok(raw) = fs::read_to_string(&manifest_path) else {
                continue;
            };
            let manifest = serde_json::from_str(&raw).unwrap_or(Value::Null);
            found.insert(
                name.clone(),
                PluginInfo {
                    name,
                    dir: path,
                    manifest,
                },
            );
        }
    }
    found.into_values().collect()
}

/// Locate an optional standalone plugin entrypoint under `<plugins_dir>/<subdir>/<entrypoint>`
/// (e.g. `plugins/memory/ctl`).
#[must_use]
pub fn find_tool_plugin(layout: &Layout, subdir: &str, entrypoint: &str) -> Option<PathBuf> {
    for base in layout.plugin_search_dirs() {
        let candidate = base.join(subdir).join(entrypoint);
        if is_executable_file(&candidate) {
            return Some(candidate);
        }
    }
    None
}

/// Metadata recorded by `agent ctl promote` so Layer 0 knows where to send rollback reports.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PromoteMeta {
    /// Target address for rollback notifications.
    pub notify_addr: Address,
    /// Promoted release path.
    pub release_path: String,
    /// Promotion timestamp in Unix milliseconds.
    pub promoted_ms: u64,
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
    next_seq: std::sync::Mutex<u64>,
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
            next_seq: std::sync::Mutex::new(last_seq + 1),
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
        if let Some(seq) = slice
            .lines()
            .rev()
            .find(|l| !l.trim().is_empty())
            .and_then(|l| serde_json::from_str::<Value>(l).ok())
            .and_then(|v| v.get("seq").and_then(Value::as_u64))
        {
            return Some(seq);
        }
        if start == 0 {
            return None;
        }
        window = window.saturating_mul(2).min(len);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn temp_dir(tag: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "agent-v3-store-{tag}-{}-{}",
            std::process::id(),
            TEMP_SEQ.fetch_add(1, Ordering::Relaxed)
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
            fs::metadata(&path).expect("meta").permissions().mode() & 0o777,
            0o600
        );
        let link = dir.join("link.json");
        std::os::unix::fs::symlink(&path, &link).expect("symlink");
        assert!(write_private_atomic(&link, b"nope").is_err());
        let _ = fs::remove_dir_all(&dir);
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
        let _ = fs::remove_dir_all(&dir);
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
                session_id: None,
                model: None,
                text: &payload,
                ts_ms: 1_000,
            })
            .expect("append");
        }
        assert!(fs::metadata(&path).expect("meta").len() > 100_000);
        let reopened = EventLog::open(path);
        assert_eq!(reopened.last_seq(), 30);
        let next = reopened
            .append(NewMemoryEntry {
                addr: &addr,
                direction: LogDirection::Out,
                kind: EventKind::Message,
                sender: "agent",
                session_id: None,
                model: Some("test"),
                text: "done",
                ts_ms: 2_000,
            })
            .expect("append next");
        assert_eq!(next, 31);
        let _ = fs::remove_dir_all(&dir);
    }
}
