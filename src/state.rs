//! Configuration, identity, and JSON state files.
//!
//! Mirrors the JavaScript layout: `<root>/state/*.json`,
//! `<root>/runtime/{threads,sessions}`, `<root>/identity.md`.

use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fs;
use std::io::{self, Write};
use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

static TEMP_SEQUENCE: AtomicU64 = AtomicU64::new(0);

#[derive(Debug, Clone)]
pub struct Config {
    pub root: PathBuf,
    pub session_prefix: String,
    pub front_engine: String,
    pub front_model: String,
    /// Front-turn reasoning effort (`AGENT_EFFORT`); empty = engine default.
    pub front_effort: String,
    /// Front service tier (`AGENT_SERVICE_TIER`); carried for
    /// config-shape parity with the JS slots.
    pub front_service_tier: String,
    /// Heartbeat slot model (`HEARTBEAT_MODEL`); unset, it is the
    /// front end's, exactly as in the JS `CONFIG`.
    pub heartbeat_model: String,
    pub heartbeat_effort: String,
    pub heartbeat_service_tier: String,
    pub sub_engine: String,
    pub sub_model: String,
    /// Sub-agent reasoning effort (`SUBAGENT_EFFORT`); empty = engine default.
    pub sub_effort: String,
    /// Fleet pool for birth registration (`SUBAGENT_POOL`); empty disables sidecars.
    pub sub_pool: String,
    /// `BRIDGE_CHANNEL_ID`, when set: non-mention messages in this
    /// channel reach the agent (see the bridge rules in app.rs).
    pub bridge_channel_id: Option<String>,
    /// Independent scheduled turns, loaded once from the environment at boot.
    pub secondary_cron: Option<crate::secondary_cron::SecondaryCronConfig>,
    /// Engine turn timeout (`AGENT_TIMEOUT_MS`, default 300000 like the JS).
    pub timeout_ms: u64,
}

impl Config {
    pub fn from_env(root: PathBuf) -> Self {
        let env = |k: &str, d: &str| std::env::var(k).unwrap_or_else(|_| d.to_string());
        // The JS supervisor's SUBAGENT_* names take precedence; the
        // prototype's original AGENT_SUBAGENT_* names stay as fallbacks.
        let env_first = |keys: &[&str], d: &str| {
            keys.iter()
                .find_map(|k| std::env::var(k).ok())
                .unwrap_or_else(|| d.to_string())
        };
        // Engine names are case-insensitive in the JS CONFIG
        // (`toLowerCase()`), and its slot defaults come from the
        // engine catalog: front model AGENT_MODEL || AGY_MODEL ||
        // ENGINE_FRONTEND_MODELS[engine], front effort/tier from
        // ENGINE_FRONTEND_EFFORTS/TIERS, sub-agent model/effort from
        // ENGINE_WORKER_MODELS/EFFORTS. This port's built-in engines
        // (mock/command, and the mock default when AGENT_ENGINE is
        // unset) keep their prototype defaults instead.
        let front_engine = env("AGENT_ENGINE", "mock").to_lowercase();
        let catalog = crate::detect::ENGINE_NAMES.contains(&front_engine.as_str());
        let front_model = match env_first(&["AGENT_MODEL", "AGY_MODEL"], "") {
            m if !m.is_empty() => m,
            _ if catalog => crate::detect::frontend_model(&front_engine).unwrap_or("").to_string(),
            _ => "mock".to_string(),
        };
        let front_effort = env("AGENT_EFFORT", "");
        let front_effort = if front_effort.is_empty() && catalog {
            crate::detect::frontend_effort(&front_engine).unwrap_or("").to_string()
        } else {
            front_effort
        };
        let front_service_tier = env("AGENT_SERVICE_TIER", "");
        let front_service_tier = if front_service_tier.is_empty() && catalog {
            crate::detect::frontend_tier(&front_engine).unwrap_or("").to_string()
        } else {
            front_service_tier
        };
        let sub_engine = env_first(&["SUBAGENT_ENGINE", "AGENT_SUBAGENT_ENGINE"], &front_engine).to_lowercase();
        let sub_model = match env_first(&["SUBAGENT_MODEL", "AGENT_SUBAGENT_MODEL"], "") {
            m if !m.is_empty() => m,
            _ => crate::detect::worker_model(&sub_engine)
                .map(str::to_string)
                .unwrap_or_else(|| front_model.clone()),
        };
        let sub_effort = env_first(&["SUBAGENT_EFFORT", "AGENT_SUBAGENT_EFFORT"], "");
        let sub_effort = if sub_effort.is_empty() {
            crate::detect::worker_effort(&sub_engine).unwrap_or("").to_string()
        } else {
            sub_effort
        };
        Config {
            heartbeat_model: env_first(&["HEARTBEAT_MODEL"], &front_model),
            heartbeat_effort: env_first(&["HEARTBEAT_EFFORT"], &front_effort),
            heartbeat_service_tier: env_first(&["HEARTBEAT_SERVICE_TIER"], &front_service_tier),
            front_service_tier,
            root,
            session_prefix: env("AGENT_SESSION_PREFIX", "agent"),
            sub_engine,
            sub_model,
            sub_effort,
            sub_pool: env("SUBAGENT_POOL", ""),
            front_engine,
            front_model,
            front_effort,
            bridge_channel_id: std::env::var("BRIDGE_CHANNEL_ID")
                .ok()
                .filter(|v| !v.trim().is_empty()),
            secondary_cron: crate::secondary_cron::SecondaryCronConfig::from_env(),
            timeout_ms: env_first(&["AGENT_TIMEOUT_MS", "AGY_TIMEOUT_MS"], "")
                .parse()
                .unwrap_or(300_000),
        }
    }
    pub fn state_dir(&self) -> PathBuf {
        self.root.join("state")
    }
    pub fn runtime_dir(&self) -> PathBuf {
        self.root.join("runtime")
    }
    pub fn sessions_dir(&self) -> PathBuf {
        self.runtime_dir().join("sessions")
    }
    pub fn identity_path(&self) -> PathBuf {
        self.root.join("identity.md")
    }
    /// The `.env` file the setup flows and `config_set` persist to
    /// (`AGENT_ENV_FILE`, else `<root>/.env`, as in the JS version).
    pub fn env_path(&self) -> PathBuf {
        env_file_path(&self.root)
    }
    pub fn ensure_dirs(&self) -> std::io::Result<()> {
        create_private_dirs(&self.state_dir())?;
        create_private_dirs(&self.sessions_dir())?;
        create_private_dirs(&self.runtime_dir().join("threads"))?;
        Ok(())
    }
}

/// Load identity.md. Missing file means rules-only operation, with a
/// warning from the caller — never a crash.
pub fn load_identity(config: &Config) -> String {
    fs::read_to_string(config.identity_path()).unwrap_or_default()
}

/// Prompt for a NEW conversation: identity first, then the operating
/// rules. Existing conversations never get this again — the identity
/// lives in the engine's history from turn one.
pub fn first_turn_prompt(identity: &str, rules: &str) -> String {
    if identity.trim().is_empty() {
        rules.to_string()
    } else {
        format!("{}\n\n{}", identity.trim(), rules)
    }
}

pub type Conversations = BTreeMap<String, String>;

/// Serialized with the JS supervisor's camelCase keys so the state
/// files can be shared with it; the prototype's original snake_case
/// keys are accepted as aliases when reading.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SupervisionEntry {
    pub channel: String,
    #[serde(default, alias = "thread_ts")]
    pub thread_ts: Option<String>,
    #[serde(default, alias = "status_thread_ts")]
    pub status_thread_ts: Option<String>,
    #[serde(default)]
    pub sessions: Vec<String>,
    #[serde(default, alias = "task_summary")]
    pub task_summary: String,
    #[serde(default, alias = "last_check")]
    pub last_check: u64,
    #[serde(default, alias = "idle_since")]
    pub idle_since: Option<u64>,
    #[serde(default, alias = "idle_escalations")]
    pub idle_escalations: u32,
    /// SHA-1 screen hashes by session; `None` (JSON null) when a
    /// pane could not be captured, exactly as the JS writes it.
    #[serde(default, alias = "pane_hashes")]
    pub pane_hashes: BTreeMap<String, Option<String>>,
    #[serde(default)]
    pub skips: u32,
}

pub type Supervision = BTreeMap<String, SupervisionEntry>;

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TmuxMetaEntry {
    #[serde(default, alias = "created_by")]
    pub created_by: Option<String>,
    #[serde(default)]
    pub channel: Option<String>,
    #[serde(default, alias = "created_at")]
    pub created_at: String,
    #[serde(default)]
    pub task: String,
    #[serde(default)]
    pub engine: Option<String>,
    #[serde(default)]
    pub model: Option<String>,
    #[serde(default)]
    pub effort: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gate: Option<crate::gate::GateBinding>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub closed: Option<bool>,
}

pub type TmuxMeta = BTreeMap<String, TmuxMetaEntry>;

/// One pending `present_choices` question, persisted in
/// `state/choices.json` keyed by the Slack message ts so a click
/// still routes after a service restart (the JS choices store).
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ChoiceRecord {
    pub key: String,
    pub channel: String,
    #[serde(rename = "threadRoot", default)]
    pub thread_root: Option<String>,
    #[serde(default)]
    pub question: String,
    #[serde(rename = "postedAt", default)]
    pub posted_at: u64,
}

pub type Choices = BTreeMap<String, ChoiceRecord>;

pub fn read_json_or_default<T: Default + for<'de> Deserialize<'de>>(path: &Path) -> T {
    fs::read_to_string(path)
        .ok()
        .and_then(|s| serde_json::from_str(&s).ok())
        .unwrap_or_default()
}

/// Current time in milliseconds since the Unix epoch.
pub fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

/// UTC civil time for a millisecond timestamp:
/// (year, month, day, hour, minute, second, millis). The days-to-date
/// conversion is Howard Hinnant's civil-from-days algorithm.
pub fn utc_civil(ms: u64) -> (i64, u32, u32, u32, u32, u32, u32) {
    let days = (ms / 86_400_000) as i64;
    let rem = ms % 86_400_000;
    let (hour, minute, second, millis) = (
        (rem / 3_600_000) as u32,
        (rem % 3_600_000 / 60_000) as u32,
        (rem % 60_000 / 1000) as u32,
        (rem % 1000) as u32,
    );
    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = if m <= 2 { y + 1 } else { y };
    (year, m as u32, d as u32, hour, minute, second, millis)
}

/// ISO-8601 UTC timestamp, matching JS `new Date().toISOString()`
/// (e.g. `2026-10-31T12:34:56.789Z`).
pub fn iso_utc(ms: u64) -> String {
    let (y, mo, d, h, mi, s, milli) = utc_civil(ms);
    format!("{y:04}-{mo:02}-{d:02}T{h:02}:{mi:02}:{s:02}.{milli:03}Z")
}

/// The one-line slot summary (JS `slotSummary`), e.g.
/// `engine=muse | front end=muse-wonder-full-1.0 @ low | sub agents(muse)=muse-wonder-full-1.0 @ max`.
/// The heartbeat slot is only named when it is split from the front end.
pub fn slot_summary(config: &Config) -> String {
    fn fmt(model: &str, effort: &str) -> String {
        if effort.is_empty() {
            model.to_string()
        } else {
            format!("{model} @ {effort}")
        }
    }
    let hb_split = config.heartbeat_model != config.front_model
        || config.heartbeat_effort != config.front_effort;
    format!(
        "engine={} | front end={}{}{} | sub agents({})={}",
        config.front_engine,
        fmt(&config.front_model, &config.front_effort),
        if hb_split { " | heartbeat=" } else { "" },
        if hb_split {
            fmt(&config.heartbeat_model, &config.heartbeat_effort)
        } else {
            String::new()
        },
        config.sub_engine,
        fmt(&config.sub_model, &config.sub_effort),
    )
}

/// `<root>/.env`, or `AGENT_ENV_FILE` when set (JS `ENV_FILE`).
pub fn env_file_path(root: &Path) -> PathBuf {
    std::env::var("AGENT_ENV_FILE")
        .map(PathBuf::from)
        .unwrap_or_else(|_| root.join(".env"))
}

/// Persist configuration into `.env`: rewrite the managed keys in
/// place (a `None` value deletes the key), preserving everything
/// else, in update order for appended keys. This is the single
/// write path — the setup flows and the agent's `config_set` tool
/// both go through it (the JS `persistEnv`). Values are never
/// logged by this function. Creates and replaces the file with mode 0600;
/// unreadable or non-regular existing files are left untouched.
pub fn persist_env(path: &Path, updates: &[(String, Option<String>)]) -> std::io::Result<()> {
    require_regular_or_missing(path)?;
    // JS: a missing file starts from zero lines (not one empty line).
    let existing = match fs::read_to_string(path) {
        Ok(text) => Some(text),
        Err(error) if error.kind() == io::ErrorKind::NotFound => None,
        Err(error) => return Err(error),
    };
    let lines: Vec<&str> = match &existing {
        Some(text) => text.split('\n').collect(),
        None => Vec::new(),
    };
    let mut seen: Vec<&str> = Vec::new();
    let mut out: Vec<String> = Vec::new();
    for line in lines {
        let key = parse_env_key(line);
        match key.and_then(|k| updates.iter().find(|(uk, _)| uk == k).map(|u| (k, u))) {
            Some((k, (_, value))) => {
                seen.push(k);
                if let Some(v) = value {
                    out.push(format!("{k}={v}"));
                }
            }
            None => out.push(line.to_string()),
        }
    }
    for (k, v) in updates {
        if !seen.contains(&k.as_str()) {
            if let Some(v) = v {
                out.push(format!("{k}={v}"));
            }
        }
    }
    let mut text = out.join("\n");
    while text.ends_with('\n') {
        text.pop();
    }
    text.push('\n');
    write_private_atomic(path, text.as_bytes())
}

fn parse_env_key(line: &str) -> Option<&str> {
    // JS: /^\s*([A-Z0-9_]+)\s*=/
    let trimmed = line.trim_start();
    let key_len = trimmed
        .chars()
        .take_while(|c| c.is_ascii_uppercase() || c.is_ascii_digit() || *c == '_')
        .map(char::len_utf8)
        .sum::<usize>();
    if key_len == 0 {
        return None;
    }
    let (key, rest) = trimmed.split_at(key_len);
    if rest.trim_start().starts_with('=') {
        Some(key)
    } else {
        None
    }
}

/// Load `.env` values into the process environment without
/// overriding variables already set (the JS boot behavior via
/// `process.loadEnvFile`). Best effort: a missing file is fine.
pub fn load_env_file(path: &Path) {
    let Ok(text) = fs::read_to_string(path) else { return };
    for line in text.lines() {
        let Some(key) = parse_env_key(line) else { continue };
        if std::env::var_os(key).is_some() {
            continue;
        }
        let Some((_, value)) = line.split_once('=') else { continue };
        let mut value = value.trim();
        if value.len() >= 2
            && ((value.starts_with('"') && value.ends_with('"'))
                || (value.starts_with('\'') && value.ends_with('\'')))
        {
            value = &value[1..value.len() - 1];
        }
        std::env::set_var(key, value);
    }
}

/// Atomic, owner-only JSON replacement, including files with older wider modes.
pub fn write_json_atomic<T: Serialize>(path: &Path, value: &T) -> std::io::Result<()> {
    write_private_atomic(path, serde_json::to_string_pretty(value)?.as_bytes())
}

fn create_private_dirs(path: &Path) -> io::Result<()> {
    // Existing directories retain the operator's policy. Only new directories
    // receive 0700, including missing intermediate directories.
    fs::DirBuilder::new().recursive(true).mode(0o700).create(path)
}

fn require_regular_or_missing(path: &Path) -> io::Result<()> {
    match fs::symlink_metadata(path) {
        Ok(metadata) if metadata.file_type().is_file() => Ok(()),
        Ok(_) => Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "configuration/state destination must be a regular file",
        )),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error),
    }
}

pub(crate) fn write_private_atomic(path: &Path, bytes: &[u8]) -> io::Result<()> {
    require_regular_or_missing(path)?;
    let parent = path.parent().filter(|p| !p.as_os_str().is_empty()).unwrap_or(Path::new("."));
    create_private_dirs(parent)?;
    let name = path.file_name().ok_or_else(|| {
        io::Error::new(io::ErrorKind::InvalidInput, "destination has no filename")
    })?;

    // Exclusive creation avoids both collisions and following pre-existing
    // temporary-file symlinks. Never truncate another writer's temporary file.
    let (temporary, mut file) = loop {
        let mut temporary_name = std::ffi::OsString::from(".");
        temporary_name.push(name);
        temporary_name.push(format!(
            ".{}.{}.tmp",
            std::process::id(),
            TEMP_SEQUENCE.fetch_add(1, Ordering::Relaxed)
        ));
        let temporary = parent.join(temporary_name);
        match fs::OpenOptions::new().write(true).create_new(true).mode(0o600).open(&temporary) {
            Ok(file) => break (temporary, file),
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => continue,
            Err(error) => return Err(error),
        }
    };
    let result = (|| {
        // An unusually restrictive umask must not make the replacement unreadable
        // to its owner. No group/other access is ever granted, even temporarily.
        file.set_permissions(fs::Permissions::from_mode(0o600))?;
        file.write_all(bytes)?;
        file.sync_all()?;
        fs::rename(&temporary, path)?;
        fs::File::open(parent)?.sync_all()
    })();
    if result.is_err() {
        let _ = fs::remove_file(&temporary);
    }
    result
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn state_round_trips() {
        let dir = std::env::temp_dir().join(format!("rs-proto-state-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let cfg = Config::from_env(dir.clone());
        cfg.ensure_dirs().unwrap();
        let mut conv: Conversations = BTreeMap::new();
        conv.insert("dm:X".to_string(), "conv-1".to_string());
        let path = cfg.state_dir().join("conversations.json");
        write_json_atomic(&path, &conv).unwrap();
        let back: Conversations = read_json_or_default(&path);
        assert_eq!(back.get("dm:X").map(String::as_str), Some("conv-1"));
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn conversations_json_matches_js_shape() {
        // The JS supervisor's conversations.json is a flat
        // { key: conversation_id } object and nothing else.
        let mut conv: Conversations = BTreeMap::new();
        conv.insert("dm:D1".to_string(), "sess-1".to_string());
        conv.insert("C1:99.9".to_string(), "sess-2".to_string());
        let json = serde_json::to_string(&conv).unwrap();
        assert_eq!(json, r#"{"C1:99.9":"sess-2","dm:D1":"sess-1"}"#);
        let back: Conversations = serde_json::from_str(r#"{"dm:D9":"sess-9"}"#).unwrap();
        assert_eq!(back.get("dm:D9").map(String::as_str), Some("sess-9"));
    }

    #[test]
    fn supervision_json_uses_js_camelcase_and_reads_snake() {
        let entry = SupervisionEntry {
            channel: "C1".to_string(),
            thread_ts: Some("1.1".to_string()),
            task_summary: "do it".to_string(),
            last_check: 42,
            idle_since: Some(7),
            idle_escalations: 1,
            ..Default::default()
        };
        let json = serde_json::to_string(&entry).unwrap();
        for key in ["threadTs", "taskSummary", "lastCheck", "idleSince", "idleEscalations", "paneHashes"] {
            assert!(json.contains(&format!("\"{key}\"")), "serialized with JS key {key}: {json}");
        }
        assert!(!json.contains("thread_ts"), "no snake_case keys written: {json}");
        // Old prototype files (snake_case) still load via aliases.
        let legacy = r#"{"channel":"C2","thread_ts":"2.2","task_summary":"old","last_check":5,"idle_escalations":2}"#;
        let parsed: SupervisionEntry = serde_json::from_str(legacy).unwrap();
        assert_eq!(parsed.thread_ts.as_deref(), Some("2.2"));
        assert_eq!(parsed.task_summary, "old");
        assert_eq!(parsed.idle_escalations, 2);
        // A JS-written entry loads too.
        let js = r#"{"channel":"C3","threadTs":"3.3","statusThreadTs":"3.3","sessions":["a-b"],"taskSummary":"js","lastCheck":9,"paneHashes":{"a-b":"h1","gone":null},"skips":2,"idleSince":11,"idleEscalations":0}"#;
        let parsed: SupervisionEntry = serde_json::from_str(js).unwrap();
        assert_eq!(parsed.sessions, vec!["a-b".to_string()]);
        assert_eq!(
            parsed.pane_hashes.get("a-b"),
            Some(&Some("h1".to_string())),
            "JS SHA-1 hashes load"
        );
        assert_eq!(
            parsed.pane_hashes.get("gone"),
            Some(&None),
            "a null hash (uncapturable pane) loads as None"
        );
        assert_eq!(parsed.skips, 2);
    }

    #[test]
    fn persist_env_rewrites_deletes_and_appends() {
        let dir = std::env::temp_dir().join(format!("rs-persist-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let path = dir.join(".env");
        fs::write(&path, "# comment\nAGENT_MODEL=old\nOTHER=keep\nAGENT_EFFORT=low\n").unwrap();
        persist_env(
            &path,
            &[
                ("AGENT_MODEL".to_string(), Some("new".to_string())),
                ("AGENT_EFFORT".to_string(), None),
                ("SUBAGENT_MODEL".to_string(), Some("worker".to_string())),
            ],
        )
        .unwrap();
        let text = fs::read_to_string(&path).unwrap();
        // The blank line before the appended key is the JS shape:
        // splitting a newline-terminated file yields a final empty
        // line, and unseen keys append after it.
        assert_eq!(text, "# comment\nAGENT_MODEL=new\nOTHER=keep\n\nSUBAGENT_MODEL=worker\n");
        // A fresh file is created when none exists.
        let fresh = dir.join("fresh/.env");
        persist_env(&fresh, &[("AGENT_ENGINE".to_string(), Some("muse".to_string()))]).unwrap();
        assert_eq!(fs::read_to_string(&fresh).unwrap(), "AGENT_ENGINE=muse\n");
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn iso_utc_matches_js_shape() {
        assert_eq!(iso_utc(0), "1970-01-01T00:00:00.000Z");
        // 2026-10-31T12:34:56.789Z
        assert_eq!(iso_utc(1_793_450_096_789), "2026-10-31T12:34:56.789Z");
        let cfg = Config::from_env(std::env::temp_dir());
        assert!(slot_summary(&cfg).starts_with("engine="));
    }

    #[test]
    fn first_prompt_puts_identity_ahead_of_rules() {
        let p = first_turn_prompt("I am Seven.", "RULES");
        assert!(p.starts_with("I am Seven."));
        assert!(p.contains("RULES"));
        assert_eq!(first_turn_prompt("", "RULES"), "RULES");
    }
}
