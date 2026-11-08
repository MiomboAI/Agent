//! Closed metadata interface to the canonical Fleet Harness launch gate.
//! This module never constructs an engine command or falls back to direct tmux.

use crate::engine::run_engine_cli;
use crate::state::{now_ms, write_json_atomic, Config};
use regex::Regex;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::fs;
use std::io::Write;
use std::os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

static REQUEST_SEQUENCE: AtomicU64 = AtomicU64::new(0);

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct LaunchRequest {
    pub session: String,
    pub owner: String,
    pub project: String,
    pub cwd: String,
    pub task: String,
    pub task_kind: String,
    pub checkpoint: String,
    pub output: String,
    pub harness: String,
    pub model: String,
    pub effort: String,
    pub pool: String,
    pub supervised: bool,
    pub job_id: String,
    pub job_record: String,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct GateBinding {
    pub request: LaunchRequest,
    pub release: Value,
}

fn required(args: &Value, key: &str) -> Result<String, String> {
    args.get(key).and_then(Value::as_str).map(str::trim).filter(|v| !v.is_empty())
        .map(str::to_string).ok_or_else(|| format!("tmux_create requires a non-empty {key}"))
}

pub fn request_from_args(config: &Config, args: &Value) -> Result<(LaunchRequest, String), String> {
    let brief = required(args, "task")?;
    let allowed = ["name", "task", "project", "cwd", "ticket", "checkpoint", "output", "job_id", "job_record"];
    let object = args.as_object().ok_or("tmux_create arguments must be an object")?;
    if object.keys().any(|key| !allowed.contains(&key.as_str())) {
        return Err("unsupported tmux_create metadata; commands, flags and engine overrides are forbidden".into());
    }
    let lane = required(args, "name")?;
    let project = required(args, "project")?;
    let slug = Regex::new(r"^[a-z0-9][a-z0-9-]*$").map_err(|e| e.to_string())?;
    if [&lane, &project, &config.session_prefix].iter().any(|value| !slug.is_match(value)) {
        return Err("name, project and configured owner must be lowercase slugs".into());
    }
    let harness = match config.sub_engine.as_str() {
        "claude" => "claude-code",
        "muse" => "muse-cli",
        "codex" => "codex",
        "kimi" => "kimi",
        "pi" => "pi",
        "grok" => "grok-build",
        "agy" => "agy",
        _ => return Err("configured sub-agent engine has no verified canonical gate adapter".into()),
    };
    for (key, value) in [("model", &config.sub_model), ("effort", &config.sub_effort), ("pool", &config.sub_pool)] {
        if value.trim().is_empty() {
            return Err(format!("configured sub-agent {key} is required for a gated launch"));
        }
    }
    Ok((LaunchRequest {
        session: format!("{}-{project}-{lane}", config.session_prefix),
        owner: config.session_prefix.clone(), project,
        cwd: required(args, "cwd")?, task: required(args, "ticket")?, task_kind: "ticket".into(),
        checkpoint: required(args, "checkpoint")?, output: required(args, "output")?,
        harness: harness.into(), model: config.sub_model.clone(), effort: config.sub_effort.clone(),
        pool: config.sub_pool.clone(), supervised: true,
        job_id: required(args, "job_id")?, job_record: required(args, "job_record")?,
    }, brief))
}

#[derive(Debug, Clone)]
pub struct GateClient {
    /// Operator-controlled absolute native paths; never accepted from a tool call.
    pub python: PathBuf,
    pub script: PathBuf,
    pub home: PathBuf,
}

impl GateClient {
    pub fn from_env() -> Self {
        let home = std::env::var_os("HOME").map(PathBuf::from).unwrap_or_default();
        Self {
            python: std::env::var_os("AGENT_GATE_PYTHON").map(PathBuf::from).unwrap_or_else(|| PathBuf::from("/usr/bin/python3")),
            script: std::env::var_os("AGENT_SESSION_GATE").map(PathBuf::from)
                .unwrap_or_else(|| home.join("projects/fleet-ops/fleet-harness/tools/session_gate.py")),
            home,
        }
    }

    fn call(&self, action: &str, request_path: &Path) -> Result<Value, String> {
        if !self.home.is_absolute() || !self.home.is_dir()
            || !self.python.is_absolute() || !self.python.is_file()
            || !self.script.is_absolute() || !self.script.is_file() {
            return Err("canonical session gate/native Python is unavailable; no direct launch fallback".into());
        }
        let args = vec![self.script.to_string_lossy().into_owned(), "--home".into(),
            self.home.to_string_lossy().into_owned(), action.into(), "--request".into(),
            request_path.to_string_lossy().into_owned()];
        let stdout = run_engine_cli(&self.python.to_string_lossy(), &args, &self.home, Duration::from_secs(30))
            .map_err(|error| format!("canonical session gate {action} failed: {error}; no direct launch fallback"))?;
        serde_json::from_str(&stdout).map_err(|_| "canonical session gate returned invalid JSON".into())
    }

    pub fn launch(&self, config: &Config, request: &LaunchRequest, brief: &str) -> Result<(PathBuf, GateBinding), String> {
        let sequence = REQUEST_SEQUENCE.fetch_add(1, Ordering::Relaxed);
        let id = format!("{}-{}-{}-{}", request.session, now_ms(), std::process::id(), sequence);
        let request_path = config.state_dir().join("launch-requests").join(format!("{id}.json"));
        write_json_atomic(&request_path, request).map_err(|e| format!("persist launch request: {e}"))?;
        let validation = self.call("validate", &request_path)?;
        if validation.get("valid") != Some(&Value::Bool(true)) {
            return Err(format!("canonical gate rejected launch metadata: {validation}"));
        }
        // The gate has now validated the project, cwd, ticket, real job/role,
        // artifacts and configured lane. Preserve any existing TASK.md.
        let brief_dir = Path::new(&request.cwd).join(".agent-briefs");
        if fs::symlink_metadata(&brief_dir).is_ok_and(|m| m.file_type().is_symlink()) {
            return Err("task brief directory must not be a symlink".into());
        }
        fs::DirBuilder::new().recursive(true).mode(0o700).create(&brief_dir)
            .map_err(|e| format!("create task brief directory: {e}"))?;
        fs::set_permissions(&brief_dir, fs::Permissions::from_mode(0o700))
            .map_err(|e| format!("protect task brief directory: {e}"))?;
        let brief_path = brief_dir.join(format!("{id}.md"));
        let mut file = fs::OpenOptions::new().write(true).create_new(true).mode(0o600).open(&brief_path)
            .map_err(|e| format!("create task brief: {e}"))?;
        writeln!(file, "{brief}").and_then(|_| file.sync_all()).map_err(|e| format!("write task brief: {e}"))?;
        let released = self.call("launch", &request_path)?;
        if released.get("status").and_then(Value::as_str) != Some("registered-and-released")
            || !released.get("identity").is_some_and(Value::is_object)
            || !released.get("registration").and_then(Value::as_str).is_some_and(|p| Path::new(p).is_absolute() && Path::new(p).is_file()) {
            return Err("gate did not confirm incarnation registration/release; task was not sent".into());
        }
        let binding = GateBinding { request: request.clone(), release: released };
        self.validate_registration(&binding)?;
        Ok((brief_path, binding))
    }

    fn validate_registration(&self, binding: &GateBinding) -> Result<(), String> {
        let released = &binding.release;
        let request = &binding.request;
        let registration = Path::new(released["registration"].as_str().ok_or("missing registration")?);
        let metadata = fs::symlink_metadata(registration).map_err(|e| e.to_string())?;
        if !metadata.file_type().is_file() || metadata.permissions().mode() & 0o777 != 0o600
            || metadata.uid() != fs::metadata(&self.home).map_err(|e| e.to_string())?.uid() {
            return Err("gate registration is not an owner-only regular file".into());
        }
        let record: Value = serde_json::from_str(&fs::read_to_string(registration).map_err(|e| e.to_string())?)
            .map_err(|_| "gate registration is not valid JSON")?;
        let expected = serde_json::to_value(request).map_err(|e| e.to_string())?;
        let identity_keys = ["machine", "uid", "socket_path", "boot_id", "server_pid", "server_start_ticks", "session_id", "session_created"];
        if record["schema"] != "fleet-session-registration/v2"
            || identity_keys.iter().any(|key| record["identity"].get(*key).is_none_or(Value::is_null))
            || expected.as_object().ok_or("invalid request")?.iter().any(|(key, value)| record.get(key) != Some(value))
            || record.get("identity") != released.get("identity")
            || !released["target"]["pane_id"].as_str().is_some_and(|id| id.starts_with('%') && id.len()>1 && id[1..].bytes().all(|b| b.is_ascii_digit()))
            || !released["target"]["pid"].as_u64().is_some_and(|pid| pid>0)
            || !released["target"]["start_ticks"].as_u64().is_some_and(|ticks| ticks>0)
            || record.get("target") != released.get("target")
            || record["registration"]["mode"] != "launch"
            || !record["registration"]["gate_id"].as_str().is_some_and(|s| !s.is_empty())
            || record["tier"] != "tracked" {
            return Err("gate registration does not match the supervised launch request".into());
        }
        Ok(())
    }

    /// Check the full incarnation again before driving the native TUI. Session
    /// names alone can be reused; a different server/boot/session is not ours.
    fn census(&self, release: &Value) -> Result<Value, String> {
        let socket = release["identity"]["socket_path"].as_str().ok_or("gate identity has no socket")?;
        let args = vec![self.script.to_string_lossy().into_owned(), "--home".into(),
            self.home.to_string_lossy().into_owned(), "--socket".into(), socket.into(), "census".into()];
        let stdout = run_engine_cli(&self.python.to_string_lossy(), &args, &self.home, Duration::from_secs(30))
            .map_err(|e| format!("gate identity census failed: {e}"))?;
        let census: Value = serde_json::from_str(&stdout).map_err(|_| "gate census returned invalid JSON")?;
        if census["complete"] != true { return Err("gate census is incomplete".into()); }
        Ok(census)
    }

    pub fn session_present(&self, binding: &GateBinding) -> Result<bool, String> {
        self.validate_registration(binding)?;
        let census = self.census(&binding.release)?;
        let sessions = census["sessions"].as_array().ok_or("gate census has no session list")?;
        Ok(sessions.iter().any(|session| session.get("identity") == binding.release.get("identity")))
    }

    pub fn confirm_binding(&self, binding: &GateBinding) -> Result<(), String> {
        self.validate_registration(binding)?;
        let release = &binding.release;
        let census = self.census(release)?;
        let expected_cwd = Path::new(&binding.request.cwd).canonicalize().map_err(|_| "registered cwd is unavailable")?;
        let matching = census["sessions"].as_array().map(|sessions| sessions.iter().filter(|session| {
            if session.get("identity") != release.get("identity") || session["details_complete"] != true
                || session["session"] != binding.request.session || session["job"] != binding.request.job_id { return false; }
            let panes = session["panes"].as_array();
            panes.is_some_and(|panes| panes.iter().filter(|pane|
                pane["pane_id"] == release["target"]["pane_id"] && pane["pid"] == release["target"]["pid"]
                && pane["start_ticks"] == release["target"]["start_ticks"]
                && pane["cwd"].as_str().and_then(|cwd| Path::new(cwd).canonicalize().ok()).as_ref() == Some(&expected_cwd)
            ).count() == 1)
        }).count()).unwrap_or(0);
        if census["complete"] != true || matching != 1 {
            return Err("registered session/pane incarnation, job or cwd changed or could not be verified; action blocked".into());
        }
        Ok(())
    }
}
