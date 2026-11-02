//! Engine detection, ported from the JavaScript supervisor's
//! engine-detection section: which of the supported agent CLIs are
//! installed on this machine, and (heuristically) which look signed
//! in. Detection never guesses a model the machine cannot run: the
//! setup picker and `config_get` offer only what is here.
//!
//! Port note: this build's native front engine is `muse`, appended
//! after the JavaScript catalog (agy, kimi, pi, claude, codex, grok).
//! Every catalog engine has a front-turn adapter in `engine.rs`
//! (the JS `ENGINES` table), so `config_get`, `config_set`
//! validation, and the setup conversation agree with the JS service
//! about names, labels, and default model pairs — and any of them
//! can actually run the agent.

use serde::Serialize;
use std::io::Read;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

/// Engine names in catalog order (the JS `ENGINES` key order, with
/// this port's native `muse` appended).
pub const ENGINE_NAMES: &[&str] = &["agy", "kimi", "pi", "claude", "codex", "grok", "muse"];

pub fn frontend_model(name: &str) -> Option<&'static str> {
    Some(match name {
        "agy" => "gemini-3.8-flash-high",
        "kimi" => "kimi-code/k3",
        "pi" => "zai/glm-5.3-flash",
        "claude" => "claude-sonnet-5-5",
        "codex" => "gpt-6.1-sol",
        "muse" => "muse-wonder-full-1.0",
        _ => return None,
    })
}

pub fn frontend_effort(name: &str) -> Option<&'static str> {
    match name {
        "claude" | "muse" => Some("low"),
        _ => None,
    }
}

pub fn frontend_tier(name: &str) -> Option<&'static str> {
    match name {
        "codex" => Some("fast"),
        _ => None,
    }
}

pub fn worker_model(name: &str) -> Option<&'static str> {
    Some(match name {
        "agy" => "gemini-4-argon-high",
        "kimi" => "kimi-code/k3.1-pro-highspeed",
        "pi" => "zai/glm-5.3:max",
        "claude" => "claude-opus-5-5",
        "codex" => "gpt-6-astra",
        "muse" => "muse-wonder-full-1.0",
        _ => return None,
    })
}

pub fn worker_effort(name: &str) -> Option<&'static str> {
    match name {
        "claude" => Some("max"),
        "codex" => Some("ultra"),
        "muse" => Some("max"),
        _ => None,
    }
}

pub fn engine_label(name: &str) -> String {
    match name {
        "agy" => "agy (Google Antigravity)".to_string(),
        "kimi" => "Kimi Code".to_string(),
        "pi" => "Pi".to_string(),
        "claude" => "Claude Code".to_string(),
        "codex" => "Codex".to_string(),
        "muse" => "muse (Muse)".to_string(),
        other => other.to_string(),
    }
}

pub fn engine_install_hint(name: &str) -> &'static str {
    match name {
        "agy" => "curl -fsSL https://antigravity.google/cli/install.sh | bash  - then run `agy` once and sign in with a Google account that has a Gemini subscription.",
        "kimi" => "Install the Kimi Code CLI from kimi.com (code plan), then run `kimi` once and sign in.",
        "pi" => "npm install -g @earendil-works/pi-coding-agent  - then run `pi` once and sign in (/login) with a provider such as z.ai (GLM).",
        "claude" => "Install Claude Code from claude.com/product/claude-code, then run `claude` once and sign in with a Claude subscription.",
        "codex" => "npm install -g @openai/codex  - then run `codex` once and sign in with a ChatGPT subscription.",
        "muse" => "Install the muse CLI, then run `muse` once and sign in.",
        _ => "",
    }
}

/// The JS `engineBin`: `<NAME>_BIN` from the environment, else the
/// bare name (resolved via PATH by the spawn).
pub fn engine_bin(name: &str) -> String {
    std::env::var(format!("{}_BIN", name.to_uppercase())).unwrap_or_else(|_| name.to_string())
}

fn file_exists(p: &Path) -> bool {
    p.exists()
}

fn is_executable(p: &Path) -> bool {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::metadata(p)
            .map(|m| m.is_file() && m.permissions().mode() & 0o111 != 0)
            .unwrap_or(false)
    }
    #[cfg(not(unix))]
    {
        p.is_file()
    }
}

fn home_dir() -> PathBuf {
    PathBuf::from(std::env::var("HOME").unwrap_or_else(|_| "/root".to_string()))
}

/// Resolve an engine CLI to a concrete path (JS `resolveEngineBin`):
/// a `<NAME>_BIN` override wins when it exists; otherwise PATH plus
/// the usual per-user bin directories.
pub fn resolve_engine_bin(name: &str) -> Option<PathBuf> {
    if let Ok(over) = std::env::var(format!("{}_BIN", name.to_uppercase())) {
        let p = PathBuf::from(&over);
        return if file_exists(&p) { Some(p) } else { None };
    }
    let home = home_dir();
    let mut dirs: Vec<PathBuf> = std::env::var("PATH")
        .unwrap_or_default()
        .split(':')
        .filter(|d| !d.is_empty())
        .map(PathBuf::from)
        .collect();
    dirs.push(home.join(".local/bin"));
    dirs.push(home.join(".npm-global/bin"));
    dirs.push(PathBuf::from("/usr/local/bin"));
    dirs.push(PathBuf::from("/usr/bin"));
    for d in dirs {
        let f = d.join(name);
        if is_executable(&f) {
            return Some(f);
        }
    }
    None
}

fn likely_signed_in(name: &str) -> bool {
    let home = home_dir();
    match name {
        "agy" => file_exists(&home.join(".gemini/antigravity-cli/antigravity-oauth-token")),
        "kimi" => file_exists(&home.join(".kimi-code/config.toml")),
        "pi" => std::fs::read_to_string(home.join(".pi/agent/auth.json"))
            .ok()
            .and_then(|s| serde_json::from_str::<serde_json::Value>(&s).ok())
            .and_then(|v| v.as_object().map(|o| !o.is_empty()))
            .unwrap_or(false),
        "claude" => {
            file_exists(&home.join(".claude/.credentials.json"))
                || file_exists(&home.join(".claude.json"))
        }
        "codex" => file_exists(&home.join(".codex/auth.json")),
        "muse" => file_exists(&home.join(".config/muse/settings.json")),
        _ => false,
    }
}

/// One detected (or absent) engine, serialized with the JS
/// `detectEngines` field names.
#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct DetectedEngine {
    pub name: String,
    pub label: String,
    pub bin: Option<String>,
    pub installed: bool,
    #[serde(rename = "likelySignedIn")]
    pub likely_signed_in: bool,
    pub version: Option<String>,
    #[serde(rename = "defaultFrontEnd")]
    pub default_front_end: Option<String>,
    #[serde(rename = "defaultBackEnd")]
    pub default_back_end: Option<String>,
    #[serde(rename = "defaultBackEndEffort")]
    pub default_back_end_effort: Option<String>,
}

impl DetectedEngine {
    /// A synthetic catalog entry (installed, with the catalog's
    /// default model pair) — used by tests to make detection
    /// deterministic on any host.
    pub fn synthetic(name: &str, installed: bool) -> Self {
        DetectedEngine {
            name: name.to_string(),
            label: engine_label(name),
            bin: installed.then(|| format!("/fake/bin/{name}")),
            installed,
            likely_signed_in: installed,
            version: installed.then(|| format!("{name} 0.0-test")),
            default_front_end: frontend_model(name).map(str::to_string),
            default_back_end: worker_model(name).map(str::to_string),
            default_back_end_effort: worker_effort(name).map(str::to_string),
        }
    }
}

/// Run `<bin> --version` with an 8s bound and stdin closed (the JS
/// `cliVersion`); first non-empty line, truncated to 60 chars.
fn cli_version(bin: &Path) -> Option<String> {
    let mut child = Command::new(bin)
        .arg("--version")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .ok()?;
    let deadline = Instant::now() + Duration::from_secs(8);
    let status = loop {
        match child.try_wait() {
            Ok(Some(s)) => break s,
            Ok(None) => {
                if Instant::now() >= deadline {
                    let _ = child.kill();
                    let _ = child.wait();
                    return None;
                }
                std::thread::sleep(Duration::from_millis(25));
            }
            Err(_) => return None,
        }
    };
    if !status.success() {
        return None;
    }
    let mut out = String::new();
    child.stdout.take()?.read_to_string(&mut out).ok()?;
    let line = out.lines().map(str::trim).find(|l| !l.is_empty())?;
    Some(line.chars().take(60).collect())
}

/// Detect every catalog engine on this machine (JS `detectEngines`).
/// Mildly expensive (a version probe per installed engine); callers
/// cache briefly, as the JS `config_get` does.
pub fn detect_engines() -> Vec<DetectedEngine> {
    ENGINE_NAMES
        .iter()
        .map(|name| {
            let bin = resolve_engine_bin(name);
            DetectedEngine {
                name: name.to_string(),
                label: engine_label(name),
                version: bin.as_deref().and_then(cli_version),
                likely_signed_in: bin.is_some() && likely_signed_in(name),
                installed: bin.is_some(),
                bin: bin.map(|b| b.to_string_lossy().into_owned()),
                default_front_end: frontend_model(name).map(str::to_string),
                default_back_end: worker_model(name).map(str::to_string),
                default_back_end_effort: worker_effort(name).map(str::to_string),
            }
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn catalog_defaults_match_js() {
        assert_eq!(frontend_model("agy"), Some("gemini-3.8-flash-high"));
        assert_eq!(worker_model("codex"), Some("gpt-6-astra"));
        assert_eq!(worker_effort("claude"), Some("max"));
        assert_eq!(worker_effort("codex"), Some("ultra"));
        assert_eq!(frontend_model("grok"), None, "grok has no JS default pair");
        assert_eq!(engine_label("grok"), "grok", "no ENGINE_INFO entry: bare name");
        assert!(ENGINE_NAMES.contains(&"muse"), "this port's native engine is in the catalog");
    }

    #[test]
    fn synthetic_entries_carry_default_pairs() {
        let d = DetectedEngine::synthetic("muse", true);
        assert!(d.installed);
        assert_eq!(d.default_front_end.as_deref(), Some("muse-wonder-full-1.0"));
        assert_eq!(d.default_back_end_effort.as_deref(), Some("max"));
        let json = serde_json::to_string(&d).expect("serialize");
        assert!(json.contains("\"likelySignedIn\""), "JS field names: {json}");
        assert!(json.contains("\"defaultFrontEnd\""));
    }
}
