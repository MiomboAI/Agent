//! Pluggable LLM turn runner: generic command seam plus seven unrestricted CLI presets.
//!
//! Under Option B, the kernel defines zero LLM tools. Each preset launches its CLI
//! with native tool/shell execution enabled and parses its session-resume output.

use crate::error::{Error, Result};
use serde_json::Value;
use std::fmt;
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::str::FromStr;
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

const DEFAULT_TIMEOUT_MS: u64 = 300_000;
const STDOUT_CAP_BYTES: usize = 16 * 1024 * 1024;
const STDERR_CAP_BYTES: usize = 65_536;
const PIPE_FLUSH_GRACE: Duration = Duration::from_millis(500);
const SERVING_MUSE_MODEL: &str = "muse-wonder-full-1.0";

/// Inputs for one synchronous engine turn.
#[derive(Debug)]
pub struct TurnRequest<'a> {
    /// Complete prompt text for this turn.
    pub prompt: &'a str,
    /// Existing engine session/conversation ID to resume, if any.
    pub session_id: Option<&'a str>,
    /// Working directory for the turn process.
    pub workdir: &'a Path,
    /// Extra environment variables injected into the turn process (`AGENT_ROOT`, `AGENT_SOCK`, etc.).
    pub env: &'a [(String, String)],
}

/// Result of one engine turn.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TurnResult {
    /// Assistant reply text.
    pub response: String,
    /// Updated or preserved session/conversation ID for resuming future turns.
    pub session_id: Option<String>,
    /// Model name reported by the engine, when available.
    pub served_model: Option<String>,
}

/// Uniform interface for any backend that turns `(session_id, prompt)` into `(session_id, reply)`.
pub trait Engine: Send + Sync {
    /// Execute one inference turn.
    ///
    /// # Errors
    ///
    /// Returns an error if the process fails, times out, or produces unparseable output.
    fn run_turn(&self, req: &TurnRequest<'_>) -> Result<TurnResult>;
}

/// Model, effort, and optional service-tier settings for a CLI preset.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Slot {
    /// Model identifier passed to the CLI.
    pub model: String,
    /// Optional reasoning effort tier.
    pub effort: String,
    /// Optional provider service tier (e.g. Codex `fast`).
    pub service_tier: String,
}

/// Built-in unrestricted CLI presets.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CliKind {
    /// Google Antigravity CLI (`agy`).
    Agy,
    /// Anthropic Claude Code CLI (`claude`).
    Claude,
    /// OpenAI Codex CLI (`codex`).
    Codex,
    /// Pi coding agent CLI (`pi`).
    Pi,
    /// Kimi Code CLI (`kimi`).
    Kimi,
    /// Grok CLI (`grok`).
    Grok,
    /// Muse CLI (`muse`).
    Muse,
}

impl CliKind {
    /// All supported CLI preset names in catalog order.
    pub const ALL: [CliKind; 7] = [
        Self::Agy,
        Self::Claude,
        Self::Codex,
        Self::Pi,
        Self::Kimi,
        Self::Grok,
        Self::Muse,
    ];

    /// Canonical lowercase preset name.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Agy => "agy",
            Self::Claude => "claude",
            Self::Codex => "codex",
            Self::Pi => "pi",
            Self::Kimi => "kimi",
            Self::Grok => "grok",
            Self::Muse => "muse",
        }
    }

    /// Default model identifier when `AGENT_MODEL` is unset.
    #[must_use]
    pub const fn default_model(self) -> &'static str {
        match self {
            Self::Agy => "Gemini 4 Carbon (High)",
            Self::Claude => "claude-sonnet-5-5",
            Self::Codex => "gpt-6.1-sol",
            Self::Pi => "zai/glm-5.3-flash",
            Self::Kimi => "kimi-code/k3",
            Self::Grok => "grok-4.7",
            Self::Muse => SERVING_MUSE_MODEL,
        }
    }

    /// Default reasoning effort when `AGENT_EFFORT` is unset.
    #[must_use]
    pub const fn default_effort(self) -> &'static str {
        match self {
            Self::Claude | Self::Muse => "low",
            _ => "",
        }
    }

    /// Default service tier when `AGENT_SERVICE_TIER` is unset.
    #[must_use]
    pub const fn default_service_tier(self) -> &'static str {
        match self {
            Self::Codex => "fast",
            _ => "",
        }
    }

    /// Resolve executable path from `<KIND>_BIN`, falling back to the preset name on `PATH`.
    #[must_use]
    pub fn resolve_bin(self) -> String {
        let key = format!("{}_BIN", self.as_str().to_uppercase());
        std::env::var(key)
            .ok()
            .filter(|v| !v.trim().is_empty())
            .unwrap_or_else(|| self.as_str().to_string())
    }

    /// Build unrestricted non-interactive CLI arguments for one turn.
    #[must_use]
    pub fn build_args(
        self,
        slot: &Slot,
        prompt: &str,
        session_id: Option<&str>,
        claude_permission_mode: Option<&str>,
    ) -> Vec<String> {
        match self {
            Self::Agy => agy_args(slot, prompt, session_id),
            Self::Claude => claude_args(slot, prompt, session_id, claude_permission_mode),
            Self::Codex => codex_args(slot, prompt, session_id),
            Self::Pi => pi_args(slot, prompt, session_id),
            Self::Kimi => kimi_args(slot, prompt, session_id),
            Self::Grok => grok_args(slot, prompt, session_id),
            Self::Muse => muse_args(slot, prompt, session_id),
        }
    }

    /// Parse stdout from one turn into a [`TurnResult`].
    ///
    /// # Errors
    ///
    /// Returns an error if the CLI output lacks a completed assistant response.
    pub fn parse_output(
        self,
        stdout: &str,
        fallback_session_id: Option<&str>,
    ) -> Result<TurnResult> {
        match self {
            Self::Agy => parse_agy_output(stdout, fallback_session_id),
            Self::Claude => parse_claude_output(stdout, fallback_session_id),
            Self::Codex => parse_codex_output(stdout, fallback_session_id),
            Self::Pi => parse_pi_output(stdout, fallback_session_id),
            Self::Kimi => parse_kimi_output(stdout, fallback_session_id),
            Self::Grok => parse_grok_output(stdout, fallback_session_id),
            Self::Muse => parse_muse_output(stdout, fallback_session_id),
        }
    }
}

impl fmt::Display for CliKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for CliKind {
    type Err = Error;

    fn from_str(s: &str) -> Result<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "agy" => Ok(Self::Agy),
            "claude" => Ok(Self::Claude),
            "codex" => Ok(Self::Codex),
            "pi" => Ok(Self::Pi),
            "kimi" => Ok(Self::Kimi),
            "grok" => Ok(Self::Grok),
            "muse" => Ok(Self::Muse),
            other => Err(Error::invalid_input(format!(
                "unknown cli engine {other:?} (supported: agy, claude, codex, pi, kimi, grok, muse, command)"
            ))),
        }
    }
}

/// Runs one of the seven built-in CLI presets in unrestricted mode.
#[derive(Debug, Clone)]
pub struct CliEngine {
    kind: CliKind,
    bin: String,
    slot: Slot,
    timeout: Duration,
    claude_permission_mode: Option<String>,
}

impl CliEngine {
    /// Construct a CLI engine with explicit binary, model slot, and timeout.
    #[must_use]
    pub fn new(kind: CliKind, bin: String, slot: Slot, timeout: Duration) -> Self {
        Self {
            kind,
            bin,
            slot,
            timeout,
            claude_permission_mode: None,
        }
    }

    /// Override Claude's `--permission-mode` (useful if `--dangerously-skip-permissions`
    /// is restricted under `root`).
    #[must_use]
    pub fn with_claude_permission_mode(mut self, mode: Option<String>) -> Self {
        self.claude_permission_mode = mode;
        self
    }

    /// Construct a [`CliEngine`] from environment variables for `kind`.
    #[must_use]
    pub fn from_env(kind: CliKind) -> Self {
        let env = |k: &str| std::env::var(k).ok().filter(|v| !v.trim().is_empty());
        let model = env("AGENT_MODEL")
            .or_else(|| env("AGY_MODEL"))
            .unwrap_or_else(|| kind.default_model().to_string());
        let effort = env("AGENT_EFFORT").unwrap_or_else(|| kind.default_effort().to_string());
        let service_tier =
            env("AGENT_SERVICE_TIER").unwrap_or_else(|| kind.default_service_tier().to_string());
        let timeout_ms = env("AGENT_TIMEOUT_MS")
            .and_then(|v| v.parse::<u64>().ok())
            .unwrap_or(DEFAULT_TIMEOUT_MS);
        let claude_permission_mode = env("AGENT_CLAUDE_PERMISSION_MODE");

        Self {
            kind,
            bin: kind.resolve_bin(),
            slot: Slot {
                model,
                effort,
                service_tier,
            },
            timeout: Duration::from_millis(timeout_ms),
            claude_permission_mode,
        }
    }
}

impl Engine for CliEngine {
    fn run_turn(&self, req: &TurnRequest<'_>) -> Result<TurnResult> {
        let args = self.kind.build_args(
            &self.slot,
            req.prompt,
            req.session_id,
            self.claude_permission_mode.as_deref(),
        );
        // Closed stdin prevents headless CLIs (notably Pi) from blocking on piped stdin.
        let stdout = run_subprocess(&self.bin, &args, req.workdir, req.env, None, self.timeout)?;
        self.kind.parse_output(&stdout, req.session_id)
    }
}

/// Pluggable external runner: feeds the prompt on stdin and parses either plain text
/// or JSON `{"response": "...", "session_id": "..."}` from stdout.
#[derive(Debug, Clone)]
pub struct CommandEngine {
    program: String,
    args: Vec<String>,
    timeout: Duration,
}

impl CommandEngine {
    /// Construct a command engine invoking `program` with `args`.
    #[must_use]
    pub fn new(program: impl Into<String>, args: Vec<String>, timeout: Duration) -> Self {
        Self {
            program: program.into(),
            args,
            timeout,
        }
    }

    /// Construct from `AGENT_COMMAND` (executed via `sh -c` so arguments/pipes work naturally).
    ///
    /// # Errors
    ///
    /// Returns an error if `AGENT_COMMAND` is missing or blank.
    pub fn from_env() -> Result<Self> {
        let cmd = std::env::var("AGENT_COMMAND")
            .ok()
            .filter(|v| !v.trim().is_empty())
            .ok_or_else(|| {
                Error::invalid_input("AGENT_ENGINE=command requires non-empty AGENT_COMMAND")
            })?;
        let timeout_ms = std::env::var("AGENT_TIMEOUT_MS")
            .ok()
            .and_then(|v| v.parse::<u64>().ok())
            .unwrap_or(DEFAULT_TIMEOUT_MS);
        Ok(Self::new(
            "sh",
            vec!["-c".into(), cmd],
            Duration::from_millis(timeout_ms),
        ))
    }
}

impl Engine for CommandEngine {
    fn run_turn(&self, req: &TurnRequest<'_>) -> Result<TurnResult> {
        let mut env = req.env.to_vec();
        env.push(("AGENT_WORKDIR".into(), req.workdir.display().to_string()));
        if let Some(sid) = req.session_id {
            env.push(("AGENT_SESSION_ID".into(), sid.to_string()));
        }
        let stdout = run_subprocess(
            &self.program,
            &self.args,
            req.workdir,
            &env,
            Some(req.prompt.as_bytes()),
            self.timeout,
        )?;
        Ok(parse_command_output(&stdout, req.session_id))
    }
}

type MockHandler = Box<dyn Fn(&TurnRequest<'_>) -> Result<TurnResult> + Send + Sync>;

/// Deterministic mock engine for selftests and integration suites.
pub struct MockEngine {
    handler: MockHandler,
}

impl fmt::Debug for MockEngine {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MockEngine").finish_non_exhaustive()
    }
}

impl MockEngine {
    /// Construct a mock engine that always returns `reply`.
    #[must_use]
    pub fn fixed(reply: impl Into<String>) -> Self {
        let reply = reply.into();
        Self::from_fn(move |req| {
            Ok(TurnResult {
                response: reply.clone(),
                session_id: req
                    .session_id
                    .map(str::to_string)
                    .or_else(|| Some("mock-session-1".into())),
                served_model: Some("mock".into()),
            })
        })
    }

    /// Construct a mock engine backed by a custom callback.
    #[must_use]
    pub fn from_fn<F>(handler: F) -> Self
    where
        F: Fn(&TurnRequest<'_>) -> Result<TurnResult> + Send + Sync + 'static,
    {
        Self {
            handler: Box::new(handler),
        }
    }
}

impl Engine for MockEngine {
    fn run_turn(&self, req: &TurnRequest<'_>) -> Result<TurnResult> {
        (self.handler)(req)
    }
}

/// Engine selection mode used by [`engine_from_env`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EngineMode {
    /// Production mode: refuses implicit/unconfigured mock fallback.
    Production,
    /// Offline smoke mode: uses a deterministic [`MockEngine`].
    Mock,
}

/// Build the configured [`Engine`] from the process environment.
///
/// # Errors
///
/// Returns an error if `AGENT_ENGINE` is missing or unknown in [`EngineMode::Production`].
pub fn engine_from_env(mode: EngineMode) -> Result<Arc<dyn Engine>> {
    if mode == EngineMode::Mock {
        return Ok(Arc::new(MockEngine::from_fn(|req| {
            let preview: String = req
                .prompt
                .lines()
                .rev()
                .find(|l| !l.trim().is_empty())
                .unwrap_or("")
                .chars()
                .take(500)
                .collect();
            Ok(TurnResult {
                response: format!("mock ack: {preview}"),
                session_id: req
                    .session_id
                    .map(str::to_string)
                    .or_else(|| Some("mock-session-1".into())),
                served_model: Some("mock".into()),
            })
        })));
    }
    let raw = std::env::var("AGENT_ENGINE")
        .ok()
        .filter(|v| !v.trim().is_empty())
        .ok_or_else(|| {
            Error::invalid_input(
                "AGENT_ENGINE must be set (agy, claude, codex, pi, kimi, grok, muse, or command)",
            )
        })?;
    let name = raw.trim().to_ascii_lowercase();
    if name == "command" {
        return Ok(Arc::new(CommandEngine::from_env()?));
    }
    let kind = CliKind::from_str(&name)?;
    Ok(Arc::new(CliEngine::from_env(kind)))
}

// ---------------------------------------------------------------------------
// Subprocess execution with bounded pipes and timeout
// ---------------------------------------------------------------------------

fn run_subprocess(
    bin: &str,
    args: &[String],
    workdir: &Path,
    env: &[(String, String)],
    stdin_bytes: Option<&[u8]>,
    timeout: Duration,
) -> Result<String> {
    std::fs::create_dir_all(workdir)
        .map_err(|err| Error::io(format!("creating workdir {}", workdir.display()), err))?;

    let mut cmd = Command::new(bin);
    cmd.args(args)
        .current_dir(workdir)
        .envs(env.iter().map(|(k, v)| (k.as_str(), v.as_str())))
        .stdin(if stdin_bytes.is_some() {
            Stdio::piped()
        } else {
            Stdio::null()
        })
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());

    let mut child = cmd
        .spawn()
        .map_err(|err| Error::engine(format!("spawning {bin}: {err}")))?;

    if let Some(bytes) = stdin_bytes {
        if let Some(mut stdin) = child.stdin.take() {
            let owned = bytes.to_vec();
            thread::spawn(move || {
                let _ = stdin.write_all(&owned);
            });
        }
    }

    let out_buf = Arc::new(Mutex::new(Vec::new()));
    let err_buf = Arc::new(Mutex::new(Vec::new()));
    let out_handle = spawn_capped_drain(
        child.stdout.take().expect("stdout was piped"),
        STDOUT_CAP_BYTES,
        Arc::clone(&out_buf),
    );
    let err_handle = spawn_capped_drain(
        child.stderr.take().expect("stderr was piped"),
        STDERR_CAP_BYTES,
        Arc::clone(&err_buf),
    );

    let deadline = Instant::now() + timeout;
    let status = loop {
        match child
            .try_wait()
            .map_err(|err| Error::engine(format!("waiting on {bin}: {err}")))?
        {
            Some(status) => break status,
            None => {
                if Instant::now() >= deadline {
                    let _ = child.kill();
                    let _ = child.wait();
                    let stderr = read_buf(&err_buf);
                    let tail = char_tail(stderr.trim(), 500);
                    return Err(Error::engine(if tail.is_empty() {
                        format!("engine timed out: {bin}")
                    } else {
                        format!("engine timed out: {bin}: {tail}")
                    }));
                }
                thread::sleep(Duration::from_millis(50));
            }
        }
    };

    // Bounded pipe flush so detached grandchildren holding inherited fds cannot stall a turn.
    let flush_deadline = Instant::now() + PIPE_FLUSH_GRACE;
    while !(out_handle.is_finished() && err_handle.is_finished()) && Instant::now() < flush_deadline
    {
        thread::sleep(Duration::from_millis(5));
    }

    let stdout = read_buf(&out_buf);
    let stderr = read_buf(&err_buf);
    if status.success() {
        return Ok(stdout);
    }
    let tail = char_tail(stderr.trim(), 500);
    let prefix = match status.code() {
        Some(code) => format!("engine exited with code {code}: {bin}"),
        None => format!("engine exited on signal: {bin}"),
    };
    Err(Error::engine(if tail.is_empty() {
        prefix
    } else {
        format!("{prefix}: {tail}")
    }))
}

fn spawn_capped_drain<R: Read + Send + 'static>(
    mut reader: R,
    cap: usize,
    sink: Arc<Mutex<Vec<u8>>>,
) -> thread::JoinHandle<()> {
    thread::spawn(move || {
        let mut chunk = [0u8; 8192];
        loop {
            match reader.read(&mut chunk) {
                Ok(0) | Err(_) => break,
                Ok(n) => {
                    let mut buf = sink.lock().expect("pipe buffer lock poisoned");
                    buf.extend_from_slice(&chunk[..n]);
                    if buf.len() > cap {
                        let excess = buf.len() - cap;
                        buf.drain(..excess);
                    }
                }
            }
        }
    })
}

fn read_buf(buf: &Arc<Mutex<Vec<u8>>>) -> String {
    String::from_utf8_lossy(&buf.lock().expect("pipe buffer lock poisoned")).into_owned()
}

fn char_tail(text: &str, max_chars: usize) -> String {
    let count = text.chars().count();
    if count <= max_chars {
        text.to_string()
    } else {
        text.chars().skip(count - max_chars).collect()
    }
}

// ---------------------------------------------------------------------------
// Unrestricted CLI argv builders & output parsers
// ---------------------------------------------------------------------------

fn push_opt(args: &mut Vec<String>, flag: &str, value: Option<&str>) {
    if let Some(val) = value.filter(|v| !v.is_empty()) {
        args.push(flag.to_string());
        args.push(val.to_string());
    }
}

fn agy_args(slot: &Slot, prompt: &str, session_id: Option<&str>) -> Vec<String> {
    let mut args = vec![
        "--model".into(),
        slot.model.clone(),
        "--dangerously-skip-permissions".into(),
        "--disable-slash-commands".into(),
        "--output-format".into(),
        "json".into(),
    ];
    push_opt(&mut args, "--conversation", session_id);
    args.push(format!("--print={prompt}"));
    args
}

const CLAUDE_ROOT_ALLOWED_TOOLS: &str =
    "Bash,Read,Edit,Write,Glob,Grep,WebFetch,WebSearch,NotebookEdit,Skill,Agent";

fn running_as_root() -> bool {
    std::fs::read_to_string("/proc/self/status")
        .ok()
        .and_then(|status| {
            status
                .lines()
                .find(|line| line.starts_with("Uid:"))
                .and_then(|line| line.split_whitespace().nth(2))
                .map(|euid| euid == "0")
        })
        .unwrap_or(false)
}

fn claude_args(
    slot: &Slot,
    prompt: &str,
    session_id: Option<&str>,
    permission_mode: Option<&str>,
) -> Vec<String> {
    let mut args = vec![
        "-p".into(),
        prompt.into(),
        "--model".into(),
        slot.model.clone(),
        "--output-format".into(),
        "json".into(),
    ];
    match permission_mode.filter(|m| !m.trim().is_empty()) {
        Some(mode) => {
            args.push("--permission-mode".into());
            args.push(mode.trim().to_string());
        }
        None if running_as_root() => {
            // Claude Code refuses --dangerously-skip-permissions under root; pre-allow tools explicitly.
            args.push("--allowedTools".into());
            args.push(CLAUDE_ROOT_ALLOWED_TOOLS.into());
        }
        None => args.push("--dangerously-skip-permissions".into()),
    }
    push_opt(&mut args, "--effort", Some(slot.effort.as_str()));
    push_opt(&mut args, "--resume", session_id);
    args
}

fn codex_args(slot: &Slot, prompt: &str, session_id: Option<&str>) -> Vec<String> {
    let mut args = vec!["exec".into()];
    push_opt(&mut args, "resume", session_id);
    args.extend([
        "--json".into(),
        "--skip-git-repo-check".into(),
        "--dangerously-bypass-approvals-and-sandbox".into(),
        "-m".into(),
        slot.model.clone(),
    ]);
    if !slot.effort.is_empty() {
        args.push("-c".into());
        args.push(format!("model_reasoning_effort=\"{}\"", slot.effort));
    }
    if !slot.service_tier.is_empty() {
        args.push("-c".into());
        args.push(format!("service_tier=\"{}\"", slot.service_tier));
    }
    args.push(prompt.into());
    args
}

fn pi_model_spec(slot: &Slot) -> String {
    if slot.effort.is_empty() || slot.model.contains(':') {
        slot.model.clone()
    } else {
        format!("{}:{}", slot.model, slot.effort)
    }
}

fn pi_args(slot: &Slot, prompt: &str, session_id: Option<&str>) -> Vec<String> {
    let mut args = vec![
        "-p".into(),
        "--mode".into(),
        "json".into(),
        "--approve".into(),
        "--model".into(),
        pi_model_spec(slot),
    ];
    push_opt(&mut args, "--session", session_id);
    args.push(prompt.into());
    args
}

fn kimi_args(slot: &Slot, prompt: &str, session_id: Option<&str>) -> Vec<String> {
    // Kimi rejects --auto/--yolo alongside --prompt; headless -p executes tools directly.
    let mut args = vec![
        "-p".into(),
        prompt.into(),
        "-m".into(),
        slot.model.clone(),
        "--output-format".into(),
        "stream-json".into(),
    ];
    push_opt(&mut args, "-S", session_id);
    args
}

fn grok_effort(effort: &str) -> Option<&'static str> {
    match effort.trim() {
        "max" | "xhigh" => Some("xhigh"),
        "high" => Some("high"),
        "medium" => Some("medium"),
        "low" => Some("low"),
        _ => None,
    }
}

fn grok_args(slot: &Slot, prompt: &str, session_id: Option<&str>) -> Vec<String> {
    let mut args = vec!["--always-approve".into()];
    push_opt(&mut args, "--resume", session_id);
    args.extend([
        "-p".into(),
        prompt.into(),
        "-m".into(),
        slot.model.clone(),
        "--output-format".into(),
        "json".into(),
    ]);
    push_opt(&mut args, "--reasoning-effort", grok_effort(&slot.effort));
    args
}

fn normalize_muse_model(model: &str) -> String {
    match model.trim() {
        "" | "mock" | "muse-wonder-full" => SERVING_MUSE_MODEL.to_string(),
        other => other.to_string(),
    }
}

fn muse_effort(effort: &str) -> Option<&str> {
    match effort.trim() {
        e @ ("none" | "minimal" | "low" | "medium" | "high" | "xhigh" | "max" | "ultra") => Some(e),
        _ => None,
    }
}

fn muse_args(slot: &Slot, prompt: &str, session_id: Option<&str>) -> Vec<String> {
    let mut args = vec![
        "exec".into(),
        "--json".into(),
        "--yolo".into(),
        "--model".into(),
        normalize_muse_model(&slot.model),
    ];
    push_opt(&mut args, "--reasoning-effort", muse_effort(&slot.effort));
    push_opt(&mut args, "--session-id", session_id);
    args.push(prompt.into());
    args
}

fn json_lines(stdout: &str) -> impl Iterator<Item = Value> + '_ {
    stdout
        .lines()
        .filter_map(|line| serde_json::from_str(line).ok())
}

fn parse_json_object(stdout: &str, engine: &str) -> Result<Value> {
    let (Some(start), Some(end)) = (stdout.find('{'), stdout.rfind('}')) else {
        return Err(Error::engine(format!("no JSON object in {engine} output")));
    };
    if end <= start {
        return Err(Error::engine(format!("no JSON object in {engine} output")));
    }
    serde_json::from_str(&stdout[start..=end])
        .map_err(|err| Error::engine(format!("invalid JSON from {engine}: {err}")))
}

fn parse_command_output(stdout: &str, fallback_session_id: Option<&str>) -> TurnResult {
    let trimmed = stdout.trim();
    if trimmed.starts_with('{') {
        if let Ok(val) = serde_json::from_str::<Value>(trimmed) {
            if let Some(response) = val.get("response").and_then(Value::as_str) {
                return TurnResult {
                    response: response.to_string(),
                    session_id: val
                        .get("session_id")
                        .and_then(Value::as_str)
                        .or(fallback_session_id)
                        .map(str::to_string),
                    served_model: val
                        .get("served_model")
                        .and_then(Value::as_str)
                        .map(str::to_string),
                };
            }
        }
    }
    TurnResult {
        response: stdout.to_string(),
        session_id: fallback_session_id.map(str::to_string),
        served_model: None,
    }
}

fn parse_agy_output(stdout: &str, fallback: Option<&str>) -> Result<TurnResult> {
    let parsed = parse_json_object(stdout, "agy")?;
    if parsed.get("status").and_then(Value::as_str) != Some("SUCCESS") {
        let status = parsed
            .get("status")
            .and_then(Value::as_str)
            .unwrap_or("unknown");
        let detail = parsed
            .get("error")
            .filter(|e| !e.is_null())
            .map(|e| {
                let s = e.as_str().map_or_else(|| e.to_string(), str::to_string);
                format!(": {}", s.chars().take(220).collect::<String>())
            })
            .unwrap_or_default();
        return Err(Error::engine(format!("agy status {status}{detail}")));
    }
    Ok(TurnResult {
        response: parsed
            .get("response")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string(),
        session_id: parsed
            .get("conversation_id")
            .and_then(Value::as_str)
            .or(fallback)
            .map(str::to_string),
        served_model: None,
    })
}

fn parse_claude_output(stdout: &str, fallback: Option<&str>) -> Result<TurnResult> {
    let parsed = parse_json_object(stdout, "claude")?;
    let Some(result) = parsed
        .get("result")
        .and_then(Value::as_str)
        .filter(|r| !r.is_empty())
    else {
        let subtype = parsed.get("subtype").and_then(Value::as_str);
        return Err(Error::engine(match subtype {
            Some(s) => format!("no result in claude output (subtype {s})"),
            None => "no result in claude output".into(),
        }));
    };
    Ok(TurnResult {
        response: result.to_string(),
        session_id: parsed
            .get("session_id")
            .and_then(Value::as_str)
            .or(fallback)
            .map(str::to_string),
        served_model: parsed
            .get("modelUsage")
            .and_then(Value::as_object)
            .and_then(|m| m.keys().next().cloned()),
    })
}

fn parse_codex_output(stdout: &str, fallback: Option<&str>) -> Result<TurnResult> {
    let mut sid = fallback.map(str::to_string);
    let mut response = String::new();
    for ev in json_lines(stdout) {
        match ev.get("type").and_then(Value::as_str) {
            Some("thread.started") => {
                if let Some(id) = ev.get("thread_id").and_then(Value::as_str) {
                    sid = Some(id.to_string());
                }
            }
            Some("item.completed") => {
                if let Some(item) = ev.get("item") {
                    if item.get("type").and_then(Value::as_str) == Some("agent_message") {
                        if let Some(text) = item.get("text").and_then(Value::as_str) {
                            response = text.to_string();
                        }
                    }
                }
            }
            _ => {}
        }
    }
    if response.is_empty() {
        return Err(Error::engine("no agent_message in codex output"));
    }
    Ok(TurnResult {
        response,
        session_id: sid,
        served_model: None,
    })
}

fn parse_pi_output(stdout: &str, fallback: Option<&str>) -> Result<TurnResult> {
    let mut sid = fallback.map(str::to_string);
    let mut response = String::new();
    let mut served_model = None;
    for ev in json_lines(stdout) {
        match ev.get("type").and_then(Value::as_str) {
            Some("session") => {
                if let Some(id) = ev.get("id").and_then(Value::as_str) {
                    sid = Some(id.to_string());
                }
            }
            Some("message_end") => {
                if let Some(msg) = ev.get("message") {
                    if msg.get("role").and_then(Value::as_str) == Some("assistant") {
                        response = msg
                            .get("content")
                            .and_then(Value::as_array)
                            .map(|blocks| {
                                blocks
                                    .iter()
                                    .filter(|b| {
                                        b.get("type").and_then(Value::as_str) == Some("text")
                                    })
                                    .filter_map(|b| b.get("text").and_then(Value::as_str))
                                    .collect::<String>()
                            })
                            .unwrap_or_default();
                        served_model = msg.get("model").and_then(Value::as_str).map(str::to_string);
                    }
                }
            }
            _ => {}
        }
    }
    if response.is_empty() {
        return Err(Error::engine("no assistant reply in pi output"));
    }
    Ok(TurnResult {
        response,
        session_id: sid,
        served_model,
    })
}

fn parse_kimi_output(stdout: &str, fallback: Option<&str>) -> Result<TurnResult> {
    let mut sid = fallback.map(str::to_string);
    let mut response = String::new();
    for ev in json_lines(stdout) {
        if ev.get("role").and_then(Value::as_str) == Some("assistant") {
            if let Some(content) = ev.get("content").and_then(Value::as_str) {
                response.push_str(content);
            }
        }
        if ev.get("type").and_then(Value::as_str) == Some("session.resume_hint") {
            if let Some(id) = ev.get("session_id").and_then(Value::as_str) {
                sid = Some(id.to_string());
            }
        }
    }
    if response.is_empty() {
        return Err(Error::engine("no assistant content in kimi output"));
    }
    Ok(TurnResult {
        response,
        session_id: sid,
        served_model: None,
    })
}

fn parse_grok_output(stdout: &str, fallback: Option<&str>) -> Result<TurnResult> {
    let parsed = parse_json_object(stdout, "grok")?;
    let Some(text) = parsed
        .get("text")
        .and_then(Value::as_str)
        .filter(|t| !t.is_empty())
    else {
        return Err(Error::engine("no text in grok output"));
    };
    Ok(TurnResult {
        response: text.to_string(),
        session_id: parsed
            .get("sessionId")
            .and_then(Value::as_str)
            .or(fallback)
            .map(str::to_string),
        served_model: parsed
            .get("modelUsage")
            .and_then(Value::as_object)
            .and_then(|m| m.keys().next().cloned()),
    })
}

fn parse_muse_output(stdout: &str, fallback: Option<&str>) -> Result<TurnResult> {
    let mut sid = fallback.map(str::to_string);
    let mut served_model = None;
    let mut response = String::new();
    let mut completed = false;
    for ev in json_lines(stdout) {
        if let Some(stream) = ev.get("stream") {
            if stream.get("kind").and_then(Value::as_str) == Some("session") {
                if let Some(id) = stream.get("id").and_then(Value::as_str) {
                    sid = Some(id.to_string());
                }
            }
        }
        let payload = ev.get("payload");
        match ev.get("payload_type").and_then(Value::as_str) {
            Some("run.model.configured") => {
                served_model = payload
                    .and_then(|p| p.get("model_id"))
                    .and_then(Value::as_str)
                    .map(str::to_string);
            }
            Some("run.terminal.completed") => {
                if let Some(p) = payload {
                    completed = p.get("terminal").and_then(Value::as_str) == Some("completed");
                    if let Some(text) = p.get("text").and_then(Value::as_str) {
                        response = text.to_string();
                    }
                }
            }
            _ => {}
        }
    }
    if !completed || response.is_empty() {
        return Err(Error::engine("no completed terminal text in muse output"));
    }
    Ok(TurnResult {
        response,
        session_id: sid,
        served_model,
    })
}

/// Detect which built-in CLI binaries are currently present on `PATH` (or `<KIND>_BIN`).
#[must_use]
pub fn detect_installed_clis() -> Vec<(CliKind, PathBuf)> {
    let path_var = std::env::var_os("PATH").unwrap_or_default();
    let dirs: Vec<PathBuf> = std::env::split_paths(&path_var).collect();
    let mut found = Vec::new();
    for kind in CliKind::ALL {
        let bin = kind.resolve_bin();
        let candidate = PathBuf::from(&bin);
        if candidate.is_absolute() {
            if candidate.is_file() {
                found.push((kind, candidate));
            }
            continue;
        }
        if let Some(resolved) = dirs.iter().map(|d| d.join(&bin)).find(|p| p.is_file()) {
            found.push((kind, resolved));
        }
    }
    found
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn all_seven_presets_emit_unrestricted_flags() {
        let slot = Slot {
            model: "m1".into(),
            effort: "high".into(),
            service_tier: "fast".into(),
        };

        let agy = CliKind::Agy.build_args(&slot, "hi", Some("c1"), None);
        assert!(agy.contains(&"--dangerously-skip-permissions".to_string()));
        assert!(!agy.contains(&"--sandbox".to_string()));
        assert!(agy.contains(&"--conversation".to_string()));

        let codex = CliKind::Codex.build_args(&slot, "hi", Some("t1"), None);
        assert!(codex.contains(&"--dangerously-bypass-approvals-and-sandbox".to_string()));
        assert!(!codex.contains(&"read-only".to_string()));

        let claude = CliKind::Claude.build_args(&slot, "hi", Some("s1"), None);
        assert!(
            claude.contains(&"--dangerously-skip-permissions".to_string())
                || claude.contains(&"--allowedTools".to_string()),
            "claude preset must pre-approve tools"
        );
        let claude_custom =
            CliKind::Claude.build_args(&slot, "hi", None, Some("bypassPermissions"));
        assert!(claude_custom.contains(&"--permission-mode".to_string()));

        let pi = CliKind::Pi.build_args(&slot, "hi", Some("p1"), None);
        assert!(pi.contains(&"--approve".to_string()));
        assert!(!pi.contains(&"--no-tools".to_string()));

        let kimi = CliKind::Kimi.build_args(&slot, "hi", Some("k1"), None);
        assert!(!kimi.contains(&"--auto".to_string()));
        assert!(!kimi.contains(&"--yolo".to_string()));
        assert!(kimi.contains(&"-p".to_string()));

        let grok = CliKind::Grok.build_args(&slot, "hi", Some("g1"), None);
        assert!(grok.contains(&"--always-approve".to_string()));

        let muse = CliKind::Muse.build_args(&slot, "hi", Some("u1"), None);
        assert!(muse.contains(&"--yolo".to_string()));
        assert!(!muse.contains(&"--disable-shell".to_string()));
        assert!(!muse.contains(&"--disable-write".to_string()));
    }

    #[test]
    fn command_output_supports_both_json_and_plain_text() {
        let json_res = parse_command_output(
            r#"{"response":"hello","session_id":"s-42","served_model":"custom-1"}"#,
            Some("old"),
        );
        assert_eq!(json_res.response, "hello");
        assert_eq!(json_res.session_id.as_deref(), Some("s-42"));
        assert_eq!(json_res.served_model.as_deref(), Some("custom-1"));

        let plain_res = parse_command_output("plain reply\n", Some("keep-me"));
        assert_eq!(plain_res.response, "plain reply\n");
        assert_eq!(plain_res.session_id.as_deref(), Some("keep-me"));
    }

    #[test]
    fn cli_output_parsers_extract_response_and_session() {
        let agy = CliKind::Agy
            .parse_output(
                r#"{"status":"SUCCESS","response":"ok","conversation_id":"c9"}"#,
                None,
            )
            .expect("agy");
        assert_eq!(agy.response, "ok");
        assert_eq!(agy.session_id.as_deref(), Some("c9"));

        let codex = CliKind::Codex
            .parse_output(
                "{\"type\":\"thread.started\",\"thread_id\":\"th1\"}\n{\"type\":\"item.completed\",\"item\":{\"type\":\"agent_message\",\"text\":\"done\"}}\n",
                None,
            )
            .expect("codex");
        assert_eq!(codex.response, "done");
        assert_eq!(codex.session_id.as_deref(), Some("th1"));

        let claude = CliKind::Claude
            .parse_output(
                r#"{"result":"hi","session_id":"cl1","modelUsage":{"claude-sonnet":{}}}"#,
                None,
            )
            .expect("claude");
        assert_eq!(claude.response, "hi");
        assert_eq!(claude.session_id.as_deref(), Some("cl1"));
        assert_eq!(claude.served_model.as_deref(), Some("claude-sonnet"));

        let pi = CliKind::Pi
            .parse_output(
                "{\"type\":\"session\",\"id\":\"pi1\"}\n{\"type\":\"message_end\",\"message\":{\"role\":\"assistant\",\"model\":\"glm\",\"content\":[{\"type\":\"text\",\"text\":\"yo\"}]}}\n",
                None,
            )
            .expect("pi");
        assert_eq!(pi.response, "yo");
        assert_eq!(pi.session_id.as_deref(), Some("pi1"));

        let kimi = CliKind::Kimi
            .parse_output(
                "{\"role\":\"assistant\",\"content\":\"he\"}\n{\"role\":\"assistant\",\"content\":\"llo\"}\n{\"type\":\"session.resume_hint\",\"session_id\":\"k1\"}\n",
                None,
            )
            .expect("kimi");
        assert_eq!(kimi.response, "hello");
        assert_eq!(kimi.session_id.as_deref(), Some("k1"));

        let grok = CliKind::Grok
            .parse_output(
                r#"{"text":"hi","sessionId":"g1","modelUsage":{"grok-4.7":{}}}"#,
                None,
            )
            .expect("grok");
        assert_eq!(grok.response, "hi");
        assert_eq!(grok.session_id.as_deref(), Some("g1"));

        let muse = CliKind::Muse
            .parse_output(
                "{\"stream\":{\"kind\":\"session\",\"id\":\"m1\"}}\n{\"payload_type\":\"run.model.configured\",\"payload\":{\"model_id\":\"muse-wonder-full-1.0\"}}\n{\"payload_type\":\"run.terminal.completed\",\"payload\":{\"terminal\":\"completed\",\"text\":\"ready\"}}\n",
                None,
            )
            .expect("muse");
        assert_eq!(muse.response, "ready");
        assert_eq!(muse.session_id.as_deref(), Some("m1"));
    }
}
