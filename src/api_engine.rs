//! Native Rust direct-API engine for OpenAI-compatible and Anthropic-compatible endpoints.
//!
//! Runs in-process inside the persistent `agent kernel` with:
//! - Zero subprocess cold start (no Node/Python startup per turn)
//! - Persistent HTTP/1.1 + TLS keep-alive connection pooling via [`ureq::Agent`]
//! - Minimal 1-tool (`bash`) agentic loop with parallel tool execution via `std::thread::scope`
//! - Native Anthropic prompt caching (`cache_control: ephemeral`) & OpenAI prefix caching
//! - In-memory session cache with atomic `0600` write-through persistence in `state/sessions/`

use crate::engine::{Engine, TurnRequest, TurnResult};
use crate::error::{Error, Result};
use crate::store::{create_private_dirs, next_id, write_json_atomic, write_private_atomic, Layout};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::fmt;
use std::fs;
use std::io::Read;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

const DEFAULT_OPENAI_BASE: &str = "https://api.openai.com/v1";
const DEFAULT_ANTHROPIC_BASE: &str = "https://api.anthropic.com/v1";
const DEFAULT_ANTHROPIC_MODEL: &str = "claude-sonnet-5-5";
const ANTHROPIC_VERSION: &str = "2023-06-01";
const DEFAULT_MAX_TOKENS: u32 = 4096;
const DEFAULT_MAX_TOOL_STEPS: usize = 25;
const DEFAULT_MAX_HISTORY_MSGS: usize = 80;
const DEFAULT_CMD_TIMEOUT_SECS: u64 = 60;
const MAX_CMD_TIMEOUT_SECS: u64 = 300;
const INLINE_OUTPUT_CAP_BYTES: usize = 16 * 1024;
const PIPE_CAPTURE_CAP_BYTES: usize = 512 * 1024;
const DEFAULT_HTTP_TIMEOUT_MS: u64 = 120_000;

/// Supported direct wire protocols.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ApiProtocol {
    /// OpenAI Chat Completions compatible (`/chat/completions` — OpenAI, Z.ai, Cerebras,
    /// Fireworks, DeepSeek, Groq, xAI, Moonshot, OpenRouter, Ollama, vLLM, etc.).
    OpenAi,
    /// Anthropic Messages compatible (`/messages` — Anthropic, Z.ai Anthropic, proxies).
    Anthropic,
}

/// Static configuration for [`ApiEngine`].
#[derive(Clone)]
pub struct ApiConfig {
    /// Wire protocol (`OpenAi` or `Anthropic`).
    pub protocol: ApiProtocol,
    /// Base URL (e.g. `https://api.openai.com/v1`) or full endpoint URL.
    pub base_url: String,
    /// Bearer or `x-api-key` credential (never printed in `Debug` output).
    pub api_key: String,
    /// Model identifier passed verbatim to the provider.
    pub model: String,
    /// Optional reasoning effort (`none`, `low`, `medium`, `high`, etc.).
    pub effort: Option<String>,
    /// Maximum completion tokens per API call.
    pub max_tokens: u32,
    /// Maximum tool-call loop iterations per user turn.
    pub max_tool_steps: usize,
    /// Maximum stored history messages per session before clean trimming.
    pub max_history_msgs: usize,
    /// HTTP request timeout.
    pub http_timeout: Duration,
    /// Directory for persisted session histories (`state/sessions/`).
    pub sessions_dir: PathBuf,
}

impl fmt::Debug for ApiConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ApiConfig")
            .field("protocol", &self.protocol)
            .field("base_url", &self.base_url)
            .field("api_key", &"<redacted>")
            .field("model", &self.model)
            .field("effort", &self.effort)
            .field("max_tokens", &self.max_tokens)
            .field("max_tool_steps", &self.max_tool_steps)
            .field("sessions_dir", &self.sessions_dir)
            .finish()
    }
}

impl ApiConfig {
    /// Load configuration for `protocol` from process environment variables.
    ///
    /// # Errors
    ///
    /// Returns an error if the API key or required model is missing.
    pub fn from_env(layout: &Layout, protocol: ApiProtocol) -> Result<Self> {
        let (base_url, api_key, model) = match protocol {
            ApiProtocol::OpenAi => {
                let base = env_first(&["AGENT_API_URL", "OPENAI_BASE_URL"])
                    .unwrap_or_else(|| DEFAULT_OPENAI_BASE.to_string());
                let key = env_first(&["AGENT_API_KEY", "OPENAI_API_KEY"]).ok_or_else(|| {
                    Error::msg("AGENT_ENGINE=openai requires AGENT_API_KEY or OPENAI_API_KEY")
                })?;
                let model = env_first(&["AGENT_MODEL", "OPENAI_MODEL"]).ok_or_else(|| {
                    Error::msg("AGENT_ENGINE=openai requires AGENT_MODEL or OPENAI_MODEL")
                })?;
                (base, key, model)
            }
            ApiProtocol::Anthropic => {
                let base = env_first(&["AGENT_API_URL", "ANTHROPIC_BASE_URL"])
                    .unwrap_or_else(|| DEFAULT_ANTHROPIC_BASE.to_string());
                let key = env_first(&["AGENT_API_KEY", "ANTHROPIC_API_KEY"]).ok_or_else(|| {
                    Error::msg("AGENT_ENGINE=anthropic requires AGENT_API_KEY or ANTHROPIC_API_KEY")
                })?;
                let model = env_first(&["AGENT_MODEL", "ANTHROPIC_MODEL"])
                    .unwrap_or_else(|| DEFAULT_ANTHROPIC_MODEL.to_string());
                (base, key, model)
            }
        };

        let effort = env_first(&["AGENT_EFFORT", "AGENT_REASONING_EFFORT"]);
        let max_tokens = env_first(&["AGENT_MAX_TOKENS"])
            .and_then(|v| v.parse::<u32>().ok())
            .filter(|&v| v > 0)
            .unwrap_or(DEFAULT_MAX_TOKENS);
        let max_tool_steps = env_first(&["AGENT_MAX_TOOL_STEPS"])
            .and_then(|v| v.parse::<usize>().ok())
            .filter(|&v| v > 0)
            .unwrap_or(DEFAULT_MAX_TOOL_STEPS);
        let max_history_msgs = env_first(&["AGENT_MAX_HISTORY_MSGS"])
            .and_then(|v| v.parse::<usize>().ok())
            .filter(|&v| v >= 4)
            .unwrap_or(DEFAULT_MAX_HISTORY_MSGS);
        let http_timeout_ms = env_first(&["AGENT_HTTP_TIMEOUT_MS", "AGENT_TIMEOUT_MS"])
            .and_then(|v| v.parse::<u64>().ok())
            .filter(|&v| v > 0)
            .unwrap_or(DEFAULT_HTTP_TIMEOUT_MS);

        Ok(Self {
            protocol,
            base_url,
            api_key,
            model,
            effort,
            max_tokens,
            max_tool_steps,
            max_history_msgs,
            http_timeout: Duration::from_millis(http_timeout_ms),
            sessions_dir: layout.sessions_dir(),
        })
    }

    fn endpoint_url(&self) -> String {
        let base = self.base_url.trim_end_matches('/');
        match self.protocol {
            ApiProtocol::OpenAi => {
                if base.ends_with("/chat/completions") {
                    base.to_string()
                } else {
                    format!("{base}/chat/completions")
                }
            }
            ApiProtocol::Anthropic => {
                if base.ends_with("/messages") {
                    base.to_string()
                } else {
                    format!("{base}/messages")
                }
            }
        }
    }
}

/// Persisted conversation state for one session ID (`state/sessions/<id>.json`).
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct StoredSession {
    system: Option<String>,
    messages: Vec<Value>,
}

/// Native Rust in-process API engine with warm TLS pooling and parallel `bash` tool loop.
pub struct ApiEngine {
    cfg: ApiConfig,
    http: ureq::Agent,
    sessions: Mutex<HashMap<String, StoredSession>>,
}

impl fmt::Debug for ApiEngine {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ApiEngine").field("cfg", &self.cfg).finish()
    }
}

impl ApiEngine {
    /// Construct a new direct-API engine with a persistent keep-alive HTTP/TLS agent.
    #[must_use]
    pub fn new(cfg: ApiConfig) -> Self {
        let http = ureq::AgentBuilder::new()
            .timeout_connect(Duration::from_secs(10))
            .timeout_read(cfg.http_timeout)
            .timeout_write(Duration::from_secs(30))
            .max_idle_connections(16)
            .max_idle_connections_per_host(8)
            .build();
        // Best-effort background TLS/HTTP keep-alive warm-up so Turn 1 skips handshake latency.
        if cfg.base_url.starts_with("https://") {
            let warm_http = http.clone();
            let warm_url = cfg.base_url.clone();
            let _ = thread::Builder::new()
                .name("api-tls-warmup".into())
                .spawn(move || {
                    let _ = warm_http
                        .head(&warm_url)
                        .timeout(Duration::from_secs(3))
                        .call();
                });
        }
        Self {
            cfg,
            http,
            sessions: Mutex::new(HashMap::new()),
        }
    }

    /// Construct from process environment for `protocol`.
    ///
    /// # Errors
    ///
    /// Returns an error if required environment variables are missing.
    pub fn from_env(layout: &Layout, protocol: ApiProtocol) -> Result<Self> {
        Ok(Self::new(ApiConfig::from_env(layout, protocol)?))
    }

    fn session_path(&self, session_id: &str) -> PathBuf {
        let safe: String = session_id
            .chars()
            .filter(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_'))
            .take(64)
            .collect();
        self.cfg.sessions_dir.join(format!("{safe}.json"))
    }

    fn load_session(&self, session_id: &str) -> StoredSession {
        {
            let guard = self.sessions.lock().expect("api sessions lock poisoned");
            if let Some(found) = guard.get(session_id) {
                return found.clone();
            }
        }
        let path = self.session_path(session_id);
        fs::read_to_string(&path)
            .ok()
            .and_then(|s| serde_json::from_str::<StoredSession>(&s).ok())
            .unwrap_or_default()
    }

    fn save_session(&self, session_id: &str, session: &StoredSession) {
        {
            let mut guard = self.sessions.lock().expect("api sessions lock poisoned");
            guard.insert(session_id.to_string(), session.clone());
        }
        let path = self.session_path(session_id);
        if let Err(err) = write_json_atomic(&path, session) {
            eprintln!("api_engine: failed saving session {session_id}: {err}");
        }
    }

    fn post_json(&self, url: &str, body: &Value) -> Result<Value> {
        let payload = serde_json::to_vec(body)?;
        let mut last_err = String::new();
        for attempt in 0..3 {
            let mut req = self
                .http
                .post(url)
                .set("Content-Type", "application/json")
                .set("Accept", "application/json");
            match self.cfg.protocol {
                ApiProtocol::OpenAi => {
                    req = req.set("Authorization", &format!("Bearer {}", self.cfg.api_key));
                }
                ApiProtocol::Anthropic => {
                    req = req
                        .set("x-api-key", &self.cfg.api_key)
                        .set("anthropic-version", ANTHROPIC_VERSION);
                }
            }
            match req.send_bytes(&payload) {
                Ok(resp) => {
                    let text = resp
                        .into_string()
                        .map_err(|err| Error::io("reading API response body", err))?;
                    let parsed: Value = serde_json::from_str(&text).map_err(|err| {
                        Error::msg(format!(
                            "invalid JSON from API ({}): {}",
                            err,
                            truncate_chars(&text, 240)
                        ))
                    })?;
                    return Ok(parsed);
                }
                Err(ureq::Error::Status(code, resp)) => {
                    let err_body = resp.into_string().unwrap_or_default();
                    let detail = truncate_chars(err_body.trim(), 320);
                    last_err = format!("HTTP {code}: {detail}");
                    if matches!(code, 429 | 500 | 502 | 503 | 504) && attempt < 2 {
                        thread::sleep(Duration::from_millis(350 * (attempt as u64 + 1)));
                        continue;
                    }
                    return Err(Error::msg(format!("API error ({last_err})")));
                }
                Err(ureq::Error::Transport(err)) => {
                    last_err = format!("transport error: {err}");
                    if attempt < 2 {
                        thread::sleep(Duration::from_millis(250 * (attempt as u64 + 1)));
                        continue;
                    }
                    return Err(Error::msg(format!("API error ({last_err})")));
                }
            }
        }
        Err(Error::msg(format!("API error ({last_err})")))
    }

    fn run_openai_loop(
        &self,
        session: &mut StoredSession,
        req: &TurnRequest<'_>,
    ) -> Result<(String, Option<String>)> {
        let url = self.cfg.endpoint_url();
        let tools = json!([{
            "type": "function",
            "function": {
                "name": "bash",
                "description": "Execute a shell command in AGENT_ROOT and return stdout, stderr, and exit_code.",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "command": { "type": "string", "description": "Shell command to execute via sh -c" },
                        "timeout_secs": { "type": "integer", "description": "Optional timeout in seconds (default 60)" }
                    },
                    "required": ["command"]
                }
            }
        }]);

        let mut served_model: Option<String> = None;
        for _step in 0..self.cfg.max_tool_steps {
            let mut api_messages = Vec::with_capacity(session.messages.len() + 1);
            if let Some(ref sys) = session.system {
                api_messages.push(json!({ "role": "system", "content": sys }));
            }
            api_messages.extend(session.messages.iter().cloned());

            let mut body = json!({
                "model": self.cfg.model,
                "messages": api_messages,
                "tools": tools,
                "tool_choice": "auto",
                "max_tokens": self.cfg.max_tokens,
            });
            if let Some(ref eff) = self.cfg.effort {
                if let Some(obj) = body.as_object_mut() {
                    obj.insert("reasoning_effort".into(), json!(eff));
                }
            }

            let resp = self.post_json(&url, &body)?;
            if let Some(m) = resp.get("model").and_then(Value::as_str) {
                served_model = Some(m.to_string());
            }
            let msg = resp
                .get("choices")
                .and_then(Value::as_array)
                .and_then(|arr| arr.first())
                .and_then(|c| c.get("message"))
                .ok_or_else(|| {
                    Error::msg(format!(
                        "missing choices[0].message in OpenAI response: {}",
                        truncate_chars(&resp.to_string(), 260)
                    ))
                })?;

            let text = extract_openai_text(msg.get("content"));
            let tool_calls = parse_openai_tool_calls(msg.get("tool_calls"));

            if tool_calls.is_empty() {
                session
                    .messages
                    .push(json!({ "role": "assistant", "content": text }));
                return Ok((text, served_model));
            }

            let mut assistant_entry = json!({
                "role": "assistant",
                "content": if text.is_empty() { Value::Null } else { Value::String(text) },
                "tool_calls": msg.get("tool_calls").cloned().unwrap_or_else(|| json!([])),
            });
            // Preserve reasoning_content only if absent? Omit to keep subsequent requests lean.
            if assistant_entry.get("content") == Some(&Value::Null) {
                if let Some(obj) = assistant_entry.as_object_mut() {
                    obj.insert("content".into(), Value::String(String::new()));
                }
            }
            session.messages.push(assistant_entry);

            let outputs = execute_tool_calls_parallel(&tool_calls, req, &self.cfg.sessions_dir);
            for (call, output) in tool_calls.into_iter().zip(outputs) {
                session.messages.push(json!({
                    "role": "tool",
                    "tool_call_id": call.id,
                    "content": output,
                }));
            }
        }

        Err(Error::msg(format!(
            "exceeded max tool loop steps ({})",
            self.cfg.max_tool_steps
        )))
    }

    fn run_anthropic_loop(
        &self,
        session: &mut StoredSession,
        req: &TurnRequest<'_>,
    ) -> Result<(String, Option<String>)> {
        let url = self.cfg.endpoint_url();
        let tools = json!([{
            "name": "bash",
            "description": "Execute a shell command in AGENT_ROOT and return stdout, stderr, and exit_code.",
            "input_schema": {
                "type": "object",
                "properties": {
                    "command": { "type": "string", "description": "Shell command to execute via sh -c" },
                    "timeout_secs": { "type": "integer", "description": "Optional timeout in seconds (default 60)" }
                },
                "required": ["command"]
            },
            "cache_control": { "type": "ephemeral" }
        }]);

        let mut served_model: Option<String> = None;
        for _step in 0..self.cfg.max_tool_steps {
            let mut body = json!({
                "model": self.cfg.model,
                "max_tokens": self.cfg.max_tokens,
                "tools": tools,
                "messages": session.messages,
            });
            if let Some(ref sys) = session.system {
                if let Some(obj) = body.as_object_mut() {
                    obj.insert(
                        "system".into(),
                        json!([{
                            "type": "text",
                            "text": sys,
                            "cache_control": { "type": "ephemeral" }
                        }]),
                    );
                }
            }

            let resp = self.post_json(&url, &body)?;
            if let Some(m) = resp.get("model").and_then(Value::as_str) {
                served_model = Some(m.to_string());
            }
            let blocks = resp
                .get("content")
                .and_then(Value::as_array)
                .ok_or_else(|| {
                    Error::msg(format!(
                        "missing content array in Anthropic response: {}",
                        truncate_chars(&resp.to_string(), 260)
                    ))
                })?;

            let mut text_parts = Vec::new();
            let mut tool_calls = Vec::new();
            let mut clean_blocks = Vec::new();
            for blk in blocks {
                match blk.get("type").and_then(Value::as_str) {
                    Some("text") => {
                        if let Some(t) = blk.get("text").and_then(Value::as_str) {
                            text_parts.push(t);
                        }
                        clean_blocks.push(blk.clone());
                    }
                    Some("tool_use") => {
                        let id = blk
                            .get("id")
                            .and_then(Value::as_str)
                            .unwrap_or("tool-call")
                            .to_string();
                        let name = blk
                            .get("name")
                            .and_then(Value::as_str)
                            .unwrap_or("")
                            .to_string();
                        let input = blk.get("input").cloned().unwrap_or_else(|| json!({}));
                        tool_calls.push(ToolCall { id, name, input });
                        clean_blocks.push(blk.clone());
                    }
                    _ => {}
                }
            }

            session.messages.push(json!({
                "role": "assistant",
                "content": clean_blocks,
            }));

            if tool_calls.is_empty() {
                return Ok((text_parts.join(""), served_model));
            }

            let outputs = execute_tool_calls_parallel(&tool_calls, req, &self.cfg.sessions_dir);
            let result_blocks: Vec<Value> = tool_calls
                .into_iter()
                .zip(outputs)
                .map(|(call, output)| {
                    json!({
                        "type": "tool_result",
                        "tool_use_id": call.id,
                        "content": output,
                    })
                })
                .collect();
            session.messages.push(json!({
                "role": "user",
                "content": result_blocks,
            }));
        }

        Err(Error::msg(format!(
            "exceeded max tool loop steps ({})",
            self.cfg.max_tool_steps
        )))
    }
}

impl Engine for ApiEngine {
    fn run_turn(&self, req: &TurnRequest<'_>) -> Result<TurnResult> {
        let session_id = req
            .session_id
            .map(str::to_string)
            .unwrap_or_else(|| next_id("api"));
        let mut session = self.load_session(&session_id);

        if let Some(sys) = req.system {
            if !sys.trim().is_empty() {
                session.system = Some(sys.to_string());
            }
        }

        match self.cfg.protocol {
            ApiProtocol::OpenAi => {
                session
                    .messages
                    .push(json!({ "role": "user", "content": req.prompt }));
            }
            ApiProtocol::Anthropic => {
                session.messages.push(json!({
                    "role": "user",
                    "content": [{ "type": "text", "text": req.prompt }],
                }));
            }
        }

        let (response, served_model) = match self.cfg.protocol {
            ApiProtocol::OpenAi => self.run_openai_loop(&mut session, req)?,
            ApiProtocol::Anthropic => self.run_anthropic_loop(&mut session, req)?,
        };

        trim_history(
            &mut session.messages,
            self.cfg.max_history_msgs,
            self.cfg.protocol,
        );
        self.save_session(&session_id, &session);

        Ok(TurnResult {
            response,
            session_id: Some(session_id),
            served_model: served_model.or_else(|| Some(self.cfg.model.clone())),
        })
    }
}

// ---------------------------------------------------------------------------
// Tool parsing, parallel bash execution, and history trimming
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
struct ToolCall {
    id: String,
    name: String,
    input: Value,
}

fn extract_openai_text(val: Option<&Value>) -> String {
    match val {
        Some(Value::String(s)) => s.clone(),
        Some(Value::Array(parts)) => parts
            .iter()
            .filter_map(|p| {
                if p.get("type").and_then(Value::as_str) == Some("text") {
                    p.get("text").and_then(Value::as_str)
                } else {
                    None
                }
            })
            .collect::<Vec<_>>()
            .join(""),
        _ => String::new(),
    }
}

fn parse_openai_tool_calls(val: Option<&Value>) -> Vec<ToolCall> {
    let Some(arr) = val.and_then(Value::as_array) else {
        return Vec::new();
    };
    arr.iter()
        .filter_map(|item| {
            let id = item
                .get("id")
                .and_then(Value::as_str)
                .unwrap_or("call")
                .to_string();
            let func = item.get("function")?;
            let name = func.get("name").and_then(Value::as_str)?.to_string();
            let raw_args = func.get("arguments");
            let input = match raw_args {
                Some(Value::String(s)) => {
                    serde_json::from_str::<Value>(s).unwrap_or_else(|_| json!({ "command": s }))
                }
                Some(v @ Value::Object(_)) => v.clone(),
                _ => json!({}),
            };
            Some(ToolCall { id, name, input })
        })
        .collect()
}

fn execute_tool_calls_parallel(
    calls: &[ToolCall],
    req: &TurnRequest<'_>,
    sessions_dir: &Path,
) -> Vec<String> {
    if calls.len() == 1 {
        return vec![execute_one_tool(&calls[0], req, sessions_dir)];
    }
    thread::scope(|scope| {
        let handles: Vec<_> = calls
            .iter()
            .map(|call| scope.spawn(move || execute_one_tool(call, req, sessions_dir)))
            .collect();
        handles
            .into_iter()
            .map(|h| {
                h.join()
                    .unwrap_or_else(|_| "tool execution thread panicked".to_string())
            })
            .collect()
    })
}

fn execute_one_tool(call: &ToolCall, req: &TurnRequest<'_>, sessions_dir: &Path) -> String {
    if call.name != "bash" {
        return format!(
            "error: unknown tool {:?}; only `bash` is available",
            call.name
        );
    }
    let Some(command) = call.input.get("command").and_then(Value::as_str) else {
        return "error: bash tool requires string `command`".to_string();
    };
    let timeout_secs = call
        .input
        .get("timeout_secs")
        .and_then(Value::as_u64)
        .unwrap_or(DEFAULT_CMD_TIMEOUT_SECS)
        .clamp(1, MAX_CMD_TIMEOUT_SECS);
    run_bash_command(
        command,
        req.workdir,
        req.env,
        Duration::from_secs(timeout_secs),
        sessions_dir,
    )
}

fn run_bash_command(
    command: &str,
    workdir: &Path,
    env: &[(String, String)],
    timeout: Duration,
    sessions_dir: &Path,
) -> String {
    let mut cmd = Command::new("sh");
    cmd.arg("-c")
        .arg(command)
        .current_dir(workdir)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    for (k, v) in env {
        cmd.env(k, v);
    }

    let mut child = match cmd.spawn() {
        Ok(c) => c,
        Err(err) => return format!("exit_code: 127\nerror spawning sh: {err}"),
    };

    let stdout_buf = Arc::new(Mutex::new(Vec::new()));
    let stderr_buf = Arc::new(Mutex::new(Vec::new()));
    let out_reader = spawn_capped_pipe(
        child.stdout.take().expect("stdout piped"),
        Arc::clone(&stdout_buf),
    );
    let err_reader = spawn_capped_pipe(
        child.stderr.take().expect("stderr piped"),
        Arc::clone(&stderr_buf),
    );

    let deadline = Instant::now() + timeout;
    let mut timed_out = false;
    let mut poll_ms = 1u64;
    let status = loop {
        match child.try_wait() {
            Ok(Some(st)) => break Some(st),
            Ok(None) => {
                if Instant::now() >= deadline {
                    timed_out = true;
                    let _ = child.kill();
                    break child.wait().ok();
                }
                thread::sleep(Duration::from_millis(poll_ms));
                poll_ms = (poll_ms * 2).min(10);
            }
            Err(_) => break None,
        }
    };

    let _ = out_reader.join();
    let _ = err_reader.join();

    let stdout =
        String::from_utf8_lossy(&stdout_buf.lock().expect("stdout lock poisoned")).into_owned();
    let stderr =
        String::from_utf8_lossy(&stderr_buf.lock().expect("stderr lock poisoned")).into_owned();
    let code = if timed_out {
        124
    } else {
        status.and_then(|s| s.code()).unwrap_or(1)
    };

    let mut combined = format!("exit_code: {code}\n");
    if timed_out {
        combined.push_str(&format!("timed_out_after_secs: {}\n", timeout.as_secs()));
    }
    if !stdout.is_empty() {
        combined.push_str(&stdout);
        if !stdout.ends_with('\n') {
            combined.push('\n');
        }
    }
    if !stderr.is_empty() {
        combined.push_str("stderr:\n");
        combined.push_str(&stderr);
    }

    if combined.len() <= INLINE_OUTPUT_CAP_BYTES {
        return combined;
    }

    let spill_note = spill_large_output(sessions_dir, &combined);
    let head = truncate_chars(&combined, INLINE_OUTPUT_CAP_BYTES / 2);
    let tail_start = combined.len().saturating_sub(INLINE_OUTPUT_CAP_BYTES / 3);
    let tail = &combined[combined.floor_char_boundary(tail_start)..];
    format!("{head}\n…({spill_note})…\n{tail}")
}

fn spill_large_output(sessions_dir: &Path, full: &str) -> String {
    if create_private_dirs(sessions_dir).is_ok() {
        let path = sessions_dir.join(format!("{}.out", next_id("cmd")));
        if write_private_atomic(&path, full.as_bytes()).is_ok() {
            return format!(
                "truncated {} bytes; full output saved at {}",
                full.len(),
                path.display()
            );
        }
    }
    format!("truncated {} bytes", full.len())
}

fn spawn_capped_pipe<R: Read + Send + 'static>(
    mut reader: R,
    sink: Arc<Mutex<Vec<u8>>>,
) -> thread::JoinHandle<()> {
    thread::spawn(move || {
        let mut chunk = [0u8; 4096];
        while let Ok(n) = reader.read(&mut chunk) {
            if n == 0 {
                break;
            }
            let mut guard = sink.lock().expect("pipe lock poisoned");
            if guard.len() < PIPE_CAPTURE_CAP_BYTES {
                let take = n.min(PIPE_CAPTURE_CAP_BYTES - guard.len());
                guard.extend_from_slice(&chunk[..take]);
            }
        }
    })
}

/// Trim old messages while preserving valid user-turn boundaries (never leaving orphan tool results).
fn trim_history(messages: &mut Vec<Value>, max_len: usize, protocol: ApiProtocol) {
    if messages.len() <= max_len {
        return;
    }
    let mut start = messages.len().saturating_sub(max_len);
    while start < messages.len() && !is_clean_turn_start(&messages[start], protocol) {
        start += 1;
    }
    if start > 0 && start < messages.len() {
        messages.drain(0..start);
    }
}

fn is_clean_turn_start(msg: &Value, protocol: ApiProtocol) -> bool {
    if msg.get("role").and_then(Value::as_str) != Some("user") {
        return false;
    }
    match protocol {
        ApiProtocol::OpenAi => true,
        ApiProtocol::Anthropic => {
            // Do not start trimmed history on an Anthropic user message containing tool_result blocks.
            !msg.get("content")
                .and_then(Value::as_array)
                .map(|arr| {
                    arr.iter()
                        .any(|b| b.get("type").and_then(Value::as_str) == Some("tool_result"))
                })
                .unwrap_or(false)
        }
    }
}

fn env_first(keys: &[&str]) -> Option<String> {
    for key in keys {
        if let Ok(val) = std::env::var(key) {
            let trimmed = val.trim();
            if !trimmed.is_empty() {
                return Some(trimmed.to_string());
            }
        }
    }
    None
}

fn truncate_chars(s: &str, max_bytes: usize) -> &str {
    if s.len() <= max_bytes {
        return s;
    }
    &s[..s.floor_char_boundary(max_bytes)]
}
