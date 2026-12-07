//! Native Rust direct-API engine for OpenAI-compatible and Anthropic-compatible endpoints.
//!
//! Runs in-process inside the persistent `agent kernel` with:
//! - Zero subprocess cold start (no Node/Python startup per turn)
//! - Pre-warmed persistent HTTP/1.1 + TLS keep-alive connection pooling via [`ureq::Agent`]
//! - Native SSE streaming (`"stream": true`) with progressive text callbacks and graceful JSON fallback
//! - Speculative pipelined parallel `bash` tool execution (tools start running mid-stream as soon
//!   as their arguments complete!) + in-process Rust `agent ctl` fast-path (~0.1 ms, 0 forks)
//! - Native 3-breakpoint Anthropic prompt caching (`tools` + `system` + latest user message)
//! - In-memory session cache with async background write-through `0600` persistence (`state/sessions/`)

mod tools;
mod wire;

use crate::engine::{Engine, TurnInterrupt, TurnRequest, TurnResult};
use crate::error::{Error, Result};
use crate::store::{next_id, write_json_atomic, Layout};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::fs;
use std::io;
use std::path::PathBuf;
use std::sync::mpsc::{self, Sender};
use std::sync::{Mutex, OnceLock};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};
use tools::{execute_one_tool, truncate_chars};
use wire::{read_anthropic_response, read_openai_response, StepUsage, ToolCall};

const DEFAULT_OPENAI_BASE: &str = "https://api.openai.com/v1";
const DEFAULT_ANTHROPIC_BASE: &str = "https://api.anthropic.com/v1";
const DEFAULT_ANTHROPIC_MODEL: &str = "claude-sonnet-5-5";
const ANTHROPIC_VERSION: &str = "2023-06-01";
const DEFAULT_MAX_TOKENS: u32 = 4096;
const DEFAULT_MAX_TOOL_STEPS: usize = 40;
/// Default stored session history character budget (~100k tokens at ~4 chars/token).
const DEFAULT_MAX_HISTORY_CHARS: usize = 400_000;
/// Minimum allowed `AGENT_MAX_HISTORY_CHARS` floor so multi-turn context stays coherent.
const MIN_MAX_HISTORY_CHARS: usize = 4_000;
const DEFAULT_HTTP_TIMEOUT_MS: u64 = 60_000;
const MAX_RETRY_AFTER_MS: u64 = 5_000;

fn openai_tools_schema() -> &'static Value {
    static TOOLS: OnceLock<Value> = OnceLock::new();
    TOOLS.get_or_init(|| {
        json!([
            {
                "type": "function",
                "function": {
                    "name": "read",
                    "description": "Read a UTF-8 file with line numbers (fast, in-process).",
                    "parameters": {
                        "type": "object",
                        "properties": {
                            "path": { "type": "string", "description": "File path (relative to AGENT_ROOT or absolute)" },
                            "offset": { "type": "integer", "description": "1-based start line (default 1)" },
                            "limit": { "type": "integer", "description": "Max lines to read (default 250)" }
                        },
                        "required": ["path"]
                    }
                }
            },
            {
                "type": "function",
                "function": {
                    "name": "edit",
                    "description": "Replace one unique exact substring in an existing file atomically.",
                    "parameters": {
                        "type": "object",
                        "properties": {
                            "path": { "type": "string", "description": "File path" },
                            "old_text": { "type": "string", "description": "Exact existing text to replace (must be unique)" },
                            "new_text": { "type": "string", "description": "Replacement text" }
                        },
                        "required": ["path", "old_text", "new_text"]
                    }
                }
            },
            {
                "type": "function",
                "function": {
                    "name": "write",
                    "description": "Create or overwrite a file atomically (creates parent dirs).",
                    "parameters": {
                        "type": "object",
                        "properties": {
                            "path": { "type": "string", "description": "File path" },
                            "content": { "type": "string", "description": "Full file contents" }
                        },
                        "required": ["path", "content"]
                    }
                }
            },
            {
                "type": "function",
                "function": {
                    "name": "bash",
                    "description": "Execute a POSIX sh -c command in AGENT_ROOT (also runs `agent ctl ...`). Returns stdout, stderr, and exit_code.",
                    "parameters": {
                        "type": "object",
                        "properties": {
                            "command": { "type": "string", "description": "Shell command to execute" },
                            "timeout_secs": { "type": "integer", "description": "Optional timeout in seconds (default 60)" }
                        },
                        "required": ["command"]
                    }
                }
            }
        ])
    })
}

fn anthropic_tools_schema() -> &'static Value {
    static TOOLS: OnceLock<Value> = OnceLock::new();
    TOOLS.get_or_init(|| {
        json!([
            {
                "name": "read",
                "description": "Read a UTF-8 file with line numbers (fast, in-process).",
                "input_schema": {
                    "type": "object",
                    "properties": {
                        "path": { "type": "string", "description": "File path (relative to AGENT_ROOT or absolute)" },
                        "offset": { "type": "integer", "description": "1-based start line (default 1)" },
                        "limit": { "type": "integer", "description": "Max lines to read (default 250)" }
                    },
                    "required": ["path"]
                }
            },
            {
                "name": "edit",
                "description": "Replace one unique exact substring in an existing file atomically.",
                "input_schema": {
                    "type": "object",
                    "properties": {
                        "path": { "type": "string", "description": "File path" },
                        "old_text": { "type": "string", "description": "Exact existing text to replace (must be unique)" },
                        "new_text": { "type": "string", "description": "Replacement text" }
                    },
                    "required": ["path", "old_text", "new_text"]
                }
            },
            {
                "name": "write",
                "description": "Create or overwrite a file atomically (creates parent dirs).",
                "input_schema": {
                    "type": "object",
                    "properties": {
                        "path": { "type": "string", "description": "File path" },
                        "content": { "type": "string", "description": "Full file contents" }
                    },
                    "required": ["path", "content"]
                }
            },
            {
                "name": "bash",
                "description": "Execute a POSIX sh -c command in AGENT_ROOT (also runs `agent ctl ...`). Returns stdout, stderr, and exit_code.",
                "input_schema": {
                    "type": "object",
                    "properties": {
                        "command": { "type": "string", "description": "Shell command to execute" },
                        "timeout_secs": { "type": "integer", "description": "Optional timeout in seconds (default 60)" }
                    },
                    "required": ["command"]
                },
                "cache_control": { "type": "ephemeral" }
            }
        ])
    })
}

/// Supported direct wire protocols.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ApiProtocol {
    /// OpenAI Chat Completions compatible (`/chat/completions` — OpenAI, Z.ai, Cerebras,
    /// Fireworks, DeepSeek, Groq, xAI, Moonshot, OpenRouter, Ollama, vLLM, etc.).
    OpenAi,
    /// Anthropic Messages compatible (`/v1/messages` — Anthropic, Z.ai Anthropic, Qwen, proxies).
    Anthropic,
}

/// Static configuration for [`ApiEngine`].
#[derive(Clone)]
pub struct ApiConfig {
    /// Wire protocol (`OpenAi` or `Anthropic`).
    pub protocol: ApiProtocol,
    /// Base URL (e.g. `https://api.openai.com/v1` or `https://api.anthropic.com`) or full endpoint URL.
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
    /// Maximum stored history character budget per session before clean turn-boundary trimming.
    pub max_history_chars: usize,
    /// Optional explicit message-count cap (`AGENT_MAX_HISTORY_MSGS`), disabled by default.
    pub max_history_msgs: Option<usize>,
    /// HTTP request timeout.
    pub http_timeout: Duration,
    /// Instance layout (used for `state/sessions/` and the in-process `agent ctl` fast-path).
    pub layout: Layout,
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
            .field("max_history_chars", &self.max_history_chars)
            .field("max_history_msgs", &self.max_history_msgs)
            .field("root", &self.layout.root())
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
        let max_history_chars = env_first(&["AGENT_MAX_HISTORY_CHARS"])
            .and_then(|v| v.parse::<usize>().ok())
            .filter(|&v| v >= MIN_MAX_HISTORY_CHARS)
            .unwrap_or(DEFAULT_MAX_HISTORY_CHARS);
        let max_history_msgs = env_first(&["AGENT_MAX_HISTORY_MSGS"])
            .and_then(|v| v.parse::<usize>().ok())
            .filter(|&v| v >= 4);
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
            max_history_chars,
            max_history_msgs,
            http_timeout: Duration::from_millis(http_timeout_ms),
            layout: layout.clone(),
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
                } else if base.ends_with("/v1") {
                    format!("{base}/messages")
                } else {
                    format!("{base}/v1/messages")
                }
            }
        }
    }
}

/// Cumulative and last-turn token & prompt-cache telemetry persisted per session.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct SessionUsage {
    turns: u64,
    api_calls: u64,
    input_tokens: u64,
    output_tokens: u64,
    cache_read_tokens: u64,
    cache_write_tokens: u64,
    last_input_tokens: u64,
    last_output_tokens: u64,
    last_cache_read_tokens: u64,
    last_duration_ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    cache_hit_pct: Option<f64>,
}

impl SessionUsage {
    fn record_turn(&mut self, turn: &TurnStepStats, duration_ms: u64) {
        self.turns += 1;
        self.api_calls += turn.api_calls;
        self.input_tokens += turn.input_tokens;
        self.output_tokens += turn.output_tokens;
        self.cache_read_tokens += turn.cache_read_tokens;
        self.cache_write_tokens += turn.cache_write_tokens;
        self.last_input_tokens = turn.input_tokens;
        self.last_output_tokens = turn.output_tokens;
        self.last_cache_read_tokens = turn.cache_read_tokens;
        self.last_duration_ms = duration_ms;
        let denom = self.input_tokens + self.cache_read_tokens;
        self.cache_hit_pct = if denom > 0 && self.cache_read_tokens > 0 {
            Some(((self.cache_read_tokens as f64 / denom as f64) * 1000.0).round() / 10.0)
        } else {
            None
        };
    }
}

#[derive(Debug, Default)]
struct TurnStepStats {
    api_calls: u64,
    input_tokens: u64,
    output_tokens: u64,
    cache_read_tokens: u64,
    cache_write_tokens: u64,
}

impl TurnStepStats {
    fn add_step(&mut self, u: StepUsage) {
        self.api_calls += 1;
        self.input_tokens += u.input_tokens;
        self.output_tokens += u.output_tokens;
        self.cache_read_tokens += u.cache_read_tokens;
        self.cache_write_tokens += u.cache_write_tokens;
    }
}

/// Persisted conversation state for one session ID (`state/sessions/<id>.json`).
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct StoredSession {
    system: Option<String>,
    messages: Vec<Value>,
    #[serde(default)]
    usage: SessionUsage,
}

/// Background write-through saver so `fsync()` of `state/sessions/*.json` never blocks replies.
struct SessionSaver {
    tx: Option<Sender<(PathBuf, StoredSession)>>,
    handle: Option<JoinHandle<()>>,
}

impl SessionSaver {
    fn spawn() -> Self {
        let (tx, rx) = mpsc::channel::<(PathBuf, StoredSession)>();
        let handle = thread::Builder::new()
            .name("api-session-saver".into())
            .spawn(move || {
                while let Ok((path, session)) = rx.recv() {
                    if let Err(err) = write_json_atomic(&path, &session) {
                        eprintln!("api_engine: failed saving {}: {err}", path.display());
                    }
                }
            })
            .ok();
        Self {
            tx: Some(tx),
            handle,
        }
    }

    fn enqueue(&self, path: PathBuf, session: StoredSession) {
        if let Some(ref tx) = self.tx {
            if tx.send((path.clone(), session.clone())).is_ok() {
                return;
            }
        }
        let _ = write_json_atomic(&path, &session);
    }
}

impl Drop for SessionSaver {
    fn drop(&mut self) {
        // Closing `tx` drains all queued session writes cleanly before shutdown/reload.
        self.tx.take();
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}

/// Native Rust in-process API engine with warm TLS pooling, SSE streaming, pipelined tools,
/// and fast-path `ctl`.
pub struct ApiEngine {
    cfg: ApiConfig,
    http: ureq::Agent,
    sessions: Mutex<HashMap<String, StoredSession>>,
    saver: SessionSaver,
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
        if cfg.base_url.starts_with("https://") {
            let warm_http = http.clone();
            let warm_url = cfg.endpoint_url();
            let _ = thread::Builder::new()
                .name("api-tls-warmup".into())
                .spawn(move || {
                    // Drain any error response body so `ureq` returns the warmed TLS socket
                    // to its keep-alive pool instead of closing it on drop.
                    match warm_http
                        .head(&warm_url)
                        .timeout(Duration::from_secs(3))
                        .call()
                    {
                        Ok(resp) | Err(ureq::Error::Status(_, resp)) => {
                            let _ = io::copy(&mut resp.into_reader(), &mut io::sink());
                        }
                        Err(ureq::Error::Transport(_)) => {}
                    }
                });
        }
        Self {
            cfg,
            http,
            sessions: Mutex::new(HashMap::new()),
            saver: SessionSaver::spawn(),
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
        self.cfg.layout.sessions_dir().join(format!("{safe}.json"))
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

    fn save_session(&self, session_id: &str, session: StoredSession) {
        {
            let mut guard = self.sessions.lock().expect("api sessions lock poisoned");
            guard.insert(session_id.to_string(), session.clone());
        }
        self.saver.enqueue(self.session_path(session_id), session);
    }

    fn post_stream_raw(&self, url: &str, body: &Value) -> Result<ureq::Response> {
        let payload = serde_json::to_vec(body)?;
        let mut last_err = String::new();
        for attempt in 0..3 {
            let mut req = self
                .http
                .post(url)
                .set("Content-Type", "application/json")
                .set("Accept", "text/event-stream, application/json");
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
                Ok(resp) => return Ok(resp),
                Err(ureq::Error::Status(code, resp)) => {
                    let retry_after_ms = resp
                        .header("retry-after")
                        .and_then(|s| s.trim().parse::<u64>().ok())
                        .map(|secs| secs.saturating_mul(1000).min(MAX_RETRY_AFTER_MS));
                    let err_body = resp.into_string().unwrap_or_default();
                    let detail = truncate_chars(err_body.trim(), 320);
                    last_err = format!("HTTP {code}: {detail}");
                    if matches!(code, 429 | 500 | 502 | 503 | 504) && attempt < 2 {
                        let delay_ms = retry_after_ms.unwrap_or(350 * (attempt as u64 + 1));
                        thread::sleep(Duration::from_millis(delay_ms));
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
    ) -> Result<(String, Option<String>, TurnStepStats)> {
        let url = self.cfg.endpoint_url();
        let tools = openai_tools_schema();

        let mut served_model: Option<String> = None;
        let mut stats = TurnStepStats::default();
        for _step in 0..self.cfg.max_tool_steps {
            if let Some(poll) = req.poll_interrupt {
                if let Some(TurnInterrupt::Cancel) = poll() {
                    return Ok(("(turn cancelled)".to_string(), served_model, stats));
                }
            }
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
                "stream": true,
            });
            if let Some(ref eff) = self.cfg.effort {
                if let Some(obj) = body.as_object_mut() {
                    obj.insert("reasoning_effort".into(), json!(eff));
                }
            }

            let resp = self.post_stream_raw(&url, &body)?;
            let layout = &self.cfg.layout;
            let (step_out, outputs) = thread::scope(|scope| -> Result<_> {
                let mut in_flight: BTreeMap<usize, thread::ScopedJoinHandle<'_, String>> =
                    BTreeMap::new();
                let mut on_ready = |idx: usize, call: ToolCall| {
                    in_flight.entry(idx).or_insert_with(|| {
                        scope.spawn(move || execute_one_tool(&call, req, layout))
                    });
                };
                let step_out = read_openai_response(resp, req.on_delta, Some(&mut on_ready))?;
                let outputs =
                    finish_pipelined_tools(scope, &step_out.tool_calls, in_flight, req, layout);
                Ok((step_out, outputs))
            })?;

            stats.add_step(step_out.usage);
            if let Some(m) = step_out.served_model {
                served_model = Some(m);
            }

            if step_out.tool_calls.is_empty() {
                session
                    .messages
                    .push(json!({ "role": "assistant", "content": step_out.text }));
                return Ok((step_out.text, served_model, stats));
            }

            let raw_tool_calls: Vec<Value> = step_out
                .tool_calls
                .iter()
                .map(|c| {
                    json!({
                        "id": c.id,
                        "type": "function",
                        "function": {
                            "name": c.name,
                            "arguments": c.raw_arguments,
                        }
                    })
                })
                .collect();
            session.messages.push(json!({
                "role": "assistant",
                "content": if step_out.text.is_empty() { Value::Null } else { json!(step_out.text) },
                "tool_calls": raw_tool_calls,
            }));

            for (call, output) in step_out.tool_calls.into_iter().zip(outputs) {
                session.messages.push(json!({
                    "role": "tool",
                    "tool_call_id": call.id,
                    "content": output,
                }));
            }

            if let Some(poll) = req.poll_interrupt {
                match poll() {
                    Some(TurnInterrupt::Cancel) => {
                        session.messages.push(json!({
                            "role": "assistant",
                            "content": "(turn cancelled)",
                        }));
                        return Ok(("(turn cancelled)".to_string(), served_model, stats));
                    }
                    Some(TurnInterrupt::Steer(steer_msg)) => {
                        session.messages.push(json!({
                            "role": "user",
                            "content": steer_msg,
                        }));
                    }
                    None => {}
                }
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
    ) -> Result<(String, Option<String>, TurnStepStats)> {
        let url = self.cfg.endpoint_url();
        let tools = anthropic_tools_schema();

        let mut served_model: Option<String> = None;
        let mut stats = TurnStepStats::default();
        for _step in 0..self.cfg.max_tool_steps {
            if let Some(poll) = req.poll_interrupt {
                if let Some(TurnInterrupt::Cancel) = poll() {
                    return Ok(("(turn cancelled)".to_string(), served_model, stats));
                }
            }
            let cached_messages = with_anthropic_cache_breakpoint(&session.messages);
            let mut body = json!({
                "model": self.cfg.model,
                "max_tokens": self.cfg.max_tokens,
                "tools": tools,
                "messages": cached_messages,
                "stream": true,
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

            let resp = self.post_stream_raw(&url, &body)?;
            let layout = &self.cfg.layout;
            let (step_out, outputs) = thread::scope(|scope| -> Result<_> {
                let mut in_flight: BTreeMap<usize, thread::ScopedJoinHandle<'_, String>> =
                    BTreeMap::new();
                let mut on_ready = |idx: usize, call: ToolCall| {
                    in_flight.entry(idx).or_insert_with(|| {
                        scope.spawn(move || execute_one_tool(&call, req, layout))
                    });
                };
                let step_out = read_anthropic_response(resp, req.on_delta, Some(&mut on_ready))?;
                let outputs =
                    finish_pipelined_tools(scope, &step_out.tool_calls, in_flight, req, layout);
                Ok((step_out, outputs))
            })?;

            stats.add_step(step_out.usage);
            if let Some(m) = step_out.served_model {
                served_model = Some(m);
            }

            if !step_out.assistant_blocks.is_empty() {
                session.messages.push(json!({
                    "role": "assistant",
                    "content": step_out.assistant_blocks,
                }));
            }

            if step_out.tool_calls.is_empty() {
                return Ok((step_out.text, served_model, stats));
            }

            let mut result_blocks: Vec<Value> = step_out
                .tool_calls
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

            if let Some(poll) = req.poll_interrupt {
                match poll() {
                    Some(TurnInterrupt::Cancel) => {
                        session.messages.push(json!({
                            "role": "user",
                            "content": result_blocks,
                        }));
                        session.messages.push(json!({
                            "role": "assistant",
                            "content": [{ "type": "text", "text": "(turn cancelled)" }],
                        }));
                        return Ok(("(turn cancelled)".to_string(), served_model, stats));
                    }
                    Some(TurnInterrupt::Steer(steer_msg)) => {
                        // Append steering text block inside the same user message so Anthropic
                        // alternation (assistant -> user[tool_result + text]) stays 100% valid.
                        result_blocks.push(json!({
                            "type": "text",
                            "text": steer_msg,
                        }));
                    }
                    None => {}
                }
            }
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

fn finish_pipelined_tools<'scope, 'env>(
    scope: &'scope thread::Scope<'scope, 'env>,
    calls: &[ToolCall],
    mut in_flight: BTreeMap<usize, thread::ScopedJoinHandle<'scope, String>>,
    req: &'env TurnRequest<'env>,
    layout: &'env Layout,
) -> Vec<String> {
    if calls.is_empty() {
        return Vec::new();
    }
    // Fast-path: single call not yet started mid-stream runs inline without spawning a thread.
    if calls.len() == 1 && in_flight.is_empty() {
        return vec![execute_one_tool(&calls[0], req, layout)];
    }
    for (idx, call) in calls.iter().enumerate() {
        in_flight.entry(idx).or_insert_with(|| {
            let owned = call.clone();
            scope.spawn(move || execute_one_tool(&owned, req, layout))
        });
    }
    (0..calls.len())
        .map(|idx| {
            in_flight
                .remove(&idx)
                .and_then(|h| h.join().ok())
                .unwrap_or_else(|| "tool execution thread panicked".to_string())
        })
        .collect()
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

        let started = Instant::now();
        let (response, served_model, turn_stats) = match self.cfg.protocol {
            ApiProtocol::OpenAi => self.run_openai_loop(&mut session, req)?,
            ApiProtocol::Anthropic => self.run_anthropic_loop(&mut session, req)?,
        };
        session
            .usage
            .record_turn(&turn_stats, started.elapsed().as_millis() as u64);

        trim_history(
            &mut session.messages,
            self.cfg.max_history_chars,
            self.cfg.max_history_msgs,
            self.cfg.protocol,
        );
        self.save_session(&session_id, session);

        Ok(TurnResult {
            response,
            session_id: Some(session_id),
            served_model: served_model.or_else(|| Some(self.cfg.model.clone())),
            usage: None,
        })
    }

    fn supports_steer(&self) -> bool {
        true
    }

    fn info(&self) -> Value {
        json!({
            "kind": "api",
            "engine": match self.cfg.protocol {
                ApiProtocol::OpenAi => "openai",
                ApiProtocol::Anthropic => "anthropic",
            },
            "model": self.cfg.model,
            "effort": self.cfg.effort,
            "api_url": self.cfg.endpoint_url(),
            "max_tokens": self.cfg.max_tokens,
            "max_tool_steps": self.cfg.max_tool_steps,
            "max_history_chars": self.cfg.max_history_chars,
            "max_history_msgs": self.cfg.max_history_msgs,
            "tools": ["read", "edit", "write", "bash"],
        })
    }
}

/// Attach an ephemeral prompt-cache breakpoint to the last block of the latest user message
/// so Anthropic caches the full growing multi-turn & tool-loop prefix (without mutating stored history).
fn with_anthropic_cache_breakpoint(messages: &[Value]) -> Vec<Value> {
    let mut out = messages.to_vec();
    for msg in out.iter_mut().rev() {
        if msg.get("role").and_then(Value::as_str) != Some("user") {
            continue;
        }
        if let Some(blocks) = msg.get_mut("content").and_then(Value::as_array_mut) {
            if let Some(last_obj) = blocks.last_mut().and_then(Value::as_object_mut) {
                last_obj.insert("cache_control".into(), json!({ "type": "ephemeral" }));
                break;
            }
        }
    }
    out
}

/// Zero-allocation character-weight estimate for one serialized message value.
fn message_char_len(val: &Value) -> usize {
    match val {
        Value::String(s) => s.len(),
        Value::Array(items) => items.iter().map(message_char_len).sum::<usize>() + items.len() * 4,
        Value::Object(map) => map
            .iter()
            .map(|(k, v)| k.len() + message_char_len(v) + 4)
            .sum(),
        Value::Number(_) => 8,
        Value::Bool(_) | Value::Null => 4,
    }
}

/// Trim oldest complete turns until history fits within `max_chars` (and optional `max_msgs`),
/// strictly on valid user-turn boundaries (never leaving orphan tool results or dropping the latest turn).
fn trim_history(
    messages: &mut Vec<Value>,
    max_chars: usize,
    max_msgs: Option<usize>,
    protocol: ApiProtocol,
) {
    let sizes: Vec<usize> = messages.iter().map(message_char_len).collect();
    let mut total_chars: usize = sizes.iter().sum();
    let mut start: usize = 0;

    while total_chars > max_chars || max_msgs.is_some_and(|cap| messages.len() - start > cap) {
        let Some(next_start) = ((start + 1)..messages.len())
            .find(|&idx| is_clean_turn_start(&messages[idx], protocol))
        else {
            break;
        };
        let dropped: usize = sizes[start..next_start].iter().sum();
        total_chars = total_chars.saturating_sub(dropped);
        start = next_start;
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
        ApiProtocol::Anthropic => !msg
            .get("content")
            .and_then(Value::as_array)
            .map(|arr| {
                arr.iter()
                    .any(|b| b.get("type").and_then(Value::as_str) == Some("tool_result"))
            })
            .unwrap_or(false),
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

#[cfg(test)]
mod tests {
    use super::*;
    use tools::try_parse_pure_ctl_command;

    #[test]
    fn pure_ctl_command_parser_accepts_clean_invocations_and_rejects_shell_ops() {
        assert_eq!(
            try_parse_pure_ctl_command("agent ctl status"),
            Some(vec!["status".into()])
        );
        assert_eq!(
            try_parse_pure_ctl_command(r#"agent ctl wake 5 "hello world" --addr sim:dm:D1"#),
            Some(vec![
                "wake".into(),
                "5".into(),
                "hello world".into(),
                "--addr".into(),
                "sim:dm:D1".into(),
            ])
        );
        assert_eq!(
            try_parse_pure_ctl_command("agent ctl capabilities mcp-call srv tool '{\"qty\":7}'"),
            Some(vec![
                "capabilities".into(),
                "mcp-call".into(),
                "srv".into(),
                "tool".into(),
                r#"{"qty":7}"#.into(),
            ])
        );
        for unsafe_cmd in [
            "agent ctl status | jq .pid",
            "agent ctl status && echo ok",
            "agent ctl wake 5 $FOO",
            "agent ctl status; ls",
            "uname -s",
            "agent status",
        ] {
            assert!(
                try_parse_pure_ctl_command(unsafe_cmd).is_none(),
                "must fall back to sh for {unsafe_cmd:?}"
            );
        }
    }

    #[test]
    fn endpoint_url_handles_bare_versioned_and_full_paths() {
        let mk = |protocol, base_url: &str| ApiConfig {
            protocol,
            base_url: base_url.into(),
            api_key: "k".into(),
            model: "m".into(),
            effort: None,
            max_tokens: 1024,
            max_tool_steps: 5,
            max_history_chars: DEFAULT_MAX_HISTORY_CHARS,
            max_history_msgs: None,
            http_timeout: Duration::from_secs(10),
            layout: Layout::new(PathBuf::from("/tmp/agent-test-endpoint")),
        };
        assert_eq!(
            mk(ApiProtocol::Anthropic, "https://api.anthropic.com").endpoint_url(),
            "https://api.anthropic.com/v1/messages"
        );
        assert_eq!(
            mk(
                ApiProtocol::Anthropic,
                "https://proxy.example/apps/anthropic/"
            )
            .endpoint_url(),
            "https://proxy.example/apps/anthropic/v1/messages"
        );
        assert_eq!(
            mk(ApiProtocol::Anthropic, "https://api.anthropic.com/v1").endpoint_url(),
            "https://api.anthropic.com/v1/messages"
        );
        assert_eq!(
            mk(
                ApiProtocol::Anthropic,
                "https://api.anthropic.com/v1/messages"
            )
            .endpoint_url(),
            "https://api.anthropic.com/v1/messages"
        );
        assert_eq!(
            mk(ApiProtocol::OpenAi, "https://api.cerebras.ai/v1").endpoint_url(),
            "https://api.cerebras.ai/v1/chat/completions"
        );
        assert_eq!(
            mk(
                ApiProtocol::OpenAi,
                "https://api.openai.com/v1/chat/completions"
            )
            .endpoint_url(),
            "https://api.openai.com/v1/chat/completions"
        );
    }

    #[test]
    fn anthropic_cache_breakpoint_and_history_trim_preserve_valid_boundaries() {
        let mut msgs = vec![
            json!({ "role": "user", "content": [{ "type": "text", "text": "turn 1" }] }),
            json!({ "role": "assistant", "content": [{ "type": "tool_use", "id": "t1", "name": "bash", "input": { "command": "echo 1" } }] }),
            json!({ "role": "user", "content": [{ "type": "tool_result", "tool_use_id": "t1", "content": "1" }] }),
            json!({ "role": "assistant", "content": [{ "type": "text", "text": "done 1" }] }),
            json!({ "role": "user", "content": [{ "type": "text", "text": "turn 2" }] }),
            json!({ "role": "assistant", "content": [{ "type": "text", "text": "done 2" }] }),
        ];
        let cached = with_anthropic_cache_breakpoint(&msgs);
        assert_eq!(
            cached[4]["content"][0]["cache_control"]["type"],
            "ephemeral"
        );
        assert!(msgs[4]["content"][0].get("cache_control").is_none());

        // Explicit message-cap override still trims strictly on valid turn boundaries.
        trim_history(
            &mut msgs,
            DEFAULT_MAX_HISTORY_CHARS,
            Some(4),
            ApiProtocol::Anthropic,
        );
        assert_eq!(msgs.len(), 2);
        assert_eq!(msgs[0]["content"][0]["text"], "turn 2");

        let mut oa = vec![
            json!({ "role": "user", "content": "u1" }),
            json!({ "role": "assistant", "content": null, "tool_calls": [{ "id": "c1" }] }),
            json!({ "role": "tool", "tool_call_id": "c1", "content": "x".repeat(5_000) }),
            json!({ "role": "assistant", "content": "a1" }),
            json!({ "role": "user", "content": "u2" }),
            json!({ "role": "assistant", "content": "a2" }),
        ];
        // Character budget trims the heavy tool turn while keeping the compact second turn.
        trim_history(&mut oa, 1_000, None, ApiProtocol::OpenAi);
        assert_eq!(oa.len(), 2);
        assert_eq!(oa[0]["role"], "user");
        assert_eq!(oa[0]["content"], "u2");

        // Latest turn is never dropped even if it alone exceeds the budget.
        trim_history(&mut oa, 10, None, ApiProtocol::OpenAi);
        assert_eq!(oa.len(), 2);

        // 120 short messages stay completely intact under the 400k char default budget.
        let mut long_chat = Vec::new();
        for i in 0..60 {
            long_chat.push(json!({ "role": "user", "content": format!("msg {i}") }));
            long_chat.push(json!({ "role": "assistant", "content": format!("ack {i}") }));
        }
        trim_history(
            &mut long_chat,
            DEFAULT_MAX_HISTORY_CHARS,
            None,
            ApiProtocol::OpenAi,
        );
        assert_eq!(long_chat.len(), 120);
    }

    #[test]
    fn native_file_tools_and_process_group_bash_timeout_work_cleanly() {
        use std::os::unix::fs::PermissionsExt;
        use std::time::Instant;

        let dir = std::env::temp_dir().join(format!(
            "agent-v3-tools-test-{}-{}",
            std::process::id(),
            crate::store::now_ms()
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).expect("mkdir");
        let layout = Layout::new(dir.clone());
        let req = TurnRequest {
            system: None,
            prompt: "",
            session_id: None,
            workdir: &dir,
            env: &[],
            on_delta: None,
            poll_interrupt: None,
        };
        let call = |name: &str, input: Value| ToolCall {
            id: "t".into(),
            name: name.into(),
            raw_arguments: input.to_string(),
            input,
            parse_error: None,
        };

        // write -> preserves executable mode on subsequent edit
        let w = execute_one_tool(
            &call(
                "write",
                json!({"path": "sub/run.sh", "content": "#!/bin/sh\necho OLD\n"}),
            ),
            &req,
            &layout,
        );
        assert!(w.contains("wrote sub/run.sh"), "got {w}");
        let script_path = dir.join("sub/run.sh");
        fs::set_permissions(&script_path, fs::Permissions::from_mode(0o755)).expect("chmod");

        let r = execute_one_tool(&call("read", json!({"path": "sub/run.sh"})), &req, &layout);
        assert!(r.contains("   2: echo OLD"), "got {r}");

        let e = execute_one_tool(
            &call(
                "edit",
                json!({"path": "sub/run.sh", "old_text": "echo OLD", "new_text": "echo NEW"}),
            ),
            &req,
            &layout,
        );
        assert!(e.contains("edited sub/run.sh"), "got {e}");
        assert_eq!(
            fs::metadata(&script_path)
                .expect("meta")
                .permissions()
                .mode()
                & 0o777,
            0o755
        );
        assert_eq!(
            fs::read_to_string(&script_path).expect("read"),
            "#!/bin/sh\necho NEW\n"
        );

        // Process-group kill: `sleep 5` with timeout_secs=1 must finish in <1.8s (never wait 5s!)
        let t0 = Instant::now();
        let b = execute_one_tool(
            &call("bash", json!({"command": "sleep 5", "timeout_secs": 1})),
            &req,
            &layout,
        );
        let dt = t0.elapsed();
        assert!(b.contains("exit_code: 124"), "got {b}");
        assert!(
            dt < Duration::from_millis(1800),
            "process-group timeout hung waiting for grandchild: {dt:?}"
        );

        let _ = fs::remove_dir_all(&dir);
    }
}
