//! Native Rust direct-API engine for OpenAI-compatible and Anthropic-compatible endpoints.
//!
//! Runs in-process inside the persistent `agent kernel` with:
//! - Zero subprocess cold start (no Node/Python startup per turn)
//! - Pre-warmed persistent HTTP/1.1 + TLS keep-alive connection pooling via [`ureq::Agent`]
//! - Native SSE streaming (`"stream": true`) with progressive text callbacks and graceful JSON fallback
//! - Minimal 1-tool (`bash`) agentic loop with parallel execution (`std::thread::scope`) and an
//!   in-process Rust fast-path for `agent ctl` builtins (~0.1 ms, 0 forks) + direct plugin dispatch
//! - Native Anthropic prompt caching (`cache_control: ephemeral`) & OpenAI prefix caching
//! - In-memory session cache with async background write-through `0600` persistence (`state/sessions/`)

use crate::ctl::{dispatch_ctl, CtlDispatch};
use crate::engine::{Engine, StreamCallback, TurnRequest, TurnResult};
use crate::error::{Error, Result};
use crate::store::{create_private_dirs, next_id, write_json_atomic, write_private_atomic, Layout};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::fs;
use std::io::{BufRead, BufReader, Read};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::mpsc::{self, Sender};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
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

/// Persisted conversation state for one session ID (`state/sessions/<id>.json`).
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct StoredSession {
    system: Option<String>,
    messages: Vec<Value>,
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

/// Native Rust in-process API engine with warm TLS pooling, SSE streaming, and fast-path `ctl`.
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
                "stream": true,
            });
            if let Some(ref eff) = self.cfg.effort {
                if let Some(obj) = body.as_object_mut() {
                    obj.insert("reasoning_effort".into(), json!(eff));
                }
            }

            let resp = self.post_stream_raw(&url, &body)?;
            let step_out = read_openai_response(resp, req.on_delta)?;
            if let Some(m) = step_out.served_model {
                served_model = Some(m);
            }

            if step_out.tool_calls.is_empty() {
                session
                    .messages
                    .push(json!({ "role": "assistant", "content": step_out.text }));
                return Ok((step_out.text, served_model));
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

            let outputs = execute_tool_calls_parallel(&step_out.tool_calls, req, &self.cfg.layout);
            for (call, output) in step_out.tool_calls.into_iter().zip(outputs) {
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
            let step_out = read_anthropic_response(resp, req.on_delta)?;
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
                return Ok((step_out.text, served_model));
            }

            let outputs = execute_tool_calls_parallel(&step_out.tool_calls, req, &self.cfg.layout);
            let result_blocks: Vec<Value> = step_out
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
        self.save_session(&session_id, session);

        Ok(TurnResult {
            response,
            session_id: Some(session_id),
            served_model: served_model.or_else(|| Some(self.cfg.model.clone())),
        })
    }
}

// ---------------------------------------------------------------------------
// SSE streaming & JSON response parsers (OpenAI + Anthropic)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
struct ToolCall {
    id: String,
    name: String,
    raw_arguments: String,
    input: Value,
}

struct OpenAiStepOutput {
    text: String,
    tool_calls: Vec<ToolCall>,
    served_model: Option<String>,
}

struct AnthropicStepOutput {
    text: String,
    tool_calls: Vec<ToolCall>,
    assistant_blocks: Vec<Value>,
    served_model: Option<String>,
}

fn is_sse_response(resp: &ureq::Response) -> bool {
    resp.content_type()
        .to_ascii_lowercase()
        .contains("text/event-stream")
}

fn read_openai_response(
    resp: ureq::Response,
    on_delta: Option<StreamCallback<'_>>,
) -> Result<OpenAiStepOutput> {
    if !is_sse_response(&resp) {
        let text = resp
            .into_string()
            .map_err(|err| Error::io("reading OpenAI JSON response", err))?;
        let val: Value = serde_json::from_str(&text)?;
        return parse_openai_json(&val, on_delta);
    }

    let mut reader = BufReader::new(resp.into_reader());
    let mut text = String::new();
    let mut served_model: Option<String> = None;
    // Map tool call stream index -> (id, name, arguments_buf)
    let mut tc_acc: BTreeMap<usize, (String, String, String)> = BTreeMap::new();
    let mut line = String::new();

    loop {
        line.clear();
        let n = reader
            .read_line(&mut line)
            .map_err(|err| Error::io("reading OpenAI SSE stream", err))?;
        if n == 0 {
            break;
        }
        let trimmed = line.trim();
        let Some(data) = trimmed.strip_prefix("data:") else {
            continue;
        };
        let data = data.trim();
        if data.is_empty() || data == "[DONE]" {
            continue;
        }
        let Ok(chunk) = serde_json::from_str::<Value>(data) else {
            continue;
        };
        if let Some(err) = chunk.get("error") {
            return Err(Error::msg(format!(
                "OpenAI stream error: {}",
                truncate_chars(&err.to_string(), 320)
            )));
        }
        if served_model.is_none() {
            if let Some(m) = chunk.get("model").and_then(Value::as_str) {
                served_model = Some(m.to_string());
            }
        }
        let Some(delta) = chunk
            .get("choices")
            .and_then(Value::as_array)
            .and_then(|arr| arr.first())
            .and_then(|c| c.get("delta"))
        else {
            continue;
        };

        if let Some(tcs) = delta.get("tool_calls").and_then(Value::as_array) {
            for tc in tcs {
                let idx = tc.get("index").and_then(Value::as_u64).unwrap_or(0) as usize;
                let entry = tc_acc
                    .entry(idx)
                    .or_insert_with(|| (String::new(), String::new(), String::new()));
                if let Some(id) = tc.get("id").and_then(Value::as_str) {
                    if !id.is_empty() {
                        entry.0 = id.to_string();
                    }
                }
                if let Some(func) = tc.get("function") {
                    if let Some(name) = func.get("name").and_then(Value::as_str) {
                        entry.1.push_str(name);
                    }
                    if let Some(args) = func.get("arguments").and_then(Value::as_str) {
                        entry.2.push_str(args);
                    }
                }
            }
        }

        if let Some(piece) = delta.get("content").and_then(Value::as_str) {
            if !piece.is_empty() {
                text.push_str(piece);
                if tc_acc.is_empty() {
                    if let Some(cb) = on_delta {
                        cb(&text);
                    }
                }
            }
        }
    }

    let tool_calls = tc_acc
        .into_iter()
        .filter(|(_, (_, name, _))| !name.is_empty())
        .map(|(idx, (id, name, raw_args))| {
            let input = serde_json::from_str::<Value>(&raw_args)
                .unwrap_or_else(|_| json!({ "command": raw_args }));
            ToolCall {
                id: if id.is_empty() {
                    format!("call_{idx}")
                } else {
                    id
                },
                name,
                raw_arguments: raw_args,
                input,
            }
        })
        .collect();

    Ok(OpenAiStepOutput {
        text,
        tool_calls,
        served_model,
    })
}

fn parse_openai_json(
    resp: &Value,
    on_delta: Option<StreamCallback<'_>>,
) -> Result<OpenAiStepOutput> {
    let served_model = resp
        .get("model")
        .and_then(Value::as_str)
        .map(str::to_string);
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
    if tool_calls.is_empty() && !text.is_empty() {
        if let Some(cb) = on_delta {
            cb(&text);
        }
    }
    Ok(OpenAiStepOutput {
        text,
        tool_calls,
        served_model,
    })
}

fn read_anthropic_response(
    resp: ureq::Response,
    on_delta: Option<StreamCallback<'_>>,
) -> Result<AnthropicStepOutput> {
    if !is_sse_response(&resp) {
        let text = resp
            .into_string()
            .map_err(|err| Error::io("reading Anthropic JSON response", err))?;
        let val: Value = serde_json::from_str(&text)?;
        return parse_anthropic_json(&val, on_delta);
    }

    enum BlockAcc {
        Text(String),
        Tool {
            id: String,
            name: String,
            json_buf: String,
        },
        Ignored,
    }

    let mut reader = BufReader::new(resp.into_reader());
    let mut served_model: Option<String> = None;
    let mut blocks: BTreeMap<usize, BlockAcc> = BTreeMap::new();
    let mut cumulative_text = String::new();
    let mut saw_tool = false;
    let mut line = String::new();

    loop {
        line.clear();
        let n = reader
            .read_line(&mut line)
            .map_err(|err| Error::io("reading Anthropic SSE stream", err))?;
        if n == 0 {
            break;
        }
        let trimmed = line.trim();
        let Some(data) = trimmed.strip_prefix("data:") else {
            continue;
        };
        let data = data.trim();
        if data.is_empty() {
            continue;
        }
        let Ok(ev) = serde_json::from_str::<Value>(data) else {
            continue;
        };
        match ev.get("type").and_then(Value::as_str) {
            Some("error") => {
                let detail = ev.get("error").unwrap_or(&ev).to_string();
                return Err(Error::msg(format!(
                    "Anthropic stream error: {}",
                    truncate_chars(&detail, 320)
                )));
            }
            Some("message_start") => {
                if let Some(m) = ev
                    .get("message")
                    .and_then(|m| m.get("model"))
                    .and_then(Value::as_str)
                {
                    served_model = Some(m.to_string());
                }
            }
            Some("content_block_start") => {
                let idx = ev.get("index").and_then(Value::as_u64).unwrap_or(0) as usize;
                let cb = ev.get("content_block");
                let acc = match cb.and_then(|b| b.get("type")).and_then(Value::as_str) {
                    Some("text") => {
                        let init = cb
                            .and_then(|b| b.get("text"))
                            .and_then(Value::as_str)
                            .unwrap_or("")
                            .to_string();
                        if !init.is_empty() {
                            cumulative_text.push_str(&init);
                            if !saw_tool {
                                if let Some(f) = on_delta {
                                    f(&cumulative_text);
                                }
                            }
                        }
                        BlockAcc::Text(init)
                    }
                    Some("tool_use") => {
                        saw_tool = true;
                        let id = cb
                            .and_then(|b| b.get("id"))
                            .and_then(Value::as_str)
                            .unwrap_or("toolu")
                            .to_string();
                        let name = cb
                            .and_then(|b| b.get("name"))
                            .and_then(Value::as_str)
                            .unwrap_or("")
                            .to_string();
                        BlockAcc::Tool {
                            id,
                            name,
                            json_buf: String::new(),
                        }
                    }
                    _ => BlockAcc::Ignored,
                };
                blocks.insert(idx, acc);
            }
            Some("content_block_delta") => {
                let idx = ev.get("index").and_then(Value::as_u64).unwrap_or(0) as usize;
                let Some(delta) = ev.get("delta") else {
                    continue;
                };
                if let Some(acc) = blocks.get_mut(&idx) {
                    match (acc, delta.get("type").and_then(Value::as_str)) {
                        (BlockAcc::Text(buf), Some("text_delta")) => {
                            if let Some(piece) = delta.get("text").and_then(Value::as_str) {
                                buf.push_str(piece);
                                cumulative_text.push_str(piece);
                                if !saw_tool {
                                    if let Some(f) = on_delta {
                                        f(&cumulative_text);
                                    }
                                }
                            }
                        }
                        (BlockAcc::Tool { json_buf, .. }, Some("input_json_delta")) => {
                            if let Some(piece) = delta.get("partial_json").and_then(Value::as_str) {
                                json_buf.push_str(piece);
                            }
                        }
                        _ => {}
                    }
                }
            }
            _ => {}
        }
    }

    let mut assistant_blocks = Vec::new();
    let mut tool_calls = Vec::new();
    for (_, acc) in blocks {
        match acc {
            BlockAcc::Text(t) => {
                if !t.is_empty() {
                    assistant_blocks.push(json!({ "type": "text", "text": t }));
                }
            }
            BlockAcc::Tool { id, name, json_buf } => {
                let input: Value = if json_buf.trim().is_empty() {
                    json!({})
                } else {
                    serde_json::from_str(&json_buf)
                        .unwrap_or_else(|_| json!({ "command": json_buf }))
                };
                assistant_blocks.push(json!({
                    "type": "tool_use",
                    "id": id,
                    "name": name,
                    "input": input,
                }));
                tool_calls.push(ToolCall {
                    id,
                    name,
                    raw_arguments: json_buf,
                    input,
                });
            }
            BlockAcc::Ignored => {}
        }
    }

    Ok(AnthropicStepOutput {
        text: cumulative_text,
        tool_calls,
        assistant_blocks,
        served_model,
    })
}

fn parse_anthropic_json(
    resp: &Value,
    on_delta: Option<StreamCallback<'_>>,
) -> Result<AnthropicStepOutput> {
    let served_model = resp
        .get("model")
        .and_then(Value::as_str)
        .map(str::to_string);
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
    let mut assistant_blocks = Vec::new();
    for blk in blocks {
        match blk.get("type").and_then(Value::as_str) {
            Some("text") => {
                if let Some(t) = blk.get("text").and_then(Value::as_str) {
                    text_parts.push(t);
                }
                assistant_blocks.push(blk.clone());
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
                let raw_arguments = serde_json::to_string(&input).unwrap_or_default();
                tool_calls.push(ToolCall {
                    id,
                    name,
                    raw_arguments,
                    input,
                });
                assistant_blocks.push(blk.clone());
            }
            _ => {}
        }
    }
    let text = text_parts.join("");
    if tool_calls.is_empty() && !text.is_empty() {
        if let Some(cb) = on_delta {
            cb(&text);
        }
    }
    Ok(AnthropicStepOutput {
        text,
        tool_calls,
        assistant_blocks,
        served_model,
    })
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
            let (raw_arguments, input) = match raw_args {
                Some(Value::String(s)) => (
                    s.clone(),
                    serde_json::from_str::<Value>(s).unwrap_or_else(|_| json!({ "command": s })),
                ),
                Some(v @ Value::Object(_)) => {
                    (serde_json::to_string(v).unwrap_or_default(), v.clone())
                }
                _ => ("{}".to_string(), json!({})),
            };
            Some(ToolCall {
                id,
                name,
                raw_arguments,
                input,
            })
        })
        .collect()
}

// ---------------------------------------------------------------------------
// Parallel tool execution + in-process `agent ctl` fast-path
// ---------------------------------------------------------------------------

fn execute_tool_calls_parallel(
    calls: &[ToolCall],
    req: &TurnRequest<'_>,
    layout: &Layout,
) -> Vec<String> {
    if calls.len() == 1 {
        return vec![execute_one_tool(&calls[0], req, layout)];
    }
    thread::scope(|scope| {
        let handles: Vec<_> = calls
            .iter()
            .map(|call| scope.spawn(move || execute_one_tool(call, req, layout)))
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

fn execute_one_tool(call: &ToolCall, req: &TurnRequest<'_>, layout: &Layout) -> String {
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
    let timeout = Duration::from_secs(timeout_secs);

    // Fast-path: pure single `agent ctl <args...>` command without shell metacharacters.
    if let Some(ctl_args) = try_parse_pure_ctl_command(command) {
        let agent_addr = req
            .env
            .iter()
            .find(|(k, _)| k == "AGENT_ADDR")
            .map(|(_, v)| v.as_str());
        match dispatch_ctl(layout, &ctl_args, agent_addr) {
            Ok(CtlDispatch::InProcess(out)) => {
                return format!("exit_code: 0\n{out}\n");
            }
            Ok(CtlDispatch::Plugin { program, args }) => {
                return run_direct_program(
                    &program,
                    &args,
                    req.workdir,
                    req.env,
                    timeout,
                    &layout.sessions_dir(),
                );
            }
            Err(err) => {
                return format!("exit_code: 1\nstderr:\nagent: {err}\n");
            }
        }
    }

    run_direct_program(
        Path::new("sh"),
        &["-c".to_string(), command.to_string()],
        req.workdir,
        req.env,
        timeout,
        &layout.sessions_dir(),
    )
}

/// If `cmd` is a single simple `agent ctl ...` invocation with zero shell metacharacters
/// (`|`, `&`, `;`, `<`, `>`, `(`, `)`, `` ` ``, `$`, `\n`), return the parsed `ctl` arguments.
fn try_parse_pure_ctl_command(cmd: &str) -> Option<Vec<String>> {
    let trimmed = cmd.trim();
    if trimmed.is_empty() || trimmed.contains('\n') {
        return None;
    }
    let tokens = split_simple_shell_words(trimmed)?;
    if tokens.len() < 3 {
        return None;
    }
    let bin = tokens[0].as_str();
    if (bin == "agent" || bin == "./agent" || bin.ends_with("/agent")) && tokens[1] == "ctl" {
        return Some(tokens[2..].to_vec());
    }
    None
}

fn split_simple_shell_words(input: &str) -> Option<Vec<String>> {
    let mut words = Vec::new();
    let mut cur = String::new();
    let mut in_word = false;
    let mut quote: Option<char> = None;
    let mut chars = input.chars().peekable();

    while let Some(ch) = chars.next() {
        match quote {
            Some('\'') => {
                if ch == '\'' {
                    quote = None;
                } else {
                    cur.push(ch);
                }
            }
            Some('"') => match ch {
                '"' => quote = None,
                '$' | '`' => return None,
                '\\' => {
                    let next = chars.next()?;
                    cur.push(next);
                }
                _ => cur.push(ch),
            },
            Some(_) => return None,
            None => match ch {
                ' ' | '\t' => {
                    if in_word {
                        words.push(std::mem::take(&mut cur));
                        in_word = false;
                    }
                }
                '\'' | '"' => {
                    quote = Some(ch);
                    in_word = true;
                }
                '\\' => {
                    let next = chars.next()?;
                    cur.push(next);
                    in_word = true;
                }
                '|' | '&' | ';' | '<' | '>' | '(' | ')' | '`' | '$' | '*' | '?' | '[' | '~' => {
                    return None;
                }
                _ => {
                    cur.push(ch);
                    in_word = true;
                }
            },
        }
    }
    if quote.is_some() {
        return None;
    }
    if in_word {
        words.push(cur);
    }
    Some(words)
}

fn run_direct_program(
    program: &Path,
    args: &[String],
    workdir: &Path,
    env: &[(String, String)],
    timeout: Duration,
    sessions_dir: &Path,
) -> String {
    let mut cmd = Command::new(program);
    cmd.args(args)
        .current_dir(workdir)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    for (k, v) in env {
        cmd.env(k, v);
    }

    let mut child = match cmd.spawn() {
        Ok(c) => c,
        Err(err) => {
            return format!(
                "exit_code: 127\nerror spawning {}: {err}",
                program.display()
            )
        }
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

fn truncate_chars(s: &str, max_bytes: usize) -> &str {
    if s.len() <= max_bytes {
        return s;
    }
    &s[..s.floor_char_boundary(max_bytes)]
}

#[cfg(test)]
mod tests {
    use super::*;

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
            max_history_msgs: 20,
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

        // Trimming to 4 msgs must skip the orphaned tool_result user message and start cleanly at turn 2.
        trim_history(&mut msgs, 4, ApiProtocol::Anthropic);
        assert_eq!(msgs.len(), 2);
        assert_eq!(msgs[0]["content"][0]["text"], "turn 2");

        // OpenAI trim must also never start on an assistant or tool message.
        let mut oa = vec![
            json!({ "role": "user", "content": "u1" }),
            json!({ "role": "assistant", "content": null, "tool_calls": [{ "id": "c1" }] }),
            json!({ "role": "tool", "tool_call_id": "c1", "content": "out" }),
            json!({ "role": "assistant", "content": "a1" }),
            json!({ "role": "user", "content": "u2" }),
            json!({ "role": "assistant", "content": "a2" }),
        ];
        trim_history(&mut oa, 4, ApiProtocol::OpenAi);
        assert_eq!(oa.len(), 2);
        assert_eq!(oa[0]["role"], "user");
        assert_eq!(oa[0]["content"], "u2");
    }
}
