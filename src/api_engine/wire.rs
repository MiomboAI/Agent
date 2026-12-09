//! Protocol codecs for OpenAI Chat Completions and Anthropic Messages (SSE & JSON).
//!
//! Normalizes both wire protocols into a single [`StepOutput`] stream event contract:
//! - Captures OpenAI `reasoning_content` / `reasoning` for turn-scoped interleaved thinking
//! - Rejects premature SSE EOF (`StopReason::PrematureEof`) instead of accepting truncated replies
//! - Tracks explicit `finish_reason` / `stop_reason` (`MaxTokens`, `Refusal`, `ToolUse`, `EndTurn`)
//! - Preserves exact provider token-accounting semantics ([`TokenAccounting::Inclusive`] vs
//!   [`TokenAccounting::Exclusive`]) so prompt-cache hit rates are never double-counted
//! - Emits single-source tool schemas and pure, side-effect-free response parsing

use crate::api_engine::tools::{truncate_chars, ToolOutput};
use crate::api_engine::{ApiConfig, ApiProtocol};
use crate::engine::StreamCallback;
use crate::error::{Error, Result};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::io::{BufRead, BufReader};
use std::sync::OnceLock;

/// Whether a provider's reported `input_tokens` already includes `cache_read_tokens`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum TokenAccounting {
    /// OpenAI / Fireworks / DeepSeek / Moonshot: `prompt_tokens` includes `cached_tokens`.
    #[default]
    Inclusive,
    /// Anthropic Messages: `input_tokens` excludes `cache_read_input_tokens` and
    /// `cache_creation_input_tokens`.
    Exclusive,
}

impl From<ApiProtocol> for TokenAccounting {
    fn from(protocol: ApiProtocol) -> Self {
        match protocol {
            ApiProtocol::OpenAi => Self::Inclusive,
            ApiProtocol::Anthropic => Self::Exclusive,
        }
    }
}

/// Terminal stop status of a single model step.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum StopReason {
    /// Normal assistant completion without further tool calls.
    EndTurn,
    /// Assistant requested one or more tool calls.
    ToolUse,
    /// Response hit `max_tokens` / `length` cap.
    MaxTokens,
    /// Provider safety classifier refused the response.
    Refusal,
    /// Stream reached EOF without a protocol terminal marker (`[DONE]`, `finish_reason`, or `message_stop`).
    PrematureEof,
}

/// Parsed tool invocation emitted by either OpenAI or Anthropic.
#[derive(Debug, Clone)]
pub(super) struct ToolCall {
    pub(super) id: String,
    pub(super) name: String,
    pub(super) raw_arguments: String,
    pub(super) input: Value,
    /// Present when the model emitted malformed JSON arguments (prevents executing broken fragments).
    pub(super) parse_error: Option<String>,
}

/// Token & prompt-cache telemetry extracted from one LLM API step.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(super) struct StepUsage {
    pub(super) accounting: TokenAccounting,
    pub(super) observed: bool,
    pub(super) input_tokens: u64,
    pub(super) output_tokens: u64,
    pub(super) cache_read_tokens: u64,
    pub(super) cache_write_tokens: u64,
    pub(super) reasoning_tokens: u64,
}

impl StepUsage {
    /// Total prompt tokens presented to the model for this step (inclusive of cached reads/writes).
    #[must_use]
    pub(super) fn context_tokens(&self) -> u64 {
        match self.accounting {
            TokenAccounting::Inclusive => self.input_tokens,
            TokenAccounting::Exclusive => self
                .input_tokens
                .saturating_add(self.cache_read_tokens)
                .saturating_add(self.cache_write_tokens),
        }
    }

    fn merge_openai(&mut self, u: &Value) {
        self.accounting = TokenAccounting::Inclusive;
        self.observed = true;
        if let Some(n) = u
            .get("prompt_tokens")
            .or_else(|| u.get("input_tokens"))
            .and_then(Value::as_u64)
        {
            self.input_tokens = n;
        }
        if let Some(n) = u
            .get("completion_tokens")
            .or_else(|| u.get("output_tokens"))
            .and_then(Value::as_u64)
        {
            self.output_tokens = n;
        }
        if let Some(n) = u
            .get("prompt_tokens_details")
            .and_then(|d| d.get("cached_tokens"))
            .or_else(|| u.get("prompt_cache_hit_tokens"))
            .or_else(|| u.get("cached_tokens"))
            .and_then(Value::as_u64)
        {
            self.cache_read_tokens = n;
        }
        if let Some(n) = u
            .get("prompt_tokens_details")
            .and_then(|d| d.get("cache_write_tokens"))
            .or_else(|| u.get("cache_write_tokens"))
            .and_then(Value::as_u64)
        {
            self.cache_write_tokens = n;
        }
        if let Some(n) = u
            .get("completion_tokens_details")
            .and_then(|d| d.get("reasoning_tokens"))
            .and_then(Value::as_u64)
        {
            self.reasoning_tokens = n;
        }
    }

    fn merge_anthropic(&mut self, u: &Value) {
        self.accounting = TokenAccounting::Exclusive;
        self.observed = true;
        if let Some(n) = u.get("input_tokens").and_then(Value::as_u64) {
            self.input_tokens = n;
        }
        if let Some(n) = u.get("output_tokens").and_then(Value::as_u64) {
            self.output_tokens = n;
        }
        if let Some(n) = u.get("cache_read_input_tokens").and_then(Value::as_u64) {
            self.cache_read_tokens = n;
        }
        if let Some(n) = u.get("cache_creation_input_tokens").and_then(Value::as_u64) {
            self.cache_write_tokens = n;
        }
    }
}

/// Normalized output of one model step across both OpenAI Chat and Anthropic Messages.
pub(super) struct StepOutput {
    pub(super) text: String,
    pub(super) tool_calls: Vec<ToolCall>,
    pub(super) assistant_message: Value,
    pub(super) served_model: Option<String>,
    pub(super) usage: StepUsage,
    pub(super) stop_reason: StopReason,
}

struct ToolSpec {
    name: &'static str,
    description: &'static str,
    parameters: fn() -> Value,
}

const TOOL_SPECS: &[ToolSpec] = &[
    ToolSpec {
        name: "bash",
        description: "Run a bash -c command in the workspace (also runs `agent ctl`). Chain inspect/edit/verify steps into one command; emit parallel calls for independent commands; detach long background jobs with `nohup CMD > LOG 2>&1 </dev/null &`.",
        parameters: || {
            json!({
                "type": "object",
                "properties": {
                    "command": { "type": "string", "description": "Shell command" },
                    "timeout_secs": { "type": "integer", "description": "Optional timeout in seconds (default 60)" }
                },
                "required": ["command"]
            })
        },
    },
    ToolSpec {
        name: "view_image",
        description: "Visually inspect a local image file (PNG, JPEG, WebP, or GIF; max 4 MiB).",
        parameters: || {
            json!({
                "type": "object",
                "properties": {
                    "path": { "type": "string", "description": "Path to the image file" }
                },
                "required": ["path"]
            })
        },
    },
];

pub(super) fn openai_tools_schema() -> &'static Value {
    static TOOLS: OnceLock<Value> = OnceLock::new();
    TOOLS.get_or_init(|| {
        Value::Array(
            TOOL_SPECS
                .iter()
                .map(|spec| {
                    json!({
                        "type": "function",
                        "function": {
                            "name": spec.name,
                            "description": spec.description,
                            "parameters": (spec.parameters)(),
                        }
                    })
                })
                .collect(),
        )
    })
}

pub(super) fn anthropic_tools_schema() -> &'static Value {
    static TOOLS: OnceLock<Value> = OnceLock::new();
    TOOLS.get_or_init(|| {
        let last_idx = TOOL_SPECS.len().saturating_sub(1);
        Value::Array(
            TOOL_SPECS
                .iter()
                .enumerate()
                .map(|(i, spec)| {
                    let mut obj = json!({
                        "name": spec.name,
                        "description": spec.description,
                        "input_schema": (spec.parameters)(),
                    });
                    if i == last_idx {
                        if let Some(map) = obj.as_object_mut() {
                            map.insert("cache_control".into(), json!({ "type": "ephemeral" }));
                        }
                    }
                    obj
                })
                .collect(),
        )
    })
}

/// Request build flags for [`build_request_body`].
#[derive(Debug, Clone, Copy)]
pub(super) struct RequestOptions {
    pub(super) allow_tools: bool,
    pub(super) include_stream_usage: bool,
    /// Index in `messages` where the current user turn starts.
    pub(super) active_turn_start: usize,
    /// Echo `reasoning_content` for assistant messages in the active turn (auto-downgraded on HTTP 400).
    pub(super) send_active_reasoning: bool,
    /// Include multimodal image blocks (auto-downgraded to text stubs on HTTP 400).
    pub(super) send_images: bool,
}

/// Build the wire JSON body for either OpenAI Chat Completions or Anthropic Messages.
pub(super) fn build_request_body(
    cfg: &ApiConfig,
    system: Option<&str>,
    messages: &[Value],
    opts: RequestOptions,
) -> Value {
    match cfg.protocol {
        ApiProtocol::OpenAi => {
            let mut api_messages = Vec::with_capacity(messages.len() + 1);
            if let Some(sys) = system.filter(|s| !s.trim().is_empty()) {
                api_messages.push(json!({ "role": "system", "content": sys }));
            }
            for (idx, msg) in messages.iter().enumerate() {
                let keep_reasoning = opts.send_active_reasoning && idx >= opts.active_turn_start;
                let wire = prepare_openai_wire_message(msg, keep_reasoning);
                api_messages.push(if opts.send_images {
                    wire
                } else {
                    strip_images_in_value(&wire)
                });
            }
            let mut body = json!({
                "model": cfg.model,
                "messages": api_messages,
                "stream": true,
            });
            if let Some(obj) = body.as_object_mut() {
                if let Some(max_tok) = cfg.max_tokens {
                    obj.insert("max_tokens".into(), json!(max_tok));
                }
                if opts.allow_tools {
                    obj.insert("tools".into(), openai_tools_schema().clone());
                    obj.insert("tool_choice".into(), json!("auto"));
                }
                if opts.include_stream_usage {
                    obj.insert("stream_options".into(), json!({ "include_usage": true }));
                }
                if let Some(ref eff) = cfg.effort {
                    obj.insert("reasoning_effort".into(), json!(eff));
                }
            }
            body
        }
        ApiProtocol::Anthropic => {
            let wire_messages: Vec<Value> = if opts.send_images {
                messages.to_vec()
            } else {
                messages.iter().map(strip_images_in_value).collect()
            };
            let cached_messages = with_anthropic_cache_breakpoint(&wire_messages);
            let mut body = json!({
                "model": cfg.model,
                "max_tokens": cfg.max_tokens.unwrap_or(super::DEFAULT_ANTHROPIC_MAX_TOKENS),
                "messages": cached_messages,
                "stream": true,
            });
            if let Some(obj) = body.as_object_mut() {
                if opts.allow_tools {
                    obj.insert("tools".into(), anthropic_tools_schema().clone());
                }
                if let Some(sys) = system.filter(|s| !s.trim().is_empty()) {
                    obj.insert(
                        "system".into(),
                        json!([{
                            "type": "text",
                            "text": sys,
                            "cache_control": { "type": "ephemeral" },
                        }]),
                    );
                }
                if let Some(ref eff) = cfg.effort {
                    obj.insert("output_config".into(), json!({ "effort": eff }));
                }
            }
            body
        }
    }
}

/// True when any message in `messages` contains a multimodal image block (`image_url` or `image`).
pub(super) fn messages_contain_images(messages: &[Value]) -> bool {
    messages.iter().any(value_contains_image)
}

fn value_contains_image(val: &Value) -> bool {
    match val {
        Value::Object(map) => {
            matches!(
                map.get("type").and_then(Value::as_str),
                Some("image_url" | "image")
            ) || map.values().any(value_contains_image)
        }
        Value::Array(arr) => arr.iter().any(value_contains_image),
        _ => false,
    }
}

fn strip_images_in_value(val: &Value) -> Value {
    match val {
        Value::Object(map) => {
            if matches!(
                map.get("type").and_then(Value::as_str),
                Some("image_url" | "image")
            ) {
                return json!({
                    "type": "text",
                    "text": "[image omitted: model/endpoint does not support vision]",
                });
            }
            let mut out = serde_json::Map::with_capacity(map.len());
            for (k, v) in map {
                out.insert(k.clone(), strip_images_in_value(v));
            }
            Value::Object(out)
        }
        Value::Array(arr) => Value::Array(arr.iter().map(strip_images_in_value).collect()),
        _ => val.clone(),
    }
}

/// Prepare one OpenAI history message for the wire: normalize `content: null` on tool-call
/// assistant messages to `""` and strip `reasoning_content` on completed prior turns.
fn prepare_openai_wire_message(msg: &Value, keep_reasoning: bool) -> Value {
    if msg.get("role").and_then(Value::as_str) != Some("assistant") {
        return msg.clone();
    }
    let Some(obj) = msg.as_object() else {
        return msg.clone();
    };
    let mut out = obj.clone();
    if out.get("content").is_some_and(Value::is_null) {
        out.insert("content".into(), json!(""));
    }
    if !keep_reasoning {
        out.remove("reasoning_content");
        out.remove("reasoning");
        out.remove("reasoning_details");
    }
    Value::Object(out)
}

/// Encode a plain user message in protocol-native format.
pub(super) fn encode_user_message(protocol: ApiProtocol, text: &str) -> Value {
    match protocol {
        ApiProtocol::OpenAi => json!({ "role": "user", "content": text }),
        ApiProtocol::Anthropic => json!({
            "role": "user",
            "content": [{ "type": "text", "text": text }],
        }),
    }
}

/// Append tool results (including multimodal image attachments and optional steer/note) to `messages`.
pub(super) fn append_tool_results(
    protocol: ApiProtocol,
    messages: &mut Vec<Value>,
    calls: &[ToolCall],
    outputs: Vec<ToolOutput>,
    steer: Option<String>,
    note: Option<String>,
) {
    match protocol {
        ApiProtocol::OpenAi => {
            let mut images = Vec::new();
            for (call, output) in calls.iter().zip(outputs) {
                messages.push(json!({
                    "role": "tool",
                    "tool_call_id": call.id,
                    "content": output.text,
                }));
                if let Some(img) = output.image {
                    images.push(img);
                }
            }
            if !images.is_empty() {
                let labels = images
                    .iter()
                    .map(|img| img.label.as_str())
                    .collect::<Vec<_>>()
                    .join(", ");
                let header = match note {
                    Some(n) => format!("[harness] attached image(s): {labels}\n{n}"),
                    None => format!("[harness] attached image(s): {labels}"),
                };
                let mut parts = Vec::with_capacity(images.len() + 1);
                parts.push(json!({ "type": "text", "text": header }));
                for img in images {
                    parts.push(json!({
                        "type": "image_url",
                        "image_url": {
                            "url": format!("data:{};base64,{}", img.media_type, img.data_b64),
                        }
                    }));
                }
                messages.push(json!({ "role": "user", "content": parts }));
            } else if let Some(n) = note {
                messages.push(json!({ "role": "user", "content": n }));
            }
            if let Some(s) = steer {
                messages.push(json!({ "role": "user", "content": s }));
            }
        }
        ApiProtocol::Anthropic => {
            let mut result_blocks: Vec<Value> = calls
                .iter()
                .zip(outputs)
                .map(|(call, output)| {
                    let content = match output.image {
                        Some(img) => json!([
                            { "type": "text", "text": output.text },
                            {
                                "type": "image",
                                "source": {
                                    "type": "base64",
                                    "media_type": img.media_type,
                                    "data": img.data_b64,
                                }
                            }
                        ]),
                        None => Value::String(output.text),
                    };
                    json!({
                        "type": "tool_result",
                        "tool_use_id": call.id,
                        "content": content,
                    })
                })
                .collect();
            if let Some(n) = note {
                result_blocks.push(json!({ "type": "text", "text": n }));
            }
            if let Some(s) = steer {
                result_blocks.push(json!({ "type": "text", "text": s }));
            }
            messages.push(json!({
                "role": "user",
                "content": result_blocks,
            }));
        }
    }
}

/// Append a steer message when no tool results are being attached (e.g. at step entry).
pub(super) fn append_steer_message(protocol: ApiProtocol, messages: &mut Vec<Value>, steer: &str) {
    match protocol {
        ApiProtocol::OpenAi => {
            messages.push(json!({ "role": "user", "content": steer }));
        }
        ApiProtocol::Anthropic => {
            // Merge into trailing user message if present to keep strict user/assistant alternation.
            if let Some(last) = messages.last_mut() {
                if last.get("role").and_then(Value::as_str) == Some("user") {
                    if let Some(blocks) = last.get_mut("content").and_then(Value::as_array_mut) {
                        blocks.push(json!({ "type": "text", "text": steer }));
                        return;
                    }
                }
            }
            messages.push(json!({
                "role": "user",
                "content": [{ "type": "text", "text": steer }],
            }));
        }
    }
}

/// Attach an ephemeral prompt-cache breakpoint to the last block of the latest user message
/// so Anthropic caches the full growing multi-turn & tool-loop prefix (without mutating stored history).
pub(super) fn with_anthropic_cache_breakpoint(messages: &[Value]) -> Vec<Value> {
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

/// Dispatch response parsing to the configured wire protocol.
pub(super) fn read_step_response(
    protocol: ApiProtocol,
    resp: ureq::Response,
    on_delta: Option<StreamCallback<'_>>,
) -> Result<StepOutput> {
    match protocol {
        ApiProtocol::OpenAi => read_openai_response(resp, on_delta),
        ApiProtocol::Anthropic => read_anthropic_response(resp, on_delta),
    }
}

fn is_sse_response(resp: &ureq::Response) -> bool {
    resp.content_type()
        .to_ascii_lowercase()
        .contains("text/event-stream")
}

fn parse_tool_json_args(raw: &str) -> (Value, Option<String>) {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return (json!({}), None);
    }
    match serde_json::from_str::<Value>(trimmed) {
        Ok(v @ Value::Object(_)) => (v, None),
        Ok(other) => (
            json!({}),
            Some(format!(
                "expected JSON object, got {}",
                truncate_chars(&other.to_string(), 120)
            )),
        ),
        Err(err) => (json!({}), Some(err.to_string())),
    }
}

fn build_openai_assistant_message(text: &str, reasoning: &str, tool_calls: &[ToolCall]) -> Value {
    let mut obj = serde_json::Map::new();
    obj.insert("role".into(), json!("assistant"));
    obj.insert("content".into(), json!(text));
    if !reasoning.is_empty() {
        obj.insert("reasoning_content".into(), json!(reasoning));
    }
    if !tool_calls.is_empty() {
        let raw_tool_calls: Vec<Value> = tool_calls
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
        obj.insert("tool_calls".into(), Value::Array(raw_tool_calls));
    }
    Value::Object(obj)
}

fn classify_openai_stop(
    saw_done: bool,
    finish_reason: Option<&str>,
    refused: bool,
    has_tools: bool,
) -> StopReason {
    if refused || finish_reason == Some("content_filter") {
        return StopReason::Refusal;
    }
    if finish_reason == Some("length") {
        return StopReason::MaxTokens;
    }
    if !saw_done && finish_reason.is_none() {
        return StopReason::PrematureEof;
    }
    if has_tools || finish_reason == Some("tool_calls") {
        StopReason::ToolUse
    } else {
        StopReason::EndTurn
    }
}

/// Read an OpenAI Chat Completions SSE stream (or fall back cleanly to JSON).
fn read_openai_response(
    resp: ureq::Response,
    on_delta: Option<StreamCallback<'_>>,
) -> Result<StepOutput> {
    if !is_sse_response(&resp) {
        let text = resp
            .into_string()
            .map_err(|err| Error::io("reading OpenAI JSON response", err))?;
        let val: Value = serde_json::from_str(&text)?;
        return parse_openai_json(&val, on_delta);
    }

    let mut reader = BufReader::with_capacity(16 * 1024, resp.into_reader());
    let mut text = String::new();
    let mut reasoning = String::new();
    let mut served_model: Option<String> = None;
    let mut usage = StepUsage {
        accounting: TokenAccounting::Inclusive,
        ..StepUsage::default()
    };
    let mut finish_reason: Option<String> = None;
    let mut saw_done = false;
    let mut refused = false;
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
        if data.is_empty() {
            continue;
        }
        if data == "[DONE]" {
            saw_done = true;
            break;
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
        if let Some(u) = chunk.get("usage").filter(|v| v.is_object()) {
            usage.merge_openai(u);
        }
        let Some(choice) = chunk
            .get("choices")
            .and_then(Value::as_array)
            .and_then(|arr| arr.first())
        else {
            continue;
        };
        if let Some(fr) = choice.get("finish_reason").and_then(Value::as_str) {
            if !fr.is_empty() {
                finish_reason = Some(fr.to_string());
            }
        }

        if let Some(delta) = choice.get("delta") {
            if delta
                .get("refusal")
                .and_then(Value::as_str)
                .is_some_and(|s| !s.is_empty())
            {
                refused = true;
            }
            if let Some(rc) = delta
                .get("reasoning_content")
                .or_else(|| delta.get("reasoning"))
                .and_then(Value::as_str)
            {
                if !rc.is_empty() {
                    reasoning.push_str(rc);
                }
            }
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
    }

    let tool_calls: Vec<ToolCall> = tc_acc
        .into_iter()
        .filter(|(_, (_, name, _))| !name.is_empty())
        .map(|(idx, (id, name, raw_args))| {
            let (input, parse_error) = parse_tool_json_args(&raw_args);
            ToolCall {
                id: if id.is_empty() {
                    format!("call_{idx}")
                } else {
                    id
                },
                name,
                raw_arguments: raw_args,
                input,
                parse_error,
            }
        })
        .collect();

    let stop_reason = classify_openai_stop(
        saw_done,
        finish_reason.as_deref(),
        refused,
        !tool_calls.is_empty(),
    );
    let assistant_message = build_openai_assistant_message(&text, &reasoning, &tool_calls);

    Ok(StepOutput {
        text,
        tool_calls,
        assistant_message,
        served_model,
        usage,
        stop_reason,
    })
}

fn parse_openai_json(resp: &Value, on_delta: Option<StreamCallback<'_>>) -> Result<StepOutput> {
    if let Some(err) = resp.get("error") {
        return Err(Error::msg(format!(
            "OpenAI error: {}",
            truncate_chars(&err.to_string(), 320)
        )));
    }
    let served_model = resp
        .get("model")
        .and_then(Value::as_str)
        .map(str::to_string);
    let choice = resp
        .get("choices")
        .and_then(Value::as_array)
        .and_then(|arr| arr.first())
        .ok_or_else(|| {
            Error::msg(format!(
                "missing choices[0] in OpenAI response: {}",
                truncate_chars(&resp.to_string(), 260)
            ))
        })?;
    let msg = choice.get("message").ok_or_else(|| {
        Error::msg(format!(
            "missing choices[0].message in OpenAI response: {}",
            truncate_chars(&resp.to_string(), 260)
        ))
    })?;
    let finish_reason = choice.get("finish_reason").and_then(Value::as_str);
    let refused = msg
        .get("refusal")
        .and_then(Value::as_str)
        .is_some_and(|s| !s.is_empty());
    let text = extract_openai_text(msg.get("content"));
    let reasoning = msg
        .get("reasoning_content")
        .or_else(|| msg.get("reasoning"))
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
    let tool_calls = parse_openai_tool_calls(msg.get("tool_calls"));
    if tool_calls.is_empty() && !text.is_empty() {
        if let Some(cb) = on_delta {
            cb(&text);
        }
    }
    let mut usage = StepUsage {
        accounting: TokenAccounting::Inclusive,
        ..StepUsage::default()
    };
    if let Some(u) = resp.get("usage").filter(|v| v.is_object()) {
        usage.merge_openai(u);
    }
    let stop_reason = classify_openai_stop(true, finish_reason, refused, !tool_calls.is_empty());
    let assistant_message = build_openai_assistant_message(&text, &reasoning, &tool_calls);
    Ok(StepOutput {
        text,
        tool_calls,
        assistant_message,
        served_model,
        usage,
        stop_reason,
    })
}

fn classify_anthropic_stop(
    saw_stop: bool,
    stop_reason: Option<&str>,
    has_tools: bool,
) -> StopReason {
    if stop_reason == Some("refusal") {
        return StopReason::Refusal;
    }
    if stop_reason == Some("max_tokens") {
        return StopReason::MaxTokens;
    }
    if !saw_stop && stop_reason.is_none() {
        return StopReason::PrematureEof;
    }
    if has_tools || stop_reason == Some("tool_use") {
        StopReason::ToolUse
    } else {
        StopReason::EndTurn
    }
}

/// Read an Anthropic Messages SSE stream (or fall back cleanly to JSON).
fn read_anthropic_response(
    resp: ureq::Response,
    on_delta: Option<StreamCallback<'_>>,
) -> Result<StepOutput> {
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

    let mut reader = BufReader::with_capacity(16 * 1024, resp.into_reader());
    let mut served_model: Option<String> = None;
    let mut usage = StepUsage {
        accounting: TokenAccounting::Exclusive,
        ..StepUsage::default()
    };
    let mut blocks: BTreeMap<usize, BlockAcc> = BTreeMap::new();
    let mut cumulative_text = String::new();
    let mut saw_tool = false;
    let mut saw_message_stop = false;
    let mut stop_reason_raw: Option<String> = None;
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
                if let Some(msg) = ev.get("message") {
                    if let Some(m) = msg.get("model").and_then(Value::as_str) {
                        served_model = Some(m.to_string());
                    }
                    if let Some(u) = msg.get("usage").filter(|v| v.is_object()) {
                        usage.merge_anthropic(u);
                    }
                }
            }
            Some("message_delta") => {
                if let Some(sr) = ev
                    .get("delta")
                    .and_then(|d| d.get("stop_reason"))
                    .and_then(Value::as_str)
                {
                    stop_reason_raw = Some(sr.to_string());
                }
                if let Some(u) = ev.get("usage").filter(|v| v.is_object()) {
                    usage.merge_anthropic(u);
                }
            }
            Some("message_stop") => {
                saw_message_stop = true;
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
                let (input, parse_error) = parse_tool_json_args(&json_buf);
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
                    parse_error,
                });
            }
            BlockAcc::Ignored => {}
        }
    }

    let stop_reason = classify_anthropic_stop(
        saw_message_stop,
        stop_reason_raw.as_deref(),
        !tool_calls.is_empty(),
    );
    let assistant_message = if assistant_blocks.is_empty() {
        json!({ "role": "assistant", "content": [{ "type": "text", "text": cumulative_text }] })
    } else {
        json!({ "role": "assistant", "content": assistant_blocks })
    };

    Ok(StepOutput {
        text: cumulative_text,
        tool_calls,
        assistant_message,
        served_model,
        usage,
        stop_reason,
    })
}

fn parse_anthropic_json(resp: &Value, on_delta: Option<StreamCallback<'_>>) -> Result<StepOutput> {
    if resp.get("type").and_then(Value::as_str) == Some("error") {
        let detail = resp.get("error").unwrap_or(resp).to_string();
        return Err(Error::msg(format!(
            "Anthropic error: {}",
            truncate_chars(&detail, 320)
        )));
    }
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
                    if !t.is_empty() {
                        text_parts.push(t);
                        assistant_blocks.push(blk.clone());
                    }
                }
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
                    parse_error: None,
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
    let mut usage = StepUsage {
        accounting: TokenAccounting::Exclusive,
        ..StepUsage::default()
    };
    if let Some(u) = resp.get("usage").filter(|v| v.is_object()) {
        usage.merge_anthropic(u);
    }
    let stop_reason_raw = resp.get("stop_reason").and_then(Value::as_str);
    let stop_reason = classify_anthropic_stop(true, stop_reason_raw, !tool_calls.is_empty());
    let assistant_message = if assistant_blocks.is_empty() {
        json!({ "role": "assistant", "content": [{ "type": "text", "text": text }] })
    } else {
        json!({ "role": "assistant", "content": assistant_blocks })
    };
    Ok(StepOutput {
        text,
        tool_calls,
        assistant_message,
        served_model,
        usage,
        stop_reason,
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
            let (raw_arguments, input, parse_error) = match raw_args {
                Some(Value::String(s)) => {
                    let (parsed, err) = parse_tool_json_args(s);
                    (s.clone(), parsed, err)
                }
                Some(v @ Value::Object(_)) => (
                    serde_json::to_string(v).unwrap_or_default(),
                    v.clone(),
                    None,
                ),
                _ => ("{}".to_string(), json!({}), None),
            };
            Some(ToolCall {
                id,
                name,
                raw_arguments,
                input,
                parse_error,
            })
        })
        .collect()
}
