//! OpenAI & Anthropic SSE streaming and JSON wire-response parsers.
//!
//! Supports incremental text callbacks (`on_delta`) AND speculative mid-stream tool-call
//! notifications (`on_tool_ready`) so parallel tool calls start executing as soon as their
//! JSON arguments complete — overlapping tool execution with remaining LLM generation.

use crate::api_engine::tools::truncate_chars;
use crate::engine::StreamCallback;
use crate::error::{Error, Result};
use serde_json::{json, Value};
use std::collections::{BTreeMap, HashSet};
use std::io::{BufRead, BufReader};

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
    pub(super) input_tokens: u64,
    pub(super) output_tokens: u64,
    pub(super) cache_read_tokens: u64,
    pub(super) cache_write_tokens: u64,
}

impl StepUsage {
    fn merge_openai(&mut self, u: &Value) {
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
            .or_else(|| u.get("cached_tokens"))
            .and_then(Value::as_u64)
        {
            self.cache_read_tokens = n;
        }
    }

    fn merge_anthropic(&mut self, u: &Value) {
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

/// Output of one OpenAI Chat Completions step.
pub(super) struct OpenAiStepOutput {
    pub(super) text: String,
    pub(super) tool_calls: Vec<ToolCall>,
    pub(super) served_model: Option<String>,
    pub(super) usage: StepUsage,
}

/// Output of one Anthropic Messages step.
pub(super) struct AnthropicStepOutput {
    pub(super) text: String,
    pub(super) tool_calls: Vec<ToolCall>,
    pub(super) assistant_blocks: Vec<Value>,
    pub(super) served_model: Option<String>,
    pub(super) usage: StepUsage,
}

/// Callback invoked as soon as tool call `idx` has complete, valid arguments mid-stream.
pub(super) type ToolReadyCallback<'a> = &'a mut dyn FnMut(usize, ToolCall);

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

/// Read an OpenAI Chat Completions SSE stream (or fall back cleanly to JSON).
pub(super) fn read_openai_response(
    resp: ureq::Response,
    on_delta: Option<StreamCallback<'_>>,
    mut on_tool_ready: Option<ToolReadyCallback<'_>>,
) -> Result<OpenAiStepOutput> {
    if !is_sse_response(&resp) {
        let text = resp
            .into_string()
            .map_err(|err| Error::io("reading OpenAI JSON response", err))?;
        let val: Value = serde_json::from_str(&text)?;
        return parse_openai_json(&val, on_delta);
    }

    let mut reader = BufReader::with_capacity(16 * 1024, resp.into_reader());
    let mut text = String::new();
    let mut served_model: Option<String> = None;
    let mut usage = StepUsage::default();
    // Map tool call stream index -> (id, name, arguments_buf)
    let mut tc_acc: BTreeMap<usize, (String, String, String)> = BTreeMap::new();
    let mut dispatched: HashSet<usize> = HashSet::new();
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

        if let Some(delta) = choice.get("delta") {
            if let Some(tcs) = delta.get("tool_calls").and_then(Value::as_array) {
                for tc in tcs {
                    let idx = tc.get("index").and_then(Value::as_u64).unwrap_or(0) as usize;
                    // When a higher tool index begins streaming, any earlier index whose JSON object
                    // is already complete can be dispatched immediately in parallel with generation.
                    if let Some(ref mut ready_cb) = on_tool_ready {
                        let ready_prev: Vec<usize> = tc_acc
                            .keys()
                            .copied()
                            .filter(|&prev| prev < idx && !dispatched.contains(&prev))
                            .collect();
                        for prev in ready_prev {
                            if let Some((pid, pname, pargs)) = tc_acc.get(&prev) {
                                if !pname.is_empty() && !pargs.trim().is_empty() {
                                    let (input, parse_error) = parse_tool_json_args(pargs);
                                    if parse_error.is_none() {
                                        dispatched.insert(prev);
                                        ready_cb(
                                            prev,
                                            ToolCall {
                                                id: if pid.is_empty() {
                                                    format!("call_{prev}")
                                                } else {
                                                    pid.clone()
                                                },
                                                name: pname.clone(),
                                                raw_arguments: pargs.clone(),
                                                input,
                                                parse_error: None,
                                            },
                                        );
                                    }
                                }
                            }
                        }
                    }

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

    let tool_calls = tc_acc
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

    Ok(OpenAiStepOutput {
        text,
        tool_calls,
        served_model,
        usage,
    })
}

fn parse_openai_json(
    resp: &Value,
    on_delta: Option<StreamCallback<'_>>,
) -> Result<OpenAiStepOutput> {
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
    let mut usage = StepUsage::default();
    if let Some(u) = resp.get("usage").filter(|v| v.is_object()) {
        usage.merge_openai(u);
    }
    Ok(OpenAiStepOutput {
        text,
        tool_calls,
        served_model,
        usage,
    })
}

/// Read an Anthropic Messages SSE stream (or fall back cleanly to JSON).
pub(super) fn read_anthropic_response(
    resp: ureq::Response,
    on_delta: Option<StreamCallback<'_>>,
    mut on_tool_ready: Option<ToolReadyCallback<'_>>,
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
            tool_seq: usize,
            id: String,
            name: String,
            json_buf: String,
            dispatched: bool,
        },
        Ignored,
    }

    let mut reader = BufReader::with_capacity(16 * 1024, resp.into_reader());
    let mut served_model: Option<String> = None;
    let mut usage = StepUsage::default();
    let mut blocks: BTreeMap<usize, BlockAcc> = BTreeMap::new();
    let mut cumulative_text = String::new();
    let mut next_tool_seq = 0usize;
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
                if let Some(u) = ev.get("usage").filter(|v| v.is_object()) {
                    usage.merge_anthropic(u);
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
                        let tool_seq = next_tool_seq;
                        next_tool_seq += 1;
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
                            tool_seq,
                            id,
                            name,
                            json_buf: String::new(),
                            dispatched: false,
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
            Some("content_block_stop") => {
                let idx = ev.get("index").and_then(Value::as_u64).unwrap_or(0) as usize;
                if let Some(ref mut ready_cb) = on_tool_ready {
                    if let Some(BlockAcc::Tool {
                        tool_seq,
                        id,
                        name,
                        json_buf,
                        dispatched,
                    }) = blocks.get_mut(&idx)
                    {
                        if !*dispatched && !name.is_empty() {
                            *dispatched = true;
                            let (input, parse_error) = parse_tool_json_args(json_buf);
                            ready_cb(
                                *tool_seq,
                                ToolCall {
                                    id: id.clone(),
                                    name: name.clone(),
                                    raw_arguments: json_buf.clone(),
                                    input,
                                    parse_error,
                                },
                            );
                        }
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
            BlockAcc::Tool {
                id, name, json_buf, ..
            } => {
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

    Ok(AnthropicStepOutput {
        text: cumulative_text,
        tool_calls,
        assistant_blocks,
        served_model,
        usage,
    })
}

fn parse_anthropic_json(
    resp: &Value,
    on_delta: Option<StreamCallback<'_>>,
) -> Result<AnthropicStepOutput> {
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
    let mut usage = StepUsage::default();
    if let Some(u) = resp.get("usage").filter(|v| v.is_object()) {
        usage.merge_anthropic(u);
    }
    Ok(AnthropicStepOutput {
        text,
        tool_calls,
        assistant_blocks,
        served_model,
        usage,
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
