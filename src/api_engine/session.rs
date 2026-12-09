//! Durable session persistence, bounded LRU cache, crash repair, and context budgeting.
//!
//! Owns every read/write to `state/sessions/<id>.json`:
//! - Synchronous atomic checkpoints per step so errors or crashes never discard completed tools
//! - Bounded LRU in-memory cache (`MAX_CACHED_SESSIONS`) preventing unbounded RSS growth
//! - Automatic unpaired tool-call repair on load (Freehand `NO_RESULT` pattern)
//! - Pre-request low-water-mark trimming (cuts to 70% budget once instead of shifting the prompt
//!   prefix on every turn and destroying KV prompt caching) with private `.archive.jsonl` archival
//! - Exact provider-aware token/cache telemetry ([`TokenAccounting::Inclusive`] vs
//!   [`TokenAccounting::Exclusive`])

use crate::api_engine::wire::{StepUsage, TokenAccounting};
use crate::api_engine::ApiProtocol;
use crate::store::{create_private_dirs, now_ms, write_json_atomic};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::{HashMap, HashSet, VecDeque};
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::os::unix::fs::OpenOptionsExt;
use std::path::PathBuf;
use std::sync::Mutex;

/// Maximum resident sessions retained in RAM (least-recently-used entries evict cleanly to disk).
const MAX_CACHED_SESSIONS: usize = 64;
/// Low-water-mark ratio applied when trimming saturated sessions so prompt caching stays warm
/// across subsequent turns instead of shifting the prefix on every single turn.
const TRIM_LOW_WATER_NUM: usize = 7;
const TRIM_LOW_WATER_DEN: usize = 10;
const NO_RESULT_STUB: &str =
    "[harness] this tool call has no result because the previous run stopped before it returned";

/// Cumulative and latest-turn token & prompt-cache telemetry persisted per session.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub(super) struct SessionUsage {
    #[serde(default)]
    pub(super) accounting: TokenAccounting,
    pub(super) turns: u64,
    pub(super) api_calls: u64,
    pub(super) input_tokens: u64,
    pub(super) output_tokens: u64,
    pub(super) cache_read_tokens: u64,
    pub(super) cache_write_tokens: u64,
    #[serde(default)]
    pub(super) reasoning_tokens: u64,
    pub(super) last_input_tokens: u64,
    pub(super) last_output_tokens: u64,
    pub(super) last_cache_read_tokens: u64,
    /// Prompt token count of the latest single API call (actual context window occupancy).
    #[serde(default)]
    pub(super) last_context_tokens: u64,
    pub(super) last_duration_ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) cache_hit_pct: Option<f64>,
}

impl SessionUsage {
    pub(super) fn record_step(&mut self, step: StepUsage) {
        self.api_calls += 1;
        if !step.observed {
            return;
        }
        self.accounting = step.accounting;
        self.input_tokens = self.input_tokens.saturating_add(step.input_tokens);
        self.output_tokens = self.output_tokens.saturating_add(step.output_tokens);
        self.cache_read_tokens = self
            .cache_read_tokens
            .saturating_add(step.cache_read_tokens);
        self.cache_write_tokens = self
            .cache_write_tokens
            .saturating_add(step.cache_write_tokens);
        self.reasoning_tokens = self.reasoning_tokens.saturating_add(step.reasoning_tokens);
        self.last_context_tokens = step.context_tokens();
        self.recompute_cache_hit_pct();
    }

    pub(super) fn finish_turn(&mut self, turn: &TurnStepStats, duration_ms: u64) {
        self.turns += 1;
        self.last_input_tokens = turn.input_tokens;
        self.last_output_tokens = turn.output_tokens;
        self.last_cache_read_tokens = turn.cache_read_tokens;
        if turn.last_context_tokens > 0 {
            self.last_context_tokens = turn.last_context_tokens;
        }
        self.last_duration_ms = duration_ms;
        self.recompute_cache_hit_pct();
    }

    pub(super) fn recompute_cache_hit_pct(&mut self) {
        let denom = match self.accounting {
            TokenAccounting::Inclusive => self.input_tokens,
            TokenAccounting::Exclusive => self
                .input_tokens
                .saturating_add(self.cache_read_tokens)
                .saturating_add(self.cache_write_tokens),
        };
        self.cache_hit_pct = if denom > 0 && self.cache_read_tokens > 0 {
            let pct = (self.cache_read_tokens as f64 / denom as f64) * 100.0;
            Some((pct.min(100.0) * 10.0).round() / 10.0)
        } else {
            None
        };
    }
}

/// Token & step accumulator for one user turn.
#[derive(Debug, Default, Clone)]
pub(super) struct TurnStepStats {
    pub(super) accounting: TokenAccounting,
    pub(super) observed: bool,
    pub(super) api_calls: u64,
    pub(super) input_tokens: u64,
    pub(super) output_tokens: u64,
    pub(super) cache_read_tokens: u64,
    pub(super) cache_write_tokens: u64,
    pub(super) reasoning_tokens: u64,
    pub(super) last_context_tokens: u64,
}

impl TurnStepStats {
    pub(super) fn add_step(&mut self, u: StepUsage) {
        self.api_calls += 1;
        if !u.observed {
            return;
        }
        self.observed = true;
        self.accounting = u.accounting;
        self.input_tokens = self.input_tokens.saturating_add(u.input_tokens);
        self.output_tokens = self.output_tokens.saturating_add(u.output_tokens);
        self.cache_read_tokens = self.cache_read_tokens.saturating_add(u.cache_read_tokens);
        self.cache_write_tokens = self.cache_write_tokens.saturating_add(u.cache_write_tokens);
        self.reasoning_tokens = self.reasoning_tokens.saturating_add(u.reasoning_tokens);
        self.last_context_tokens = u.context_tokens();
    }

    /// Convert per-turn stats into the uniform `TurnResult.usage` JSON shape consumed by the kernel.
    #[must_use]
    pub(super) fn to_turn_usage_value(&self) -> Option<Value> {
        if !self.observed {
            return None;
        }
        Some(json!({
            "accounting": self.accounting,
            "api_calls": self.api_calls,
            "input_tokens": self.input_tokens,
            "output_tokens": self.output_tokens,
            "cache_read_tokens": self.cache_read_tokens,
            "cache_write_tokens": self.cache_write_tokens,
            "reasoning_tokens": self.reasoning_tokens,
            "last_context_tokens": self.last_context_tokens,
        }))
    }
}

/// Persisted conversation state for one session ID (`state/sessions/<id>.json`).
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub(super) struct StoredSession {
    pub(super) system: Option<String>,
    pub(super) messages: Vec<Value>,
    #[serde(default)]
    pub(super) usage: SessionUsage,
}

/// Outcome of a low-water-mark trim pass.
#[derive(Debug, Clone)]
pub(super) struct TrimReport {
    pub(super) dropped_messages: usize,
    pub(super) dropped_chars: usize,
    pub(super) archive_path: Option<PathBuf>,
}

struct LruCache {
    map: HashMap<String, StoredSession>,
    order: VecDeque<String>,
}

impl LruCache {
    fn new() -> Self {
        Self {
            map: HashMap::new(),
            order: VecDeque::new(),
        }
    }

    fn get(&mut self, key: &str) -> Option<StoredSession> {
        let val = self.map.get(key)?.clone();
        self.touch(key);
        Some(val)
    }

    fn put(&mut self, key: String, val: StoredSession) {
        self.map.insert(key.clone(), val);
        self.touch(&key);
        while self.map.len() > MAX_CACHED_SESSIONS {
            if let Some(oldest) = self.order.pop_front() {
                self.map.remove(&oldest);
            } else {
                break;
            }
        }
    }

    fn touch(&mut self, key: &str) {
        if let Some(pos) = self.order.iter().position(|k| k == key) {
            self.order.remove(pos);
        }
        self.order.push_back(key.to_string());
    }
}

/// Single authoritative store for native API engine session files (`state/sessions/`).
pub(super) struct SessionStore {
    sessions_dir: PathBuf,
    cache: Mutex<LruCache>,
}

impl SessionStore {
    pub(super) fn new(sessions_dir: PathBuf) -> Self {
        Self {
            sessions_dir,
            cache: Mutex::new(LruCache::new()),
        }
    }

    pub(super) fn session_path(&self, session_id: &str) -> PathBuf {
        let safe: String = session_id
            .chars()
            .map(|c| {
                if c.is_ascii_alphanumeric() || c == '-' || c == '_' {
                    c
                } else {
                    '_'
                }
            })
            .collect();
        self.sessions_dir.join(format!("{safe}.json"))
    }

    pub(super) fn archive_path(&self, session_id: &str) -> PathBuf {
        let safe: String = session_id
            .chars()
            .map(|c| {
                if c.is_ascii_alphanumeric() || c == '-' || c == '_' {
                    c
                } else {
                    '_'
                }
            })
            .collect();
        self.sessions_dir.join(format!("{safe}.archive.jsonl"))
    }

    /// Return `true` if `session_id` exists in cache or on disk with a non-empty `system` prompt.
    pub(super) fn has_system_prompt(&self, session_id: &str) -> bool {
        {
            let mut guard = self.cache.lock().expect("session cache lock poisoned");
            if let Some(found) = guard.get(session_id) {
                return found
                    .system
                    .as_deref()
                    .is_some_and(|s| !s.trim().is_empty());
            }
        }
        let path = self.session_path(session_id);
        fs::read_to_string(&path)
            .ok()
            .and_then(|s| serde_json::from_str::<StoredSession>(&s).ok())
            .and_then(|sess| sess.system)
            .is_some_and(|s| !s.trim().is_empty())
    }

    /// Load `session_id` from bounded LRU cache or disk, repairing any unpaired tool calls left by
    /// an earlier crash. Returns `(session, repaired_tool_calls)`.
    pub(super) fn load(&self, session_id: &str, protocol: ApiProtocol) -> (StoredSession, usize) {
        let mut session = {
            let mut guard = self.cache.lock().expect("session cache lock poisoned");
            guard.get(session_id)
        }
        .unwrap_or_else(|| {
            let path = self.session_path(session_id);
            fs::read_to_string(&path)
                .ok()
                .and_then(|s| serde_json::from_str::<StoredSession>(&s).ok())
                .unwrap_or_default()
        });
        let repaired = repair_unpaired_tool_calls(&mut session.messages, protocol);
        (session, repaired)
    }

    /// Persist `session` synchronously and atomically to disk and update the LRU cache.
    pub(super) fn save_checkpoint(&self, session_id: &str, session: &StoredSession) {
        {
            let mut guard = self.cache.lock().expect("session cache lock poisoned");
            guard.put(session_id.to_string(), session.clone());
        }
        let path = self.session_path(session_id);
        if let Err(err) = write_json_atomic(&path, session) {
            eprintln!(
                "api_engine: failed checkpointing session {}: {err}",
                path.display()
            );
        }
    }

    /// Append dropped/archived messages to `state/sessions/<id>.archive.jsonl` (private `0600`).
    pub(super) fn archive_messages(&self, session_id: &str, dropped: &[Value]) -> Option<PathBuf> {
        if dropped.is_empty() {
            return None;
        }
        if create_private_dirs(&self.sessions_dir).is_err() {
            return None;
        }
        let path = self.archive_path(session_id);
        let mut file = OpenOptions::new()
            .create(true)
            .append(true)
            .mode(0o600)
            .open(&path)
            .ok()?;
        let ts = now_ms();
        for msg in dropped {
            if let Ok(line) = serde_json::to_string(&json!({ "archived_ms": ts, "message": msg })) {
                let _ = writeln!(file, "{line}");
            }
        }
        Some(path)
    }
}

/// Approximate character budget charged for one attached vision image (~1k tokens) so raw
/// base64 bytes do not trigger premature context trimming.
const IMAGE_BUDGET_CHARS: usize = 4_000;

/// Zero-allocation character-weight estimate for one serialized message value.
pub(super) fn message_char_len(val: &Value) -> usize {
    match val {
        Value::String(s) => s.len(),
        Value::Array(arr) => arr.iter().map(message_char_len).sum(),
        Value::Object(map) => {
            if matches!(
                map.get("type").and_then(Value::as_str),
                Some("image_url" | "image")
            ) {
                return IMAGE_BUDGET_CHARS;
            }
            map.iter()
                .map(|(k, v)| k.len() + message_char_len(v) + 4)
                .sum()
        }
        Value::Number(_) => 8,
        Value::Bool(_) | Value::Null => 4,
    }
}

/// True when `msg` is a synthetic `[harness]` control/budget note rather than a human user turn.
fn is_harness_note(msg: &Value) -> bool {
    msg.get("content")
        .and_then(Value::as_str)
        .is_some_and(|s| s.starts_with("[harness]"))
        || msg
            .get("content")
            .and_then(Value::as_array)
            .and_then(|arr| arr.first())
            .and_then(|b| b.get("text"))
            .and_then(Value::as_str)
            .is_some_and(|s| s.starts_with("[harness]"))
}

/// True when `msg` starts a clean human user turn (never an Anthropic `tool_result` or `[harness]` note).
pub(super) fn is_clean_turn_start(msg: &Value, protocol: ApiProtocol) -> bool {
    if msg.get("role").and_then(Value::as_str) != Some("user") || is_harness_note(msg) {
        return false;
    }
    match protocol {
        ApiProtocol::OpenAi => true,
        ApiProtocol::Anthropic => {
            !msg.get("content")
                .and_then(Value::as_array)
                .is_some_and(|arr| {
                    arr.iter()
                        .any(|b| b.get("type").and_then(Value::as_str) == Some("tool_result"))
                })
        }
    }
}

/// Result of a low-water-mark trim pass.
#[derive(Debug, Default)]
pub(super) struct TrimOutcome {
    pub(super) dropped: Vec<Value>,
    pub(super) dropped_chars: usize,
    /// Number of messages removed from the very front of `messages` (prior turns).
    pub(super) front_dropped: usize,
    /// True when intra-turn trimming ran while keeping `messages[0]` (the root prompt) pinned.
    pub(super) pinned_root: bool,
}

/// Trim oldest complete turns (or oldest complete assistant+tool step groups within a long single
/// turn, keeping `messages[0]` pinned) when history exceeds `max_chars`, cutting down to the 70%
/// low-water mark in one shot so subsequent steps keep KV prompt caching warm.
/// Never splits an active tool pair or drops the opening user task prompt of the active turn.
pub(super) fn trim_history_low_water(
    messages: &mut Vec<Value>,
    max_chars: usize,
    protocol: ApiProtocol,
) -> TrimOutcome {
    let mut out = TrimOutcome::default();
    let sizes: Vec<usize> = messages.iter().map(message_char_len).collect();
    let total_chars: usize = sizes.iter().sum();
    if total_chars <= max_chars {
        return out;
    }

    let target_chars = (max_chars.saturating_mul(TRIM_LOW_WATER_NUM) / TRIM_LOW_WATER_DEN).max(1);
    let mut remaining_chars = total_chars;

    // Stage 1: drop oldest complete prior user turns.
    let mut start: usize = 0;
    while remaining_chars > target_chars {
        let Some(next_start) = ((start + 1)..messages.len())
            .find(|&idx| is_clean_turn_start(&messages[idx], protocol))
        else {
            break;
        };
        let dropped_slice: usize = sizes[start..next_start].iter().sum();
        remaining_chars = remaining_chars.saturating_sub(dropped_slice);
        start = next_start;
    }
    if start > 0 && start < messages.len() {
        out.dropped_chars += sizes[..start].iter().sum::<usize>();
        out.front_dropped = start;
        out.dropped.extend(messages.drain(0..start));
    }

    // Stage 2: if a single active turn STILL exceeds `max_chars`, pin `messages[0]` (the user
    // prompt) and drop the oldest complete assistant+tool step groups down to the 70% target,
    // always preserving at least the last 2 assistant step groups.
    let cur_sizes: Vec<usize> = messages.iter().map(message_char_len).collect();
    let cur_total: usize = cur_sizes.iter().sum();
    if cur_total > max_chars && messages.len() > 4 {
        let pin_root = is_clean_turn_start(&messages[0], protocol);
        let prefix_len = usize::from(pin_root);
        let asst_starts: Vec<usize> = (prefix_len..messages.len())
            .filter(|&i| messages[i].get("role").and_then(Value::as_str) == Some("assistant"))
            .collect();
        if asst_starts.len() > 2 {
            let max_cut_idx = asst_starts.len() - 2; // preserve at least last 2 assistant step groups
            let mut rem = cur_total;
            let mut cut = prefix_len;
            for &next_asst in &asst_starts[1..=max_cut_idx] {
                let slice_chars: usize = cur_sizes[cut..next_asst].iter().sum();
                rem = rem.saturating_sub(slice_chars);
                cut = next_asst;
                if rem <= target_chars {
                    break;
                }
            }
            if cut > prefix_len && cut < messages.len() {
                out.dropped_chars += cur_sizes[prefix_len..cut].iter().sum::<usize>();
                out.dropped.extend(messages.drain(prefix_len..cut));
                out.pinned_root = pin_root;
            }
        }
    }
    out
}

/// Insert a trim notice without breaking Anthropic's strict `user`/`assistant` role alternation.
pub(super) fn insert_trim_notice(
    messages: &mut Vec<Value>,
    protocol: ApiProtocol,
    note: &str,
    pinned_root: bool,
) -> usize {
    let idx = usize::from(pinned_root && !messages.is_empty());
    match protocol {
        ApiProtocol::OpenAi => {
            messages.insert(idx, json!({ "role": "user", "content": note }));
            1
        }
        ApiProtocol::Anthropic => {
            if let Some(target) = messages
                .get_mut(0)
                .filter(|m| m.get("role").and_then(Value::as_str) == Some("user"))
            {
                if let Some(arr) = target.get_mut("content").and_then(Value::as_array_mut) {
                    if pinned_root {
                        arr.push(json!({ "type": "text", "text": note }));
                    } else {
                        arr.insert(0, json!({ "type": "text", "text": note }));
                    }
                    return 0;
                }
            }
            messages.insert(
                idx,
                json!({ "role": "user", "content": [{ "type": "text", "text": note }] }),
            );
            1
        }
    }
}

/// Splice synthetic `NO_RESULT` tool outputs after any assistant tool calls left unanswered by a
/// mid-turn crash. Preserves strict provider wire invariants.
pub(super) fn repair_unpaired_tool_calls(
    messages: &mut Vec<Value>,
    protocol: ApiProtocol,
) -> usize {
    match protocol {
        ApiProtocol::OpenAi => {
            let answered: HashSet<String> = messages
                .iter()
                .filter(|m| m.get("role").and_then(Value::as_str) == Some("tool"))
                .filter_map(|m| m.get("tool_call_id").and_then(Value::as_str))
                .map(str::to_string)
                .collect();
            let mut added = 0usize;
            let mut i = 0usize;
            while i < messages.len() {
                let missing_ids: Vec<String> =
                    if messages[i].get("role").and_then(Value::as_str) == Some("assistant") {
                        messages[i]
                            .get("tool_calls")
                            .and_then(Value::as_array)
                            .map(|arr| {
                                arr.iter()
                                    .filter_map(|tc| tc.get("id").and_then(Value::as_str))
                                    .filter(|id| !answered.contains(*id))
                                    .map(str::to_string)
                                    .collect()
                            })
                            .unwrap_or_default()
                    } else {
                        Vec::new()
                    };
                if !missing_ids.is_empty() {
                    let stubs: Vec<Value> = missing_ids
                        .iter()
                        .map(|id| {
                            json!({
                                "role": "tool",
                                "tool_call_id": id,
                                "content": NO_RESULT_STUB,
                            })
                        })
                        .collect();
                    let n = stubs.len();
                    messages.splice((i + 1)..(i + 1), stubs);
                    added += n;
                    i += 1 + n;
                } else {
                    i += 1;
                }
            }
            added
        }
        ApiProtocol::Anthropic => {
            let answered: HashSet<String> = messages
                .iter()
                .filter(|m| m.get("role").and_then(Value::as_str) == Some("user"))
                .filter_map(|m| m.get("content").and_then(Value::as_array))
                .flat_map(|arr| arr.iter())
                .filter(|b| b.get("type").and_then(Value::as_str) == Some("tool_result"))
                .filter_map(|b| b.get("tool_use_id").and_then(Value::as_str))
                .map(str::to_string)
                .collect();
            let mut added = 0usize;
            let mut i = 0usize;
            while i < messages.len() {
                let missing_ids: Vec<String> =
                    if messages[i].get("role").and_then(Value::as_str) == Some("assistant") {
                        messages[i]
                            .get("content")
                            .and_then(Value::as_array)
                            .map(|arr| {
                                arr.iter()
                                    .filter(|b| {
                                        b.get("type").and_then(Value::as_str) == Some("tool_use")
                                    })
                                    .filter_map(|b| b.get("id").and_then(Value::as_str))
                                    .filter(|id| !answered.contains(*id))
                                    .map(str::to_string)
                                    .collect()
                            })
                            .unwrap_or_default()
                    } else {
                        Vec::new()
                    };
                if !missing_ids.is_empty() {
                    let blocks: Vec<Value> = missing_ids
                        .iter()
                        .map(|id| {
                            json!({
                                "type": "tool_result",
                                "tool_use_id": id,
                                "content": NO_RESULT_STUB,
                            })
                        })
                        .collect();
                    added += blocks.len();
                    messages.insert(i + 1, json!({ "role": "user", "content": blocks }));
                    i += 2;
                } else {
                    i += 1;
                }
            }
            added
        }
    }
}

/// Format a concise user-facing trim notice for the model after low-water-mark trimming.
pub(super) fn format_trim_note(report: &TrimReport) -> String {
    match &report.archive_path {
        Some(path) => format!(
            "[harness] trimmed {} oldest message(s) (~{} chars) to stay within context budget; archived at {}",
            report.dropped_messages,
            report.dropped_chars,
            path.display()
        ),
        None => format!(
            "[harness] trimmed {} oldest message(s) (~{} chars) to stay within context budget",
            report.dropped_messages, report.dropped_chars
        ),
    }
}
