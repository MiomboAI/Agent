//! Durable session persistence, bounded LRU cache, crash repair, and context budgeting.
//!
//! Owns every read/write to `state/sessions/<id>.json`:
//! - Synchronous compact atomic checkpoints per step so errors or crashes never discard work
//! - Count- and byte-bounded LRU in-memory cache (`MAX_CACHED_SESSIONS`, `MAX_CACHED_BYTES`)
//!   with zero-clone `peek` for metadata checks
//! - Corrupt session backup (`<id>.json.corrupt-<ts>`) instead of silent overwrite
//! - Automatic unpaired tool-call repair on load preserving strict Anthropic role alternation
//! - Layered 70% low-water-mark context budgeting (drop prior turns -> compact large older tool
//!   outputs -> drop oldest step groups keeping root prompt pinned) with `.archive.jsonl` archival
//! - Periodic TTL cleanup for orphaned `cmd-*.out` tool spool files
//! - Exact provider-aware token/cache telemetry ([`TokenAccounting::Inclusive`] vs
//!   [`TokenAccounting::Exclusive`])

use crate::api_engine::wire::{StepUsage, TokenAccounting};
use crate::api_engine::ApiProtocol;
use crate::store::{create_private_dirs, now_ms, write_json_compact_atomic};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::{HashMap, HashSet, VecDeque};
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::os::unix::fs::OpenOptionsExt;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Mutex;
use std::time::{Duration, SystemTime};

/// Maximum resident sessions retained in RAM (least-recently-used entries evict cleanly to disk).
const MAX_CACHED_SESSIONS: usize = 64;
/// Maximum total estimated bytes retained across cached sessions in RAM (16 MiB).
const MAX_CACHED_BYTES: usize = 16 * 1024 * 1024;
/// Low-water-mark ratio applied when trimming saturated sessions so prompt caching stays warm
/// across subsequent turns instead of shifting the prefix on every single turn.
const TRIM_LOW_WATER_NUM: usize = 7;
const TRIM_LOW_WATER_DEN: usize = 10;
/// Tool outputs strictly larger than this threshold in older steps are compacted in-place before
/// dropping entire assistant+tool step groups.
const COMPACT_TOOL_OUTPUT_THRESHOLD_CHARS: usize = 2_000;
const COMPACT_TOOL_HEAD_CHARS: usize = 350;
const COMPACT_TOOL_TAIL_CHARS: usize = 250;
/// Number of most-recent assistant step groups kept uncompacted during intra-turn compaction.
const KEEP_RECENT_UNCOMPACTED_STEPS: usize = 3;
/// Minimum interval between `cmd-*.out` spool pruning passes (10 minutes).
const SPOOL_PRUNE_INTERVAL_MS: u64 = 10 * 60 * 1_000;
/// Age threshold after which orphaned `cmd-*.out` tool output spools are purged (24 hours).
const SPOOL_TTL: Duration = Duration::from_secs(24 * 60 * 60);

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
        self.cache_hit_pct = if denom > 0 {
            let pct = (self.cache_read_tokens as f64 / denom as f64) * 100.0;
            Some((pct.clamp(0.0, 100.0) * 10.0).round() / 10.0)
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

impl StoredSession {
    fn estimated_bytes(&self) -> usize {
        let sys_len = self.system.as_deref().map_or(0, str::len);
        let msg_len: usize = self.messages.iter().map(raw_value_byte_len).sum();
        sys_len.saturating_add(msg_len).saturating_add(256)
    }
}

/// Exact serialized-size proxy (including base64 image payloads) for RAM cache accounting.
fn raw_value_byte_len(val: &Value) -> usize {
    match val {
        Value::String(s) => s.len(),
        Value::Array(arr) => arr.iter().map(raw_value_byte_len).sum(),
        Value::Object(map) => map
            .iter()
            .map(|(k, v)| k.len() + raw_value_byte_len(v) + 4)
            .sum(),
        Value::Number(_) => 8,
        Value::Bool(_) | Value::Null => 4,
    }
}

/// Outcome of a low-water-mark trim/compaction pass.
#[derive(Debug, Clone)]
pub(super) struct TrimReport {
    pub(super) dropped_messages: usize,
    pub(super) compacted_outputs: usize,
    pub(super) saved_chars: usize,
    pub(super) archive_path: Option<PathBuf>,
}

struct CachedSession {
    session: StoredSession,
    bytes: usize,
}

struct LruCache {
    map: HashMap<String, CachedSession>,
    order: VecDeque<String>,
    total_bytes: usize,
}

impl LruCache {
    fn new() -> Self {
        Self {
            map: HashMap::new(),
            order: VecDeque::new(),
            total_bytes: 0,
        }
    }

    fn peek(&self, key: &str) -> Option<&StoredSession> {
        self.map.get(key).map(|e| &e.session)
    }

    fn get(&mut self, key: &str) -> Option<StoredSession> {
        let val = self.map.get(key)?.session.clone();
        self.touch(key);
        Some(val)
    }

    fn put(&mut self, key: String, val: StoredSession) {
        let bytes = val.estimated_bytes();
        if let Some(prev) = self.map.insert(
            key.clone(),
            CachedSession {
                session: val,
                bytes,
            },
        ) {
            self.total_bytes = self.total_bytes.saturating_sub(prev.bytes);
        }
        self.total_bytes = self.total_bytes.saturating_add(bytes);
        self.touch(&key);
        while self.map.len() > MAX_CACHED_SESSIONS
            || (self.map.len() > 1 && self.total_bytes > MAX_CACHED_BYTES)
        {
            if let Some(oldest) = self.order.pop_front() {
                if let Some(evicted) = self.map.remove(&oldest) {
                    self.total_bytes = self.total_bytes.saturating_sub(evicted.bytes);
                }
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

    fn remove(&mut self, key: &str) {
        if let Some(evicted) = self.map.remove(key) {
            self.total_bytes = self.total_bytes.saturating_sub(evicted.bytes);
        }
        if let Some(pos) = self.order.iter().position(|k| k == key) {
            self.order.remove(pos);
        }
    }
}

/// Single authoritative store for native API engine session files (`state/sessions/`).
pub(super) struct SessionStore {
    sessions_dir: PathBuf,
    cache: Mutex<LruCache>,
    last_spool_prune_ms: AtomicU64,
}

impl SessionStore {
    pub(super) fn new(sessions_dir: PathBuf) -> Self {
        Self {
            sessions_dir,
            cache: Mutex::new(LruCache::new()),
            last_spool_prune_ms: AtomicU64::new(0),
        }
    }

    pub(super) fn session_path(&self, session_id: &str) -> PathBuf {
        self.sessions_dir.join(format!(
            "{}.json",
            crate::store::sanitize_session_id(session_id)
        ))
    }

    pub(super) fn archive_path(&self, session_id: &str) -> PathBuf {
        self.sessions_dir.join(format!(
            "{}.archive.jsonl",
            crate::store::sanitize_session_id(session_id)
        ))
    }

    /// Return `true` if `session_id` exists in cache or on disk with a non-empty `system` prompt.
    pub(super) fn has_system_prompt(&self, session_id: &str) -> bool {
        {
            let guard = self.cache.lock().expect("session cache lock poisoned");
            if let Some(found) = guard.peek(session_id) {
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

    /// Load `session_id` from bounded LRU cache or disk, backing up corrupt JSON files instead of
    /// silently overwriting them and repairing any unpaired tool calls left by an earlier crash.
    /// Returns `(session, repaired_tool_calls)`.
    pub(super) fn load(&self, session_id: &str, protocol: ApiProtocol) -> (StoredSession, usize) {
        let mut session = {
            let mut guard = self.cache.lock().expect("session cache lock poisoned");
            guard.get(session_id)
        }
        .unwrap_or_else(|| {
            let path = self.session_path(session_id);
            match fs::read_to_string(&path) {
                Ok(raw) => match serde_json::from_str::<StoredSession>(&raw) {
                    Ok(sess) => sess,
                    Err(err) => {
                        let backup = path.with_extension(format!("json.corrupt-{}", now_ms()));
                        let _ = fs::rename(&path, &backup);
                        eprintln!(
                            "api_engine: backed up corrupt session {} -> {} ({err})",
                            path.display(),
                            backup.display()
                        );
                        StoredSession::default()
                    }
                },
                Err(_) => StoredSession::default(),
            }
        });
        let repaired = repair_unpaired_tool_calls(&mut session.messages, protocol);
        (session, repaired)
    }

    /// Persist `session` synchronously and atomically in compact JSON to disk and update the LRU cache.
    pub(super) fn save_checkpoint(&self, session_id: &str, session: &StoredSession) {
        {
            let mut guard = self.cache.lock().expect("session cache lock poisoned");
            guard.put(session_id.to_string(), session.clone());
        }
        let path = self.session_path(session_id);
        if let Err(err) = write_json_compact_atomic(&path, session) {
            eprintln!(
                "api_engine: failed checkpointing session {}: {err}",
                path.display()
            );
        }
    }

    /// Evict `session_id` from the in-memory LRU cache and remove its on-disk files.
    /// Used to clean up ephemeral stateless turns (e.g. heartbeat triage or 1-hop failover).
    pub(super) fn delete(&self, session_id: &str) {
        {
            let mut guard = self.cache.lock().expect("session cache lock poisoned");
            guard.remove(session_id);
        }
        let _ = fs::remove_file(self.session_path(session_id));
        let _ = fs::remove_file(self.archive_path(session_id));
    }

    /// Append dropped or compacted messages to `state/sessions/<id>.archive.jsonl` (private `0600`).
    pub(super) fn archive_messages(&self, session_id: &str, archived: &[Value]) -> Option<PathBuf> {
        if archived.is_empty() {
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
        for msg in archived {
            if let Ok(line) = serde_json::to_string(&json!({ "archived_ms": ts, "message": msg })) {
                let _ = writeln!(file, "{line}");
            }
        }
        Some(path)
    }

    /// Throttled background hygiene: purge orphaned `cmd-*.out` spool files older than 24h at most
    /// once every 10 minutes. Never touches `.json` sessions or `.archive.jsonl`.
    pub(super) fn prune_stale_spools(&self) {
        let now = now_ms();
        let last = self.last_spool_prune_ms.load(Ordering::Relaxed);
        if last > 0 && now.saturating_sub(last) < SPOOL_PRUNE_INTERVAL_MS {
            return;
        }
        if self
            .last_spool_prune_ms
            .compare_exchange(last, now, Ordering::Relaxed, Ordering::Relaxed)
            .is_err()
        {
            return;
        }
        let Ok(entries) = fs::read_dir(&self.sessions_dir) else {
            return;
        };
        let cutoff = SystemTime::now().checked_sub(SPOOL_TTL);
        let Some(cutoff) = cutoff else {
            return;
        };
        for entry in entries.flatten() {
            let name = entry.file_name();
            let Some(name_str) = name.to_str() else {
                continue;
            };
            if !name_str.starts_with("cmd-") || !name_str.ends_with(".out") {
                continue;
            }
            if let Ok(meta) = entry.metadata() {
                if meta.is_file() {
                    if let Ok(modified) = meta.modified() {
                        if modified < cutoff {
                            let _ = fs::remove_file(entry.path());
                        }
                    }
                }
            }
        }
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

/// True when `msg` is a synthetic `[harness]` control/budget note or mid-turn `[live steer ...]`
/// injection rather than a standalone user turn start.
fn is_harness_or_steer_note(msg: &Value) -> bool {
    let matches_prefix = |s: &str| s.starts_with("[harness]") || s.starts_with("[live steer from ");
    msg.get("content")
        .and_then(Value::as_str)
        .is_some_and(matches_prefix)
        || msg
            .get("content")
            .and_then(Value::as_array)
            .and_then(|arr| arr.first())
            .and_then(|b| b.get("text"))
            .and_then(Value::as_str)
            .is_some_and(matches_prefix)
}

/// True when `msg` starts a clean human user turn (never an Anthropic `tool_result`, `[harness]`,
/// or mid-turn `[live steer ...]` injection).
pub(super) fn is_clean_turn_start(msg: &Value, protocol: ApiProtocol) -> bool {
    if msg.get("role").and_then(Value::as_str) != Some("user") || is_harness_or_steer_note(msg) {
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

/// Result of a low-water-mark trim & compaction pass.
#[derive(Debug, Default)]
pub(super) struct TrimOutcome {
    /// Original messages removed or replaced (for lossless `.archive.jsonl` persistence).
    pub(super) archived: Vec<Value>,
    /// Number of messages removed from `messages`.
    pub(super) dropped_messages: usize,
    /// Number of older large tool outputs compacted in place.
    pub(super) compacted_outputs: usize,
    /// Total character savings across both drops and in-place compactions.
    pub(super) saved_chars: usize,
    /// Number of messages removed from the very front of `messages` (Stage 1 prior turns).
    pub(super) front_dropped: usize,
    /// Start index and count of messages removed inside Stage 2 (after `front_dropped` was drained).
    pub(super) inner_cut_start: usize,
    pub(super) inner_dropped: usize,
    /// True when intra-turn trimming ran while keeping `messages[0]` (the root prompt) pinned.
    pub(super) pinned_root: bool,
}

impl TrimOutcome {
    pub(super) fn did_work(&self) -> bool {
        self.dropped_messages > 0 || self.compacted_outputs > 0
    }
}

/// Compact a single large string (`> COMPACT_TOOL_OUTPUT_THRESHOLD_CHARS`) to head + tail summary.
fn compact_tool_text(s: &str) -> Option<(String, usize)> {
    if s.len() <= COMPACT_TOOL_OUTPUT_THRESHOLD_CHARS {
        return None;
    }
    let head_end = s.floor_char_boundary(COMPACT_TOOL_HEAD_CHARS.min(s.len()));
    let tail_start = s.ceil_char_boundary(s.len().saturating_sub(COMPACT_TOOL_TAIL_CHARS));
    if tail_start <= head_end {
        return None;
    }
    let omitted = tail_start.saturating_sub(head_end);
    let compact = format!(
        "{}\n…[compacted ~{} chars from earlier tool output; full copy in session archive]…\n{}",
        &s[..head_end],
        omitted,
        &s[tail_start..]
    );
    if compact.len() >= s.len() {
        return None;
    }
    let saved = s.len() - compact.len();
    Some((compact, saved))
}

/// Stage 1.5: compact large older tool outputs in-place (preserving the last 3 assistant step
/// groups untouched) so long single-turn trajectories keep command history instead of amnesia.
fn compact_older_tool_outputs(
    messages: &mut [Value],
    protocol: ApiProtocol,
    mut rem_chars: usize,
    target_chars: usize,
    out: &mut TrimOutcome,
) -> usize {
    let asst_starts: Vec<usize> = (0..messages.len())
        .filter(|&i| messages[i].get("role").and_then(Value::as_str) == Some("assistant"))
        .collect();
    if asst_starts.len() <= KEEP_RECENT_UNCOMPACTED_STEPS {
        return rem_chars;
    }
    let cutoff = asst_starts[asst_starts.len() - KEEP_RECENT_UNCOMPACTED_STEPS];

    for msg in &mut messages[..cutoff] {
        if rem_chars <= target_chars {
            break;
        }
        match protocol {
            ApiProtocol::OpenAi => {
                if msg.get("role").and_then(Value::as_str) != Some("tool") {
                    continue;
                }
                let Some(orig_text) = msg.get("content").and_then(Value::as_str) else {
                    continue;
                };
                if let Some((compact, saved)) = compact_tool_text(orig_text) {
                    out.archived.push(msg.clone());
                    if let Some(obj) = msg.as_object_mut() {
                        obj.insert("content".into(), Value::String(compact));
                    }
                    out.compacted_outputs += 1;
                    out.saved_chars = out.saved_chars.saturating_add(saved);
                    rem_chars = rem_chars.saturating_sub(saved);
                }
            }
            ApiProtocol::Anthropic => {
                if msg.get("role").and_then(Value::as_str) != Some("user") {
                    continue;
                }
                let orig_snapshot = msg.clone();
                let mut msg_saved = 0usize;
                let mut msg_compacted = 0usize;
                if let Some(arr) = msg.get_mut("content").and_then(Value::as_array_mut) {
                    for blk in arr.iter_mut() {
                        if blk.get("type").and_then(Value::as_str) != Some("tool_result") {
                            continue;
                        }
                        if let Some(orig_text) = blk.get("content").and_then(Value::as_str) {
                            if let Some((compact, saved)) = compact_tool_text(orig_text) {
                                if let Some(obj) = blk.as_object_mut() {
                                    obj.insert("content".into(), Value::String(compact));
                                }
                                msg_saved = msg_saved.saturating_add(saved);
                                msg_compacted += 1;
                            }
                        }
                    }
                }
                if msg_compacted > 0 {
                    out.archived.push(orig_snapshot);
                    out.compacted_outputs += msg_compacted;
                    out.saved_chars = out.saved_chars.saturating_add(msg_saved);
                    rem_chars = rem_chars.saturating_sub(msg_saved);
                }
            }
        }
    }
    rem_chars
}

/// Layered 70% low-water-mark context budgeting:
/// 1. Drop oldest complete prior user turns down to 70% target.
/// 2. If a single active turn still exceeds `max_chars`, compact large older tool outputs
///    (`> 2,000` chars) outside the last 3 assistant steps before dropping whole steps.
/// 3. If still above `max_chars`, pin `messages[0]` (the root prompt) and drop the oldest
///    complete assistant+tool step groups down to the 70% target (keeping at least the last 2).
///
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
        out.saved_chars += sizes[..start].iter().sum::<usize>();
        out.front_dropped = start;
        out.dropped_messages += start;
        out.archived.extend(messages.drain(0..start));
    }

    // Stage 1.5: compact large older tool outputs in-place before dropping whole step groups.
    let mut cur_total: usize = messages.iter().map(message_char_len).sum();
    if cur_total > max_chars && messages.len() > 4 {
        cur_total =
            compact_older_tool_outputs(messages, protocol, cur_total, target_chars, &mut out);
        if out.compacted_outputs > 0 && is_clean_turn_start(&messages[0], protocol) {
            out.pinned_root = true;
        }
    }

    // Stage 2: if a single active turn STILL exceeds `max_chars`, pin `messages[0]` (the user
    // prompt) and drop the oldest complete assistant+tool step groups down to the 70% target,
    // always preserving at least the last 2 assistant step groups.
    if cur_total > max_chars && messages.len() > 4 {
        let cur_sizes: Vec<usize> = messages.iter().map(message_char_len).collect();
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
                let n = cut - prefix_len;
                out.saved_chars += cur_sizes[prefix_len..cut].iter().sum::<usize>();
                out.inner_cut_start = prefix_len;
                out.inner_dropped = n;
                out.dropped_messages += n;
                out.archived.extend(messages.drain(prefix_len..cut));
                out.pinned_root = pin_root;
            }
        }
    }
    out
}

/// Insert a trim notice without breaking Anthropic's strict `user`/`assistant` role alternation.
/// Returns `(insert_index, inserted_count)` so callers can keep index pointers exact.
pub(super) fn insert_trim_notice(
    messages: &mut Vec<Value>,
    protocol: ApiProtocol,
    note: &str,
    pinned_root: bool,
) -> (usize, usize) {
    let idx = usize::from(pinned_root && !messages.is_empty());
    match protocol {
        ApiProtocol::OpenAi => {
            messages.insert(idx, json!({ "role": "user", "content": note }));
            (idx, 1)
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
                    return (0, 0);
                }
            }
            messages.insert(
                idx,
                json!({ "role": "user", "content": [{ "type": "text", "text": note }] }),
            );
            (idx, 1)
        }
    }
}

/// Splice synthetic `NO_RESULT` tool outputs after any assistant tool calls left unanswered by a
/// mid-turn crash. Preserves strict provider wire invariants (including merging into an existing
/// adjacent Anthropic `user` message rather than creating consecutive `user` messages).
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
                    // Merge into an already-adjacent user message to preserve Anthropic alternation.
                    let merged = if let Some(next_msg) = messages.get_mut(i + 1) {
                        if next_msg.get("role").and_then(Value::as_str) == Some("user") {
                            if let Some(arr) =
                                next_msg.get_mut("content").and_then(Value::as_array_mut)
                            {
                                let mut combined = blocks.clone();
                                combined.append(arr);
                                *arr = combined;
                                true
                            } else {
                                false
                            }
                        } else {
                            false
                        }
                    } else {
                        false
                    };
                    if !merged {
                        messages.insert(i + 1, json!({ "role": "user", "content": blocks }));
                    }
                    i += 2;
                } else {
                    i += 1;
                }
            }
            added
        }
    }
}

/// Format a concise user-facing trim notice for the model after low-water-mark trimming/compaction.
pub(super) fn format_trim_note(report: &TrimReport) -> String {
    let action = match (report.dropped_messages, report.compacted_outputs) {
        (d, 0) => format!("trimmed {d} oldest message(s)"),
        (0, c) => format!("compacted {c} older tool output(s)"),
        (d, c) => format!("compacted {c} older tool output(s) and trimmed {d} oldest message(s)"),
    };
    match &report.archive_path {
        Some(path) => format!(
            "[harness] {action} (~{} chars) to stay within context budget; archived at {}",
            report.saved_chars,
            path.display()
        ),
        None => format!(
            "[harness] {action} (~{} chars) to stay within context budget",
            report.saved_chars
        ),
    }
}
