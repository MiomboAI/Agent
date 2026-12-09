//! Unified straight-line step loop (`call model -> run tool waves -> checkpoint`) and
//! [`TurnGovernor`] (step/wall-clock limits, lossless live steering, and cancellation).

use crate::api_engine::session::{
    format_trim_note, insert_trim_notice, message_char_len, trim_history_low_water, SessionStore,
    StoredSession, TrimReport, TurnStepStats,
};
use crate::api_engine::tools::{execute_tool_batch, truncate_chars, ToolContext, ToolOutput};
use crate::api_engine::wire::{
    append_steer_message, append_tool_results, build_request_body, messages_contain_images,
    read_step_response, RequestOptions, StepOutput, StopReason,
};
use crate::api_engine::{ApiConfig, ApiProtocol};
use crate::engine::{TurnInterrupt, TurnRequest};
use crate::error::{Error, Result};
use serde_json::Value;
use std::io;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Condvar, Mutex};
use std::thread;
use std::time::{Duration, Instant};

const MAX_RETRY_AFTER_MS: u64 = 15_000;
const MAX_HTTP_ATTEMPTS: usize = 5;
const MAX_EMPTY_RETRIES: usize = 2;
const MAX_TRUNCATED_RETRIES: usize = 3;
const MAX_EOF_RETRIES: usize = 2;
const LOW_TIME_WARN_SECS: u64 = 90;
const MIN_BUDGET_FOR_TIME_WARN_SECS: u64 = 120;
const BUDGET_SIGNAL_MIN_STEPS: usize = 4;
const BUDGET_SIGNAL_MIN_ELAPSED_SECS: u64 = 30;
const CANCEL_WATCH_POLL: Duration = Duration::from_millis(25);
const ANTHROPIC_VERSION: &str = "2023-06-01";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BudgetStop {
    MaxSteps(usize),
    TurnDeadline(u64),
}

/// Coordinates wall-clock deadline, step limit, cancellation, and lossless live steering for one turn.
struct TurnGovernor<'a> {
    started: Instant,
    deadline: Instant,
    turn_budget_secs: u64,
    max_steps: usize,
    cancelled: AtomicBool,
    pending_steers: Mutex<Vec<String>>,
    poll_interrupt: Option<crate::engine::InterruptCallback<'a>>,
}

impl<'a> TurnGovernor<'a> {
    fn new(
        turn_budget: Duration,
        max_steps: usize,
        poll_interrupt: Option<crate::engine::InterruptCallback<'a>>,
    ) -> Self {
        let started = Instant::now();
        Self {
            started,
            deadline: started + turn_budget,
            turn_budget_secs: turn_budget.as_secs().max(1),
            max_steps,
            cancelled: AtomicBool::new(false),
            pending_steers: Mutex::new(Vec::new()),
            poll_interrupt,
        }
    }

    fn poll(&self) {
        if self.cancelled.load(Ordering::Relaxed) {
            return;
        }
        if let Some(cb) = self.poll_interrupt {
            if let Some(sig) = cb() {
                match sig {
                    TurnInterrupt::Cancel => self.cancelled.store(true, Ordering::Relaxed),
                    TurnInterrupt::Steer(text) => self
                        .pending_steers
                        .lock()
                        .expect("steer buffer lock poisoned")
                        .push(text),
                }
            }
        }
    }

    fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::Relaxed)
    }

    fn take_steers(&self) -> Vec<String> {
        let mut guard = self
            .pending_steers
            .lock()
            .expect("steer buffer lock poisoned");
        std::mem::take(&mut *guard)
    }

    fn check_budget(&self, completed_steps: usize) -> Option<BudgetStop> {
        if completed_steps >= self.max_steps {
            return Some(BudgetStop::MaxSteps(self.max_steps));
        }
        if Instant::now() >= self.deadline {
            return Some(BudgetStop::TurnDeadline(self.turn_budget_secs));
        }
        None
    }
}

struct TurnState<'a> {
    session_id: &'a str,
    session: &'a mut StoredSession,
    active_turn_start: usize,
    stats: TurnStepStats,
    served_model: Option<String>,
}

/// HTTP transport and auto-detected protocol flags shared across calls inside [`run_unified_turn`].
pub(super) struct TurnRuntime<'a> {
    pub(super) cfg: &'a ApiConfig,
    pub(super) http: &'a ureq::Agent,
    pub(super) store: &'a SessionStore,
    pub(super) stream_options_supported: &'a AtomicBool,
    pub(super) send_active_reasoning: &'a AtomicBool,
    pub(super) vision_supported: &'a AtomicBool,
}

impl TurnRuntime<'_> {
    fn sleep_cancel_aware(dur: Duration, gov: &TurnGovernor<'_>) -> bool {
        let wake = Instant::now() + dur;
        while Instant::now() < wake {
            gov.poll();
            if gov.is_cancelled() || Instant::now() >= gov.deadline {
                return false;
            }
            let step = wake
                .saturating_duration_since(Instant::now())
                .min(Duration::from_millis(50));
            if step.is_zero() {
                break;
            }
            thread::sleep(step);
        }
        true
    }

    fn post_stream_raw(
        &self,
        url: &str,
        session_id: &str,
        body: &Value,
        gov: &TurnGovernor<'_>,
    ) -> Result<ureq::Response> {
        let payload = serde_json::to_string(body)?;
        let mut backoff_ms = 500u64;
        for attempt in 0..MAX_HTTP_ATTEMPTS {
            let mut req = self.http.post(url).set("Content-Type", "application/json");
            if !session_id.is_empty() {
                req = req.set("x-session-affinity", session_id);
            }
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
            match req.send_string(&payload) {
                Ok(resp) => return Ok(resp),
                Err(ureq::Error::Status(code, resp)) => {
                    let retry_after = resp
                        .header("retry-after")
                        .and_then(|v| v.trim().parse::<u64>().ok())
                        .map(|s| s.saturating_mul(1_000));
                    let detail = resp.into_string().unwrap_or_default();
                    let retryable = code == 408
                        || code == 429
                        || code == 500
                        || code == 502
                        || code == 503
                        || code == 529;
                    if retryable && attempt + 1 < MAX_HTTP_ATTEMPTS {
                        let wait_ms = retry_after.unwrap_or(backoff_ms).min(MAX_RETRY_AFTER_MS);
                        if !Self::sleep_cancel_aware(Duration::from_millis(wait_ms), gov) {
                            return Err(Error::msg(
                                "cancelled or turn deadline reached during retry",
                            ));
                        }
                        backoff_ms = (backoff_ms * 2).min(MAX_RETRY_AFTER_MS);
                        continue;
                    }
                    return Err(Error::msg(format!(
                        "API HTTP {code}: {}",
                        truncate_chars(&detail, 320)
                    )));
                }
                Err(ureq::Error::Transport(tr)) => {
                    if attempt + 1 < MAX_HTTP_ATTEMPTS {
                        if !Self::sleep_cancel_aware(Duration::from_millis(backoff_ms), gov) {
                            return Err(Error::msg(
                                "cancelled or turn deadline reached during retry",
                            ));
                        }
                        backoff_ms = (backoff_ms * 2).min(MAX_RETRY_AFTER_MS);
                        continue;
                    }
                    return Err(Error::io(
                        "calling LLM API",
                        io::Error::other(tr.to_string()),
                    ));
                }
            }
        }
        Err(Error::msg("LLM API request retries exhausted"))
    }

    /// Execute one pure model API call with automatic `stream_options` / `reasoning_content` 400
    /// fallback and premature-EOF retry (zero side-effecting tools run before stream completion).
    fn call_model_step(
        &self,
        url: &str,
        session_id: &str,
        session: &StoredSession,
        opts: RequestOptions,
        req: &TurnRequest<'_>,
        gov: &TurnGovernor<'_>,
    ) -> Result<StepOutput> {
        let mut eof_retries = 0usize;
        loop {
            let mut effective_opts = opts;
            effective_opts.include_stream_usage = opts.include_stream_usage
                && self.cfg.protocol == ApiProtocol::OpenAi
                && self.stream_options_supported.load(Ordering::Relaxed);
            effective_opts.send_active_reasoning = self.cfg.protocol == ApiProtocol::OpenAi
                && self.send_active_reasoning.load(Ordering::Relaxed);
            effective_opts.send_images =
                opts.send_images && self.vision_supported.load(Ordering::Relaxed);
            let body = build_request_body(
                self.cfg,
                session.system.as_deref(),
                &session.messages,
                effective_opts,
            );
            let resp = match self.post_stream_raw(url, session_id, &body, gov) {
                Ok(r) => r,
                Err(err)
                    if effective_opts.include_stream_usage
                        && err.to_string().contains("API HTTP 400")
                        && err.to_string().contains("stream_options") =>
                {
                    self.stream_options_supported
                        .store(false, Ordering::Relaxed);
                    continue;
                }
                Err(err)
                    if self.cfg.protocol == ApiProtocol::OpenAi
                        && effective_opts.send_active_reasoning
                        && err.to_string().contains("API HTTP 400")
                        && (err.to_string().contains("reasoning_content")
                            || err.to_string().contains("reasoning_details")) =>
                {
                    self.send_active_reasoning.store(false, Ordering::Relaxed);
                    continue;
                }
                Err(err)
                    if effective_opts.send_images
                        && messages_contain_images(&session.messages)
                        && is_vision_unsupported_err(&err.to_string()) =>
                {
                    self.vision_supported.store(false, Ordering::Relaxed);
                    continue;
                }
                Err(err) => return Err(err),
            };

            let step_out = read_step_response(self.cfg.protocol, resp, req.on_delta)?;
            if step_out.stop_reason == StopReason::PrematureEof && eof_retries < MAX_EOF_RETRIES {
                eof_retries += 1;
                if !Self::sleep_cancel_aware(Duration::from_millis(250 * eof_retries as u64), gov) {
                    return Err(Error::msg(
                        "cancelled or turn deadline reached during EOF retry",
                    ));
                }
                continue;
            }
            if step_out.stop_reason == StopReason::PrematureEof {
                return Err(Error::msg(
                    "LLM SSE stream ended prematurely without completion marker",
                ));
            }
            return Ok(step_out);
        }
    }

    /// Keep history within `max_chars` using a 70% low-water-mark cut + lossless archive.
    /// Returns `true` if any messages were trimmed.
    fn enforce_context_budget(&self, state: &mut TurnState<'_>, max_chars: usize) -> bool {
        let trim =
            trim_history_low_water(&mut state.session.messages, max_chars, self.cfg.protocol);
        if trim.dropped.is_empty() {
            return false;
        }
        let dropped_count = trim.dropped.len();
        let archive_path = self.store.archive_messages(state.session_id, &trim.dropped);
        if trim.front_dropped > 0 {
            state.active_turn_start = state
                .active_turn_start
                .saturating_sub(trim.front_dropped)
                .min(state.session.messages.len());
        }
        let note = format_trim_note(&TrimReport {
            dropped_messages: dropped_count,
            dropped_chars: trim.dropped_chars,
            archive_path,
        });
        let added = insert_trim_notice(
            &mut state.session.messages,
            self.cfg.protocol,
            &note,
            trim.pinned_root,
        );
        if !trim.pinned_root {
            state.active_turn_start = state.active_turn_start.saturating_add(added);
        }
        self.store.save_checkpoint(state.session_id, state.session);
        true
    }

    /// Perform one tool-less wrap-up call when step or wall-clock budget expires so completed work
    /// is preserved and summarized for the user instead of discarded.
    fn graceful_wrap_up(
        &self,
        url: &str,
        state: &mut TurnState<'_>,
        stop: BudgetStop,
        req: &TurnRequest<'_>,
        gov: &TurnGovernor<'_>,
    ) -> String {
        let reason = match stop {
            BudgetStop::MaxSteps(n) => format!("step limit ({n} tool steps) reached"),
            BudgetStop::TurnDeadline(s) => format!("turn time budget ({s}s) reached"),
        };
        let prompt = format!(
            "[harness] {reason}; tools are disabled for this final message. Briefly summarize what you completed, what remains, and any file paths or worker names."
        );
        append_steer_message(self.cfg.protocol, &mut state.session.messages, &prompt);
        self.store.save_checkpoint(state.session_id, state.session);

        match self.call_model_step(
            url,
            state.session_id,
            state.session,
            RequestOptions {
                allow_tools: false,
                include_stream_usage: true,
                active_turn_start: state.active_turn_start,
                send_active_reasoning: true,
                send_images: true,
            },
            req,
            gov,
        ) {
            Ok(out) if !out.text.trim().is_empty() => {
                state.stats.add_step(out.usage);
                state.session.usage.record_step(out.usage);
                if let Some(m) = out.served_model {
                    state.served_model = Some(m);
                }
                state.session.messages.push(out.assistant_message);
                self.store.save_checkpoint(state.session_id, state.session);
                out.text
            }
            _ => format!("(turn stopped cleanly: {reason}; session state was saved)"),
        }
    }
}

/// Run one full user turn through the unified OpenAI/Anthropic step loop.
pub(super) fn run_unified_turn(
    rt: &TurnRuntime<'_>,
    session_id: &str,
    session: &mut StoredSession,
    active_turn_start: usize,
    req: &TurnRequest<'_>,
) -> Result<(String, Option<String>, TurnStepStats)> {
    let url = rt.cfg.endpoint_url();
    let gov = TurnGovernor::new(
        rt.cfg.turn_timeout,
        rt.cfg.max_tool_steps,
        req.poll_interrupt,
    );
    let mut state = TurnState {
        session_id,
        session,
        active_turn_start,
        stats: TurnStepStats::default(),
        served_model: None,
    };
    let mut empty_retries = 0usize;
    let mut max_tokens_retries = 0usize;
    let mut overflow_retries = 0usize;
    let mut time_warned = false;
    let mut completed_steps = 0usize;

    rt.store.save_checkpoint(state.session_id, state.session);

    loop {
        // 1) Poll at step entry — honor BOTH Cancel AND Steer (never drop a step-entry steer).
        gov.poll();
        if gov.is_cancelled() {
            rt.store.save_checkpoint(state.session_id, state.session);
            return Ok((
                "(turn cancelled)".to_string(),
                state.served_model,
                state.stats,
            ));
        }
        let entry_steers = gov.take_steers();
        if !entry_steers.is_empty() {
            for s in entry_steers {
                append_steer_message(rt.cfg.protocol, &mut state.session.messages, &s);
            }
            rt.store.save_checkpoint(state.session_id, state.session);
        }

        // 2) Check turn step & wall-clock budgets -> graceful wrap-up instead of fatal discard.
        if let Some(stop) = gov.check_budget(completed_steps) {
            let reply = rt.graceful_wrap_up(&url, &mut state, stop, req, &gov);
            return Ok((reply, state.served_model, state.stats));
        }

        // 3) Keep history within budget (70% low-water-mark trim + archive).
        rt.enforce_context_budget(&mut state, rt.cfg.max_history_chars);

        // 4) Pure model call (complete SSE/JSON before executing any side-effecting tool).
        let step_out = match rt.call_model_step(
            &url,
            state.session_id,
            state.session,
            RequestOptions {
                allow_tools: true,
                include_stream_usage: true,
                active_turn_start: state.active_turn_start,
                send_active_reasoning: true,
                send_images: true,
            },
            req,
            &gov,
        ) {
            Ok(out) => out,
            Err(err) if overflow_retries < 2 && is_context_overflow_err(&err.to_string()) => {
                let cur_chars: usize = state.session.messages.iter().map(message_char_len).sum();
                let tighter = (cur_chars * 65 / 100).max(4_000);
                if rt.enforce_context_budget(&mut state, tighter) {
                    overflow_retries += 1;
                    continue;
                }
                rt.store.save_checkpoint(state.session_id, state.session);
                return Err(err);
            }
            Err(err) => {
                rt.store.save_checkpoint(state.session_id, state.session);
                return Err(err);
            }
        };

        state.stats.add_step(step_out.usage);
        state.session.usage.record_step(step_out.usage);
        if let Some(m) = step_out.served_model {
            state.served_model = Some(m);
        }

        if step_out.stop_reason == StopReason::Refusal {
            rt.store.save_checkpoint(state.session_id, state.session);
            let msg = if step_out.text.trim().is_empty() {
                "(response refused by provider safety policy)".to_string()
            } else {
                step_out.text
            };
            return Ok((msg, state.served_model, state.stats));
        }

        // 5) Final assistant message (no tool calls) — recover cleanly if cut off at max_tokens.
        if step_out.tool_calls.is_empty() {
            if step_out.stop_reason == StopReason::MaxTokens
                && max_tokens_retries < MAX_TRUNCATED_RETRIES
            {
                max_tokens_retries += 1;
                if step_out.text.trim().is_empty() {
                    // Reasoning exhausted max_tokens before emitting any visible reply or tool call:
                    // avoid bloating history with a giant truncated CoT, replace any prior cutoff
                    // steer instead of stacking duplicates, and hand off the final ~800 chars of
                    // thought so the model emits a small incremental bash step instead of restarting.
                    if state.session.messages.last().is_some_and(|m| {
                        m.get("content").and_then(Value::as_str).is_some_and(|s| {
                            s.starts_with("[harness] previous step hit max_tokens")
                        })
                    }) {
                        state.session.messages.pop();
                    }
                    let tail = step_out
                        .assistant_message
                        .get("reasoning_content")
                        .and_then(Value::as_str)
                        .map(|rc| tail_chars(rc.trim(), 800))
                        .unwrap_or("");
                    let limit_label = rt
                        .cfg
                        .max_tokens
                        .map(|n| format!(" ({n})"))
                        .unwrap_or_default();
                    let note = if tail.is_empty() {
                        format!(
                            "[harness] previous step hit max_tokens{limit_label} while thinking before emitting a tool call or reply; stop planning everything at once and emit a small, concrete bash tool call or concise answer now."
                        )
                    } else {
                        format!(
                            "[harness] previous step hit max_tokens{limit_label} while thinking before emitting a tool call (thought ended with: \"...{tail}\"). Do NOT re-derive from scratch — immediately emit a small, concrete bash tool call to write/test the next piece and iterate incrementally."
                        )
                    };
                    append_steer_message(rt.cfg.protocol, &mut state.session.messages, &note);
                } else {
                    state.session.messages.push(step_out.assistant_message);
                    append_steer_message(
                        rt.cfg.protocol,
                        &mut state.session.messages,
                        "[harness] previous response was cut off at max_tokens; continue concisely from where you left off (or call bash if work remains).",
                    );
                }
                rt.store.save_checkpoint(state.session_id, state.session);
                continue;
            }
            if step_out.text.trim().is_empty()
                && step_out.stop_reason != StopReason::MaxTokens
                && empty_retries < MAX_EMPTY_RETRIES
            {
                empty_retries += 1;
                continue;
            }
            let mut reply = step_out.text;
            if step_out.stop_reason == StopReason::MaxTokens {
                reply.push_str("\n\n[harness: response cut off at max_tokens limit]");
            }
            state.session.messages.push(step_out.assistant_message);
            rt.store.save_checkpoint(state.session_id, state.session);
            return Ok((reply, state.served_model, state.stats));
        }
        max_tokens_retries = 0;

        // 6) Execute tool waves with live cancel watching, record results, and checkpoint.
        let tool_ctx = ToolContext {
            turn_deadline: gov.deadline,
            cancelled: &gov.cancelled,
        };
        let mut outputs =
            run_tools_with_cancel_watch(&step_out.tool_calls, req, &rt.cfg.layout, &tool_ctx, &gov);

        completed_steps += 1;
        state.session.messages.push(step_out.assistant_message);

        gov.poll();
        let cancelled_after_tools = gov.is_cancelled();
        let post_steers = gov.take_steers();
        let combined_steer = (!post_steers.is_empty()).then(|| post_steers.join("\n\n"));

        // Resource signal on longer turns (0 overhead on quick 1-3 step turns): append a single
        // compact budget/clock line to the last tool output so the model can pace itself honestly
        // without adding an extra user message or breaking KV prompt caching.
        let elapsed_secs = gov.started.elapsed().as_secs();
        if !cancelled_after_tools
            && (completed_steps >= BUDGET_SIGNAL_MIN_STEPS
                || elapsed_secs >= BUDGET_SIGNAL_MIN_ELAPSED_SECS)
        {
            if let Some(last_out) = outputs.last_mut() {
                if !last_out.text.is_empty() && !last_out.text.ends_with('\n') {
                    last_out.text.push('\n');
                }
                last_out.text.push_str(&format!(
                    "[budget: step {completed_steps}/{} | elapsed {elapsed_secs}s/{}s]",
                    rt.cfg.max_tool_steps, gov.turn_budget_secs
                ));
            }
        }

        let mut note_parts: Vec<String> = Vec::new();
        if step_out.stop_reason == StopReason::MaxTokens {
            note_parts
                .push("[harness] previous assistant response was cut off at max_tokens".into());
        }
        let remaining_steps = rt.cfg.max_tool_steps.saturating_sub(completed_steps);
        if !cancelled_after_tools && remaining_steps > 0 && remaining_steps <= 2 {
            note_parts.push(format!(
                "[harness] {remaining_steps} tool step(s) left before wrap-up"
            ));
        }
        let rem_secs = gov
            .deadline
            .saturating_duration_since(Instant::now())
            .as_secs();
        if !cancelled_after_tools
            && !time_warned
            && gov.turn_budget_secs >= MIN_BUDGET_FOR_TIME_WARN_SECS
            && rem_secs > 0
            && rem_secs <= LOW_TIME_WARN_SECS
        {
            time_warned = true;
            note_parts.push(format!(
                "[harness] ~{rem_secs}s left in turn budget; finalize required files and verification now"
            ));
        }
        let note = (!note_parts.is_empty()).then(|| note_parts.join("\n"));

        append_tool_results(
            rt.cfg.protocol,
            &mut state.session.messages,
            &step_out.tool_calls,
            outputs,
            combined_steer,
            note,
        );
        rt.store.save_checkpoint(state.session_id, state.session);

        if cancelled_after_tools {
            return Ok((
                "(turn cancelled)".to_string(),
                state.served_model,
                state.stats,
            ));
        }
    }
}

fn tail_chars(s: &str, max_bytes: usize) -> &str {
    if s.len() <= max_bytes {
        return s;
    }
    let start = s.ceil_char_boundary(s.len() - max_bytes);
    &s[start..]
}

fn is_context_overflow_err(err: &str) -> bool {
    if !err.contains("API HTTP 400") && !err.contains("API HTTP 413") {
        return false;
    }
    let lower = err.to_ascii_lowercase();
    lower.contains("context_length")
        || lower.contains("maximum context")
        || lower.contains("too many tokens")
        || lower.contains("prompt is too long")
        || lower.contains("context window")
}

fn is_vision_unsupported_err(err: &str) -> bool {
    if !err.contains("API HTTP 400") && !err.contains("API HTTP 422") {
        return false;
    }
    let lower = err.to_ascii_lowercase();
    lower.contains("image_url")
        || lower.contains("multimodal")
        || lower.contains("vision")
        || (lower.contains("image") && (lower.contains("not support") || lower.contains("invalid")))
}

fn run_tools_with_cancel_watch(
    calls: &[crate::api_engine::wire::ToolCall],
    req: &TurnRequest<'_>,
    layout: &crate::store::Layout,
    tool_ctx: &ToolContext<'_>,
    gov: &TurnGovernor<'_>,
) -> Vec<ToolOutput> {
    if req.poll_interrupt.is_none() {
        return execute_tool_batch(calls, req, layout, tool_ctx);
    }
    let tools_done = (Mutex::new(false), Condvar::new());
    thread::scope(|scope| {
        let _watcher = scope.spawn(|| {
            let (lock, cvar) = &tools_done;
            let mut done = lock.lock().expect("tools_done lock poisoned");
            while !*done && !gov.is_cancelled() {
                let (guard, _) = cvar
                    .wait_timeout(done, CANCEL_WATCH_POLL)
                    .expect("tools_done cvar poisoned");
                done = guard;
                if !*done {
                    drop(done);
                    gov.poll();
                    done = lock.lock().expect("tools_done lock poisoned");
                }
            }
        });
        let outputs = execute_tool_batch(calls, req, layout, tool_ctx);
        {
            let (lock, cvar) = &tools_done;
            let mut done = lock.lock().expect("tools_done lock poisoned");
            *done = true;
            cvar.notify_all();
        }
        outputs
    })
}
