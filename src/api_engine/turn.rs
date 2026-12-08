//! Unified single step loop, [`TurnGovernor`], [`Meter`], and opt-in summarising compaction.
//!
//! Replaces the duplicated OpenAI and Anthropic loops with one protocol-agnostic turn engine:
//! - Checkpoints every completed step synchronously via [`SessionStore`]
//! - Handles `TurnInterrupt::Cancel` and `TurnInterrupt::Steer` at every boundary (including
//!   step entry AND during long-running tool execution so no steer is ever dropped)
//! - Treats step and wall-clock budgets as graceful wrap-up stops instead of throwing away work
//! - Retries transient HTTP errors, premature SSE EOF, and empty replies in-loop without
//!   re-executing side-effecting tools

use crate::api_engine::session::{
    format_trim_note, history_char_len, split_for_summary, trim_history_low_water, SessionStore,
    StoredSession, TrimReport, TurnStepStats,
};
use crate::api_engine::tools::{
    classify_tool_effect, execute_one_tool, finish_tool_batch, truncate_chars, ToolContext,
    ToolEffect,
};
use crate::api_engine::wire::{
    append_steer_message, append_tool_results, build_request_body, encode_harness_note,
    encode_user_message, read_step_response, RequestOptions, StepOutput, StopReason, ToolCall,
};
use crate::api_engine::{ApiConfig, ApiProtocol, CompactionMode, MeterMode, ReasoningMode};
use crate::engine::{TurnInterrupt, TurnRequest};
use crate::error::{Error, Result};
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::io;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Condvar, Mutex};
use std::thread;
use std::time::{Duration, Instant};

const MAX_RETRY_AFTER_MS: u64 = 5_000;
const MAX_EMPTY_RETRIES: usize = 2;
const MAX_EOF_RETRIES: usize = 2;
const CANCEL_WATCH_POLL: Duration = Duration::from_millis(25);
const ANTHROPIC_VERSION: &str = "2023-06-01";

const COMPACTION_PROMPT: &str = "\
Summarize the conversation above into a concise working-memory checkpoint so the conversation can continue cleanly. \
Preserve verbatim:\n\
1. Standing rules, constraints, persona boundaries, and user preferences (with who stated them).\n\
2. Concrete decisions made, file paths changed, commands run, and verified outcomes.\n\
3. Open tasks, active workers, blockers, and exact IDs/codes needed next.\n\
Be terse and factual; omit noisy command logs already resolved.";

/// Reason a turn stopped gracefully before the model ended naturally.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BudgetStop {
    MaxSteps(usize),
    TurnDeadline(u64),
}

/// Coordinates wall-clock deadline, step limit, cancellation, and lossless live steering for one turn.
pub(super) struct TurnGovernor<'a> {
    started: Instant,
    deadline: Instant,
    turn_budget_secs: u64,
    max_steps: usize,
    cancelled: AtomicBool,
    pending_steers: Mutex<Vec<String>>,
    poll_interrupt: Option<crate::engine::InterruptCallback<'a>>,
}

impl<'a> TurnGovernor<'a> {
    pub(super) fn new(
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

    /// Poll the kernel interrupt hook once, recording any `Cancel` or buffering any `Steer`
    /// so no steer message can ever be lost.
    pub(super) fn poll(&self) {
        if self.cancelled.load(Ordering::Relaxed) {
            return;
        }
        if let Some(cb) = self.poll_interrupt {
            if let Some(sig) = cb() {
                match sig {
                    TurnInterrupt::Cancel => {
                        self.cancelled.store(true, Ordering::Relaxed);
                    }
                    TurnInterrupt::Steer(text) => {
                        self.pending_steers
                            .lock()
                            .expect("steer buffer lock poisoned")
                            .push(text);
                    }
                }
            }
        }
    }

    pub(super) fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::Relaxed)
    }

    pub(super) fn take_steers(&self) -> Vec<String> {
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

    fn elapsed_secs(&self) -> u64 {
        self.started.elapsed().as_secs()
    }
}

/// Format one compact, append-only harness meter note (omits `$` unless priced).
pub(super) fn format_meter_line(
    step: usize,
    max_steps: usize,
    session: &StoredSession,
    elapsed_secs: u64,
    turn_budget_secs: u64,
) -> String {
    let u = &session.usage;
    let ctx = if u.last_context_tokens > 0 {
        format!("{} tok", u.last_context_tokens)
    } else {
        format!("~{} chars", history_char_len(&session.messages))
    };
    let cache_part = match u.cache_hit_pct {
        Some(pct) if u.cache_read_tokens > 0 => {
            format!(" (cached {}, {pct:.1}%)", u.cache_read_tokens)
        }
        _ if u.cache_read_tokens > 0 => format!(" (cached {})", u.cache_read_tokens),
        _ => String::new(),
    };
    format!(
        "[harness] step {step}/{max_steps} | context {ctx} | session in {}{cache_part} out {} | {elapsed_secs}s / {turn_budget_secs}s",
        u.input_tokens, u.output_tokens
    )
}

/// Mutable per-turn session & accounting state shared across steps and wrap-up.
struct TurnState<'a> {
    session_id: &'a str,
    session: &'a mut StoredSession,
    active_turn_start: usize,
    stats: TurnStepStats,
    served_model: Option<String>,
}

/// HTTP transport and runtime flags shared across calls inside [`run_unified_turn`].
pub(super) struct TurnRuntime<'a> {
    pub(super) cfg: &'a ApiConfig,
    pub(super) http: &'a ureq::Agent,
    pub(super) store: &'a SessionStore,
    pub(super) stream_options_supported: &'a AtomicBool,
    pub(super) reasoning_required: &'a AtomicBool,
}

impl TurnRuntime<'_> {
    fn post_stream_raw(&self, url: &str, body: &Value) -> Result<ureq::Response> {
        let payload = serde_json::to_string(body)?;
        let mut backoff_ms = 250u64;
        for attempt in 0..3 {
            let mut req = self.http.post(url).set("Content-Type", "application/json");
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
                    let retryable =
                        code == 429 || code == 500 || code == 502 || code == 503 || code == 529;
                    if retryable && attempt < 2 {
                        let wait = retry_after.unwrap_or(backoff_ms).min(MAX_RETRY_AFTER_MS);
                        thread::sleep(Duration::from_millis(wait));
                        backoff_ms = (backoff_ms * 2).min(MAX_RETRY_AFTER_MS);
                        continue;
                    }
                    return Err(Error::msg(format!(
                        "API HTTP {code}: {}",
                        truncate_chars(&detail, 320)
                    )));
                }
                Err(ureq::Error::Transport(tr)) => {
                    if attempt < 2 {
                        thread::sleep(Duration::from_millis(backoff_ms));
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

    fn effective_reasoning_mode(&self) -> ReasoningMode {
        if self.cfg.reasoning_mode == ReasoningMode::Off
            && self.reasoning_required.load(Ordering::Relaxed)
        {
            ReasoningMode::Turn
        } else {
            self.cfg.reasoning_mode
        }
    }

    /// Execute one model API call with automatic `stream_options` / `reasoning_content` 400 fallback
    /// and premature-EOF retry.
    fn call_model_step(
        &self,
        url: &str,
        session: &StoredSession,
        opts: RequestOptions,
        req: &TurnRequest<'_>,
        tool_ctx: &ToolContext<'_>,
        allow_speculative_tools: bool,
    ) -> Result<(StepOutput, Vec<String>)> {
        let mut eof_retries = 0usize;
        loop {
            let mut effective_opts = opts;
            effective_opts.include_stream_usage = opts.include_stream_usage
                && self.cfg.protocol == ApiProtocol::OpenAi
                && self.stream_options_supported.load(Ordering::Relaxed);
            effective_opts.reasoning_mode = self.effective_reasoning_mode();
            let body = build_request_body(
                self.cfg,
                session.system.as_deref(),
                &session.messages,
                effective_opts,
            );
            let resp = match self.post_stream_raw(url, &body) {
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
                        && effective_opts.reasoning_mode == ReasoningMode::Off
                        && err.to_string().contains("API HTTP 400")
                        && err.to_string().contains("reasoning_content") =>
                {
                    self.reasoning_required.store(true, Ordering::Relaxed);
                    continue;
                }
                Err(err) => return Err(err),
            };

            let layout = &self.cfg.layout;
            let (step_out, outputs) = thread::scope(|scope| -> Result<_> {
                let mut in_flight: BTreeMap<usize, thread::ScopedJoinHandle<'_, String>> =
                    BTreeMap::new();
                let mut saw_file_write = false;
                let mut on_ready = |call: ToolCall| {
                    if !allow_speculative_tools || saw_file_write {
                        return;
                    }
                    let eff = classify_tool_effect(&call, req.workdir, layout.root(), req.env);
                    if matches!(eff, ToolEffect::FileWrite(_)) {
                        saw_file_write = true;
                        return;
                    }
                    let stream_idx = call.stream_index;
                    in_flight.entry(stream_idx).or_insert_with(|| {
                        scope.spawn(move || execute_one_tool(&call, req, layout, tool_ctx))
                    });
                };

                let ready_cb = allow_speculative_tools
                    .then_some(&mut on_ready as crate::api_engine::wire::ToolReadyCallback<'_>);
                let step_out = read_step_response(self.cfg.protocol, resp, req.on_delta, ready_cb)?;
                if step_out.stop_reason == StopReason::PrematureEof
                    || step_out.stop_reason == StopReason::Refusal
                {
                    // Drain any speculative handles safely before discarding the incomplete response.
                    for (_, h) in in_flight {
                        let _ = h.join();
                    }
                    return Ok((step_out, Vec::new()));
                }
                if step_out.tool_calls.is_empty() {
                    for (_, h) in in_flight {
                        let _ = h.join();
                    }
                    return Ok((step_out, Vec::new()));
                }
                let outputs =
                    finish_tool_batch(&step_out.tool_calls, in_flight, req, layout, tool_ctx);
                Ok((step_out, outputs))
            })?;

            if step_out.stop_reason == StopReason::PrematureEof && eof_retries < MAX_EOF_RETRIES {
                eof_retries += 1;
                thread::sleep(Duration::from_millis(250 * eof_retries as u64));
                continue;
            }
            if step_out.stop_reason == StopReason::PrematureEof {
                return Err(Error::msg(
                    "LLM SSE stream ended prematurely without completion marker",
                ));
            }
            return Ok((step_out, outputs));
        }
    }

    /// Pre-request context planner: keeps history within budget before every API call, using
    /// either opt-in summarising compaction or 70% low-water-mark trimming with archival + notice.
    fn enforce_context_budget(
        &self,
        url: &str,
        session_id: &str,
        session: &mut StoredSession,
        active_turn_start: &mut usize,
        stats: &mut TurnStepStats,
    ) {
        let over_chars = history_char_len(&session.messages) > self.cfg.max_history_chars;
        let over_msgs = self
            .cfg
            .max_history_msgs
            .is_some_and(|cap| session.messages.len() > cap);
        if !over_chars && !over_msgs {
            return;
        }

        // Opt-in summarising compaction (Freehand `compaction.py` pattern for weaker models).
        if self.cfg.compaction == CompactionMode::Summarize && over_chars {
            let keep_recent = (self.cfg.max_history_chars / 3).max(2_000);
            if let Some((prefix, recent)) =
                split_for_summary(&session.messages, keep_recent, self.cfg.protocol)
            {
                let prefix_chars = history_char_len(&prefix);
                if let Some((summary, summary_usage)) = self.run_summary_call(url, &prefix) {
                    stats.add_step(summary_usage);
                    session.usage.record_step(summary_usage);
                    if !summary.trim().is_empty() && summary.len() < prefix_chars {
                        let archive = self.store.archive_messages(session_id, &prefix);
                        let note = match archive {
                            Some(p) => format!(
                                "[Context checkpoint summarized from {} earlier messages; full archive at {}]",
                                prefix.len(),
                                p.display()
                            ),
                            None => format!(
                                "[Context checkpoint summarized from {} earlier messages]",
                                prefix.len()
                            ),
                        };
                        let mut compacted = Vec::with_capacity(recent.len() + 2);
                        compacted.push(encode_user_message(self.cfg.protocol, &note));
                        compacted.push(match self.cfg.protocol {
                            ApiProtocol::OpenAi => {
                                json!({ "role": "assistant", "content": summary })
                            }
                            ApiProtocol::Anthropic => json!({
                                "role": "assistant",
                                "content": [{ "type": "text", "text": summary }],
                            }),
                        });
                        let removed = prefix.len();
                        let added = 2usize;
                        compacted.extend(recent);
                        session.messages = compacted;
                        *active_turn_start = active_turn_start
                            .saturating_sub(removed)
                            .saturating_add(added)
                            .min(session.messages.len());
                        self.store.save_checkpoint(session_id, session);
                        return;
                    }
                }
            }
        }

        // Default (or fallback): 70% low-water-mark trim on clean user-turn boundaries + archive + note.
        let (dropped, dropped_chars) = trim_history_low_water(
            &mut session.messages,
            self.cfg.max_history_chars,
            self.cfg.max_history_msgs,
            self.cfg.protocol,
        );
        if !dropped.is_empty() {
            let dropped_count = dropped.len();
            let archive_path = self.store.archive_messages(session_id, &dropped);
            *active_turn_start = active_turn_start
                .saturating_sub(dropped_count)
                .min(session.messages.len());
            let note = format_trim_note(&TrimReport {
                dropped_messages: dropped_count,
                dropped_chars,
                archive_path,
            });
            session
                .messages
                .insert(0, encode_harness_note(self.cfg.protocol, &note));
            *active_turn_start = active_turn_start.saturating_add(1);
            self.store.save_checkpoint(session_id, session);
        }
    }

    fn run_summary_call(
        &self,
        url: &str,
        prefix: &[Value],
    ) -> Option<(String, crate::api_engine::wire::StepUsage)> {
        let mut msgs = prefix.to_vec();
        msgs.push(encode_user_message(self.cfg.protocol, COMPACTION_PROMPT));
        let body = build_request_body(
            self.cfg,
            Some("You create concise, high-fidelity conversation checkpoints."),
            &msgs,
            RequestOptions {
                allow_tools: false,
                include_stream_usage: self.cfg.protocol == ApiProtocol::OpenAi
                    && self.stream_options_supported.load(Ordering::Relaxed),
                active_turn_start: msgs.len(),
                reasoning_mode: ReasoningMode::Off,
            },
        );
        let resp = self.post_stream_raw(url, &body).ok()?;
        let out = read_step_response(self.cfg.protocol, resp, None, None).ok()?;
        if out.stop_reason == StopReason::PrematureEof || out.stop_reason == StopReason::Refusal {
            return None;
        }
        Some((out.text, out.usage))
    }

    /// Perform one tool-less wrap-up call when step or wall-clock budget expires so all completed
    /// work is preserved and summarized for the user instead of discarded.
    fn graceful_wrap_up(
        &self,
        url: &str,
        state: &mut TurnState<'_>,
        stop: BudgetStop,
        req: &TurnRequest<'_>,
    ) -> String {
        let reason = match stop {
            BudgetStop::MaxSteps(n) => format!("step limit ({n} tool steps) reached"),
            BudgetStop::TurnDeadline(s) => format!("turn time budget ({s}s) reached"),
        };
        let prompt = format!(
            "[harness] {reason}; tools are disabled for this final message. Briefly summarize what you completed, what remains, and any file paths or worker names."
        );
        state
            .session
            .messages
            .push(encode_harness_note(self.cfg.protocol, &prompt));
        self.store.save_checkpoint(state.session_id, state.session);

        let dummy_cancel = AtomicBool::new(false);
        let dummy_ctx = ToolContext {
            default_bash_timeout: self.cfg.default_bash_timeout,
            max_bash_timeout: self.cfg.max_bash_timeout,
            turn_deadline: Instant::now() + Duration::from_secs(30),
            cancelled: &dummy_cancel,
        };
        match self.call_model_step(
            url,
            state.session,
            RequestOptions {
                allow_tools: false,
                include_stream_usage: true,
                active_turn_start: state.active_turn_start,
                reasoning_mode: self.effective_reasoning_mode(),
            },
            req,
            &dummy_ctx,
            false,
        ) {
            Ok((out, _)) if !out.text.trim().is_empty() => {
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
    let mut completed_steps = 0usize;

    // Checkpoint the newly appended user prompt immediately before hitting the API.
    rt.store.save_checkpoint(state.session_id, state.session);

    loop {
        // 1) Poll at step entry — honor BOTH Cancel AND Steer (never drop a step-entry steer!).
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

        // 2) Check turn step & wall-clock budgets -> graceful wrap-up instead of fatal discard!
        if let Some(stop) = gov.check_budget(completed_steps) {
            let reply = rt.graceful_wrap_up(&url, &mut state, stop, req);
            return Ok((reply, state.served_model, state.stats));
        }

        // 3) Pre-request context planning (low-water-mark trim or opt-in summarisation).
        rt.enforce_context_budget(
            &url,
            state.session_id,
            state.session,
            &mut state.active_turn_start,
            &mut state.stats,
        );

        // 4) Run one model step + effect-safe tool execution with live cancel watching.
        let tool_ctx = ToolContext {
            default_bash_timeout: rt.cfg.default_bash_timeout,
            max_bash_timeout: rt.cfg.max_bash_timeout,
            turn_deadline: gov.deadline,
            cancelled: &gov.cancelled,
        };
        let step_done = (Mutex::new(false), Condvar::new());
        let call_res = thread::scope(|watch_scope| {
            let _watcher = req.poll_interrupt.map(|_| {
                watch_scope.spawn(|| {
                    let (lock, cvar) = &step_done;
                    let mut done = lock.lock().expect("step_done lock poisoned");
                    while !*done && !gov.is_cancelled() {
                        let (guard, _) = cvar
                            .wait_timeout(done, CANCEL_WATCH_POLL)
                            .expect("step_done cvar poisoned");
                        done = guard;
                        if !*done {
                            // Drop lock before calling user interrupt callback.
                            drop(done);
                            gov.poll();
                            done = lock.lock().expect("step_done lock poisoned");
                        }
                    }
                })
            });
            let res = rt.call_model_step(
                &url,
                state.session,
                RequestOptions {
                    allow_tools: true,
                    include_stream_usage: true,
                    active_turn_start: state.active_turn_start,
                    reasoning_mode: rt.effective_reasoning_mode(),
                },
                req,
                &tool_ctx,
                true,
            );
            {
                let (lock, cvar) = &step_done;
                let mut done = lock.lock().expect("step_done lock poisoned");
                *done = true;
                cvar.notify_all();
            }
            res
        });

        let (step_out, outputs) = match call_res {
            Ok(pair) => pair,
            Err(err) => {
                // Save checkpoint before returning error so earlier completed tool steps survive!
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

        // 5) Final assistant message (no tool calls)
        if step_out.tool_calls.is_empty() {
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

        // 6) Record completed assistant tool-call turn + tool results + optional meter/steer, then checkpoint!
        completed_steps += 1;
        state.session.messages.push(step_out.assistant_message);

        gov.poll();
        let cancelled_after_tools = gov.is_cancelled();
        let post_steers = gov.take_steers();
        let combined_steer = (!post_steers.is_empty()).then(|| post_steers.join("\n\n"));

        let mut note_parts: Vec<String> = Vec::new();
        if step_out.stop_reason == StopReason::MaxTokens {
            note_parts
                .push("[harness] previous assistant response was cut off at max_tokens".into());
        }
        let emit_meter = !cancelled_after_tools
            && match rt.cfg.meter_mode {
                MeterMode::Off => false,
                MeterMode::Step => true,
                MeterMode::Pressure => {
                    completed_steps.saturating_mul(2) >= rt.cfg.max_tool_steps
                        || gov.elapsed_secs().saturating_mul(2) >= gov.turn_budget_secs
                        || history_char_len(&state.session.messages).saturating_mul(10)
                            >= rt.cfg.max_history_chars.saturating_mul(7)
                }
            };
        if emit_meter {
            note_parts.push(format_meter_line(
                completed_steps,
                rt.cfg.max_tool_steps,
                state.session,
                gov.elapsed_secs(),
                gov.turn_budget_secs,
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
