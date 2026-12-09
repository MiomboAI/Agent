//! Unified straight-line step loop (`call model -> run tool waves -> checkpoint`) and
//! [`TurnGovernor`] (step/wall-clock limits, lossless live steering, and cancellation).

use crate::api_engine::session::{
    format_trim_note, trim_history_low_water, SessionStore, StoredSession, TrimReport,
    TurnStepStats,
};
use crate::api_engine::tools::{execute_tool_batch, truncate_chars, ToolContext};
use crate::api_engine::wire::{
    append_steer_message, append_tool_results, build_request_body, encode_harness_note,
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

const MAX_RETRY_AFTER_MS: u64 = 5_000;
const MAX_EMPTY_RETRIES: usize = 2;
const MAX_EOF_RETRIES: usize = 2;
const CANCEL_WATCH_POLL: Duration = Duration::from_millis(25);
const ANTHROPIC_VERSION: &str = "2023-06-01";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BudgetStop {
    MaxSteps(usize),
    TurnDeadline(u64),
}

/// Coordinates wall-clock deadline, step limit, cancellation, and lossless live steering for one turn.
struct TurnGovernor<'a> {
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
        Self {
            deadline: Instant::now() + turn_budget,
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
    pub(super) reasoning_required: &'a AtomicBool,
}

impl TurnRuntime<'_> {
    fn post_stream_raw(&self, url: &str, session_id: &str, body: &Value) -> Result<ureq::Response> {
        let payload = serde_json::to_string(body)?;
        let mut backoff_ms = 250u64;
        for attempt in 0..3 {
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

    /// Execute one pure model API call with automatic `stream_options` / `reasoning_content` 400
    /// fallback and premature-EOF retry (zero side-effecting tools run before stream completion).
    fn call_model_step(
        &self,
        url: &str,
        session_id: &str,
        session: &StoredSession,
        opts: RequestOptions,
        req: &TurnRequest<'_>,
    ) -> Result<StepOutput> {
        let mut eof_retries = 0usize;
        loop {
            let mut effective_opts = opts;
            effective_opts.include_stream_usage = opts.include_stream_usage
                && self.cfg.protocol == ApiProtocol::OpenAi
                && self.stream_options_supported.load(Ordering::Relaxed);
            effective_opts.send_active_reasoning = self.cfg.protocol == ApiProtocol::OpenAi
                && self.reasoning_required.load(Ordering::Relaxed);
            let body = build_request_body(
                self.cfg,
                session.system.as_deref(),
                &session.messages,
                effective_opts,
            );
            let resp = match self.post_stream_raw(url, session_id, &body) {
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
                        && !effective_opts.send_active_reasoning
                        && err.to_string().contains("API HTTP 400")
                        && err.to_string().contains("reasoning_content") =>
                {
                    self.reasoning_required.store(true, Ordering::Relaxed);
                    continue;
                }
                Err(err) => return Err(err),
            };

            let step_out = read_step_response(self.cfg.protocol, resp, req.on_delta)?;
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
            return Ok(step_out);
        }
    }

    /// Keep history within `max_history_chars` using a 70% low-water-mark cut + lossless archive.
    fn enforce_context_budget(&self, state: &mut TurnState<'_>) {
        let (dropped, dropped_chars) = trim_history_low_water(
            &mut state.session.messages,
            self.cfg.max_history_chars,
            self.cfg.protocol,
        );
        if dropped.is_empty() {
            return;
        }
        let dropped_count = dropped.len();
        let archive_path = self.store.archive_messages(state.session_id, &dropped);
        state.active_turn_start = state
            .active_turn_start
            .saturating_sub(dropped_count)
            .min(state.session.messages.len());
        let note = format_trim_note(&TrimReport {
            dropped_messages: dropped_count,
            dropped_chars,
            archive_path,
        });
        state
            .session
            .messages
            .insert(0, encode_harness_note(self.cfg.protocol, &note));
        state.active_turn_start = state.active_turn_start.saturating_add(1);
        self.store.save_checkpoint(state.session_id, state.session);
    }

    /// Perform one tool-less wrap-up call when step or wall-clock budget expires so completed work
    /// is preserved and summarized for the user instead of discarded.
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

        match self.call_model_step(
            url,
            state.session_id,
            state.session,
            RequestOptions {
                allow_tools: false,
                include_stream_usage: true,
                active_turn_start: state.active_turn_start,
                send_active_reasoning: false,
            },
            req,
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
            let reply = rt.graceful_wrap_up(&url, &mut state, stop, req);
            return Ok((reply, state.served_model, state.stats));
        }

        // 3) Keep history within budget (70% low-water-mark trim + archive).
        rt.enforce_context_budget(&mut state);

        // 4) Pure model call (complete SSE/JSON before executing any side-effecting tool).
        let step_out = match rt.call_model_step(
            &url,
            state.session_id,
            state.session,
            RequestOptions {
                allow_tools: true,
                include_stream_usage: true,
                active_turn_start: state.active_turn_start,
                send_active_reasoning: false,
            },
            req,
        ) {
            Ok(out) => out,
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

        // 5) Final assistant message (no tool calls).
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

        // 6) Execute tool waves with live cancel watching, record results, and checkpoint.
        let tool_ctx = ToolContext {
            turn_deadline: gov.deadline,
            cancelled: &gov.cancelled,
        };
        let outputs =
            run_tools_with_cancel_watch(&step_out.tool_calls, req, &rt.cfg.layout, &tool_ctx, &gov);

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
        let remaining_steps = rt.cfg.max_tool_steps.saturating_sub(completed_steps);
        if !cancelled_after_tools && remaining_steps > 0 && remaining_steps <= 2 {
            note_parts.push(format!(
                "[harness] {remaining_steps} tool step(s) left before wrap-up"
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

fn run_tools_with_cancel_watch(
    calls: &[crate::api_engine::wire::ToolCall],
    req: &TurnRequest<'_>,
    layout: &crate::store::Layout,
    tool_ctx: &ToolContext<'_>,
    gov: &TurnGovernor<'_>,
) -> Vec<String> {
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
