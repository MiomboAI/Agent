//! Unified straight-line step loop (`call model -> run tool waves -> checkpoint`) and
//! [`TurnGovernor`] (step/wall-clock limits, lossless live steering, and cancellation).

use crate::api_engine::session::{
    format_trim_note, insert_trim_notice, message_char_len, trim_history_low_water, SessionStore,
    StoredSession, TrimReport, TurnStepStats,
};
use crate::api_engine::tools::{execute_tool_batch, truncate_chars, ToolContext, ToolOutput};
use crate::api_engine::wire::{
    append_steer_message, append_tool_results, build_request_body, count_images_in_messages,
    evict_oldest_images_in_messages, messages_contain_images, read_step_response,
    remove_trailing_harness_note, RequestOptions, StepOutput, StopReason, StreamAbort, ToolMode,
};
use crate::api_engine::{
    ApiConfig, ApiProtocol, DEFAULT_ANTHROPIC_MAX_TOKENS, FALLBACK_ANTHROPIC_MAX_TOKENS,
    MIN_MAX_HISTORY_CHARS,
};
use crate::engine::{InterruptMask, StreamCallback, TurnInterrupt, TurnRequest};
use crate::error::{Error, ErrorKind, Result};
use crate::store::{fnv1a_u64, now_ms, ProgressTask, TaskStatus, TurnProgress};
use serde_json::Value;
use std::io;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Condvar, Mutex};
use std::thread;
use std::time::{Duration, Instant};

const MAX_RETRY_AFTER_MS: u64 = 15_000;
const MAX_HTTP_ATTEMPTS: usize = 5;
const MAX_COMPAT_RETRIES: usize = 8;
const MAX_EMPTY_RETRIES: usize = 2;
const MAX_TRUNCATED_RETRIES: usize = 3;
const MAX_EOF_RETRIES: usize = 2;
const MAX_ACTIVE_INLINE_IMAGES: usize = 4;
const LOW_TIME_WARN_SECS: u64 = 90;
const MIN_BUDGET_FOR_TIME_WARN_SECS: u64 = 120;
const BUDGET_SIGNAL_MIN_STEPS: usize = 4;
const BUDGET_SIGNAL_MIN_ELAPSED_SECS: u64 = 30;
const BUDGET_SIGNAL_MIN_CTX_PCT: usize = 70;
const WRAP_UP_GRACE: Duration = Duration::from_secs(20);
const CANCEL_WATCH_POLL: Duration = Duration::from_millis(25);
const ANTHROPIC_VERSION: &str = "2023-06-01";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BudgetStop {
    MaxSteps(usize),
    TurnDeadline(u64),
}

enum ApiCallError {
    Http { status: u16, detail: String },
    Cancelled,
    Other(Error),
}

impl ApiCallError {
    fn into_error(self) -> Error {
        match self {
            Self::Http { status, detail } => Error::msg(format!(
                "API HTTP {status}: {}",
                truncate_chars(&detail, 320)
            )),
            Self::Cancelled => Error::cancelled("cancelled or turn deadline reached"),
            Self::Other(err) => err,
        }
    }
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

    /// Build a bounded grace-period governor for `graceful_wrap_up` so a `TurnDeadline` wrap-up
    /// gets a dedicated 20s window to complete and retry transient errors while honoring `Cancel`.
    fn for_wrap_up(&self, grace: Duration) -> Self {
        let now = Instant::now();
        Self {
            started: self.started,
            deadline: now + grace,
            turn_budget_secs: self.turn_budget_secs,
            max_steps: self.max_steps,
            cancelled: AtomicBool::new(self.is_cancelled()),
            pending_steers: Mutex::new(Vec::new()),
            poll_interrupt: self.poll_interrupt,
        }
    }

    fn poll_with(&self, mask: InterruptMask) {
        if self.cancelled.load(Ordering::Relaxed) {
            return;
        }
        if let Some(cb) = self.poll_interrupt {
            if let Some(sig) = cb(mask) {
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

    fn poll_cancel_only(&self) {
        self.poll_with(InterruptMask::CancelOnly);
    }

    fn poll_all(&self) {
        self.poll_with(InterruptMask::CancelOrSteer);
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

/// HTTP transport and auto-detected protocol capability flags shared across calls inside [`run_unified_turn`].
pub(super) struct TurnRuntime<'a> {
    pub(super) cfg: &'a ApiConfig,
    pub(super) http: &'a ureq::Agent,
    pub(super) store: &'a SessionStore,
    pub(super) stream_options_supported: &'a AtomicBool,
    pub(super) send_active_reasoning: &'a AtomicBool,
    pub(super) vision_supported: &'a AtomicBool,
    pub(super) use_max_completion_tokens: &'a AtomicBool,
    pub(super) effort_supported: &'a AtomicBool,
    pub(super) adaptive_thinking_supported: &'a AtomicBool,
    pub(super) anthropic_max_tokens_fallback: &'a AtomicBool,
    pub(super) tool_choice_none_supported: &'a AtomicBool,
}

impl TurnRuntime<'_> {
    fn sleep_cancel_aware(dur: Duration, gov: &TurnGovernor<'_>) -> bool {
        let wake = Instant::now() + dur;
        while Instant::now() < wake {
            gov.poll_cancel_only();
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
    ) -> std::result::Result<ureq::Response, ApiCallError> {
        let payload = serde_json::to_string(body).map_err(|e| ApiCallError::Other(e.into()))?;
        let mut backoff_ms = 500u64;
        for attempt in 0..MAX_HTTP_ATTEMPTS {
            gov.poll_cancel_only();
            if gov.is_cancelled() {
                return Err(ApiCallError::Cancelled);
            }
            let remaining = gov.deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Err(ApiCallError::Cancelled);
            }
            let mut req = self
                .http
                .post(url)
                .timeout(remaining.max(Duration::from_secs(2)))
                .set("Content-Type", "application/json");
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
                    let retry_after = parse_retry_after_ms(&resp);
                    let detail = resp.into_string().unwrap_or_default();
                    let retryable = matches!(
                        code,
                        408 | 429 | 500 | 502 | 503 | 504 | 520 | 522 | 524 | 529
                    );
                    if retryable && attempt + 1 < MAX_HTTP_ATTEMPTS {
                        let wait_ms = retry_after
                            .unwrap_or_else(|| jitter_backoff_ms(backoff_ms, attempt))
                            .min(MAX_RETRY_AFTER_MS);
                        if !Self::sleep_cancel_aware(Duration::from_millis(wait_ms), gov) {
                            return Err(ApiCallError::Cancelled);
                        }
                        backoff_ms = (backoff_ms * 2).min(MAX_RETRY_AFTER_MS);
                        continue;
                    }
                    return Err(ApiCallError::Http {
                        status: code,
                        detail,
                    });
                }
                Err(ureq::Error::Transport(tr)) => {
                    if is_transient_transport(&tr) && attempt + 1 < MAX_HTTP_ATTEMPTS {
                        let wait_ms =
                            jitter_backoff_ms(backoff_ms, attempt).min(MAX_RETRY_AFTER_MS);
                        if !Self::sleep_cancel_aware(Duration::from_millis(wait_ms), gov) {
                            return Err(ApiCallError::Cancelled);
                        }
                        backoff_ms = (backoff_ms * 2).min(MAX_RETRY_AFTER_MS);
                        continue;
                    }
                    return Err(ApiCallError::Other(Error::io(
                        "calling LLM API",
                        io::Error::other(tr.to_string()),
                    )));
                }
            }
        }
        Err(ApiCallError::Other(Error::msg(
            "LLM API request retries exhausted",
        )))
    }

    /// Execute one pure model API call with automatic HTTP 400/422 capability negotiation
    /// (`stream_options`, `reasoning_content`, `max_completion_tokens`, `effort`, `tool_choice`,
    /// tiered multi-image vision recovery) and premature-EOF / mid-stream I/O retry.
    #[allow(clippy::too_many_arguments)]
    fn call_model_step(
        &self,
        url: &str,
        session_id: &str,
        session: &mut StoredSession,
        opts: RequestOptions,
        on_delta: Option<StreamCallback<'_>>,
        gov: &TurnGovernor<'_>,
    ) -> Result<StepOutput> {
        let mut eof_retries = 0usize;
        let mut compat_retries = 0usize;
        loop {
            let mut effective_opts = opts;
            effective_opts.include_stream_usage = opts.include_stream_usage
                && self.cfg.protocol == ApiProtocol::OpenAi
                && self.stream_options_supported.load(Ordering::Relaxed);
            effective_opts.send_active_reasoning = self.cfg.protocol == ApiProtocol::OpenAi
                && self.send_active_reasoning.load(Ordering::Relaxed);
            effective_opts.send_images =
                opts.send_images && self.vision_supported.load(Ordering::Relaxed);
            effective_opts.use_max_completion_tokens = self.cfg.protocol == ApiProtocol::OpenAi
                && self.use_max_completion_tokens.load(Ordering::Relaxed);
            effective_opts.send_effort =
                opts.send_effort && self.effort_supported.load(Ordering::Relaxed);
            effective_opts.send_adaptive_thinking = self.cfg.protocol == ApiProtocol::Anthropic
                && effective_opts.send_effort
                && opts.send_adaptive_thinking
                && self.adaptive_thinking_supported.load(Ordering::Relaxed);
            effective_opts.max_tokens_override = if self.cfg.protocol == ApiProtocol::Anthropic
                && self.anthropic_max_tokens_fallback.load(Ordering::Relaxed)
                && self.cfg.max_tokens == Some(DEFAULT_ANTHROPIC_MAX_TOKENS)
            {
                Some(FALLBACK_ANTHROPIC_MAX_TOKENS)
            } else {
                opts.max_tokens_override
            };
            if effective_opts.tool_mode == ToolMode::DisabledKeepSchema
                && !self.tool_choice_none_supported.load(Ordering::Relaxed)
            {
                effective_opts.tool_mode = ToolMode::OmitTools;
            }

            let body = build_request_body(
                self.cfg,
                session.system.as_deref(),
                &session.messages,
                effective_opts,
            );
            let resp = match self.post_stream_raw(url, session_id, &body, gov) {
                Ok(r) => r,
                Err(ApiCallError::Http {
                    status: status @ (400 | 422),
                    detail,
                }) if compat_retries < MAX_COMPAT_RETRIES => {
                    let lower = detail.to_ascii_lowercase();
                    if effective_opts.include_stream_usage && lower.contains("stream_options") {
                        self.stream_options_supported
                            .store(false, Ordering::Relaxed);
                        eprintln!("api_engine: disabling stream_options after HTTP {status}");
                        compat_retries += 1;
                        continue;
                    }
                    if self.cfg.protocol == ApiProtocol::OpenAi
                        && effective_opts.send_active_reasoning
                        && (lower.contains("reasoning_content")
                            || lower.contains("reasoning_details"))
                    {
                        self.send_active_reasoning.store(false, Ordering::Relaxed);
                        eprintln!("api_engine: disabling reasoning replay after HTTP {status}");
                        compat_retries += 1;
                        continue;
                    }
                    if self.cfg.protocol == ApiProtocol::OpenAi
                        && self.cfg.max_tokens.is_some()
                        && !effective_opts.use_max_completion_tokens
                        && lower.contains("max_completion_tokens")
                    {
                        self.use_max_completion_tokens
                            .store(true, Ordering::Relaxed);
                        eprintln!(
                            "api_engine: switching to max_completion_tokens after HTTP {status}"
                        );
                        compat_retries += 1;
                        continue;
                    }
                    if self.cfg.protocol == ApiProtocol::Anthropic
                        && effective_opts.send_adaptive_thinking
                        && self.cfg.effort.is_some()
                        && (lower.contains("thinking") || lower.contains("adaptive"))
                    {
                        self.adaptive_thinking_supported
                            .store(false, Ordering::Relaxed);
                        eprintln!(
                            "api_engine: disabling adaptive thinking block after HTTP {status}"
                        );
                        compat_retries += 1;
                        continue;
                    }
                    if self.cfg.protocol == ApiProtocol::Anthropic
                        && !self.anthropic_max_tokens_fallback.load(Ordering::Relaxed)
                        && self.cfg.max_tokens == Some(DEFAULT_ANTHROPIC_MAX_TOKENS)
                        && lower.contains("max_tokens")
                    {
                        self.anthropic_max_tokens_fallback
                            .store(true, Ordering::Relaxed);
                        eprintln!(
                            "api_engine: falling back default Anthropic max_tokens to {FALLBACK_ANTHROPIC_MAX_TOKENS} after HTTP {status}"
                        );
                        compat_retries += 1;
                        continue;
                    }
                    if effective_opts.send_effort
                        && self.cfg.effort.is_some()
                        && (lower.contains("reasoning_effort")
                            || lower.contains("output_config")
                            || (lower.contains("effort")
                                && (lower.contains("unsupported")
                                    || lower.contains("unknown")
                                    || lower.contains("invalid"))))
                    {
                        self.effort_supported.store(false, Ordering::Relaxed);
                        eprintln!("api_engine: disabling reasoning effort after HTTP {status}");
                        compat_retries += 1;
                        continue;
                    }
                    if effective_opts.tool_mode == ToolMode::DisabledKeepSchema
                        && lower.contains("tool_choice")
                    {
                        self.tool_choice_none_supported
                            .store(false, Ordering::Relaxed);
                        eprintln!(
                            "api_engine: falling back from tool_choice=none after HTTP {status}"
                        );
                        compat_retries += 1;
                        continue;
                    }
                    if effective_opts.send_images && messages_contain_images(&session.messages) {
                        if is_vision_unsupported_err(&lower) {
                            self.vision_supported.store(false, Ordering::Relaxed);
                            eprintln!("api_engine: disabling inline vision after HTTP {status}");
                            compat_retries += 1;
                            continue;
                        }
                        let img_count = count_images_in_messages(&session.messages);
                        if img_count > 1 && is_possible_multi_image_err(&lower) {
                            let evicted = evict_oldest_images_in_messages(
                                &mut session.messages,
                                1,
                                "[earlier image omitted after provider rejected multi-image payload; re-call view_image if needed]",
                            );
                            if evicted > 0 {
                                self.store.save_checkpoint(session_id, session);
                                compat_retries += 1;
                                continue;
                            }
                        }
                        if img_count >= 1 && is_image_payload_err(&lower) {
                            let evicted = evict_oldest_images_in_messages(
                                &mut session.messages,
                                0,
                                "[image omitted after provider rejected image payload]",
                            );
                            if evicted > 0 {
                                self.store.save_checkpoint(session_id, session);
                                compat_retries += 1;
                                continue;
                            }
                        }
                    }
                    return Err(ApiCallError::Http { status, detail }.into_error());
                }
                Err(err) => return Err(err.into_error()),
            };

            let abort_check = || {
                gov.poll_cancel_only();
                if gov.is_cancelled() {
                    Some(StreamAbort::Cancel)
                } else if Instant::now() >= gov.deadline {
                    Some(StreamAbort::Deadline)
                } else {
                    None
                }
            };
            let step_out = match read_step_response(self.cfg.protocol, resp, on_delta, &abort_check)
            {
                Ok(out) => out,
                Err(err) if err.is_cancelled() || err.kind() == ErrorKind::Timeout => {
                    return Err(err);
                }
                Err(err)
                    if err.kind() == ErrorKind::Io
                        && !gov.is_cancelled()
                        && Instant::now() < gov.deadline
                        && eof_retries < MAX_EOF_RETRIES =>
                {
                    eof_retries += 1;
                    if !Self::sleep_cancel_aware(
                        Duration::from_millis(300 * eof_retries as u64),
                        gov,
                    ) {
                        return Err(if gov.is_cancelled() {
                            Error::cancelled("cancelled during stream retry")
                        } else {
                            Error::timeout("turn deadline reached during stream retry")
                        });
                    }
                    continue;
                }
                Err(err) => return Err(err),
            };
            if step_out.stop_reason == StopReason::PrematureEof && eof_retries < MAX_EOF_RETRIES {
                eof_retries += 1;
                if !Self::sleep_cancel_aware(Duration::from_millis(250 * eof_retries as u64), gov) {
                    return Err(if gov.is_cancelled() {
                        Error::cancelled("cancelled during EOF retry")
                    } else {
                        Error::timeout("turn deadline reached during EOF retry")
                    });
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

    /// Compute the effective character budget for stored history after accounting for the system prompt.
    fn effective_history_budget(&self, session: &StoredSession) -> usize {
        let sys_len = session.system.as_deref().map_or(0, str::len);
        self.cfg
            .max_history_chars
            .saturating_sub(sys_len)
            .max(MIN_MAX_HISTORY_CHARS)
    }

    /// Keep history within `max_chars` using layered 70% low-water-mark compaction/trimming +
    /// lossless `.archive.jsonl` archival. Returns `true` if any messages were trimmed or compacted.
    fn enforce_context_budget(&self, state: &mut TurnState<'_>, max_chars: usize) -> bool {
        let trim =
            trim_history_low_water(&mut state.session.messages, max_chars, self.cfg.protocol);
        if !trim.did_work() {
            return false;
        }
        let archive_path = self
            .store
            .archive_messages(state.session_id, &trim.archived);
        if trim.front_dropped > 0 {
            state.active_turn_start = state
                .active_turn_start
                .saturating_sub(trim.front_dropped)
                .min(state.session.messages.len());
        }
        if trim.inner_dropped > 0 && state.active_turn_start > trim.inner_cut_start {
            let cut_end = trim.inner_cut_start.saturating_add(trim.inner_dropped);
            let removed_before = state
                .active_turn_start
                .min(cut_end)
                .saturating_sub(trim.inner_cut_start);
            state.active_turn_start = state
                .active_turn_start
                .saturating_sub(removed_before)
                .min(state.session.messages.len());
        }
        let note = format_trim_note(&TrimReport {
            dropped_messages: trim.dropped_messages,
            compacted_outputs: trim.compacted_outputs,
            saved_chars: trim.saved_chars,
            archive_path,
        });
        let (insert_idx, added) = insert_trim_notice(
            &mut state.session.messages,
            self.cfg.protocol,
            &note,
            trim.pinned_root,
        );
        if added > 0 && insert_idx <= state.active_turn_start {
            state.active_turn_start = state
                .active_turn_start
                .saturating_add(added)
                .min(state.session.messages.len());
        }
        self.store.save_checkpoint(state.session_id, state.session);
        true
    }

    /// Perform one tool-disabled wrap-up call (with a dedicated 20s grace window and KV-cache-
    /// preserving `ToolMode::DisabledKeepSchema`) when step or wall-clock budget expires so
    /// completed work is preserved and summarized instead of discarded.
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

        let wrap_gov = gov.for_wrap_up(WRAP_UP_GRACE);
        match self.call_model_step(
            url,
            state.session_id,
            state.session,
            RequestOptions {
                tool_mode: ToolMode::DisabledKeepSchema,
                include_stream_usage: true,
                active_turn_start: state.active_turn_start,
                send_active_reasoning: true,
                send_images: true,
                use_max_completion_tokens: false,
                send_effort: true,
                send_adaptive_thinking: true,
                max_tokens_override: None,
            },
            req.on_delta,
            &wrap_gov,
        ) {
            Ok(out) if !out.text.trim().is_empty() => {
                state.stats.add_step(out.usage);
                state.session.usage.record_step(out.usage);
                if let Some(m) = out.served_model {
                    state.served_model = Some(m);
                }
                if out.has_assistant_content {
                    state.session.messages.push(out.assistant_message);
                }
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
    let mut progress = TurnProgress::default();
    let mut completed_steps = 0usize;
    let mut reply_prefix = String::new();

    rt.store.save_checkpoint(state.session_id, state.session);

    loop {
        // 1) Poll at step entry — honor BOTH Cancel AND Steer (never drop a step-entry steer).
        gov.poll_all();
        if gov.is_cancelled() {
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

        // 3) Keep history & inline image payloads within budget (70% low-water-mark + archive).
        let eff_budget = rt.effective_history_budget(state.session);
        rt.enforce_context_budget(&mut state, eff_budget);
        if count_images_in_messages(&state.session.messages) > MAX_ACTIVE_INLINE_IMAGES {
            let evicted = evict_oldest_images_in_messages(
                &mut state.session.messages,
                MAX_ACTIVE_INLINE_IMAGES,
                "[earlier image omitted to keep request size bounded; re-call view_image if needed]",
            );
            if evicted > 0 {
                rt.store.save_checkpoint(state.session_id, state.session);
            }
        }

        // 4) Pure model call (complete SSE/JSON before executing any side-effecting tool).
        let prefixed_cb;
        let step_on_delta: Option<StreamCallback<'_>> =
            match (req.on_delta, reply_prefix.is_empty()) {
                (Some(cb), false) => {
                    let prefix_ref = &reply_prefix;
                    prefixed_cb = move |chunk: &str| {
                        let mut combined = String::with_capacity(prefix_ref.len() + chunk.len());
                        combined.push_str(prefix_ref);
                        combined.push_str(chunk);
                        cb(&combined);
                    };
                    Some(&prefixed_cb as StreamCallback<'_>)
                }
                (cb, _) => cb,
            };
        let step_out = match rt.call_model_step(
            &url,
            state.session_id,
            state.session,
            RequestOptions {
                tool_mode: ToolMode::Auto,
                include_stream_usage: true,
                active_turn_start: state.active_turn_start,
                send_active_reasoning: true,
                send_images: true,
                use_max_completion_tokens: false,
                send_effort: true,
                send_adaptive_thinking: true,
                max_tokens_override: None,
            },
            step_on_delta,
            &gov,
        ) {
            Ok(out) => out,
            Err(err) if err.is_cancelled() && gov.is_cancelled() => {
                return Ok((
                    "(turn cancelled)".to_string(),
                    state.served_model,
                    state.stats,
                ));
            }
            Err(err)
                if err.kind() == ErrorKind::Timeout
                    && !gov.is_cancelled()
                    && Instant::now() >= gov.deadline =>
            {
                let wrap = rt.graceful_wrap_up(
                    &url,
                    &mut state,
                    BudgetStop::TurnDeadline(gov.turn_budget_secs),
                    req,
                    &gov,
                );
                let reply = if reply_prefix.is_empty() {
                    wrap
                } else {
                    format!("{reply_prefix}\n\n{wrap}")
                };
                return Ok((reply, state.served_model, state.stats));
            }
            Err(err) if overflow_retries < 2 && is_context_overflow_err(&err.to_string()) => {
                let cur_chars: usize = state.session.messages.iter().map(message_char_len).sum();
                let tighter = (cur_chars * 65 / 100).max(MIN_MAX_HISTORY_CHARS);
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
                    // thought (OpenAI or Anthropic) so the model emits a small concrete step.
                    remove_trailing_harness_note(
                        rt.cfg.protocol,
                        &mut state.session.messages,
                        "[harness] previous step hit max_tokens",
                    );
                    let tail = tail_chars(step_out.thinking.trim(), 800);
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
                    reply_prefix.push_str(&step_out.text);
                    if step_out.has_assistant_content {
                        state.session.messages.push(step_out.assistant_message);
                    }
                    append_steer_message(
                        rt.cfg.protocol,
                        &mut state.session.messages,
                        "[harness] previous response was cut off at max_tokens; continue seamlessly from where you left off without repeating earlier text (or call bash if work remains).",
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
            let mut reply = if reply_prefix.is_empty() {
                step_out.text
            } else {
                let mut full = std::mem::take(&mut reply_prefix);
                full.push_str(&step_out.text);
                full
            };
            if step_out.stop_reason == StopReason::MaxTokens {
                reply.push_str("\n\n[harness: response cut off at max_tokens limit]");
            }
            if step_out.has_assistant_content {
                state.session.messages.push(step_out.assistant_message);
            }
            // Defense-in-depth: never silently drop a buffered steer on a final no-tool step.
            if !gov.is_cancelled() {
                let trailing_steers = gov.take_steers();
                if !trailing_steers.is_empty() {
                    for s in trailing_steers {
                        append_steer_message(rt.cfg.protocol, &mut state.session.messages, &s);
                    }
                    rt.store.save_checkpoint(state.session_id, state.session);
                    reply_prefix.clear();
                    continue;
                }
            }
            return Ok((reply, state.served_model, state.stats));
        }
        max_tokens_retries = 0;
        reply_prefix.clear();

        // Check for user cancel before spawning any side-effecting tools.
        gov.poll_cancel_only();
        if gov.is_cancelled() {
            return Ok((
                "(turn cancelled)".to_string(),
                state.served_model,
                state.stats,
            ));
        }

        // 6) Checkpoint assistant tool-call intent BEFORE running tools so crash/SIGKILL mid-tool
        //    is recorded on disk and healed cleanly by `repair_unpaired_tool_calls` on next boot.
        state.session.messages.push(step_out.assistant_message);
        rt.store.save_checkpoint(state.session_id, state.session);

        let batch_start_idx = progress.tasks.len();
        if let Some(on_progress) = req.on_progress {
            let step_num = completed_steps + 1;
            for (idx, tc) in step_out.tool_calls.iter().enumerate() {
                let title = summarize_tool_call(&tc.name, &tc.input);
                progress.tasks.push(ProgressTask {
                    id: format!("step-{step_num}-{idx}"),
                    title,
                    status: TaskStatus::InProgress,
                    details: None,
                    output: None,
                });
            }
            if let Some(active) = progress.tasks.get(batch_start_idx) {
                let done = progress
                    .tasks
                    .iter()
                    .filter(|t| t.status == TaskStatus::Complete)
                    .count();
                let total = progress.tasks.len();
                progress.title = Some(if done > 0 {
                    format!("{done}/{total} complete · {}", active.title)
                } else {
                    active.title.clone()
                });
            }
            on_progress(&progress);
        }

        let tool_ctx = ToolContext {
            turn_deadline: gov.deadline,
            cancelled: &gov.cancelled,
            vision_supported: rt.vision_supported.load(Ordering::Relaxed),
        };
        let mut outputs =
            run_tools_with_cancel_watch(&step_out.tool_calls, req, &rt.cfg.layout, &tool_ctx, &gov);

        if let Some(on_progress) = req.on_progress {
            for task in progress.tasks.iter_mut().skip(batch_start_idx) {
                task.status = TaskStatus::Complete;
            }
            let done = progress
                .tasks
                .iter()
                .filter(|t| t.status == TaskStatus::Complete)
                .count();
            let total = progress.tasks.len();
            progress.title = Some(format!("{done}/{total} complete"));
            on_progress(&progress);
        }

        completed_steps += 1;

        gov.poll_all();
        let cancelled_after_tools = gov.is_cancelled();
        let post_steers = gov.take_steers();
        let combined_steer = (!post_steers.is_empty()).then(|| post_steers.join("\n\n"));

        // Resource signal on longer or context-heavy turns (0 overhead on quick 1-3 step turns):
        // append a single compact budget/clock line to the last tool output so the model paces
        // itself honestly without adding an extra user message or breaking KV prompt caching.
        let elapsed_secs = gov.started.elapsed().as_secs();
        let cur_chars: usize = state.session.messages.iter().map(message_char_len).sum();
        let ctx_pct = (cur_chars.saturating_mul(100)) / eff_budget.max(1);
        if !cancelled_after_tools
            && (completed_steps >= BUDGET_SIGNAL_MIN_STEPS
                || elapsed_secs >= BUDGET_SIGNAL_MIN_ELAPSED_SECS
                || ctx_pct >= BUDGET_SIGNAL_MIN_CTX_PCT)
        {
            if let Some(last_out) = outputs.last_mut() {
                if !last_out.text.is_empty() && !last_out.text.ends_with('\n') {
                    last_out.text.push('\n');
                }
                if ctx_pct >= BUDGET_SIGNAL_MIN_CTX_PCT {
                    last_out.text.push_str(&format!(
                        "[budget: step {completed_steps}/{} | elapsed {elapsed_secs}s/{}s | ctx {ctx_pct}%]",
                        rt.cfg.max_tool_steps, gov.turn_budget_secs
                    ));
                } else {
                    last_out.text.push_str(&format!(
                        "[budget: step {completed_steps}/{} | elapsed {elapsed_secs}s/{}s]",
                        rt.cfg.max_tool_steps, gov.turn_budget_secs
                    ));
                }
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

        if cancelled_after_tools {
            return Ok((
                "(turn cancelled)".to_string(),
                state.served_model,
                state.stats,
            ));
        }
        rt.store.save_checkpoint(state.session_id, state.session);
    }
}

fn parse_retry_after_ms(resp: &ureq::Response) -> Option<u64> {
    if let Some(ms) = resp
        .header("retry-after-ms")
        .and_then(|v| v.trim().parse::<f64>().ok())
        .filter(|v| v.is_finite() && *v >= 0.0)
    {
        return Some(ms.round() as u64);
    }
    resp.header("retry-after")
        .and_then(|v| v.trim().parse::<f64>().ok())
        .filter(|v| v.is_finite() && *v >= 0.0)
        .map(|s| (s * 1_000.0).round() as u64)
}

/// Apply ±25% deterministic jitter to exponential backoff waits to prevent thundering herds.
fn jitter_backoff_ms(base_ms: u64, attempt: usize) -> u64 {
    let seed = format!("{}:{}", now_ms(), attempt);
    let h = fnv1a_u64(&seed);
    // Map to 75..=125 percent
    let pct = 75 + (h % 51);
    base_ms.saturating_mul(pct) / 100
}

fn is_transient_transport(tr: &ureq::Transport) -> bool {
    !matches!(
        tr.kind(),
        ureq::ErrorKind::InvalidUrl
            | ureq::ErrorKind::UnknownScheme
            | ureq::ErrorKind::TooManyRedirects
            | ureq::ErrorKind::BadStatus
            | ureq::ErrorKind::BadHeader
            | ureq::ErrorKind::InsecureRequestHttpsOnly
    )
}

fn tail_chars(s: &str, max_bytes: usize) -> &str {
    if s.len() <= max_bytes {
        return s;
    }
    let start = s.ceil_char_boundary(s.len() - max_bytes);
    &s[start..]
}

fn is_context_overflow_err(err: &str) -> bool {
    if !err.contains("API HTTP 400")
        && !err.contains("API HTTP 413")
        && !err.contains("API HTTP 422")
    {
        return false;
    }
    let lower = err.to_ascii_lowercase();
    lower.contains("context_length")
        || lower.contains("maximum context")
        || lower.contains("too many tokens")
        || lower.contains("prompt is too long")
        || lower.contains("input is too long")
        || lower.contains("exceeds the maximum")
        || lower.contains("max_prompt_tokens")
        || lower.contains("token limit")
        || lower.contains("context window")
}

/// True when the error explicitly indicates the model/endpoint does not support vision at all.
fn is_vision_unsupported_err(lower: &str) -> bool {
    let unsupported_hint = lower.contains("not support")
        || lower.contains("unsupported")
        || lower.contains("does not")
        || lower.contains("cannot")
        || lower.contains("not allowed")
        || lower.contains("unknown")
        || lower.contains("invalid type");
    ((lower.contains("multimodal") || lower.contains("vision")) && unsupported_hint)
        || (lower.contains("image_url") && unsupported_hint)
        || (lower.contains("image")
            && (lower.contains("not support") || lower.contains("unsupported")))
}

/// True when a multi-image request hit a provider 400/422 that may be an image count/size limit
/// (including terse `"Invalid request parameters"` responses from OpenAI-compatible gateways).
fn is_possible_multi_image_err(lower: &str) -> bool {
    lower.contains("image")
        || lower.contains("invalid request parameter")
        || lower.contains("too many")
        || lower.contains("payload")
        || lower.contains("dimension")
        || lower.contains("pixel")
}

/// True when a single-image payload failed due to image dimensions, encoding, or size (not model capability).
fn is_image_payload_err(lower: &str) -> bool {
    lower.contains("image")
        && (lower.contains("invalid")
            || lower.contains("dimension")
            || lower.contains("pixel")
            || lower.contains("too large")
            || lower.contains("could not process")
            || lower.contains("decode"))
}

struct NotifyOnDrop<'a>(&'a (Mutex<bool>, Condvar));
impl Drop for NotifyOnDrop<'_> {
    fn drop(&mut self) {
        let (lock, cvar) = self.0;
        if let Ok(mut done) = lock.lock() {
            *done = true;
            cvar.notify_all();
        }
    }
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
                    gov.poll_cancel_only();
                    done = lock.lock().expect("tools_done lock poisoned");
                }
            }
        });
        let _notify = NotifyOnDrop(&tools_done);
        execute_tool_batch(calls, req, layout, tool_ctx)
    })
}

const MAX_TOOL_TITLE_CHARS: usize = 76;

/// Produce a short, human-readable, secret-safe progress label for one model tool call.
fn summarize_tool_call(name: &str, input: &Value) -> String {
    match name {
        "view_image" => {
            let file = input
                .get("path")
                .and_then(Value::as_str)
                .and_then(|p| std::path::Path::new(p).file_name())
                .and_then(|s| s.to_str())
                .unwrap_or("image");
            compact_title(&format!("Inspect {file}"), MAX_TOOL_TITLE_CHARS)
        }
        "bash" => {
            let raw = input
                .get("command")
                .and_then(Value::as_str)
                .unwrap_or("")
                .trim();
            summarize_shell_command(raw)
        }
        other => compact_title(&format!("Run {other}"), MAX_TOOL_TITLE_CHARS),
    }
}

fn summarize_shell_command(raw: &str) -> String {
    // Pick the first non-empty, non-comment line and strip leading `cd ... &&` / `set -...` setup.
    let first_line = raw
        .lines()
        .map(str::trim)
        .find(|l| !l.is_empty() && !l.starts_with('#'))
        .unwrap_or("");
    let mut cmd = first_line;
    for _ in 0..3 {
        if let Some((_, rest)) = cmd.split_once("&&") {
            let head = cmd.split_once("&&").map_or("", |(h, _)| h.trim());
            if head.starts_with("cd ") || head.starts_with("set ") || head.starts_with("export ") {
                cmd = rest.trim();
                continue;
            }
        }
        break;
    }
    if let Some((before_heredoc, _)) = cmd.split_once("<<") {
        cmd = before_heredoc.trim();
    }
    let collapsed: String = cmd.split_whitespace().collect::<Vec<_>>().join(" ");
    if collapsed.is_empty() {
        return "Run shell command".to_string();
    }
    let upper = collapsed.to_ascii_uppercase();
    let looks_sensitive = upper.contains("TOKEN=")
        || upper.contains("API_KEY=")
        || upper.contains("SECRET=")
        || upper.contains("PASSWORD=")
        || upper.contains("AUTHORIZATION:")
        || upper.contains("BEARER ");
    if looks_sensitive {
        let prog = collapsed
            .split_whitespace()
            .find(|tok| !tok.contains('='))
            .unwrap_or("command");
        return compact_title(&format!("Run {prog}"), MAX_TOOL_TITLE_CHARS);
    }
    let first_tok = collapsed.split_whitespace().next().unwrap_or("");
    let label = match first_tok {
        "rg" | "grep" | "ag" | "fd" | "find" => format!("Search: {collapsed}"),
        "cat" | "head" | "tail" | "sed" | "nl" => format!("Read: {collapsed}"),
        _ => format!("Run {collapsed}"),
    };
    compact_title(&label, MAX_TOOL_TITLE_CHARS)
}

fn compact_title(text: &str, max_chars: usize) -> String {
    let clean: String = text.split_whitespace().collect::<Vec<_>>().join(" ");
    if clean.chars().count() <= max_chars {
        return clean;
    }
    let keep = max_chars.saturating_sub(1);
    let mut out: String = clean.chars().take(keep).collect();
    out.push('…');
    out
}
