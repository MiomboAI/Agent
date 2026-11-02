//! The message loop, minimal: one conversation per thread, replies
//! through the single rendering boundary, heartbeat decisions per entry.

use crate::detect::{detect_engines, DetectedEngine, ENGINE_NAMES};
use crate::engine::{child_argv_from_config, launch_child, Engine, Turn, TurnSlot};
use crate::heartbeat::{heartbeat_decision, Decision, HEARTBEAT_MS};
use crate::render::{chunk_text, plan_post, strip_tool_markup, to_slack_mrkdwn, PostPlan};
use crate::rules::OPERATING_RULES;
use crate::state::{
    first_turn_prompt, iso_utc, load_identity, now_ms, persist_env, read_json_or_default,
    slot_summary, write_json_atomic, ChoiceRecord, Choices, Config, Conversations, Supervision,
    SupervisionEntry, TmuxMeta, TmuxMetaEntry,
};
use crate::tools::{
    is_postable_ack, parse_tool_call, ToolCall, ToolParse, MAX_TOOL_CALLS_PER_TURN,
    TOOL_RESULT_CAP, TURN_SOFT_LIMIT_MS,
};
use serde_json::{json, Value};
use std::time::{Duration, Instant};
use crate::status::{
    status_lines, status_with_suffix, ThreadStatusEntry, PHASE_THINKING, PHASE_WORKING,
};
use crate::tmux::{pane_screen_hash, Tmux};
use crate::tools::choices_blocks;
use crate::transport::{parse_block_action, InboundMessage, Outgoing, Transport};
use std::collections::BTreeMap;

/// Appended to the turn for non-mention bridge messages, verbatim
/// from the JavaScript supervisor.
pub const BRIDGE_NOTE: &str = "[System note: this message arrived in #bridge and was not addressed to you. Reply only if it addresses you by name or role, or you have something genuinely worth adding as your character. Otherwise reply with exactly: SILENCE. Never post filler, acknowledgements, or greetings here.]";

/// What one handled message did, for daemon logging and tests.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HandleOutcome {
    Posted,
    /// Bridge discretion: the agent replied SILENCE; nothing was
    /// posted and no retry or placeholder is substituted.
    Silence,
    /// The reply rendered to nothing; nothing was posted.
    Empty,
    /// A first-boot setup-conversation turn (or the pointer to it).
    Setup,
}

/// How mid-turn prose (an acknowledgment before a tool call, or a
/// message combined with one) is treated: user turns post it
/// immediately (the JS `onProse`), heartbeat turns only collect it
/// for the end-of-turn summary.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProseMode {
    PostImmediately,
    CollectOnly,
}

/// Conversation context a tool loop needs (the JS `runToolLoop`
/// options): who asked, where replies and choice buttons go, which
/// sessions were already known, and where the thread status lives.
#[derive(Debug, Clone)]
pub struct ToolLoopContext {
    pub user_id: Option<String>,
    pub channel: String,
    pub reply_thread_ts: Option<String>,
    /// The thread root: thread-status target and choice routing.
    pub thread_root: Option<String>,
    pub known_sessions: Vec<String>,
    pub prose_mode: ProseMode,
    /// The slot every turn in this loop runs on (the JS loop's
    /// `runTurn` closure is bound to one slot: conversation turns
    /// on the front end, heartbeat turns on the heartbeat slot).
    pub slot: TurnSlot,
}

/// What a finished tool loop produced (the JS `runToolLoop` return).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ToolLoopOutcome {
    /// The final model response (may still be a tool call when the
    /// loop hit its call cap or wrapped up).
    pub response: String,
    pub created_sessions: Vec<String>,
    /// Trailing prose combined with tool calls (heartbeat turns
    /// fold this into their report).
    pub user_prose: Vec<String>,
}

pub struct App<E: Engine, T: Transport> {
    pub config: std::sync::Mutex<Config>,
    pub identity: std::sync::Mutex<String>,
    pub engine: E,
    pub transport: T,
    pub conversations: std::sync::Mutex<Conversations>,
    pub supervision: std::sync::Mutex<Supervision>,
    pub tmux: Tmux,
    /// Tracked assistant thread statuses, by conversation key (the
    /// JS `threadStatus` map). Pure presentation state.
    pub thread_status: std::sync::Mutex<BTreeMap<String, ThreadStatusEntry>>,
    /// Engine-detection cache (`config_get` asks at most every 60s,
    /// like the JS `detectCache`).
    detect_cache: std::sync::Mutex<Option<(Instant, Vec<DetectedEngine>)>>,
    /// Test seam: when set, engine detection returns this list
    /// instead of probing the host, so setup/`config_get` tests are
    /// deterministic on any machine.
    pub detected_override: std::sync::Mutex<Option<Vec<DetectedEngine>>>,
    /// Soft limit for one turn's tool loop (JS `TURN_SOFT_LIMIT_MS`).
    pub turn_soft_limit: Duration,
    /// Delay before the single engine-turn retry (JS: 4s).
    pub engine_retry_delay: Duration,
    /// (checked, in-progress state) for the setup conversation.
    setup: std::sync::Mutex<(bool, Option<crate::setup::SetupState>)>,
}

impl<E: Engine, T: Transport> App<E, T> {
    pub fn new(config: Config, engine: E, transport: T) -> Result<Self, String> {
        config.ensure_dirs().map_err(|e| e.to_string())?;
        let identity = load_identity(&config);
        let conversations: Conversations =
            read_json_or_default(&config.state_dir().join("conversations.json"));
        let supervision: Supervision =
            read_json_or_default(&config.state_dir().join("supervision.json"));
        let prefix = config.session_prefix.clone();
        Ok(App {
            config: std::sync::Mutex::new(config),
            identity: std::sync::Mutex::new(identity),
            engine,
            transport,
            conversations: std::sync::Mutex::new(conversations),
            supervision: std::sync::Mutex::new(supervision),
            tmux: Tmux::new(&prefix),
            thread_status: std::sync::Mutex::new(BTreeMap::new()),
            detect_cache: std::sync::Mutex::new(None),
            detected_override: std::sync::Mutex::new(None),
            turn_soft_limit: Duration::from_millis(TURN_SOFT_LIMIT_MS),
            engine_retry_delay: Duration::from_secs(4),
            setup: std::sync::Mutex::new((false, None)),
        })
    }

    /// The live configuration, behind its lock. Turns run on
    /// several threads at once (per-conversation queues), and
    /// `config_set` / setup mutate it in place.
    pub fn config(&self) -> std::sync::MutexGuard<'_, Config> {
        self.config.lock().expect("config lock poisoned")
    }

    pub fn config_snapshot(&self) -> Config {
        self.config().clone()
    }

    pub fn conversations(&self) -> std::sync::MutexGuard<'_, Conversations> {
        self.conversations.lock().expect("conversations lock poisoned")
    }

    pub fn supervision(&self) -> std::sync::MutexGuard<'_, Supervision> {
        self.supervision.lock().expect("supervision lock poisoned")
    }

    pub fn thread_status(&self) -> std::sync::MutexGuard<'_, BTreeMap<String, ThreadStatusEntry>> {
        self.thread_status.lock().expect("thread status lock poisoned")
    }

    /// Install a deterministic engine-detection result (test seam;
    /// production detection probes the host).
    pub fn set_detected_override(&self, engines: Option<Vec<DetectedEngine>>) {
        *self
            .detected_override
            .lock()
            .expect("detected override lock poisoned") = engines;
    }

    fn save_conversations(&self) -> Result<(), String> {
        let path = self.config().state_dir().join("conversations.json");
        let conversations = self.conversations();
        write_json_atomic(&path, &*conversations).map_err(|e| e.to_string())
    }

    /// Apply the tracked status for `key` (JS `applyThreadStatus`):
    /// fire-and-forget; a failure is logged and never fails a turn.
    pub fn apply_thread_status(&self, key: &str) {
        let entry = { self.thread_status().get(key).cloned() };
        let Some(s) = entry else { return };
        let status = status_with_suffix(&s.status, s.count);
        if let Err(e) = self.transport.set_status(&s.channel, &s.thread_ts, &status, &s.loading) {
            eprintln!("setStatus failed key={key}: {e}");
        }
    }

    /// Set the typing-indicator status for a thread (JS
    /// `setThreadStatus`). `count` overrides the sub-agent count;
    /// `None` keeps the previously tracked count.
    pub fn set_thread_status(
        &self,
        key: &str,
        channel: &str,
        thread_ts: Option<&str>,
        phase: &str,
        count: Option<usize>,
    ) {
        let Some(thread_ts) = thread_ts.filter(|t| !t.is_empty()) else { return };
        if channel.is_empty() {
            return;
        }
        let loading = status_lines(&self.config_snapshot().root, phase);
        let prev_count = self.thread_status().get(key).map_or(0, |s| s.count);
        self.thread_status().insert(
            key.to_string(),
            ThreadStatusEntry {
                channel: channel.to_string(),
                thread_ts: thread_ts.to_string(),
                status: loading.first().cloned().unwrap_or_default(),
                loading,
                count: count.unwrap_or(prev_count),
            },
        );
        self.apply_thread_status(key);
    }

    /// Clear the status for a thread (JS `clearThreadStatus`):
    /// untrack it, then send the empty status, ignoring failures.
    pub fn clear_thread_status(&self, key: &str) {
        let Some(s) = self.thread_status().remove(key) else { return };
        let _ = self.transport.set_status(&s.channel, &s.thread_ts, "", &[]);
    }

    fn save_supervision(&self) {
        let path = self.config().state_dir().join("supervision.json");
        let supervision = self.supervision();
        if let Err(e) = write_json_atomic(&path, &*supervision) {
            eprintln!("failed to save supervision.json: {e}");
        }
    }

    /// Identity + operating rules, read fresh each time (the JS
    /// `getPersona`): editing identity.md takes effect on the next
    /// new conversation with no restart.
    pub fn persona(&self) -> String {
        first_turn_prompt(&load_identity(&self.config()), OPERATING_RULES)
    }

    fn load_tmux_meta(&self) -> TmuxMeta {
        read_json_or_default(&self.config().state_dir().join("tmux-sessions.json"))
    }

    fn save_tmux_meta(&self, meta: &TmuxMeta) {
        if let Err(e) = write_json_atomic(
            &self.config().state_dir().join("tmux-sessions.json"),
            meta,
        ) {
            eprintln!("failed to save tmux-sessions.json: {e}");
        }
    }

    /// Detected engines, from the override when set, else the host
    /// with a 60s cache (the JS `config_get` behavior).
    pub fn detected_engines(&self) -> Vec<DetectedEngine> {
        if let Some(list) = self
            .detected_override
            .lock()
            .expect("detected override lock poisoned")
            .clone()
        {
            return list;
        }
        {
            let cache = self.detect_cache.lock().expect("detect cache lock poisoned");
            if let Some((at, list)) = &*cache {
                if at.elapsed() < Duration::from_secs(60) {
                    return list.clone();
                }
            }
        }
        let list = detect_engines();
        *self.detect_cache.lock().expect("detect cache lock poisoned") =
            Some((Instant::now(), list.clone()));
        list
    }

    /// Sessions from `names` that are alive right now (JS `liveAmong`).
    fn live_among(&self, names: &[String]) -> Vec<String> {
        names.iter().filter(|s| self.tmux.exists(s)).cloned().collect()
    }

    /// Pane hashes for change detection over `names`: SHA-1 over
    /// the visible screen minus its footer, `None` when the pane
    /// cannot be captured (the JS `paneHashesFor`/`paneHash`).
    fn pane_hashes_for(&self, names: &[String]) -> BTreeMap<String, Option<String>> {
        names
            .iter()
            .map(|n| {
                let h = self
                    .tmux
                    .capture_visible(n)
                    .ok()
                    .map(|pane| pane_screen_hash(&pane));
                (n.clone(), h)
            })
            .collect()
    }

    /// Record a finished engine turn's conversation id and served
    /// model (the JS callers' `if (result.conversation_id)` step).
    fn record_turn(&self, key: &str, turn: &Turn) {
        if let Some(model) = &turn.served_model {
            eprintln!("turn served by {model} key={key}");
        }
        if let Some(cid) = &turn.conversation_id {
            self.conversations().insert(key.to_string(), cid.clone());
            if let Err(e) = self.save_conversations() {
                eprintln!("failed to save conversations.json: {e}");
            }
        }
    }

    /// One engine turn with the JS `runTurnWithFallback` policy: one
    /// retry on a transient failure (a failed turn does not append
    /// to the conversation, so re-issuing is safe), then — for a
    /// resumed conversation that keeps failing — a fresh
    /// conversation rebuilt with persona and a recap note, rather
    /// than dead-ending on a poisoned history.
    /// The per-thread working directory a turn runs in (the JS
    /// `threadWorkdir(key)`): `runtime/threads/<key>` with every
    /// non-`[a-zA-Z0-9_-]` run replaced by `_`. Some engines'
    /// session resume is workdir-sensitive, so a conversation must
    /// always run in the same directory.
    fn thread_workdir(&self, key: &str) -> std::path::PathBuf {
        let mut name = String::new();
        let mut in_bad = false;
        for c in key.chars() {
            if c.is_ascii_alphanumeric() || c == '_' || c == '-' {
                name.push(c);
                in_bad = false;
            } else if !in_bad {
                name.push('_');
                in_bad = true;
            }
        }
        let name = if name.is_empty() { "misc".to_string() } else { name };
        let dir = self.config_snapshot().runtime_dir().join("threads").join(name);
        let _ = std::fs::create_dir_all(&dir);
        dir
    }

    fn run_turn_with_fallback(
        &self,
        key: &str,
        prompt: &str,
        recap: &str,
        slot: TurnSlot,
    ) -> Result<Turn, String> {
        let conv = self.conversations().get(key).cloned();
        self.engine.apply_config(&self.config());
        let workdir = self.thread_workdir(key);
        let attempt = |this: &Self, prompt: &str, cid: Option<&str>| -> Result<Turn, String> {
            let turn = this.engine.turn_in(prompt, cid, slot, &workdir)?;
            this.record_turn(key, &turn);
            Ok(turn)
        };
        match attempt(self, prompt, conv.as_deref()) {
            Ok(t) => Ok(t),
            Err(e) => {
                eprintln!("engine turn failed, retrying once: {e}");
                std::thread::sleep(self.engine_retry_delay);
                match attempt(self, prompt, conv.as_deref()) {
                    Ok(t) => Ok(t),
                    Err(e2) => {
                        if conv.is_none() {
                            return Err(e2);
                        }
                        eprintln!("resumed conversation failed; restarting fresh: {e2}");
                        let rebuilt = format!(
                            "{}\n\n[System note: the earlier conversation history was lost; this is a fresh start. The user message you are answering is: \"{recap}\"]\n{prompt}",
                            self.persona()
                        );
                        attempt(self, &rebuilt, None)
                    }
                }
            }
        }
    }

    /// Post a reply through the rendering boundary (the JS
    /// `postText`): the text arrives with markdown intact, and all
    /// conversion decisions happen in `plan_post`. A failed
    /// markdown-block post falls back to plain chunks, as in the JS.
    pub fn post_reply(
        &self,
        channel: &str,
        thread_ts: Option<&str>,
        text: &str,
    ) -> Result<(), String> {
        match plan_post(text) {
            PostPlan::Empty => Ok(()),
            PostPlan::MarkdownBlock { fallback, markdown } => {
                let msg = Outgoing::Message {
                    channel: channel.to_string(),
                    thread_ts: thread_ts.map(str::to_string),
                    text: fallback.clone(),
                    markdown: Some(markdown),
                };
                match self.transport.post(msg) {
                    Ok(()) => Ok(()),
                    Err(e) => {
                        eprintln!("markdown block post failed, falling back to text: {e}");
                        for chunk in chunk_text(&fallback) {
                            self.transport.post(Outgoing::Message {
                                channel: channel.to_string(),
                                thread_ts: thread_ts.map(str::to_string),
                                text: chunk,
                                markdown: None,
                            })?;
                        }
                        Ok(())
                    }
                }
            }
            PostPlan::TextChunks(chunks) => {
                for chunk in chunks {
                    self.transport.post(Outgoing::Message {
                        channel: channel.to_string(),
                        thread_ts: thread_ts.map(str::to_string),
                        text: chunk,
                        markdown: None,
                    })?;
                }
                Ok(())
            }
            PostPlan::FileAttach { full, lead, chunks } => {
                // The full reply travels as a file and the opening
                // chunk is the message. Needs the files:write
                // scope — without it the upload fails and the plain
                // chunk path carries the reply, as before.
                let upload = Outgoing::FileUpload {
                    channel: channel.to_string(),
                    thread_ts: thread_ts.map(str::to_string),
                    filename: crate::transport::upload_filename(now_ms()),
                    content: full,
                    initial_comment: format!(
                        "{lead}\n\n_(The full reply is attached as a file.)_"
                    ),
                };
                match self.transport.post(upload) {
                    Ok(()) => Ok(()),
                    Err(e) => {
                        eprintln!("file attach failed, falling back to chunks: {e}");
                        for chunk in chunks {
                            self.transport.post(Outgoing::Message {
                                channel: channel.to_string(),
                                thread_ts: thread_ts.map(str::to_string),
                                text: chunk,
                                markdown: None,
                            })?;
                        }
                        Ok(())
                    }
                }
            }
        }
    }

    /// Register (or refresh) supervision for a thread (the JS
    /// `registerSupervision`): merge with whatever the registry
    /// already holds — a follow-up turn that creates no session must
    /// not strand work already running. Returns the live sessions.
    pub fn register_supervision(
        &self,
        key: &str,
        channel: &str,
        thread_ts: Option<String>,
        status_thread_ts: Option<String>,
        created_sessions: Vec<String>,
        task_summary: &str,
    ) -> Vec<String> {
        let prev = self.supervision().get(key).cloned();
        let mut names: Vec<String> = prev.as_ref().map_or_else(Vec::new, |e| e.sessions.clone());
        for s in created_sessions {
            if !names.contains(&s) {
                names.push(s);
            }
        }
        let live = self.live_among(&names);
        if live.is_empty() {
            let removed = self.supervision().remove(key);
            if removed.is_some() {
                self.save_supervision();
            }
            return live;
        }
        let summary = if !task_summary.is_empty() {
            task_summary.to_string()
        } else {
            prev.as_ref().map_or_else(String::new, |e| e.task_summary.clone())
        };
        let now = now_ms();
        // Hashes are seeded at registration (the JS behavior): the
        // turn that just ran already looked at these sessions, so
        // an unchanged pane on the first heartbeat earns silence,
        // not another turn.
        let hashes = self.pane_hashes_for(&live);
        self.supervision().insert(
            key.to_string(),
            SupervisionEntry {
                channel: channel.to_string(),
                status_thread_ts: status_thread_ts.clone().or_else(|| thread_ts.clone()),
                thread_ts,
                sessions: live.clone(),
                task_summary: summary,
                last_check: now,
                idle_since: Some(now),
                idle_escalations: 0,
                pane_hashes: hashes,
                skips: 0,
            },
        );
        self.save_supervision();
        eprintln!("supervision registered key={key} sessions={}", live.join(","));
        live
    }

    /// End-of-turn status with an explicit live-session count (the
    /// `liveSupervised.length` the JS passes after registration).
    fn settle_thread_status_with_count(
        &self,
        key: &str,
        channel: &str,
        status_thread: Option<&str>,
        live: usize,
    ) {
        if live > 0 {
            self.set_thread_status(key, channel, status_thread, PHASE_WORKING, Some(live));
        } else {
            self.clear_thread_status(key);
        }
    }

    /// The shared tool loop for user turns and heartbeat turns (the
    /// JS `runToolLoop`): executes `AGENT_TOOL_CALL` directives,
    /// posts a postable acknowledgment on the first tool call,
    /// corrects unpostable or combined prose in-band, bounds
    /// malformed directives, tracks sessions created during the
    /// turn, and applies the soft limit — a turn that has run for
    /// several minutes with live sessions wraps up with a brief
    /// word to the user, and the heartbeat takes over.
    pub fn run_tool_loop(
        &self,
        key: &str,
        initial_response: String,
        ctx: &ToolLoopContext,
        recap: &str,
    ) -> Result<ToolLoopOutcome, String> {
        let mut created_sessions: Vec<String> = Vec::new();
        let mut user_prose: Vec<String> = Vec::new();
        let loop_start = Instant::now();
        let mut ack_posted = false;
        let mut ack_note_given = false;
        let mut trailing_posted = false;
        let mut pending_note = String::new();
        let mut protocol_errors = 0u32;
        let mut response = initial_response;
        for _ in 0..MAX_TOOL_CALLS_PER_TURN {
            let call = match parse_tool_call(&response) {
                ToolParse::Prose => break,
                ToolParse::Error => {
                    // A malformed directive is never posted and never
                    // executed: correct the agent in-band and let it
                    // re-issue, bounded.
                    protocol_errors += 1;
                    eprintln!("protocol error key={key} attempt {protocol_errors}");
                    if protocol_errors >= 3 {
                        break;
                    }
                    response = self
                        .run_turn_with_fallback(
                            key,
                            "[System: your previous reply contained a malformed AGENT_TOOL_CALL directive that could not be executed. Reply again: either exactly one well-formed AGENT_TOOL_CALL line, or your final answer in plain prose with no marker.]",
                            recap,
                            ctx.slot,
                        )?
                        .response;
                    continue;
                }
                ToolParse::Call(c) => c,
            };
            eprintln!(
                "tool key={key} {} {}",
                call.tool,
                serde_json::to_string(&call.args)
                    .unwrap_or_default()
                    .chars()
                    .take(200)
                    .collect::<String>()
            );
            let post_prose = ctx.prose_mode == ProseMode::PostImmediately;
            if !ack_posted && !call.prose.is_empty() && post_prose {
                if is_postable_ack(&call.prose) {
                    ack_posted = true;
                    match self.post_reply(&ctx.channel, ctx.reply_thread_ts.as_deref(), &call.prose) {
                        Ok(()) => {
                            eprintln!("ack posted key={key}");
                            self.set_thread_status(
                                key,
                                &ctx.channel,
                                ctx.thread_root.as_deref(),
                                PHASE_WORKING,
                                None,
                            );
                        }
                        Err(e) => eprintln!("ack post failed: {e}"),
                    }
                } else if !ack_note_given {
                    ack_note_given = true;
                    eprintln!("ack prose withheld key={key}");
                    pending_note.push_str("\n[Note: the text before your tool call was not shown to the user — it did not read as a finished acknowledgment. Before a tool call, write either nothing at all or one brief finished sentence.]");
                }
            }
            if !call.trailing_prose.is_empty() {
                // The agent combined a tool call with a message to the
                // user. Post the message, execute the call, and
                // correct it in-band — never let the combined raw
                // reply reach the user.
                user_prose.push(call.trailing_prose.clone());
                if !trailing_posted && post_prose {
                    trailing_posted = true;
                    match self.post_reply(
                        &ctx.channel,
                        ctx.reply_thread_ts.as_deref(),
                        &call.trailing_prose,
                    ) {
                        Ok(()) => self.set_thread_status(
                            key,
                            &ctx.channel,
                            ctx.thread_root.as_deref(),
                            PHASE_WORKING,
                            None,
                        ),
                        Err(e) => eprintln!("prose post failed: {e}"),
                    }
                }
                pending_note.push_str("\n[Note: your previous reply combined a tool call with a message to the user. That message has been posted. Do not repeat it, and never combine the two again.]");
            }
            let tool_result = self.execute_tool_in_loop(key, &call, ctx);
            if call.tool == "tmux_create" {
                if let Some(session) = tool_result.get("session").and_then(Value::as_str) {
                    created_sessions.push(session.to_string());
                }
            }
            eprintln!(
                "tool result key={key} {} {}",
                call.tool,
                serde_json::to_string(&tool_result)
                    .unwrap_or_default()
                    .chars()
                    .take(200)
                    .collect::<String>()
            );
            // The JS onTool hook exists only on user turns.
            if post_prose && call.tool == "tmux_create" {
                self.set_thread_status(
                    key,
                    &ctx.channel,
                    ctx.thread_root.as_deref(),
                    PHASE_WORKING,
                    None,
                );
            }
            if call.tool == "tmux_create" || call.tool == "tmux_kill" {
                let mut watched = created_sessions.clone();
                watched.extend(ctx.known_sessions.iter().cloned());
                let n = self.live_among(&watched).len();
                self.set_thread_status(
                    key,
                    &ctx.channel,
                    ctx.thread_root.as_deref(),
                    PHASE_WORKING,
                    Some(n),
                );
            }
            let mut watched = created_sessions.clone();
            watched.extend(ctx.known_sessions.iter().cloned());
            let wrap_up = loop_start.elapsed() > self.turn_soft_limit
                && !watched.is_empty()
                && !self.live_among(&watched).is_empty();
            let result_json: String = serde_json::to_string(&tool_result)
                .unwrap_or_default()
                .chars()
                .take(TOOL_RESULT_CAP)
                .collect();
            let instruction = if wrap_up {
                "\nYou have been working on this for several minutes and the user has had no word from you. End this turn NOW with a brief message to the user, in your own words, that the work is under way and what you are attending to. Do not call a tool this turn. You will be prompted again when there is progress to check, steer, or report."
            } else {
                "\nIf another tmux action is required, reply with exactly one AGENT_TOOL_CALL line and nothing else. Otherwise, reply with your final answer to the user."
            };
            let followup = format!("[Tool result: {}]\n{result_json}{instruction}{pending_note}", call.tool);
            pending_note.clear();
            response = self.run_turn_with_fallback(key, &followup, recap, ctx.slot)?.response;
            if wrap_up {
                break;
            }
        }
        Ok(ToolLoopOutcome { response, created_sessions, user_prose })
    }

    fn execute_tool_in_loop(
        &self,
        key: &str,
        call: &ToolCall,
        ctx: &ToolLoopContext,
    ) -> Value {
        // present_choices is intercepted here, where the
        // conversation context it needs lives (as in the JS loop).
        if call.tool == "present_choices" {
            return match self.present_choices(
                &call.args,
                key,
                &ctx.channel,
                ctx.reply_thread_ts.as_deref(),
                ctx.thread_root.as_deref(),
            ) {
                Ok(v) => v,
                Err(e) => json!({ "error": e }),
            };
        }
        self.execute_tool(call, ctx.user_id.as_deref(), Some(&ctx.channel))
    }

    fn load_choices(&self) -> Choices {
        read_json_or_default(&self.config().state_dir().join("choices.json"))
    }

    fn save_choices(&self, store: &Choices) {
        if let Err(e) =
            write_json_atomic(&self.config().state_dir().join("choices.json"), store)
        {
            eprintln!("failed to save choices.json: {e}");
        }
    }

    /// Put a genuine decision to the user as buttons (the JS
    /// `presentChoices`): post section + actions blocks, persist
    /// the pending record so a click routes after a restart, and
    /// tell the agent to end its turn — the answer arrives as the
    /// user's next message, by tap or by typing.
    pub fn present_choices(
        &self,
        args: &Value,
        key: &str,
        channel: &str,
        thread_ts: Option<&str>,
        thread_root: Option<&str>,
    ) -> Result<Value, String> {
        let question = arg_string(args, "question").unwrap_or_default().trim().to_string();
        if question.is_empty() {
            return Err("present_choices requires a question".to_string());
        }
        let mut options: Vec<String> = Vec::new();
        if let Some(arr) = args.get("options").and_then(Value::as_array) {
            for o in arr {
                let s = value_string(o).trim().to_string();
                if !s.is_empty() && !options.contains(&s) {
                    options.push(s);
                }
            }
        }
        options.truncate(5);
        if options.len() < 2 {
            return Err("present_choices requires at least two distinct options".to_string());
        }
        let ts = self.transport.post_returning_ts(Outgoing::Blocks {
            channel: channel.to_string(),
            thread_ts: thread_ts.map(str::to_string),
            text: to_slack_mrkdwn(&question),
            blocks: choices_blocks(&question, &options, key),
        })?;
        if let Some(ts) = ts {
            let now = now_ms();
            let mut store = self.load_choices();
            store.insert(
                ts,
                ChoiceRecord {
                    key: key.to_string(),
                    channel: channel.to_string(),
                    thread_root: thread_root.map(str::to_string),
                    question: question.chars().take(300).collect(),
                    posted_at: now,
                },
            );
            store.retain(|_, rec| now.saturating_sub(rec.posted_at) <= 7 * 24 * 3600 * 1000);
            self.save_choices(&store);
        }
        Ok(json!({
            "presented": true,
            "options": options,
            "note": "The question and its options are now in front of the user as buttons. End your turn with one brief line (for example, that you are awaiting their choice) and nothing more — do not repeat the question or the options in prose. Their tap, or a typed answer, arrives as their next message.",
        }))
    }

    /// A button click on a `present_choices` question (the JS
    /// `handleBlockAction`): the buttons are replaced by the
    /// verdict on the original message, and the choice is delivered
    /// as the user's next message, so the engine simply continues
    /// (a choice turn sets the typing status like any turn).
    /// Returns `None` when the payload is not an actionable choice.
    pub fn handle_block_action(
        &self,
        payload: &Value,
        bot_user_id: &str,
        user_name: Option<&str>,
    ) -> Result<Option<HandleOutcome>, String> {
        let Some(act) = parse_block_action(payload, bot_user_id) else {
            return Ok(None);
        };
        let mut store = self.load_choices();
        let rec = store.remove(&act.message_ts);
        if rec.is_some() {
            self.save_choices(&store);
        }
        let routed_key = rec
            .as_ref()
            .map(|r| r.key.clone())
            .or_else(|| act.encoded_key.clone());
        if routed_key.is_none() {
            return Ok(None);
        }
        let name = user_name.unwrap_or(&act.user_id).to_string();
        let mut blocks: Vec<Value> = act
            .message_blocks
            .as_array()
            .cloned()
            .unwrap_or_default()
            .into_iter()
            .filter(|b| b.get("type").and_then(Value::as_str) != Some("actions"))
            .collect();
        blocks.push(json!({
            "type": "context",
            "elements": [{
                "type": "mrkdwn",
                "text": format!("✓ *{}* chose: *{}*", name, act.option.replace('*', "")),
            }],
        }));
        let text = if act.message_text.is_empty() {
            "Choice recorded"
        } else {
            &act.message_text
        };
        if let Err(e) = self.transport.update_message(
            &act.channel,
            &act.message_ts,
            text,
            &Value::Array(blocks),
        ) {
            eprintln!("choice update failed: {e}");
        }
        let is_dm = act.channel.starts_with('D');
        let evt_thread = rec.as_ref().and_then(|r| r.thread_root.clone());
        let thread_root = evt_thread.clone().unwrap_or_else(|| act.message_ts.clone());
        let key = if is_dm {
            format!("dm:{}", act.channel)
        } else {
            format!("{}:{thread_root}", act.channel)
        };
        let is_bridge = self
            .config()
            .bridge_channel_id
            .as_deref()
            .is_some_and(|b| b == act.channel);
        let is_mention = !is_dm;
        let reply_thread_ts = if is_bridge && evt_thread.is_none() {
            None
        } else if !is_dm || evt_thread.is_some() || is_mention {
            Some(thread_root.clone())
        } else {
            None
        };
        let msg = InboundMessage {
            key: key.clone(),
            channel: act.channel.clone(),
            reply_thread_ts,
            thread_root,
            user: act.user_id.clone(),
            user_name: Some(name),
            text: act.option.clone(),
            is_mention,
            is_bridge,
            is_dm,
        };
        eprintln!("choice received key={key} choice={:?}", act.option);
        self.handle_inbound(&msg).map(Some)
    }

    /// Execute one tool call, returning the result object the model
    /// sees (the JS `executeTool`). Implementation failures become
    /// `{error: message}` — exactly the JS loop's catch — and an
    /// unknown tool errors by name. `present_choices` reaching this
    /// stub means the call arrived outside a conversation (the loop
    /// intercepts it with the conversation context it needs).
    pub fn execute_tool(
        &self,
        call: &ToolCall,
        user_id: Option<&str>,
        channel: Option<&str>,
    ) -> Value {
        let result = match call.tool.as_str() {
            "tmux_create" => self.tool_tmux_create(&call.args, user_id, channel),
            "tmux_send" => self.tool_tmux_send(&call.args),
            "tmux_read" => self.tool_tmux_read(&call.args),
            "tmux_list" => Ok(self.tool_tmux_list()),
            "tmux_kill" => self.tool_tmux_kill(&call.args),
            "config_get" => Ok(self.tool_config_get()),
            "config_set" => self.tool_config_set(&call.args),
            "present_choices" => {
                Err("present_choices is only available inside a conversation".to_string())
            }
            other => return json!({ "error": format!("unknown tool: {other}") }),
        };
        match result {
            Ok(v) => v,
            Err(e) => json!({ "error": e }),
        }
    }

    fn tool_tmux_create(
        &self,
        args: &Value,
        user_id: Option<&str>,
        channel: Option<&str>,
    ) -> Result<Value, String> {
        let cfg = self.config_snapshot();
        let name = self.tmux.sanitize_session_name(&arg_string(args, "name").unwrap_or_default());
        if self.tmux.exists(&name) {
            return Err(format!("session already exists: {name}"));
        }
        let dir = cfg.sessions_dir().join(&name);
        std::fs::create_dir_all(&dir).map_err(|e| e.to_string())?;
        let task = arg_string(args, "task").unwrap_or_default().trim().to_string();
        if task.is_empty() {
            return Err("tmux_create requires a non-empty task".to_string());
        }
        std::fs::write(dir.join("TASK.md"), format!("{task}\n")).map_err(|e| e.to_string())?;
        // Birth provenance: a session keeps the engine and model it
        // is created with for its whole life.
        let mut meta = self.load_tmux_meta();
        meta.insert(
            name.clone(),
            TmuxMetaEntry {
                created_by: user_id.map(str::to_string),
                channel: channel.map(str::to_string),
                created_at: iso_utc(now_ms()),
                task: task.chars().take(400).collect(),
                engine: Some(cfg.sub_engine.clone()),
                model: Some(cfg.sub_model.clone()).filter(|m| !m.is_empty()),
                effort: Some(cfg.sub_effort.clone()).filter(|m| !m.is_empty()),
            },
        );
        self.save_tmux_meta(&meta);
        // The child runs the sub-agent slot's engine and model;
        // each engine's adapter supplies its launch argv, trust
        // handling, and ready signal (the JS `tmux_create`).
        let Some(argv) = child_argv_from_config(&cfg) else {
            return Err(if ENGINE_NAMES.contains(&cfg.sub_engine.as_str()) {
                format!("subagent engine not supported by this build: {}", cfg.sub_engine)
            } else {
                format!("unknown subagent engine: {}", cfg.sub_engine)
            });
        };
        let up = launch_child(&self.tmux, &name, &dir, &argv, &cfg.sub_engine)?;
        Ok(json!({
            "session": up.session,
            "workdir": up.workdir.to_string_lossy(),
            "engine": cfg.sub_engine.clone(),
            "model": Some(cfg.sub_model.clone()).filter(|m| !m.is_empty()),
            "trust_prompt_accepted": up.trust_prompt_accepted,
            "tui_ready": up.tui_ready,
            "enter_nudged": up.enter_nudged,
            "status": "task sent to the session",
            "pane_tail": up.pane_tail,
        }))
    }

    fn tool_tmux_send(&self, args: &Value) -> Result<Value, String> {
        let name = self.tmux.assert_own_session(&arg_string(args, "session").unwrap_or_default())?;
        if !self.tmux.exists(&name) {
            return Err(format!("no such session: {name}"));
        }
        if let Some(raw_text) = arg_string(args, "text") {
            if !raw_text.is_empty() {
                let mut text = raw_text;
                if text.chars().count() > 1800 {
                    // Long text garbles in a TUI composer; deliver it
                    // as a file instead (the JS rule).
                    let dir = self.config().sessions_dir().join(&name);
                    std::fs::create_dir_all(&dir).map_err(|e| e.to_string())?;
                    let fname = format!("INPUT-{}.md", to_base36(now_ms()));
                    std::fs::write(dir.join(&fname), format!("{text}\n"))
                        .map_err(|e| e.to_string())?;
                    text = format!("Read {fname} in this directory and respond to its contents.");
                }
                self.tmux.send_literal(&name, &text)?;
                std::thread::sleep(Duration::from_millis(700));
                if args.get("submit").and_then(Value::as_bool) != Some(false) {
                    self.tmux.send_key(&name, "Enter")?;
                }
            }
        }
        if let Some(keys) = args.get("keys").and_then(Value::as_array) {
            for key in keys {
                let key = value_string(key);
                if !valid_key_name(&key) {
                    return Err(format!("invalid key name: {key}"));
                }
                self.tmux.send_key(&name, &key)?;
                std::thread::sleep(Duration::from_millis(250));
            }
        }
        std::thread::sleep(Duration::from_millis(1200));
        let pane = self.tmux.capture(&name, 80).unwrap_or_default();
        Ok(json!({
            "session": name,
            "sent": true,
            "pane_tail": crate::tmux::pane_tail(&pane, 40, 3000),
        }))
    }

    fn tool_tmux_read(&self, args: &Value) -> Result<Value, String> {
        let name = self.tmux.assert_own_session(&arg_string(args, "session").unwrap_or_default())?;
        if !self.tmux.exists(&name) {
            return Err(format!("no such session: {name}"));
        }
        let lines = arg_number(args, "lines").unwrap_or(120.0).clamp(10.0, 400.0) as usize;
        let wait = arg_number(args, "wait_seconds").unwrap_or(0.0).clamp(0.0, 120.0);
        let mut pane = self.tmux.capture(&name, lines)?;
        if wait > 0.0 {
            let deadline = Instant::now() + Duration::from_secs_f64(wait);
            let mut prev = pane.clone();
            while Instant::now() < deadline {
                std::thread::sleep(Duration::from_millis(2500));
                let cur = self.tmux.capture(&name, lines)?;
                pane = cur.clone();
                if cur == prev {
                    break;
                }
                prev = cur;
            }
        }
        Ok(json!({ "session": name, "pane": last_chars(&pane, 12000) }))
    }

    fn tool_tmux_list(&self) -> Value {
        let sessions = match self.tmux.list_sessions() {
            Ok(list) => list,
            Err(_) => return json!({ "sessions": [] }),
        };
        let meta = self.load_tmux_meta();
        let prefix = format!("{}-", self.config().session_prefix);
        let sessions: Vec<Value> = sessions
            .into_iter()
            .filter(|(name, _, _)| name.starts_with(&prefix))
            .map(|(name, created, windows)| {
                let m = meta.get(&name);
                json!({
                    "name": name,
                    "created": created,
                    "windows": windows,
                    "task": m.map(|m| m.task.clone()).filter(|t| !t.is_empty()),
                    "createdBy": m.and_then(|m| m.created_by.clone()),
                    "engine": m.and_then(|m| m.engine.clone()),
                    "model": m.and_then(|m| m.model.clone()),
                })
            })
            .collect();
        json!({ "sessions": sessions })
    }

    fn tool_tmux_kill(&self, args: &Value) -> Result<Value, String> {
        let name = self.tmux.assert_own_session(&arg_string(args, "session").unwrap_or_default())?;
        if !self.tmux.exists(&name) {
            return Err(format!("no such session: {name}"));
        }
        self.tmux.kill(&name)?;
        let mut meta = self.load_tmux_meta();
        meta.remove(&name);
        self.save_tmux_meta(&meta);
        Ok(json!({ "session": name, "killed": true }))
    }

    fn tool_config_get(&self) -> Value {
        let detected = self.detected_engines();
        let cfg = self.config_snapshot();
        let cfg = &cfg;
        let heartbeat = if cfg.heartbeat_model == cfg.front_model
            && cfg.heartbeat_effort == cfg.front_effort
        {
            json!({ "inheritsFrontEnd": true })
        } else {
            json!({
                "model": cfg.heartbeat_model,
                "effort": cfg.heartbeat_effort,
                "serviceTier": cfg.heartbeat_service_tier,
                "inheritsFrontEnd": false,
            })
        };
        json!({
            "configuration": slot_summary(cfg),
            "engine": cfg.front_engine,
            "subagentEngine": cfg.sub_engine,
            "frontEnd": {
                "model": cfg.front_model,
                "effort": cfg.front_effort,
                "serviceTier": cfg.front_service_tier,
                "serves": "conversation + heartbeat",
            },
            "subAgents": { "model": cfg.sub_model, "effort": cfg.sub_effort },
            "heartbeat": heartbeat,
            "availableEngines": detected.iter().map(|d| json!({
                "name": d.name,
                "label": d.label,
                "installed": d.installed,
                "likelySignedIn": d.likely_signed_in,
                "defaultFrontEnd": d.default_front_end,
                "defaultBackEnd": d.default_back_end,
            })).collect::<Vec<_>>(),
        })
    }

    fn tool_config_set(&self, args: &Value) -> Result<Value, String> {
        let slot = arg_string(args, "slot").unwrap_or_default();
        if !["front", "subagents", "heartbeat"].contains(&slot.as_str()) {
            return Err("config_set: slot must be front, subagents or heartbeat".to_string());
        }
        // Validate into a working copy; commit + persist only on
        // success (tool results and errors match the JS; the JS
        // mutates its in-memory config before a later validation
        // error, which no tool result ever exposes).
        let mut updates: Vec<(String, Option<String>)> = Vec::new();
        let mut notes: Vec<Value> = Vec::new();
        let mut cfg = self.config_snapshot();
        let has_model = arg_string(args, "model").is_some_and(|m| !m.is_empty());
        let has_engine = arg_string(args, "engine").is_some_and(|e| !e.is_empty());
        let has_effort = args.get("effort").is_some();
        let check_effort = |cfg_effort: &mut String, key: &str, updates: &mut Vec<(String, Option<String>)>| -> Result<(), String> {
            let e = arg_string(args, "effort").unwrap_or_default();
            if !valid_effort(&e) {
                return Err(format!(
                    "config_set: implausible effort: {}",
                    e.chars().take(40).collect::<String>()
                ));
            }
            *cfg_effort = e.clone();
            updates.push((key.to_string(), if e.is_empty() { None } else { Some(e) }));
            Ok(())
        };
        let checked_engine = |updates: &mut Vec<(String, Option<String>)>,
                              notes: &mut Vec<Value>,
                              front: bool|
         -> Result<String, String> {
            let e = arg_string(args, "engine").unwrap_or_default().to_lowercase();
            if !ENGINE_NAMES.contains(&e.as_str()) {
                return Err(format!(
                    "config_set: unknown engine {e} (supported: {})",
                    ENGINE_NAMES.join(", ")
                ));
            }
            if front {
                updates.push(("AGENT_ENGINE".to_string(), Some(e.clone())));
                notes.push(json!("existing conversations keep their history where the new engine can resume them; any that cannot resume restart fresh with a recap"));
            } else {
                updates.push(("SUBAGENT_ENGINE".to_string(), Some(e.clone())));
                notes.push(json!("applies to sessions created after this change; running sessions are untouched"));
            }
            Ok(e)
        };
        match slot.as_str() {
            "front" => {
                if has_engine {
                    cfg.front_engine = checked_engine(&mut updates, &mut notes, true)?;
                }
                if has_model {
                    let m = arg_string(args, "model").unwrap_or_default();
                    if !valid_model_id(&m) {
                        return Err(format!("config_set: implausible model id: {}", m.chars().take(40).collect::<String>()));
                    }
                    cfg.front_model = m.clone();
                    updates.push(("AGENT_MODEL".to_string(), Some(m)));
                }
                if has_effort {
                    check_effort(&mut cfg.front_effort, "AGENT_EFFORT", &mut updates)?;
                }
                if !has_engine && !has_model && !has_effort {
                    return Err("config_set: nothing to change".to_string());
                }
            }
            "subagents" => {
                if has_engine {
                    cfg.sub_engine = checked_engine(&mut updates, &mut notes, false)?;
                }
                if has_model {
                    let m = arg_string(args, "model").unwrap_or_default();
                    if !valid_model_id(&m) {
                        return Err(format!("config_set: implausible model id: {}", m.chars().take(40).collect::<String>()));
                    }
                    cfg.sub_model = m.clone();
                    updates.push(("SUBAGENT_MODEL".to_string(), Some(m)));
                }
                if has_effort {
                    check_effort(&mut cfg.sub_effort, "SUBAGENT_EFFORT", &mut updates)?;
                }
                if !has_engine && !has_model && !has_effort {
                    return Err("config_set: nothing to change".to_string());
                }
            }
            _ => {
                if has_engine {
                    return Err("config_set: the heartbeat shares the front-end engine; change the front slot instead".to_string());
                }
                if has_model {
                    let m = arg_string(args, "model").unwrap_or_default();
                    if !valid_model_id(&m) {
                        return Err(format!("config_set: implausible model id: {}", m.chars().take(40).collect::<String>()));
                    }
                    cfg.heartbeat_model = m.clone();
                    updates.push(("HEARTBEAT_MODEL".to_string(), Some(m)));
                }
                if has_effort {
                    check_effort(&mut cfg.heartbeat_effort, "HEARTBEAT_EFFORT", &mut updates)?;
                }
                if !has_model && !has_effort {
                    return Err("config_set: nothing to change".to_string());
                }
                notes.push(json!("the heartbeat now runs on its own model; to rejoin the front end, set the heartbeat model and effort back to the front-end values"));
            }
        }
        if !updates.is_empty() {
            persist_env(&cfg.env_path(), &updates).map_err(|e| e.to_string())?;
        }
        let summary = slot_summary(&cfg);
        *self.config() = cfg;
        Ok(json!({ "changed": slot, "configuration": summary, "notes": notes }))
    }

    fn load_setup(&self) -> Option<crate::setup::SetupState> {
        std::fs::read_to_string(self.config().state_dir().join("setup.json"))
            .ok()
            .and_then(|s| serde_json::from_str(&s).ok())
    }

    fn save_setup(&self, state: &crate::setup::SetupState) {
        if let Err(e) =
            write_json_atomic(&self.config().state_dir().join("setup.json"), state)
        {
            eprintln!("setup state save failed: {e}");
        }
    }

    /// Whether the first-boot setup conversation is active (the JS
    /// `setupActive`, evaluated once): a saved in-progress step
    /// resumes; a missing identity or an uninstalled configured
    /// engine starts setup; otherwise setup is marked done.
    /// This port's built-in non-catalog engines (`mock`, `command`)
    /// are already a working configuration, so setup never
    /// activates for them.
    pub fn setup_active(&self) -> bool {
        {
            let mut setup = self.setup.lock().expect("setup lock poisoned");
            if setup.0 {
                return setup.1.is_some();
            }
            setup.0 = true;
        }
        let configured_engine = self.config().front_engine.clone();
        if !ENGINE_NAMES.contains(&configured_engine.as_str()) {
            return false;
        }
        if let Some(prior) = self.load_setup() {
            if prior.done {
                return false;
            }
            if prior.step.is_some() {
                self.setup.lock().expect("setup lock poisoned").1 = Some(prior);
                return true;
            }
        }
        let identity_missing = std::fs::read_to_string(self.config().identity_path())
            .map(|t| t.trim().is_empty())
            .unwrap_or(true);
        let override_list = self
            .detected_override
            .lock()
            .expect("detected override lock poisoned")
            .clone();
        let front_engine = self.config().front_engine.clone();
        let engine_missing = match &override_list {
            Some(list) => !list.iter().any(|d| d.name == front_engine && d.installed),
            None => crate::detect::resolve_engine_bin(&front_engine).is_none(),
        };
        if identity_missing || engine_missing {
            let state = crate::setup::SetupState::at_engine_step();
            self.save_setup(&state);
            self.setup.lock().expect("setup lock poisoned").1 = Some(state);
            return true;
        }
        self.save_setup(&crate::setup::SetupState::done());
        false
    }

    /// One setup-conversation turn (the JS `setupTurn`): engine,
    /// then models, then persona. Posts through the normal
    /// rendering boundary.
    pub fn setup_turn(
        &self,
        channel: &str,
        thread_ts: Option<&str>,
        raw_body: &str,
    ) -> Result<(), String> {
        use crate::detect::{engine_install_hint, frontend_model, worker_effort, worker_model};
        use crate::setup::{fmt_opt, parse_engine_pick, SetupState, STEP_ENGINE, STEP_MODELS, STEP_PERSONA};
        let body = raw_body.trim().to_string();
        let mut state = self
            .setup
            .lock()
            .expect("setup lock poisoned")
            .1
            .clone()
            .unwrap_or_else(SetupState::at_engine_step);
        let step = state.step.clone().unwrap_or_else(|| STEP_ENGINE.to_string());
        if step == STEP_ENGINE {
            let detected = self.detected_engines();
            let usable: Vec<DetectedEngine> =
                detected.iter().filter(|d| d.installed).cloned().collect();
            if usable.is_empty() {
                let list = detected
                    .iter()
                    .map(|d| format!("- {}: {}", d.label, engine_install_hint(&d.name)))
                    .collect::<Vec<_>>()
                    .join("\n");
                return self.post_reply(
                    channel,
                    thread_ts,
                    &format!("Welcome. Before I can be anyone, I need an engine - one of the agent CLIs - and this machine has none installed yet. Any of these will do:\n{list}\n\nInstall one, sign in, and message me again."),
                );
            }
            if let Some(idx) = parse_engine_pick(&body, &usable) {
                let pick = usable[idx].clone();
                state.engine = Some(pick.name.clone());
                state.step = Some(STEP_MODELS.to_string());
                self.save_setup(&state);
                self.setup.lock().expect("setup lock poisoned").1 = Some(state);
                return self.post_reply(channel, thread_ts, &models_prompt(&pick));
            }
            let lines = usable
                .iter()
                .enumerate()
                .map(|(i, d)| {
                    format!(
                        "{}. {} {} - front end {}, sub agents {}{}",
                        i + 1,
                        d.label,
                        if d.likely_signed_in { "(signed in)" } else { "(installed; sign-in not confirmed)" },
                        fmt_opt(&d.default_front_end),
                        fmt_opt(&d.default_back_end),
                        d.default_back_end_effort.as_ref().map_or(String::new(), |e| format!(" @ {e}")),
                    )
                })
                .collect::<Vec<_>>()
                .join("\n");
            return self.post_reply(
                channel,
                thread_ts,
                &format!("Welcome - let's set me up; three short steps.\n\nFirst, my engine. I found these on this machine:\n{lines}\n\nReply with a number."),
            );
        }
        if step == STEP_MODELS {
            let detected = self.detected_engines();
            let engine_name = state.engine.clone().unwrap_or_default();
            let d = detected
                .iter()
                .find(|x| x.name == engine_name)
                .cloned()
                .unwrap_or_else(|| {
                    let mut d = DetectedEngine::synthetic(&engine_name, false);
                    d.label = engine_name.clone();
                    d.default_front_end = frontend_model(&engine_name).map(str::to_string);
                    d.default_back_end = worker_model(&engine_name).map(str::to_string);
                    d.default_back_end_effort = worker_effort(&engine_name).map(str::to_string);
                    d
                });
            let low = body.to_lowercase();
            if low == "ok" || low == "okay" || low == "yes" || low.is_empty() {
                state.front = d.default_front_end.clone();
                state.back = d.default_back_end.clone();
                state.back_effort = Some(d.default_back_end_effort.clone().unwrap_or_default());
            } else {
                let front_re = regex::Regex::new(r"(?i)front[=:\s]+(\S+)")
                    .expect("static front regex");
                let back_re = regex::Regex::new(r"(?i)back[=:\s]+(\S+)")
                    .expect("static back regex");
                let fm = front_re.captures(&body).map(|c| c[1].to_string());
                let bm = back_re.captures(&body).map(|c| c[1].to_string());
                if fm.is_none() && bm.is_none() {
                    return self.post_reply(
                        channel,
                        thread_ts,
                        "Reply OK to accept the defaults, or tell me changes like \"front <model>\" / \"back <model>\".",
                    );
                }
                state.front = fm.or_else(|| d.default_front_end.clone());
                state.back = bm.or_else(|| d.default_back_end.clone());
                state.back_effort = Some(d.default_back_end_effort.clone().unwrap_or_default());
            }
            state.step = Some(STEP_PERSONA.to_string());
            self.save_setup(&state);
            let effort_note = state
                .back_effort
                .as_deref()
                .filter(|e| !e.is_empty())
                .map_or(String::new(), |e| format!(" @ {e}"));
            let text = format!(
                "Engine: {}. Front end: {}. Sub agents: {}{}.\n\nLast step: in a sentence or two, who should I be? A name, a character, a voice - this becomes my identity, and you can refine it any time.",
                d.label,
                fmt_opt(&state.front),
                fmt_opt(&state.back),
                effort_note,
            );
            self.setup.lock().expect("setup lock poisoned").1 = Some(state);
            return self.post_reply(channel, thread_ts, &text);
        }
        if step == STEP_PERSONA {
            if body.chars().count() < 3 {
                return self.post_reply(
                    channel,
                    thread_ts,
                    "Give me at least a short brief - a name and a sentence about how I should come across.",
                );
            }
            std::fs::write(
                self.config().identity_path(),
                format!("# Identity\n\n{body}\n"),
            )
            .map_err(|e| e.to_string())?;
            let engine_name = state.engine.clone().unwrap_or_default();
            let mut updates: Vec<(String, Option<String>)> =
                vec![("AGENT_ENGINE".to_string(), Some(engine_name.clone()))];
            if let Some(front) = &state.front {
                if Some(front.as_str()) != frontend_model(&engine_name) {
                    updates.push(("AGENT_MODEL".to_string(), Some(front.clone())));
                }
            }
            if let Some(back) = &state.back {
                if Some(back.as_str()) != worker_model(&engine_name) {
                    updates.push(("SUBAGENT_MODEL".to_string(), Some(back.clone())));
                }
            }
            persist_env(&self.config().env_path(), &updates).map_err(|e| e.to_string())?;
            self.config().front_engine = engine_name;
            if let Some(front) = &state.front {
                self.config().front_model = front.clone();
            }
            if let Some(back) = &state.back {
                self.config().sub_model = back.clone();
            }
            if let Some(effort) = state.back_effort.as_deref().filter(|e| !e.is_empty()) {
                self.config().sub_effort = effort.to_string();
            }
            {
                let fresh = load_identity(&self.config_snapshot());
                *self.identity.lock().expect("identity lock poisoned") = fresh;
            }
            self.setup.lock().expect("setup lock poisoned").1 = None;
            self.save_setup(&SetupState::done());
            *self.detect_cache.lock().expect("detect cache lock poisoned") = None;
            let done_cfg = self.config_snapshot();
            eprintln!("setup conversation completed: {}", slot_summary(&done_cfg));
            return self.post_reply(
                channel,
                thread_ts,
                &format!(
                    "Setup complete - I'm yours. Engine: {}; front end: {}; sub agents: {}.\n\nSay hello and I'll introduce myself properly.",
                    done_cfg.front_engine, done_cfg.front_model, done_cfg.sub_model
                ),
            );
        }
        Ok(())
    }

    /// Handle one user message (legacy entry point: no speaker name,
    /// no bridge semantics). The daemon uses [`App::handle_inbound`].
    pub fn handle_user_message(
        &self,
        key: &str,
        channel: &str,
        thread_ts: Option<&str>,
        text: &str,
    ) -> Result<(), String> {
        self.handle_turn(key, channel, thread_ts, thread_ts, text, None, None, false)?;
        Ok(())
    }

    /// Handle one routed Socket Mode message, with bridge behavior:
    /// a non-mention bridge message carries [`BRIDGE_NOTE`], and a
    /// final reply of exactly SILENCE on such a turn is a deliberate
    /// no-post (no empty-reply retry, no placeholder). The
    /// conversation is persisted either way, so a silent turn's
    /// session stays supervised exactly like a speaking turn's.
    /// Bot-authored messages never reach here: routing drops them
    /// upstream (`route_event`), so bridge replies cannot chain.
    pub fn handle_inbound(&self, msg: &InboundMessage) -> Result<HandleOutcome, String> {
        // First-boot setup belongs to DMs; a channel mention during
        // setup gets a pointer, not a half-finished flow.
        if self.setup_active() {
            if msg.is_dm {
                self.setup_turn(&msg.channel, msg.reply_thread_ts.as_deref(), &msg.text)?;
            } else {
                self.post_reply(
                    &msg.channel,
                    msg.reply_thread_ts.as_deref(),
                    "I am still being set up - send me a direct message and we will finish it there.",
                )?;
            }
            return Ok(HandleOutcome::Setup);
        }
        let speaker = msg.user_name.as_deref().unwrap_or(&msg.user);
        self.handle_turn(
            &msg.key,
            &msg.channel,
            msg.reply_thread_ts.as_deref(),
            Some(msg.thread_root.as_str()),
            &msg.text,
            Some(speaker),
            Some(msg.user.as_str()),
            msg.is_bridge && !msg.is_mention,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn handle_turn(
        &self,
        key: &str,
        channel: &str,
        thread_ts: Option<&str>,
        thread_root: Option<&str>,
        text: &str,
        speaker: Option<&str>,
        user_id: Option<&str>,
        bridge_non_mention: bool,
    ) -> Result<HandleOutcome, String> {
        // Status goes on the thread root (the JS `threadRoot`), which
        // for a top-level bridge message is that message's own ts
        // even though the reply itself is a plain channel post.
        let status_thread = thread_root.or(thread_ts);
        let existing = self.conversations().get(key).cloned();
        let body = if text.trim().is_empty() {
            "(mentioned you with no message text — greet them briefly and ask what they need)"
        } else {
            text
        };
        let addressed = match speaker {
            Some(name) => format!("[{name}]\n{body}"),
            None => body.to_string(),
        };
        // New threads get identity + rules ahead of the first turn's
        // text; existing threads just continue. (The baseline
        // prototype sent ONLY identity+rules on the first turn and
        // dropped the user's text — invisible with MockEngine, fatal
        // for a real engine.)
        let mut prompt = match &existing {
            Some(_) => addressed,
            None => format!("{}\n\n{}", self.persona(), addressed),
        };
        if bridge_non_mention {
            prompt.push_str("\n\n");
            prompt.push_str(BRIDGE_NOTE);
        }
        eprintln!(
            "turn key={key} resume={} chars={}",
            existing.is_some(),
            body.chars().count()
        );
        self.set_thread_status(key, channel, status_thread, PHASE_THINKING, None);
        let ctx = ToolLoopContext {
            user_id: user_id.map(str::to_string),
            channel: channel.to_string(),
            reply_thread_ts: thread_ts.map(str::to_string),
            thread_root: status_thread.map(str::to_string),
            known_sessions: Vec::new(),
            prose_mode: ProseMode::PostImmediately,
            slot: TurnSlot::Conversation,
        };
        let run = (|this: &Self| -> Result<ToolLoopOutcome, String> {
            let initial = this.run_turn_with_fallback(key, &prompt, body, TurnSlot::Conversation)?;
            let mut out = this.run_tool_loop(key, initial.response, &ctx, body)?;
            if out.response.trim().is_empty() {
                // The engine returned an empty final reply: one
                // nudged retry beats posting a placeholder. (As in
                // the JS, the retry's loop outcome replaces the
                // first, created sessions included.)
                eprintln!("empty final reply; retrying with a nudge key={key}");
                let seed = this.run_turn_with_fallback(
                    key,
                    "[System note: your previous reply was empty. Answer the user now, in plain text, with what they asked for.]",
                    body,
                    TurnSlot::Conversation,
                )?;
                out = this.run_tool_loop(key, seed.response, &ctx, body)?;
            }
            Ok(out)
        })(self);
        let out = match run {
            Ok(o) => o,
            Err(e) => {
                self.clear_thread_status(key);
                return Err(e);
            }
        };
        // Engines that never report a conversation id still get a
        // stable local one, so the next turn continues the thread
        // (the JS keeps only ids the engine reports; every adapter
        // there reports one).
        let known_conversation = self.conversations().contains_key(key);
        if !known_conversation {
            self.conversations().insert(key.to_string(), format!("conv-{key}"));
            if let Err(e) = self.save_conversations() {
                self.clear_thread_status(key);
                return Err(e);
            }
        }
        // Sessions still running at the end of the turn pass to the
        // heartbeat for continued supervision and reporting.
        let live_supervised = self.register_supervision(
            key,
            channel,
            thread_ts.map(str::to_string),
            status_thread.map(str::to_string),
            out.created_sessions.clone(),
            body,
        );
        let raw_reply = out.response.trim().to_string();
        // #bridge discretion: a SILENCE final reply means the agent
        // chose not to speak. Post nothing. Sessions created by the
        // turn stay supervised exactly as a speaking turn's would.
        if bridge_non_mention && raw_reply.eq_ignore_ascii_case("SILENCE") {
            eprintln!("bridge silence key={key}");
            self.settle_thread_status_with_count(
                key,
                channel,
                status_thread,
                live_supervised.len(),
            );
            return Ok(HandleOutcome::Silence);
        }
        // post_reply is the rendering boundary: it must see the
        // reply's markdown intact, so strip tool markup ONLY —
        // never pre-convert (the 2026-10-26 bug).
        let mut reply = strip_tool_markup(&raw_reply);
        if reply.trim().is_empty() {
            reply = if raw_reply.is_empty() {
                "(no response)".to_string()
            } else {
                "Acknowledged. I will attend to it.".to_string()
            };
        } else if reply != raw_reply {
            eprintln!("tool markup stripped before posting key={key}");
        }
        match self.post_reply(channel, thread_ts, &reply) {
            Ok(()) => {
                eprintln!("replied key={key}");
                self.settle_thread_status_with_count(
                    key,
                    channel,
                    status_thread,
                    live_supervised.len(),
                );
                Ok(HandleOutcome::Posted)
            }
            Err(e) => {
                self.clear_thread_status(key);
                Err(e)
            }
        }
    }

    /// Register sessions for heartbeat supervision.
    pub fn supervise(&self, key: &str, channel: &str, sessions: Vec<String>, summary: &str) {
        self.supervise_thread(key, channel, None, sessions, summary);
    }

    /// Register sessions against a reply thread, and persist the
    /// registry. Pane hashes are seeded now from the live panes
    /// (the JS `registerSupervision` behavior), so an unchanged
    /// first cycle earns silence. `last_check` stays 0 — this
    /// programmatic entry point is also the test seam for synthetic
    /// heartbeat clocks, where wall-clock stamps would never come
    /// due; turn-driven registration goes through
    /// [`App::register_supervision`], which stamps real time.
    pub fn supervise_thread(
        &self,
        key: &str,
        channel: &str,
        thread_ts: Option<String>,
        sessions: Vec<String>,
        summary: &str,
    ) {
        let live = self.live_among(&sessions);
        let hashes = self.pane_hashes_for(&live);
        self.supervision().insert(
            key.to_string(),
            SupervisionEntry {
                channel: channel.to_string(),
                status_thread_ts: thread_ts.clone(),
                thread_ts,
                sessions,
                task_summary: summary.to_string(),
                last_check: 0,
                idle_since: None,
                idle_escalations: 0,
                pane_hashes: hashes,
                skips: 0,
            },
        );
        self.save_supervision();
    }

    /// One heartbeat tick over every entry (ungated; the daemon uses
    /// [`App::heartbeat_cycle`], which only evaluates due entries and
    /// runs their turns). Returns (key, decision) per entry and
    /// updates idle state per the decision semantics; entries with no
    /// live sessions are removed (their ending already earned a turn).
    pub fn heartbeat_tick(&self, now_ms: u64) -> Vec<(String, Decision)> {
        self.heartbeat_tick_inner(now_ms, false)
    }

    fn heartbeat_tick_inner(&self, now_ms: u64, only_due: bool) -> Vec<(String, Decision)> {
        // Waiting is not dead: re-apply the (count-bearing) status on
        // supervised threads between turns so the indicator persists
        // (JS `startHeartbeat` does this on every tick, due or not).
        let tracked: Vec<String> = self.supervision().keys().cloned().collect();
        for key in &tracked {
            self.apply_thread_status(key);
        }
        let mut out = Vec::new();
        let mut dead = Vec::new();
        for (key, entry) in self.supervision().iter_mut() {
            if only_due && entry.last_check != 0 && now_ms.saturating_sub(entry.last_check) < HEARTBEAT_MS {
                continue;
            }
            let live: Vec<String> = entry
                .sessions
                .iter()
                .filter(|s| self.tmux.exists(s))
                .cloned()
                .collect();
            if live.is_empty() {
                dead.push(key.clone());
                out.push((key.clone(), Decision::Turn));
                continue;
            }
            let same_set = live.len() == entry.sessions.len()
                && live.iter().all(|s| entry.sessions.contains(s));
            let mut hashes: BTreeMap<String, Option<String>> = BTreeMap::new();
            for s in &live {
                let h = self
                    .tmux
                    .capture_visible(s)
                    .ok()
                    .map(|pane| pane_screen_hash(&pane));
                hashes.insert(s.clone(), h);
            }
            // The JS predicate: every live session has a non-null
            // stored hash equal to its current one.
            let hashes_match = !entry.pane_hashes.is_empty()
                && live.iter().all(|s| {
                    matches!(
                        (hashes.get(s), entry.pane_hashes.get(s)),
                        (Some(Some(a)), Some(Some(b))) if a == b
                    )
                });
            let has_entry = true;
            let decision = heartbeat_decision(
                has_entry,
                same_set,
                hashes_match,
                entry.idle_since,
                entry.idle_escalations,
                now_ms,
            );
            match decision {
                Decision::Turn => {
                    entry.idle_since = Some(now_ms);
                    entry.idle_escalations = 0;
                }
                Decision::Escalate => {
                    entry.idle_since = Some(now_ms);
                    entry.idle_escalations += 1;
                }
                Decision::Skip => {
                    entry.skips += 1;
                    if entry.idle_since.is_none() {
                        entry.idle_since = Some(now_ms);
                    }
                }
            }
            entry.pane_hashes = hashes;
            entry.last_check = now_ms;
            out.push((key.clone(), decision));
        }
        for key in dead {
            self.supervision().remove(&key);
        }
        if !out.is_empty() {
            self.save_supervision();
        }
        out
    }

    /// The JS `startHeartbeat` tick, split for the per-conversation
    /// queues: re-apply tracked statuses, then return the keys that
    /// are due a cycle (stamping `lastCheck` now, before their
    /// queued evaluation runs). Pair with [`App::heartbeat_for_key`].
    pub fn heartbeat_tick_jobs(&self, now_ms: u64) -> Vec<String> {
        let keys: Vec<String> = self.supervision().keys().cloned().collect();
        for key in &keys {
            self.apply_thread_status(key);
        }
        let mut due = Vec::new();
        for key in keys {
            let is_due = {
                let mut reg = self.supervision();
                match reg.get_mut(&key) {
                    Some(entry) if now_ms.saturating_sub(entry.last_check) >= HEARTBEAT_MS => {
                        entry.last_check = now_ms;
                        true
                    }
                    _ => false,
                }
            };
            if is_due {
                self.save_supervision();
                due.push(key);
            }
        }
        due
    }

    /// Evaluate and, where earned, run one conversation's heartbeat
    /// turn (the body of a due [`App::heartbeat_tick_jobs`] key).
    /// A model turn happens only on a pane change, a session
    /// ending/set change, a legacy entry without seeded hashes, or
    /// an idle escalation (2h, then 4h, then 8h, hard cap 3, then
    /// silence) — the [`heartbeat_decision`] rules. Returns the
    /// decision, or `None` when supervision has ended.
    pub fn heartbeat_for_key(&self, key: &str, now_ms: u64) -> Option<Decision> {
        let entry = self.supervision().get(key).cloned()?;
        {
            let live_now = self.live_among(&entry.sessions);
            let same_set = live_now.len() == entry.sessions.len()
                && live_now.iter().all(|s| entry.sessions.contains(s));
            let mut hashes_match = false;
            if same_set && !live_now.is_empty() && !entry.pane_hashes.is_empty() {
                let now_hashes = self.pane_hashes_for(&live_now);
                hashes_match = live_now.iter().all(|s| {
                    matches!(
                        (now_hashes.get(s), entry.pane_hashes.get(s)),
                        (Some(Some(a)), Some(Some(b))) if a == b
                    )
                });
            }
            let decision = heartbeat_decision(
                true,
                same_set,
                hashes_match,
                entry.idle_since,
                entry.idle_escalations,
                now_ms,
            );
            if decision == Decision::Skip {
                if let Some(e) = self.supervision().get_mut(key) {
                    e.skips += 1;
                    e.last_check = now_ms;
                    if e.idle_since.is_none() {
                        e.idle_since = Some(now_ms);
                    }
                }
                self.save_supervision();
                eprintln!("heartbeat skipped (no change) key={key}");
                return Some(decision);
            }
            if let Err(e) = self.heartbeat_turn(key, &entry, decision == Decision::Escalate, now_ms) {
                eprintln!("heartbeat turn failed key={key}: {e}");
                if is_quota_error_text(&e) {
                    // The engine's window is exhausted: seed pane
                    // hashes anyway so later cycles can skip
                    // silently instead of retrying a dead quota
                    // every five minutes.
                    let sessions = self
                        .supervision()
                        .get(key)
                        .map(|en| en.sessions.clone())
                        .unwrap_or_default();
                    if !sessions.is_empty() {
                        let hashes = self.pane_hashes_for(&sessions);
                        if let Some(en) = self.supervision().get_mut(key) {
                            en.pane_hashes = hashes;
                            en.last_check = now_ms;
                            en.idle_since = Some(now_ms);
                        }
                        self.save_supervision();
                        eprintln!(
                            "heartbeat hashes seeded despite quota (deterministic skips engaged) key={key}"
                        );
                    }
                }
            }
            Some(decision)
        }
    }

    /// One full heartbeat cycle, serially: the due keys from
    /// [`App::heartbeat_tick_jobs`], each run through
    /// [`App::heartbeat_for_key`]. The daemon enqueues the same
    /// work per conversation instead of running it inline.
    pub fn heartbeat_cycle(&self, now_ms: u64) -> Vec<(String, Decision)> {
        self.heartbeat_tick_jobs(now_ms)
            .into_iter()
            .filter_map(|key| self.heartbeat_for_key(&key, now_ms).map(|d| (key, d)))
            .collect()
    }

    fn heartbeat_turn(
        &self,
        key: &str,
        entry: &SupervisionEntry,
        idle_escalation: bool,
        now_ms: u64,
    ) -> Result<(), String> {
        let live = self.live_among(&entry.sessions);
        let existing = self.conversations().contains_key(key);
        // Annotate each session with the engine it was BORN with,
        // so a session stalled on its own engine's usage limit is
        // never mistaken for the agent itself being limited.
        let meta = self.load_tmux_meta();
        let describe = |s: &str| -> String {
            match meta.get(s) {
                Some(m) if m.engine.as_deref().is_some_and(|e| !e.is_empty()) => {
                    let engine = m.engine.as_deref().unwrap_or_default();
                    match m.model.as_deref().filter(|x| !x.is_empty()) {
                        Some(model) => format!("{s} (created on {engine} / {model})"),
                        None => format!("{s} (created on {engine})"),
                    }
                }
                _ => s.to_string(),
            }
        };
        let list_text = if live.is_empty() {
            "none — all sessions for this task have ended".to_string()
        } else {
            live.iter().map(|s| describe(s)).collect::<Vec<_>>().join(", ")
        };
        let foreign: Vec<&String> = live
            .iter()
            .filter(|s| {
                meta.get(*s)
                    .and_then(|m| m.engine.as_deref())
                    .is_some_and(|e| !e.is_empty() && e != self.config().sub_engine)
            })
            .collect();
        let foreign_note = if foreign.is_empty() {
            String::new()
        } else {
            format!(
                "\nNote: {} — sessions keep the engine they were created with; your current sub-agent engine is {}. If one of those sessions is stuck on a usage limit, that is its own engine's limit, not yours: do not keep re-trying it. Either leave it parked until its limit resets, or preserve what it has gathered and move its work to a fresh session on your current engine.",
                foreign.iter().map(|s| describe(s)).collect::<Vec<_>>().join(", "),
                self.config().sub_engine
            )
        };
        let idle_note = if idle_escalation {
            "\nNote: these sessions have been unchanged for a long stretch, and this check is a rare idle escalation, not a sign of new activity. Look carefully for a session that is hung, waiting on something, or finished without being collected."
        } else {
            ""
        };
        let hb = format!(
            "[Heartbeat]\nSessions still running for this task: {list_text}.{foreign_note}{idle_note}\nCheck on the work now: read each running session, steer any that are stuck or asking something (a numbered permission menu takes Enter alone), and collect any finished results. If there is meaningful progress, a completed result, or a question the user must answer, reply with that message for the user, in your own words and with no mention of the machinery. If the work is simply still in progress with nothing new worth reporting, reply with exactly NO_UPDATE and nothing else."
        );
        let prompt = if existing { hb } else { format!("{}\n\n{hb}", self.persona()) };
        eprintln!(
            "heartbeat turn key={key} live={}{}",
            live.len(),
            if idle_escalation { " idle-escalation" } else { "" }
        );
        let status_thread = entry
            .status_thread_ts
            .clone()
            .or_else(|| entry.thread_ts.clone());
        if !live.is_empty() {
            self.set_thread_status(
                key,
                &entry.channel,
                status_thread.as_deref(),
                PHASE_WORKING,
                None,
            );
        }
        let initial = self.run_turn_with_fallback(key, &prompt, &entry.task_summary, TurnSlot::Heartbeat)?;
        let ctx = ToolLoopContext {
            user_id: None,
            channel: entry.channel.clone(),
            reply_thread_ts: entry.thread_ts.clone(),
            thread_root: status_thread.clone(),
            known_sessions: entry.sessions.clone(),
            prose_mode: ProseMode::CollectOnly,
            slot: TurnSlot::Heartbeat,
        };
        let out = self.run_tool_loop(key, initial.response, &ctx, &entry.task_summary)?;
        let known_conversation = self.conversations().contains_key(key);
        if !known_conversation {
            self.conversations().insert(key.to_string(), format!("conv-{key}"));
            self.save_conversations()?;
        }
        // Same boundary rule as the message path: strip tool markup
        // only; post_reply converts and escalates tables.
        let mut reply = strip_tool_markup(out.response.trim());
        let extras: Vec<String> = out
            .user_prose
            .iter()
            .map(|t| strip_tool_markup(t.trim()))
            .filter(|t| !t.is_empty())
            .collect();
        if reply == "NO_UPDATE" && !extras.is_empty() {
            reply = extras.join("\n\n");
        } else if !reply.is_empty() && reply != "NO_UPDATE" && !extras.is_empty() {
            reply = format!("{}\n\n{reply}", extras.join("\n\n"));
        }
        if !reply.is_empty() && reply != "NO_UPDATE" {
            self.post_reply(&entry.channel, entry.thread_ts.as_deref(), &reply)?;
            eprintln!("heartbeat update posted key={key}");
            self.apply_thread_status(key);
        } else {
            eprintln!("heartbeat no update key={key}");
        }
        let current = self.supervision().get(key).cloned().unwrap_or_else(|| entry.clone());
        let mut names = current.sessions.clone();
        for s in &out.created_sessions {
            if !names.contains(s) {
                names.push(s.clone());
            }
        }
        let still_live = self.live_among(&names);
        if !still_live.is_empty() {
            let hashes = self.pane_hashes_for(&still_live);
            self.supervision().insert(
                key.to_string(),
                SupervisionEntry {
                    sessions: still_live.clone(),
                    last_check: now_ms,
                    pane_hashes: hashes,
                    skips: 0,
                    idle_since: Some(now_ms),
                    // An ordinary turn resets the escalation count;
                    // an idle-escalation turn consumes one.
                    idle_escalations: if idle_escalation {
                        current.idle_escalations + 1
                    } else {
                        0
                    },
                    ..current
                },
            );
            self.save_supervision();
            self.settle_thread_status_with_count(
                key,
                &entry.channel,
                status_thread.as_deref(),
                still_live.len(),
            );
        } else {
            let removed = self.supervision().remove(key);
            if removed.is_some() {
                self.save_supervision();
                eprintln!("supervision complete key={key}");
                self.clear_thread_status(key);
            }
        }
        Ok(())
    }
}

/// The setup conversation's models step text (the JS `modelsPrompt`).
fn models_prompt(d: &DetectedEngine) -> String {
    format!(
        "Engine: {}.\n\nSecond, the models. My defaults for this engine:\n- Front end (conversation + heartbeat): {}\n- Sub agents (the heavy lifting): {}{}\n\nReply OK to accept - you can change either later just by asking me - or tell me changes like \"front <model>\" / \"back <model>\".",
        d.label,
        crate::setup::fmt_opt(&d.default_front_end),
        crate::setup::fmt_opt(&d.default_back_end),
        d.default_back_end_effort
            .as_ref()
            .map_or(String::new(), |e| format!(" @ {e}")),
    )
}

/// The JS `isQuotaError`: a usage-limit failure is not transient.
fn is_quota_error_text(text: &str) -> bool {
    let lower = text.to_lowercase();
    lower.contains("usage limit")
        || lower.contains("quota exceeded")
        || lower.split(|c: char| !c.is_ascii_digit()).any(|w| w == "429")
}

/// Read a string-ish tool argument the way the JS tool layer does
/// (`String(args.x)` for scalars; missing/null read as absent where
/// the JS checks truthiness).
fn arg_string(args: &Value, key: &str) -> Option<String> {
    args.get(key).and_then(|v| match v {
        Value::Null => None,
        Value::String(s) => Some(s.clone()),
        Value::Bool(b) => Some(b.to_string()),
        Value::Number(n) => Some(n.to_string()),
        _ => None,
    })
}

fn value_string(v: &Value) -> String {
    match v {
        Value::String(s) => s.clone(),
        Value::Bool(b) => b.to_string(),
        Value::Number(n) => n.to_string(),
        _ => String::new(),
    }
}

fn arg_number(args: &Value, key: &str) -> Option<f64> {
    args.get(key).and_then(|v| match v {
        Value::Number(n) => n.as_f64(),
        Value::String(s) => s.parse().ok(),
        _ => None,
    })
}

/// JS `/^[A-Za-z0-9][A-Za-z0-9._:\/-]{0,119}$/` for `config_set` model ids.
fn valid_model_id(m: &str) -> bool {
    let mut chars = m.chars();
    match chars.next() {
        Some(c) if c.is_ascii_alphanumeric() => {}
        _ => return false,
    }
    m.chars().count() <= 120
        && chars.all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | ':' | '/' | '-'))
}

/// JS `/^[a-z0-9-]{0,24}$/i` for `config_set` efforts.
fn valid_effort(e: &str) -> bool {
    e.chars().count() <= 24 && e.chars().all(|c| c.is_ascii_alphanumeric() || c == '-')
}

/// JS `/^[A-Za-z0-9-]{1,16}$/` for tmux_send key names.
fn valid_key_name(k: &str) -> bool {
    let n = k.chars().count();
    (1..=16).contains(&n) && k.chars().all(|c| c.is_ascii_alphanumeric() || c == '-')
}

fn last_chars(s: &str, n: usize) -> String {
    let total = s.chars().count();
    if total <= n {
        s.to_string()
    } else {
        s.chars().skip(total - n).collect()
    }
}

/// Base-36 rendering (JS `Date.now().toString(36)` in file names).
fn to_base36(mut n: u64) -> String {
    if n == 0 {
        return "0".to_string();
    }
    let mut out = Vec::new();
    while n > 0 {
        let d = (n % 36) as u8;
        out.push(if d < 10 { b'0' + d } else { b'a' + d - 10 } as char);
        n /= 36;
    }
    out.into_iter().rev().collect()
}
