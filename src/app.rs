//! The message loop, minimal: one conversation per thread, replies
//! through the single rendering boundary, heartbeat decisions per entry.

use crate::conversation::{cap_read_result, Directory, PostArgs, ReadArgs};
use crate::detect::{detect_engines, DetectedEngine, ENGINE_NAMES};
use crate::engine::{drive_registered_child, Engine, Turn, TurnSlot};
use crate::gate::{request_from_args, GateClient};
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
use crate::timers::{Timer, TimerStore};
use crate::tools::choices_blocks;
use crate::transport::{parse_block_action, InboundMessage, Outgoing, Transport};
use std::collections::{BTreeMap, BTreeSet};

/// Appended verbatim to turns for non-mention bridge messages.
pub const BRIDGE_NOTE: &str = "[System note: this message arrived in #bridge and was not addressed to you. Reply only if it addresses you by name or role, or you have something genuinely worth adding as your character. Otherwise reply with exactly: SILENCE. Never post filler, acknowledgements, or greetings here.]";

/// What one handled message did, for daemon logging and tests.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HandleOutcome {
    Posted,
    /// A scheduled reply persisted locally without a Slack destination.
    Saved,
    /// Bridge discretion: the agent replied SILENCE; nothing was
    /// posted and no retry or placeholder is substituted.
    Silence,
    /// The reply rendered to nothing; nothing was posted.
    Empty,
    /// A bridge message addressed only to another agent was ignored.
    Skipped,
    /// A first-boot setup-conversation turn (or the pointer to it).
    Setup,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum TurnKind {
    User,
    WakeUp,
}

/// User turns post mid-turn prose immediately; heartbeat turns collect
/// it for the end-of-turn summary.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProseMode {
    PostImmediately,
    CollectOnly,
}

/// Tool-loop routing, speaker, known sessions, and thread-status context.
#[derive(Debug, Clone)]
pub struct ToolLoopContext {
    pub user_id: Option<String>,
    pub channel: String,
    pub reply_thread_ts: Option<String>,
    /// The thread root: thread-status target and choice routing.
    pub thread_root: Option<String>,
    /// The spawning Slack event's own message timestamp.
    pub message_ts: Option<String>,
    pub known_sessions: Vec<String>,
    pub prose_mode: ProseMode,
    /// This turn was opened by a crew bot's mention: every outbound
    /// reply drops crew-bot mentions — the one-hop loop guard (see
    /// [`crate::transport::strip_crew_bot_mentions`]).
    pub bot_mention_turn: bool,
    /// Every turn in the loop uses this slot: the front end for
    /// conversation turns, the heartbeat slot for heartbeat turns.
    pub slot: TurnSlot,
}

impl ToolLoopContext {
    /// Outbound reply text for this turn: a turn a crew bot opened by
    /// mentioning this agent never tags crew bots, so one bot mention
    /// can cause at most one further turn.
    fn guard_outbound(&self, text: &str) -> String {
        if self.bot_mention_turn {
            crate::transport::strip_crew_bot_mentions(text)
        } else {
            text.to_string()
        }
    }
}

/// The final response, created sessions, and prose from a tool loop.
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

struct SessionTarget {
    tmux: Tmux,
    pane: String,
    session: String,
    cwd: std::path::PathBuf,
    gated: bool,
}

pub struct App<E: Engine, T: Transport> {
    pub config: std::sync::Mutex<Config>,
    pub identity: std::sync::Mutex<String>,
    pub engine: E,
    pub transport: T,
    pub conversations: std::sync::Mutex<Conversations>,
    /// Slack destinations observed before an engine has returned a session ID.
    observed_conversations: std::sync::Mutex<Directory>,
    /// People are context data, separate from conversation posting permissions.
    people: std::sync::Mutex<crate::people::Directory>,
    pub supervision: std::sync::Mutex<Supervision>,
    /// Serializes timer writes across conversations and the daemon's tick.
    timers: std::sync::Mutex<TimerStore>,
    pub tmux: Tmux,
    /// Canonical launch gate. Tests use a local fake with the same closed contract.
    pub gate: GateClient,
    tmux_meta_lock: std::sync::Mutex<()>,
    /// Presentation-only thread statuses, indexed by conversation key.
    pub thread_status: std::sync::Mutex<BTreeMap<String, ThreadStatusEntry>>,
    /// Engine-detection cache; `config_get` refreshes at most every 60s.
    detect_cache: std::sync::Mutex<Option<(Instant, Vec<DetectedEngine>)>>,
    /// Test seam: use this engine list instead of probing the host.
    pub detected_override: std::sync::Mutex<Option<Vec<DetectedEngine>>>,
    /// Soft limit for one turn's tool loop.
    pub turn_soft_limit: Duration,
    /// Delay before the single engine-turn retry.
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
        let timers = TimerStore::load(config.state_dir().join("timers.json"))
            .map_err(|error| format!("failed to load timers.json: {error}"))?;
        Ok(App {
            config: std::sync::Mutex::new(config),
            identity: std::sync::Mutex::new(identity),
            engine,
            transport,
            conversations: std::sync::Mutex::new(conversations),
            observed_conversations: std::sync::Mutex::new(Directory::default()),
            people: std::sync::Mutex::new(crate::people::Directory::default()),
            supervision: std::sync::Mutex::new(supervision),
            timers: std::sync::Mutex::new(timers),
            tmux: Tmux::new(&prefix),
            gate: GateClient::from_env(),
            tmux_meta_lock: std::sync::Mutex::new(()),
            thread_status: std::sync::Mutex::new(BTreeMap::new()),
            detect_cache: std::sync::Mutex::new(None),
            detected_override: std::sync::Mutex::new(None),
            turn_soft_limit: Duration::from_millis(TURN_SOFT_LIMIT_MS),
            engine_retry_delay: Duration::from_secs(4),
            setup: std::sync::Mutex::new((false, None)),
        })
    }

    /// Shared configuration: per-conversation queues run concurrently,
    /// while `config_set` and setup mutate it in place.
    pub fn config(&self) -> std::sync::MutexGuard<'_, Config> {
        self.config.lock().expect("config lock poisoned")
    }

    pub fn config_snapshot(&self) -> Config {
        self.config().clone()
    }

    pub fn conversations(&self) -> std::sync::MutexGuard<'_, Conversations> {
        self.conversations.lock().expect("conversations lock poisoned")
    }

    /// Snapshot only daemon-owned membership; model arguments never add entries.
    fn conversation_directory(&self) -> Directory {
        let bridge = self.config().bridge_channel_id.clone();
        let mut directory = Directory::new(&self.conversations(), bridge.as_deref());
        directory.merge(&self.observed_conversations.lock().expect("conversation directory lock poisoned"));
        directory
    }

    fn observe_conversation(&self, channel: &str, thread_ts: Option<&str>, dm_label: Option<&str>) {
        self.observed_conversations.lock().expect("conversation directory lock poisoned")
            .observe(channel, thread_ts, dm_label);
    }

    fn people_context(&self) -> String {
        let mut people = self.people.lock().expect("people directory lock poisoned");
        if let Err(error) = people.refresh(Instant::now, || self.transport.workspace_people()) {
            eprintln!("Slack people refresh failed: {error}");
        }
        people.prompt_context()
    }

    pub fn supervision(&self) -> std::sync::MutexGuard<'_, Supervision> {
        self.supervision.lock().expect("supervision lock poisoned")
    }

    pub fn thread_status(&self) -> std::sync::MutexGuard<'_, BTreeMap<String, ThreadStatusEntry>> {
        self.thread_status.lock().expect("thread status lock poisoned")
    }

    /// Override host engine detection for deterministic tests.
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

    /// Apply the tracked status; log failures without failing the turn.
    pub fn apply_thread_status(&self, key: &str) {
        let entry = { self.thread_status().get(key).cloned() };
        let Some(s) = entry else { return };
        let status = status_with_suffix(&s.status, s.count);
        if let Err(e) = self.transport.set_status(&s.channel, &s.thread_ts, &status, &s.loading) {
            eprintln!("setStatus failed key={key}: {e}");
        }
    }

    /// Set the thread's typing indicator. `count` overrides the tracked
    /// sub-agent count; `None` preserves it.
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

    /// Untrack the thread and send an empty status, ignoring failures.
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

    /// Read identity and rules afresh so identity.md edits take effect
    /// on the next new conversation without a restart.
    pub fn persona(&self) -> String {
        first_turn_prompt(&load_identity(&self.config()), OPERATING_RULES)
    }

    fn load_tmux_meta(&self) -> TmuxMeta {
        read_json_or_default(&self.config().state_dir().join("tmux-sessions.json"))
    }

    fn checked_tmux_meta(&self) -> Result<TmuxMeta, String> {
        let path = self.config().state_dir().join("tmux-sessions.json");
        match std::fs::read_to_string(path) {
            Ok(text) => serde_json::from_str(&text).map_err(|_| "session birth metadata is invalid; actions blocked".into()),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(TmuxMeta::new()),
            Err(error) => Err(format!("session birth metadata is unreadable: {error}")),
        }
    }

    fn save_tmux_meta(&self, meta: &TmuxMeta) -> Result<(), String> {
        write_json_atomic(
            &self.config().state_dir().join("tmux-sessions.json"),
            meta,
        ).map_err(|error| format!("persist session birth metadata: {error}; task delivery blocked"))
    }

    fn session_target(&self, name: &str) -> Result<SessionTarget, String> {
        let meta = self.checked_tmux_meta()?;
        if let Some(entry) = meta.get(name) {
            if entry.closed == Some(true) { return Err(format!("registered session is closed: {name}")); }
            if let Some(binding) = &entry.gate {
                if binding.request.session != name { return Err("birth metadata/session mismatch".into()); }
                self.gate.confirm_binding(binding)?;
                return Ok(SessionTarget {
                    tmux: self.tmux.on_socket(binding.release["identity"]["socket_path"].as_str().ok_or("missing registered socket")?),
                    pane: binding.release["target"]["pane_id"].as_str().ok_or("missing registered pane")?.into(),
                    session: binding.release["identity"]["session_id"].as_str().ok_or("missing registered session id")?.into(),
                    cwd: std::path::PathBuf::from(&binding.request.cwd),
                    gated: true,
                });
            }
        }
        if self.gated_session_names()?.contains(name) {
            return Err("gated session birth metadata is unavailable; no legacy fallback".into());
        }
        if !self.tmux.exists(name) { return Err(format!("no such session: {name}")); }
        Ok(SessionTarget { tmux: self.tmux.clone(), pane: name.into(), session: name.into(),
            cwd: self.config().sessions_dir().join(name), gated: false })
    }

    /// Persisted requests retain launcher provenance even when birth metadata is lost.
    /// An unreadable inventory is unknown, never evidence for legacy fallback or exit.
    fn gated_session_names(&self) -> Result<BTreeSet<String>, String> {
        let requests = self.config().state_dir().join("launch-requests");
        let entries = match std::fs::read_dir(requests) {
            Ok(entries) => entries,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(BTreeSet::new()),
            Err(error) => return Err(format!("launch request provenance is unreadable: {error}")),
        };
        let mut names = BTreeSet::new();
        for entry in entries {
            let path = entry.map_err(|e| e.to_string())?.path();
            let text = std::fs::read_to_string(path).map_err(|e| format!("launch request provenance is unreadable: {e}"))?;
            let request: Value = serde_json::from_str(&text)
                .map_err(|_| "launch request provenance is invalid; no legacy fallback")?;
            let name = request["session"].as_str().filter(|name| !name.is_empty())
                .ok_or("launch request provenance lacks session; no legacy fallback")?;
            names.insert(name.to_string());
        }
        Ok(names)
    }

    /// Use the detection override when set, otherwise a 60s host cache.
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

    /// Keep gated work visible when observation is unknown; never treat an
    /// unverified/reused name as successful termination or drive its replacement.
    fn live_among(&self, names: &[String]) -> Vec<String> {
        let meta = match self.checked_tmux_meta() { Ok(meta) => meta, Err(_) => return names.to_vec() };
        let provenance = self.gated_session_names();
        names.iter().filter(|name| match meta.get(*name) {
            Some(entry) if entry.closed == Some(true) => false,
            Some(entry) if entry.gate.is_some() => entry.gate.as_ref().map(|binding| self.gate.session_present(binding).unwrap_or(true)).unwrap_or(true),
            _ => match &provenance {
                Ok(names) if !names.contains(*name) => self.tmux.exists(name),
                _ => true, // Missing binding or incomplete provenance: retain supervision.
            },
        }).cloned().collect()
    }

    /// Hash visible screens without their footers; use `None` when
    /// capture fails. [`pane_screen_hash`] defines the hash format.
    fn pane_hashes_for(&self, names: &[String]) -> BTreeMap<String, Option<String>> {
        names
            .iter()
            .map(|n| {
                let h = self.session_target(n)
                    .and_then(|target| target.tmux.capture_visible(&target.pane))
                    .ok()
                    .map(|pane| pane_screen_hash(&pane));
                (n.clone(), h)
            })
            .collect()
    }

    /// Log the served model and persist any returned conversation id.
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

    /// Use `runtime/threads/<key>`, replacing each non-`[a-zA-Z0-9_-]`
    /// run with `_`. Keep this directory stable: some engines resume
    /// sessions by working directory.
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

    /// Retry once, then rebuild a failed resumed conversation with persona
    /// and a recap. Failed turns do not append to conversation history.
    fn run_turn_with_fallback(
        &self,
        key: &str,
        prompt: &str,
        recap: &str,
        slot: TurnSlot,
    ) -> Result<Turn, String> {
        // Refresh even resumed turns and tool follow-ups: another worker may
        // have observed a new conversation since this model session started.
        let prompt = format!("{prompt}\n\n{}\n{}\n{}",
            self.conversation_directory().prompt_context(), self.people_context(),
            crate::rules::TIMER_RULES);
        let conv = self.conversations().get(key).cloned();
        self.engine.apply_config(&self.config());
        let workdir = self.thread_workdir(key);
        let attempt = |this: &Self, prompt: &str, cid: Option<&str>| -> Result<Turn, String> {
            let turn = this.engine.turn_in(prompt, cid, slot, &workdir)?;
            this.record_turn(key, &turn);
            Ok(turn)
        };
        match attempt(self, &prompt, conv.as_deref()) {
            Ok(t) => Ok(t),
            Err(e) => {
                eprintln!("engine turn failed, retrying once: {e}");
                std::thread::sleep(self.engine_retry_delay);
                match attempt(self, &prompt, conv.as_deref()) {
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

    /// Post intact markdown through [`plan_post`]. Failed markdown-block
    /// or file posts fall back to plain text chunks.
    pub fn post_reply(
        &self,
        channel: &str,
        thread_ts: Option<&str>,
        text: &str,
    ) -> Result<(), String> {
        // A local wake-up conversation can run without a Slack destination,
        // including subsequent supervision of the work it starts.
        if channel.is_empty() {
            return Ok(());
        }
        let chunks = match plan_post(text) {
            PostPlan::Empty => return Ok(()),
            PostPlan::MarkdownBlock { fallback, markdown } => {
                let msg = Outgoing::Message {
                    channel: channel.to_string(),
                    thread_ts: thread_ts.map(str::to_string),
                    text: fallback.clone(),
                    markdown: Some(markdown),
                };
                match self.transport.post(msg) {
                    Ok(()) => return Ok(()),
                    Err(e) => {
                        eprintln!("markdown block post failed, falling back to text: {e}");
                        chunk_text(&fallback)
                    }
                }
            }
            PostPlan::TextChunks(chunks) => chunks,
            PostPlan::FileAttach { full, lead, chunks } => {
                // Uploads require files:write; plain chunks carry the reply
                // if that scope is missing or the upload otherwise fails.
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
                    Ok(()) => return Ok(()),
                    Err(e) => {
                        eprintln!("file attach failed, falling back to chunks: {e}");
                        chunks
                    }
                }
            }
        };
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

    /// Merge supervision with existing sessions so a follow-up turn
    /// cannot strand running work. Returns the sessions still alive.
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
        // The turn already inspected these sessions; seed hashes so an
        // unchanged pane on the first heartbeat earns silence.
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

    /// Settle the thread status using the live-session count.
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

    /// Execute tool directives for user and heartbeat turns, tracking
    /// created sessions and correcting malformed or combined replies.
    /// Post eligible acknowledgments once. At the soft limit, wrap up
    /// turns with live sessions and hand their supervision to the heartbeat.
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
                    // Correct malformed directives in-band, with bounded
                    // retries; never post or execute them.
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
                    match self.post_reply(&ctx.channel, ctx.reply_thread_ts.as_deref(), &ctx.guard_outbound(&call.prose)) {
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
                // Separate combined prose from its tool call and correct
                // the agent in-band; never post the combined raw reply.
                user_prose.push(call.trailing_prose.clone());
                if !trailing_posted && post_prose {
                    trailing_posted = true;
                    match self.post_reply(
                        &ctx.channel,
                        ctx.reply_thread_ts.as_deref(),
                        &ctx.guard_outbound(&call.trailing_prose),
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
                if ctx.channel.is_empty() {
                    pending_note.push_str("\n[Note: your previous reply combined a tool call with prose. There is no Slack reply channel; the prose is retained locally. Never combine the two again.]");
                } else {
                    pending_note.push_str("\n[Note: your previous reply combined a tool call with a message to the user. That message has been posted. Do not repeat it, and never combine the two again.]");
                }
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
            // User turns also refresh status immediately after creation.
            if post_prose && call.tool == "tmux_create" {
                self.set_thread_status(
                    key,
                    &ctx.channel,
                    ctx.thread_root.as_deref(),
                    PHASE_WORKING,
                    None,
                );
            }
            let mut watched = created_sessions.clone();
            watched.extend(ctx.known_sessions.iter().cloned());
            if call.tool == "tmux_create" || call.tool == "tmux_kill" {
                let n = self.live_among(&watched).len();
                self.set_thread_status(
                    key,
                    &ctx.channel,
                    ctx.thread_root.as_deref(),
                    PHASE_WORKING,
                    Some(n),
                );
            }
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
                "\nIf another tool action is required, reply with exactly one AGENT_TOOL_CALL line and nothing else. Otherwise, reply with your final answer to the user."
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
        if call.tool == "timer_set" {
            return match self.tool_timer_set(key, &call.args) {
                Ok(value) => value,
                Err(error) => json!({ "error": error }),
            };
        }
        // Choice buttons need the conversation's routing context.
        if call.tool == "present_choices" {
            if ctx.channel.is_empty() {
                return json!({ "error": "present_choices requires a Slack reply channel" });
            }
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
        self.execute_tool_with_turn(
            call,
            ctx.user_id.as_deref(),
            Some(&ctx.channel),
            ctx.message_ts.as_deref(),
        )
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

    /// Post choice buttons and persist routing across restarts. End the
    /// agent's turn; a button click or typed answer becomes the next message.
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

    /// Replace choice buttons with the verdict and deliver the choice as
    /// a normal user message, including typing status. Returns `None` for
    /// payloads that are not actionable choices.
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
                "verbatim": true,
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
            message_ts: Some(act.message_ts.clone()),
            user: act.user_id.clone(),
            user_name: Some(name),
            text: act.option.clone(),
            is_mention,
            is_bridge,
            is_dm,
            is_addressed_to_other: false,
        };
        eprintln!("choice received key={key} choice={:?}", act.option);
        self.handle_inbound(&msg).map(Some)
    }

    /// Execute a tool for the model, returning failures as `{error: message}`
    /// and naming unknown tools. `present_choices` and `timer_set` require conversation
    /// context and are intercepted by the tool loop before reaching here.
    pub fn execute_tool(
        &self,
        call: &ToolCall,
        user_id: Option<&str>,
        channel: Option<&str>,
    ) -> Value {
        self.execute_tool_with_turn(call, user_id, channel, None)
    }

    fn execute_tool_with_turn(
        &self,
        call: &ToolCall,
        user_id: Option<&str>,
        channel: Option<&str>,
        message_ts: Option<&str>,
    ) -> Value {
        let result = match call.tool.as_str() {
            "tmux_create" => self.tool_tmux_create(&call.args, user_id, channel, message_ts),
            "tmux_send" => self.tool_tmux_send(&call.args),
            "tmux_read" => self.tool_tmux_read(&call.args),
            "tmux_list" => Ok(self.tool_tmux_list()),
            "tmux_kill" => self.tool_tmux_kill(&call.args),
            "config_get" => Ok(self.tool_config_get()),
            "config_set" => self.tool_config_set(&call.args),
            "conversation_read" => self.tool_conversation_read(&call.args),
            "conversation_post" => self.tool_conversation_post(&call.args),
            "present_choices" => {
                Err("present_choices is only available inside a conversation".to_string())
            }
            "timer_set" => Err("timer_set is only available inside a conversation".to_string()),
            other => return json!({ "error": format!("unknown tool: {other}") }),
        };
        let value = match result {
            Ok(v) => v,
            Err(e) => json!({ "error": e }),
        };
        if call.tool == "conversation_read" {
            cap_read_result(value)
        } else {
            value
        }
    }

    fn tool_timer_set(&self, key: &str, args: &Value) -> Result<Value, String> {
        let (delay_minutes, prompt) = crate::tools::validated_timer_args(args)?;
        // Round the wall clock up so second precision never shortens the
        // requested delay (in particular, the one-minute loop bound).
        let now = now_ms().div_ceil(1000);
        let timer = self.timers.lock().expect("timers lock poisoned")
            .set(delay_minutes, prompt, key, now)
            .map_err(|error| error.to_string())?;
        Ok(json!({ "timer": timer }))
    }

    /// Remove due wake-ups durably before the daemon queues their turns.
    ///
    /// # Errors
    /// Returns an error without firing timers if their file cannot be read or updated.
    pub fn take_due_timers(&self, now_unix_secs: u64) -> Result<Vec<Timer>, String> {
        self.timers.lock().expect("timers lock poisoned")
            .take_due(now_unix_secs).map_err(|error| error.to_string())
    }

    fn tool_conversation_read(&self, args: &Value) -> Result<Value, String> {
        let args = ReadArgs::parse(args)?;
        let target = self.conversation_directory().resolve(&args.conversation)?;
        let history = self.transport.conversation_history(
            &target.channel, target.thread_ts.as_deref(), args.limit, args.cursor.as_deref(),
        )?;
        Ok(json!({
            "conversation": target.identifier(),
            "order": if target.thread_ts.is_some() { "oldest_first" } else { "newest_first" },
            "history": history,
        }))
    }

    fn tool_conversation_post(&self, args: &Value) -> Result<Value, String> {
        let args = PostArgs::parse(args)?;
        let target = self.conversation_directory().resolve(&args.conversation)?;
        let ts = self.transport.post_returning_ts(Outgoing::Message {
            channel: target.channel.clone(),
            thread_ts: target.thread_ts.clone(),
            text: to_slack_mrkdwn(&args.text),
            markdown: None,
        })?;
        Ok(json!({ "ok": true, "conversation": target.identifier(), "ts": ts }))
    }

    fn tool_tmux_create(
        &self,
        args: &Value,
        user_id: Option<&str>,
        channel: Option<&str>,
        _message_ts: Option<&str>,
    ) -> Result<Value, String> {
        let cfg = self.config_snapshot();
        let (request, brief) = request_from_args(&cfg, args)?;
        let metadata_guard = self.tmux_meta_lock.lock().map_err(|_| "session metadata lock poisoned")?;
        let mut meta = self.checked_tmux_meta()?;
        if self.tmux.exists(&request.session) {
            return Err(format!("session already exists: {}", request.session));
        }
        let (brief_path, binding) = self.gate.launch(&cfg, &request, &brief)?;
        let release = &binding.release;
        // Persist birth metadata only after the gate confirms a matching,
        // incarnation-bound registration. Existing children are never rewritten.
        meta.insert(
            request.session.clone(),
            TmuxMetaEntry {
                created_by: user_id.map(str::to_string),
                channel: channel.map(str::to_string),
                created_at: iso_utc(now_ms()),
                task: brief.chars().take(400).collect(),
                engine: Some(cfg.sub_engine.clone()),
                model: Some(request.model.clone()),
                effort: Some(request.effort.clone()),
                gate: Some(binding.clone()),
                closed: None,
            },
        );
        self.save_tmux_meta(&meta)?;
        drop(metadata_guard);
        // The gate alone creates and registers the worker. This phase only
        // waits for its native TUI and sends the persisted brief when ready.
        let socket = release["identity"]["socket_path"].as_str().ok_or("gate identity lacks socket")?;
        let pane_id = release["target"]["pane_id"].as_str().ok_or("gate release lacks birth pane")?;
        let pinned_tmux = self.tmux.on_socket(socket);
        let up = match drive_registered_child(
            &pinned_tmux, pane_id, std::path::Path::new(&request.cwd),
            &cfg.sub_engine, &brief_path, &|| self.gate.confirm_binding(&binding),
        ) {
            Ok(up) => up,
            Err(error) => return Ok(json!({
                "session": request.session, "workdir": request.cwd,
                "engine": cfg.sub_engine, "model": request.model, "effort": request.effort,
                "registration": release["registration"],
                "task_sent": match error.delivery { crate::engine::DeliveryState::NotSent => Some(false),
                    crate::engine::DeliveryState::Submitted => Some(true), crate::engine::DeliveryState::Uncertain => None },
                "delivery": error.delivery,
                "tui_ready": Value::Null, "status": "registered; inspect delivery outcome before any retry", "error": error.message,
            })),
        };
        Ok(json!({
            "session": request.session,
            "workdir": up.workdir.to_string_lossy(),
            "engine": cfg.sub_engine,
            "model": request.model,
            "effort": request.effort,
            "registration": release["registration"],
            "identity": release["identity"],
            "trust_prompt_accepted": up.trust_prompt_accepted,
            "tui_ready": up.tui_ready,
            "enter_nudged": up.enter_nudged,
            "task_sent": true,
            "status": "task sent to the session",
            "pane_tail": up.pane_tail,
        }))
    }

    fn tool_tmux_send(&self, args: &Value) -> Result<Value, String> {
        let name = self.tmux.assert_own_session(&arg_string(args, "session").unwrap_or_default())?;
        self.session_target(&name)?;
        let mut sent = false;
        let mut submitted = false;
        let result = (|| -> Result<String, String> {
            if let Some(raw_text) = arg_string(args, "text") {
                if !raw_text.is_empty() {
                    let mut text = raw_text;
                    if text.chars().count() > 1800 {
                        use std::sync::atomic::{AtomicU64, Ordering};
                        static INPUT_SEQUENCE: AtomicU64 = AtomicU64::new(0);
                        let target = self.session_target(&name)?;
                        let dir = if target.gated { target.cwd.join(".agent-briefs") } else { target.cwd };
                        if target.gated && std::fs::symlink_metadata(&dir).is_ok_and(|m| m.file_type().is_symlink()) {
                            return Err("input directory must not be a symlink".into());
                        }
                        std::fs::create_dir_all(&dir).map_err(|e| e.to_string())?;
                        if target.gated {
                            use std::os::unix::fs::PermissionsExt;
                            std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o700)).map_err(|e| e.to_string())?;
                        }
                        let fname = format!("INPUT-{}-{}.md", to_base36(now_ms()), INPUT_SEQUENCE.fetch_add(1, Ordering::Relaxed));
                        let path = dir.join(&fname);
                        crate::state::write_private_atomic(&path, format!("{text}\n").as_bytes()).map_err(|e| e.to_string())?;
                        text = if target.gated { format!("Read the input file at {:?} and respond to its contents.", path) }
                            else { format!("Read {fname} in this directory and respond to its contents.") };
                    }
                    let target = self.session_target(&name)?;
                    target.tmux.send_literal(&target.pane, &text)?;
                    sent = true;
                    std::thread::sleep(Duration::from_millis(700));
                    if args.get("submit").and_then(Value::as_bool) != Some(false) {
                        let target = self.session_target(&name)?;
                        target.tmux.send_key(&target.pane, "Enter")?;
                        submitted = true;
                    }
                }
            }
            if let Some(keys) = args.get("keys").and_then(Value::as_array) {
                for key in keys {
                    let key = value_string(key);
                    if !valid_key_name(&key) { return Err(format!("invalid key name: {key}")); }
                    let target = self.session_target(&name)?;
                    target.tmux.send_key(&target.pane, &key)?;
                    sent = true;
                    if key == "Enter" { submitted = true; }
                    std::thread::sleep(Duration::from_millis(250));
                }
            }
            std::thread::sleep(Duration::from_millis(1200));
            let target = self.session_target(&name)?;
            target.tmux.capture(&target.pane, 80)
        })();
        match result {
            Ok(pane) => Ok(json!({"session":name,"sent":true,"submitted":submitted,
                "pane_tail":crate::tmux::pane_tail(&pane,40,3000)})),
            Err(error) if sent => Ok(json!({"session":name,"sent":true,"submitted":submitted,
                "error":error,"status":"input was delivered; later action/observation failed; do not retry automatically"})),
            Err(error) => Err(error),
        }
    }

    fn tool_tmux_read(&self, args: &Value) -> Result<Value, String> {
        let name = self.tmux.assert_own_session(&arg_string(args, "session").unwrap_or_default())?;
        let lines = arg_number(args, "lines").unwrap_or(120.0).clamp(10.0, 400.0) as usize;
        let wait = arg_number(args, "wait_seconds").unwrap_or(0.0).clamp(0.0, 120.0);
        let target = self.session_target(&name)?;
        let mut pane = target.tmux.capture(&target.pane, lines)?;
        if wait > 0.0 {
            let deadline = Instant::now() + Duration::from_secs_f64(wait);
            let mut prev = pane.clone();
            while Instant::now() < deadline {
                std::thread::sleep(Duration::from_millis(2500));
                let target = self.session_target(&name)?;
                let cur = target.tmux.capture(&target.pane, lines)?;
                pane = cur.clone();
                if cur == prev { break; }
                prev = cur;
            }
        }
        Ok(json!({ "session": name, "pane": last_chars(&pane, 12000) }))
    }

    fn tool_tmux_list(&self) -> Value {
        let meta = match self.checked_tmux_meta() {
            Ok(meta) => meta,
            Err(error) => return json!({"sessions":[],"complete":false,"error":error}),
        };
        let prefix = format!("{}-", self.config().session_prefix);
        let provenance = match self.gated_session_names() {
            Ok(names) => names,
            Err(error) => return json!({"sessions":[],"complete":false,"error":error}),
        };
        let listed = self.tmux.list_sessions();
        let mut complete = listed.is_ok();
        let mut rows = BTreeMap::new();
        for (name,created,windows) in listed.unwrap_or_default() {
            if name.starts_with(&prefix) && !provenance.contains(&name) && !meta.get(&name).is_some_and(|entry| entry.gate.is_some()) {
                let m=meta.get(&name);
                rows.insert(name.clone(),json!({"name":name,"created":created,"windows":windows,
                    "task":m.map(|m|m.task.clone()).filter(|t|!t.is_empty()),
                    "createdBy":m.and_then(|m|m.created_by.clone()),"engine":m.and_then(|m|m.engine.clone()),
                    "model":m.and_then(|m|m.model.clone()),"effort":m.and_then(|m|m.effort.clone())}));
            }
        }
        for (name,entry) in &meta {
            if entry.gate.is_none() { continue; }
            let verified = self.session_target(name);
            if entry.closed != Some(true) && verified.is_err() { complete = false; }
            rows.insert(name.clone(),json!({"name":name,"created":entry.created_at,"task":entry.task,
                "createdBy":entry.created_by,"engine":entry.engine,"model":entry.model,"effort":entry.effort,
                "closed":entry.closed==Some(true),"identity_verified":verified.is_ok(),"error":verified.err()}));
        }
        for name in provenance {
            if meta.get(&name).is_some_and(|entry| entry.gate.is_some()) { continue; }
            complete = false;
            rows.insert(name.clone(), json!({"name":name,"identity_verified":false,
                "status":"unknown","error":"gated session birth metadata is unavailable; no legacy fallback"}));
        }
        json!({"sessions":rows.into_values().collect::<Vec<_>>(),"complete":complete})
    }

    fn tool_tmux_kill(&self, args: &Value) -> Result<Value, String> {
        let name = self.tmux.assert_own_session(&arg_string(args, "session").unwrap_or_default())?;
        let _guard = self.tmux_meta_lock.lock().map_err(|_| "session metadata lock poisoned")?;
        let target = self.session_target(&name)?;
        target.tmux.kill(&target.session)?;
        let mut meta = self.checked_tmux_meta()?;
        if target.gated {
            if let Some(entry)=meta.get_mut(&name) { entry.closed=Some(true); }
        } else { meta.remove(&name); }
        self.save_tmux_meta(&meta)?;
        Ok(json!({"session":name,"killed":true}))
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
        // Validate a working copy; persist and replace live config only
        // after every requested change has passed validation.
        let mut updates: Vec<(String, Option<String>)> = Vec::new();
        let mut notes: Vec<Value> = Vec::new();
        let mut cfg = self.config_snapshot();
        let has_model = arg_string(args, "model").is_some_and(|m| !m.is_empty());
        let has_engine = arg_string(args, "engine").is_some_and(|e| !e.is_empty());
        let has_effort = args.get("effort").is_some();
        if has_engine {
            if slot == "heartbeat" {
                return Err("config_set: the heartbeat shares the front-end engine; change the front slot instead".to_string());
            }
            let e = arg_string(args, "engine").unwrap_or_default().to_lowercase();
            if !ENGINE_NAMES.contains(&e.as_str()) {
                return Err(format!(
                    "config_set: unknown engine {e} (supported: {})",
                    ENGINE_NAMES.join(", ")
                ));
            }
            if slot == "front" {
                cfg.front_engine = e.clone();
                updates.push(("AGENT_ENGINE".to_string(), Some(e)));
                notes.push(json!("existing conversations keep their history where the new engine can resume them; any that cannot resume restart fresh with a recap"));
            } else {
                cfg.sub_engine = e.clone();
                updates.push(("SUBAGENT_ENGINE".to_string(), Some(e)));
                notes.push(json!("applies to sessions created after this change; running sessions are untouched"));
            }
        }
        let (model, effort, prefix) = match slot.as_str() {
            "front" => (&mut cfg.front_model, &mut cfg.front_effort, "AGENT"),
            "subagents" => (&mut cfg.sub_model, &mut cfg.sub_effort, "SUBAGENT"),
            _ => (&mut cfg.heartbeat_model, &mut cfg.heartbeat_effort, "HEARTBEAT"),
        };
        if has_model {
            let m = arg_string(args, "model").unwrap_or_default();
            if !valid_model_id(&m) {
                return Err(format!("config_set: implausible model id: {}", m.chars().take(40).collect::<String>()));
            }
            *model = m.clone();
            updates.push((format!("{prefix}_MODEL"), Some(m)));
        }
        if has_effort {
            let e = arg_string(args, "effort").unwrap_or_default();
            if !valid_effort(&e) {
                return Err(format!(
                    "config_set: implausible effort: {}",
                    e.chars().take(40).collect::<String>()
                ));
            }
            *effort = e.clone();
            updates.push((format!("{prefix}_EFFORT"), if e.is_empty() { None } else { Some(e) }));
        }
        if !has_engine && !has_model && !has_effort {
            return Err("config_set: nothing to change".to_string());
        }
        if slot == "heartbeat" {
            notes.push(json!("the heartbeat now runs on its own model; to rejoin the front end, set the heartbeat model and effort back to the front-end values"));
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

    /// Evaluate setup once: resume a saved step, or start when identity
    /// is missing or the configured engine is uninstalled. Otherwise mark
    /// setup done. Non-catalog engines (`mock`, `command`) bypass setup.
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

    /// Advance setup through engine, models, and persona, posting through
    /// the normal rendering boundary.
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
        self.handle_turn(key, channel, thread_ts, thread_ts, None, text, None, None, false, false, TurnKind::User)?;
        Ok(())
    }

    /// Resume the conversation that set a one-shot wake-up, using its normal tools.
    /// The daemon queues this behind other turns for the same key. Slack keys
    /// recover their DM or thread destination; local conversations save locally.
    ///
    /// # Errors
    /// Returns errors from the engine, state persistence, or reply transport.
    pub fn handle_wake_up(
        &self,
        key: &str,
        prompt: &str,
    ) -> Result<HandleOutcome, String> {
        let target = crate::conversation::parse_target(key);
        let channel = target.as_ref().map_or("", |target| target.channel.as_str());
        let thread_ts = target.as_ref().and_then(|target| target.thread_ts.as_deref());
        let is_bridge = self.config().bridge_channel_id.as_deref() == Some(channel);
        self.handle_turn(
            key, channel, thread_ts, thread_ts, None, &format!("Wake-up: {prompt}"), None, None,
            is_bridge, false, TurnKind::WakeUp,
        )
    }

    /// Handle a routed message. Non-mention bridge messages carry
    /// [`BRIDGE_NOTE`]; a final SILENCE on any bridge turn skips posting
    /// and placeholders, but still persists conversation and supervision.
    /// Bot-authored messages reach here only as an explicit mention of
    /// this agent by a crew bot; the one-hop reply guard keeps such
    /// exchanges from chaining.
    pub fn handle_inbound(&self, msg: &InboundMessage) -> Result<HandleOutcome, String> {
        self.observe_conversation(
            &msg.channel,
            if msg.is_dm { msg.reply_thread_ts.as_deref() } else { Some(&msg.thread_root) },
            msg.is_dm.then_some(msg.user_name.as_deref().unwrap_or(&msg.user)),
        );
        if msg.is_bridge && msg.is_addressed_to_other {
            eprintln!("bridge skip addressed to another agent key={}", msg.key);
            return Ok(HandleOutcome::Skipped);
        }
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
            msg.message_ts.as_deref(),
            &msg.text,
            Some(speaker),
            Some(msg.user.as_str()),
            msg.is_bridge,
            msg.is_bridge && !msg.is_mention,
            TurnKind::User,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn handle_turn(
        &self,
        key: &str,
        channel: &str,
        thread_ts: Option<&str>,
        thread_root: Option<&str>,
        message_ts: Option<&str>,
        text: &str,
        speaker: Option<&str>,
        user_id: Option<&str>,
        is_bridge: bool,
        bridge_non_mention: bool,
        kind: TurnKind,
    ) -> Result<HandleOutcome, String> {
        if kind == TurnKind::User {
            let observed_thread = if channel.starts_with('D') { thread_ts } else { thread_root.or(thread_ts) };
            self.observe_conversation(channel, observed_thread, speaker);
        }
        // Top-level bridge replies post to the channel, but status belongs
        // to the incoming message's thread root.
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
        // New threads get identity and rules before the user's text;
        // existing threads continue their history.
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
            message_ts: message_ts.map(str::to_string),
            known_sessions: Vec::new(),
            prose_mode: if kind == TurnKind::WakeUp && channel.is_empty() {
                ProseMode::CollectOnly
            } else {
                ProseMode::PostImmediately
            },
            bot_mention_turn: user_id.is_some_and(crate::transport::is_crew_bot),
            slot: TurnSlot::Conversation,
        };
        let run = (|this: &Self| -> Result<ToolLoopOutcome, String> {
            let initial = this.run_turn_with_fallback(key, &prompt, body, TurnSlot::Conversation)?;
            let mut out = this.run_tool_loop(key, initial.response, &ctx, body)?;
            if out.response.trim().is_empty()
                || (kind == TurnKind::WakeUp && strip_tool_markup(out.response.trim()).trim().is_empty())
            {
                // Retry an empty reply once. Scheduled turns must retain any
                // sessions started before the empty answer for supervision.
                if kind == TurnKind::WakeUp && !out.created_sessions.is_empty() {
                    this.register_supervision(
                        key, channel, thread_ts.map(str::to_string),
                        status_thread.map(str::to_string), out.created_sessions.clone(), body,
                    );
                }
                eprintln!("empty final reply; retrying with a nudge key={key}");
                let seed = this.run_turn_with_fallback(
                    key,
                    if kind == TurnKind::WakeUp {
                        "[System note: your previous reply was empty. Complete the scheduled instruction now and give a non-empty final reply.]"
                    } else {
                        "[System note: your previous reply was empty. Answer the user now, in plain text, with what they asked for.]"
                    },
                    body,
                    TurnSlot::Conversation,
                )?;
                let mut retried = this.run_tool_loop(key, seed.response, &ctx, body)?;
                if kind == TurnKind::WakeUp {
                    for session in out.created_sessions {
                        if !retried.created_sessions.contains(&session) {
                            retried.created_sessions.push(session);
                        }
                    }
                    retried.user_prose.splice(0..0, out.user_prose);
                }
                out = retried;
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
        // Engines that omit conversation ids still need a stable local id
        // so the next turn continues this thread.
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
        // Bridge silence skips posting, but created sessions stay supervised.
        if is_bridge && raw_reply.eq_ignore_ascii_case("SILENCE") {
            eprintln!("bridge silence key={key}");
            self.settle_thread_status_with_count(
                key,
                channel,
                status_thread,
                live_supervised.len(),
            );
            return Ok(HandleOutcome::Silence);
        }
        // Strip only tool markup; post_reply needs intact markdown.
        let mut reply = strip_tool_markup(&raw_reply);
        // One-hop loop guard: a turn a crew bot opened by mentioning
        // this agent replies without crew-bot mentions, so the reply
        // cannot itself start a further bot-mention turn.
        let guarded = ctx.guard_outbound(&reply);
        if guarded != reply {
            eprintln!("crew mentions stripped from bot-mention reply key={key}");
            reply = guarded;
        }
        if kind == TurnKind::WakeUp && reply.trim().is_empty() {
            self.settle_thread_status_with_count(
                key, channel, status_thread, live_supervised.len(),
            );
            return Err("wake-up returned an empty reply after one retry".to_string());
        }
        if kind == TurnKind::WakeUp && channel.is_empty() {
            let conversation_id = self.conversations().get(key).cloned();
            write_json_atomic(
                &self.thread_workdir(key).join("wake-up.json"),
                &json!({
                    "key": key,
                    "conversationId": conversation_id,
                    "completedAt": now_ms(),
                    "reply": reply,
                    "prose": out.user_prose,
                }),
            ).map_err(|e| format!("failed to save wake-up reply: {e}"))?;
            return Ok(HandleOutcome::Saved);
        }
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

    /// Persist supervision against a reply thread, seeding pane hashes so
    /// an unchanged first cycle earns silence. `last_check` stays 0 for
    /// synthetic test clocks; turn-driven [`App::register_supervision`]
    /// uses wall-clock time instead.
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

    /// Evaluate every heartbeat entry and update idle state, returning
    /// (key, decision) pairs. Ended sessions earn a turn before removal.
    /// Unlike [`App::heartbeat_cycle`], this neither checks due times nor
    /// runs turns.
    pub fn heartbeat_tick(&self, now_ms: u64) -> Vec<(String, Decision)> {
        self.heartbeat_tick_inner(now_ms, false)
    }

    fn heartbeat_tick_inner(&self, now_ms: u64, only_due: bool) -> Vec<(String, Decision)> {
        // Refresh count-bearing statuses on every tick, due or not,
        // so waiting threads retain their indicators between turns.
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
            let live = self.live_among(&entry.sessions);
            if live.is_empty() {
                dead.push(key.clone());
                out.push((key.clone(), Decision::Turn));
                continue;
            }
            let same_set = live.len() == entry.sessions.len()
                && live.iter().all(|s| entry.sessions.contains(s));
            let hashes = self.pane_hashes_for(&live);
            // Every live session needs a non-null matching stored hash.
            let hashes_match = !entry.pane_hashes.is_empty()
                && live.iter().all(|s| {
                    matches!(
                        (hashes.get(s), entry.pane_hashes.get(s)),
                        (Some(Some(a)), Some(Some(b))) if a == b
                    )
                });
            let decision = heartbeat_decision(
                true,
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

    /// Re-apply statuses and return due keys for per-conversation queues.
    /// Stamp `last_check` before the queued [`App::heartbeat_for_key`] runs.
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

    /// Evaluate a key from [`App::heartbeat_tick_jobs`], running a turn on
    /// pane changes, session endings/set changes, missing legacy hashes,
    /// or idle escalation (2h, 4h, 8h, then silence). See [`heartbeat_decision`].
    /// Returns the decision, or `None` when supervision has ended.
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
                    // Seed hashes despite exhausted quota, allowing later
                    // cycles to skip instead of retrying every five minutes.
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

    /// Run due keys from [`App::heartbeat_tick_jobs`] serially through
    /// [`App::heartbeat_for_key`]. The daemon queues them per conversation.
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
        // Use one current-engine snapshot for both comparison and reporting.
        let sub_engine = self.config().sub_engine.clone();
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
                    .is_some_and(|e| !e.is_empty() && e != sub_engine)
            })
            .collect();
        let foreign_note = if foreign.is_empty() {
            String::new()
        } else {
            format!(
                "\nNote: {} — sessions keep the engine they were created with; your current sub-agent engine is {}. If one of those sessions is stuck on a usage limit, that is its own engine's limit, not yours: do not keep re-trying it. Either leave it parked until its limit resets, or preserve what it has gathered and move its work to a fresh session on your current engine.",
                foreign.iter().map(|s| describe(s)).collect::<Vec<_>>().join(", "),
                sub_engine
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
            message_ts: None,
            known_sessions: entry.sessions.clone(),
            prose_mode: ProseMode::CollectOnly,
            bot_mention_turn: false,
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

/// The setup conversation's models step text.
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

/// Identify usage-limit failures for heartbeat quota handling.
fn is_quota_error_text(text: &str) -> bool {
    let lower = text.to_lowercase();
    lower.contains("usage limit")
        || lower.contains("quota exceeded")
        || lower.split(|c: char| !c.is_ascii_digit()).any(|w| w == "429")
}

/// Coerce scalar tool arguments as JS strings; missing/null are absent.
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
