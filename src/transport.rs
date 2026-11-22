//! Slack transport: outbound posting plus the Socket Mode inbound client.
//!
//! Tokens are read from the environment at runtime (`SLACK_BOT_TOKEN`,
//! `SLACK_APP_TOKEN`) by the `from_env` constructors, are never logged
//! (the `Debug` impls redact them), and are never stored in the repo.
//! The API base URL defaults to `https://slack.com/api/` and can be
//! overridden with `SLACK_API_BASE` so tests can point at a local fake
//! server; no test contacts the real Slack API.
//!
//! Rendering stays upstream: the caller hands `Transport::post` an
//! `Outgoing` already planned by `render::plan_post` (markdown-block
//! escalation and chunking happen there), and this module only turns it
//! into a `chat.postMessage` call.

use crate::people::Person;
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

pub const DEFAULT_API_BASE: &str = "https://slack.com/api";

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Outgoing {
    /// `markdown` is Some only for the markdown-block escalation; `text`
    /// is always the converted fallback every client shows.
    Message {
        channel: String,
        thread_ts: Option<String>,
        text: String,
        markdown: Option<String>,
    },
    /// A `chat.postMessage` carrying caller-built blocks (the
    /// `present_choices` question: section + button actions).
    Blocks {
        channel: String,
        thread_ts: Option<String>,
        text: String,
        blocks: Value,
    },
    /// A `files.uploadV2` text-file attach (replies of 3+ chunks):
    /// `content` is the full reply, `initial_comment` the opening
    /// chunk that shows as the message.
    FileUpload {
        channel: String,
        thread_ts: Option<String>,
        filename: String,
        content: String,
        initial_comment: String,
    },
}

/// The attached file's name for a 3+-chunk reply, matching the JS
/// `reply-<ISO timestamp with : and T as ->`md form.
pub fn upload_filename(now: u64) -> String {
    let (y, mo, d, h, mi, s, _) = crate::state::utc_civil(now);
    format!("reply-{y:04}-{mo:02}-{d:02}-{h:02}-{mi:02}-{s:02}.md")
}

/// One recorded `chat.update` call (mock transports).
#[derive(Debug, Clone, PartialEq)]
pub struct MessageUpdate {
    pub channel: String,
    pub ts: String,
    pub text: String,
    pub blocks: Value,
}

pub trait Transport {
    fn post(&self, msg: Outgoing) -> Result<(), String>;

    /// Read active workspace people with the same client used for conversations.
    /// Directory caching and prompt presentation belong to the turn context.
    fn workspace_people(&self) -> Result<Vec<Person>, String> {
        Ok(Vec::new())
    }

    /// Read a bounded history page for an already-authorized conversation.
    /// Channel/DM history is newest first; a thread page is oldest first.
    /// Pagination fields are preserved; `cursor` requests a subsequent page.
    /// The caller must enforce membership and a limit between 1 and 100.
    fn conversation_history(
        &self,
        _channel: &str,
        _thread_ts: Option<&str>,
        _limit: usize,
        _cursor: Option<&str>,
    ) -> Result<Value, String> {
        Err("conversation history unsupported by this transport".to_string())
    }

    /// Post and return the posted message's Slack `ts` when the
    /// transport knows it (`present_choices` keys its pending
    /// record by that ts). Default: post, ts unknown.
    fn post_returning_ts(&self, msg: Outgoing) -> Result<Option<String>, String> {
        self.post(msg)?;
        Ok(None)
    }

    /// `chat.update` (replacing a choices question's buttons with
    /// the verdict). Default: unsupported — callers log and move on,
    /// exactly as the JS catches the failure.
    fn update_message(
        &self,
        _channel: &str,
        _ts: &str,
        _text: &str,
        _blocks: &Value,
    ) -> Result<(), String> {
        Err("chat.update unsupported by this transport".to_string())
    }

    /// `assistant.threads.setStatus`, best effort: pure presentation,
    /// fire-and-forget. The default ignores it (test doubles that do
    /// not care about the indicator need not record it); an empty
    /// `loading_messages` is the clear form (no loading messages).
    fn set_status(
        &self,
        _channel: &str,
        _thread_ts: &str,
        _status: &str,
        _loading_messages: &[String],
    ) -> Result<(), String> {
        Ok(())
    }
}

/// One recorded `assistant.threads.setStatus` call (mock transports).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StatusCall {
    pub channel: String,
    pub thread_ts: String,
    pub status: String,
    pub loading_messages: Vec<String>,
}

/// One recorded history read, including an optional thread destination.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HistoryCall {
    pub channel: String,
    pub thread_ts: Option<String>,
    pub limit: usize,
    pub cursor: Option<String>,
}

type MockResponse<T> = Arc<Mutex<Option<Result<T, String>>>>;

#[derive(Debug, Clone, Default)]
pub struct MockTransport {
    posted: Arc<Mutex<Vec<Outgoing>>>,
    status_calls: Arc<Mutex<Vec<StatusCall>>>,
    updates: Arc<Mutex<Vec<MessageUpdate>>>,
    history_calls: Arc<Mutex<Vec<HistoryCall>>>,
    history_response: MockResponse<Value>,
    people_response: MockResponse<Vec<Person>>,
}

impl MockTransport {
    pub fn posted(&self) -> Vec<Outgoing> {
        self.posted.lock().expect("mock transport lock poisoned").clone()
    }

    /// Thread-status calls, kept apart from `posted()` so message
    /// counts mean messages, exactly as on the wire.
    pub fn status_calls(&self) -> Vec<StatusCall> {
        self.status_calls.lock().expect("mock transport lock poisoned").clone()
    }

    pub fn updates(&self) -> Vec<MessageUpdate> {
        self.updates.lock().expect("mock transport lock poisoned").clone()
    }

    /// Configure history data or a transport error without contacting Slack.
    pub fn set_history_response(&self, response: Result<Value, String>) {
        *self.history_response.lock().expect("mock transport lock poisoned") = Some(response);
    }

    /// Configure the workspace roster without contacting Slack.
    pub fn set_people_response(&self, response: Result<Vec<Person>, String>) {
        *self.people_response.lock().expect("mock transport lock poisoned") = Some(response);
    }

    pub fn history_calls(&self) -> Vec<HistoryCall> {
        self.history_calls.lock().expect("mock transport lock poisoned").clone()
    }
}

impl Transport for MockTransport {
    fn workspace_people(&self) -> Result<Vec<Person>, String> {
        self.people_response.lock().expect("mock transport lock poisoned")
            .clone().unwrap_or_else(|| Ok(Vec::new()))
    }

    fn post(&self, msg: Outgoing) -> Result<(), String> {
        self.posted.lock().expect("mock transport lock poisoned").push(msg);
        Ok(())
    }

    fn conversation_history(
        &self,
        channel: &str,
        thread_ts: Option<&str>,
        limit: usize,
        cursor: Option<&str>,
    ) -> Result<Value, String> {
        self.history_calls.lock().expect("mock transport lock poisoned").push(HistoryCall {
            channel: channel.to_string(),
            thread_ts: thread_ts.map(str::to_string),
            limit,
            cursor: cursor.map(str::to_string),
        });
        self.history_response
            .lock()
            .expect("mock transport lock poisoned")
            .clone()
            .unwrap_or_else(|| Ok(json!({"ok": true, "messages": [], "has_more": false})))
    }

    fn post_returning_ts(&self, msg: Outgoing) -> Result<Option<String>, String> {
        let mut posted = self.posted.lock().expect("mock transport lock poisoned");
        posted.push(msg);
        Ok(Some(format!("1700000000.{:06}", posted.len())))
    }

    fn update_message(
        &self,
        channel: &str,
        ts: &str,
        text: &str,
        blocks: &Value,
    ) -> Result<(), String> {
        self.updates.lock().expect("mock transport lock poisoned").push(MessageUpdate {
            channel: channel.to_string(),
            ts: ts.to_string(),
            text: text.to_string(),
            blocks: blocks.clone(),
        });
        Ok(())
    }

    fn set_status(
        &self,
        channel: &str,
        thread_ts: &str,
        status: &str,
        loading_messages: &[String],
    ) -> Result<(), String> {
        self.status_calls.lock().expect("mock transport lock poisoned").push(StatusCall {
            channel: channel.to_string(),
            thread_ts: thread_ts.to_string(),
            status: status.to_string(),
            loading_messages: loading_messages.to_vec(),
        });
        Ok(())
    }
}

/// One inbound user message after Socket Mode routing (see
/// [`route_event`]). `text` has the bot mention stripped.
/// `user_name` is filled in by the daemon via `users.info` when it can;
/// routing itself never calls the API.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InboundMessage {
    pub key: String,
    pub channel: String,
    pub reply_thread_ts: Option<String>,
    pub thread_root: String,
    /// The spawning event's own Slack message timestamp, when one exists.
    pub message_ts: Option<String>,
    pub user: String,
    pub user_name: Option<String>,
    pub text: String,
    pub is_mention: bool,
    pub is_bridge: bool,
    pub is_dm: bool,
    /// The raw bridge text mentions another Slack ID and not this agent.
    pub is_addressed_to_other: bool,
}

fn str_field<'a>(v: &'a Value, key: &str) -> Option<&'a str> {
    v.get(key).and_then(Value::as_str)
}

/// All `<@USERID>` / `<@USERID|name>` Slack user mentions in `text`.
fn mention_ids(text: &str) -> regex::CaptureMatches<'static, '_> {
    static MENTION_ID: std::sync::OnceLock<regex::Regex> = std::sync::OnceLock::new();
    let mention_id = MENTION_ID.get_or_init(|| {
        regex::Regex::new(r"<@(U[A-Z0-9]+)(?:\|[^>]*)?>").expect("valid Slack mention regex")
    });
    mention_id.captures_iter(text)
}

/// Whether `text` carries a Slack mention of `user_id`, in either the
/// plain `<@ID>` form or the rendered `<@ID|name>` form.
fn mentions_user(text: &str, user_id: &str) -> bool {
    mention_ids(text).any(|c| c.get(1).is_some_and(|m| m.as_str() == user_id))
}

fn addressed_to_another_bot(text: &str, bot_user_id: &str, is_mention: bool) -> bool {
    let mut addresses_self = is_mention;
    let mut addresses_other = false;
    for captures in mention_ids(text) {
        let Some(id) = captures.get(1).map(|m| m.as_str()) else { continue };
        if id == bot_user_id {
            addresses_self = true;
        } else {
            addresses_other = true;
        }
    }
    addresses_other && !addresses_self
}

/// The 11 fleet agent bot user IDs — the crew. A bot-authored message
/// opens a turn only when its `user` is one of these and the message
/// explicitly mentions this agent; every other bot message stays
/// dropped, so bots cannot chain turns off ordinary bridge chatter.
/// Routing never calls the Slack API, so this is a static allowlist
/// rather than a users.list lookup; the runtime roster stays what
/// prompts see.
pub const CREW_BOT_USER_IDS: [&str; 11] = [
    "U0CDURCK7A8", // Data
    "U0CDAAANRFH", // Riker
    "U0CDKJRRM51", // Worf
    "U0CBR0D5CJE", // Seven
    "U0CBBRZC2CF", // Kimi
    "U0CDD7FRP7Z", // Geordi
    "U0CDR6D0VL2", // Engineer
    "U0CD9PCJ39V", // Picard
    "U0CGN6PELN4", // Q
    "U0CFRUFCJ30", // Troi
    "U0CFQ7HBZFX", // Hemingway
];

/// Whether a Slack user id belongs to one of the crew bots.
pub fn is_crew_bot(user_id: &str) -> bool {
    CREW_BOT_USER_IDS.contains(&user_id)
}

/// Remove crew-bot mentions (`<@ID>` and `<@ID|name>` forms) from
/// outbound text: the one-hop loop guard for the reply of a turn that
/// a crew bot opened by mentioning this agent. Mentions of humans and
/// unknown bots survive — only crew tags can chain agent turns.
pub fn strip_crew_bot_mentions(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut last = 0;
    for captures in mention_ids(text) {
        let whole = captures.get(0).expect("whole mention match");
        let id = captures.get(1).expect("mention id group").as_str();
        if is_crew_bot(id) {
            out.push_str(&text[last..whole.start()]);
            last = whole.end();
        }
    }
    out.push_str(&text[last..]);
    out
}

/// Route one Slack event object, mirroring the JavaScript
/// `handleMessage` gates. Returns None for events the agent must
/// ignore: its own posts, bot messages that are not an explicit
/// mention of this agent from a known crew bot (see
/// [`CREW_BOT_USER_IDS`]), subtypes (edits, joins), the `app_mention`
/// duplicate of a DM message, and non-mention channel messages
/// outside the bridge channel.
///
/// Reply targeting mirrors the JS single rule: thread replies stay in
/// their thread; top-level bridge messages get a plain channel reply;
/// channel mentions get a threaded reply on the mentioning message;
/// top-level DMs get a plain reply. Conversation keys are `dm:<channel>`
/// for DMs and `<channel>:<thread_root>` elsewhere — the same keys the
/// JS supervisor uses in `conversations.json`.
pub fn route_event(event: &Value, bot_user_id: &str, bridge_channel_id: Option<&str>) -> Option<InboundMessage> {
    let user = str_field(event, "user")?;
    if user == bot_user_id {
        return None; // own posts never loop
    }
    if event.get("bot_id").is_some_and(|b| !b.is_null()) {
        // A bot-authored message opens a turn only as an explicit
        // mention of this agent from a known crew bot: an
        // `app_mention` event, or a text mention of this agent.
        // Everything else bot-authored — chatter, mentions of other
        // agents, unknown bots — stays dropped so bridge replies
        // cannot chain.
        let mentions_self = str_field(event, "type") == Some("app_mention")
            || mentions_user(str_field(event, "text").unwrap_or(""), bot_user_id);
        if !is_crew_bot(user) || !mentions_self {
            return None;
        }
    }
    if event.get("subtype").is_some_and(|s| !s.is_null()) {
        return None;
    }
    // Slack's event subscription names are message.im / message.channels;
    // the delivered event type is "message" with a channel_type. Accept
    // both spellings.
    let event_type = str_field(event, "type").unwrap_or("");
    let (is_mention, implied_channel_type) = match event_type {
        "app_mention" => (true, None),
        "message" => (false, None),
        "message.im" => (false, Some("im")),
        "message.channels" => (false, Some("channel")),
        _ => return None,
    };
    let channel = str_field(event, "channel")?;
    let channel_type = str_field(event, "channel_type").or(implied_channel_type).unwrap_or("");
    let is_dm = channel_type == "im" || channel.starts_with('D');
    if is_mention && is_dm {
        return None; // the message.im copy owns DMs
    }
    let is_bridge = bridge_channel_id.is_some_and(|id| !id.is_empty() && id == channel);
    if !is_dm && !is_mention && !is_bridge {
        return None; // channels: mentions only, except the bridge
    }
    let ts = str_field(event, "ts").unwrap_or("");
    let thread_ts = str_field(event, "thread_ts");
    let thread_root = thread_ts.unwrap_or(ts).to_string();
    let reply_thread_ts = if is_bridge && thread_ts.is_none() {
        None
    } else if !is_dm || thread_ts.is_some() || is_mention {
        Some(thread_root.clone())
    } else {
        None
    };
    let key = if is_dm {
        format!("dm:{channel}")
    } else {
        format!("{channel}:{thread_root}")
    };
    let raw_text = str_field(event, "text").unwrap_or("");
    let is_addressed_to_other = is_bridge && addressed_to_another_bot(raw_text, bot_user_id, is_mention);
    let text = raw_text.replace(&format!("<@{bot_user_id}>"), "").trim().to_string();
    Some(InboundMessage {
        key,
        channel: channel.to_string(),
        reply_thread_ts,
        thread_root,
        message_ts: (!ts.is_empty()).then(|| ts.to_string()),
        user: user.to_string(),
        user_name: None,
        text,
        is_mention,
        is_bridge,
        is_dm,
        is_addressed_to_other,
    })
}

/// A parsed Socket Mode websocket text frame.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Envelope {
    Hello,
    Disconnect,
    /// An `events_api` (or other id-bearing) envelope. `routed` is the
    /// message after [`route_event`], or None when routing drops it.
    /// The caller must ack `envelope_id` whether or not it routed.
    Event {
        envelope_id: Option<String>,
        routed: Option<InboundMessage>,
    },
    /// A `block_actions` envelope (a `present_choices` button
    /// click). The caller must ack `envelope_id` first, then route
    /// the raw payload to the block-action handler.
    BlockAction {
        envelope_id: Option<String>,
        payload: Value,
    },
}

/// A parsed, validated `present_choices` button click (the fields
/// the JS `handleBlockAction` reads from the payload).
#[derive(Debug, Clone, PartialEq)]
pub struct ParsedBlockAction {
    /// The chosen option text.
    pub option: String,
    /// The conversation key encoded in the button value, if any.
    pub encoded_key: Option<String>,
    pub user_id: String,
    pub channel: String,
    pub message_ts: String,
    /// The original message's text (empty when absent).
    pub message_text: String,
    /// The original message's blocks (`[]` when absent).
    pub message_blocks: Value,
}

/// Parse and validate a `block_actions` payload, applying every JS
/// guard: the first action must be `agent_choice` with a parseable
/// value carrying a non-empty option, from a real (non-bot) user,
/// with channel and message ts present.
pub fn parse_block_action(payload: &Value, bot_user_id: &str) -> Option<ParsedBlockAction> {
    let action = payload.get("actions")?.as_array()?.first()?;
    if str_field(action, "action_id") != Some("agent_choice") {
        return None;
    }
    let enc: Value = serde_json::from_str(str_field(action, "value")?).ok()?;
    let option = str_field(&enc, "o").filter(|o| !o.is_empty())?.to_string();
    let user_id = payload.get("user").and_then(|u| str_field(u, "id"))?;
    if user_id == bot_user_id {
        return None;
    }
    let channel = payload.get("channel").and_then(|c| str_field(c, "id"))?;
    let message = payload.get("message")?;
    let message_ts = str_field(message, "ts")?;
    Some(ParsedBlockAction {
        option,
        encoded_key: str_field(&enc, "k").map(str::to_string),
        user_id: user_id.to_string(),
        channel: channel.to_string(),
        message_ts: message_ts.to_string(),
        message_text: str_field(message, "text").unwrap_or_default().to_string(),
        message_blocks: message.get("blocks").cloned().unwrap_or_else(|| json!([])),
    })
}

/// Parse one Socket Mode frame. Returns None for unparseable JSON.
pub fn parse_envelope(text: &str, bot_user_id: &str, bridge_channel_id: Option<&str>) -> Option<Envelope> {
    let data: Value = serde_json::from_str(text).ok()?;
    match str_field(&data, "type") {
        Some("hello") => Some(Envelope::Hello),
        Some("disconnect") => Some(Envelope::Disconnect),
        Some("block_actions") => {
            let envelope_id = str_field(&data, "envelope_id").map(str::to_string);
            let payload = data.get("payload")?.clone();
            Some(Envelope::BlockAction { envelope_id, payload })
        }
        _ => {
            let envelope_id = str_field(&data, "envelope_id").map(str::to_string);
            let routed = data
                .get("payload")
                .and_then(|p| p.get("event"))
                .and_then(|evt| route_event(evt, bot_user_id, bridge_channel_id));
            Some(Envelope::Event { envelope_id, routed })
        }
    }
}

/// The `chat.postMessage` JSON body for an `Outgoing`.
pub fn post_message_body(msg: &Outgoing) -> Value {
    match msg {
        Outgoing::Message { channel, thread_ts, text, markdown } => {
            let mut body = json!({ "channel": channel, "text": text });
            if let Some(ts) = thread_ts {
                body["thread_ts"] = json!(ts);
            }
            if let Some(md) = markdown {
                body["blocks"] = json!([{ "type": "markdown", "text": md }]);
            }
            body
        }
        Outgoing::Blocks { channel, thread_ts, text, blocks } => {
            let mut body = json!({ "channel": channel, "text": text, "blocks": blocks });
            if let Some(ts) = thread_ts {
                body["thread_ts"] = json!(ts);
            }
            body
        }
        // File uploads are multipart, not a chat.postMessage body;
        // RealSlackTransport routes them to files.uploadV2 instead.
        Outgoing::FileUpload { .. } => json!({}),
    }
}

/// The `assistant.threads.setStatus` JSON body. `loading_messages`
/// is omitted when empty — the clear call in the JavaScript version
/// sends only `{channel_id, thread_ts, status: ""}`.
pub fn set_status_body(channel: &str, thread_ts: &str, status: &str, loading_messages: &[String]) -> Value {
    let mut body = json!({ "channel_id": channel, "thread_ts": thread_ts, "status": status });
    if !loading_messages.is_empty() {
        body["loading_messages"] = json!(loading_messages);
    }
    body
}

/// Minimal Slack Web API client (sync, rustls via ureq). The bot token
/// is used for every call except `apps.connections.open`, which takes
/// the app-level token explicitly.
#[derive(Clone)]
pub struct SlackApi {
    base_url: String,
    bot_token: String,
    agent: ureq::Agent,
}

impl fmt::Debug for SlackApi {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SlackApi")
            .field("base_url", &self.base_url)
            .field("bot_token", &"<redacted>")
            .finish_non_exhaustive()
    }
}

fn read_api_response(
    method: &str,
    response: Result<ureq::Response, ureq::Error>,
) -> Result<(Value, Option<String>), String> {
    let (response, status) = match response {
        Ok(response) => (response, String::new()),
        Err(ureq::Error::Status(status, response)) => (response, format!("HTTP {status}, ")),
        Err(ureq::Error::Transport(error)) => {
            return Err(format!("{method}: transport error: {error}"));
        }
    };
    let retry_after = response.header("retry-after").map(str::to_string);
    let data = response
        .into_json()
        .map_err(|error| format!("{method}: {status}unreadable response: {error}"))?;
    Ok((data, retry_after))
}

impl SlackApi {
    pub fn with_base_url(bot_token: String, base_url: String) -> Self {
        SlackApi {
            base_url: base_url.trim_end_matches('/').to_string(),
            bot_token,
            agent: ureq::AgentBuilder::new().timeout(Duration::from_secs(30)).build(),
        }
    }

    pub fn new(bot_token: String) -> Self {
        let base = std::env::var("SLACK_API_BASE").unwrap_or_else(|_| DEFAULT_API_BASE.to_string());
        Self::with_base_url(bot_token, base)
    }

    /// Read `SLACK_BOT_TOKEN` from the environment at runtime.
    pub fn from_env() -> Result<Self, String> {
        let token = std::env::var("SLACK_BOT_TOKEN")
            .map_err(|_| "missing SLACK_BOT_TOKEN in environment".to_string())?;
        if token.trim().is_empty() {
            return Err("SLACK_BOT_TOKEN is empty".to_string());
        }
        Ok(Self::new(token))
    }

    pub fn call(&self, method: &str, body: &Value) -> Result<Value, String> {
        self.call_with_token(method, body, &self.bot_token)
    }

    pub fn call_with_token(&self, method: &str, body: &Value, token: &str) -> Result<Value, String> {
        self.call_inner(method, body, token, false)
    }

    fn call_inner(&self, method: &str, body: &Value, token: &str, retried: bool) -> Result<Value, String> {
        let url = format!("{}/{method}", self.base_url);
        let resp = self
            .agent
            .post(&url)
            .set("Authorization", &format!("Bearer {token}"))
            .set("Content-Type", "application/json; charset=utf-8")
            .send_json(body.clone());
        let (data, retry_after) = read_api_response(method, resp)?;
        if data.get("ok").and_then(Value::as_bool) == Some(true) {
            return Ok(data);
        }
        let error = str_field(&data, "error").unwrap_or("unknown_error").to_string();
        if error == "ratelimited" && !retried {
            // One bounded retry, like the JS client (Retry-After capped at 10s).
            let wait_s: u64 = retry_after.as_deref().and_then(|v| v.parse().ok()).unwrap_or(1).min(10);
            std::thread::sleep(Duration::from_secs(wait_s));
            return self.call_inner(method, body, token, true);
        }
        Err(format!("{method} failed: {error}"))
    }

    pub fn auth_test(&self) -> Result<Value, String> {
        self.call("auth.test", &json!({}))
    }

    /// Read one history page using the existing bot token and HTTP client.
    /// Threads use `conversations.replies`, oldest first; channel/DM reads use
    /// `conversations.history`, newest first. An optional cursor advances either.
    /// This is a transport operation: callers must authorize the destination.
    pub fn conversation_history(
        &self,
        channel: &str,
        thread_ts: Option<&str>,
        limit: usize,
        cursor: Option<&str>,
    ) -> Result<Value, String> {
        let method = if thread_ts.is_some() { "conversations.replies" } else { "conversations.history" };
        let mut parameters = vec![("channel", channel.to_string()), ("limit", limit.to_string())];
        if let Some(ts) = thread_ts {
            parameters.push(("ts", ts.to_string()));
        }
        if let Some(cursor) = cursor {
            parameters.push(("cursor", cursor.to_string()));
        }
        let data = self.get(method, &parameters)?;
        if !data.get("messages").is_some_and(Value::is_array) {
            return Err(format!("{method}: missing messages array in response"));
        }
        Ok(data)
    }

    /// Read every users.list page; never publish a partial roster on failure.
    /// Includes active humans and bots so crew changes need no checked-in IDs.
    pub fn workspace_people(&self) -> Result<Vec<Person>, String> {
        let mut people = BTreeMap::new();
        let mut cursor = String::new();
        let mut seen_cursors = BTreeSet::new();
        // Bound malformed pagination even if every response invents a new cursor.
        for _ in 0..100 {
            let mut parameters = vec![("limit", "200".to_string())];
            if !cursor.is_empty() {
                parameters.push(("cursor", cursor));
            }
            let data = self.get("users.list", &parameters)?;
            let members = data["members"].as_array()
                .ok_or("users.list: missing members array in response")?;
            for member in members {
                if let Some(person) = Person::from_slack(member)? {
                    people.insert(person.id.clone(), person);
                }
            }
            cursor = match &data["response_metadata"]["next_cursor"] {
                Value::Null => String::new(),
                Value::String(cursor) => cursor.trim().to_string(),
                _ => return Err("users.list: invalid pagination cursor".into()),
            };
            if cursor.is_empty() {
                return Ok(people.into_values().collect());
            }
            if !seen_cursors.insert(cursor.clone()) {
                return Err("users.list: repeated pagination cursor".into());
            }
        }
        Err("users.list: pagination exceeded 100 pages".into())
    }

    /// GET with URL-encoded parameters and the same bounded retry as POST.
    fn get(&self, method: &str, parameters: &[(&str, String)]) -> Result<Value, String> {
        let url = format!("{}/{method}", self.base_url);
        for attempt in 0..2 {
            let mut request = self.agent.get(&url)
                .set("Authorization", &format!("Bearer {}", self.bot_token));
            for (name, value) in parameters {
                request = request.query(name, value);
            }
            let (data, retry_after) = read_api_response(method, request.call())?;
            if data.get("ok").and_then(Value::as_bool) == Some(true) {
                return Ok(data);
            }
            let error = str_field(&data, "error").unwrap_or("unknown_error");
            if error != "ratelimited" || attempt != 0 {
                return Err(format!("{method} failed: {error}"));
            }
            let wait_s = retry_after.as_deref().and_then(|v| v.parse::<u64>().ok()).unwrap_or(1).min(10);
            std::thread::sleep(Duration::from_secs(wait_s));
        }
        Err(format!("{method} failed: ratelimited"))
    }

    /// `assistant.threads.setStatus`: the typing-indicator analogue.
    /// Callers treat failures as decoration (log, never fail a turn).
    pub fn set_thread_status(
        &self,
        channel: &str,
        thread_ts: &str,
        status: &str,
        loading_messages: &[String],
    ) -> Result<Value, String> {
        self.call(
            "assistant.threads.setStatus",
            &set_status_body(channel, thread_ts, status, loading_messages),
        )
    }

    /// Schedule ordinary message text at a Unix timestamp, returning its deletion ID.
    pub fn schedule_message(
        &self,
        channel: &str,
        text: &str,
        post_at: u64,
    ) -> Result<String, String> {
        let data = self.call(
            "chat.scheduleMessage",
            &json!({ "channel": channel, "text": text, "post_at": post_at }),
        )?;
        str_field(&data, "scheduled_message_id")
            .filter(|id| !id.trim().is_empty())
            .map(str::to_string)
            .ok_or_else(|| "chat.scheduleMessage: missing scheduled_message_id in response".into())
    }

    /// Delete a pending message; Slack rejects messages due within 60 seconds.
    pub fn delete_scheduled_message(&self, channel: &str, id: &str) -> Result<(), String> {
        self.call(
            "chat.deleteScheduledMessage",
            &json!({ "channel": channel, "scheduled_message_id": id }),
        )?;
        Ok(())
    }

    /// List pending IDs in a channel, following every page before returning.
    /// Slack returns only API messages scheduled with the same token:
    /// <https://docs.slack.dev/reference/methods/chat.scheduledMessages.list/>.
    pub fn scheduled_message_ids(&self, channel: &str) -> Result<Vec<String>, String> {
        let mut ids = Vec::new();
        let mut cursor = String::new();
        let mut seen_cursors = BTreeSet::new();
        // Match the roster's bound so malformed pagination cannot run forever.
        for _ in 0..100 {
            let mut body = json!({ "channel": channel, "limit": 100 });
            if !cursor.is_empty() {
                body["cursor"] = json!(cursor);
            }
            let data = self.call("chat.scheduledMessages.list", &body)?;
            let messages = data["scheduled_messages"].as_array()
                .ok_or("chat.scheduledMessages.list: missing scheduled_messages array in response")?;
            for message in messages {
                // The method reference shows numeric IDs; the scheduling guide
                // shows strings. Preserve either spelling for the delete call.
                let id = match &message["id"] {
                    Value::String(id) if !id.trim().is_empty() => id.clone(),
                    Value::Number(id) if id.as_u64().is_some() => id.to_string(),
                    _ => return Err("chat.scheduledMessages.list: invalid scheduled message id".into()),
                };
                ids.push(id);
            }
            cursor = match &data["response_metadata"]["next_cursor"] {
                Value::Null => String::new(),
                Value::String(cursor) => cursor.trim().to_string(),
                _ => return Err("chat.scheduledMessages.list: invalid pagination cursor".into()),
            };
            if cursor.is_empty() {
                return Ok(ids);
            }
            if !seen_cursors.insert(cursor.clone()) {
                return Err("chat.scheduledMessages.list: repeated pagination cursor".into());
            }
        }
        Err("chat.scheduledMessages.list: pagination exceeded 100 pages".into())
    }

    /// `chat.postMessage`, returning the posted message's `ts`.
    pub fn post_message_ts(&self, body: &Value) -> Result<Option<String>, String> {
        let data = self.call("chat.postMessage", body)?;
        Ok(str_field(&data, "ts").map(str::to_string))
    }

    /// `chat.update` (the choices verdict replacing the buttons).
    pub fn update_message(
        &self,
        channel: &str,
        ts: &str,
        text: &str,
        blocks: &Value,
    ) -> Result<Value, String> {
        self.call(
            "chat.update",
            &json!({ "channel": channel, "ts": ts, "text": text, "blocks": blocks }),
        )
    }

    /// `files.uploadV2` with a hand-built multipart body (the JS
    /// `uploadTextFile`): file, filename, channels, thread_ts, and
    /// the initial comment, in that append order. No retry — the
    /// JS upload has none; the caller falls back to chunks.
    pub fn upload_text_file(
        &self,
        channel: &str,
        thread_ts: Option<&str>,
        filename: &str,
        content: &str,
        initial_comment: &str,
    ) -> Result<Value, String> {
        static SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let boundary = format!(
            "----rust-supervisor-{}-{}",
            crate::state::now_ms(),
            SEQ.fetch_add(1, Ordering::Relaxed)
        );
        let mut body: Vec<u8> = Vec::new();
        let mut field = |name: &str, value: &str, file: Option<&str>| {
            body.extend_from_slice(format!("--{boundary}\r\n").as_bytes());
            match file {
                Some(fname) => {
                    body.extend_from_slice(
                        format!("Content-Disposition: form-data; name=\"{name}\"; filename=\"{fname}\"\r\nContent-Type: text/markdown\r\n\r\n").as_bytes(),
                    );
                }
                None => {
                    body.extend_from_slice(
                        format!("Content-Disposition: form-data; name=\"{name}\"\r\n\r\n").as_bytes(),
                    );
                }
            }
            body.extend_from_slice(value.as_bytes());
            body.extend_from_slice(b"\r\n");
        };
        field("file", content, Some(filename));
        field("filename", filename, None);
        field("channels", channel, None);
        if let Some(ts) = thread_ts {
            field("thread_ts", ts, None);
        }
        field("initial_comment", initial_comment, None);
        body.extend_from_slice(format!("--{boundary}--\r\n").as_bytes());
        let url = format!("{}/files.uploadV2", self.base_url);
        let resp = self
            .agent
            .post(&url)
            .set("Authorization", &format!("Bearer {}", self.bot_token))
            .set("Content-Type", &format!("multipart/form-data; boundary={boundary}"))
            .send_bytes(&body);
        let (data, _) = read_api_response("files.uploadV2", resp)?;
        if data.get("ok").and_then(Value::as_bool) == Some(true) {
            Ok(data)
        } else {
            let error = str_field(&data, "error").unwrap_or("unknown_error");
            Err(format!("files.uploadV2 failed: {error}"))
        }
    }

    /// Resolve a user id to a display name via `users.info`.
    pub fn user_name(&self, user_id: &str) -> Result<String, String> {
        let info = self.call("users.info", &json!({ "user": user_id }))?;
        let user = info.get("user").cloned().unwrap_or(Value::Null);
        let profile = user.get("profile").cloned().unwrap_or(Value::Null);
        Ok(str_field(&profile, "display_name")
            .filter(|s| !s.is_empty())
            .or_else(|| str_field(&profile, "real_name"))
            .or_else(|| str_field(&user, "name"))
            .unwrap_or(user_id)
            .to_string())
    }

    /// `apps.connections.open` with the app-level token; returns the
    /// websocket URL. The URL carries a ticket — never log it.
    pub fn open_connection(&self, app_token: &str) -> Result<String, String> {
        let data = self.call_with_token("apps.connections.open", &json!({}), app_token)?;
        str_field(&data, "url")
            .map(str::to_string)
            .ok_or_else(|| "apps.connections.open: no url in response".to_string())
    }
}

/// Real outbound Slack transport over `chat.postMessage`.
#[derive(Debug)]
pub struct RealSlackTransport {
    api: SlackApi,
}

impl RealSlackTransport {
    pub fn new(api: SlackApi) -> Self {
        RealSlackTransport { api }
    }

    pub fn with_base_url(bot_token: String, base_url: String) -> Self {
        RealSlackTransport { api: SlackApi::with_base_url(bot_token, base_url) }
    }

    pub fn from_env() -> Result<Self, String> {
        Ok(RealSlackTransport { api: SlackApi::from_env()? })
    }

    pub fn api(&self) -> &SlackApi {
        &self.api
    }
}

impl Transport for RealSlackTransport {
    fn workspace_people(&self) -> Result<Vec<Person>, String> {
        self.api.workspace_people()
    }

    fn post(&self, msg: Outgoing) -> Result<(), String> {
        if let Outgoing::FileUpload { channel, thread_ts, filename, content, initial_comment } =
            &msg
        {
            self.api.upload_text_file(
                channel,
                thread_ts.as_deref(),
                filename,
                content,
                initial_comment,
            )?;
            return Ok(());
        }
        self.api.call("chat.postMessage", &post_message_body(&msg))?;
        Ok(())
    }

    fn conversation_history(
        &self,
        channel: &str,
        thread_ts: Option<&str>,
        limit: usize,
        cursor: Option<&str>,
    ) -> Result<Value, String> {
        self.api.conversation_history(channel, thread_ts, limit, cursor)
    }

    fn post_returning_ts(&self, msg: Outgoing) -> Result<Option<String>, String> {
        if matches!(msg, Outgoing::FileUpload { .. }) {
            self.post(msg)?;
            return Ok(None);
        }
        self.api.post_message_ts(&post_message_body(&msg))
    }

    fn update_message(
        &self,
        channel: &str,
        ts: &str,
        text: &str,
        blocks: &Value,
    ) -> Result<(), String> {
        self.api.update_message(channel, ts, text, blocks)?;
        Ok(())
    }

    fn set_status(
        &self,
        channel: &str,
        thread_ts: &str,
        status: &str,
        loading_messages: &[String],
    ) -> Result<(), String> {
        self.api.set_thread_status(channel, thread_ts, status, loading_messages)?;
        Ok(())
    }
}

const SOCKET_PING_INTERVAL: Duration = Duration::from_secs(30);
const SOCKET_READ_DEADLINE: Duration = Duration::from_secs(60);
const SOCKET_READ_POLL: Duration = Duration::from_secs(1);
const SOCKET_INITIAL_BACKOFF: Duration = Duration::from_secs(5);
const SOCKET_MAX_BACKOFF: Duration = Duration::from_secs(60);

#[derive(Clone, Copy)]
struct SocketPolicy {
    ping_interval: Duration,
    read_deadline: Duration,
    read_poll: Duration,
    initial_backoff: Duration,
}

impl Default for SocketPolicy {
    fn default() -> Self {
        Self {
            ping_interval: SOCKET_PING_INTERVAL,
            read_deadline: SOCKET_READ_DEADLINE,
            read_poll: SOCKET_READ_POLL,
            initial_backoff: SOCKET_INITIAL_BACKOFF,
        }
    }
}

/// Shared socket activity and reconnect state for the daemon watchdog.
#[derive(Debug)]
pub struct SocketLiveness {
    state: Mutex<SocketLivenessState>,
}

#[derive(Debug)]
struct SocketLivenessState {
    last_io: Instant,
    reconnect_requested: bool,
}

impl SocketLiveness {
    pub(crate) fn new() -> Self {
        Self {
            state: Mutex::new(SocketLivenessState {
                last_io: Instant::now(),
                reconnect_requested: false,
            }),
        }
    }

    fn reset(&self) {
        let mut state = self.state.lock().expect("socket liveness lock poisoned");
        state.last_io = Instant::now();
        state.reconnect_requested = false;
    }

    fn note_io(&self) {
        self.note_io_at(Instant::now());
    }

    pub(crate) fn note_io_at(&self, now: Instant) {
        self.state.lock().expect("socket liveness lock poisoned").last_io = now;
    }

    pub(crate) fn idle_at(&self, now: Instant) -> Duration {
        let state = self.state.lock().expect("socket liveness lock poisoned");
        now.saturating_duration_since(state.last_io)
    }

    pub(crate) fn request_reconnect(&self) -> bool {
        let mut state = self.state.lock().expect("socket liveness lock poisoned");
        if state.reconnect_requested {
            return false;
        }
        state.reconnect_requested = true;
        true
    }

    pub(crate) fn reconnect_requested(&self) -> bool {
        self.state.lock().expect("socket liveness lock poisoned").reconnect_requested
    }
}

/// Slack Socket Mode client: opens a connection with the app-level
/// token, acks every envelope, routes events to `InboundMessage`s, and
/// reconnects with capped exponential backoff (5s → 60s, like the JS
/// client). Runs on the caller's thread; set `stop` to shut it down.
pub struct SocketModeClient {
    api: SlackApi,
    app_token: String,
    bot_user_id: String,
    bridge_channel_id: Option<String>,
    liveness: Arc<SocketLiveness>,
}

impl fmt::Debug for SocketModeClient {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SocketModeClient")
            .field("bot_user_id", &self.bot_user_id)
            .field("app_token", &"<redacted>")
            .finish_non_exhaustive()
    }
}

impl SocketModeClient {
    pub fn new(api: SlackApi, app_token: String, bot_user_id: String, bridge_channel_id: Option<String>) -> Self {
        SocketModeClient {
            api,
            app_token,
            bot_user_id,
            bridge_channel_id,
            liveness: Arc::new(SocketLiveness::new()),
        }
    }

    /// Read both tokens from the environment at runtime and resolve the
    /// bot user id with `auth.test`.
    pub fn from_env() -> Result<Self, String> {
        let api = SlackApi::from_env()?;
        let app_token = std::env::var("SLACK_APP_TOKEN")
            .map_err(|_| "missing SLACK_APP_TOKEN in environment".to_string())?;
        if app_token.trim().is_empty() {
            return Err("SLACK_APP_TOKEN is empty".to_string());
        }
        let auth = api.auth_test()?;
        let bot_user_id = str_field(&auth, "user_id")
            .map(str::to_string)
            .ok_or_else(|| "auth.test: no user_id in response".to_string())?;
        let bridge = std::env::var("BRIDGE_CHANNEL_ID").ok().filter(|v| !v.trim().is_empty());
        Ok(SocketModeClient::new(api, app_token, bot_user_id, bridge))
    }

    pub fn bot_user_id(&self) -> &str {
        &self.bot_user_id
    }

    pub fn api(&self) -> &SlackApi {
        &self.api
    }

    /// Shared liveness state for the daemon's heartbeat watchdog.
    pub fn liveness(&self) -> Arc<SocketLiveness> {
        Arc::clone(&self.liveness)
    }

    /// Connect loop: serve one websocket, then reconnect after backoff
    /// until `stop` is set. Handler errors cannot bubble (it is a
    /// callback); the daemon's handler only enqueues.
    pub fn run(&self, stop: &AtomicBool, handler: &mut dyn FnMut(InboundMessage)) {
        self.run_with_actions(stop, handler, &mut |_| {});
    }

    /// Connect loop with a block-action handler for
    /// `present_choices` button clicks (raw payloads).
    pub fn run_with_actions(
        &self,
        stop: &AtomicBool,
        handler: &mut dyn FnMut(InboundMessage),
        action_handler: &mut dyn FnMut(Value),
    ) {
        self.run_with_policy(stop, handler, action_handler, SocketPolicy::default());
    }

    fn run_with_policy(
        &self,
        stop: &AtomicBool,
        handler: &mut dyn FnMut(InboundMessage),
        action_handler: &mut dyn FnMut(Value),
        policy: SocketPolicy,
    ) {
        let mut backoff = policy.initial_backoff;
        while !stop.load(Ordering::Relaxed) {
            match self.api.open_connection(&self.app_token) {
                Ok(url) => {
                    backoff = policy.initial_backoff;
                    if let Err(e) =
                        self.serve_ws_url_with_policy(&url, stop, handler, action_handler, policy)
                    {
                        eprintln!("socket: connection ended: {e}");
                    }
                }
                Err(e) => eprintln!("socket: connect failed: {e}"),
            }
            // Sleep in slices so shutdown is prompt.
            let mut waited = Duration::ZERO;
            while waited < backoff && !stop.load(Ordering::Relaxed) {
                let slice = Duration::from_millis(100).min(backoff - waited);
                std::thread::sleep(slice);
                waited += slice;
            }
            backoff = (backoff * 2).min(SOCKET_MAX_BACKOFF);
        }
    }

    /// Serve one websocket until it closes, misses the read deadline,
    /// Slack requests a disconnect, the watchdog forces a reconnect, or
    /// `stop` is set. Public so local fake-server tests can drive one
    /// round-trip without the reconnect loop.
    pub fn serve_ws_url(
        &self,
        url: &str,
        stop: &AtomicBool,
        handler: &mut dyn FnMut(InboundMessage),
    ) -> Result<(), String> {
        self.serve_ws_url_with_actions(url, stop, handler, &mut |_| {})
    }

    /// [`SocketModeClient::serve_ws_url`] with a block-action
    /// handler. Block-action envelopes are acked first, then the
    /// raw payload goes to `action_handler`.
    pub fn serve_ws_url_with_actions(
        &self,
        url: &str,
        stop: &AtomicBool,
        handler: &mut dyn FnMut(InboundMessage),
        action_handler: &mut dyn FnMut(Value),
    ) -> Result<(), String> {
        self.serve_ws_url_with_policy(url, stop, handler, action_handler, SocketPolicy::default())
    }

    fn serve_ws_url_with_policy(
        &self,
        url: &str,
        stop: &AtomicBool,
        handler: &mut dyn FnMut(InboundMessage),
        action_handler: &mut dyn FnMut(Value),
        policy: SocketPolicy,
    ) -> Result<(), String> {
        let mut ws = connect_ws(url)?;
        let result = (|| {
            let timeout_result = match ws.get_mut() {
                tungstenite::stream::MaybeTlsStream::Plain(stream) => {
                    stream.set_read_timeout(Some(policy.read_poll))
                }
                tungstenite::stream::MaybeTlsStream::Rustls(stream) => {
                    stream.sock.set_read_timeout(Some(policy.read_poll))
                }
                _ => Err(std::io::Error::new(
                    std::io::ErrorKind::Unsupported,
                    "unsupported websocket stream",
                )),
            };
            timeout_result.map_err(|e| format!("websocket read deadline setup failed: {e}"))?;
            self.liveness.reset();
            self.serve_connected_ws(&mut ws, stop, handler, action_handler, policy)
        })();
        let _ = ws.close(None);
        result
    }

    fn serve_connected_ws(
        &self,
        ws: &mut tungstenite::WebSocket<tungstenite::stream::MaybeTlsStream<std::net::TcpStream>>,
        stop: &AtomicBool,
        handler: &mut dyn FnMut(InboundMessage),
        action_handler: &mut dyn FnMut(Value),
        policy: SocketPolicy,
    ) -> Result<(), String> {
        let mut last_frame = Instant::now();
        let mut next_ping = last_frame + policy.ping_interval;
        while !stop.load(Ordering::Relaxed) {
            if self.liveness.reconnect_requested() {
                return Err("websocket liveness: reconnect requested by daemon watchdog".to_string());
            }
            let now = Instant::now();
            let idle = now.saturating_duration_since(last_frame);
            if idle >= policy.read_deadline {
                return Err(format!(
                    "websocket liveness: no frame received within {:?} read deadline",
                    policy.read_deadline
                ));
            }
            if now >= next_ping {
                ws.send(tungstenite::Message::Ping(Vec::new().into()))
                    .map_err(|e| format!("websocket ping failed: {e}"))?;
                next_ping = Instant::now() + policy.ping_interval;
            }
            let message = match ws.read() {
                Ok(message) => message,
                Err(tungstenite::Error::Io(e))
                    if e.kind() == std::io::ErrorKind::WouldBlock
                        || e.kind() == std::io::ErrorKind::TimedOut =>
                {
                    continue;
                }
                Err(tungstenite::Error::ConnectionClosed) => return Ok(()),
                Err(e) => return Err(format!("websocket read failed: {e}")),
            };
            last_frame = Instant::now();
            self.liveness.note_io();
            match message {
                tungstenite::Message::Text(text) => {
                    match parse_envelope(text.as_str(), &self.bot_user_id, self.bridge_channel_id.as_deref()) {
                        Some(Envelope::Hello) => eprintln!("socket: hello from Slack"),
                        Some(Envelope::Disconnect) => return Ok(()),
                        Some(Envelope::Event { envelope_id, routed }) => {
                            // Ack first, like the JS client: Slack redelivers
                            // un-acked envelopes, and handling may be slow.
                            if let Some(id) = &envelope_id {
                                let ack = json!({ "envelope_id": id }).to_string();
                                ws.send(tungstenite::Message::Text(ack.into()))
                                    .map_err(|e| format!("websocket ack failed: {e}"))?;
                            }
                            if let Some(msg) = routed {
                                handler(msg);
                            }
                        }
                        Some(Envelope::BlockAction { envelope_id, payload }) => {
                            if let Some(id) = &envelope_id {
                                let ack = json!({ "envelope_id": id }).to_string();
                                ws.send(tungstenite::Message::Text(ack.into()))
                                    .map_err(|e| format!("websocket ack failed: {e}"))?;
                            }
                            action_handler(payload);
                        }
                        None => eprintln!("socket: unparseable frame ignored"),
                    }
                }
                tungstenite::Message::Ping(data) => {
                    ws.send(tungstenite::Message::Pong(data))
                        .map_err(|e| format!("websocket pong failed: {e}"))?;
                }
                tungstenite::Message::Close(_) => return Ok(()),
                _ => {}
            }
        }
        Ok(())
    }
}

/// Connect a websocket with bounded TCP-connect (10s) and handshake
/// (10s read timeout) waits, unlike `tungstenite::connect` which can
/// block indefinitely on a peer that accepts TCP but never answers.
/// The caller re-sets the read timeout for steady-state reads.
fn connect_ws(
    url: &str,
) -> Result<tungstenite::WebSocket<tungstenite::stream::MaybeTlsStream<std::net::TcpStream>>, String> {
    use std::net::{TcpStream, ToSocketAddrs};
    use tungstenite::client::IntoClientRequest;
    let request = url
        .into_client_request()
        .map_err(|e| format!("websocket connect failed: {e}"))?;
    let uri = request.uri().clone();
    let host = uri.host().ok_or_else(|| "websocket url has no host".to_string())?;
    let default_port = if uri.scheme_str() == Some("wss") { 443 } else { 80 };
    let port = uri.port_u16().unwrap_or(default_port);
    let addrs = (host, port)
        .to_socket_addrs()
        .map_err(|e| format!("websocket dns failed: {e}"))?;
    let mut last_err: Option<std::io::Error> = None;
    let mut stream: Option<TcpStream> = None;
    for addr in addrs {
        match TcpStream::connect_timeout(&addr, Duration::from_secs(10)) {
            Ok(s) => {
                stream = Some(s);
                break;
            }
            Err(e) => last_err = Some(e),
        }
    }
    let stream = stream.ok_or_else(|| {
        format!(
            "websocket tcp connect failed: {}",
            last_err.map(|e| e.to_string()).unwrap_or_else(|| "no addresses".to_string())
        )
    })?;
    let _ = stream.set_read_timeout(Some(Duration::from_secs(10)));
    let _ = stream.set_write_timeout(Some(Duration::from_secs(10)));
    let (ws, _resp) =
        tungstenite::client_tls(request, stream).map_err(|e| format!("websocket handshake failed: {e}"))?;
    Ok(ws)
}

#[cfg(test)]
mod tests {
    use super::*;

    const BOT: &str = "UBOT";

    fn evt(v: Value) -> Value {
        v
    }

    #[test]
    fn channel_mention_routes_threaded_and_strips_mention() {
        let e = evt(json!({"type":"app_mention","user":"U1","channel":"C123","channel_type":"channel","text":"<@UBOT> hi there","ts":"10.1"}));
        let m = route_event(&e, BOT, None).expect("mention routes");
        assert_eq!(m.key, "C123:10.1");
        assert_eq!(m.reply_thread_ts.as_deref(), Some("10.1"));
        assert_eq!(m.text, "hi there");
        assert!(m.is_mention && !m.is_dm && !m.is_bridge);
    }

    #[test]
    fn dm_top_level_is_plain_and_dm_thread_stays() {
        let top = evt(json!({"type":"message","user":"U1","channel":"D123","channel_type":"im","text":"hello","ts":"11.1"}));
        let m = route_event(&top, BOT, None).expect("dm routes");
        assert_eq!(m.key, "dm:D123");
        assert_eq!(m.reply_thread_ts, None);
        let threaded = evt(json!({"type":"message","user":"U1","channel":"D123","channel_type":"im","text":"again","ts":"11.2","thread_ts":"11.1"}));
        let m = route_event(&threaded, BOT, None).expect("dm thread routes");
        assert_eq!(m.reply_thread_ts.as_deref(), Some("11.1"));
        assert_eq!(m.key, "dm:D123");
    }

    #[test]
    fn message_im_and_channels_spellings_route() {
        let im = evt(json!({"type":"message.im","user":"U1","channel":"D9","text":"yo","ts":"1.0"}));
        assert!(route_event(&im, BOT, None).is_some_and(|m| m.is_dm));
        let ch = evt(json!({"type":"message.channels","user":"U1","channel":"C9","text":"yo","ts":"1.0"}));
        assert!(route_event(&ch, BOT, None).is_none(), "non-mention channel message dropped");
        assert!(route_event(&ch, BOT, Some("C9")).is_some_and(|m| m.is_bridge));
    }

    #[test]
    fn ignored_upstream_bot_subtype_self_and_dm_mention_duplicate() {
        let bot = evt(json!({"type":"message","user":"U2","bot_id":"B1","channel":"C9","channel_type":"channel","text":"beep","ts":"1.0"}));
        assert!(route_event(&bot, BOT, Some("C9")).is_none(), "bot messages ignored upstream");
        let subtype = evt(json!({"type":"message","subtype":"message_changed","user":"U1","channel":"D1","channel_type":"im","text":"x","ts":"1.0"}));
        assert!(route_event(&subtype, BOT, None).is_none());
        let own = evt(json!({"type":"message","user":"UBOT","channel":"D1","channel_type":"im","text":"x","ts":"1.0"}));
        assert!(route_event(&own, BOT, None).is_none());
        let dm_mention = evt(json!({"type":"app_mention","user":"U1","channel":"D1","channel_type":"im","text":"<@UBOT> x","ts":"1.0"}));
        assert!(route_event(&dm_mention, BOT, None).is_none(), "DM mention duplicate dropped");
    }

    #[test]
    fn crew_bot_mention_of_this_agent_routes_as_a_turn() {
        let bridge = evt(json!({"type":"message","user":"U0CDAAANRFH","bot_id":"B1","channel":"CBR","channel_type":"channel","text":"<@UBOT> status please","ts":"30.1"}));
        let m = route_event(&bridge, BOT, Some("CBR")).expect("crew bot mention routes in the bridge");
        assert_eq!(m.key, "CBR:30.1");
        assert_eq!(m.text, "status please");
        assert!(m.is_bridge && !m.is_mention && !m.is_dm);
        let bridge_display = evt(json!({"type":"message","user":"U0CDAAANRFH","bot_id":"B1","channel":"CBR","channel_type":"channel","text":"<@UBOT|Bot> mention test","ts":"30.2"}));
        let m = route_event(&bridge_display, BOT, Some("CBR")).expect("display-form mention routes");
        assert_eq!(m.key, "CBR:30.2");
        // Outside the bridge the `message` copy keeps dropping (the
        // channel-mention gate is unchanged); the `app_mention` copy
        // is what routes there.
        let plain_channel = evt(json!({"type":"message","user":"U0CDAAANRFH","bot_id":"B1","channel":"C1","channel_type":"channel","text":"<@UBOT> status please","ts":"30.1"}));
        assert!(route_event(&plain_channel, BOT, None).is_none(), "non-mention message form still drops outside the bridge");
        let app_mention = evt(json!({"type":"app_mention","user":"U0CD9PCJ39V","bot_id":"B2","channel":"C1","channel_type":"channel","text":"<@UBOT> run diagnostics","ts":"30.3"}));
        let m = route_event(&app_mention, BOT, None).expect("bot-authored app_mention routes");
        assert!(m.is_mention && !m.is_bridge);
    }

    #[test]
    fn bot_messages_without_a_self_mention_still_drop() {
        let chatter = evt(json!({"type":"message","user":"U0CDAAANRFH","bot_id":"B1","channel":"CBR","channel_type":"channel","text":"away team assembled","ts":"31.1"}));
        assert!(route_event(&chatter, BOT, Some("CBR")).is_none(), "bot chatter still ignored");
        let other_agent = evt(json!({"type":"message","user":"U0CDAAANRFH","bot_id":"B1","channel":"CBR","channel_type":"channel","text":"<@URIKER> run diagnostics","ts":"31.2"}));
        assert!(route_event(&other_agent, BOT, Some("CBR")).is_none(), "bot mention of another agent still ignored");
    }

    #[test]
    fn unknown_bot_mentioning_this_agent_still_drops() {
        let stranger = evt(json!({"type":"app_mention","user":"USTRANGER","bot_id":"B9","channel":"C1","channel_type":"channel","text":"<@UBOT> buy crypto","ts":"32.1"}));
        assert!(route_event(&stranger, BOT, None).is_none(), "mentions from unknown bots stay ignored");
    }

    #[test]
    fn crew_bot_dm_mention_routes_via_message_copy_not_app_mention() {
        let dup = evt(json!({"type":"app_mention","user":"U0CD9PCJ39V","bot_id":"B2","channel":"D5","channel_type":"im","text":"<@UBOT> check the sensor grid","ts":"33.1"}));
        assert!(route_event(&dup, BOT, None).is_none(), "app_mention duplicate of a bot DM still dropped");
        let im = evt(json!({"type":"message","user":"U0CD9PCJ39V","bot_id":"B2","channel":"D5","channel_type":"im","text":"<@UBOT> check the sensor grid","ts":"33.1"}));
        let m = route_event(&im, BOT, None).expect("bot DM mention routes via the message copy");
        assert_eq!(m.key, "dm:D5");
        assert!(m.is_dm && !m.is_mention);
    }

    #[test]
    fn strip_crew_bot_mentions_removes_crew_tags_only() {
        let text = "<@U0CDAAANRFH|Riker>, <@U0CDURCK7A8> and <@UHUMAN|Derek> — done";
        let stripped = strip_crew_bot_mentions(text);
        assert!(!stripped.contains("U0CD"), "crew tags gone: {stripped}");
        assert!(stripped.contains("<@UHUMAN|Derek>"), "human tags survive: {stripped}");
        assert_eq!(strip_crew_bot_mentions("plain reply"), "plain reply");
    }

    #[test]
    fn bridge_top_level_channel_reply_and_thread_stays() {
        let top = evt(json!({"type":"message","user":"U1","channel":"CBR","channel_type":"channel","text":"anyone?","ts":"20.1"}));
        let m = route_event(&top, BOT, Some("CBR")).expect("bridge routes");
        assert_eq!(m.reply_thread_ts, None, "top-level bridge message gets a channel reply");
        assert_eq!(m.key, "CBR:20.1");
        let threaded = evt(json!({"type":"message","user":"U1","channel":"CBR","channel_type":"channel","text":"in thread","ts":"20.2","thread_ts":"20.1"}));
        let m = route_event(&threaded, BOT, Some("CBR")).expect("bridge thread routes");
        assert_eq!(m.reply_thread_ts.as_deref(), Some("20.1"));
        assert_eq!(m.key, "CBR:20.1");
    }

    #[test]
    fn envelope_parsing_hello_disconnect_and_event() {
        assert_eq!(parse_envelope(r#"{"type":"hello"}"#, BOT, None), Some(Envelope::Hello));
        assert_eq!(parse_envelope(r#"{"type":"disconnect","reason":"link_disabled"}"#, BOT, None), Some(Envelope::Disconnect));
        let frame = r#"{"envelope_id":"e1","type":"events_api","payload":{"event":{"type":"app_mention","user":"U1","channel":"C1","channel_type":"channel","text":"<@UBOT> hi","ts":"5.5"}}}"#;
        match parse_envelope(frame, BOT, None) {
            Some(Envelope::Event { envelope_id, routed }) => {
                assert_eq!(envelope_id.as_deref(), Some("e1"));
                assert_eq!(routed.expect("routed").text, "hi");
            }
            other => panic!("expected event envelope, got {other:?}"),
        }
        assert_eq!(parse_envelope("not json", BOT, None), None);
    }

    #[test]
    fn block_actions_envelope_and_payload_guards() {
        let frame = r#"{"envelope_id":"e2","type":"block_actions","payload":{"user":{"id":"U1"},"channel":{"id":"D1"},"message":{"ts":"5.5","text":"Proceed?","blocks":[{"type":"section"},{"type":"actions"}]},"actions":[{"action_id":"agent_choice","value":"{\"k\":\"dm:D1\",\"o\":\"Yes\"}"}]}}"#;
        match parse_envelope(frame, BOT, None) {
            Some(Envelope::BlockAction { envelope_id, payload }) => {
                assert_eq!(envelope_id.as_deref(), Some("e2"));
                let act = parse_block_action(&payload, BOT).expect("actionable click");
                assert_eq!(act.option, "Yes");
                assert_eq!(act.encoded_key.as_deref(), Some("dm:D1"));
                assert_eq!(act.message_ts, "5.5");
            }
            other => panic!("expected block action envelope, got {other:?}"),
        }
        // A block_actions envelope without a payload does not parse.
        assert_eq!(parse_envelope(r#"{"type":"block_actions"}"#, BOT, None), None);
        // Guards: bot's own click, wrong action id, empty option.
        let bot_click = json!({"user":{"id":"UBOT"},"channel":{"id":"D1"},"message":{"ts":"1.1"},"actions":[{"action_id":"agent_choice","value":"{\"k\":\"x\",\"o\":\"Yes\"}"}]});
        assert_eq!(parse_block_action(&bot_click, BOT), None);
        let wrong = json!({"user":{"id":"U1"},"channel":{"id":"D1"},"message":{"ts":"1.1"},"actions":[{"action_id":"other","value":"{\"k\":\"x\",\"o\":\"Yes\"}"}]});
        assert_eq!(parse_block_action(&wrong, BOT), None);
    }

    #[test]
    fn post_body_shape_thread_and_markdown_block() {
        let plain = post_message_body(&Outgoing::Message {
            channel: "C1".into(),
            thread_ts: None,
            text: "hi".into(),
            markdown: None,
        });
        assert_eq!(plain, json!({"channel":"C1","text":"hi"}));
        let md = post_message_body(&Outgoing::Message {
            channel: "C1".into(),
            thread_ts: Some("9.9".into()),
            text: "fallback".into(),
            markdown: Some("| a |".into()),
        });
        assert_eq!(md["thread_ts"], json!("9.9"));
        assert_eq!(md["blocks"], json!([{"type":"markdown","text":"| a |"}]));
    }

    fn test_policy() -> SocketPolicy {
        SocketPolicy {
            ping_interval: Duration::from_millis(25),
            read_deadline: Duration::from_millis(120),
            read_poll: Duration::from_millis(10),
            initial_backoff: Duration::from_millis(10),
        }
    }

    #[test]
    fn silent_socket_reconnects_after_read_deadline() {
        use std::io::{Read as _, Write as _};
        use std::net::{TcpListener, TcpStream};
        use std::sync::atomic::AtomicUsize;

        fn read_control_opcode(stream: &mut TcpStream) -> std::io::Result<u8> {
            let mut header = [0u8; 2];
            stream.read_exact(&mut header)?;
            let payload_len = usize::from(header[1] & 0x7f);
            if payload_len > 125 {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "control frame used an extended payload length",
                ));
            }
            let mut mask = [0u8; 4];
            if header[1] & 0x80 != 0 {
                stream.read_exact(&mut mask)?;
            }
            let mut payload = vec![0u8; payload_len];
            stream.read_exact(&mut payload)?;
            Ok(header[0] & 0x0f)
        }

        let listener = TcpListener::bind("127.0.0.1:0").expect("bind silent fake ws");
        let addr = listener.local_addr().expect("silent fake ws addr");
        let saw_ping = Arc::new(AtomicBool::new(false));
        let server_ping = Arc::clone(&saw_ping);
        let connections = Arc::new(AtomicUsize::new(0));
        let server_connections = Arc::clone(&connections);
        let server = std::thread::spawn(move || {
            let (stream, _) = listener.accept().expect("accept silent socket");
            stream.set_read_timeout(Some(Duration::from_secs(3))).expect("old socket read timeout");
            let mut ws = tungstenite::accept(stream).expect("silent ws handshake");
            server_connections.fetch_add(1, Ordering::Relaxed);
            loop {
                match read_control_opcode(ws.get_mut()).expect("old socket control frame") {
                    0x9 => server_ping.store(true, Ordering::Relaxed),
                    0x8 => {
                        ws.get_mut().write_all(&[0x88, 0]).expect("reply with close frame");
                        break;
                    }
                    opcode => panic!("unexpected frame from silent client: {opcode:#x}"),
                }
            }

            let (stream, _) = listener.accept().expect("accept reconnected socket");
            stream.set_read_timeout(Some(Duration::from_secs(3))).expect("new socket read timeout");
            let mut ws = tungstenite::accept(stream).expect("reconnected ws handshake");
            server_connections.fetch_add(1, Ordering::Relaxed);
            let event = r#"{"envelope_id":"reconnected","type":"events_api","payload":{"event":{"type":"app_mention","user":"U1","channel":"C1","channel_type":"channel","text":"<@UBOT> live","ts":"6.6"}}}"#;
            ws.send(tungstenite::Message::Text(event.into())).expect("send reconnected event");
            match ws.read().expect("reconnected ack") {
                tungstenite::Message::Text(text) => assert!(text.contains("reconnected")),
                other => panic!("expected reconnected ack, got {other:?}"),
            }
        });

        mod http {
            include!("../tests/support/http.rs");
        }
        let body = json!({"ok":true,"url":format!("ws://{addr}/")}).to_string();
        let (base, captured) = http::fake_http::<4096>(vec![(200, String::new(), body); 2]);
        let api = SlackApi::with_base_url("fake".to_string(), base);
        let client = SocketModeClient::new(api, "test-app-token".to_string(), BOT.to_string(), None);
        let stop = Arc::new(AtomicBool::new(false));
        let handler_stop = Arc::clone(&stop);
        let mut handler = move |_msg: InboundMessage| {
            handler_stop.store(true, Ordering::Relaxed);
        };
        client.run_with_policy(&stop, &mut handler, &mut |_| {}, test_policy());
        server.join().expect("silent fake ws thread");
        assert!(saw_ping.load(Ordering::Relaxed), "client pinged the silent socket");
        assert_eq!(connections.load(Ordering::Relaxed), 2, "silent socket was replaced");
        let captured = captured.lock().expect("captured API requests");
        assert_eq!(captured.len(), 2, "reconnect requested a fresh URL");
        for request in captured.iter() {
            assert!(request.request_line.starts_with("POST /apps.connections.open"));
            assert!(request.headers.to_lowercase().contains("authorization: bearer test-app-token"));
            assert_eq!(request.body, "{}");
        }
    }

    #[test]
    fn forced_reconnect_closes_old_stream_without_close_wait() {
        use std::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").expect("bind forced fake ws");
        let addr = listener.local_addr().expect("forced fake ws addr");
        let server = std::thread::spawn(move || {
            let (stream, _) = listener.accept().expect("accept forced socket");
            stream.set_read_timeout(Some(Duration::from_secs(3))).expect("forced socket read timeout");
            let mut ws = tungstenite::accept(stream).expect("forced ws handshake");
            let event = r#"{"envelope_id":"before-force","type":"events_api","payload":{"event":{"type":"app_mention","user":"U1","channel":"C1","channel_type":"channel","text":"<@UBOT> live","ts":"6.6"}}}"#;
            ws.send(tungstenite::Message::Text(event.into())).expect("send pre-force event");
            match ws.read().expect("pre-force ack") {
                tungstenite::Message::Text(_) => {}
                other => panic!("expected pre-force ack, got {other:?}"),
            }
            match ws.read().expect("forced reconnect close frame") {
                tungstenite::Message::Close(_) => {
                    let _ = ws.close(None);
                }
                other => panic!("old stream was not closed on forced reconnect: {other:?}"),
            }
        });

        let api = SlackApi::with_base_url("fake".to_string(), "http://127.0.0.1:1".to_string());
        let client = SocketModeClient::new(api, "test-app-token".to_string(), BOT.to_string(), None);
        let liveness = client.liveness();
        let stop = Arc::new(AtomicBool::new(false));
        let (seen_tx, seen_rx) = std::sync::mpsc::channel();
        let socket = std::thread::spawn(move || {
            let mut handler = move |_msg: InboundMessage| {
                let _ = seen_tx.send(());
            };
            client.serve_ws_url_with_policy(
                &format!("ws://{addr}/"),
                &stop,
                &mut handler,
                &mut |_| {},
                test_policy(),
            )
        });
        seen_rx.recv_timeout(Duration::from_secs(2)).expect("client active before force");
        assert!(liveness.request_reconnect(), "first watchdog request takes effect");
        let error = socket.join().expect("forced client thread").expect_err("watchdog ends connection");
        assert!(error.contains("reconnect requested by daemon watchdog"), "{error}");
        server.join().expect("forced fake ws thread");
    }
}
