//! Slack Socket Mode event loop, inbound routing, and reconnect-buffered Comms Bus bridge.

use super::api::{parse_slack_addr, SlackApi, SlackPerson, DEFAULT_API_BASE};
use super::lease::{Lease, LeaseConfig};
use crate::error::{Error, Result};
use crate::protocol::{
    decode_frame, encode_frame, AdapterOp, Address, BusFrame, Event, EventKind, RpcResponse,
};
use crate::store::now_ms;
use regex::Regex;
use serde_json::{json, Value};
use std::collections::{BTreeSet, HashSet, VecDeque};
use std::fmt;
use std::io::{self, BufRead, BufReader, Write};
use std::net::TcpStream;
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex, OnceLock};
use std::thread;
use std::time::{Duration, Instant};

const SOCKET_PING_INTERVAL: Duration = Duration::from_secs(30);
const SOCKET_READ_DEADLINE: Duration = Duration::from_secs(60);
const SOCKET_READ_POLL: Duration = Duration::from_secs(1);
const SOCKET_INITIAL_BACKOFF: Duration = Duration::from_secs(5);
const SOCKET_MAX_BACKOFF: Duration = Duration::from_secs(60);
const RECONNECT_BUFFER_CAP: usize = 256;
const DEDUP_CAP: usize = 512;
const ROSTER_TTL: Duration = Duration::from_secs(300);
const LEASE_RENEW_INTERVAL: Duration = Duration::from_secs(300);

/// Boot-time configuration for the Slack adapter.
#[derive(Clone)]
pub struct SlackConfig {
    /// Bot OAuth token (`SLACK_BOT_TOKEN`).
    pub bot_token: String,
    /// App-level Socket Mode token (`SLACK_APP_TOKEN`).
    pub app_token: String,
    /// Slack API base URL (`SLACK_API_BASE`, default `https://slack.com/api`).
    pub api_base: String,
    /// Optional ambient bridge channel ID (`BRIDGE_CHANNEL_ID`).
    pub bridge_channel_id: Option<String>,
    /// Allowlisted bot user IDs permitted to mention this agent (`SLACK_BOT_ALLOWLIST`).
    pub bot_allowlist: BTreeSet<String>,
    /// Optional scheduled-message liveness lease (`LIVENESS_CHANNEL_ID`).
    pub lease: Option<LeaseConfig>,
    /// Agent label printed in liveness alarms (`AGENT_NAME`, default `"agent"`).
    pub agent_name: String,
}

impl fmt::Debug for SlackConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SlackConfig")
            .field("bot_token", &"<redacted>")
            .field("app_token", &"<redacted>")
            .field("api_base", &self.api_base)
            .field("bridge_channel_id", &self.bridge_channel_id)
            .field("bot_allowlist_len", &self.bot_allowlist.len())
            .field("lease", &self.lease)
            .field("agent_name", &self.agent_name)
            .finish()
    }
}

impl SlackConfig {
    /// Load Slack adapter configuration from the process environment.
    ///
    /// # Errors
    ///
    /// Returns an error if required tokens are missing or lease settings are invalid.
    pub fn from_env() -> Result<Self> {
        let bot_token = required_env("SLACK_BOT_TOKEN")?;
        let app_token = required_env("SLACK_APP_TOKEN")?;
        let api_base = std::env::var("SLACK_API_BASE")
            .ok()
            .filter(|v| !v.trim().is_empty())
            .unwrap_or_else(|| DEFAULT_API_BASE.to_string());
        let bridge_channel_id = std::env::var("BRIDGE_CHANNEL_ID")
            .ok()
            .map(|v| v.trim().to_string())
            .filter(|v| !v.is_empty());
        let bot_allowlist = std::env::var("SLACK_BOT_ALLOWLIST")
            .ok()
            .map(|raw| {
                raw.split(',')
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_string)
                    .collect()
            })
            .unwrap_or_default();
        let lease = LeaseConfig::from_env()?;
        let agent_name = std::env::var("AGENT_NAME")
            .ok()
            .or_else(|| std::env::var("AGENT_SESSION_PREFIX").ok())
            .map(|v| v.trim().to_string())
            .filter(|v| !v.is_empty())
            .unwrap_or_else(|| "agent".to_string());
        Ok(Self {
            bot_token,
            app_token,
            api_base,
            bridge_channel_id,
            bot_allowlist,
            lease,
            agent_name,
        })
    }
}

fn required_env(key: &str) -> Result<String> {
    let val = std::env::var(key)
        .map_err(|_| Error::invalid_input(format!("missing {key} in environment")))?;
    let trimmed = val.trim().to_string();
    if trimmed.is_empty() {
        return Err(Error::invalid_input(format!("{key} must not be empty")));
    }
    Ok(trimmed)
}

fn mention_regex() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(r"<@(U[A-Z0-9]+|W[A-Z0-9]+)(?:\|[^>]*)?>").expect("valid mention regex")
    })
}

fn mentions_user(text: &str, user_id: &str) -> bool {
    mention_regex()
        .captures_iter(text)
        .any(|c| c.get(1).is_some_and(|m| m.as_str() == user_id))
}

fn addressed_to_other_only(text: &str, bot_user_id: &str, mentions_self: bool) -> bool {
    let mut self_mentioned = mentions_self;
    let mut other_mentioned = false;
    for cap in mention_regex().captures_iter(text) {
        if let Some(id) = cap.get(1).map(|m| m.as_str()) {
            if id == bot_user_id {
                self_mentioned = true;
            } else {
                other_mentioned = true;
            }
        }
    }
    other_mentioned && !self_mentioned
}

/// Remove `<@ID>` / `<@ID|name>` tags for any allowlisted bot (one-hop loop guard).
#[must_use]
pub fn strip_allowlisted_bot_mentions(text: &str, allowlist: &BTreeSet<String>) -> String {
    if allowlist.is_empty() {
        return text.to_string();
    }
    let mut out = String::with_capacity(text.len());
    let mut last = 0;
    for cap in mention_regex().captures_iter(text) {
        let whole = cap.get(0).expect("full match");
        let id = cap.get(1).expect("id group").as_str();
        if allowlist.contains(id) {
            out.push_str(&text[last..whole.start()]);
            last = whole.end();
        }
    }
    out.push_str(&text[last..]);
    out
}

/// Route one Slack `events_api` inner `event` object into a normalized [`Event`].
#[must_use]
pub fn route_slack_event(
    event: &Value,
    bot_user_id: &str,
    bridge_channel_id: Option<&str>,
    bot_allowlist: &BTreeSet<String>,
) -> Option<(Event, String, String)> {
    let user = event.get("user").and_then(Value::as_str)?;
    if user == bot_user_id || event.get("subtype").is_some_and(|s| !s.is_null()) {
        return None;
    }

    let raw_text = event.get("text").and_then(Value::as_str).unwrap_or("");
    let event_type = event.get("type").and_then(Value::as_str).unwrap_or("");
    let (is_app_mention, implied_channel_type) = match event_type {
        "app_mention" => (true, None),
        "message" => (false, None),
        "message.im" => (false, Some("im")),
        "message.channels" => (false, Some("channel")),
        _ => return None,
    };

    let mentions_self = is_app_mention || mentions_user(raw_text, bot_user_id);
    let from_bot = event.get("bot_id").is_some_and(|b| !b.is_null());
    if from_bot && (!bot_allowlist.contains(user) || !mentions_self) {
        return None;
    }

    let channel = event.get("channel").and_then(Value::as_str)?;
    let channel_type = event
        .get("channel_type")
        .and_then(Value::as_str)
        .or(implied_channel_type)
        .unwrap_or("");
    let is_dm = channel_type == "im" || channel.starts_with('D');
    if is_app_mention && is_dm {
        return None;
    }
    let is_bridge = bridge_channel_id.is_some_and(|id| !id.is_empty() && id == channel);
    if !is_dm && !is_app_mention && !is_bridge {
        return None;
    }

    let ts = event.get("ts").and_then(Value::as_str).unwrap_or("");
    let thread_ts = event.get("thread_ts").and_then(Value::as_str);
    let addr_raw = if is_dm {
        match thread_ts {
            Some(root) => format!("slack:dm:{channel}:{root}"),
            None => format!("slack:dm:{channel}"),
        }
    } else if is_bridge && thread_ts.is_none() {
        format!("slack:channel:{channel}")
    } else {
        let root = thread_ts.unwrap_or(ts);
        format!("slack:channel:{channel}:{root}")
    };
    let addr = Address::try_new(addr_raw).ok()?;
    let ambient = is_bridge && !mentions_self;
    let addressed_to_other =
        is_bridge && addressed_to_other_only(raw_text, bot_user_id, mentions_self);
    let clean_text = raw_text
        .replace(&format!("<@{bot_user_id}>"), "")
        .trim()
        .to_string();

    let normalized = Event {
        id: format!("slack-{channel}-{ts}"),
        addr,
        kind: EventKind::Message,
        sender: user.to_string(),
        text: clean_text,
        ts_ms: now_ms(),
        from_bot,
        ambient,
        addressed_to_other,
    };
    Some((normalized, channel.to_string(), ts.to_string()))
}

struct RosterCache {
    fetched_at: Option<Instant>,
    people: Vec<SlackPerson>,
}

struct EventBuffer {
    queue: Mutex<VecDeque<Event>>,
    notify: Condvar,
}

impl EventBuffer {
    fn new() -> Self {
        Self {
            queue: Mutex::new(VecDeque::new()),
            notify: Condvar::new(),
        }
    }

    fn push(&self, event: Event) {
        let mut q = self.queue.lock().expect("event buffer lock poisoned");
        if q.len() >= RECONNECT_BUFFER_CAP {
            q.pop_front();
        }
        q.push_back(event);
        self.notify.notify_all();
    }

    fn pop_wait(&self, stop: &AtomicBool, timeout: Duration) -> Option<Event> {
        let mut q = self.queue.lock().expect("event buffer lock poisoned");
        if let Some(ev) = q.pop_front() {
            return Some(ev);
        }
        if stop.load(Ordering::Relaxed) {
            return None;
        }
        let (mut q, _) = self
            .notify
            .wait_timeout(q, timeout)
            .expect("event buffer condvar poisoned");
        q.pop_front()
    }

    fn push_front(&self, event: Event) {
        let mut q = self.queue.lock().expect("event buffer lock poisoned");
        if q.len() < RECONNECT_BUFFER_CAP {
            q.push_front(event);
        }
    }
}

struct DedupRing {
    order: VecDeque<(String, String)>,
    set: HashSet<(String, String)>,
}

impl DedupRing {
    fn new() -> Self {
        Self {
            order: VecDeque::new(),
            set: HashSet::new(),
        }
    }

    fn insert(&mut self, key: (String, String)) -> bool {
        if !self.set.insert(key.clone()) {
            return false;
        }
        self.order.push_back(key);
        if self.order.len() > DEDUP_CAP {
            if let Some(oldest) = self.order.pop_front() {
                self.set.remove(&oldest);
            }
        }
        true
    }
}

/// Run the Slack Comms adapter until `stop` is set.
///
/// Maintains Socket Mode independently of the kernel: when the kernel reloads during
/// self-modification, incoming Slack messages buffer in memory and flush automatically
/// once `run/agent.sock` returns.
///
/// # Errors
///
/// Returns an error if `auth.test` fails at boot.
pub fn run_slack_adapter(
    socket_path: PathBuf,
    config: SlackConfig,
    stop: Arc<AtomicBool>,
) -> Result<()> {
    let api = SlackApi::new(config.bot_token.clone(), config.api_base.clone());
    let bot_user_id = api.auth_user_id()?;
    eprintln!("slack adapter authenticated as {bot_user_id}");

    let buffer = Arc::new(EventBuffer::new());
    let roster = Arc::new(Mutex::new(RosterCache {
        fetched_at: None,
        people: Vec::new(),
    }));
    let socket_healthy = Arc::new(AtomicBool::new(false));

    let bus_thread = {
        let socket_path = socket_path.clone();
        let api = api.clone();
        let config = config.clone();
        let buffer = Arc::clone(&buffer);
        let roster = Arc::clone(&roster);
        let stop = Arc::clone(&stop);
        thread::spawn(move || {
            run_bus_bridge(&socket_path, &api, &config, &buffer, &roster, &stop);
        })
    };

    let lease_thread = config.lease.clone().map(|lease_cfg| {
        let api = api.clone();
        let agent_name = config.agent_name.clone();
        let healthy = Arc::clone(&socket_healthy);
        let stop = Arc::clone(&stop);
        thread::spawn(move || {
            let mut lease = Lease::new(api, lease_cfg, agent_name);
            let mut next_renew = Instant::now();
            while !stop.load(Ordering::Relaxed) {
                if Instant::now() >= next_renew && healthy.load(Ordering::Relaxed) {
                    match lease.renew(now_ms() / 1_000) {
                        Ok(()) => next_renew = Instant::now() + LEASE_RENEW_INTERVAL,
                        Err(err) => {
                            eprintln!("slack lease renewal failed: {err}");
                            next_renew = Instant::now() + Duration::from_secs(60);
                        }
                    }
                }
                thread::sleep(Duration::from_millis(500));
            }
        })
    });

    let dedup = Mutex::new(DedupRing::new());
    let mut backoff = SOCKET_INITIAL_BACKOFF;
    while !stop.load(Ordering::Relaxed) {
        match api.open_socket_url(&config.app_token) {
            Ok(ws_url) => {
                backoff = SOCKET_INITIAL_BACKOFF;
                if let Err(err) = serve_socket_once(
                    &ws_url,
                    &bot_user_id,
                    &config,
                    &dedup,
                    &buffer,
                    &socket_healthy,
                    &stop,
                ) {
                    eprintln!("slack socket ended: {err}");
                }
                socket_healthy.store(false, Ordering::Relaxed);
            }
            Err(err) => {
                socket_healthy.store(false, Ordering::Relaxed);
                eprintln!("slack connect failed: {err}");
            }
        }
        let mut waited = Duration::ZERO;
        while waited < backoff && !stop.load(Ordering::Relaxed) {
            let slice = Duration::from_millis(100).min(backoff - waited);
            thread::sleep(slice);
            waited += slice;
        }
        backoff = (backoff * 2).min(SOCKET_MAX_BACKOFF);
    }

    buffer.notify.notify_all();
    let _ = bus_thread.join();
    if let Some(handle) = lease_thread {
        let _ = handle.join();
    }
    Ok(())
}

fn serve_socket_once(
    ws_url: &str,
    bot_user_id: &str,
    config: &SlackConfig,
    dedup: &Mutex<DedupRing>,
    buffer: &EventBuffer,
    healthy: &AtomicBool,
    stop: &AtomicBool,
) -> Result<()> {
    let (mut ws, _) = tungstenite::connect(ws_url)
        .map_err(|err| Error::other(format!("websocket connect failed: {err}")))?;
    set_ws_read_timeout(ws.get_mut(), SOCKET_READ_POLL)?;
    healthy.store(true, Ordering::Relaxed);

    let mut last_frame = Instant::now();
    let mut next_ping = last_frame + SOCKET_PING_INTERVAL;

    while !stop.load(Ordering::Relaxed) {
        let now = Instant::now();
        if now.saturating_duration_since(last_frame) >= SOCKET_READ_DEADLINE {
            return Err(Error::other("socket read deadline exceeded"));
        }
        if now >= next_ping {
            ws.send(tungstenite::Message::Ping(Vec::new().into()))
                .map_err(|err| Error::other(format!("websocket ping failed: {err}")))?;
            next_ping = Instant::now() + SOCKET_PING_INTERVAL;
        }
        let msg = match ws.read() {
            Ok(msg) => msg,
            Err(tungstenite::Error::Io(err))
                if err.kind() == io::ErrorKind::WouldBlock
                    || err.kind() == io::ErrorKind::TimedOut =>
            {
                continue;
            }
            Err(tungstenite::Error::ConnectionClosed) => return Ok(()),
            Err(err) => return Err(Error::other(format!("websocket read failed: {err}"))),
        };
        last_frame = Instant::now();
        match msg {
            tungstenite::Message::Text(text) => {
                let Ok(frame) = serde_json::from_str::<Value>(text.as_str()) else {
                    continue;
                };
                match frame.get("type").and_then(Value::as_str) {
                    Some("hello") => eprintln!("slack socket: hello"),
                    Some("disconnect") => return Ok(()),
                    _ => {
                        if let Some(env_id) = frame.get("envelope_id").and_then(Value::as_str) {
                            let ack = json!({ "envelope_id": env_id }).to_string();
                            ws.send(tungstenite::Message::Text(ack.into()))
                                .map_err(|err| Error::other(format!("ack failed: {err}")))?;
                        }
                        if let Some(inner) = frame.get("payload").and_then(|p| p.get("event")) {
                            if let Some((event, ch, ts)) = route_slack_event(
                                inner,
                                bot_user_id,
                                config.bridge_channel_id.as_deref(),
                                &config.bot_allowlist,
                            ) {
                                let is_new =
                                    dedup.lock().expect("dedup lock poisoned").insert((ch, ts));
                                if is_new {
                                    buffer.push(event);
                                }
                            }
                        }
                    }
                }
            }
            tungstenite::Message::Ping(payload) => {
                let _ = ws.send(tungstenite::Message::Pong(payload));
            }
            tungstenite::Message::Close(_) => return Ok(()),
            _ => {}
        }
    }
    let _ = ws.close(None);
    Ok(())
}

fn set_ws_read_timeout(
    stream: &mut tungstenite::stream::MaybeTlsStream<TcpStream>,
    timeout: Duration,
) -> Result<()> {
    let res = match stream {
        tungstenite::stream::MaybeTlsStream::Plain(s) => s.set_read_timeout(Some(timeout)),
        tungstenite::stream::MaybeTlsStream::Rustls(s) => s.sock.set_read_timeout(Some(timeout)),
        _ => Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "unsupported websocket stream",
        )),
    };
    res.map_err(|err| Error::io("setting websocket read timeout", err))
}

fn run_bus_bridge(
    socket_path: &Path,
    api: &SlackApi,
    config: &SlackConfig,
    buffer: &Arc<EventBuffer>,
    roster: &Arc<Mutex<RosterCache>>,
    stop: &Arc<AtomicBool>,
) {
    let mut retry_ms = 250u64;
    while !stop.load(Ordering::Relaxed) {
        let Ok(stream) = UnixStream::connect(socket_path) else {
            thread::sleep(Duration::from_millis(retry_ms));
            retry_ms = (retry_ms * 2).min(2_000);
            continue;
        };
        retry_ms = 250;
        if let Err(err) = serve_bus_session(stream, api, config, buffer, roster, stop) {
            eprintln!("slack bus bridge disconnected ({err}); reconnecting");
        }
    }
}

fn serve_bus_session(
    stream: UnixStream,
    api: &SlackApi,
    config: &SlackConfig,
    buffer: &Arc<EventBuffer>,
    roster: &Arc<Mutex<RosterCache>>,
    stop: &Arc<AtomicBool>,
) -> Result<()> {
    let writer = Arc::new(Mutex::new(
        stream
            .try_clone()
            .map_err(|err| Error::io("cloning bus socket", err))?,
    ));
    write_bus_frame(
        &writer,
        &BusFrame::Register {
            adapter: "slack".into(),
        },
    )?;

    let mut reader = BufReader::new(stream);
    let mut first = String::new();
    if reader.read_line(&mut first)? == 0 {
        return Err(Error::protocol("kernel closed socket during register"));
    }
    match decode_frame(&first)? {
        BusFrame::Registered { .. } => eprintln!("slack adapter registered with kernel"),
        other => {
            return Err(Error::protocol(format!(
                "unexpected register reply: {other:?}"
            )))
        }
    }

    let conn_closed = Arc::new(AtomicBool::new(false));
    let sender_thread = {
        let writer = Arc::clone(&writer);
        let buffer = Arc::clone(buffer);
        let stop = Arc::clone(stop);
        let closed = Arc::clone(&conn_closed);
        thread::spawn(move || {
            while !stop.load(Ordering::Relaxed) && !closed.load(Ordering::Relaxed) {
                if let Some(event) = buffer.pop_wait(&stop, Duration::from_millis(200)) {
                    if write_bus_frame(
                        &writer,
                        &BusFrame::Event {
                            event: event.clone(),
                        },
                    )
                    .is_err()
                    {
                        buffer.push_front(event);
                        closed.store(true, Ordering::Relaxed);
                        break;
                    }
                }
            }
        })
    };

    let _ = reader
        .get_ref()
        .set_read_timeout(Some(Duration::from_millis(250)));
    let mut line = String::new();
    while !stop.load(Ordering::Relaxed) && !conn_closed.load(Ordering::Relaxed) {
        line.clear();
        match reader.read_line(&mut line) {
            Ok(0) => break,
            Ok(_) => {
                if line.trim().is_empty() {
                    continue;
                }
                if let Ok(BusFrame::Req { id, op }) = decode_frame(&line) {
                    let res = handle_slack_rpc(id, op, api, config, roster);
                    if write_bus_frame(&writer, &BusFrame::Res(res)).is_err() {
                        break;
                    }
                }
            }
            Err(err)
                if err.kind() == io::ErrorKind::WouldBlock
                    || err.kind() == io::ErrorKind::TimedOut =>
            {
                continue;
            }
            Err(_) => break,
        }
    }

    conn_closed.store(true, Ordering::Relaxed);
    buffer.notify.notify_all();
    let _ = sender_thread.join();
    Ok(())
}

fn handle_slack_rpc(
    id: u64,
    op: AdapterOp,
    api: &SlackApi,
    config: &SlackConfig,
    roster: &Arc<Mutex<RosterCache>>,
) -> RpcResponse {
    match op {
        AdapterOp::Send {
            addr,
            text,
            reply_to_bot,
        } => {
            let target = match parse_slack_addr(&addr, config.bridge_channel_id.as_deref()) {
                Ok(t) => t,
                Err(err) => return RpcResponse::err(id, err.to_string()),
            };
            let guarded = if reply_to_bot {
                strip_allowlisted_bot_mentions(&text, &config.bot_allowlist)
            } else {
                text
            };
            match api.send_rendered(&target, &guarded) {
                Ok(data) => RpcResponse::ok(id, data),
                Err(err) => RpcResponse::err(id, err.to_string()),
            }
        }
        AdapterOp::Read {
            addr,
            limit,
            cursor,
        } => {
            let target = match parse_slack_addr(&addr, config.bridge_channel_id.as_deref()) {
                Ok(t) => t,
                Err(err) => return RpcResponse::err(id, err.to_string()),
            };
            match api.read_history(&target, limit, cursor.as_deref()) {
                Ok(data) => RpcResponse::ok(id, data),
                Err(err) => RpcResponse::err(id, err.to_string()),
            }
        }
        AdapterOp::Directory => {
            let cached = {
                let guard = roster.lock().expect("roster lock poisoned");
                guard
                    .fetched_at
                    .is_some_and(|at| at.elapsed() < ROSTER_TTL)
                    .then(|| guard.people.clone())
            };
            if let Some(people) = cached {
                return RpcResponse::ok(id, json!({ "people": people, "cached": true }));
            }
            match api.list_people() {
                Ok(people) => {
                    let mut guard = roster.lock().expect("roster lock poisoned");
                    guard.fetched_at = Some(Instant::now());
                    guard.people = people.clone();
                    RpcResponse::ok(id, json!({ "people": people, "cached": false }))
                }
                Err(err) => {
                    let stale = roster.lock().expect("roster lock poisoned").people.clone();
                    if !stale.is_empty() {
                        RpcResponse::ok(
                            id,
                            json!({ "people": stale, "stale": true, "error": err.to_string() }),
                        )
                    } else {
                        RpcResponse::err(id, err.to_string())
                    }
                }
            }
        }
        AdapterOp::Presence { .. } => RpcResponse::ok(id, json!({ "ok": true })),
    }
}

fn write_bus_frame(writer: &Arc<Mutex<UnixStream>>, frame: &BusFrame) -> Result<()> {
    let line = encode_frame(frame)?;
    let mut guard = writer.lock().expect("bus writer lock poisoned");
    guard
        .write_all(line.as_bytes())
        .and_then(|()| guard.flush())
        .map_err(|err| Error::io("writing frame to kernel", err))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn route_enforces_dm_mention_bridge_and_env_bot_allowlist() {
        let mut bots = BTreeSet::new();
        bots.insert("UBOT1".into());

        let own = json!({"type":"message","channel":"D1","channel_type":"im","user":"USELF","text":"hi","ts":"1.0"});
        assert!(route_slack_event(&own, "USELF", None, &bots).is_none());

        let dm = json!({"type":"message","channel":"D1","channel_type":"im","user":"UHUMAN","text":"hello","ts":"2.0"});
        let (ev, _, _) = route_slack_event(&dm, "USELF", None, &bots).expect("dm");
        assert_eq!(ev.addr.as_str(), "slack:dm:D1");
        assert!(!ev.ambient);
        assert!(!ev.from_bot);

        let unk_bot = json!({"type":"app_mention","channel":"C1","user":"UOTHERBOT","bot_id":"B9","text":"<@USELF> hi","ts":"3.0"});
        assert!(route_slack_event(&unk_bot, "USELF", None, &bots).is_none());

        let crew = json!({"type":"app_mention","channel":"C1","user":"UBOT1","bot_id":"B1","text":"<@USELF> status?","ts":"4.0"});
        let (ev, _, _) = route_slack_event(&crew, "USELF", None, &bots).expect("crew mention");
        assert!(ev.from_bot);
        assert_eq!(ev.addr.as_str(), "slack:channel:C1:4.0");
        assert_eq!(ev.text, "status?");

        let guarded = strip_allowlisted_bot_mentions("Tell <@UBOT1|Data> and <@UHUMAN> hi", &bots);
        assert_eq!(guarded, "Tell  and <@UHUMAN> hi");
    }
}
