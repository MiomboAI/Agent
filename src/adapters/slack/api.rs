//! Synchronous Slack Web API client, address parser, and workspace people roster.

use super::render::{plan_post, upload_filename, PostPlan};
use crate::error::{Error, Result};
use crate::protocol::Address;
use crate::store::now_ms;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering};
use std::thread;
use std::time::Duration;

/// Default Slack Web API base URL (overridable via `SLACK_API_BASE` for fake-server tests).
pub const DEFAULT_API_BASE: &str = "https://slack.com/api";

/// Decoded Slack channel and optional thread root from a normalized `slack:*` [`Address`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SlackTarget {
    /// Slack channel or DM ID (`C...`, `G...`, `D...`).
    pub channel: String,
    /// Optional thread root timestamp for threaded replies/reads.
    pub thread_ts: Option<String>,
}

/// Resolve a normalized `slack:*` [`Address`] into a Slack channel and optional `thread_ts`.
///
/// # Errors
///
/// Returns an error if the address is not in the `slack:` namespace or is malformed.
pub fn parse_slack_addr(addr: &Address, bridge_channel_id: Option<&str>) -> Result<SlackTarget> {
    if addr.adapter() != "slack" {
        return Err(Error::invalid_input(format!(
            "expected slack:* address, got {addr}"
        )));
    }
    let scope = addr.scope();
    if scope == "bridge" || scope == "#bridge" {
        let ch = bridge_channel_id
            .filter(|s| !s.is_empty())
            .ok_or_else(|| Error::invalid_input("BRIDGE_CHANNEL_ID is not configured"))?;
        return Ok(SlackTarget {
            channel: ch.to_string(),
            thread_ts: None,
        });
    }
    let parts: Vec<&str> = scope.split(':').collect();
    match parts.as_slice() {
        ["dm" | "channel", ch] if !ch.is_empty() => Ok(SlackTarget {
            channel: (*ch).to_string(),
            thread_ts: None,
        }),
        ["dm" | "channel", ch, ts] if !ch.is_empty() && !ts.is_empty() => Ok(SlackTarget {
            channel: (*ch).to_string(),
            thread_ts: Some((*ts).to_string()),
        }),
        [ch] if !ch.is_empty() => Ok(SlackTarget {
            channel: (*ch).to_string(),
            thread_ts: None,
        }),
        [ch, ts] if !ch.is_empty() && !ts.is_empty() => Ok(SlackTarget {
            channel: (*ch).to_string(),
            thread_ts: Some((*ts).to_string()),
        }),
        _ => Err(Error::invalid_input(format!(
            "invalid slack address: {addr}"
        ))),
    }
}

/// One active Slack workspace member returned by `users.list`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SlackPerson {
    /// Slack user ID (`U...` / `W...`).
    pub id: String,
    /// Display name (falls back to real name, username, then ID).
    pub name: String,
    /// Slack username handle, if available.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub username: Option<String>,
    /// Whether this member is a bot account.
    pub is_bot: bool,
}

impl SlackPerson {
    fn from_slack_member(member: &Value) -> Option<Self> {
        let id = member.get("id").and_then(Value::as_str)?.trim();
        if id.is_empty() || id == "USLACKBOT" {
            return None;
        }
        if member.get("deleted").and_then(Value::as_bool) == Some(true) {
            return None;
        }
        let profile = member.get("profile");
        let display = profile
            .and_then(|p| p.get("display_name"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty());
        let real = profile
            .and_then(|p| p.get("real_name"))
            .and_then(Value::as_str)
            .or_else(|| member.get("real_name").and_then(Value::as_str))
            .map(str::trim)
            .filter(|s| !s.is_empty());
        let username = member
            .get("name")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string);
        let name = display
            .or(real)
            .or(username.as_deref())
            .unwrap_or(id)
            .to_string();
        let is_bot = member.get("is_bot").and_then(Value::as_bool) == Some(true);
        Some(Self {
            id: id.to_string(),
            name,
            username,
            is_bot,
        })
    }
}

/// Minimal synchronous Slack Web API client backed by `ureq`.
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

impl SlackApi {
    /// Construct a Slack API client targeting `base_url`.
    #[must_use]
    pub fn new(bot_token: String, base_url: String) -> Self {
        Self {
            base_url: base_url.trim_end_matches('/').to_string(),
            bot_token,
            agent: ureq::AgentBuilder::new()
                .timeout(Duration::from_secs(30))
                .build(),
        }
    }

    /// Call a Slack Web API JSON POST method using the bot token.
    ///
    /// # Errors
    ///
    /// Returns an error on transport failure or Slack `ok: false`.
    pub fn post(&self, method: &str, body: &Value) -> Result<Value> {
        self.post_with_token(method, body, &self.bot_token)
    }

    /// Call a Slack Web API JSON POST method using an explicit bearer token.
    ///
    /// # Errors
    ///
    /// Returns an error on transport failure or Slack `ok: false`.
    pub fn post_with_token(&self, method: &str, body: &Value, token: &str) -> Result<Value> {
        let url = format!("{}/{method}", self.base_url);
        call_with_retry(method, || {
            read_slack_json(
                method,
                self.agent
                    .post(&url)
                    .set("Authorization", &format!("Bearer {token}"))
                    .set("Content-Type", "application/json; charset=utf-8")
                    .send_json(body.clone()),
            )
        })
    }

    fn get(&self, method: &str, params: &[(&str, String)]) -> Result<Value> {
        let url = format!("{}/{method}", self.base_url);
        call_with_retry(method, || {
            let mut req = self
                .agent
                .get(&url)
                .set("Authorization", &format!("Bearer {}", self.bot_token));
            for (k, v) in params {
                req = req.query(k, v);
            }
            read_slack_json(method, req.call())
        })
    }

    /// Resolve this bot's Slack user ID via `auth.test`.
    ///
    /// # Errors
    ///
    /// Returns an error if `auth.test` fails or omits `user_id`.
    pub fn auth_user_id(&self) -> Result<String> {
        let data = self.post("auth.test", &json!({}))?;
        data.get("user_id")
            .and_then(Value::as_str)
            .map(str::to_string)
            .ok_or_else(|| Error::other("auth.test: missing user_id"))
    }

    /// Open a Socket Mode WebSocket URL using `app_token`.
    ///
    /// # Errors
    ///
    /// Returns an error if `apps.connections.open` fails.
    pub fn open_socket_url(&self, app_token: &str) -> Result<String> {
        let data = self.post_with_token("apps.connections.open", &json!({}), app_token)?;
        data.get("url")
            .and_then(Value::as_str)
            .map(str::to_string)
            .ok_or_else(|| Error::other("apps.connections.open: missing url"))
    }

    /// Deliver `text` to `target` using [`plan_post`] (markdown blocks, chunking, file upload).
    ///
    /// # Errors
    ///
    /// Returns an error if posting fails.
    pub fn send_rendered(&self, target: &SlackTarget, text: &str) -> Result<Value> {
        match plan_post(text) {
            PostPlan::Empty => Ok(json!({ "posted": false })),
            PostPlan::MarkdownBlock { fallback, markdown } => {
                let mut body = json!({
                    "channel": target.channel,
                    "text": fallback,
                    "blocks": [{ "type": "markdown", "text": markdown }],
                });
                if let Some(ts) = &target.thread_ts {
                    body["thread_ts"] = json!(ts);
                }
                let data = self.post("chat.postMessage", &body)?;
                Ok(json!({ "posted": true, "ts": data.get("ts") }))
            }
            PostPlan::TextChunks(chunks) => {
                let ts = self.post_chunks(target, &chunks)?;
                Ok(json!({ "posted": true, "ts": ts }))
            }
            PostPlan::FileAttach { full, lead, chunks } => {
                let filename = upload_filename(now_ms());
                match self.upload_text_file(
                    &target.channel,
                    target.thread_ts.as_deref(),
                    &filename,
                    &full,
                    &lead,
                ) {
                    Ok(_) => Ok(json!({ "posted": true, "file": filename })),
                    Err(err) => {
                        eprintln!("slack: files.uploadV2 failed ({err}); falling back to chunks");
                        let ts = self.post_chunks(target, &chunks)?;
                        Ok(json!({ "posted": true, "ts": ts, "fallback": true }))
                    }
                }
            }
        }
    }

    fn post_chunks(&self, target: &SlackTarget, chunks: &[String]) -> Result<Value> {
        let mut last_ts = Value::Null;
        for chunk in chunks {
            let mut body = json!({ "channel": target.channel, "text": chunk });
            if let Some(ts) = &target.thread_ts {
                body["thread_ts"] = json!(ts);
            }
            let data = self.post("chat.postMessage", &body)?;
            last_ts = data.get("ts").cloned().unwrap_or(Value::Null);
        }
        Ok(last_ts)
    }

    /// Upload a text reply via `files.uploadV2` multipart form data.
    ///
    /// # Errors
    ///
    /// Returns an error if the upload request fails.
    pub fn upload_text_file(
        &self,
        channel: &str,
        thread_ts: Option<&str>,
        filename: &str,
        content: &str,
        initial_comment: &str,
    ) -> Result<Value> {
        static SEQ: AtomicU64 = AtomicU64::new(0);
        let boundary = format!(
            "----agent-v2-{}-{}",
            now_ms(),
            SEQ.fetch_add(1, Ordering::Relaxed)
        );
        let mut body = Vec::new();
        let mut add = |name: &str, value: &str, file: Option<&str>| {
            body.extend_from_slice(format!("--{boundary}\r\n").as_bytes());
            match file {
                Some(fname) => body.extend_from_slice(
                    format!(
                        "Content-Disposition: form-data; name=\"{name}\"; filename=\"{fname}\"\r\n\
                         Content-Type: text/markdown\r\n\r\n"
                    )
                    .as_bytes(),
                ),
                None => body.extend_from_slice(
                    format!("Content-Disposition: form-data; name=\"{name}\"\r\n\r\n").as_bytes(),
                ),
            }
            body.extend_from_slice(value.as_bytes());
            body.extend_from_slice(b"\r\n");
        };
        add("file", content, Some(filename));
        add("filename", filename, None);
        add("channels", channel, None);
        if let Some(ts) = thread_ts {
            add("thread_ts", ts, None);
        }
        add("initial_comment", initial_comment, None);
        body.extend_from_slice(format!("--{boundary}--\r\n").as_bytes());

        let url = format!("{}/files.uploadV2", self.base_url);
        let resp = self
            .agent
            .post(&url)
            .set("Authorization", &format!("Bearer {}", self.bot_token))
            .set(
                "Content-Type",
                &format!("multipart/form-data; boundary={boundary}"),
            )
            .send_bytes(&body);
        let (data, _) = read_slack_json("files.uploadV2", resp)?;
        if data.get("ok").and_then(Value::as_bool) == Some(true) {
            Ok(data)
        } else {
            let err = data
                .get("error")
                .and_then(Value::as_str)
                .unwrap_or("unknown_error");
            Err(Error::other(format!("files.uploadV2 failed: {err}")))
        }
    }

    /// Read one bounded page of conversation or thread history.
    ///
    /// # Errors
    ///
    /// Returns an error if the Slack history API call fails.
    pub fn read_history(
        &self,
        target: &SlackTarget,
        limit: usize,
        cursor: Option<&str>,
    ) -> Result<Value> {
        let method = if target.thread_ts.is_some() {
            "conversations.replies"
        } else {
            "conversations.history"
        };
        let mut params = vec![
            ("channel", target.channel.clone()),
            ("limit", limit.clamp(1, 100).to_string()),
        ];
        if let Some(ts) = &target.thread_ts {
            params.push(("ts", ts.clone()));
        }
        if let Some(cur) = cursor.filter(|c| !c.trim().is_empty()) {
            params.push(("cursor", cur.to_string()));
        }
        self.get(method, &params)
    }

    /// Paginate `users.list` to fetch all active workspace members.
    ///
    /// # Errors
    ///
    /// Returns an error if pagination fails or loops.
    pub fn list_people(&self) -> Result<Vec<SlackPerson>> {
        let mut people = BTreeMap::new();
        let mut cursor = String::new();
        let mut seen = BTreeSet::new();
        for _ in 0..100 {
            let mut params = vec![("limit", "200".to_string())];
            if !cursor.is_empty() {
                params.push(("cursor", cursor));
            }
            let data = self.get("users.list", &params)?;
            let members = data["members"]
                .as_array()
                .ok_or_else(|| Error::other("users.list: missing members array"))?;
            for member in members {
                if let Some(person) = SlackPerson::from_slack_member(member) {
                    people.insert(person.id.clone(), person);
                }
            }
            cursor = data["response_metadata"]["next_cursor"]
                .as_str()
                .map(str::trim)
                .unwrap_or("")
                .to_string();
            if cursor.is_empty() {
                return Ok(people.into_values().collect());
            }
            if !seen.insert(cursor.clone()) {
                return Err(Error::other("users.list: repeated pagination cursor"));
            }
        }
        Err(Error::other("users.list: pagination exceeded 100 pages"))
    }

    /// Schedule a message at Unix timestamp `post_at` and return its scheduled message ID.
    ///
    /// # Errors
    ///
    /// Returns an error if `chat.scheduleMessage` fails.
    pub fn schedule_message(&self, channel: &str, text: &str, post_at: u64) -> Result<String> {
        let data = self.post(
            "chat.scheduleMessage",
            &json!({ "channel": channel, "text": text, "post_at": post_at }),
        )?;
        data.get("scheduled_message_id")
            .and_then(Value::as_str)
            .filter(|id| !id.trim().is_empty())
            .map(str::to_string)
            .ok_or_else(|| Error::other("chat.scheduleMessage: missing scheduled_message_id"))
    }

    /// Delete a pending scheduled message.
    ///
    /// # Errors
    ///
    /// Returns an error if `chat.deleteScheduledMessage` fails.
    pub fn delete_scheduled_message(&self, channel: &str, id: &str) -> Result<()> {
        self.post(
            "chat.deleteScheduledMessage",
            &json!({ "channel": channel, "scheduled_message_id": id }),
        )?;
        Ok(())
    }

    /// List pending scheduled message IDs in `channel`.
    ///
    /// # Errors
    ///
    /// Returns an error if `chat.scheduledMessages.list` fails.
    pub fn scheduled_message_ids(&self, channel: &str) -> Result<Vec<String>> {
        let mut ids = Vec::new();
        let mut cursor = String::new();
        let mut seen = BTreeSet::new();
        for _ in 0..100 {
            let mut body = json!({ "channel": channel, "limit": 100 });
            if !cursor.is_empty() {
                body["cursor"] = json!(cursor);
            }
            let data = self.post("chat.scheduledMessages.list", &body)?;
            let msgs = data["scheduled_messages"]
                .as_array()
                .ok_or_else(|| Error::other("chat.scheduledMessages.list: missing array"))?;
            for msg in msgs {
                let id = match &msg["id"] {
                    Value::String(s) if !s.trim().is_empty() => s.clone(),
                    Value::Number(n) if n.as_u64().is_some() => n.to_string(),
                    _ => return Err(Error::other("chat.scheduledMessages.list: invalid id")),
                };
                ids.push(id);
            }
            cursor = data["response_metadata"]["next_cursor"]
                .as_str()
                .map(str::trim)
                .unwrap_or("")
                .to_string();
            if cursor.is_empty() {
                return Ok(ids);
            }
            if !seen.insert(cursor.clone()) {
                return Err(Error::other("chat.scheduledMessages.list: repeated cursor"));
            }
        }
        Err(Error::other(
            "chat.scheduledMessages.list: exceeded 100 pages",
        ))
    }
}

fn call_with_retry<F>(method: &str, mut send: F) -> Result<Value>
where
    F: FnMut() -> Result<(Value, Option<String>)>,
{
    for attempt in 0..2 {
        let (data, retry_after) = send()?;
        if data.get("ok").and_then(Value::as_bool) == Some(true) {
            return Ok(data);
        }
        let err = data
            .get("error")
            .and_then(Value::as_str)
            .unwrap_or("unknown_error");
        if err == "ratelimited" && attempt == 0 {
            let wait = retry_after
                .and_then(|s| s.parse::<u64>().ok())
                .unwrap_or(1)
                .min(10);
            thread::sleep(Duration::from_secs(wait));
            continue;
        }
        return Err(Error::other(format!("{method} failed: {err}")));
    }
    Err(Error::other(format!("{method} failed: ratelimited")))
}

fn read_slack_json(
    method: &str,
    resp: std::result::Result<ureq::Response, ureq::Error>,
) -> Result<(Value, Option<String>)> {
    let (response, status) = match resp {
        Ok(r) => (r, String::new()),
        Err(ureq::Error::Status(code, r)) => (r, format!("HTTP {code}, ")),
        Err(ureq::Error::Transport(err)) => {
            return Err(Error::other(format!("{method}: transport error: {err}")));
        }
    };
    let retry_after = response.header("retry-after").map(str::to_string);
    let data = response
        .into_json()
        .map_err(|err| Error::other(format!("{method}: {status}unreadable json: {err}")))?;
    Ok((data, retry_after))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn slack_address_parsing_covers_dm_channel_bridge_and_shorthand() {
        assert_eq!(
            parse_slack_addr(&Address::try_new("slack:dm:D123").expect("addr"), None).expect("dm"),
            SlackTarget {
                channel: "D123".into(),
                thread_ts: None
            }
        );
        assert_eq!(
            parse_slack_addr(
                &Address::try_new("slack:channel:C1:1700.1").expect("addr"),
                None
            )
            .expect("thread"),
            SlackTarget {
                channel: "C1".into(),
                thread_ts: Some("1700.1".into())
            }
        );
        assert_eq!(
            parse_slack_addr(
                &Address::try_new("slack:bridge").expect("addr"),
                Some("CBRIDGE")
            )
            .expect("bridge"),
            SlackTarget {
                channel: "CBRIDGE".into(),
                thread_ts: None
            }
        );
        assert_eq!(
            parse_slack_addr(&Address::try_new("slack:C99").expect("addr"), None).expect("short"),
            SlackTarget {
                channel: "C99".into(),
                thread_ts: None
            }
        );
    }
}
