//! Normalized Comms Bus types and newline-delimited JSON wire protocol.
//!
//! Every communication adapter (Slack, CLI, webhooks, tmux hooks, timers, Layer 0)
//! speaks this small schema over `run/agent.sock`.

use crate::error::{Error, Result};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::fmt;
use std::str::FromStr;

/// Namespaced conversation handle of the form `<adapter>:<scope>`.
///
/// Examples: `slack:dm:D123`, `slack:channel:C456:173344.001`, `cli:local`, `system:boot`.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct Address(String);

impl Address {
    /// Validate and construct an [`Address`] of the form `<adapter>:<scope>`.
    ///
    /// # Errors
    ///
    /// Returns an error if the adapter prefix or scope is empty, or if the adapter
    /// prefix contains characters outside ASCII lowercase letters, digits, `-`, or `_`.
    pub fn try_new(raw: impl Into<String>) -> Result<Self> {
        let raw = raw.into();
        let trimmed = raw.trim();
        let Some((adapter, scope)) = trimmed.split_once(':') else {
            return Err(Error::invalid_input(format!(
                "address must be <adapter>:<scope>, got {trimmed:?}"
            )));
        };
        if adapter.is_empty()
            || !adapter
                .chars()
                .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-' || c == '_')
        {
            return Err(Error::invalid_input(format!(
                "invalid adapter prefix in address: {trimmed:?}"
            )));
        }
        if scope.is_empty() {
            return Err(Error::invalid_input(format!(
                "address scope must not be empty: {trimmed:?}"
            )));
        }
        Ok(Self(trimmed.to_string()))
    }

    /// Construct a well-known internal system address (`system:<scope>`).
    #[must_use]
    pub fn system(scope: &str) -> Self {
        let clean = scope.trim();
        let suffix = if clean.is_empty() { "default" } else { clean };
        Self(format!("system:{suffix}"))
    }

    /// Return the adapter prefix before the first `:`.
    #[must_use]
    pub fn adapter(&self) -> &str {
        self.0.split_once(':').map_or("", |(adapter, _)| adapter)
    }

    /// Return the adapter-owned scope after the first `:`.
    #[must_use]
    pub fn scope(&self) -> &str {
        self.0.split_once(':').map_or("", |(_, scope)| scope)
    }

    /// Return the full string form `<adapter>:<scope>`.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// Whether this address targets the kernel-internal `system` namespace.
    #[must_use]
    pub fn is_system(&self) -> bool {
        self.adapter() == "system"
    }
}

impl fmt::Display for Address {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl FromStr for Address {
    type Err = Error;

    fn from_str(s: &str) -> Result<Self> {
        Self::try_new(s)
    }
}

impl TryFrom<String> for Address {
    type Error = Error;

    fn try_from(value: String) -> Result<Self> {
        Self::try_new(value)
    }
}

impl From<Address> for String {
    fn from(value: Address) -> Self {
        value.0
    }
}

/// Classification of an inbound [`Event`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EventKind {
    /// Human or bot chat message from a Comms adapter.
    Message,
    /// Non-human wake-up: timer, tmux hook, Layer 0 rollback, or webhook.
    Signal,
}

/// One normalized event entering the kernel inbox.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Event {
    /// Unique event identifier (for deduplication, logging, and ack).
    pub id: String,
    /// Conversation address this event belongs to.
    pub addr: Address,
    /// Event classification (`message` or `signal`).
    pub kind: EventKind,
    /// Display name or source identifier (e.g. `"derek"`, `"timer"`, `"boot"`).
    pub sender: String,
    /// Event body delivered to the model.
    pub text: String,
    /// Unix timestamp in milliseconds when the event was created.
    pub ts_ms: u64,
    /// Whether this message originated from an allowlisted bot (enables one-hop reply guard).
    #[serde(default)]
    pub from_bot: bool,
    /// Whether this arrived in an ambient bridge room where silence is expected unless relevant.
    #[serde(default)]
    pub ambient: bool,
    /// Whether the raw message explicitly mentioned someone else instead of this agent.
    #[serde(default)]
    pub addressed_to_other: bool,
}

/// Outbound reply or proactive message delivered to a Comms adapter.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Outbound {
    /// Destination conversation address.
    pub addr: Address,
    /// Raw reply text (the target adapter owns platform rendering and chunking).
    pub text: String,
    /// Whether this message replies to a bot-initiated turn (activates adapter loop guard).
    #[serde(default)]
    pub reply_to_bot: bool,
}

/// RPC operations the kernel can invoke on a registered Comms adapter.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum AdapterOp {
    /// Deliver an outbound message.
    Send {
        /// Destination address.
        addr: Address,
        /// Message body.
        text: String,
        /// Whether this replies to a bot-triggered turn.
        #[serde(default)]
        reply_to_bot: bool,
    },
    /// Read recent message history from a conversation.
    Read {
        /// Conversation address.
        addr: Address,
        /// Maximum messages to return (adapter clamps to platform limits).
        limit: usize,
        /// Optional pagination cursor from a previous read.
        #[serde(default)]
        cursor: Option<String>,
    },
    /// Return active people / contacts known to the adapter.
    Directory,
    /// Optional typing/working presence update (no-op when unsupported).
    Presence {
        /// Conversation address.
        addr: Address,
        /// Presence text, or `None` to clear.
        #[serde(default)]
        status: Option<String>,
    },
}

/// One-shot control commands accepted by the kernel over `agent.sock`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum CtlOp {
    /// Enqueue an inbound event durably into the kernel inbox.
    Event {
        /// Event payload.
        event: Event,
    },
    /// Deliver a message through the registered adapter for `addr`.
    Send {
        /// Destination address.
        addr: Address,
        /// Message text.
        text: String,
    },
    /// Read recent history through the registered adapter for `addr`.
    Read {
        /// Conversation address.
        addr: Address,
        /// Maximum messages to return.
        limit: usize,
        /// Optional pagination cursor.
        #[serde(default)]
        cursor: Option<String>,
    },
    /// Fetch the people/contact directory from a named adapter.
    Directory {
        /// Registered adapter name (e.g. `"slack"`).
        adapter: String,
    },
    /// Schedule a durable one-shot wake-up signal.
    Wake {
        /// Delay in seconds from now (1 to 7 days).
        delay_secs: u64,
        /// Conversation address to wake up.
        addr: Address,
        /// Prompt delivered when the timer fires.
        prompt: String,
    },
    /// List pending wake-up timers.
    Timers,
    /// Cancel a pending wake-up timer by ID.
    CancelTimer {
        /// Timer identifier.
        id: String,
    },
    /// Report live kernel status (PID, uptime, adapters, timers, active threads).
    Status,
    /// Drain in-flight turns and exit with reload status so Layer 0 respawns `bin/current`.
    Reload,
}

/// Result payload returned for both adapter RPCs and `agent ctl` commands.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RpcResponse {
    /// Correlation ID (`0` for one-shot control commands).
    pub id: u64,
    /// Whether the operation succeeded.
    pub ok: bool,
    /// JSON payload on success.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub data: Option<Value>,
    /// Error description on failure.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

impl RpcResponse {
    /// Build a successful response carrying optional JSON data.
    #[must_use]
    pub fn ok(id: u64, data: Value) -> Self {
        Self {
            id,
            ok: true,
            data: Some(data),
            error: None,
        }
    }

    /// Build a failed response carrying an error message.
    #[must_use]
    pub fn err(id: u64, error: impl Into<String>) -> Self {
        Self {
            id,
            ok: false,
            data: None,
            error: Some(error.into()),
        }
    }
}

/// Single newline-delimited JSON frame exchanged over `run/agent.sock`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum BusFrame {
    /// Adapter -> Kernel: register as the handler for `adapter` addresses.
    Register {
        /// Adapter prefix (e.g. `"slack"`, `"cli"`).
        adapter: String,
    },
    /// Kernel -> Adapter: registration acknowledged.
    Registered {
        /// Registered adapter prefix.
        adapter: String,
    },
    /// Adapter -> Kernel: push an inbound event to the durable inbox.
    Event {
        /// Event payload.
        event: Event,
    },
    /// Kernel -> Adapter: event durably spooled and queued.
    EventAck {
        /// Event ID that was persisted.
        id: String,
        /// Whether durable persistence succeeded.
        ok: bool,
        /// Optional error if spooling failed.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        error: Option<String>,
    },
    /// Kernel -> Adapter: invoke an adapter RPC.
    Req {
        /// Correlation ID echoed back in [`BusFrame::Res`].
        id: u64,
        /// Operation payload.
        #[serde(flatten)]
        op: AdapterOp,
    },
    /// Adapter -> Kernel (or Kernel -> Ctl): RPC response.
    Res(RpcResponse),
    /// Ctl -> Kernel: one-shot control command.
    Ctl(CtlOp),
}

/// Serialize one frame as a single newline-terminated JSON line.
///
/// # Errors
///
/// Returns an error if serialization fails.
pub fn encode_frame(frame: &BusFrame) -> Result<String> {
    let mut line = serde_json::to_string(frame)?;
    line.push('\n');
    Ok(line)
}

/// Parse one JSONL frame line.
///
/// # Errors
///
/// Returns an error if the line is not valid JSON matching [`BusFrame`].
pub fn decode_frame(line: &str) -> Result<BusFrame> {
    Ok(serde_json::from_str(line.trim())?)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn address_validation_enforces_namespace_and_scope() {
        let dm = Address::try_new("slack:dm:D123").expect("valid slack dm");
        assert_eq!(dm.adapter(), "slack");
        assert_eq!(dm.scope(), "dm:D123");
        assert!(!dm.is_system());

        let sys = Address::system("boot");
        assert_eq!(sys.as_str(), "system:boot");
        assert!(sys.is_system());

        for bad in [
            "",
            "slack",
            "slack:",
            ":scope",
            "Slack:dm:D1",
            "bad space:x",
        ] {
            assert!(
                Address::try_new(bad).is_err(),
                "expected invalid address: {bad:?}"
            );
        }
    }

    #[test]
    fn bus_frames_round_trip_as_single_lines() {
        let event = Event {
            id: "evt-1".into(),
            addr: Address::try_new("slack:dm:D1").expect("valid"),
            kind: EventKind::Message,
            sender: "derek".into(),
            text: "hello\nworld".into(),
            ts_ms: 1_700_000_000_000,
            from_bot: false,
            ambient: false,
            addressed_to_other: false,
        };
        let frames = vec![
            BusFrame::Register {
                adapter: "slack".into(),
            },
            BusFrame::Registered {
                adapter: "slack".into(),
            },
            BusFrame::Event {
                event: event.clone(),
            },
            BusFrame::EventAck {
                id: "evt-1".into(),
                ok: true,
                error: None,
            },
            BusFrame::Req {
                id: 7,
                op: AdapterOp::Send {
                    addr: event.addr.clone(),
                    text: "hi".into(),
                    reply_to_bot: false,
                },
            },
            BusFrame::Res(RpcResponse::ok(7, serde_json::json!({"ts": "123.456"}))),
            BusFrame::Ctl(CtlOp::Reload),
        ];
        for frame in frames {
            let line = encode_frame(&frame).expect("encode");
            assert_eq!(line.matches('\n').count(), 1, "frame must be single line");
            let decoded = decode_frame(&line).expect("decode");
            assert_eq!(decoded, frame);
        }
    }
}
