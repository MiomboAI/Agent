//! Native Rust direct-API engine for OpenAI-compatible and Anthropic-compatible endpoints.
//!
//! Modular architecture:
//! - `wire`: OpenAI Chat Completions & Anthropic Messages codecs, SSE/JSON validation, single-source
//!   tool schemas, turn-scoped `reasoning_content` handling, and exact inclusive/exclusive usage math
//! - `session`: Single-owner `SessionStore`, bounded LRU cache, per-step atomic checkpoints, crash
//!   repair for unpaired tool calls, and 70% low-water-mark trimming with `.archive.jsonl` archival
//! - `tools`: Effect-classified parallel tool execution (`read`, `edit`, `write`, `bash`), true-tail
//!   file output spooling (up to 32 MiB), cancel-aware process-group execution, and in-process `ctl`
//! - `turn`: Unified single step loop, `TurnGovernor` (deadlines, steps, lossless steering, cancel),
//!   graceful wrap-up on budget exhaustion, opt-in summarising compaction, and compact step meter

mod session;
mod tools;
mod turn;
mod wire;

use crate::engine::{Engine, TurnRequest, TurnResult};
use crate::error::{Error, Result};
use crate::store::{next_id, Layout};
use serde_json::{json, Value};
use session::SessionStore;
use std::fmt;
use std::sync::atomic::AtomicBool;
use std::thread;
use std::time::{Duration, Instant};
use tools::{DEFAULT_BASH_TIMEOUT_SECS, DEFAULT_MAX_BASH_TIMEOUT_SECS};
use turn::{run_unified_turn, TurnRuntime};
use wire::encode_user_message;

const DEFAULT_OPENAI_BASE: &str = "https://api.openai.com/v1";
const DEFAULT_ANTHROPIC_BASE: &str = "https://api.anthropic.com/v1";
const DEFAULT_ANTHROPIC_MODEL: &str = "claude-sonnet-5-5";
const DEFAULT_MAX_TOKENS: u32 = 4096;
const DEFAULT_MAX_TOOL_STEPS: usize = 40;
/// Default stored session history character budget (~100k tokens at ~4 chars/token).
const DEFAULT_MAX_HISTORY_CHARS: usize = 400_000;
/// Minimum allowed `AGENT_MAX_HISTORY_CHARS` floor so multi-turn context stays coherent.
const MIN_MAX_HISTORY_CHARS: usize = 4_000;
const DEFAULT_HTTP_TIMEOUT_MS: u64 = 60_000;
const DEFAULT_TURN_TIMEOUT_SECS: u64 = 300;

/// Supported direct wire protocols.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ApiProtocol {
    /// OpenAI Chat Completions compatible (`/chat/completions` — OpenAI, Z.ai, Cerebras,
    /// Fireworks, DeepSeek, Groq, xAI, Moonshot, OpenRouter, Ollama, vLLM, etc.).
    OpenAi,
    /// Anthropic Messages compatible (`/v1/messages` — Anthropic, Z.ai Anthropic, Qwen, proxies).
    Anthropic,
}

/// Strategy used when session history exceeds `max_history_chars`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum CompactionMode {
    /// Trim oldest complete turns down to a 70% low-water mark, archive them, and notify the model.
    #[default]
    Trim,
    /// Summarize older turns via a tool-less model call preserving constraints/rules, falling back
    /// to low-water-mark trimming if summarization fails or does not shrink context.
    Summarize,
}

/// Frequency at which compact harness meter notes are injected into model context.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum MeterMode {
    /// Do not inject meter notes into native tool-loop context.
    Off,
    /// Inject a concise `[harness]` meter only when step, wall-clock, or context budget pressure is high.
    #[default]
    Pressure,
    /// Inject a concise `[harness]` meter after every tool step.
    Step,
}

/// Controls whether captured OpenAI `reasoning_content` is echoed back on subsequent API calls.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum ReasoningMode {
    /// Do not echo `reasoning_content` (preserves cross-turn KV cache and avoids CoT token bloat;
    /// automatically upgrades to [`ReasoningMode::Turn`] on HTTP 400 if a strict endpoint requires it).
    #[default]
    Off,
    /// Echo `reasoning_content` within the active user turn and strip it on completed prior turns.
    Turn,
    /// Echo `reasoning_content` on all assistant messages that contain it.
    Always,
}

/// Static configuration for [`ApiEngine`].
#[derive(Clone)]
pub struct ApiConfig {
    /// Wire protocol (`OpenAi` or `Anthropic`).
    pub protocol: ApiProtocol,
    /// Base URL (e.g. `https://api.openai.com/v1` or `https://api.anthropic.com`) or full endpoint URL.
    pub base_url: String,
    /// Bearer or `x-api-key` credential (never printed in `Debug` output).
    pub api_key: String,
    /// Model identifier passed verbatim to the provider.
    pub model: String,
    /// Optional reasoning effort (`none`, `low`, `medium`, `high`, etc.).
    pub effort: Option<String>,
    /// Maximum completion tokens per API call.
    pub max_tokens: u32,
    /// Maximum tool-call loop iterations per user turn before graceful wrap-up.
    pub max_tool_steps: usize,
    /// Maximum stored history character budget per session before low-water-mark compaction.
    pub max_history_chars: usize,
    /// Optional explicit message-count cap (`AGENT_MAX_HISTORY_MSGS`), disabled by default.
    pub max_history_msgs: Option<usize>,
    /// Per-request HTTP read timeout.
    pub http_timeout: Duration,
    /// Wall-clock deadline for one complete user turn before graceful wrap-up.
    pub turn_timeout: Duration,
    /// Default timeout for `bash` commands when the model omits `timeout_secs`.
    pub default_bash_timeout: Duration,
    /// Maximum allowed `bash` `timeout_secs` (further bounded by remaining turn deadline).
    pub max_bash_timeout: Duration,
    /// Context compaction policy when history exceeds `max_history_chars`.
    pub compaction: CompactionMode,
    /// Whether to append compact `[harness]` meter lines during tool loops.
    pub meter_mode: MeterMode,
    /// Whether to echo captured OpenAI `reasoning_content` back to the provider.
    pub reasoning_mode: ReasoningMode,
    /// Instance layout (used for `state/sessions/` and the in-process `agent ctl` fast-path).
    pub layout: Layout,
}

impl fmt::Debug for ApiConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ApiConfig")
            .field("protocol", &self.protocol)
            .field("base_url", &self.base_url)
            .field("api_key", &"<redacted>")
            .field("model", &self.model)
            .field("effort", &self.effort)
            .field("max_tokens", &self.max_tokens)
            .field("max_tool_steps", &self.max_tool_steps)
            .field("max_history_chars", &self.max_history_chars)
            .field("max_history_msgs", &self.max_history_msgs)
            .field("turn_timeout", &self.turn_timeout)
            .field("default_bash_timeout", &self.default_bash_timeout)
            .field("max_bash_timeout", &self.max_bash_timeout)
            .field("compaction", &self.compaction)
            .field("meter_mode", &self.meter_mode)
            .field("reasoning_mode", &self.reasoning_mode)
            .field("root", &self.layout.root())
            .finish()
    }
}

impl ApiConfig {
    /// Build a minimal configuration with sensible defaults for tests or programmatic use.
    #[must_use]
    pub fn new(
        protocol: ApiProtocol,
        base_url: impl Into<String>,
        api_key: impl Into<String>,
        model: impl Into<String>,
        layout: Layout,
    ) -> Self {
        Self {
            protocol,
            base_url: base_url.into(),
            api_key: api_key.into(),
            model: model.into(),
            effort: None,
            max_tokens: DEFAULT_MAX_TOKENS,
            max_tool_steps: DEFAULT_MAX_TOOL_STEPS,
            max_history_chars: DEFAULT_MAX_HISTORY_CHARS,
            max_history_msgs: None,
            http_timeout: Duration::from_millis(DEFAULT_HTTP_TIMEOUT_MS),
            turn_timeout: Duration::from_secs(DEFAULT_TURN_TIMEOUT_SECS),
            default_bash_timeout: Duration::from_secs(DEFAULT_BASH_TIMEOUT_SECS),
            max_bash_timeout: Duration::from_secs(DEFAULT_MAX_BASH_TIMEOUT_SECS),
            compaction: CompactionMode::Trim,
            meter_mode: MeterMode::Pressure,
            reasoning_mode: ReasoningMode::Off,
            layout,
        }
    }

    /// Load configuration for `protocol` from process environment variables.
    ///
    /// # Errors
    ///
    /// Returns an error if the API key or required model is missing.
    pub fn from_env(layout: &Layout, protocol: ApiProtocol) -> Result<Self> {
        let (base_url, api_key, model) = match protocol {
            ApiProtocol::OpenAi => {
                let base = env_first(&["AGENT_API_URL", "OPENAI_BASE_URL"])
                    .unwrap_or_else(|| DEFAULT_OPENAI_BASE.to_string());
                let key = env_first(&["AGENT_API_KEY", "OPENAI_API_KEY"]).ok_or_else(|| {
                    Error::msg("AGENT_ENGINE=openai requires AGENT_API_KEY or OPENAI_API_KEY")
                })?;
                let model = env_first(&["AGENT_MODEL", "OPENAI_MODEL"]).ok_or_else(|| {
                    Error::msg("AGENT_ENGINE=openai requires AGENT_MODEL or OPENAI_MODEL")
                })?;
                (base, key, model)
            }
            ApiProtocol::Anthropic => {
                let base = env_first(&["AGENT_API_URL", "ANTHROPIC_BASE_URL"])
                    .unwrap_or_else(|| DEFAULT_ANTHROPIC_BASE.to_string());
                let key = env_first(&["AGENT_API_KEY", "ANTHROPIC_API_KEY"]).ok_or_else(|| {
                    Error::msg("AGENT_ENGINE=anthropic requires AGENT_API_KEY or ANTHROPIC_API_KEY")
                })?;
                let model = env_first(&["AGENT_MODEL", "ANTHROPIC_MODEL"])
                    .unwrap_or_else(|| DEFAULT_ANTHROPIC_MODEL.to_string());
                (base, key, model)
            }
        };

        let effort = env_first(&["AGENT_EFFORT", "AGENT_REASONING_EFFORT"]);
        let max_tokens = env_first(&["AGENT_MAX_TOKENS"])
            .and_then(|v| v.parse::<u32>().ok())
            .filter(|&v| v > 0)
            .unwrap_or(DEFAULT_MAX_TOKENS);
        let max_tool_steps = env_first(&["AGENT_MAX_TOOL_STEPS"])
            .and_then(|v| v.parse::<usize>().ok())
            .filter(|&v| v > 0)
            .unwrap_or(DEFAULT_MAX_TOOL_STEPS);
        let max_history_chars = env_first(&["AGENT_MAX_HISTORY_CHARS"])
            .and_then(|v| v.parse::<usize>().ok())
            .filter(|&v| v >= MIN_MAX_HISTORY_CHARS)
            .unwrap_or(DEFAULT_MAX_HISTORY_CHARS);
        let max_history_msgs = env_first(&["AGENT_MAX_HISTORY_MSGS"])
            .and_then(|v| v.parse::<usize>().ok())
            .filter(|&v| v >= 4);
        let http_timeout_ms = env_first(&["AGENT_HTTP_TIMEOUT_MS"])
            .and_then(|v| v.parse::<u64>().ok())
            .filter(|&v| v > 0)
            .unwrap_or(DEFAULT_HTTP_TIMEOUT_MS);
        let turn_timeout_secs = env_first(&["AGENT_TURN_TIMEOUT_SECS"])
            .and_then(|v| v.parse::<u64>().ok())
            .filter(|&v| v > 0)
            .or_else(|| {
                env_first(&["AGENT_TIMEOUT_MS"])
                    .and_then(|v| v.parse::<u64>().ok())
                    .filter(|&ms| ms >= 1_000)
                    .map(|ms| ms / 1_000)
            })
            .unwrap_or(DEFAULT_TURN_TIMEOUT_SECS);
        let default_bash_timeout_secs = env_first(&["AGENT_BASH_TIMEOUT_SECS"])
            .and_then(|v| v.parse::<u64>().ok())
            .filter(|&v| v > 0)
            .unwrap_or(DEFAULT_BASH_TIMEOUT_SECS);
        let max_bash_timeout_secs = env_first(&["AGENT_BASH_MAX_TIMEOUT_SECS"])
            .and_then(|v| v.parse::<u64>().ok())
            .filter(|&v| v > 0)
            .unwrap_or(DEFAULT_MAX_BASH_TIMEOUT_SECS);
        let compaction = match env_first(&["AGENT_COMPACTION"])
            .as_deref()
            .map(str::to_ascii_lowercase)
            .as_deref()
        {
            Some("summarize" | "summarise" | "summary") => CompactionMode::Summarize,
            _ => CompactionMode::Trim,
        };
        let meter_mode = match env_first(&["AGENT_METER"])
            .as_deref()
            .map(str::to_ascii_lowercase)
            .as_deref()
        {
            Some("off" | "none" | "false" | "0") => MeterMode::Off,
            Some("step" | "all" | "always" | "true" | "1") => MeterMode::Step,
            _ => MeterMode::Pressure,
        };
        let reasoning_mode = match env_first(&["AGENT_SEND_REASONING"])
            .as_deref()
            .map(str::to_ascii_lowercase)
            .as_deref()
        {
            Some("turn" | "active") => ReasoningMode::Turn,
            Some("always" | "true" | "1") => ReasoningMode::Always,
            _ => ReasoningMode::Off,
        };

        Ok(Self {
            protocol,
            base_url,
            api_key,
            model,
            effort,
            max_tokens,
            max_tool_steps,
            max_history_chars,
            max_history_msgs,
            http_timeout: Duration::from_millis(http_timeout_ms),
            turn_timeout: Duration::from_secs(turn_timeout_secs),
            default_bash_timeout: Duration::from_secs(default_bash_timeout_secs),
            max_bash_timeout: Duration::from_secs(max_bash_timeout_secs),
            compaction,
            meter_mode,
            reasoning_mode,
            layout: layout.clone(),
        })
    }

    pub(super) fn endpoint_url(&self) -> String {
        let base = self.base_url.trim_end_matches('/');
        match self.protocol {
            ApiProtocol::OpenAi => {
                if base.ends_with("/chat/completions") {
                    base.to_string()
                } else {
                    format!("{base}/chat/completions")
                }
            }
            ApiProtocol::Anthropic => {
                if base.ends_with("/messages") {
                    base.to_string()
                } else if base.ends_with("/v1") {
                    format!("{base}/messages")
                } else {
                    format!("{base}/v1/messages")
                }
            }
        }
    }
}

/// In-process Rust direct-API engine implementing [`Engine`].
pub struct ApiEngine {
    cfg: ApiConfig,
    http: ureq::Agent,
    store: SessionStore,
    stream_options_supported: AtomicBool,
    reasoning_required: AtomicBool,
}

impl fmt::Debug for ApiEngine {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ApiEngine").field("cfg", &self.cfg).finish()
    }
}

impl ApiEngine {
    /// Construct a new direct-API engine with a persistent keep-alive HTTP/TLS agent.
    #[must_use]
    pub fn new(cfg: ApiConfig) -> Self {
        let http = ureq::AgentBuilder::new()
            .timeout_connect(Duration::from_secs(10))
            .timeout_read(cfg.http_timeout)
            .timeout_write(Duration::from_secs(30))
            .build();

        // Pre-warm TCP + TLS connection pool in the background on HTTPS endpoints (never fails boot).
        let warm_url = cfg.endpoint_url();
        if warm_url.starts_with("https://") {
            let warm_agent = http.clone();
            let _ = thread::Builder::new()
                .name("api-tls-warmup".into())
                .spawn(move || {
                    if let Ok(resp) = warm_agent.head(&warm_url).call() {
                        let _ = resp.into_string();
                    }
                });
        }

        let store = SessionStore::new(cfg.layout.sessions_dir());
        Self {
            cfg,
            http,
            store,
            stream_options_supported: AtomicBool::new(true),
            reasoning_required: AtomicBool::new(false),
        }
    }

    /// Construct a direct-API engine from environment variables for `protocol`.
    ///
    /// # Errors
    ///
    /// Returns an error if required environment variables are missing.
    pub fn from_env(layout: &Layout, protocol: ApiProtocol) -> Result<Self> {
        Ok(Self::new(ApiConfig::from_env(layout, protocol)?))
    }
}

impl Engine for ApiEngine {
    fn run_turn(&self, req: &TurnRequest<'_>) -> Result<TurnResult> {
        let session_id = req
            .session_id
            .map(str::to_string)
            .unwrap_or_else(|| next_id("api"));
        let (mut session, repaired) = self.store.load(&session_id, self.cfg.protocol);

        if let Some(sys) = req.system {
            if !sys.trim().is_empty() {
                session.system = Some(sys.to_string());
            }
        }
        if repaired > 0 {
            session.messages.push(encode_user_message(
                self.cfg.protocol,
                &format!(
                    "[harness] repaired {repaired} unpaired tool call(s) from an interrupted previous turn"
                ),
            ));
        }

        let active_turn_start = session.messages.len();
        session
            .messages
            .push(encode_user_message(self.cfg.protocol, req.prompt));

        let started = Instant::now();
        let rt = TurnRuntime {
            cfg: &self.cfg,
            http: &self.http,
            store: &self.store,
            stream_options_supported: &self.stream_options_supported,
            reasoning_required: &self.reasoning_required,
        };
        let (response, served_model, turn_stats) =
            run_unified_turn(&rt, &session_id, &mut session, active_turn_start, req)?;

        session
            .usage
            .finish_turn(&turn_stats, started.elapsed().as_millis() as u64);
        self.store.save_checkpoint(&session_id, &session);

        Ok(TurnResult {
            response,
            session_id: Some(session_id),
            served_model: served_model.or_else(|| Some(self.cfg.model.clone())),
            usage: turn_stats.to_turn_usage_value(),
        })
    }

    fn supports_steer(&self) -> bool {
        true
    }

    fn supports_session_surgery(&self) -> bool {
        true
    }

    fn session_needs_system(&self, session_id: &str) -> bool {
        !self.store.has_system_prompt(session_id)
    }

    fn info(&self) -> Value {
        json!({
            "kind": "api",
            "engine": match self.cfg.protocol {
                ApiProtocol::OpenAi => "openai",
                ApiProtocol::Anthropic => "anthropic",
            },
            "model": self.cfg.model,
            "effort": self.cfg.effort,
            "api_url": self.cfg.endpoint_url(),
            "max_tokens": self.cfg.max_tokens,
            "max_tool_steps": self.cfg.max_tool_steps,
            "turn_timeout_secs": self.cfg.turn_timeout.as_secs(),
            "bash_timeout_secs": self.cfg.default_bash_timeout.as_secs(),
            "bash_max_timeout_secs": self.cfg.max_bash_timeout.as_secs(),
            "max_history_chars": self.cfg.max_history_chars,
            "max_history_msgs": self.cfg.max_history_msgs,
            "compaction": match self.cfg.compaction {
                CompactionMode::Trim => "trim",
                CompactionMode::Summarize => "summarize",
            },
            "meter": match self.cfg.meter_mode {
                MeterMode::Off => "off",
                MeterMode::Pressure => "pressure",
                MeterMode::Step => "step",
            },
            "send_reasoning": match self.cfg.reasoning_mode {
                ReasoningMode::Off => "off",
                ReasoningMode::Turn => "turn",
                ReasoningMode::Always => "always",
            },
            "tools": ["read", "edit", "write", "bash"],
        })
    }
}

fn env_first(keys: &[&str]) -> Option<String> {
    for key in keys {
        if let Ok(val) = std::env::var(key) {
            let trimmed = val.trim();
            if !trimmed.is_empty() {
                return Some(trimmed.to_string());
            }
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;
    use session::{repair_unpaired_tool_calls, trim_history_low_water, SessionUsage};
    use std::fs;
    use std::path::PathBuf;
    use tools::{execute_one_tool, try_parse_pure_ctl_command, ToolContext};
    use wire::{
        build_request_body, with_anthropic_cache_breakpoint, RequestOptions, StepUsage,
        TokenAccounting, ToolCall,
    };

    #[test]
    fn pure_ctl_command_parser_accepts_clean_invocations_and_rejects_shell_ops() {
        assert_eq!(
            try_parse_pure_ctl_command("agent ctl status"),
            Some(vec!["status".into()])
        );
        assert_eq!(
            try_parse_pure_ctl_command(r#"agent ctl wake 5 "hello world" --addr sim:dm:D1"#),
            Some(vec![
                "wake".into(),
                "5".into(),
                "hello world".into(),
                "--addr".into(),
                "sim:dm:D1".into(),
            ])
        );
        assert_eq!(
            try_parse_pure_ctl_command("agent ctl capabilities mcp-call srv tool '{\"qty\":7}'"),
            Some(vec![
                "capabilities".into(),
                "mcp-call".into(),
                "srv".into(),
                "tool".into(),
                r#"{"qty":7}"#.into(),
            ])
        );
        for unsafe_cmd in [
            "agent ctl status | jq .pid",
            "agent ctl status && echo ok",
            "agent ctl wake 5 $FOO",
            "agent ctl status; ls",
            "uname -s",
            "agent status",
        ] {
            assert!(
                try_parse_pure_ctl_command(unsafe_cmd).is_none(),
                "must fall back to sh for {unsafe_cmd:?}"
            );
        }
    }

    #[test]
    fn endpoint_url_handles_bare_versioned_and_full_paths() {
        let mk = |protocol, base_url: &str| {
            ApiConfig::new(
                protocol,
                base_url,
                "k",
                "m",
                Layout::new(PathBuf::from("/tmp/agent-test-endpoint")),
            )
        };
        assert_eq!(
            mk(ApiProtocol::Anthropic, "https://api.anthropic.com").endpoint_url(),
            "https://api.anthropic.com/v1/messages"
        );
        assert_eq!(
            mk(
                ApiProtocol::Anthropic,
                "https://proxy.example/apps/anthropic/"
            )
            .endpoint_url(),
            "https://proxy.example/apps/anthropic/v1/messages"
        );
        assert_eq!(
            mk(ApiProtocol::Anthropic, "https://api.anthropic.com/v1").endpoint_url(),
            "https://api.anthropic.com/v1/messages"
        );
        assert_eq!(
            mk(
                ApiProtocol::Anthropic,
                "https://api.anthropic.com/v1/messages"
            )
            .endpoint_url(),
            "https://api.anthropic.com/v1/messages"
        );
        assert_eq!(
            mk(ApiProtocol::OpenAi, "https://api.cerebras.ai/v1").endpoint_url(),
            "https://api.cerebras.ai/v1/chat/completions"
        );
        assert_eq!(
            mk(
                ApiProtocol::OpenAi,
                "https://api.openai.com/v1/chat/completions"
            )
            .endpoint_url(),
            "https://api.openai.com/v1/chat/completions"
        );
    }

    #[test]
    fn cache_hit_pct_handles_inclusive_openai_and_exclusive_anthropic_accurately() {
        let mut oa = SessionUsage::default();
        oa.record_step(StepUsage {
            accounting: TokenAccounting::Inclusive,
            observed: true,
            input_tokens: 100,
            output_tokens: 20,
            cache_read_tokens: 80,
            cache_write_tokens: 0,
            reasoning_tokens: 5,
        });
        assert_eq!(oa.cache_hit_pct, Some(80.0));
        assert_eq!(oa.last_context_tokens, 100);

        let mut ant = SessionUsage::default();
        ant.record_step(StepUsage {
            accounting: TokenAccounting::Exclusive,
            observed: true,
            input_tokens: 100,
            output_tokens: 20,
            cache_read_tokens: 800,
            cache_write_tokens: 100,
            reasoning_tokens: 0,
        });
        assert_eq!(ant.cache_hit_pct, Some(80.0));
        assert_eq!(ant.last_context_tokens, 1000);
    }

    #[test]
    fn turn_scoped_reasoning_preserves_active_turn_and_strips_prior_turns() {
        let cfg = ApiConfig::new(
            ApiProtocol::OpenAi,
            "https://api.fireworks.ai/inference/v1",
            "k",
            "kimi-k3",
            Layout::new(PathBuf::from("/tmp/agent-test-rc")),
        );
        let msgs = vec![
            json!({ "role": "user", "content": "turn 1" }),
            json!({ "role": "assistant", "content": "done 1", "reasoning_content": "old thought" }),
            json!({ "role": "user", "content": "turn 2" }),
            json!({
                "role": "assistant",
                "content": null,
                "reasoning_content": "active thought",
                "tool_calls": [{ "id": "c1", "type": "function", "function": { "name": "bash", "arguments": "{}" } }]
            }),
            json!({ "role": "tool", "tool_call_id": "c1", "content": "ok" }),
        ];
        let body_off = build_request_body(
            &cfg,
            Some("Sys"),
            &msgs,
            RequestOptions {
                allow_tools: true,
                include_stream_usage: true,
                active_turn_start: 2,
                reasoning_mode: ReasoningMode::Off,
            },
        );
        let wire_off = body_off["messages"].as_array().expect("messages");
        assert!(wire_off[2].get("reasoning_content").is_none());
        assert!(wire_off[4].get("reasoning_content").is_none());
        assert_eq!(wire_off[4]["content"], "");

        let body_turn = build_request_body(
            &cfg,
            Some("Sys"),
            &msgs,
            RequestOptions {
                allow_tools: true,
                include_stream_usage: true,
                active_turn_start: 2,
                reasoning_mode: ReasoningMode::Turn,
            },
        );
        let wire_turn = body_turn["messages"].as_array().expect("messages");
        // wire_turn[0] is system; wire_turn[2] is old assistant (idx 1 < 2 -> stripped!)
        assert!(wire_turn[2].get("reasoning_content").is_none());
        // wire_turn[4] is active assistant (idx 3 >= 2 -> preserved, and content null -> ""!)
        assert_eq!(wire_turn[4]["reasoning_content"], "active thought");
        assert_eq!(wire_turn[4]["content"], "");
        assert_eq!(body_turn["stream_options"]["include_usage"], true);

        let body_all = build_request_body(
            &cfg,
            Some("Sys"),
            &msgs,
            RequestOptions {
                allow_tools: true,
                include_stream_usage: true,
                active_turn_start: 2,
                reasoning_mode: ReasoningMode::Always,
            },
        );
        let wire_all = body_all["messages"].as_array().expect("messages");
        assert_eq!(wire_all[2]["reasoning_content"], "old thought");
        assert_eq!(wire_all[4]["reasoning_content"], "active thought");
    }

    #[test]
    fn repair_unpaired_tool_calls_heals_openai_and_anthropic_crashes() {
        let mut oa = vec![
            json!({ "role": "user", "content": "run" }),
            json!({ "role": "assistant", "content": "", "tool_calls": [{ "id": "c1" }, { "id": "c2" }] }),
            json!({ "role": "tool", "tool_call_id": "c1", "content": "ok" }),
        ];
        assert_eq!(repair_unpaired_tool_calls(&mut oa, ApiProtocol::OpenAi), 1);
        assert_eq!(oa.len(), 4);
        assert_eq!(oa[2]["tool_call_id"], "c2");

        let mut ant = vec![
            json!({ "role": "user", "content": [{ "type": "text", "text": "run" }] }),
            json!({ "role": "assistant", "content": [{ "type": "tool_use", "id": "tu1", "name": "bash", "input": {} }] }),
        ];
        assert_eq!(
            repair_unpaired_tool_calls(&mut ant, ApiProtocol::Anthropic),
            1
        );
        assert_eq!(ant.len(), 3);
        assert_eq!(ant[2]["content"][0]["tool_use_id"], "tu1");
    }

    #[test]
    fn anthropic_cache_breakpoint_and_low_water_trim_preserve_valid_boundaries() {
        let mut msgs = vec![
            json!({ "role": "user", "content": [{ "type": "text", "text": "turn 1" }] }),
            json!({ "role": "assistant", "content": [{ "type": "tool_use", "id": "t1", "name": "bash", "input": { "command": "echo 1" } }] }),
            json!({ "role": "user", "content": [{ "type": "tool_result", "tool_use_id": "t1", "content": "1" }] }),
            json!({ "role": "assistant", "content": [{ "type": "text", "text": "done 1" }] }),
            json!({ "role": "user", "content": [{ "type": "text", "text": "turn 2" }] }),
            json!({ "role": "assistant", "content": [{ "type": "text", "text": "done 2" }] }),
        ];
        let cached = with_anthropic_cache_breakpoint(&msgs);
        assert_eq!(
            cached[4]["content"][0]["cache_control"]["type"],
            "ephemeral"
        );
        assert!(msgs[4]["content"][0].get("cache_control").is_none());

        let (dropped, _) = trim_history_low_water(
            &mut msgs,
            DEFAULT_MAX_HISTORY_CHARS,
            Some(4),
            ApiProtocol::Anthropic,
        );
        assert_eq!(dropped.len(), 4);
        assert_eq!(msgs.len(), 2);
        assert_eq!(msgs[0]["content"][0]["text"], "turn 2");

        let mut oa = vec![
            json!({ "role": "user", "content": "u1" }),
            json!({ "role": "assistant", "content": "", "tool_calls": [{ "id": "c1" }] }),
            json!({ "role": "tool", "tool_call_id": "c1", "content": "x".repeat(5_000) }),
            json!({ "role": "assistant", "content": "a1" }),
            json!({ "role": "user", "content": "u2" }),
            json!({ "role": "assistant", "content": "a2" }),
        ];
        let (dropped_oa, _) = trim_history_low_water(&mut oa, 1_000, None, ApiProtocol::OpenAi);
        assert_eq!(dropped_oa.len(), 4);
        assert_eq!(oa.len(), 2);
        assert_eq!(oa[0]["content"], "u2");

        // Latest turn is never dropped even if it alone exceeds the budget.
        let (dropped_latest, _) = trim_history_low_water(&mut oa, 10, None, ApiProtocol::OpenAi);
        assert!(dropped_latest.is_empty());
        assert_eq!(oa.len(), 2);
    }

    #[test]
    fn native_file_tools_honest_timeout_and_process_group_kill_work_cleanly() {
        use std::os::unix::fs::PermissionsExt;

        let dir = std::env::temp_dir().join(format!(
            "agent-v3-tools-test-{}-{}",
            std::process::id(),
            crate::store::now_ms()
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).expect("mkdir");
        let layout = Layout::new(dir.clone());
        let req = TurnRequest {
            system: None,
            prompt: "",
            session_id: None,
            workdir: &dir,
            env: &[],
            on_delta: None,
            poll_interrupt: None,
        };
        let cancel = AtomicBool::new(false);
        let ctx = ToolContext {
            default_bash_timeout: Duration::from_secs(60),
            max_bash_timeout: Duration::from_secs(120),
            turn_deadline: Instant::now() + Duration::from_secs(120),
            cancelled: &cancel,
        };
        let call = |name: &str, input: Value| ToolCall {
            stream_index: 0,
            id: "t".into(),
            name: name.into(),
            raw_arguments: input.to_string(),
            input,
            parse_error: None,
        };

        let w = execute_one_tool(
            &call(
                "write",
                json!({"path": "sub/run.sh", "content": "#!/bin/sh\necho OLD\n"}),
            ),
            &req,
            &layout,
            &ctx,
        );
        assert!(w.contains("wrote sub/run.sh"), "got {w}");
        let script_path = dir.join("sub/run.sh");
        fs::set_permissions(&script_path, fs::Permissions::from_mode(0o755)).expect("chmod");

        let r = execute_one_tool(
            &call("read", json!({"path": "sub/run.sh"})),
            &req,
            &layout,
            &ctx,
        );
        assert!(r.contains("   2: echo OLD"), "got {r}");

        let e = execute_one_tool(
            &call(
                "edit",
                json!({"path": "sub/run.sh", "old_text": "echo OLD", "new_text": "echo NEW"}),
            ),
            &req,
            &layout,
            &ctx,
        );
        assert!(e.contains("edited sub/run.sh"), "got {e}");
        assert_eq!(
            fs::metadata(&script_path)
                .expect("meta")
                .permissions()
                .mode()
                & 0o777,
            0o755
        );
        assert_eq!(
            fs::read_to_string(&script_path).expect("read"),
            "#!/bin/sh\necho NEW\n"
        );

        // Out-of-range timeout is refused honestly without executing.
        let refused = execute_one_tool(
            &call(
                "bash",
                json!({"command": "echo nope", "timeout_secs": 9999}),
            ),
            &req,
            &layout,
            &ctx,
        );
        assert!(refused.contains("must be between"), "got {refused}");
        assert!(!refused.contains("nope"), "command should not have run");

        // Process-group kill: `sleep 5` with timeout_secs=1 must finish in <1.8s.
        let t0 = Instant::now();
        let b = execute_one_tool(
            &call("bash", json!({"command": "sleep 5", "timeout_secs": 1})),
            &req,
            &layout,
            &ctx,
        );
        let dt = t0.elapsed();
        assert!(b.contains("exit_code: 124"), "got {b}");
        assert!(
            dt < Duration::from_millis(1800),
            "process-group timeout hung waiting for grandchild: {dt:?}"
        );

        let _ = fs::remove_dir_all(&dir);
    }
}
