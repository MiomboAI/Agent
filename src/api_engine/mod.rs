//! Native Rust direct-API engine for OpenAI-compatible and Anthropic-compatible endpoints.
//!
//! Minimalist modular layout:
//! - `wire`: Pure OpenAI Chat Completions & Anthropic Messages codecs (SSE & JSON), single-source
//!   tool schemas, and exact inclusive/exclusive token-usage accounting
//! - `session`: Single-owner `SessionStore`, bounded LRU cache, per-step atomic checkpoints, crash
//!   repair for unpaired tool calls, and 70% low-water-mark trimming with `.archive.jsonl` archival
//! - `tools`: Effect-classified parallel tool waves (`bash`, `view_image`), true-tail
//!   file output spooling (up to 32 MiB), cancel-aware process-group execution, and in-process `ctl`
//! - `turn`: Unified straight-line step loop (`call model -> run waves -> checkpoint`),
//!   `TurnGovernor` (deadlines, steps, lossless steering, cancel), and graceful wrap-up on limits

mod session;
mod tools;
mod turn;
mod wire;

use crate::engine::{Engine, TurnRequest, TurnResult};
use crate::error::{Error, Result};
use crate::store::{next_id, sanitize_endpoint_url, Layout};
use serde_json::{json, Value};
use session::SessionStore;
use std::fmt;
use std::sync::atomic::AtomicBool;
use std::thread;
use std::time::{Duration, Instant};
use turn::{run_unified_turn, TurnRuntime};
use wire::push_user_message;

const DEFAULT_OPENAI_BASE: &str = "https://api.openai.com/v1";
const DEFAULT_ANTHROPIC_BASE: &str = "https://api.anthropic.com/v1";
const DEFAULT_ANTHROPIC_MODEL: &str = "claude-sonnet-5-5";
/// Default completion token cap for Anthropic Messages API (which requires `max_tokens`).
/// Sized at 32,768 because adaptive thinking tokens share the `max_tokens` output ceiling;
/// endpoints with a lower cap automatically fall back to `FALLBACK_ANTHROPIC_MAX_TOKENS` on 400/422.
pub(super) const DEFAULT_ANTHROPIC_MAX_TOKENS: u32 = 32_768;
pub(super) const FALLBACK_ANTHROPIC_MAX_TOKENS: u32 = 16_384;
const DEFAULT_MAX_TOOL_STEPS: usize = 120;
/// Default stored session history character budget (~100k tokens at ~4 chars/token).
const DEFAULT_MAX_HISTORY_CHARS: usize = 400_000;
/// Minimum allowed `KRILL_MAX_HISTORY_CHARS` floor so multi-turn context stays coherent.
pub(super) const MIN_MAX_HISTORY_CHARS: usize = 4_000;
const DEFAULT_HTTP_TIMEOUT_MS: u64 = 120_000;
const DEFAULT_TURN_TIMEOUT_SECS: u64 = 900;

/// Supported direct wire protocols.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ApiProtocol {
    /// OpenAI Chat Completions compatible (`/chat/completions` — OpenAI, Z.ai, Cerebras,
    /// Fireworks, DeepSeek, Groq, xAI, Moonshot, OpenRouter, Ollama, vLLM, etc.).
    OpenAi,
    /// Anthropic Messages compatible (`/v1/messages` — Anthropic, Z.ai Anthropic, Qwen, proxies).
    Anthropic,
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
    /// Optional maximum completion tokens per API call (`None` omits `max_tokens` on OpenAI so
    /// providers use the model's native output ceiling; Anthropic always requires a value and
    /// defaults to 16,384).
    pub max_tokens: Option<u32>,
    /// Maximum tool-call loop iterations per user turn before graceful wrap-up.
    pub max_tool_steps: usize,
    /// Maximum stored history character budget per session before 70% low-water-mark trimming.
    pub max_history_chars: usize,
    /// Per-request HTTP read timeout.
    pub http_timeout: Duration,
    /// Wall-clock deadline for one complete user turn (also bounds `bash` `timeout_secs`).
    pub turn_timeout: Duration,
    /// Instance layout (used for `state/sessions/` and the in-process `krill ctl` fast-path).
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
            .field("turn_timeout", &self.turn_timeout)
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
            max_tokens: match protocol {
                ApiProtocol::OpenAi => None,
                ApiProtocol::Anthropic => Some(DEFAULT_ANTHROPIC_MAX_TOKENS),
            },
            max_tool_steps: DEFAULT_MAX_TOOL_STEPS,
            max_history_chars: DEFAULT_MAX_HISTORY_CHARS,
            http_timeout: Duration::from_millis(DEFAULT_HTTP_TIMEOUT_MS),
            turn_timeout: Duration::from_secs(DEFAULT_TURN_TIMEOUT_SECS),
            layout,
        }
    }

    /// Load configuration for `protocol` from process environment variables.
    ///
    /// # Errors
    ///
    /// Returns an error if the API key or required model is missing.
    pub fn from_env(layout: &Layout, protocol: ApiProtocol) -> Result<Self> {
        Self::from_env_with_scope(layout, protocol, false)
    }

    /// Load optional 1-hop fallback configuration for `protocol` using `KRILL_FALLBACK_*` keys
    /// (falling back to provider-standard `OPENAI_*` / `ANTHROPIC_*` env vars when unset).
    ///
    /// # Errors
    ///
    /// Returns an error if the API key or required model is missing.
    pub fn from_fallback_env(layout: &Layout, protocol: ApiProtocol) -> Result<Self> {
        Self::from_env_with_scope(layout, protocol, true)
    }

    fn from_env_with_scope(layout: &Layout, protocol: ApiProtocol, fallback: bool) -> Result<Self> {
        let (base_url, api_key, model) = match (protocol, fallback) {
            (ApiProtocol::OpenAi, false) => {
                let base = env_first(&["KRILL_API_URL", "OPENAI_BASE_URL"])
                    .unwrap_or_else(|| DEFAULT_OPENAI_BASE.to_string());
                let key = env_first(&["KRILL_API_KEY", "OPENAI_API_KEY"]).ok_or_else(|| {
                    Error::msg("KRILL_ENGINE=openai requires KRILL_API_KEY or OPENAI_API_KEY")
                })?;
                let model = env_first(&["KRILL_MODEL", "OPENAI_MODEL"]).ok_or_else(|| {
                    Error::msg("KRILL_ENGINE=openai requires KRILL_MODEL or OPENAI_MODEL")
                })?;
                (base, key, model)
            }
            (ApiProtocol::Anthropic, false) => {
                let base = env_first(&["KRILL_API_URL", "ANTHROPIC_BASE_URL"])
                    .unwrap_or_else(|| DEFAULT_ANTHROPIC_BASE.to_string());
                let key = env_first(&["KRILL_API_KEY", "ANTHROPIC_API_KEY"]).ok_or_else(|| {
                    Error::msg("KRILL_ENGINE=anthropic requires KRILL_API_KEY or ANTHROPIC_API_KEY")
                })?;
                let model = env_first(&["KRILL_MODEL", "ANTHROPIC_MODEL"])
                    .unwrap_or_else(|| DEFAULT_ANTHROPIC_MODEL.to_string());
                (base, key, model)
            }
            (ApiProtocol::OpenAi, true) => {
                let base = env_first(&["KRILL_FALLBACK_API_URL", "OPENAI_BASE_URL"])
                    .unwrap_or_else(|| DEFAULT_OPENAI_BASE.to_string());
                let key = env_first(&["KRILL_FALLBACK_API_KEY", "OPENAI_API_KEY"]).ok_or_else(
                    || {
                        Error::msg(
                            "KRILL_FALLBACK_ENGINE=openai requires KRILL_FALLBACK_API_KEY or OPENAI_API_KEY",
                        )
                    },
                )?;
                let model =
                    env_first(&["KRILL_FALLBACK_MODEL", "OPENAI_MODEL"]).ok_or_else(|| {
                        Error::msg(
                            "KRILL_FALLBACK_ENGINE=openai requires KRILL_FALLBACK_MODEL or OPENAI_MODEL",
                        )
                    })?;
                (base, key, model)
            }
            (ApiProtocol::Anthropic, true) => {
                let base = env_first(&["KRILL_FALLBACK_API_URL", "ANTHROPIC_BASE_URL"])
                    .unwrap_or_else(|| DEFAULT_ANTHROPIC_BASE.to_string());
                let key = env_first(&["KRILL_FALLBACK_API_KEY", "ANTHROPIC_API_KEY"]).ok_or_else(
                    || {
                        Error::msg(
                            "KRILL_FALLBACK_ENGINE=anthropic requires KRILL_FALLBACK_API_KEY or ANTHROPIC_API_KEY",
                        )
                    },
                )?;
                let model = env_first(&["KRILL_FALLBACK_MODEL", "ANTHROPIC_MODEL"])
                    .unwrap_or_else(|| DEFAULT_ANTHROPIC_MODEL.to_string());
                (base, key, model)
            }
        };

        let effort = if fallback {
            env_first(&["KRILL_FALLBACK_EFFORT"])
        } else {
            env_first(&["KRILL_EFFORT", "KRILL_REASONING_EFFORT"])
        };
        let max_tokens = match env_first(&["KRILL_MAX_TOKENS"]).as_deref() {
            Some(v)
                if v.eq_ignore_ascii_case("auto") || v.eq_ignore_ascii_case("none") || v == "0" =>
            {
                match protocol {
                    ApiProtocol::OpenAi => None,
                    ApiProtocol::Anthropic => Some(DEFAULT_ANTHROPIC_MAX_TOKENS),
                }
            }
            Some(v) => v.parse::<u32>().ok().filter(|&n| n > 0).or(match protocol {
                ApiProtocol::OpenAi => None,
                ApiProtocol::Anthropic => Some(DEFAULT_ANTHROPIC_MAX_TOKENS),
            }),
            None => match protocol {
                ApiProtocol::OpenAi => None,
                ApiProtocol::Anthropic => Some(DEFAULT_ANTHROPIC_MAX_TOKENS),
            },
        };
        let max_tool_steps = env_first(&["KRILL_MAX_TOOL_STEPS"])
            .and_then(|v| v.parse::<usize>().ok())
            .filter(|&v| v > 0)
            .unwrap_or(DEFAULT_MAX_TOOL_STEPS);
        let max_history_chars = env_first(&["KRILL_MAX_HISTORY_CHARS"])
            .and_then(|v| v.parse::<usize>().ok())
            .filter(|&v| v >= MIN_MAX_HISTORY_CHARS)
            .unwrap_or(DEFAULT_MAX_HISTORY_CHARS);
        let http_timeout_ms = env_first(&["KRILL_HTTP_TIMEOUT_MS"])
            .and_then(|v| v.parse::<u64>().ok())
            .filter(|&v| v > 0)
            .unwrap_or(DEFAULT_HTTP_TIMEOUT_MS);
        let turn_timeout_secs = env_first(&["KRILL_TURN_TIMEOUT_SECS"])
            .and_then(|v| v.parse::<u64>().ok())
            .filter(|&v| v > 0)
            .or_else(|| {
                env_first(&["KRILL_TIMEOUT_MS"])
                    .and_then(|v| v.parse::<u64>().ok())
                    .filter(|&ms| ms >= 1_000)
                    .map(|ms| ms / 1_000)
            })
            .unwrap_or(DEFAULT_TURN_TIMEOUT_SECS);

        Ok(Self {
            protocol,
            base_url,
            api_key,
            model,
            effort,
            max_tokens,
            max_tool_steps,
            max_history_chars,
            http_timeout: Duration::from_millis(http_timeout_ms),
            turn_timeout: Duration::from_secs(turn_timeout_secs),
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
    send_active_reasoning: AtomicBool,
    vision_supported: AtomicBool,
    use_max_completion_tokens: AtomicBool,
    effort_supported: AtomicBool,
    adaptive_thinking_supported: AtomicBool,
    anthropic_max_tokens_fallback: AtomicBool,
    tool_choice_none_supported: AtomicBool,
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
            .max_idle_connections_per_host(16)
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
            send_active_reasoning: AtomicBool::new(true),
            vision_supported: AtomicBool::new(true),
            use_max_completion_tokens: AtomicBool::new(false),
            effort_supported: AtomicBool::new(true),
            adaptive_thinking_supported: AtomicBool::new(true),
            anthropic_max_tokens_fallback: AtomicBool::new(false),
            tool_choice_none_supported: AtomicBool::new(true),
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

    /// Construct a 1-hop fallback direct-API engine from `KRILL_FALLBACK_*` environment variables.
    ///
    /// # Errors
    ///
    /// Returns an error if required fallback environment variables are missing.
    pub fn from_fallback_env(layout: &Layout, protocol: ApiProtocol) -> Result<Self> {
        Ok(Self::new(ApiConfig::from_fallback_env(layout, protocol)?))
    }
}

fn turn_env_override<'a>(env: &'a [(String, String)], key: &str) -> Option<&'a str> {
    env.iter()
        .rev()
        .find(|(k, _)| k == key)
        .map(|(_, v)| v.trim())
}

impl Engine for ApiEngine {
    fn run_turn(&self, req: &TurnRequest<'_>) -> Result<TurnResult> {
        self.store.prune_stale_spools();
        let ephemeral = turn_env_override(req.env, "KRILL_EPHEMERAL_SESSION")
            .is_some_and(|v| matches!(v.to_ascii_lowercase().as_str(), "1" | "true" | "yes"));
        let model_override = turn_env_override(req.env, "KRILL_MODEL").filter(|v| !v.is_empty());
        let effort_override = turn_env_override(req.env, "KRILL_EFFORT");
        let effective_cfg = if model_override.is_some() || effort_override.is_some() {
            let mut cfg = self.cfg.clone();
            if let Some(m) = model_override {
                cfg.model = m.to_string();
            }
            if let Some(ef) = effort_override {
                cfg.effort = if ef.is_empty()
                    || ef.eq_ignore_ascii_case("none")
                    || ef.eq_ignore_ascii_case("off")
                {
                    None
                } else {
                    Some(ef.to_string())
                };
            }
            Some(cfg)
        } else {
            None
        };
        let turn_cfg = effective_cfg.as_ref().unwrap_or(&self.cfg);

        let session_id = req
            .session_id
            .map(str::to_string)
            .unwrap_or_else(|| next_id("api"));
        let (mut session, repaired) = self.store.load(&session_id, turn_cfg.protocol);

        if let Some(sys) = req.system {
            if !sys.trim().is_empty() {
                session.system = Some(sys.to_string());
            }
        }
        if repaired > 0 {
            push_user_message(
                turn_cfg.protocol,
                &mut session.messages,
                &format!(
                    "[harness] repaired {repaired} unpaired tool call(s) from an interrupted previous turn"
                ),
            );
        }

        let active_turn_start = session.messages.len();
        push_user_message(turn_cfg.protocol, &mut session.messages, req.prompt);

        let started = Instant::now();
        let rt = TurnRuntime {
            cfg: turn_cfg,
            http: &self.http,
            store: &self.store,
            stream_options_supported: &self.stream_options_supported,
            send_active_reasoning: &self.send_active_reasoning,
            vision_supported: &self.vision_supported,
            use_max_completion_tokens: &self.use_max_completion_tokens,
            effort_supported: &self.effort_supported,
            adaptive_thinking_supported: &self.adaptive_thinking_supported,
            anthropic_max_tokens_fallback: &self.anthropic_max_tokens_fallback,
            tool_choice_none_supported: &self.tool_choice_none_supported,
        };
        let run_res = run_unified_turn(&rt, &session_id, &mut session, active_turn_start, req);
        if ephemeral {
            self.store.delete(&session_id);
        }
        let (response, served_model, turn_stats) = run_res?;

        if !ephemeral {
            session
                .usage
                .finish_turn(&turn_stats, started.elapsed().as_millis() as u64);
            self.store.save_checkpoint(&session_id, &session);
        }

        Ok(TurnResult {
            response,
            session_id: (!ephemeral).then_some(session_id),
            served_model: served_model.or_else(|| Some(turn_cfg.model.clone())),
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
            "api_url": sanitize_endpoint_url(&self.cfg.endpoint_url()),
            "max_tokens": self.cfg.max_tokens,
            "max_tool_steps": self.cfg.max_tool_steps,
            "turn_timeout_secs": self.cfg.turn_timeout.as_secs(),
            "max_history_chars": self.cfg.max_history_chars,
            "tools": ["bash", "view_image"],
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
        TokenAccounting, ToolCall, ToolMode,
    };

    #[test]
    fn pure_ctl_command_parser_accepts_clean_invocations_and_rejects_shell_ops() {
        assert_eq!(
            try_parse_pure_ctl_command("krill ctl status"),
            Some(vec!["status".into()])
        );
        assert_eq!(
            try_parse_pure_ctl_command(r#"krill ctl wake 5 "hello world" --addr sim:dm:D1"#),
            Some(vec![
                "wake".into(),
                "5".into(),
                "hello world".into(),
                "--addr".into(),
                "sim:dm:D1".into(),
            ])
        );
        assert_eq!(
            try_parse_pure_ctl_command("krill ctl capabilities mcp-call srv tool '{\"qty\":7}'"),
            Some(vec![
                "capabilities".into(),
                "mcp-call".into(),
                "srv".into(),
                "tool".into(),
                r#"{"qty":7}"#.into(),
            ])
        );
        for unsafe_cmd in [
            "krill ctl status | jq .pid",
            "krill ctl status && echo ok",
            "krill ctl wake 5 $FOO",
            "krill ctl status; ls",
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

        // 0% cache hit is distinguished from None (no observed tokens).
        let mut zero = SessionUsage::default();
        zero.record_step(StepUsage {
            accounting: TokenAccounting::Inclusive,
            observed: true,
            input_tokens: 500,
            output_tokens: 10,
            cache_read_tokens: 0,
            cache_write_tokens: 0,
            reasoning_tokens: 0,
        });
        assert_eq!(zero.cache_hit_pct, Some(0.0));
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
                tool_mode: ToolMode::Auto,
                include_stream_usage: true,
                active_turn_start: 2,
                send_active_reasoning: false,
                send_images: true,
                use_max_completion_tokens: false,
                send_effort: true,
                send_adaptive_thinking: true,
                max_tokens_override: None,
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
                tool_mode: ToolMode::Auto,
                include_stream_usage: true,
                active_turn_start: 2,
                send_active_reasoning: true,
                send_images: true,
                use_max_completion_tokens: false,
                send_effort: true,
                send_adaptive_thinking: true,
                max_tokens_override: None,
            },
        );
        let wire_turn = body_turn["messages"].as_array().expect("messages");
        // wire_turn[0] is system; wire_turn[2] is old assistant (idx 1 < 2 -> stripped!)
        assert!(wire_turn[2].get("reasoning_content").is_none());
        // wire_turn[4] is active assistant (idx 3 >= 2 -> preserved, and content null -> ""!)
        assert_eq!(wire_turn[4]["reasoning_content"], "active thought");
        assert_eq!(wire_turn[4]["content"], "");
        assert_eq!(body_turn["stream_options"]["include_usage"], true);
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
            json!({ "role": "assistant", "content": [
                { "type": "tool_use", "id": "tu1", "name": "bash", "input": {} },
                { "type": "tool_use", "id": "tu2", "name": "bash", "input": {} }
            ] }),
            json!({ "role": "user", "content": [{ "type": "tool_result", "tool_use_id": "tu2", "content": "ok" }] }),
        ];
        assert_eq!(
            repair_unpaired_tool_calls(&mut ant, ApiProtocol::Anthropic),
            1
        );
        // Must merge into the existing user message instead of inserting consecutive user messages!
        assert_eq!(ant.len(), 3);
        assert_eq!(ant[2]["content"][0]["tool_use_id"], "tu1");
        assert_eq!(ant[2]["content"][1]["tool_use_id"], "tu2");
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

        let trim_ant = trim_history_low_water(&mut msgs, 200, ApiProtocol::Anthropic);
        assert_eq!(trim_ant.dropped_messages, 4);
        assert!(!trim_ant.pinned_root);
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
        let trim_oa = trim_history_low_water(&mut oa, 1_000, ApiProtocol::OpenAi);
        assert_eq!(trim_oa.dropped_messages, 4);
        assert!(!trim_oa.pinned_root);
        assert_eq!(oa.len(), 2);
        assert_eq!(oa[0]["content"], "u2");

        // Latest tiny turn is never dropped even if it alone exceeds the budget.
        let trim_latest = trim_history_low_water(&mut oa, 10, ApiProtocol::OpenAi);
        assert!(!trim_latest.did_work());
        assert_eq!(oa.len(), 2);

        // Long single turn with big older tool outputs MUST compact older tool outputs first
        // while keeping command trajectory and the last 3 steps intact!
        let mut big_tools = vec![json!({ "role": "user", "content": "ROOT_TASK" })];
        for i in 0..5 {
            big_tools.push(json!({
                "role": "assistant",
                "content": "",
                "tool_calls": [{ "id": format!("ct{i}") }]
            }));
            big_tools.push(json!({
                "role": "tool",
                "tool_call_id": format!("ct{i}"),
                "content": format!("HEAD_{i}_{}_TAIL_{i}", "M".repeat(3_500)),
            }));
        }
        let trim_cmp = trim_history_low_water(&mut big_tools, 15_000, ApiProtocol::OpenAi);
        assert!(trim_cmp.compacted_outputs >= 2);
        assert_eq!(trim_cmp.dropped_messages, 0);
        assert_eq!(big_tools.len(), 11);
        assert!(big_tools[2]["content"]
            .as_str()
            .unwrap()
            .contains("HEAD_0_"));
        assert!(big_tools[2]["content"]
            .as_str()
            .unwrap()
            .contains("_TAIL_0"));
        assert!(big_tools[2]["content"]
            .as_str()
            .unwrap()
            .contains("compacted"));

        // Long single turn with many small steps MUST keep messages[0] pinned
        // and trim oldest complete assistant+tool step groups down to 70% low-water mark!
        let mut long_single = vec![json!({ "role": "user", "content": "ROOT_TASK_PROMPT" })];
        for i in 0..6 {
            long_single.push(json!({
                "role": "assistant",
                "content": "",
                "tool_calls": [{ "id": format!("c{i}") }]
            }));
            long_single.push(json!({
                "role": "tool",
                "tool_call_id": format!("c{i}"),
                "content": "Z".repeat(800),
            }));
        }
        long_single.push(json!({
            "role": "user",
            "content": "[harness] 2 tool step(s) left before wrap-up"
        }));
        let trim_single = trim_history_low_water(&mut long_single, 2_500, ApiProtocol::OpenAi);
        assert!(trim_single.pinned_root);
        assert!(trim_single.dropped_messages > 0);
        assert_eq!(long_single[0]["content"], "ROOT_TASK_PROMPT");
        assert_eq!(long_single[1]["role"], "assistant");
        assert!(long_single.len() >= 5);
    }

    #[test]
    fn bash_tool_honest_timeout_clamping_brace_expansion_and_process_group_kill() {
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
            on_progress: None,
            poll_interrupt: None,
        };
        let cancel = AtomicBool::new(false);
        let ctx = ToolContext {
            turn_deadline: Instant::now() + Duration::from_secs(120),
            cancelled: &cancel,
            vision_supported: true,
        };
        let call = |name: &str, input: Value| ToolCall {
            id: "t".into(),
            name: name.into(),
            raw_arguments: input.to_string(),
            input,
            parse_error: None,
        };

        // Non-positive timeout is refused honestly without executing.
        let refused = execute_one_tool(
            &call("bash", json!({"command": "echo nope", "timeout_secs": 0})),
            &req,
            &layout,
            &ctx,
        )
        .text;
        assert!(refused.contains("positive integer"), "got {refused}");
        assert!(!refused.contains("nope"), "command should not have run");

        // Large positive timeout clamps cleanly to remaining turn budget instead of refusing.
        let clamped_ok = execute_one_tool(
            &call(
                "bash",
                json!({"command": "echo {alpha,beta}", "timeout_secs": 9999}),
            ),
            &req,
            &layout,
            &ctx,
        )
        .text;
        assert!(clamped_ok.contains("exit_code: 0"), "got {clamped_ok}");
        assert!(
            clamped_ok.contains("alpha beta"),
            "expected bash brace expansion, got {clamped_ok}"
        );

        // Process-group kill: `sleep 5` with timeout_secs=1 must finish in <1.8s.
        let t0 = Instant::now();
        let b = execute_one_tool(
            &call("bash", json!({"command": "sleep 5", "timeout_secs": 1})),
            &req,
            &layout,
            &ctx,
        )
        .text;
        let dt = t0.elapsed();
        assert!(b.contains("exit_code: 124"), "got {b}");
        assert!(
            dt < Duration::from_millis(1800),
            "process-group timeout hung waiting for grandchild: {dt:?}"
        );

        let _ = fs::remove_dir_all(&dir);
    }
}
