# Agent (v2 — Microkernel)

> A minimalist, self-modifiable personal agent harness in synchronous Rust.
> Clean separation between the **Comms Bus** (human/world side), a **zero-tool Mind Kernel**, and **Layer 0 rollback supervision**.

[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)
[![Rust](https://img.shields.io/badge/rust-2021-orange.svg)](https://www.rust-lang.org)

## Design Philosophy

Start from a simple thought experiment: *suppose the underlying model is fully trusted and capable—what is the smallest harness that gives it full control of the computer, clean human communication, and safe self-modification?*

1. **Zero-tool kernel (`Option B`):** The kernel defines no custom LLM tool protocol—no `AGENT_TOOL_CALL` parsers, no retry heuristics, no outbound markup sanitizers. Its entire engine seam is one function: `run_turn(session_id, prompt) -> (session_id, reply)`. Each CLI preset runs with full native shell/file access; persistent/watchable work uses `tmux` directly.
2. **Symmetric Comms Bus (`run/agent.sock`):** Platform adapters (`slack`, `cli`, or any external script speaking newline-delimited JSON) connect over a local Unix domain socket. The core kernel never imports a single Slack type.
3. **Safe self-modification (`agent boot`):** A tiny immutable Layer 0 watchdog supervises `bin/current kernel`. Because adapters run out-of-process and events spool durably to `state/inbox/`, the agent can edit its own code, build, and run `agent ctl promote <new-bin>` without dropping Slack messages—and if the new binary crashes or misses `run/ready`, Layer 0 automatically reverts to `bin/previous` and injects the crash stderr straight into the agent's inbox.

## Supported Engines

| Engine (`AGENT_ENGINE`) | Mode | Notes |
| --- | --- | --- |
| `agy` | `--dangerously-skip-permissions` | JSON one-shot, `--conversation` resume |
| `claude` | `--dangerously-skip-permissions` (`--allowedTools` under `root`, or `AGENT_CLAUDE_PERMISSION_MODE`) | JSON one-shot, `--resume` |
| `codex` | `--dangerously-bypass-approvals-and-sandbox` | JSONL stream, `exec resume` |
| `pi` | `--approve` (native tools enabled) | JSONL stream, `--session` resume |
| `kimi` | Headless `-p` (native tools enabled) | `stream-json`, `-S` resume |
| `grok` | `--always-approve` | JSON one-shot, `--resume` |
| `muse` | `--yolo` | JSONL stream, `--session-id` resume |
| `command` | Pluggable `AGENT_COMMAND` | Prompt on stdin; stdout plain text or `{"response","session_id"}` |

## Quick Start

```sh
cargo build --release
./target/release/agent selftest       # offline smoke test -> SELFTEST_OK
./target/release/agent detect         # installed CLI engines (JSON)
```

### Local Interactive Trial (No Slack Required)

Terminal 1 — start Layer 0 watchdog + mock (or real) kernel:
```sh
AGENT_ROOT=/tmp/my-agent ./target/release/agent boot --mock
```

Terminal 2 — connect the interactive CLI Comms adapter:
```sh
AGENT_ROOT=/tmp/my-agent ./target/release/agent adapter cli
```

Terminal 3 — inspect status, schedule a wake-up, or inject an event:
```sh
AGENT_ROOT=/tmp/my-agent ./target/release/agent ctl status
AGENT_ROOT=/tmp/my-agent ./target/release/agent ctl wake 10 "Check the build" --addr cli:local
```

### Production with Slack

Run `agent boot` (kernel supervisor) and `agent adapter slack` as sibling services (see `agent.service` and `agent-slack.service`). Because the Slack adapter runs in its own process with a reconnect buffer, reloading or upgrading the kernel keeps the Slack Socket Mode connection alive and drops zero messages.

## Self-Modification Workflow

From its native shell or tmux pane, the agent has `AGENT_ROOT`, `AGENT_SOCK`, `AGENT_ADDR`, and `AGENT_BIN` in its environment:

```sh
cargo test && cargo build --release
"$AGENT_BIN" ctl promote ./target/release/agent \
  --addr "$AGENT_ADDR" \
  --note "Upgraded to latest commit; verify status and report back."
```

`promote` runs `<candidate> selftest`, stages an immutable copy in `bin/releases/`, saves `bin/previous`, atomically flips `bin/current`, durably spools the continuation note into `state/inbox/`, and asks the kernel to drain in-flight turns and exit with code `75` (`EXIT_RELOAD`). Layer 0 immediately boots the new binary; if it crashes or fails `run/ready`, Layer 0 reverts to `bin/previous` and wakes the agent with the captured stderr.

## Configuration

Copy `.env.example` to `<AGENT_ROOT>/.env` (real environment variables always take precedence over `.env`).

| Key | Meaning |
| --- | --- |
| `AGENT_ROOT` | Instance directory (defaults to current working directory). |
| `AGENT_ENGINE` | Required in production: `agy`, `claude`, `codex`, `pi`, `kimi`, `grok`, `muse`, or `command`. |
| `AGENT_MODEL`, `AGENT_EFFORT`, `AGENT_SERVICE_TIER` | Optional overrides for the preset defaults. |
| `AGENT_COMMAND` | Shell command executed when `AGENT_ENGINE=command`. |
| `AGENT_CLAUDE_PERMISSION_MODE` | Optional `--permission-mode` override for `claude`. |
| `AGENT_TIMEOUT_MS` | Per-turn timeout in milliseconds (default `300000`). |
| `AGENT_BOOT_READY_TIMEOUT_SECS` | Layer 0 startup `run/ready` timeout (default `15`). |
| `AGENT_BOOT_MIN_UPTIME_SECS` | Early-crash rollback window after `READY` (default `3`). |
| `SLACK_BOT_TOKEN`, `SLACK_APP_TOKEN` | Slack Bot and App-Level Socket Mode tokens (adapter only). |
| `BRIDGE_CHANNEL_ID` | Optional ambient channel ID; reply `SILENCE` posts nothing. |
| `SLACK_BOT_ALLOWLIST` | Optional comma-separated bot user IDs allowed to mention this agent (with one-hop loop guard). |
| `LIVENESS_CHANNEL_ID`, `LIVENESS_LEASE_MINUTES` | Optional scheduled-message dead-man's switch (default `15` min, range `7..=172800`). |

## License

MIT, Copyright (c) 2026 Miombo Inc. See `LICENSE`.
