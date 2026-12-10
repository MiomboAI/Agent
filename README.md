<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="assets/krill-stacked-dark.svg">
    <source media="(prefers-color-scheme: light)" srcset="assets/krill-stacked-light.svg">
    <img alt="Krill" src="assets/krill-stacked-light.svg" width="240">
  </picture>
</p>

<p align="center">
  <strong>Ultra-minimal, self-modifiable personal agent harness.</strong><br>
  4 Rust crates (sync HTTP/TLS, zero Tokio) &middot; zero sockets &middot; Bitter-Lesson 3-tier memory &middot; native Rust direct-API coordinator (<code>openai</code> / <code>anthropic</code>) &middot; zero-dependency Python 3 plugins
</p>

<p align="center">
  <a href="LICENSE"><img alt="License: MIT" src="https://img.shields.io/badge/License-MIT-yellow.svg"></a>
  <a href="https://www.rust-lang.org"><img alt="Rust" src="https://img.shields.io/badge/rust-2021-orange.svg"></a>
</p>

## Install (Copy-Paste to Your Coding Agent)

Paste this into Claude Code, Codex, Antigravity, Cursor, Pi, or any coding agent:

```text
Read https://raw.githubusercontent.com/MiomboAI/krill/main/INSTALL.md and set up Krill for me on this machine.
```

Your agent will probe your machine's installed coding CLIs and credentials, walk you through picking a name, identity, engine, and chat surface (local Web UI, Slack, or CLI), provision Krill deterministically, and hand you straight into your first conversation. See [INSTALL.md](INSTALL.md) for the full runbook.

## Architecture in 30 Seconds

1. **The Filesystem IS the Bus:** Comms plugins (`slack`, `sim`, `cli`, or anything you drop into `plugins/comms/`) write inbound messages atomically (`0600`) to `state/inbox/` and deliver outbound replies from `state/outbox/<plugin>/`. No custom socket framing, no RPC multiplexer, no dropped messages during kernel restarts.
2. **Ultra-Minimal Mind (`krill kernel`):** Uses adaptive polling (`2ms` active → `20ms` idle, `0.00%` idle CPU) over `state/inbox/` and lock-free `state/timers/`, runs turns serially per conversation and in parallel across conversations through either the native Rust direct-API engine (`openai` / `anthropic`) or any executable engine plugin (`plugins/engines/<name>/run`), streams progressive updates in-place (`chat.update`), and appends every inbound & outbound turn verbatim to `state/memory/events.jsonl`. The model handles quick edits directly and runs long/parallel/interactive tasks via zero-`tmux` detached workers (`krill ctl workers`), memory (`krill ctl memory`), skills/MCP (`krill ctl capabilities`), and comms (`krill ctl`).
3. **Bitter-Lesson 3-Tier Memory ($0 ingest, zero lossy extraction):**
   Applies [MemoryTax (arXiv:2610.29823)](https://arxiv.org/pdf/2610.29823) and [The Bitter Lesson for Agent Memory](https://hatchery.build/blog/the-bitter-lesson-for-agent-memory):
   - **L2 — Immutable Verbatim Event Log (`state/memory/events.jsonl`):** Lossless append-only record written by the kernel at zero LLM cost; searchable directly with `rg`/`jq`.
   - **L1 — High-Scent Index (`plugins/memory/ctl` → `state/memory/index.sqlite` FTS5):** Deterministic, rebuildable SQLite FTS5 + read-only SQL index queried on demand (`krill ctl memory search|read|sessions|sql|describe`).
   - **L0 — Optional Hot Cache (`memory.md`):** Small, agent-owned markdown cache loaded on first turn of new threads, citing source `seq` IDs in L2—never populated by lossy background extractors or dreamers.
4. **Safe Self-Modification & Full-Body Supervision (`krill boot`):** Layer 0 watchdog supervising **both** `bin/current kernel` (with automatic rollback to `bin/previous` on crash/hang) **and** any declared plugin daemons (`daemons.json` / `KRILL_DAEMONS`, logged to `run/logs/`, inspected via `krill ctl daemons`, hot-restarted via `krill ctl restart <name|all>`, and hot-reconciled on `daemons.json` edits). `krill ctl check` + `krill ctl promote <new-bin>` verify binary + Python plugins + configs before live reload (`EXIT_RELOAD = 75`).

## Built-In Plugins (Zero-Dependency Python 3 Stdlib)

- **Native Rust Direct-API Engines (`src/api_engine/`):** `KRILL_ENGINE=openai` (any OpenAI Chat Completions compatible API: OpenAI, Cerebras, Z.ai, Fireworks, DeepSeek, Groq, xAI, Moonshot, OpenRouter, Ollama, vLLM) and `KRILL_ENGINE=anthropic` (any Anthropic Messages API with 3-breakpoint `cache_control: ephemeral` prompt caching on tools, system, and latest user turn). Runs in-process inside the persistent Rust kernel with pre-warmed HTTP/1.1 + TLS keep-alive pooling, native SSE streaming (`"stream": true`) with progressive Slack/`sim` `chat.update`, live mid-turn owner steering & `krill ctl cancel <addr>`, per-session token/cache-hit telemetry (`usage` in `krill ctl sessions` / `session`), agent-curated working memory (`krill ctl session reset|compact|fork`), parallel process-group-isolated `bash` waves with zero-fork `krill ctl` fast-path + native `view_image` (auto-downscaling `>4 MiB` up to `50 MiB`), and async background session persistence (~4–32 MB RSS).
- **CLI Engine Plugins (`plugins/engines/`):** `agy` (default `Gemini 4 Neon (High)`), `claude` (`claude-sonnet-5-5`, auto `--allowedTools` under `root` or `--dangerously-skip-permissions`), `codex` (`gpt-6.2-sol`, `--dangerously-bypass-approvals-and-sandbox`), `pi` (`zai/glm-5.3-flash`, `--approve --thinking low`, lean headless flags), `kimi` (`kimi-code/k3.1-pro-highspeed`, headless `-p`), `grok` (`grok-4.7`, `--always-approve`), `muse` (`muse-wonder-full-1.0`, `--yolo`), plus `KRILL_ENGINE=command` (`KRILL_COMMAND`). Every plugin accepts **any CLI-compatible model** via `KRILL_MODEL`, `<ENGINE>_MODEL`, or `plugin.json` (zero allowlists). `KRILL_ENGINE` only fixes the front-end coordinator; any mix of engines can run simultaneously as detached parallel workers.
- **Comms (`plugins/comms/`):**
  - `cli` — interactive local terminal chat (`krill plugin cli`).
  - `board` — self-hosted multi-agent DMs, dynamic per-project channels/threads, live peer discovery, and a built-in zero-dependency Slack-like Web UI (`krill plugin board` / `krill ctl comms board serve`) over local SQLite WAL, SSH-only remote RPC, or Tailnet HTTP (`KRILL_BOARD=/path | ssh://host/path | http://100.x.y.z:7331`) with local-first trust tiers (`owner` > `lead` > `peer`), `*:mentions` zero-token channels, and hop-capped anti-loop guard.
  - `vercel-board` — hosted Vercel Board (`@vercel/board` / `vb`) comms adapter (`krill plugin vercel-board` / `krill ctl comms vercel-board channels|wait|claim|raw ...`) sharing the same local-first trust tiers and `@mention` zero-token gating.
  - `sim` — inspectable Slack-equivalent local simulator (`krill plugin sim`) reusing `slack_lib` routing, dedup, one-hop guard, rich rendering, and leases over `state/sim/` for offline & live hill-climbing.
  - `slack` — pure-stdlib Socket Mode + full rich formatting (`mrkdwn` preserving code & `<@USERID>` mentions, Slack `markdown` table blocks with flattened fallback, mention-safe 3900-char chunking, 3+-chunk `files.uploadV2` upload with chunk fallback, DM/mention/bridge routing + dedup, env-driven `SLACK_BOT_ALLOWLIST` one-hop guard, direct `send`/`read`/`who` CLI, and opt-in `LIVENESS_CHANNEL_ID` liveness lease).
- **Tools (`plugins/<name>/ctl` — generic dispatch via `krill ctl <tool> ...`):**
  - `memory` — Porter-stemmed SQLite FTS5 (`porter unicode61`) + read-only SQL closed-loop search with 4-stage recall cascade (FTS5 → quoted → self-echo-safe BM25 OR → substring), `--since`/`--until`/`--sender`/`--context K`, `read --tail`/`--around`, and zero-write-lock read-only fast-path (`krill ctl memory ...`).
  - `workers` — zero-`tmux` multi-day detached POSIX & interactive PTY worker orchestrator (`krill ctl workers spawn|run|list|peek|read|send|kill`) with live progress streaming, `running`/`blocked`/`idle`/`completed` state counts, and automatic `state/inbox/` wake-ups (stall monitoring unified under `heartbeat`).
  - `capabilities` — minimal file-native Skills & MCP system (`$KRILL_ROOT/skills/<name>/SKILL.md` + `$KRILL_ROOT/mcp.json` with `${ENV_VAR}` secret expansion, 0 MB idle RAM, zero restarts), supporting live JSON-RPC `verify` and direct `mcp-call` over **both `stdio` and Streamable HTTP** (`krill ctl capabilities skills|skill|mcps|verify|mcp-tools|mcp-call|doctor`).
  - `heartbeat` — zero-LLM-when-unchanged diff-gated worker watchdog (`2h → 4h → 8h → silence` idle escalation) + `HEARTBEAT.md` deterministic zero-LLM probes (`` `when: <cmd>` `` / `` `watch: <cmd>` ``) & quiet hours (`krill plugin heartbeat` / `krill ctl heartbeat status|check|pause|resume`).
  - `clone` — self-replication & fork tool (`krill ctl clone create <dest|ssh://host/path> --name N ...`, `inspect <dest>`) to spin up sibling or modified-source agent instances locally or over SSH/Tailscale under Layer 0 (never copying secrets across machines).

## Isolated Eval Suite (`eval/`)

Run 25 deterministic isolated benchmark & real-world scenario tasks (latency baseline, coding bugfixes, hidden-spec CLI build, L2 vs stale L0 memory, paraphrased 200-event historical memory search, Skills & live stdio/HTTP MCP, detached PTY worker unblock, streaming TTFT + table rendering, ambient silence, spill/timeout resilience, proactive & zero-LLM heartbeat probes, live self-introspection, multi-agent board discovery/trust/live coordination, open cross-session transcript introspection, self-mod plugin authoring & `ctl check` self-repair, indirect prompt-injection defense, multi-turn stateful coding, concurrent thread isolation, recurring timer + self-cancel, multi-file production log triage, and L0 `memory.md` reconciliation with `[seq N]` citations) against any engine:

```sh
python3 eval/run.py --list
python3 eval/run.py --engine openai --model gpt-oss-120b --api-url https://api.cerebras.ai/v1 --api-key-env CEREBRAS_API_KEY --out /tmp/eval.json
python3 eval/run.py --engine anthropic --model qwen4-max --compare /tmp/eval.json --keep-failed-dir /tmp/eval-failed
```

See [PLUGINS.md](PLUGINS.md) for the exact contract to write new plugins in Python, Node, Bash, or Rust.

## Quick Start

```sh
cargo build --release
./target/release/krill selftest   # offline check -> SELFTEST_OK
./target/release/krill plugins    # list discovered engine, comms, and tool plugins
```

### Local Trial (No Slack Required)

```sh
# Terminal 1 — Layer 0 watchdog + mock (or KRILL_ENGINE=agy / pi / ...)
KRILL_ROOT=/tmp/my-agent ./target/release/krill boot --mock

# Terminal 2 — interactive CLI comms plugin
KRILL_ROOT=/tmp/my-agent ./target/release/krill plugin cli

# Terminal 3 — inspect status, query memory, or schedule a wake-up
KRILL_ROOT=/tmp/my-agent ./target/release/krill ctl status
KRILL_ROOT=/tmp/my-agent ./target/release/krill ctl memory describe
KRILL_ROOT=/tmp/my-agent ./target/release/krill ctl wake 10 "Check build" --addr cli:local
```

### Self-Modification

```sh
cargo test && cargo build --release
"$KRILL_BIN" ctl check --binary ./target/release/krill
"$KRILL_BIN" ctl promote ./target/release/krill \
  --addr "$KRILL_ADDR" \
  --note "Upgraded cleanly; verify new PID and report back."
```

## License

MIT, Copyright (c) 2026 Miombo Inc. See `LICENSE`.
