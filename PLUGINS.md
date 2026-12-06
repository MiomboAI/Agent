# Plugin Model

Agent uses a language-agnostic executable plugin model. Plugins can be written in **Python** (the built-in default using stdlib only), **Node**, **Bash**, **Go**, or **Rust**.

## Discovery Order

Plugins are resolved in priority order (first match wins):
1. `$AGENT_PLUGINS_DIR` (if set)
2. `$AGENT_ROOT/plugins` (instance-local plugins — lets an agent create or customize plugins without touching the core repo)
3. `<binary-dir>/plugins` and `<repo-root>/plugins` (bundled defaults)

Run `agent plugins` to inspect all discovered plugins and their `plugin.json` manifests.

---

## 1. Engine Plugins (`plugins/engines/<name>/`)

```text
plugins/engines/my-llm/
├── plugin.json    # {"name": "my-llm", "kind": "engine", "runtime": "python3", ...}
└── run            # chmod +x executable
```

**Contract:**
- **Input:** Complete prompt on **stdin**.
- **Environment:** `AGENT_WORKDIR`, `AGENT_ROOT`, `AGENT_ADDR`, `AGENT_BIN`, plus `AGENT_SESSION_ID` (when resuming an existing thread), and optional user config (`AGENT_MODEL`, `AGENT_EFFORT`, `AGENT_SERVICE_TIER`).
- **Output (stdout):** Either a JSON object:
  ```json
  {"response": "Hello!", "session_id": "sess-123", "served_model": "my-model"}
  ```
  or plain text (preserved verbatim as `response`, keeping the prior `session_id`).
- **Exit status:** `0` on success; non-zero on failure (stderr is logged and reported).

Use `plugins/lib/agent_plugin.py` (`read_prompt`, `emit_turn`, `run_cli`) for a ~25-line Python plugin, or write a pure-tmux direct-API engine plugin with zero changes to Rust.

---

## 2. Comms Plugins (`plugins/comms/<name>/`)

```text
plugins/comms/telegram/
├── plugin.json    # {"name": "telegram", "kind": "comms", "entrypoints": {"listen": "listen", "ctl": "ctl"}}
├── listen         # chmod +x long-running process (`agent plugin telegram`)
└── ctl            # chmod +x optional CLI (`agent ctl send|read|who|comms telegram ...`)
```

**Contract (`listen`):**
- **Inbound → Kernel:** Atomically write (temp file `0600` + rename) one JSON file into `$AGENT_ROOT/state/inbox/<ts_ms>-<id>.json`:
  ```json
  {
    "id": "tg-123",
    "addr": "telegram:chat:98765",
    "kind": "message",
    "sender": "derek",
    "text": "Status?",
    "ts_ms": 1796516400000
  }
  ```
- **Kernel → Outbound:** Poll `$AGENT_ROOT/state/outbox/<name>/*.json`, deliver each message (`{"id", "addr", "text", "ts_ms", "reply_to_bot"}`), and unlink the file after successful delivery.
- Because both spools live durably on disk, `listen` stays connected to its external platform across kernel restarts and self-modification reloads with zero lost messages.

**Contract (`ctl`, optional):**
- Supports `send <addr> <text...>`, `read <addr> [--limit N] [--cursor C]`, `who`, or any custom subcommands via `agent ctl comms <name> ...`.
- Talks directly to the platform API—never tunneling through the kernel.

---

## 3. Standalone Tool Plugins (`plugins/<name>/ctl` and optional `listen`)

Any executable `plugins/<name>/ctl` with a `plugin.json` manifest is automatically discovered by `agent plugins` and dispatched by `agent ctl <name> <args...>` via Unix `exec` with zero Rust changes. If a tool plugin also ships an executable `listen`, `agent plugin <name>` runs it as a long-lived daemon. Four tool plugins ship built in:

### Memory Plugin (`plugins/memory/ctl`)

Invoked by `agent ctl memory <subcommand>`:
- `search <fts5-query> [--addr A] [--limit N]` — BM25-ranked FTS5 snippets with `seq` pointers (per-token quoting fallback for punctuated queries; WAL concurrency-safe)
- `read [--from <seq> --to <seq> | <seq> [to]] [--addr A]` — verbatim turn window
- `sessions [--limit N] [--since ISO]` — conversation summary table
- `sql "<SELECT ...>"` — read-only SQLite query over `events` and `events_fts`
- `describe` / `rebuild` — schema summary and streaming O(1)-RAM index rebuild from immutable `state/memory/events.jsonl`

### Zero-`tmux` Multi-Day Workers Plugin (`plugins/workers/ctl`)

`AGENT_ENGINE` only fixes the front-end coordinator brain. `agent ctl workers` runs any mix of coding CLIs (`agy`, `claude`, `codex`, `grok`, `kimi`, `muse`, `pi`), non-interactive `shell` commands, or interactive `pty` sessions detached in per-agent isolated POSIX process groups under `$AGENT_ROOT/state/workers/` (zero `tmux` dependency, works on Linux & macOS, unlimited runtime by default):

- `spawn <engine|shell|pty> <prompt-or-cmd...> [--name X] [--cwd DIR] [--model M] [--effort E] [--session ID] [--resume WORKER] [--addr A] [--heartbeat SECS] [--idle-alert SECS] [--timeout SECS] [--no-notify]`
- `run <engine|shell> <prompt-or-cmd...> [--cwd DIR] [--model M] [--effort E] [--session ID]` — synchronous one-shot sub-call
- `list [--running | --blocked | --done]` — fast O(N) summary `counts` (`running`, `blocked`, `idle`, `completed`, `failed`, `killed`) + per-worker state, `elapsed_secs`, `idle_secs`, and `last_activity`
- `peek <name> [--lines N] [--raw]` — live ANSI-cleaned screen / streamed JSONL progress tail
- `read <name>` — full `meta.json` + verbatim `result.json`
- `send <name> [text...] [--no-enter] [--key enter|ctrl-c|ctrl-d|esc|tab|up|down]` — send input/keystrokes directly into a blocked interactive `pty` worker
- `update <msg...>` / `ask <question...>` / `answer <name> <qid> <text...>` — two-way worker ↔ coordinator milestone updates and blocking Q&A
- `kill <name>` — stop a worker's process group cleanly without spurious inbox alerts

### Skills & MCP Capabilities Plugin (`plugins/capabilities/ctl`)

Keeps front-end prompts lean (zero 15k-token skill dumps, zero idle MCP RAM) while making every installed skill and MCP server visible, verifiable, and callable across all 7 CLIs:

- `skills [query]` / `skill <name>` — discover and read `SKILL.md` guides (`$AGENT_ROOT/skills/` first, then standard host skill directories)
- `mcps` — list configured MCP servers across `$AGENT_ROOT/mcp.json` and host CLI configs (secrets strictly redacted to `env_keys` only)
- `verify [server] [--timeout SECS]` — live stdio MCP JSON-RPC 2.0 `initialize` + `tools/list` health check
- `mcp-tools <server>` / `mcp-call <server> <tool> '<json-args>'` — inspect tool schemas and invoke stdio MCP tools directly on demand
- `doctor [--probe]` — full Skills + MCP visibility and health report

### Proactive Heartbeat & Worker Watchdog Plugin (`plugins/heartbeat/`)

Runs either on-demand (`agent ctl heartbeat status|check|pause|resume`) or as a lightweight daemon (`agent plugin heartbeat`) with **zero LLM cost when nothing needs attention**:

- **Diff-gated worker watchdog:** stats `state/workers/*/output.log` on a cheap local tick (`AGENT_HEARTBEAT_TICK_SECS=30`). Healthy progressing workers earn silence; stalled running workers escalate on exponential backoff (`2h → 4h → 8h → silence`, configurable via `AGENT_IDLE_ESCALATION_SECS`); newly `blocked` workers alert immediately.
- **Periodic `HEARTBEAT.md` checklist + quiet hours:** fires every `AGENT_HEARTBEAT_SECS` (default `1800`) to `AGENT_HEARTBEAT_ADDR` (or most recent non-system thread), skipped at 0 tokens if `HEARTBEAT.md` is missing/empty/checked-only, paused, or within `AGENT_QUIET_HOURS=HH:MM-HH:MM`. Signal turns suppress outbound replies whenever the agent replies `NO_UPDATE` or `SILENCE`.

## 4. Per-Engine Model Configuration

Every engine plugin resolves settings in uniform priority order with **zero allowlists** (any model string supported by the underlying CLI passes straight through):
1. `AGENT_MODEL` / `AGENT_EFFORT` / `AGENT_SERVICE_TIER` (front-end `.env` or per-worker `--model` / `--effort`)
2. `<ENGINE>_MODEL` / `<ENGINE>_EFFORT` / `<ENGINE>_SERVICE_TIER` / `<ENGINE>_BIN` / `<ENGINE>_EXTRA_ARGS` (e.g. `PI_MODEL`, `CODEX_MODEL`, `KIMI_MODEL`)
3. `plugins/engines/<name>/plugin.json` defaults (overrideable per-instance under `$AGENT_ROOT/plugins/engines/<name>/plugin.json`)
