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

## 3. Standalone Tool Plugins (`plugins/<name>/ctl`)

Any executable `plugins/<name>/ctl` with a `plugin.json` manifest is automatically discovered by `agent plugins` and dispatched by `agent ctl <name> <args...>` with zero Rust changes. Two tool plugins ship built in:

### Memory Plugin (`plugins/memory/ctl`)

Invoked by `agent ctl memory <subcommand>`:
- `search <fts5-query> [--addr A] [--limit N]` — BM25-ranked FTS5 snippets with `seq` pointers
- `read --from <seq> --to <seq> [--addr A]` — verbatim turn window
- `sessions [--limit N] [--since ISO]` — conversation summary table
- `sql "<SELECT ...>"` — read-only SQLite query over `events` and `events_fts`
- `describe` / `rebuild` — schema summary and full index rebuild from immutable `state/memory/events.jsonl`

### Multi-CLI `tmux` Workers Plugin (`plugins/workers/ctl`)

`AGENT_ENGINE` only fixes the front-end coordinator brain. `agent ctl workers` lets the agent spin up any number of coding CLIs (`agy`, `claude`, `codex`, `grok`, `kimi`, `muse`, `pi`, or custom engines) simultaneously in parallel detached `tmux` sessions, reusing `plugins/engines/<name>/run` with front-end model env scrubbing (`AGENT_MODEL` / `AGENT_EFFORT` never leak into heterogeneous workers):

- `spawn <engine> <prompt...> [--name X] [--cwd DIR] [--model M] [--effort E] [--session ID] [--resume WORKER] [--addr A] [--no-notify] [--timeout SECS]` — starts `<engine>` in a detached `tmux` session (`w-<root6>-<name>`), streams live stderr to the pane and `state/workers/<name>/output.log`, writes structured JSON to `result.json`, and drops a wake-up signal into `state/inbox/` when finished
- `run <engine> <prompt...> [--cwd DIR] [--model M] [--effort E] [--session ID]` — synchronous one-shot sub-call to any engine plugin
- `list [--running]` — list all workers with live `tmux` status and available engines
- `peek <name> [--lines N]` — capture live `tmux` pane output (or log tail after exit)
- `read <name>` — inspect full `meta.json` + verbatim `result.json`
- `kill <name>` — stop a running worker's `tmux` session cleanly without spurious alerts
