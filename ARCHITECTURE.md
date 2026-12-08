# Architecture — Agent v3 File-Spool Microkernel + Plugin Model

Four Rust crates (`serde`, `serde_json`, `signal-hook`, `ureq` sync TLS), zero async runtime, zero sockets, zero `unsafe`, zero `.unwrap()` in `src/`.

```text
                BACK SIDE — HUMAN / WORLD ("Comms Plugins")
       plugins/comms/slack │ plugins/comms/board │ plugins/comms/sim │ cli │ Custom
              └─────────────┴──────────┬──────────┴─────────────────────┘
                                       ▼  (atomic 0600 JSON files)
              state/inbox/*.json  ◄────┴────►  state/outbox/<plugin>/*.json
                                       │
           ┌───────────────────────────▼───────────────────────────┐
           │              agent kernel  (The Mind)                 │
           │  • adaptive poll (2ms active -> 20ms idle, 0% CPU)    │
           │  • serial per Address / parallel across Addresses     │
           │  • lock-free one-file-per-timer state/timers/         │
           │  • L0 memory.md + identity.md + system.md bootstrap   │
           │  • L2 verbatim append-only state/memory/events.jsonl  │
           │  • native Rust API engine OR plugins/engines/<e>/run  │
           └──────────────┬─────────────────────────┬──────────────┘
                          │ supervised by           │ queried by agent
           ┌──────────────▼──────────┐   ┌──────────▼────────────────────┐
           │ agent boot (Layer 0)    │   │ plugins/memory/ctl (L1 Index) │
           │ • bin/current/previous  │   │ • SQLite FTS5 + read-only SQL │
           │ • run/ready handshake   │   │ • search / read / sessions    │
           │ • rollback -> inbox/    │   │ • rebuildable from events.jsonl│
           └─────────────────────────┘   └───────────────────────────────┘
```

## Rust Core Modules (`src/`)

| Module | Role |
| --- | --- |
| `src/error.rs` | Single typed crate `Error` (`Display + std::error::Error + Send + Sync + 'static`). |
| `src/store/` | Modular file-spool & persistence layer (`mod.rs`: `Address`, `Event`, `Outbound`, `Layout`; `fs.rs`: atomic `0600`/`0700` I/O, atomic symlink swap, `.env` loader; `plugins.rs`: plugin discovery; `spools.rs`: `InboxSpool`, `OutboxSpool`, `ThreadStore`, lock-free `TimerStore`, L2 `EventLog`). |
| `src/engine.rs` | Universal `PluginEngine` (stdin prompt → stdout JSON or plain text, capped pipes, timeout), `MockEngine`, and `resolve_engine` dispatch. |
| `src/api_engine/` | Modular native in-process Rust direct-API engine (`mod.rs`: config, keep-alive TLS warmup, `Engine` impl; `wire.rs`: OpenAI & Anthropic SSE/JSON codecs, premature-EOF detection, turn-scoped `reasoning_content`, inclusive/exclusive cache math; `session.rs`: bounded LRU `SessionStore`, per-step atomic checkpoints, crash repair, 70% low-water-mark trimming + archival; `tools.rs`: effect-classified parallel `read`/`edit`/`write`/`bash`, true-tail 32 MiB file spooling, cancel-aware process-group kill, in-process `agent ctl`; `turn.rs`: unified step loop, `TurnGovernor`, graceful budget wrap-up, opt-in summarising compaction, compact step meter). |
| `src/kernel.rs` | Adaptive-poll inbox & timer loop (`2ms` active → `20ms` idle, skipping already-queued files), per-address FIFO workers, throttled progressive streaming (`stream_id` / `partial`), live-reloading `identity.md` + `memory.md` + `skills/` index bootstrap, revision-safe thread persistence, L2 verbatim logging, outbox delivery, `run/reload` graceful drain (`EXIT_RELOAD = 75`). |
| `src/boot.rs` | Layer 0 watchdog: `bin/current` ↔ `bin/previous`, `run/ready` PID check, automatic rollback + stderr report into `state/inbox/`. |
| `src/ctl.rs` | Direct spool control (`status`, `sessions`, `session`, `check`, `wake`, `timers`, `cancel-timer`, `event`, `reload`, `promote`) and zero-wrapper Unix `exec` passthrough to `plugins/comms/<name>/ctl` and any standalone tool plugin `plugins/<name>/ctl` (`memory`, `workers`, `capabilities`, `heartbeat`, etc.). |
| `src/main.rs` | Multicall CLI: `boot`, `kernel`, `plugin`, `plugins`, `ctl`, `selftest`. |

## On-Disk Layout

```text
<AGENT_ROOT>/
├── .env
├── identity.md                # Persona (read fresh per new Address)
├── system.md                  # Optional editable operating manual
├── memory.md                  # Optional L0 hot cache (agent-owned, cites L2 seq IDs)
├── HEARTBEAT.md               # Optional proactive checklist for `agent plugin heartbeat`
├── board.json                 # Optional multi-agent board URI, channels & local trust (owners/leads/peers)
├── skills/                    # Optional instance-local SKILL.md guides
├── mcp.json / .mcp.json       # Optional instance-local MCP server manifest
├── plugins/                   # Optional instance-local plugins (override bundled plugins)
├── bin/
│   ├── current -> releases/...
│   ├── previous -> releases/...
│   └── releases/
├── run/
│   ├── bin/agent              # PATH shim ensuring bare `agent` always resolves to this binary
│   ├── ready                  # {"pid", "started_ms", "runtime", ...} written by kernel on boot
│   ├── active.json            # Live snapshot of currently in-flight turns across all addresses
│   └── reload                 # Trigger file written by `agent ctl reload`
└── state/
    ├── inbox/                 # Inbound Event JSON files (removed only after turn completes)
    ├── outbox/<plugin>/       # Outbound reply JSON files (removed by comms plugin after send)
    ├── threads/               # One JSON file per Address (<fnv1a64>.json)
    ├── sessions/              # Direct-API session histories (`state/sessions/<id>.json`, mode 0600)
    ├── timers/                # Lock-free one-file-per-timer (<fire_at_ms>-<id>.json; one-shot or --every recurring)
    ├── heartbeat/             # Watchdog state (`state.json`: worker idle trackers, pause flag, last checklist)
    ├── sim/                   # Inspectable Slack-equivalent simulator workspace (`agent plugin sim`)
    ├── memory/
    │   ├── events.jsonl       # L2 lossless immutable verbatim event log ($0 ingest, O(1) tail seek)
    │   └── index.sqlite       # L1 deterministic rebuildable SQLite FTS5 index (WAL, streaming sync)
    ├── workers/
    │   └── <name>/            # Zero-tmux POSIX & PTY worker state (meta.json, output.log, result.json, in/)
    └── last-promote.json      # Rollback notification target
```
