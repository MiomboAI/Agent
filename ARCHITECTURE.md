# Architecture — Agent v3 File-Spool Microkernel + Plugin Model

Three Rust crates (`serde`, `serde_json`, `signal-hook`), zero async runtime, zero sockets, zero `unsafe`, zero `.unwrap()` in `src/`.

```text
                BACK SIDE — HUMAN / WORLD ("Comms Plugins")
       plugins/comms/slack  │  plugins/comms/cli  │  tmux Hooks  │  Custom
              └─────────────┴──────────┬──────────┴──────────────┘
                                       ▼  (atomic 0600 JSON files)
              state/inbox/*.json  ◄────┴────►  state/outbox/<plugin>/*.json
                                       │
           ┌───────────────────────────▼───────────────────────────┐
           │              agent kernel  (The Mind)                 │
           │  • serial per Address / parallel across Addresses     │
           │  • lock-free one-file-per-timer state/timers/         │
           │  • L0 memory.md + identity.md + system.md bootstrap   │
           │  • L2 verbatim append-only state/memory/events.jsonl  │
           │  • executes plugins/engines/<name>/run (0 LLM tools)  │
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
| `src/store.rs` | `Address`, `Event`, `Outbound`, `Layout`, atomic `0600`/`0700` I/O, atomic symlink swap, `.env` loader, `InboxSpool`, `OutboxSpool`, `ThreadStore`, lock-free `TimerStore`, L2 `EventLog`, and plugin discovery. |
| `src/engine.rs` | Universal `PluginEngine` (stdin prompt → stdout JSON or plain text, capped pipes, timeout) + `MockEngine`. |
| `src/kernel.rs` | Inbox & timer polling loop, per-address FIFO workers, L0 `memory.md` + identity/system bootstrap, empty-reply single retry, L2 verbatim logging, outbox delivery, `run/reload` graceful drain (`EXIT_RELOAD = 75`). |
| `src/boot.rs` | Layer 0 watchdog: `bin/current` ↔ `bin/previous`, `run/ready` PID check, automatic rollback + stderr report into `state/inbox/`. |
| `src/ctl.rs` | Direct spool control (`status`, `wake`, `timers`, `cancel-timer`, `event`, `reload`, `promote`) and generic passthrough dispatch to `plugins/comms/<name>/ctl` and any standalone tool plugin `plugins/<name>/ctl` (`memory`, `workers`, etc.). |
| `src/main.rs` | Multicall CLI: `boot`, `kernel`, `plugin`, `plugins`, `ctl`, `selftest`. |

## On-Disk Layout

```text
<AGENT_ROOT>/
├── .env
├── identity.md                # Persona (read fresh per new Address)
├── system.md                  # Optional editable operating manual
├── memory.md                  # Optional L0 hot cache (agent-owned, cites L2 seq IDs)
├── plugins/                   # Optional instance-local plugins (override bundled plugins)
├── bin/
│   ├── current -> releases/...
│   ├── previous -> releases/...
│   └── releases/
├── run/
│   ├── ready                  # {"pid", "started_ms"} written by kernel on boot
│   └── reload                 # Trigger file written by `agent ctl reload`
└── state/
    ├── inbox/                 # Inbound Event JSON files (removed only after turn completes)
    ├── outbox/<plugin>/       # Outbound reply JSON files (removed by comms plugin after send)
    ├── threads/               # One JSON file per Address (<fnv1a64>.json)
    ├── timers/                # Lock-free one-file-per-timer (<fire_at_ms>-<id>.json)
    ├── memory/
    │   ├── events.jsonl       # L2 lossless immutable verbatim event log ($0 ingest)
    │   └── index.sqlite       # L1 deterministic rebuildable SQLite FTS5 index
    ├── workers/
    │   └── <name>/            # Parallel multi-CLI tmux worker state (meta.json, prompt.txt, result.json, output.log)
    └── last-promote.json      # Rollback notification target
```
