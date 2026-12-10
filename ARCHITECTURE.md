# Architecture — Krill File-Spool Microkernel + Plugin Model

Five direct Rust crates (`serde`, `serde_json`, `signal-hook`, `ureq` sync TLS, `libc`), zero async runtime, file-spool IPC between kernel and plugins (no local IPC sockets), and minimal audited OS FFI in `src/store/os.rs`.

```text
                BACK SIDE — HUMAN / WORLD ("Comms Plugins")
       plugins/comms/slack │ plugins/comms/board │ plugins/comms/sim │ cli │ Custom
              └─────────────┴──────────┬──────────┴─────────────────────┘
                                       ▼  (atomic 0600 JSON files)
              state/inbox/*.json  ◄────┴────►  state/outbox/<plugin>/*.json
                                       │
           ┌───────────────────────────▼───────────────────────────┐
           │              krill kernel  (The Mind)                 │
           │  • OS DirWatcher (inotify/kqueue, 0.00% idle CPU)     │
           │  • serial per Address / parallel across Addresses     │
           │  • lock-free one-file-per-timer state/timers/         │
           │  • L0 memory.md + identity.md + system.md bootstrap   │
           │  • L2 verbatim append-only state/memory/events.jsonl  │
           │  • native Rust API engine OR plugins/engines/<e>/run  │
           └──────────────┬─────────────────────────┬──────────────┘
                          │ supervised by           │ queried by agent
           ┌──────────────▼──────────┐   ┌──────────▼────────────────────┐
           │ krill boot (Layer 0)    │   │ plugins/memory/ctl (L1 Index) │
           │ • bin/current/previous  │   │ • SQLite FTS5 + read-only SQL │
           │ • run/ready handshake   │   │ • search / read / sessions    │
           │ • rollback -> inbox/    │   │ • rebuildable from events.jsonl│
           └─────────────────────────┘   └───────────────────────────────┘
```

## Rust Core Modules (`src/`)

| Module | Role |
| --- | --- |
| `src/error.rs` | Single typed crate `Error` + `ErrorKind` (`Io`, `Json`, `InvalidInput`, `Cancelled`, `Timeout`, `RateLimited`, `Other`). |
| `src/store/` | Modular file-spool & persistence layer (`mod.rs`: `Address`, `Event`, `Outbound`, `Layout`; `fs.rs`: atomic `0600`/`0700` I/O, compact JSON, atomic symlink swap, `.env` parser; `os.rs`: audited POSIX `is_pid_alive`, `signal_pid`, `signal_pgid`, and `DirWatcher` (`inotify`/`kqueue`); `plugins.rs`: traversal-safe plugin discovery; `spools.rs`: `InboxSpool` with corrupt quarantine, `OutboxSpool`, `ThreadStore`, lock-free atomic-claim `TimerStore`, L2 `EventLog`). |
| `src/engine.rs` | Universal `PluginEngine` (stdin prompt → stdout JSON or plain text, O(1) `VecDeque` ring buffer, direct `signal_pgid` timeout/cancel), `MockEngine`, and `resolve_engine` dispatch. |
| `src/api_engine/` | Minimalist modular native Rust direct-API engine (`mod.rs`: config, 16-conn keep-alive TLS pool + background warmup, `Engine` impl; `wire.rs`: pure OpenAI & Anthropic SSE/JSON codecs, bounded WHATWG SSE reader with `[DONE]` keep-alive drain, Anthropic `thinking`/`redacted_thinking`, `ToolMode`, inclusive/exclusive cache math; `session.rs`: byte-capped LRU `SessionStore`, compact atomic checkpoints, crash repair, layered 70% low-water-mark compaction/trimming + archival; `tools.rs`: bounded parallel `bash`/`view_image` waves, separate UTF-8 true-tail 32 MiB stdout/stderr spooling, `SIGTERM`→`SIGKILL` process-group kill, in-process `krill ctl`; `turn.rs`: straight-line step loop, `TurnGovernor`, tiered multi-image vision recovery, `MaxTokens` continuation, graceful budget wrap-up). |
| `src/kernel/` | Modular event-driven kernel (`mod.rs`: `DirWatcher`-backed inbox & timer loop with bounded turn concurrency; `prompt.rs`: mtime-fingerprinted `PromptCache`, `identity.md` + `memory.md` + `skills/` + MCP bootstrap; `reply.rs`: silence normalization & rate-limit classification; `usage.rs`: token/cost aggregation; `worker.rs`: per-address FIFO turns, durable live steering, throttled progressive streaming, revision-safe thread persistence, L2 verbatim logging). |
| `src/boot/` | Modular Layer 0 watchdog (`mod.rs`: `bin/current` ↔ `bin/previous`, `pending_verify` rollback gate, `run/ready` PID check, automatic rollback + stderr report into `state/inbox/`; `daemons.rs`: supervised plugin daemon lifecycle with parallel shutdown & resilient `daemons.json` reconciliation). |
| `src/ctl/` | Modular control surface (`mod.rs`: dispatch; `ops.rs`: `wake`, `timers`, `cancel-timer`, `event`, `reload`, `promote`, `check`; `introspect.rs`: `status`, `sessions`, `session` with backward chunk log tail & direct `ThreadStore` lookup) plus zero-wrapper Unix `exec` passthrough to `plugins/comms/<name>/ctl` and tool plugins `plugins/<name>/ctl`. |
| `src/main.rs` | Multicall CLI: `boot`, `kernel`, `turn`, `plugin`, `plugins`, `ctl`, `selftest`. |

## On-Disk Layout

```text
<KRILL_ROOT>/
├── .env
├── identity.md                # Persona (read fresh per new Address)
├── system.md                  # Optional editable operating manual
├── memory.md                  # Optional L0 hot cache (agent-owned, cites L2 seq IDs)
├── HEARTBEAT.md               # Optional proactive checklist for `krill plugin heartbeat`
├── board.json                 # Optional multi-agent board URI, channels & local trust (owners/leads/peers)
├── skills/                    # Optional instance-local SKILL.md guides
├── mcp.json / .mcp.json       # Optional instance-local MCP server manifest
├── plugins/                   # Optional instance-local plugins (override bundled plugins)
├── bin/
│   ├── current -> releases/...
│   ├── previous -> releases/...
│   └── releases/
├── run/
│   ├── bin/krill              # PATH shim ensuring bare `krill` always resolves to this binary
│   ├── ready                  # {"pid", "started_ms", "runtime", ...} written by kernel on boot
│   ├── active.json            # Live snapshot of currently in-flight turns across all addresses
│   └── reload                 # Trigger file written by `krill ctl reload`
└── state/
    ├── inbox/                 # Inbound Event JSON files (removed only after turn completes)
    ├── outbox/<plugin>/       # Outbound reply JSON files (removed by comms plugin after send)
    ├── threads/               # One JSON file per Address (<fnv1a64>.json)
    ├── sessions/              # Direct-API session histories (`state/sessions/<id>.json`, mode 0600)
    ├── timers/                # Lock-free one-file-per-timer (<fire_at_ms>-<id>.json; one-shot or --every recurring)
    ├── heartbeat/             # Watchdog state (`state.json`: worker idle trackers, pause flag, last checklist)
    ├── sim/                   # Inspectable Slack-equivalent simulator workspace (`krill plugin sim`)
    ├── memory/
    │   ├── events.jsonl       # L2 lossless immutable verbatim event log ($0 ingest, O(1) tail seek)
    │   └── index.sqlite       # L1 deterministic rebuildable SQLite FTS5 index (WAL, streaming sync)
    ├── workers/
    │   └── <name>/            # Zero-tmux POSIX & PTY worker state (meta.json, output.log, result.json, in/)
    └── last-promote.json      # Rollback notification target
```
