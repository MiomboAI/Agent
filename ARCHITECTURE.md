# Architecture — Agent v2 Microkernel

One synchronous Rust binary (`agent`), six dependencies (`serde`, `serde_json`, `regex`, `tungstenite`, `ureq`, `signal-hook`), zero async runtime, zero `unsafe`.

```text
                    BACK SIDE — HUMAN / WORLD ("Comms")
          Slack  │  CLI  │  Webhooks  │  tmux Hooks  │  Layer 0 Boot
            └────┴───┬───┴─────┬──────┴──────┬───────┴────────┘
                     ▼         ▼             ▼
             [ Comms Adapters / agent ctl ]  (normalize quirks ↔ JSONL)
                     │
                     ▼   run/agent.sock (newline-delimited JSON BusFrame)
           ┌───────────────────────────────────────────────────┐
           │            agent kernel  (The Mind)               │
           │  • state/inbox/ durable spool (survives reload)   │
           │  • per-Address FIFO queues (parallel across addrs)│
           │  • exact-deadline Condvar timer wheel             │
           │  • identity.md + system.md (read fresh per thread)│
           │  • pluggable Engine::run_turn (0 LLM tools)       │
           └─────────────────────────┬─────────────────────────┘
                                     │ supervised by
           ┌─────────────────────────▼─────────────────────────┐
           │         agent boot  (Layer 0 Watchdog)            │
           │  • bin/current <-> bin/previous atomic symlinks   │
           │  • run/ready PID handshake + early-crash rollback │
           │  • injects crash stderr straight into state/inbox/│
           └───────────────────────────────────────────────────┘
```

## Module Map

| Module | Responsibility |
| --- | --- |
| `src/error.rs` | Single crate error type (`Error`: `Display + std::error::Error + Send + Sync + 'static`). |
| `src/protocol.rs` | Normalized `Address` (`<adapter>:<scope>`), `Event`, `Outbound`, `AdapterOp`, `CtlOp`, `RpcResponse`, and `BusFrame` JSONL codec. |
| `src/store.rs` | `Layout`, atomic `0600`/`0700` persistence, atomic symlink swap, `.env` loader, `InboxSpool`, per-address `ThreadStore`, and `TimerStore`. |
| `src/bus.rs` | `UnixListener` Comms Bus (`run/agent.sock`), bidirectional adapter registry with reconnect wait, synchronous RPC matching, and `send_ctl`. |
| `src/engine.rs` | `Engine` trait, `CommandEngine` pluggable seam, `CliEngine` with seven unrestricted presets (`agy`, `claude`, `codex`, `pi`, `kimi`, `grok`, `muse`), `MockEngine`, and `detect_installed_clis`. |
| `src/kernel.rs` | Zero-tool turn loop: durable inbox recovery, serial-per-address / parallel-across-address workers, empty-reply single retry, exact-deadline timer wheel, graceful drain, `EXIT_RELOAD = 75`. |
| `src/boot.rs` | Layer 0 watchdog: spawns `bin/current kernel`, verifies `run/ready` PID, rolls back to `bin/previous` on boot failure or early crash, and spools crash diagnostics to `state/inbox/`. |
| `src/ctl.rs` | `agent ctl` subcommands (`status`, `send`, `read`, `who`, `wake`, `timers`, `cancel-timer`, `event`, `reload`, `promote`). |
| `src/adapters/cli.rs` | Always-on interactive local terminal adapter (`cli:<scope>`). |
| `src/adapters/slack/` | Self-contained Slack adapter split into `api.rs`, `render.rs`, `lease.rs`, and `runtime.rs` (Socket Mode, routing, env-driven bot allowlist + one-hop guard, mrkdwn/tables/chunks/`files.uploadV2`, reconnect event buffer). |

## Wire Protocol (`run/agent.sock`)

Every message is one newline-terminated JSON object (`BusFrame`):

- **Adapter registration:** `{"type":"register","adapter":"slack"}` → `{"type":"registered","adapter":"slack"}`
- **Inbound event push:** `{"type":"event","event":{...}}` → `{"type":"event_ack","id":"...","ok":true}` (sent *after* durable write to `state/inbox/`)
- **Kernel → Adapter RPC:** `{"type":"req","id":1,"op":"send"|"read"|"directory"|"presence",...}` → `{"type":"res","id":1,"ok":true,"data":{...}}`
- **One-shot control command:** `{"type":"ctl","op":"status"|"send"|"read"|"directory"|"wake"|"timers"|"cancel_timer"|"event"|"reload",...}` → `{"type":"res","id":0,...}`

## On-Disk Layout

```text
<AGENT_ROOT>/
├── .env                     # Optional config (mode 0600; never committed)
├── identity.md              # Persona text (read fresh on every new Address)
├── system.md                # Optional operating manual (overrides built-in default)
├── bin/
│   ├── current -> releases/...
│   ├── previous -> releases/...
│   └── releases/            # Immutable staged binaries (mode 0700)
├── run/
│   ├── agent.sock           # Comms Bus Unix socket (mode 0600)
│   └── ready                # {"pid", "started_ms", "socket"} handshake file
└── state/
    ├── inbox/               # Durable unprocessed events (removed only after turn completes)
    ├── threads/             # One JSON file per Address (<fnv1a64>.json)
    ├── timers.json          # Pending one-shot wake-ups
    └── last-promote.json    # Last promote target address for rollback reporting
```
