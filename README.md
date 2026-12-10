<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="assets/krill-stacked-dark.svg">
    <source media="(prefers-color-scheme: light)" srcset="assets/krill-stacked-light.svg">
    <img alt="Krill" src="assets/krill-stacked-light.svg" width="240">
  </picture>
</p>

<p align="center">
  <strong>Ultra-minimal, self-modifiable personal agent harness.</strong><br>
  2.3 MB Rust binary (4 crates, zero Tokio) &middot; zero sockets &middot; Bitter-Lesson 3-tier memory &middot; zero-dependency Python 3 plugins
</p>

<p align="center">
  <a href="LICENSE"><img alt="License: MIT" src="https://img.shields.io/badge/License-MIT-yellow.svg"></a>
  <a href="https://www.rust-lang.org"><img alt="Rust" src="https://img.shields.io/badge/rust-2021-orange.svg"></a>
</p>

## Install

Paste this into Claude Code, Codex, Antigravity, Cursor, Pi, or any coding agent:

```text
Read https://raw.githubusercontent.com/MiomboAI/krill/main/INSTALL.md and set up Krill for me on this machine.
```

Your agent probes installed CLIs and credentials, walks you through name, identity, engine, and chat surface (local Web UI, Slack, or CLI), provisions Krill, and hands you into your first conversation. See [INSTALL.md](INSTALL.md).

## Benchmarks

All head-to-head runs use the same model (**DeepSeek Direct `deepseek-reasoner`**) inside isolated containers or sandboxes.

### Terminal-Bench 2.0 — 4-Way BYOC Agent Showdown (15 tasks, 60 trials)

| Agent | Clean Pass | Raw Verifier | Median Wall (`n=9`) | Median Input (`n=9`) | Pairwise vs Krill (`n=12` shared) |
| :--- | :---: | :---: | :---: | :---: | :--- |
| **Krill** | **14/15 (93.3%)** | **14/15 (93.3%)** | **51.6s** | **78.9k** | **0 timeouts, 0 crashes** |
| **Goose** (`1.62.0`) | 12/15 (80.0%) | 13/15 (86.7%)\* | 73.8s (`1.43×`) | 163.8k (`2.08×`) | Krill faster `8/12`, leaner `9/12` |
| **Hermes** (Nous) | 12/15 (80.0%) | 12/15 (80.0%) | 121.0s (`2.34×`) | 181.8k (`2.30×`) | Krill faster `10/12` (`2.86×` med), leaner `11/12` (`2.61×` med) |
| **OpenClaw** | 12/15 (80.0%) | 12/15 (80.0%) | 122.0s (`2.36×`) | 273.1k (`3.46×`) | Krill faster `11/12` (`2.71×` med), leaner `11/12` (`3.29×` med) |

<sub>*Goose hit Harbor's 900s timeout on `cobol-modernization` after writing passing code to disk; Hermes failed 2 headless container installs on missing `libXi.so.6`. Krill ships as a 2.3 MB zero-dependency binary.</sub>

### Full Terminal-Bench 2.0 & Local Holdouts

- **Official Terminal-Bench 2.0 (all 71 eligible tasks):** **Krill `61/71` (`85.9%`)** vs Microsoft Freehand `42/71` (`59.2%`, **+26.8 pts**). On the 56 containers without Freehand SSL errors: **Krill `49/56` (`87.5%`)** vs Freehand `42/56` (`75.0%`, **+12.5 pts**, `0` Freehand-only passes).
- **Local Sealed Holdouts (14 tasks):** **Krill `13/14` (`92.9%`, `16.6s` med, `70.2k` in, `32ms` cancel)** vs Freehand `12/14` (`18.5s` med) vs OpenClaw `9/14` (`64.3%`, `57.9s` med — `3.5×` slower, `182.6k` in — `2.6×` more, `393ms` cancel).
- **Production Frustration Evals (6 tasks × 2 rounds):** **Krill `12/12` (`100%`, `16.98s` avg, `85.0%` cache hit)** vs Freehand `12/12` (`18.09s`) vs OpenClaw `5/6` (`33.60s`, `98.5k` in).
- **Footprint:** `2.3 MB` release binary, `2.45 KB` base wire prompt (21% smaller than Freehand), `0.00%` idle CPU, ~4–32 MB RSS.

## How It Works

- **The filesystem is the bus:** Comms plugins drop atomic `0600` files into `state/inbox/` and read replies from `state/outbox/<plugin>/` — no sockets, no dropped messages across reloads.
- **Bitter-Lesson 3-tier memory ($0 ingest):** Append-only `state/memory/events.jsonl` (**L2**), on-demand SQLite FTS5 + SQL index (**L1**), and optional agent-owned `memory.md` (**L0**) — zero lossy background extractors.
- **Safe self-modification (`krill boot`):** Layer 0 supervises both `bin/current kernel` and plugin daemons (`daemons.json`), checks candidates with `krill ctl check`, live-reloads via `krill ctl promote`, and auto-rolls back to `bin/previous` on crash.
- **Native Rust core + stdlib plugins:** Direct in-process `openai` / `anthropic` engine (SSE streaming, prompt caching, parallel `bash`, `view_image` with auto-downscale) plus zero-dependency Python 3 plugins.

## Built-In Plugins

| Layer | Included |
| :--- | :--- |
| **Engines** | Native Rust `openai` & `anthropic`, plus CLI plugins: `agy`, `claude`, `codex`, `pi`, `kimi`, `grok`, `muse`, `command` |
| **Comms** | `slack` (Socket Mode + Block Kit), `board` (self-hosted realtime SQLite/SSH/Tailnet Web UI), `vercel-board`, `cli`, `sim` |
| **Tools** | `memory` (FTS5 + SQL), `workers` (zero-`tmux` detached & PTY workers), `capabilities` (file-native Skills & stdio/HTTP MCP), `heartbeat`, `clone` |
| **Evals** | Local & Harbor Terminal-Bench 2.0 harness (`eval/harness_bench/`, `eval/run.py`) |

## Quick Start

```sh
cargo build --release
./target/release/krill selftest   # -> SELFTEST_OK

# Terminal 1: watchdog + kernel (use --mock or set KRILL_ENGINE)
KRILL_ROOT=/tmp/my-krill ./target/release/krill boot --mock

# Terminal 2: local terminal chat
KRILL_ROOT=/tmp/my-krill ./target/release/krill plugin cli
```

## Docs

- [INSTALL.md](INSTALL.md) — Agent-executable onboarding runbook & Slack manifest
- [ARCHITECTURE.md](ARCHITECTURE.md) — Kernel, bootloader, memory, and spool protocol
- [PLUGINS.md](PLUGINS.md) — Contract for engine, comms, and tool plugins

## License

MIT, Copyright (c) 2026 Miombo Inc. See [LICENSE](LICENSE).
