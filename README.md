<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="assets/krill-stacked-dark.svg">
    <source media="(prefers-color-scheme: light)" srcset="assets/krill-stacked-light.svg">
    <img alt="Krill" src="assets/krill-stacked-light.svg" width="240">
  </picture>
</p>

<p align="center">
  <strong>Minimal, self-modifiable personal agent harness.</strong><br>
  2.3 MB Rust binary (4 crates, zero Tokio) &middot; filesystem bus &middot; $0-ingest memory &middot; stdlib Python plugins
</p>

<p align="center">
  <a href="LICENSE"><img alt="License: MIT" src="https://img.shields.io/badge/License-MIT-yellow.svg"></a>
  <a href="https://www.rust-lang.org"><img alt="Rust" src="https://img.shields.io/badge/rust-2021-orange.svg"></a>
</p>

## Install

Paste into your coding agent (Claude Code, Codex, Cursor, Antigravity, Pi, etc.):

```text
Read https://raw.githubusercontent.com/MiomboAI/krill/main/INSTALL.md and set up Krill for me on this machine.
```

See [INSTALL.md](INSTALL.md) for the full runbook.

## Benchmarks

All runs use **DeepSeek Direct (`deepseek-reasoner`)** in isolated sandboxes/containers.

### Terminal-Bench 2.0 — 4-Way BYOC Showdown (15 tasks, 60 trials)

| Agent | Clean Pass | Median Wall | Median Input |
| :--- | :---: | :---: | :---: |
| **Krill** | **14/15 (93.3%)** | **51.6s** | **78.9k** |
| **Goose** (`1.62.0`) | 12/15 (80.0%)\* | 73.8s (`1.4×`) | 163.8k (`2.1×`) |
| **Hermes** (Nous) | 12/15 (80.0%) | 121.0s (`2.3×`) | 181.8k (`2.3×`) |
| **OpenClaw** | 12/15 (80.0%) | 122.0s (`2.4×`) | 273.1k (`3.5×`) |

<sub>Medians across the 9 all-pass tasks. *Goose hit Harbor's 900s timeout on 1 extra task with passing code on disk (`13/15` raw); Hermes failed 2 headless container installs (`libXi.so.6`).</sub>

### Head-to-Head vs Freehand & OpenClaw

| Suite | Krill | Freehand | OpenClaw |
| :--- | :---: | :---: | :---: |
| **Terminal-Bench 2.0** (71 tasks) | **61/71 (85.9%)** | 42/71 (59.2%)\* | — |
| **Local sealed holdouts** (14 tasks) | **13/14** &middot; `16.6s` &middot; `70.2k` in | 12/14 &middot; `18.5s` | 9/14 &middot; `57.9s` &middot; `182.6k` in |
| **Production frustration** (6 &times; 2r) | **12/12** &middot; `16.98s` | 12/12 &middot; `18.09s` | 5/6 &middot; `33.60s` &middot; `98.5k` in |
| **Base wire prompt** | **2.45 KB** | 3.11 KB | — |

<sub>*Connected-only 56 containers (excluding Freehand SSL errors): Krill `49/56 (87.5%)` vs Freehand `42/56 (75.0%)`, `0` Freehand-only passes. Cancel latency: Krill `32ms` vs OpenClaw `393ms`.</sub>

## Design

- **Filesystem bus:** atomic `0600` files in `state/inbox/` and `state/outbox/` — no sockets, no lost messages on reload.
- **3-tier memory ($0 ingest):** verbatim `events.jsonl` (L2), on-demand SQLite FTS5/SQL (L1), optional `memory.md` (L0).
- **Safe self-modification:** `krill boot` supervises kernel + daemons, validates via `krill ctl check`, live-reloads, and auto-rolls back on crash.
- **Tiny core + plugins:** native Rust `openai`/`anthropic` engine (`0.00%` idle CPU, ~4–32 MB RSS) + zero-dependency Python 3 plugins (`slack`, `board`, `vercel-board`, `cli`, `memory`, `workers`, `capabilities`, `heartbeat`, `clone`, plus CLI engines `agy`, `claude`, `codex`, `pi`, `kimi`, `grok`, `muse`).

## Quick Start

```sh
cargo build --release && ./target/release/krill selftest
KRILL_ROOT=/tmp/my-krill ./target/release/krill boot --mock     # terminal 1
KRILL_ROOT=/tmp/my-krill ./target/release/krill plugin cli      # terminal 2
```

## Docs

[INSTALL.md](INSTALL.md) &middot; [ARCHITECTURE.md](ARCHITECTURE.md) &middot; [PLUGINS.md](PLUGINS.md) &middot; [LICENSE](LICENSE) (MIT, &copy; 2026 Miombo Inc.)
