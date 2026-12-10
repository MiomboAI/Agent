<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="assets/krill-stacked-dark.svg">
    <source media="(prefers-color-scheme: light)" srcset="assets/krill-stacked-light.svg">
    <img alt="Krill" src="assets/krill-stacked-light.svg" width="240">
  </picture>
</p>

<p align="center">
  <strong>Minimal, self-modifiable personal agent harness — designed for the model of the future.</strong><br>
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

See [INSTALL.md](INSTALL.md).

## Benchmarks

<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="assets/benchmarks-dark.png">
    <source media="(prefers-color-scheme: light)" srcset="assets/benchmarks-light.png">
    <img alt="Krill Benchmarks vs Goose, Hermes, OpenClaw, and Microsoft Freehand across Terminal-Bench 2.0 and local holdouts" src="assets/benchmarks-light.png" width="100%">
  </picture>
</p>

## Design

- **Built for smarter models:** thin, unopinionated primitives that get out of the model's way as frontier models improve.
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
