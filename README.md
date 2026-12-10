<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="assets/krill-stacked-dark.svg">
    <source media="(prefers-color-scheme: light)" srcset="assets/krill-stacked-light.svg">
    <img alt="Krill" src="assets/krill-stacked-light.svg" width="240">
  </picture>
</p>

<p align="center">
  <strong>Minimal, self-modifiable personal agent harness — designed for the model of the future.</strong><br>
  1.9–2.6 MB native Rust binary (5 direct crates, zero Tokio) &middot; 2.6 ms boot &middot; 0.00% idle CPU &middot; ~4 MB RAM
</p>

<p align="center">
  <a href="LICENSE"><img alt="License: MIT" src="https://img.shields.io/badge/License-MIT-yellow.svg"></a>
  <a href="https://www.rust-lang.org"><img alt="Rust" src="https://img.shields.io/badge/rust-2021-orange.svg"></a>
</p>

## Design

- **Bare-metal performance & low memory footprint:** a top design consideration so many concurrent agents can run on modest hardware — compiled to a single native Rust binary (`~2 MB` arm64 / `2.6 MB` x86_64, `5` direct crates, zero Tokio, zero interpreter in the hot loop). Boots in `2.6 ms`, idles at `0.00%` CPU on OS `inotify`/`kqueue`, runs at `~4 MB` RAM (`7–8×` less than Python harnesses), executes tool batches in parallel, dispatches `krill ctl` in-process (`1.2 ms`), and reuses persistent TLS keep-alive sockets across chunked SSE turns.
- **Built for smarter, autonomous models:** thin, full-trust primitives that get out of the model's way ([The Bitter Lesson](http://www.incompleteideas.net/IncIdeas/BitterLesson.html), [Unhobbling Agent Harnesses](https://claude.dev/blog/unhobbling-agent-harnesses/)) — direct execution without approval friction, free cross-thread context, and autonomous operation that surfaces blocking questions, issues, or final outcomes rather than routine check-ins.
- **Orchestrator & workers (coding CLIs + subscriptions):** a fast, responsive front-end orchestrator handles chat, memory, and coordination, while delegating long, heavy, or parallel tasks to detached workers (`krill ctl workers`) that run independently, outlive restarts, and notify the orchestrator on completion. Plug in **Claude Code**, **Codex**, **Antigravity (`agy`)**, **Pi**, **Kimi**, **Grok**, **Muse**, or native `openai`/`anthropic` for either role — mixing any models and offloading heavy execution to flat-rate coding subscriptions to minimize metered API spend.
- **Filesystem bus & open comms:** atomic `0600` files in `state/inbox/` and `state/outbox/` (no sockets, no lost messages on reload) — designed to work natively with **Slack**, **Vercel Board**, self-hosted **Board**, **CLI**, or any integration following the [plugin protocol](PLUGINS.md).
- **3-tier memory ($0 ingest):** verbatim `events.jsonl` (L2), on-demand SQLite FTS5/SQL (L1), optional `memory.md` (L0) — no lossy extractors ([MemoryTax](https://arxiv.org/abs/2610.29823), [The Bitter Lesson for Agent Memory](https://hatchery.build/blog/the-bitter-lesson-for-agent-memory)).
- **Safe self-modification & zero-dep plugins:** `krill boot` supervises kernel + daemons, validates via `krill ctl check`, live-reloads, and auto-rolls back on crash; extensible with stdlib-only Python 3 plugins (`memory`, `workers`, `capabilities`, `heartbeat`, `clone`).

## Install

Paste into your coding agent (Claude Code, Codex, Cursor, Antigravity, Pi, etc.):

```text
Read https://raw.githubusercontent.com/MiomboAI/krill/main/INSTALL.md and set up Krill for me on this machine.
```

See [INSTALL.md](INSTALL.md).

## Benchmarks

All runs use **DeepSeek Direct (`deepseek-reasoner`)** in isolated sandboxes/containers.

### Terminal-Bench 2.0 — 4-Way BYOC Showdown (15 tasks, 60 trials)

| Agent | Clean Pass | Median Wall | Median Input |
| :--- | :---: | :---: | :---: |
| **Krill** | **14/15 (93.3%)** | **51.6s** | **78.9k** |
| Goose (`1.62.0`) | 12/15 (80.0%)\* | 73.8s | 163.8k |
| Hermes (Nous) | 12/15 (80.0%) | 121.0s | 181.8k |
| OpenClaw | 12/15 (80.0%) | 122.0s | 273.1k |

<sub>Medians across the 9 all-pass tasks. *Goose hit Harbor's 900s timeout on 1 extra task with passing code on disk (`13/15` raw); Hermes failed 2 headless container installs (`libXi.so.6`).</sub>

### Head-to-Head vs Freehand & OpenClaw

| Benchmark | Krill | Freehand | OpenClaw |
| :--- | :---: | :---: | :---: |
| **Terminal-Bench 2.0** (71 tasks) | **61/71 (85.9%)** | 42/71 (59.2%)† | — |
| **Terminal-Bench 2.0** (56 connected) | **49/56 (87.5%)** | 42/56 (75.0%) | — |
| **Sealed holdouts** (14 tasks) | **13/14** (16.6s) | 12/14 (18.5s) | 9/14 (57.9s) |
| **Production frustration** (6 × 2r) | **12/12** (16.98s) | 12/12 (18.09s) | 5/6 (33.60s) |
| **Turn cancel latency** | **32 ms** | — | 393 ms |

<sub>†Freehand hit 15 container SSL errors on full TB2; `0` Freehand-only passes across all 71 tasks. Sealed holdout input tokens: Krill `70.2k` vs OpenClaw `182.6k` (`2.6×`).</sub>

### Bare-Metal Performance & Memory vs Freehand (Localhost SSE)

Low memory footprint and bare-metal speed are first-class constraints so fleets of concurrent agents run comfortably on modest hardware — zero interpreter overhead, zero async runtime, direct OS `inotify`/`kqueue`, and POSIX process-group control — measured on a bare `krill kernel` against a local HTTP/1.1 SSE mock via [`eval/bench_local.py`](eval/bench_local.py) (idle CPU sampled over a 3 s window):

| Metric | Krill (Rust) | Freehand (Python) | Delta |
| :--- | :---: | :---: | :---: |
| **Cold boot** | **2.6 ms** | 82.3 ms | **32× faster** |
| **Idle CPU (3s)** | **0.00%** (`inotify`/`kqueue`) | — | **Zero idle polling** |
| **Peak RAM (warm ping)** | **4.16 MB** | 29.40 MB | **7.1× less RAM** |
| **Peak RAM (10-step `bash`)** | **4.43 MB** | 35.76 MB | **8.1× less RAM** |
| **Peak RAM (150-turn history)** | **6.72 MB** | 34.00 MB | **5.1× less RAM** |
| **Warm 1-turn ping** | **1.18 ms** | 8.29 ms | **7.0× faster** |
| **10-step `bash` loop** | **35.7 ms** (`3.57 ms/step`) | 140.3 ms (`14.03 ms/step`) | **3.9× faster** |
| **4× 200 ms parallel `bash`** | **414.2 ms** | 1,075.5 ms | **2.6× faster** |
| **1.5 MB stdout tail capture** | **30.8 ms** (`4.33 MB`) | 49.7 ms (`33.50 MB`) | **1.6× faster, 7.7× less RAM** |
| **10× control CLI (`ctl`)** | **12.3 ms** (`1.23 ms/call`) | 146.6 ms | **11.9× faster** |
| **16-address fan-out** | **26.8 ms** (`4.95 MB`) | — | **Lock-free parallel** |
| **Base wire prompt** | **2.51 KB** | 3.11 KB | **−19% smaller** |
| **HTTP/1.1 keep-alive** | **1 socket / 5 chunked SSE turns** | Fresh TLS/step (`+12.6 ms`) | **Zero re-handshake** |

## Quick Start

```sh
cargo build --release && ./target/release/krill selftest
KRILL_ROOT=/tmp/my-krill ./target/release/krill boot --mock     # terminal 1
KRILL_ROOT=/tmp/my-krill ./target/release/krill plugin cli      # terminal 2
```

## Docs

[INSTALL.md](INSTALL.md) &middot; [ARCHITECTURE.md](ARCHITECTURE.md) &middot; [PLUGINS.md](PLUGINS.md) &middot; [LICENSE](LICENSE) (MIT, &copy; 2026 Miombo Inc.)
