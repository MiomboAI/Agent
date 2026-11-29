# Agent

> A personal agent in Slack, in Rust. It answers directly, and for real work it briefs sub agents in tmux and supervises them to completion.

[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)
[![Rust](https://img.shields.io/badge/rust-2021-orange.svg)](https://www.rust-lang.org)

- [Why Agent](#why-agent)
- [Features](#features)
- [Your harness, extended](#your-harness-extended)
- [Minimal setup](#minimal-setup)
- [Quick start](#quick-start)
- [What it looks like](#what-it-looks-like)
- [Configuration](#configuration)
- [How it works](#how-it-works)
- [From JavaScript](#from-javascript)
- [Contributing](#contributing)
- [License](#license)

## Why Agent

Most agent setups grow into frameworks: databases, memory systems,
tool servers, dashboards. Agent stays a thin service. One binary
holds a chat transport and one engine conversation per thread, and
does its substantial work by directing interactive child sessions
in tmux — briefing them, watching them, steering them, harvesting
their results — on a heartbeat after the turn that started them
ends. This is the Fleet Harness Spec §9 chat-fronted supervisor
shape, implemented in Rust with no async runtime.

## Features

- **Seven engines**, each behind one adapter written from live
  probes: **agy, kimi, pi, claude, codex, grok, muse**. The front
  end runs a fast model for conversation and heartbeat; the back
  end runs the strongest model available for the sub agents. The
  two may be different engines entirely.
- **Delegation, not tool use.** The front end has no general tool
  use; every piece of real work goes through a delegated tmux
  session with a fresh workdir and cold context from its brief.
- **Supervision that outlives the service.** Supervised sessions
  survive restarts and resume from disk; a heartbeat watches them
  on a 5-minute cycle and spends no model turn on an unchanged
  screen.
- **Threads and DMs, plus a bridge channel.** One continuing
  engine conversation per thread or DM; an optional bridge
  channel where the agent answers unmentioned messages only when
  addressed or genuinely worth adding to.
- **Buttons and long replies.** `present_choices` posts clickable
  blocks; replies of 3+ chunks arrive as file attachments.
- **Self-set wake-ups.** `timer_set` schedules a one-shot reminder in
  the conversation that requested it, persisted across restarts.
- **Live status.** Thread status lines with a live sub-agent
  count, so a thread waiting on children still shows the work is
  alive.

## Your harness, extended

Agent does not replace your coding harness — it extends it. Keep
the CLI you already run, the subscription you already pay for,
and the models you already trust. Agent puts that harness in
Slack, gives it a persona, and supervises its work to completion.

| Harness | CLI | Front end | Back end |
| ------- | --- | --------- | -------- |
| **Claude** | `claude` | ✓ | ✓ |
| **Codex** | `codex` | ✓ | ✓ |
| **Pi** | `pi` | ✓ | ✓ |
| **Muse** | `muse` | ✓ | ✓ |
| **Grok** | `grok` | ✓ | ✓ |
| **Agy** | `agy` | ✓ | ✓ |
| **Kimi** | `kimi` | ✓ | ✓ |

Any engine can serve either slot, and the front and back ends may
be different engines entirely. Mix them freely: a fast model up
front, the strongest model behind it, on whatever subscription you
already have. Nothing to relearn, nothing to re-buy — your harness,
now with a chat front end and a supervisor that never sleeps.

## Minimal setup

The setup is deliberately small:

- **No tools except tmux.** The supervisor's only tool surface is
  tmux sessions. No frameworks, no databases, no services, no
  MCP servers — one binary, one chat transport, tmux.
- **8,048 lines of Rust** in the service (plus 2,349 in tests),
  six crates, no async runtime. One binary, std threads.
- **No memory management complexity.** There is no memory system:
  no database, no embeddings, no memory files to tend. Each thread
  keeps its engine conversation; state is a few plain JSON files.
- **One identity markdown.** Who the agent is lives in a single
  `identity.md`. Edit it and new conversations wake up as the
  edited agent; no restart, no state edit.
- **Agentic setup.** You do not install this by hand. You paste the
  prompt below to an agent you already have, and it performs the
  installation from `INSTALL.md`. Your jobs are answering its
  questions and the Slack app clicks only it cannot do.

Copy, paste to your agent, and answer what it asks:

```text
Set me up a personal Slack agent using the Agent supervisor
(MiomboAI/Agent, Rust). Clone the repo, build it with cargo, and
follow its INSTALL.md playbook. Detect which agent CLIs are
installed on this machine and offer only those — never offer an
engine the machine does not have. Then ask me, one question at a
time: first, which CLI should be the agent's engine; second, which
models it should use for the front end (conversation + heartbeat)
and the back end (sub agents) — propose each engine's defaults and
accept them unless I say otherwise; third, who the agent should be
(a name, a character, a voice). Then guide me through creating the
Slack app from the repo's manifest — that part needs my clicks —
and put the tokens only in .env, never printed back, never in a
committed file, issue, or log. Install the service (systemd on
Linux, LaunchAgent on macOS), verify it prints SELFTEST_OK, and
finish with a live DM hello and a real delegation test. If a
subscription window is exhausted, say so and wait for its reset —
do not switch engines to dodge it without my word.
```

## Quick start

```sh
cargo build --release   # target/release/rust-supervisor-prototype
./target/release/rust-supervisor-prototype --detect    # engines on this machine (JSON)
./target/release/rust-supervisor-prototype --setup     # first-boot setup conversation
./target/release/rust-supervisor-prototype --selftest  # must print SELFTEST_OK
./target/release/rust-supervisor-prototype --daemon    # the service
./target/release/rust-supervisor-prototype --daemon --mock  # offline smoke
```

The binary keeps its prototype name (`rust-supervisor-prototype`);
a rename is a separate decision, not a silent change. Binaries are
per-host and per-architecture: a Linux build does not run on a Mac
and vice versa. Build on the host the agent runs on.

See `INSTALL.md` for the full installing-agent playbook.

## What it looks like

An example exchange (illustrative — the shape of a real
interaction, not a transcript):

```text
You:    Draft a launch announcement for the bakery opening.
Agent:  On it — briefing a sub agent now. · 1 sub agent
Agent:  Done. The draft is ready for your review, and the sub
        agent's session is closed. Want it shorter, or with
        the opening hours added?
```

Outside the bridge channel, channel messages need a mention every
time, including thread follow-ups; DMs need no tag. Self messages
and other bots' messages are dropped.

## Configuration

Configuration comes from the process environment; startup also loads
the native `.env` file without overriding existing environment values.
Services can inject it via systemd `EnvironmentFile=` or a LaunchAgent
shell wrapper (see `agent.service`, `agent.plist`). Setup and `config_set`
persist to `AGENT_ENV_FILE`, or `<root>/.env` when unset.

Configuration and JSON state writes use an exclusive temporary file in
the destination directory, mode `0600`, then atomic replacement. Rewriting
an older file also tightens its mode to `0600`. New state/runtime directories
are private (`0700`); existing directory permissions stay unchanged.
Symlink or non-regular destinations are rejected, and an unreadable `.env`
is never silently replaced with partial configuration. Keep the runtime
directory owner-only; these protections do not replace directory ownership.

| Key | Meaning |
| --- | --- |
| `SLACK_BOT_TOKEN`, `SLACK_APP_TOKEN` | Slack tokens. Never in this repo. |
| `AGENT_ENGINE` | Required. `agy`, `kimi`, `pi`, `claude`, `codex`, `grok`, `muse`, `command`. Unset defaults to `mock`, which `--daemon` refuses — always set it explicitly. |
| `AGENT_MODEL`, `AGENT_EFFORT` | Front-end model and effort. |
| `SUBAGENT_ENGINE`, `SUBAGENT_MODEL`, `SUBAGENT_EFFORT` | Back-end engine, model, and effort. Only non-default overrides need setting; each engine ships a default pair. |
| `SUBAGENT_POOL` | Required for new supervised launches; must match the selected lane's declared subscription dependency. Missing/mismatched pool blocks launch. |
| `AGENT_SERVICE_TIER`, `<ENGINE>_BIN` | Service tier and CLI path overrides. |
| `BRIDGE_CHANNEL_ID` | Bridge channel. Unset means mentions only; a reply of exactly `SILENCE` posts nothing. |
| `LIVENESS_CHANNEL_ID` | Opt-in Slack alarm channel, read at daemon boot. Unset or blank disables the lease. |
| `LIVENESS_LEASE_MINUTES` | Alarm delay, default 15 minutes; whole minutes from 7 to 172800 (Slack's 120-day maximum). Only read when the lease is enabled. |
| `AGENT_SESSION_PREFIX` | Canonical owner id for `<owner>-<project>-<lane>`; must match the agent assigned in the job role. |
| `AGENT_SESSION_GATE`, `AGENT_GATE_PYTHON` | Operator-only absolute native paths. Defaults: `~/projects/fleet-ops/fleet-harness/tools/session_gate.py`, `/usr/bin/python3`. No launch fallback if unavailable. |
| `AGENT_ROOT`, `AGENT_TIMEOUT_MS`, `HEARTBEAT_MODEL`, `HEARTBEAT_EFFORT` | Working directory, turn timeout, optional heartbeat override (never a presented setting). |

Who the agent *is* lives in `identity.md`, read fresh at the first
turn of every new conversation. Editing it needs no restart and no
state edit; conversations already underway keep the identity they
started with.

When enabled, the daemon schedules a liveness alarm at startup and replaces it
every fifth heartbeat tick while the socket watchdog is healthy. The text names
the agent using `AGENT_SESSION_PREFIX` and includes the last renewal time in UTC.
A longer lease can accommodate expected laptop sleep. `--daemon --mock` leaves
the lease off even when its environment keys are set.

Renewal schedules the replacement before deleting the previous alarm. Boot
cleanup lists pending messages for the configured channel and the same bot token;
that channel's scheduled messages for this bot are reserved for the lease.
Scheduling failures leave the old alarm armed; deletion failures are logged and
may leave a duplicate alarm. Shutdown also leaves the alarm armed. No local lease
state is written. Slack needs an existing pending alarm to report a failed boot;
the first successful startup establishes that coverage.

## How it works

1. Socket Mode delivers an event (DM, mention, bridge message,
   button click). Routing drops self messages, other bots'
   messages, and — outside the bridge channel — unmentioned
   channel messages.
2. The turn joins its conversation's queue (serial within a
   conversation, parallel across conversations). A new
   conversation bootstraps from `identity.md` as it stands at
   that moment, ahead of the built-in operating rules.
3. Engine replies may carry `AGENT_TOOL_CALL` directives
   (`tmux_create/send/read/list/kill`,
   `config_get/config_set`); malformed directives are corrected
   in-band, bounded, and never reach the user.
4. The reply renders (chunks, tables, file attach) and posts to
   the thread; the thread status refreshes; state saves.

Every turn also receives the known conversation directory and a runtime Slack
people roster (`users.list`, requiring `users:read`). The roster refreshes every
five minutes on demand and retains its last complete snapshot if Slack is
temporarily unavailable. Agents can mention people with `<@USERID>` from that
roster; literal `@Name` is left as plain text. No broadcast mentions are added.

State lives in `state/`: `conversations.json`,
`supervision.json`, `choices.json`, `setup.json`, `timers.json`, and per-session
tmux metadata (birth engine, model, effort). The heartbeat ticks
every 60s on a 5-minute cycle: deterministic screen-hash checks
first, a model turn only on a screen change, a session ending or
the session set changing, or the first cycle after registration —
plus one capped, backing-off idle escalation (2h, then 4h, then
8h, cap 3, then silence). Quota-exhausted sessions move to a live pool where one exists; only when none exists do they go quiet and resume by themselves after the reset.

Agents set their own wake-ups with `timer_set`, using `delay_minutes`
(1–10080, up to seven days) and a non-empty `prompt` (up to 2000 characters).
There may be at most 10 pending timers per agent. The existing 60-second tick
removes due timers durably before queuing a `Wake-up: <prompt>` turn in the
recorded DM or thread. A wake-up can schedule another; the minimum delay and
pending cap apply again. There is no fixed secondary schedule.

To inspect, edit, or cancel timers, use a tmux session to read or atomically
replace `state/timers.json`; the daemon reloads it before every check or write.
Avoid racing edits against daemon writes. Delivery is at most once: a crash
after durable removal but before the turn completes can lose that wake-up.

See `ARCHITECTURE.md` for the module map and spec mapping. Session
lists expose birth engine, model, and effort; heartbeat turns flag
birth engines that differ from the current sub-agent engine. New
supervised sessions carry `@fh-job` set to the actual immutable job id.
The canonical gate validates the job, current assigned role/charter and active
status events before registration/release; it never infers a job from a name.

## New delegation contract

`tmux_create` requires `name` (lane slug), the full `task` brief, `project`,
an existing absolute project `cwd`, a real `ticket` URL, existing nonempty
`checkpoint` and `output` paths, and `job_id` plus `job_record`. The role and
charter come from that immutable job and the canonical role declaration;
they are not guessed or accepted as free-form tool overrides. The configured
owner, model, effort and pool must satisfy the canonical lane/project checks.

Validation runs before a brief is written or a worker starts. The canonical
gate alone creates/registers/releases the worker; this service never falls
back to its legacy direct-launch path. It verifies the owner-only sidecar
matches the request, persists the registered socket/session and birth pane (id, PID and start ticks),
and rechecks incarnation, job and cwd before each read/send/close operation.
Long follow-ups use private absolute files in the registered project cwd.
Failed or unknown readiness blocks submission; once Enter succeeds the result
remains submitted even if later observation fails. Closed bindings remain recorded
so name reuse cannot fall back to legacy control. Existing legacy children retain
their prior path; corrupt or missing gated provenance blocks actions. Missing
birth bindings retain supervision as unknown and make session listings incomplete.

The closed request map covers Claude, Codex, Kimi, Muse, Pi, Grok and AGY.
Grok maps to `grok-build`; AGY maps to `agy`. Those two adapters require canonical
Fleet Harness tools 1.2.2 and matching native versions. Their real billing pools
must be explicitly bound and verified by the coordinator; authentication alone
is insufficient. An unbound pool or a gate/provider rejection still blocks launch.
The canonical gate owns native argv and AGY's child-only SSH environment cleanup;
the supervisor does not change its environment or call a direct-launch fallback.
Missing metadata is an actionable prerequisite, not permission to create
fake tickets, jobs, status events or output artifacts. Historical post-launch
sidecars remain historical; the new path does not upgrade them to tracked.

The tests use local fake gates, tmux scripts and fixtures only. `--selftest` also
uses local tmux and provider fixtures with synthetic engine discovery; its native
tmux check is version-only and never opens a live server session. It does not
load native configuration, verify credentials or make a real provider turn. Deploying a new
binary is a separate coordinated service operation; source/CI changes do not
restart the daemon or change active child engines.

## From JavaScript

This tree replaces the JavaScript supervisor. The JavaScript
version is preserved on branch `archive/js-supervisor`. The Rust
port was built to behavioral parity with it (engines, tool loop,
buttons, file attach, setup, operating rules verbatim, supervision
hashes) and then extended with the seventh engine adapter set.

## Contributing

Issues and pull requests are welcome. All changes go through
review before merging; `cargo test` must stay green and behavior
must stay identical unless the change says otherwise. New engines
are admitted by probing, then self-test — never by reading alone.

## License

MIT, Copyright (c) 2026 Miombo Inc. See `LICENSE`.

CI tests and builds the exact pull-request head, then publishes only the release
binary and `build-proof.json` (source commit, run, target and SHA-256). Downloaded
artifacts are candidates for a coordinated handoff; CI does not deploy them.
