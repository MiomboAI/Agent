# Agent — chat-fronted tmux supervisor (Rust)

A thin service that puts a personal agent in Slack. It answers
questions directly; for real work it briefs sub agents — full
interactive agent sessions in tmux — and supervises them to
completion, reporting back in its own voice. This is the reference
implementation of the Fleet Harness Spec §9 chat-fronted supervisor
shape: one engine conversation per thread, delegated tmux child
sessions, and a heartbeat that supervises them.

Seven engines, each behind one adapter written from live probes:
**agy, kimi, pi, claude, codex, grok, muse**. The front end runs a
fast model for conversation and heartbeat; the back end runs the
strongest model available for the sub agents. The two may be
different engines entirely.

## Minimal setup

The setup is deliberately small:

- **No tools except tmux.** The supervisor's only tool surface is
  tmux sessions. No frameworks, no databases, no services, no
  MCP servers — one binary, one chat transport, tmux.
- **8,437 lines of Rust** in the service (plus 2,326 in tests),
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

## Build and run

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

## Configuration

Configuration comes from the process environment only — the binary
reads no dotenv file itself. Services inject it: systemd via
`EnvironmentFile=`, a LaunchAgent via a shell wrapper that sources
`.env` (see `agent.service`, `agent.plist`).

- `SLACK_BOT_TOKEN`, `SLACK_APP_TOKEN` — never in this repo.
- `AGENT_ENGINE` — required. One of `agy`, `kimi`, `pi`,
  `claude`, `codex`, `grok`, `muse`, `command`. Unset, the daemon
  defaults to `mock` and then refuses `mock` in daemon mode — set
  the engine explicitly, always.
- `AGENT_MODEL`, `AGENT_EFFORT`, `SUBAGENT_ENGINE`,
  `SUBAGENT_MODEL`, `SUBAGENT_EFFORT`, `AGENT_SERVICE_TIER`,
  `<ENGINE>_BIN` — model pairs and CLI overrides. Only
  non-default overrides need setting; each engine ships a default
  pair (fast front end, strongest back end).
- `BRIDGE_CHANNEL_ID` — a channel where the agent answers
  unmentioned messages when addressed or genuinely worth adding to,
  and stays silent otherwise (a reply of exactly `SILENCE` posts
  nothing). Unset means mentions only.
- `AGENT_SESSION_PREFIX` — the id prefixing delegated session
  names (`<agent>-<project>-<lane>`); it is the agent's id, not a
  display name, and two agents never share one.
- `AGENT_ROOT`, `AGENT_TIMEOUT_MS`, `HEARTBEAT_MODEL`,
  `HEARTBEAT_EFFORT` — working directory, turn timeout, and the
  optional heartbeat override (never a presented setting).

Who the agent *is* lives in `identity.md`, read fresh at the first
turn of every new conversation. Editing it needs no restart and no
state edit; conversations already underway keep the identity they
started with.

## What the service does

- **Threads and DMs.** One continuing engine conversation per
  Slack thread or DM. Outside the bridge channel, channel messages
  need a mention every time, including thread follow-ups; DMs need
  no tag. Self messages and other bots' messages are dropped.
- **Delegation.** Every delegation is a brand-new tmux session
  (`<AGENT_SESSION_PREFIX>-<name>`, fresh workdir, cold context
  from its brief only) running a coding CLI with tools. The front
  end itself has no general tool use; all real work goes through
  delegated sessions.
- **Tool loop.** Engine replies may carry `AGENT_TOOL_CALL`
  directives (`tmux_create/send/read/list/kill`,
  `config_get/config_set`); malformed directives are corrected
  in-band, bounded, and never reach the user.
- **Buttons.** `present_choices` posts section + action blocks;
  clicks are acked and routed, the verdict replaces the buttons,
  and the choice arrives as the user's next message.
- **Long replies.** Replies of 3+ chunks arrive as a file
  attachment, falling back to plain chunks if the upload fails.
- **Status.** Thread status lines (`assistant.threads.setStatus`)
  with working phrases, an optional per-agent `status-lines.json`,
  and a live sub-agent count suffix, re-applied between turns.
- **Heartbeat.** Every 60s tick, 5-minute cycle: deterministic
  screen-hash checks first; a model turn runs only on a screen
  change, a session ending or the session set changing, or the
  first cycle after registration — plus one capped, backing-off
  idle escalation (2h, then 4h, then 8h, cap 3, then silence).
  Quota-exhausted sessions go quiet and resume by themselves
  after the reset; pool exhaustion is a blocker, never a
  rerouting trigger.
- **Setup.** Until identity + engine exist, DMs run the setup
  conversation (engine, models, persona). `--detect` prints the
  JS-shaped detection JSON; `--setup` runs the same flow in the
  terminal. Setup never prompts for or stores Slack tokens.

State lives in `state/`: `conversations.json` (thread →
conversation id), `supervision.json` (supervised sessions, hashes,
idle state), `choices.json` (pending button choices, 7-day prune),
`setup.json`, and per-session tmux metadata (birth engine, model,
effort). Supervised sessions outlive the service
(`KillMode=process` on systemd; the LaunchAgent equivalent on
macOS) and supervision resumes across restarts from disk.

## From JavaScript

This tree replaces the JavaScript supervisor. The JavaScript
version is preserved on branch `archive/js-supervisor`. The Rust
port was built to behavioral parity with it (engines, tool loop,
buttons, file attach, setup, operating rules verbatim, supervision
hashes) and then extended with the seventh engine adapter set.
Known deviations from Fleet Harness Spec §9/§19.5, recorded
honestly in `ARCHITECTURE.md`: birth-engine display and heartbeat
annotation are not yet surfaced (the birth engine is recorded in
per-session metadata), and new sessions do not yet carry the
`@fh-job` tmux option.

See `INSTALL.md` for the installing-agent playbook and
`ARCHITECTURE.md` for the module map and data flow.

License: MIT, Copyright (c) 2026 Miombo Inc (`LICENSE`).
