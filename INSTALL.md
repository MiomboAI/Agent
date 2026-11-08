# Installing Agent — a playbook for the installing agent

**You are the agent performing this installation for your user.** The
human should never have to edit a file or run a command: you do
everything, asking only the questions this playbook marks as theirs to
decide, and guiding them through the one step only they can do —
creating the Slack app on Slack's website. Work through the phases in
order and verify each before moving on.

## Phase 0 — What you are installing

A small Rust service (one binary, no runtime) that puts a personal
agent in the user's Slack. The agent answers questions directly; for
real work it briefs sub agents — full interactive agent sessions in
tmux — and supervises them to completion, reporting back in its own
voice. Its brain is one of the supported agent CLIs ("engines") running
on the user's own subscription: **agy, Kimi Code, Pi, Claude Code,
Codex, Grok, or Muse**. Who the agent *is* lives in an `identity.md`
file; everything else is configuration the agent itself can later
change in conversation.

## Phase 1 — Host prerequisites

- A host the user controls, with a way to keep a process alive:
  systemd on Linux (the documented route), launchd on macOS (see
  Phase 6).
- A Rust toolchain (`cargo`, via rustup) and `tmux` on PATH.
- This repository, cloned: `git clone https://github.com/MiomboAI/Agent`
- The reviewed canonical Fleet Harness `session_gate.py` and its existing native
  Python/PyYAML runtime, current machine/project/capability declarations, and
  actual assigned role/job records before supervised delegation. Default gate:
  `~/projects/fleet-ops/fleet-harness/tools/session_gate.py`. Operator overrides
  `AGENT_SESSION_GATE` and `AGENT_GATE_PYTHON` must be absolute paths. Missing
  metadata, unavailable adapters or failed gate validation block new workers;
  never manufacture records or bypass the gate to make installation look healthy.
- Build it on the host the agent will run on — binaries are
  per-architecture:

```sh
cargo build --release   # target/release/rust-supervisor-prototype
```

## Phase 2 — Detect the engines

Run:

```sh
./target/release/rust-supervisor-prototype --detect
```

It prints JSON: for each supported engine, whether it is installed,
its version, whether it looks signed in, and its default model pair
(a fast **front end** for conversation + heartbeat, and the strongest
**back end** for the sub agents).

- **None installed:** stop. Present the options to the user — each
  engine needs its CLI installed and a subscription sign-in (agy:
  Antigravity CLI + Google account; Kimi Code: kimi.com code plan;
  Pi: `npm i -g @earendil-works/pi-coding-agent` + a provider such as
  z.ai; Claude Code: claude.com/product/claude-code; Codex:
  `npm i -g @openai/codex` + ChatGPT; Grok: the Grok CLI + SuperGrok;
  Muse: the Muse CLI + Muse subscription). Let them choose and help
  them install it. Do not improvise another path.
- **Installed but none signed in:** tell the user exactly which
  sign-in is missing and how to complete it (run the CLI once and log
  in), then wait for them.
- Detection is the menu. Never offer an engine the machine does not
  have.

## Phase 3 — The choices (ask the user, one at a time)

1. **Engine.** Present the installed engines with their default
   pairs; recommend a signed-in one. One question.
2. **Models.** Propose the chosen engine's default pair as-is — fast
   front end, strongest back end — and mention it can be changed any
   time later by simply asking the agent. Accept the default unless
   the user asks otherwise; do not interrogate them slot by slot.
3. **Persona.** Ask who the agent should be — a name, a character, a
   voice — in the user's own words. A sentence or two is enough. If
   they are stuck, show them `identity.example.md` as inspiration.

## Phase 4 — The Slack app (the human clicks; you guide)

Walk the user through this; it is the only phase that happens on a
website:

1. Go to api.slack.com/apps → **Create New App** → **From an app
   manifest** → pick the workspace → paste in this repo's
   `slack-app-manifest.yaml` → create.
2. **Install App** → install to the workspace; copy the **Bot User
   OAuth Token** (`xoxb-…`).
3. **Basic Information → App-Level Tokens** → create one with the
   `connections:write` scope; copy it (`xapp-…`).
4. The user pastes both tokens to you in chat. Never print them back,
   never put them in any committed file, issue, or log — they go only
   into `.env` (Phase 5).

*Upgrading an app created from an older manifest:* two settings
arrived with the rich-message support and are worth the one-time
click — under **Interactivity & Shortcuts**, turn Interactivity on
(present_choices buttons report their clicks over Socket Mode; no
request URL is needed), and under **OAuth & Permissions** add the
`files:write` scope and reinstall (long replies can then arrive as
files). Neither blocks the upgrade: without them, typed answers
still answer a choices question and long replies post as chunks.
Apps serving a bridge channel also need the `message.channels`
event and the `channels:history` scope (the scope gates the event
subscription; the service never reads channel history).

## Phase 5 — Write the configuration and verify

Preferred: run the built-in setup, which asks the same questions and
writes the files for you:

```sh
./target/release/rust-supervisor-prototype --setup
```

Drive it with the user's Phase 3 answers and the Phase 4 tokens.

Or write the files yourself: `.env` with `SLACK_BOT_TOKEN`,
`SLACK_APP_TOKEN`, `AGENT_ENGINE`, plus only the non-default overrides
(`AGENT_MODEL`, `SUBAGENT_MODEL`, `SUBAGENT_EFFORT`, and `<ENGINE>_BIN`
when a CLI is not on PATH); `identity.md` from the user's brief.
`AGENT_ENGINE` must be set explicitly: unset, the daemon defaults
to `mock` and then refuses `mock` in daemon mode. See `README.md`
for the full key list.

Then wire the skills. The machine's skills live in one shared
directory — `~/.agents/skills`, one folder per skill — and an engine
finds them only if its own discovery is pointed there explicitly.
Files on disk are not discovery; never rely on an engine's
auto-discovery happening to reach them. Per engine:

- **Kimi Code:** set `extra_skill_dirs = ["<home>/.agents/skills"]`
  in `~/.kimi-code/config.toml` (and in `~/.kimi/config.toml` when
  that legacy file exists). The config is read at every launch, so
  the front end and the sub agents both inherit it.
- **agy (Antigravity CLI):** link its user skills directory to the
  shared one: `ln -s ~/.agents/skills ~/.gemini/antigravity-cli/skills`
  (create the link only if that path does not already exist).
- **Claude Code:** link the shared skills into `~/.claude/skills`
  (the directory itself, or each skill folder).
- **Codex:** reads `~/.agents/skills` natively — no wiring, but the
  probe below is still required.
- **Pi:** current Pi (≥ 1.4) discovers `~/.agents/skills` natively
  and merges `~/.pi/agent/skills` (per-skill symlinks into the
  shared directory work there). No wiring on a current Pi — but
  the probe below is still required, and on a Pi that does not see
  the shared directory, populate `~/.pi/agent/skills` with symlinks
  to it. Note the engine an instance actually runs is its service
  configuration, not its name or its history: an agent born on one
  engine may have been switched to another since — check the
  configuration before wiring (or blaming) the wrong engine.

Never copy skill files into the agent's workspace: the shared
directory is the single source, so a skill updated once is updated
for every agent on the machine.

Then verify:

```sh
./target/release/rust-supervisor-prototype --selftest
```

It must print `SELFTEST_OK` through the chosen engine. If it fails,
read the error before changing anything: a quota/429 error
means the subscription window is exhausted (wait for its reset — do
not switch engines to dodge it without the user's word); `spawn …
ENOENT` means the binary is not on PATH (set `<ENGINE>_BIN`).

Finally, prove the skills wiring with a cold session through the
chosen engine, from the agent's working directory — ask it to list
the skills it can see, and to quote the description of one by name
(pick a skill you know is in the shared directory). Setup is not
complete until that probe passes: an agent that cannot name a skill
it can see does not have skills, whatever the disk says. A quota
error defers the probe to the window's reset — it does not waive it.

## Phase 6 — Install the service and say hello

The binary reads configuration from the process environment only —
it loads no dotenv file itself. The service definition is what
injects the environment, and the two templates show the two routes:

On Linux:

- Adjust paths and user in `agent.service`, install it to
  `/etc/systemd/system/`, `daemon-reload`, `enable --now`. The
  template sets `EnvironmentFile=` to the deployment's `.env` and
  `KillMode=process` so supervised tmux sessions outlive the
  service.
- Check the journal: it logs the authenticated bot, the engine, and
  the service loop starting, without errors.

On macOS:

- Adjust `AGENT_DIR` in `agent.plist`, copy it to
  `~/Library/LaunchAgents/com.miombo.agent.plist`, then
  `launchctl load ~/Library/LaunchAgents/com.miombo.agent.plist`.
  The template runs `/bin/sh -c` with a wrapper that sources
  `.env` before execing the binary — launchd has no
  EnvironmentFile, and this is the injection path.
  Check `agent.out.log` / `agent.err.log` in the deployment
  directory: the daemon logs to stderr, so its startup lines
  (authenticated, engine, service loop, socket hello) appear in
  the error log.
- This must be a LaunchAgent, not a LaunchDaemon: only a
  LaunchAgent runs inside the user's session, so the service sees
  the user's own engine logins (e.g. `~/.claude`) and home
  directory. A daemon runs as root and the agent's engine turns
  will fail to authenticate even though the user is signed in.
- A Mac is a laptop, not a server: while it sleeps, or is away
  from its network, the agent is dark — no heartbeat turns fire
  and no supervision runs. Conversations and state survive on
  disk and resume on wake, but a Mac-hosted agent cannot promise
  the always-on supervision a server host gives. Say this plainly
  to the user before they choose a Mac as the host; if they want
  always-on, point them at an always-on machine instead.
- Have the user DM the bot in Slack. If anything was unconfigured it
  runs the setup conversation there — complete it with the same
  choices. Otherwise the agent greets them in character.
- Finish with a real delegation test: ask the agent something that
  needs a sub agent and confirm a tmux session runs and the result
  comes back in the agent's voice. Then report to the user: engine,
  models, and that their agent is live.

Replacing a running binary fails with "Text file busy" — stop the
service first, then copy, then start. Binaries are per-architecture:
never copy a Linux build to a Mac or the reverse; build on the host.

## Troubleshooting

- **Selftest hangs with no output** — an engine CLI is waiting on
  stdin. The service already spawns engines with stdin wired to
  /dev/null; if you see this from a hand-rolled test command, that
  is why.
- **Daemon exits at once: unknown AGENT_ENGINE 'mock'** — no
  engine is configured. Set `AGENT_ENGINE` explicitly (or the
  unit's `Environment=` line); unset is not a usable default.
- **The agent answers but mentions machinery** — that is an identity
  problem, not a code problem: strengthen `identity.md`. It is read
  fresh at every new conversation; no restart is needed.
- **Quota errors mid-conversation** — the agent replies with a
  quota-aware message naming the limit. The fix is time (the window
  reset) or the user buying extra usage on that subscription — their
  call, never yours to route around silently.
- **Configuration changes later** — nobody edits `.env` by hand. The
  user tells the agent ("use the stronger model for your sub agents")
  and the agent applies it itself.
- **The agent doesn't know a skill that exists on the machine** —
  its discovery was never wired, or the wiring rotted. Files on disk
  are not discovery. Redo the Phase 5 wiring for its engine and
  re-run the cold-session probe until the agent can name the skill.
- **macOS: engine turns fail to authenticate though the user is
  signed in** — the service is almost certainly running as the
  wrong user: a LaunchDaemon (root) instead of a LaunchAgent, or
  a service whose HOME is not the user's home. The engine CLIs
  read their logins from the user's home directory; run the
  service as that user and confirm with that user's
  `claude auth status` (or the equivalent for the engine in use)
  before blaming the login itself. Signing into claude.ai in a
  browser is not a CLI login — the CLI's own sign-in flow must
  complete.
- **macOS: the agent goes quiet for hours, then resumes** — the
  Mac slept. This is the laptop trade-off in Phase 6, not a bug:
  nothing runs while it sleeps, and the heartbeat resumes on
  wake. If the user needs always-on supervision, move the agent
  to an always-on host.
