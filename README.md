# Agent

A personal agent that lives in your Slack: it answers questions
directly, and for real work it briefs its own sub agents — full
interactive agent sessions running in tmux — then supervises them,
steers them, and reports back in its own voice until the work is done.
Who the agent is (its name, character, voice) is a single file you hand
it at birth; everything else — the engine it thinks with, the models
its parts run on — is configuration you change by talking to it.

## Setup

Copy paste this prompt to your agent:

```
Set up Agent from https://github.com/MiomboAI/Agent on this machine, following its INSTALL.md as your playbook. Clone the repo, then detect which supported engine CLIs are installed and signed in here (agy, Kimi Code, Pi). If none are usable, stop and explain my options for installing one instead of improvising. Ask me — conversationally, one decision at a time — which engine to run, which model to use for each role (conversation, sub agents, heartbeat; recommend sensible defaults from what is installed), and who the agent should be (its name and character). Then write the configuration and identity file, install and start the service, walk me through the Slack app creation steps at the moment I need to click, and finish by running the verification selftest and having the agent introduce itself in Slack. Do not ask me to edit files or run commands myself — you do everything except answer your own questions and click Slack's pages for me.
```

That's the whole procedure from the human side: give the prompt to an
agent you already run (Claude Code, Codex, any agent with a terminal),
answer its questions, click through the Slack app creation when it
hands you that step, and meet your agent in Slack. [INSTALL.md](INSTALL.md)
is the playbook the agent follows — it is written for agents, and it
assumes no human ever reads it, though curious humans are welcome to.

## Layout

- `supervisor.js` — the entire service. Node 24, zero npm dependencies
  (global `fetch` + `WebSocket` only).
- `agent.service` — systemd unit (Linux).
- `agent.plist` — launchd LaunchAgent template (macOS).
- `identity.example.md` — a complete example identity; your agent
  copies it to `identity.md` and makes it your agent's own during
  setup.
- `status-lines.example.json` — the Slack "is thinking / is working"
  loading phrases are persona too: copy to `status-lines.json` and
  give them the agent's flavor, or omit the file for neutral defaults.
- `slack-app-manifest.yaml` — the Slack app definition (scopes, events,
  Socket Mode); the app is created from it instead of clicking through
  settings screens.
- `.env.example` — the complete configuration template. The real `.env`
  is never committed — and after setup, nobody edits it by hand anyway:
  configuration changes are made by talking to the agent.
- `INSTALL.md` — the setup playbook, written for the installing agent.
  `ARCHITECTURE.md` — the design and the lessons it encodes.

## How it behaves

- DMs: answered. Channels: answered only when @mentioned, in thread.
- One continuous engine conversation per thread — in DMs the
  conversation spans the whole DM channel — bootstrapped with the
  identity text followed by the operating rules. (The authoritative
  statement of the behavior rules is `OPERATING_RULES` in
  `supervisor.js`.)
- Tools: `tmux_create`, `tmux_send`, `tmux_read`, `tmux_list`,
  `tmux_kill` — only ever against the agent's own sessions — plus
  `config_get` / `config_set`, how the agent reads and changes its own
  configuration when you ask it to in conversation, and
  `present_choices`, which puts a genuine decision to you as buttons.
- Slack rendering: replies are converted from the markdown models
  write to the mrkdwn Slack renders, in code, on every post — bold,
  headings, links, strikethrough, task lists, with code spans left
  literal. A reply carrying a table is posted as a native markdown
  block; a very long reply arrives as an attached file with its
  opening as the message; a decision offered through
  `present_choices` is answered by tapping a button (or typing the
  answer — both count the same).
- Skills: the agent and its sub agents use the machine's shared
  skills directory (`~/.agents/skills`). Setup wires the chosen
  engine's discovery to it explicitly and proves the wiring with a
  cold-session probe — an agent that cannot name a skill it can see
  is not set up, whatever files the disk holds.
- Long work: an immediate acknowledgment in the agent's own words, then
  supervision on a heartbeat: a deterministic check compares each sub
  agent's screen and wakes the agent only when something changed, a
  sub agent finished, or a rare long-idle escalation trips (one look
  after 2 hours unchanged, backing off 4h, 8h, then silence until
  something changes) — the agent never spends model calls discovering
  that nothing happened.
- While it works, the thread shows a live status indicator
  ("is thinking..." rotating through contextual loading messages, then
  "is working on it...") via Slack's assistant thread status API —
  including how many sub agents are currently running, which stays
  visible while the agent is waiting on them.
