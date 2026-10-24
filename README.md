# tmux-supervisor

Run an agent in Slack that answers questions directly and supervises
longer work for you: a small service that lets a conversational LLM
direct full interactive agent sessions through tmux, supervise them,
and keep supervising on a heartbeat until the work is reported done.

The agent answers questions directly when it can. For real work it acts as
a foreman: it briefs a child session (a full interactive agent in its own
workspace), watches its screen, steers it, harvests the result, and
reports back in its own voice — the machinery is never mentioned to the
people it talks to.

**Who the agent is, is data.** Its identity is bootstrapped from an
`identity.md` file when each conversation starts — name, voice, context — while how it works
(the tool protocol, supervision discipline, presentation rules) is
operating rules built into the service. Give it a different identity file
and the same machine wakes up as someone else.

**Read [ARCHITECTURE.md](ARCHITECTURE.md) for the design** — the turn
loop, the tool protocol, identity bootstrapping, the supervision/heartbeat
model, and the field lessons the design encodes.

## Layout

- `supervisor.js` — the entire service. Node 24, zero npm dependencies
  (global `fetch` + `WebSocket` only).
- `tmux-supervisor.service` — systemd unit.
- `identity.example.md` — a complete example identity; copy to
  `identity.md` and make it your agent's own.
- `slack-app-manifest.yaml` — the Slack app definition (scopes, events,
  Socket Mode); create the app from it instead of clicking through
  settings screens.
- `.env.example` — the complete configuration template. The real `.env`
  is never committed.
- `INSTALL.md` — the from-zero setup procedure. `ARCHITECTURE.md` — the
  design and the lessons it encodes.

## Quickstart

**For a complete from-zero walkthrough, follow [INSTALL.md](INSTALL.md)**
— host setup, creating the Slack app from the included manifest,
tokens, the identity file, the systemd service, verification, and
troubleshooting. The short version:

Prerequisites: Node 24, `tmux`, the `agy` CLI installed and signed in to
a subscription account, and a Slack app with Socket Mode enabled (see
`slack-app-manifest.yaml`).

```sh
cp .env.example .env                 # fill in SLACK_BOT_TOKEN, SLACK_APP_TOKEN
cp identity.example.md identity.md   # then rewrite it as your agent
node supervisor.js --selftest        # prints AGENT_SELFTEST_OK via the engine
sudo cp tmux-supervisor.service /etc/systemd/system/  # adjust paths first
sudo systemctl daemon-reload
sudo systemctl enable --now tmux-supervisor
```

Configuration (environment or `.env`): the two Slack tokens, plus
optional `AGY_BIN`, `AGY_MODEL`, `AGY_TIMEOUT_MS`, and
`AGENT_SESSION_PREFIX` (the namespace prefix for the agent's tmux
sessions; default `agent`). INSTALL.md §2 is the full reference.

## How it behaves

- DMs: answered. Channels: answered only when @mentioned, in thread.
- One continuous engine conversation per thread — in DMs the
  conversation spans the whole DM channel — bootstrapped with the
  identity text followed by the operating rules. (The authoritative
  statement of the behavior rules is `OPERATING_RULES` in
  `supervisor.js`.)
- Tools: `tmux_create`, `tmux_send`, `tmux_read`, `tmux_list`,
  `tmux_kill` — only ever against the agent's own sessions.
- Long work: an immediate acknowledgment in the agent's own words, then
  5-minute heartbeat check-ins that steer child sessions and post
  updates only when there is something worth saying.
- While it works, the thread shows a live status indicator
  ("is thinking..." rotating through contextual loading messages, then
  "is working on it...") via Slack's assistant thread status API —
  including how many sub agents are currently running, which stays
  visible while the agent is waiting on them.
