# seven-agent

A chat-fronted supervisor agent: a small service that lets a conversational
LLM direct full interactive agent sessions through tmux, and keeps
supervising them on a heartbeat until the work is reported done.

The running instance is **Seven** — a Slack bot with a Seven of Nine
persona, powered by the Antigravity CLI (`agy`, Gemini 4 Argon High) on a
Google AI Ultra subscription, living on a single host with its child
sessions. It answers questions directly when it can, and for real work it
briefs a child session, supervises it, and reports back in its own voice —
the machinery is never mentioned to users.

**Read [ARCHITECTURE.md](ARCHITECTURE.md) for the design** — the turn
loop, the tool protocol, the supervision/heartbeat model, and the field
lessons the design encodes.

## Layout

- `seven.js` — the entire service. Node 24, zero npm dependencies
  (global `fetch` + `WebSocket` only).
- `seven-agent.service` — systemd unit.
- `.env.example` — required tokens (Slack bot + app tokens). The real
  `.env` is never committed.

## Quickstart

Prerequisites: Node 24, `tmux`, the `agy` CLI installed and signed in,
and a Slack app with Socket Mode enabled (scopes and events are listed
in ARCHITECTURE.md's reuse checklist).

```sh
cp .env.example .env   # fill in SLACK_BOT_TOKEN and SLACK_APP_TOKEN
mkdir -p app && cp seven.js app/
node app/seven.js --selftest   # prints SEVEN_SELFTEST_OK via the engine
sudo cp seven-agent.service /etc/systemd/system/  # adjust paths first
sudo systemctl enable --now seven-agent
```

Optional environment: `AGY_BIN`, `AGY_MODEL`, `AGY_TIMEOUT_MS`,
`SEVEN_ENV_FILE`.

## How it behaves

- DMs: answered. Channels: answered only when @mentioned, in thread.
- One continuous engine conversation per thread; persona and
  instructions are the `PERSONA` constant at the top of `seven.js`.
- Tools: `tmux_create`, `tmux_send`, `tmux_read`, `tmux_list`,
  `tmux_kill` — only ever against the agent's own `seven-*` sessions.
- Long work: an immediate acknowledgment, then 5-minute heartbeat
  check-ins that steer child sessions and post updates only when there
  is something worth saying.
