# Install — from zero to a running agent

Everything needed to stand this agent up on a fresh host, without any
other documentation. Design rationale lives in
[ARCHITECTURE.md](ARCHITECTURE.md); this file is the procedure.

## 0. Host prerequisites

- A Linux host that can stay on (the agent is a long-lived service).
- Node.js 24 and `tmux`:

  ```sh
  node --version   # v24.x
  tmux -V
  ```

- The Antigravity CLI (`agy`) installed on the host. Sign it in with the
  subscription account the agent will ride on, then verify a one-shot
  call works before going further:

  ```sh
  agy --print="Say OK" --output-format json
  ```

  Note the binary's path (`which agy`); if it is not on the service
  user's PATH, set `AGY_BIN` to the full path in §2.

## 1. Create the Slack app

1. Go to https://api.slack.com/apps → **Create New App** → **From a
   manifest** → pick the workspace → paste
   [`slack-app-manifest.yaml`](slack-app-manifest.yaml) → Create.
2. Under **Basic Information**, set the app name and upload the icon —
   this is your agent's face in Slack; do it before installing so the
   first install is the only install.
3. Under **Basic Information → App-Level Tokens**, generate a token
   with the `connections:write` scope. This is the `xapp-` token.
4. **Install App → Install to Workspace** and authorize. Copy the bot
   token (`xoxb-`) from **OAuth & Permissions**.

The manifest already enables Socket Mode, the five bot scopes, the
two bot events, and the App Home messages tab (DMs) with the home tab
off. Changing scopes or events later forces a reinstall; the manifest
is the complete set the service uses.

## 2. Configure this project

```sh
git clone https://github.com/derekblair/tmux-supervisor.git
cd tmux-supervisor
cp .env.example .env
```

Fill in `.env` (keep `#` comments on their own lines — a trailing
comment becomes part of the value):

```
# from step 1.4
SLACK_BOT_TOKEN=xoxb-...
# from step 1.3
SLACK_APP_TOKEN=xapp-...
```

Then write the agent's identity:

```sh
cp identity.example.md identity.md
```

Edit `identity.md` until it describes *your* agent — the example file's
comments explain what to cover. This file is the agent's character; the
service supplies the operating rules. `identity.md` and `.env` are
git-ignored: identities and tokens are deployment data, not code.

### Configuration reference

Every setting, with its default. Values come from the real environment
or from `.env` — the environment wins — and `.env` is loaded before
anything reads it, `--selftest` included.

| Variable | Default | Notes |
|---|---|---|
| `SLACK_BOT_TOKEN` | — (required) | The `xoxb-` bot token. |
| `SLACK_APP_TOKEN` | — (required) | The `xapp-` app-level token (Socket Mode). |
| `AGY_BIN` | `agy` | The engine binary, found on PATH; a full path works too. |
| `AGY_MODEL` | `gemini-4-argon-high` | The model the supervisor and its children run. |
| `AGY_TIMEOUT_MS` | `300000` | Per-turn engine timeout. |
| `AGENT_SESSION_PREFIX` | `agent` | Namespace prefix for the agent's tmux sessions. |
| `AGENT_ENV_FILE` | `.env` beside `supervisor.js` | Selects the env file; set it in the real environment (it chooses what gets loaded). |
| `AGENT_IDENTITY_FILE` | `identity.md` beside `supervisor.js` | The identity file read at each new conversation. |

## 3. Smoke test the engine path

```sh
node supervisor.js --selftest
```

Expected: log lines confirming the offline parser checks and the
preflight (tmux found, identity read), then a JSON line whose response
is `AGENT_SELFTEST_OK`. This proves the protocol code, the host, the
`agy` sign-in, and the model all work before Slack is involved. If it
fails, fix the layer it names first — nothing above it can compensate.

## 4. Run it as a service

One decision before you activate: **the trust policy.** This agent's
operating rules treat every workspace member as trusted — anyone can
direct it, including having it run sessions, with no quota. That is
the right posture for a private team workspace and the wrong one for a
public-facing bot (see ARCHITECTURE.md, "Trust policy"). Know which
workspace you are installing into.

```sh
sudo cp tmux-supervisor.service /etc/systemd/system/
```

Edit the unit first if your clone path or service user differs from
`/root/projects/tmux-supervisor` / root. (For a non-root install, a
systemd *user* unit works too: set `User=` away, point the paths at
your clone, place the unit in `~/.config/systemd/user/`, and enable
lingering so it runs unattended.) Then:

```sh
sudo systemctl daemon-reload
sudo systemctl enable --now tmux-supervisor
journalctl -u tmux-supervisor -f
```

A healthy start logs, in order: `Authenticated as ...`, `heartbeat
armed (5m cycle)`, `socket connecting`, `socket open`, and a hello
from Slack. Identity loads later, when each new conversation starts —
a warning appears then, and only if `identity.md` is missing.

(Without systemd, `node supervisor.js` runs fine in the foreground —
the service is one file with no build step.)

## 5. Verify in Slack

1. DM the app from the App Home messages tab: ask something simple. The
   thread shows the status indicator while it thinks, then the answer.
2. `/invite` it into a channel and @mention it: it answers in thread.
   Untagged channel chatter is ignored by design.
3. Give it a substantial task and watch the pattern: an acknowledgment
   in its own words, a working status indicator, then the full report
   when the work completes — possibly several minutes later, via the
   heartbeat, if the task outlives the first turn.

## 6. Operating it

- **Logs:** `journalctl -u tmux-supervisor`. Every turn, tool call,
  status failure, and heartbeat decision is logged; user-facing
  messages are not the log.
- **Change the identity:** edit `identity.md`. New conversations pick
  the new identity up automatically — no restart needed. Existing
  conversations keep the identity they started with; to re-bootstrap
  one, stop the service, delete its entry in
  `state/conversations.json`, and start the service again.
- **State:** `state/` holds conversations, session metadata, and the
  supervision registry; `runtime/` holds per-session workdirs. Deleting
  `state/conversations.json` resets all conversational memory.
- **Restart safety:** tmux sessions survive service restarts — the
  unit sets `KillMode=process`, so stopping the service does not kill
  the tmux server or the sessions it holds — and the supervision
  registry is on disk, so in-flight supervision resumes.

## Troubleshooting

- **Bot online but silent in DMs:** the App Home messages tab is off, or
  the app was never installed to the workspace. Check the manifest
  settings and reinstall.
- **Answers DMs but ignores channel tags:** it is not a member of the
  channel. `/invite` it.
- **`missing_scope` in logs:** the installed app predates a scope in the
  manifest. Reinstall the app to the workspace.
- **Status indicator never appears:** statuses ride the
  `assistant.threads.setStatus` method and fail silently by design —
  check the log for `setStatus failed`. The usual cause is a thread the
  app cannot post to.
- **Selftest passes but turns fail with function-call errors:** the
  engine's conversation history for that thread is corrupt. Delete the
  thread's entry in `state/conversations.json`; the service also fails
  over to a fresh conversation automatically after one retry.
- **The agent greets you by your user ID:** Slack's `users.info`
  returns `user_not_found` for some accounts (workspace owners among
  them). Add a display-name override in `state/user-names.json`, e.g.
  `{ "U0123ABC": "Alice" }`, and restart.
