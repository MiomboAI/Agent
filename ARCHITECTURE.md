# Architecture — how Seven works

Seven is a specific character — Seven of Nine — embodied by a specific
machine: **a thin service that turns a conversational LLM into the
supervisor of full interactive agent sessions, using tmux as the only
tool surface.** The service is a single Node.js file (~800 lines, zero
npm dependencies). All of the intelligence belongs to the model; the
service contributes transport, a tool loop, supervision timing, and
guardrails.

She runs in Slack, powered by the Antigravity CLI (`agy`, Gemini 4 Argon
High) on a Google AI Ultra subscription. This document encodes her design
so she can be maintained and recreated faithfully. The pattern underneath
generalizes, but nothing here is a blank template: the persona, the voice
rules, and the presentation discipline are Seven's own, and they are
load-bearing parts of the design, not decoration.

## Components

| Piece | What it does |
|---|---|
| Transport | Slack Socket Mode (outbound WebSocket; no public URL, no web server). Answers DMs; in channels, answers only when @mentioned; replies in thread. |
| Conversation engine | One `agy --print` call per turn, one continuous conversation per Slack thread (per DM channel for DMs). Conversation IDs persist in `state/conversations.json`. The persona/instructions text is prepended to the first turn of each conversation — it is the agent's only "programming". |
| Tool layer | Five verbs, all tmux: `tmux_create`, `tmux_send`, `tmux_read`, `tmux_list`, `tmux_kill`. Scoped to sessions the agent owns (the `seven-*` namespace). |
| Child sessions | Each created session is a full interactive `agy` agent in its own work directory, launched with `--dangerously-skip-permissions` (yolo). Briefs are delivered as a `TASK.md` file in the workdir plus a short typed instruction. |
| Supervision | Immediate acknowledgment for long work; a soft limit that wraps up long turns; a 5-minute heartbeat that keeps supervising live sessions after the turn ends. Registry in `state/supervision.json`. |
| Guardrails | One retry per failed engine turn; fresh-conversation failover when a resumed conversation is corrupt; an output sanitizer on every message posted to a user. |

## The turn loop

1. A Slack event arrives and is enqueued on its thread's serial queue.
2. The service calls the engine with the thread's conversation ID (or the
   persona + first message for a new thread).
3. The reply is either prose — posted as the answer, turn over — or a tool
   directive: a single line `SEVEN_TOOL_CALL {"tool":"...","args":{...}}`.
4. The service executes the directive and returns the result to the model
   as its next turn. Repeat, up to 25 tool calls per user message.
5. If sessions created during the turn are still alive when it ends, the
   thread is registered for heartbeat supervision.

Why a marker line instead of bare JSON: the engine has its own native
function-call machinery, and bare-JSON replies collide with it in
conversation history (see Lessons). The marker keeps the agent's tool
calls unmistakably separate. The parser brace-matches the JSON object, so
prose before the marker (an acknowledgment) and after it (a report the
model mistakenly combined with a call) are both captured and handled —
never posted raw.

## Supervision model

The agent is a foreman, not a worker. It briefs children, watches their
panes, steers them (sends text/keys, answers their questions), harvests
results, kills finished sessions, and reports to the user in its own
voice. The machinery is never mentioned to users: results are presented
as the agent's own work, conversationally and in full.

Timing rules that keep users out of the dark:

- **Acknowledge immediately.** When work will take more than a few
  moments, the agent's first reply carries one brief sentence for the user
  before the tool line; the service posts it at once.
- **Soft limit (~150 s).** A turn that runs long with live sessions is
  told to wrap up with a brief user message. Supervision continues via
  the heartbeat; the user is never held hostage by a silent loop.
- **Heartbeat (5 min).** For each registered thread, the service wakes
  the agent's conversation with a `[Heartbeat]` prompt: read your
  sessions, steer any that are stuck, collect results. It replies with a
  user update only when there is real progress, a result, or a question;
  otherwise it replies `NO_UPDATE`, which the service suppresses. When no
  sessions remain alive, the thread is deregistered.

## State

All state is small JSON files under `state/` — no database:

- `conversations.json` — thread key → engine conversation ID.
- `tmux-sessions.json` — session metadata (creator, channel, brief).
- `supervision.json` — heartbeat registry (thread, posting target,
  sessions, task summary, last check).
- `user-names.json` — display-name cache/overrides.

Runtime working data lives under `runtime/` (engine cwd and per-session
workdirs, including `TASK.md` briefs). tmux holds the sessions
themselves, so child work survives service restarts.

## Lessons (each one cost a real failure)

1. **Fresh directories trigger the engine's workspace-trust prompt**, and
   the first typed text gets consumed by it. Accept it programmatically
   after spawn, and confirm the TUI composer is live before sending the
   brief. A follow-up "is the instruction still sitting in the composer"
   check + one more Enter covers the race.
2. **Interactive children stall at per-command permission menus.** A
   supervisor agent pressing arrow keys at a numbered menu selects
   "No" as often as "Yes". Launch children yolo
   (`--dangerously-skip-permissions`). If a menu ever does appear: it is
   a numbered list with "Yes" preselected — Enter alone approves.
3. **Long text garbles in a TUI composer.** Anything over ~1800 chars is
   written to a file in the session workdir and delivered as a short
   "read this file" instruction instead.
4. **Engine conversation history can poison itself.** The engine
   validates prior turns on resume; one malformed entry makes every
   later resume fail with a function-call parse error. Defenses: the
   marker protocol (keeps tool calls out of the engine's machinery),
   one retry, then failover to a fresh conversation seeded with a recap
   of the user's current message. The new conversation ID replaces the
   poisoned one.
5. **A "final reply only" design reads as silence.** A supervised task
   ran ~7 minutes with the user hearing nothing, and the user reasonably
   concluded the bot was dead. The acknowledgment sentence, the soft
   limit, and the heartbeat exist because of this.
6. **Models combine tool calls with prose.** One reply carried a tool
   call and the final report together; a strict parser failed on it and
   the raw reply — tool JSON and all — was posted to the user. The
   parser now splits mixed replies, corrects the model in-band, and a
   sanitizer strips tool markup from every outbound message as a
   backstop. Persona rule, for the same reason: never combine a tool
   call with an answer; the acknowledgment sentence is the only prose
   that may accompany one.
7. **Children are the capability.** The supervisor itself has no shell,
   no web, no API clients. Asked "what Linear tickets are open", it
   briefed a child; the child found the API key on the host, queried
   Linear, and produced the data; the supervisor edited for readability
   and reported. Design the supervisor's judgment (briefing, steering,
   quality control) — the children's native tooling does the rest.

## Recreating Seven

To stand Seven up on a new host or in a new workspace:

1. Create her Slack app (Socket Mode on; bot scopes `app_mentions:read`,
   `chat:write`, `channels:history`, `groups:history`, `im:history`,
   `im:write`, `users:read`; events `app_mention`, `message.channels`,
   `message.groups`, `message.im`; App Home messages tab enabled). Her
   display name is Seven; her icon is the Seven of Nine portrait.
2. Copy `.env.example` to `.env` with the bot (`xoxb-`) and app (`xapp-`)
   tokens. Tokens live only there — never in code or git.
3. Sign the host into `agy` with the subscription account; set
   `AGY_MODEL` if not using the default.
4. The `PERSONA` constant in `seven.js` is Seven herself — her identity,
   voice, tool protocol, and presentation rules in one text. Port it
   whole. The tool-protocol and machinery-concealment sections are
   load-bearing, and the voice sections are the character; neither is
   optional trim.
5. Adjust the systemd unit's paths/user, `systemctl enable --now`.
6. Her trust policy is her owner's standing ruling: every member of the
   workspace is trusted to direct her, and there is no session quota.
   That posture is part of how she operates in her home workspace; a
   different deployment context should re-decide it deliberately in
   `handleMessage`, not discover it by accident.

Implementation notes for whoever maintains her: the engine is touched in
exactly two places (`runAgy` for her one-shot turns, `tmux_create` for
her child sessions), and Slack in `slackApi`, `handleMessage`, and the
posting helpers — the rest of the file is the supervision machine itself.
