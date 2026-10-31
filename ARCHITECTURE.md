# Architecture — a chat-fronted supervisor agent

The pattern: **a thin service that turns a conversational LLM into the
supervisor of full interactive agent sessions, using tmux as the only
tool surface.** The service is a single Node.js file with zero npm
dependencies. All of the intelligence belongs to the model; the
service contributes transport, a tool loop, supervision timing, identity
bootstrapping, and guardrails.

This edition runs the agent in Slack, powered by one of six agent CLIs
("engines" — agy, Kimi Code, Pi, Claude Code, Codex) on the user's own
subscription account. The transport and the engine are replaceable in a
handful of places; the supervision design is the substance.

## Components

| Piece | What it does |
|---|---|
| Transport | Slack Socket Mode (outbound WebSocket; no public URL, no web server). Answers DMs; in channels, answers only when @mentioned; replies in thread. |
| Thread status | `assistant.threads.setStatus` — Slack's typing-indicator analogue for agent apps. Shows a live status with rotating loading messages while the agent thinks and works. While sub agents are running, the status line carries their count (`· 2 sub agents`) and is re-applied on the heartbeat tick, so a thread whose agent is idle-waiting on its sub agents still shows the work is alive. Needs only the `chat:write` scope the app already has. Slack clears it automatically when the app posts a reply, so mid-work posts re-apply it; it clears for good when supervision completes. Pure decoration: best-effort, never fails a turn. |
| Identity bootstrap | When a new conversation starts, the service reads `identity.md`. Its text — who the agent is, its voice, its context — is prepended, ahead of the built-in operating rules, to that conversation's first turn. |
| Conversation engine | One one-shot engine call per turn behind a single adapter interface, one continuous conversation per Slack thread (per DM channel for DMs). Conversation IDs persist in `state/conversations.json`. Every engine's resume accepts a different model than the session was created with (verified on the five pre-muse engines; muse cross-model resume is untested, and Worf runs muse-wonder-full-1.0 in both slots so it never arises there), so the heartbeat may run a cheaper model inside the same conversation. |
| Operating rules | Built into the service: the tool protocol, supervision duties, the acknowledgment and heartbeat discipline, and the presentation rules (never expose the machinery; actually converse). Identity-independent. |
| Tool layer | Five tmux verbs — `tmux_create`, `tmux_send`, `tmux_read`, `tmux_list`, `tmux_kill` — scoped to sessions the agent owns (a configurable prefix, default `agent-*`), plus `config_get` / `config_set`, how the agent reads and changes its own configuration when its user asks. |
| Child sessions | Each created session is a full interactive agent (the sub-agent slot's engine and model) in its own work directory, launched with permissions pre-approved in whatever way that engine allows. Briefs are delivered as a `TASK.md` file in the workdir plus a short typed instruction. Each engine adapter supplies its child's launch arguments, first-run trust handling, and ready signal — the TUIs differ in all three. |
| Supervision | Immediate acknowledgment for long work; a soft limit that wraps up long turns; a 5-minute heartbeat that keeps supervising live sessions after the turn ends. Registry in `state/supervision.json`. |
| Guardrails | One retry per failed engine turn; fresh-conversation failover when a resumed conversation is corrupt; an output sanitizer on every message posted to a user. |

## Identity bootstrapping

The agent's identity is **data, not code** — because the first version of
this system hardcoded a character into the service, and every identity
change meant a code edit plus wiping every conversation by hand.

How it works:

1. `identity.md` holds the identity in second person: who the agent is,
   its voice and manner, its context (workspace, people, operator), and
   its honesty rules. `identity.example.md` is a complete working
   example with guidance comments.
2. When a new conversation starts, the service reads it and composes
   the bootstrap text: **identity first, operating rules second.** The
   identity frames who is speaking; the rules then tell it how it may
   act. Because the read happens per conversation, identity edits take
   effect on new conversations with no restart.
3. The bootstrap text is prepended to the first turn of each *new*
   conversation. A conversation keeps the identity it was bootstrapped
   with for its whole life — identity changes roll out per thread, not
   mid-conversation.
4. To re-bootstrap a thread (to force the current identity onto it, or
   to recover it), stop the service, delete its entry in
   `state/conversations.json`, and start again; its next message starts
   a fresh conversation under the current identity. Restarting alone
   never re-reads identity into an existing conversation.
5. If `identity.md` is missing, the service logs a warning and runs with
   operating rules only — functional, but nobody in particular.

Keep identity and operating rules separate. Identity text that tries to
restate the tool protocol rots quickly; protocol changes belong in the
service, where they are tested.

## Engines and configuration

One interface, six adapters. A conversation adapter knows how to run
a one-shot turn (spawn the CLI with stdin wired to a /dev/null file
descriptor — see the lessons), parse its machine-readable output into
`{response, conversation_id, served?}`, and report the model that
actually served the turn when the CLI discloses it. A child adapter
knows its TUI's launch arguments, trust prompt, and ready signal.

There are exactly **two points of configuration**:

- **The front end** — one fast model serving both the conversation
  and the heartbeat (the same conversation, so one model).
- **The back end** — the most powerful model available, running the
  tmux sub agents. Sub agents may use a different engine entirely;
  child sessions are independent.

Each engine ships a default pair (agy: Gemini 3.8 Flash High / Gemini
4 Argon High; Claude: Sonnet 5.5 / Opus 5.5; Codex: GPT 6.1 Sol /
GPT 6 Astra; Pi: GLM 5.3 Flash / GLM 5.3 at max effort; Kimi: K3 / K3.1 Pro
Highspeed). The front end also engages the engine's fast mode where
one exists: Codex runs its priority service tier (the tier its
interactive /fast toggles), and Claude - which has no fast switch in
print mode - runs its front end at low effort. A heartbeat override exists but is not a
presented setting. Configuration is set three ways, all through one
write path (`persistEnv`): the installing agent's setup (`--setup`),
the agent's own first-boot setup conversation in Slack, and the
agent's `config_set` tool when its user asks in conversation.
Detection (`--detect`) establishes what a machine can actually run —
setup offers only engines that are installed.

## The turn loop

1. A Slack event arrives and is enqueued on its thread's serial queue.
2. The service calls the engine with the thread's conversation ID (or
   the bootstrap text + first message for a new thread).
3. The reply is either prose — posted as the answer, turn over — or a
   tool directive: a single line `AGENT_TOOL_CALL {"tool":"...","args":{...}}`.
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
never posted raw. A directive that cannot be parsed at all is a third
outcome — a protocol error: the model is corrected in-band and re-issues
it, and the malformed text never reaches the user.

## Supervision model

The agent is a foreman, not a worker. It briefs children, watches their
panes, steers them (sends text/keys, answers their questions), harvests
results, kills finished sessions, and reports to the user in its own
voice. The machinery is never mentioned to users: results are presented
as the agent's own work, conversationally and in full.

Timing rules that keep users out of the dark:

- **Acknowledge immediately.** When work will take more than a few
  moments, the agent's first reply carries one brief sentence for the
  user before the tool line; the service posts it at once.
- **Soft limit (~150 s).** A turn that runs long with live sessions is
  told to wrap up with a brief user message. Supervision continues via
  the heartbeat; the user is never held hostage by a silent loop.
- **Heartbeat (5 min, deterministic first).** Every 5 minutes the
  service hashes each registered session's pane (visible screen, footer
  excluded) and compares it with the hash from the last model check. A
  model turn runs only when something actually warrants one: a pane
  changed, a session ended or the set changed, or the first cycle after
  registration. When a turn runs, the agent's conversation is woken with
  a `[Heartbeat]` prompt: read your sessions, steer any that are stuck,
  collect results. It replies with a user update only when there is real
  progress, a result, or a question; otherwise it replies `NO_UPDATE`,
  which the service suppresses. When no sessions remain alive, the
  thread is deregistered.
- **No recurring forced check.** An unchanged pane earns silence, not a
  periodic model turn — a forced every-third-cycle check once burned a
  full day of turns re-reading a finished session nobody killed. The one
  idle exception: after 2 hours unchanged, a single escalation turn
  looks for a child hung with a static screen; further escalations back
  off exponentially (4h, 8h), and after the third the service stays
  silent until something changes. Any real activity — a pane change, a
  session ending, a new session, a user turn — resets the idle clock
  and the escalation count.

## State

All state is small JSON files under `state/` — no database:

- `conversations.json` — thread key → engine conversation ID.
- `tmux-sessions.json` — session metadata (creator, channel, brief).
- `supervision.json` — heartbeat registry (thread, posting target,
  sessions, task summary, last check, pane hashes, idle clock and
  escalation count).
- `user-names.json` — optional display-name overrides, for accounts
  Slack's `users.info` cannot resolve (resolved names are also cached
  in memory for the life of the process).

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
   supervisor agent pressing arrow keys at a numbered menu selects "No"
   as often as "Yes". Launch children yolo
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
   backstop. Operating rule, for the same reason: never combine a tool
   call with an answer; the acknowledgment sentence is the only prose
   that may accompany one.
7. **Children are the capability.** The supervisor itself has no shell,
   no web, no API clients. Asked "what Linear tickets are open", it
   briefed a child; the child found the API key on the host, queried
   Linear, and produced the data; the supervisor edited for readability
   and reported. Design the supervisor's judgment (briefing, steering,
   quality control) — the children's native tooling does the rest.
8. **An engine CLI's stdin must be a real /dev/null file descriptor.**
   One engine (Pi) blocks forever reading a piped stdin that Node
   considers ended — and `execFile`'s stdin handling (default pipe,
   `input: ''`, even an explicit stdio `ignore`) does not deliver the
   EOF it waits for; the same command from a shell with `</dev/null`
   finishes in seconds. The bisection cost an afternoon. Every engine
   spawn therefore goes through a helper that wires stdin to an
   opened /dev/null fd. Assume every CLI has an equivalent quirk
   until its adapter is probe-verified.
9. **Trust dialogs are per-engine, and one of them defaults to "No".**
   Claude Code's first-run dialog preselects "No, exit" — the Enter
   reflex that accepts every other engine's dialog kills the child.
   Adapters carry their own trust handling and ready signals;
   generic TUI logic is a trap.
10. **A requested model is not necessarily the served model.** One
    engine remaps requested effort per model (ask for minimal, get
    low; ask one model for low, get high). Wherever a CLI discloses
    what actually served a turn, the adapter reports it and the
    service logs it — configuration you cannot verify is a hope, not
    a setting.
11. **Skills on the machine are not skills the agent has.** The
    fleet's skills sat in the shared directory on the same host the
    whole time, and the agent still did not know what one of them
    was: its engine's auto-discovery never reached that directory,
    its workspace held no skills folder, and nothing in its setup
    pointed anywhere. Presence plus a plausible discovery mechanism
    added up to zero discovered skills. The standard therefore wires
    discovery explicitly per engine (INSTALL.md Phase 5) and counts
    setup as complete only when a cold session can name a skill it
    can see — the same presence-is-not-proof rule as the model
    lesson above, applied to skills.
12. **Slack is not markdown — render at the boundary.** Agents emit
    GitHub markdown; Slack renders mrkdwn and shows the markdown
    literally, asterisks, hashes, pipes and all. Telling the model
    to write differently is not a fix (it drifts back within a
    conversation); the outbound path converts deterministically —
    markdown to mrkdwn at the posting boundary (`postText`), code
    spans untouched, tables flattened for plain text and escalated
    to a native markdown block when they fit one message. The
    conversion must live at that one boundary and nowhere upstream:
    the first production tap test (2026-10-26) found every table
    arriving as flattened em-dash lines because the reply paths
    pre-converted through the same converter before `postText`'s
    table check could see the raw pipes — the escalation was dead
    code behind its own fallback, and only a human tapping through
    caught it. Callers hand `postText` the reply with tool markup
    stripped and markdown intact; Slack itself then normalizes a
    table-bearing markdown block into native table blocks. Structure gets blocks,
    not dialect tricks: a genuine decision is a `present_choices`
    tool call rendered as buttons whose click returns as the user's
    next message, and a reply long enough to bury a thread travels
    as a file with its opening as the summary. Both rich paths
    degrade gracefully — an app without Interactivity enabled never
    reports clicks (typed answers still work) and one without the
    files scope falls back to chunked text — because capabilities
    configured at app creation cannot be assumed of every install.

## Deployment

The procedure lives in [INSTALL.md](INSTALL.md) — app creation from the
manifest, configuration, the service, verification, troubleshooting.
Two design-level decisions belong here rather than there:

## Trust policy

Decide it deliberately. The built-in operating rules assume a trusted
workspace: every member may direct the agent, including creating
sessions, with no session quota. That is the right posture for a
private team workspace and the wrong one for a public-facing bot —
gate tool use by user ID in `handleMessage` if your context differs.

## Swapping the engine or the transport

A new engine is one adapter in the `ENGINES` registry: a `runTurn`
(one-shot semantics + output parsing + the served-model receipt), a
`childArgv`, a `trustKeys`, a `readyDetect`, a default model pair,
and a detection entry (binary locations, a sign-in heuristic, install
advice). Probe the CLI first — print mode, JSON shape, resume
semantics, model switching, TUI prompts — and write the adapter from
the measurements, not the docs; every engine in the registry has at
least one behavior its documentation does not mention. The service
uses Slack in `slackApi`, `handleMessage`, and the posting helpers
only.

## Bridge channel responses

Channels are mentions-only by default (`handleMessage` drops any
channel message that is not a mention). One channel may opt into
every-message responses: set `BRIDGE_CHANNEL_ID` to its channel ID
in the deployment's `.env`. For that channel only, non-mention
messages reach the agent, and each turn carries a system note
telling it to reply only if the message addresses it by name or
role, or it has something genuinely worth adding — otherwise to
reply with exactly `SILENCE`, which the service treats as a
deliberate no-post (no retry, no placeholder, no acknowledgement).
Top-level bridge messages get a channel reply; bridge thread
replies stay in their thread. Bot messages are already ignored
upstream, so bridge replies never trigger reply chains. Deployments
without `BRIDGE_CHANNEL_ID` are unaffected.
