# Architecture — Agent (Rust supervisor)

One binary, std threads, no async runtime. The modules:

| Module | Role |
| --- | --- |
| `transport.rs` | Slack Socket Mode: `apps.connections.open`, envelope acks, reconnect with capped backoff, `chat.postMessage` / `chat.update` / `files.uploadV2`, `users.info`, paginated `users.list`, thread status. |
| `conversation.rs` | Known conversation directory, membership checks, and cross-conversation tool arguments. |
| `people.rs` | Workspace identities, roster refresh policy, and people context supplied alongside the conversation directory. |
| `daemon.rs` | Service entry: `--daemon` / `--daemon --mock`, Socket Mode thread + heartbeat thread + secondary-cron loop, graceful SIGTERM/SIGINT, per-conversation FIFO turn dispatch (parallel across conversations, serial within each). |
| `app.rs` | Turn routing and the conversation lifecycle: DMs, mentions, bridge messages, setup conversation, turn queues, fallback retry. |
| `engine.rs` | Engine dispatch: one shared runner (stdin closed, capped output, JS error wording) plus one adapter per CLI — invocation argv, output dialect parse, resume id, served-model receipt, child TUI argv, trust-dialog keys, ready signal. |
| `tools.rs` | The `AGENT_TOOL_CALL` loop: directive parse, postable-ack judgement, malformed-directive correction (bounded), 25-call cap, 150s soft-limit wrap-up; tools `tmux_create/send/read/list/kill`, `config_get/config_set`, `conversation_read`, `conversation_post`. |
| `heartbeat.rs` | Supervision cycle: SHA-1 screen hashes (visible screen minus last three lines, seeded at registration), skip unchanged, idle escalation (2h, 4h, 8h, cap 3, then silence), quota-quiet with self-resume. |
| `secondary_cron.rs` | Optional boot-time interval/prompt configuration and an independent, stoppable timer that queues scheduled turns. |
| `state.rs` | On-disk state: conversations, supervision registry, pending choices, setup, per-session tmux metadata (birth engine, model, effort). JS camelCase keys with snake_case aliases, so state directories are shared with the JavaScript service. |
| `status.rs` | Thread status lines: `assistant.threads.setStatus`, working phrases, optional `status-lines.json`, live sub-agent count suffix. |
| `render.rs` | The rendering boundary: mrkdwn conversion, table detection/flattening, 3900-char chunking, file-attach threshold (3+ chunks), sanitizer stripping tool markup from outbound messages. |
| `rules.rs` | The built-in operating rules text, verbatim, prepended after `identity.md` on every new conversation's first turn. |
| `setup.rs` | First-boot setup: engine detection picks, model defaults, persona brief, `state/setup.json` resume/done semantics, `--detect` / `--setup` CLI. |
| `detect.rs` | Engine detection catalog: binary resolution, `--version`, sign-in file existence, default model pairs, fast-mode flags. |
| `tmux.rs` | tmux wrappers: session create/send/read/list/kill, pane capture, child bring-up (instruction + Enter + second-Enter nudge). |

## Data flow of a turn

1. Socket Mode delivers an event (DM, mention, bridge message,
   `block_actions` click). Routing drops self messages, bot messages
   that are not an explicit mention of this agent from a crew bot
   (the 11 fleet bot IDs; everything else bot-authored — chatter,
   mentions of other agents, unknown bots — stays dropped), and —
   outside the bridge channel — unmentioned channel messages. A crew
   bot's mention opens a turn whose replies carry no crew-bot mentions
   (one-hop loop guard), so agents can answer each other without
   ping-ponging.
2. The turn joins its conversation's FIFO queue. The conversation
   key is `dm:` + channel for DMs, channel + `:` + thread root for
   channel threads.
3. A new conversation bootstraps from `identity.md` as it stands
   at that moment, ahead of the built-in operating rules. The
   front-end engine runs the turn with no general tool use.
4. Engine replies may carry `AGENT_TOOL_CALL` directives; the loop
   executes them (delegating sessions, steering them, reading
   them, changing configuration, reading from and posting to
   other conversations the agent is part of) and feeds results
   back, capped.
5. The reply renders (chunks, tables, file attach) and posts to
   the thread; the thread status line refreshes; state saves.
   A bridge reply of exactly `SILENCE` posts nothing but still
   persists the conversation.

## Delegation

Every delegation is a brand-new tmux session named
`<AGENT_SESSION_PREFIX>-<name>` with a fresh workdir under
`runtime/sessions/<name>/` and cold context from its brief only.
Child sessions run the sub-agent engine's TUI with its own
pre-approvals, trust-dialog keys, and ready signal, then the shared
bring-up. A session keeps its birth engine, model, and effort for its
whole life; `tmux_list` shows those recorded values even after a
configuration change. New sessions carry the session-scoped tmux option
`@fh-job`, whose value is the final sanitized, prefixed session name.
Supervised sessions outlive the service and resume across restarts
from `state/supervision.json`.

## Heartbeat

One loop, 60s tick, 5-minute cycle. Each cycle hashes every
supervised session's visible screen. Unchanged screens with an
unchanged session set skip the model turn entirely. A turn runs on
a screen change, a session ending or the session set changing, or
the first cycle after registration. The one idle exception is a
single escalation turn after two unchanged hours, backing off
4h → 8h, capped at 3, then silence until something changes. Any
real turn resets the idle clock and the escalation count. A session
stalled on its engine's usage limit is reported as that session's
situation, never as the agent's own limit, and is not retried
against the dead limit.

## Cross-session awareness

Every engine turn receives the conversation directory and a people roster,
including resumed conversations, tool follow-ups, heartbeat turns, and scheduled
turns. The roster comes from all pages of Slack `users.list` using the existing
bot client (`users:read`). It includes active humans and bots, excluding Slackbot,
so joining, leaving, and renaming crew members needs no code change. Display
names fall back to real names, usernames, and finally IDs; real names and
usernames also disambiguate nicknames and duplicate display names.

The app owns the in-memory roster cache: it refreshes at the next turn after
five minutes, retries failed refreshes after one minute, and keeps the last
complete roster on failure with a stale notice. An initial failure leaves a
clear unavailable notice and does not block the turn. No roster or token is
persisted. People entries never grant access to a conversation.

One short instruction tells the model to emit `<@USERID>` from the roster.
Rendering and posting preserve those tokens, including across message chunk
boundaries. Literal `@Name`, `@channel`, `@here`, and `@everyone` stay plain text;
there is no outbound name rewriting or broadcast alias directory. Slack's
automatic name parsing is disabled for mrkdwn choice blocks and is not enabled
for top-level message text.

An agent's turn is not confined to the conversation it arrived
in. A turn — in any conversation, including a DM — may read from
and write to any other conversation the agent is part of: a DM,
a channel, or a thread. The mechanism is two tools the turn
invokes via `AGENT_TOOL_CALL`: `conversation_read` (recent
history of a conversation the agent is part of) and
`conversation_post` (a message to a conversation the agent is
part of). The agent may only read or write conversations it is
part of; it cannot post to a conversation it has not joined. A
turn that posts to another conversation does not move the turn's
own conversation — the reply to the turn's own conversation still
posts there, and the cross-conversation post is an additional
action. The motivating use is a DM to an agent: told in a DM to
post in the bridge channel, the agent reads the bridge if needed
and posts there, without needing a turn in the bridge conversation
first.

The tools take explicit JSON arguments:

- `conversation_read {"conversation":"bridge","limit":20}` reads up to
  `limit` messages (default 20, integer 1–100). An optional non-empty `cursor`
  continues a previous page from `history.response_metadata.next_cursor`.
- `conversation_post {"conversation":"bridge","text":"The build is ready."}`
  posts a non-empty message as an additional action.

`conversation` accepts a Slack channel or DM ID, a known thread address
`<channel>:<thread_ts>`, the stored DM key `dm:<channel>`, or the daemon's
`bridge` / `#bridge` alias for `BRIDGE_CHANNEL_ID`. Unknown addresses fail
before any Slack request. Membership comes from Slack routing keys in
`state/conversations.json` (its values are model session IDs, not Slack
addresses), the configured bridge, and incoming conversations already
observed by this daemon. A known thread also establishes its parent channel;
an arbitrary thread timestamp does not establish a known thread.

Every front-end model invocation receives a compact directory of allowed
addresses, human labels and tool schemas, including resumed conversations.
Resolution and authorization happen again in the daemon for every tool call;
the model's directory is informative, never the authorization boundary.
Cross-posts leave the current turn's model session, supervision and reply
destination unchanged.

Channel and DM reads use `conversations.history` (newest first). Known-thread
reads use `conversations.replies` (root then oldest replies first), since
channel history does not contain all thread replies. Each read makes one
bounded page request and preserves Slack's pagination metadata. Pass its
`next_cursor` back as `cursor` to reach subsequent pages, including newer
thread replies; the default thread page does not imply the latest or entire
thread was read. Results are capped at `TOOL_RESULT_CAP` (14,000 characters),
including the JSON envelope and an explicit truncation marker. Oversized
results become a JSON envelope with a serialized prefix in `preview`, while
preserving the destination, ordering and pagination metadata; request a
smaller limit if the omitted portion is needed. Both tools reuse the daemon's
existing Slack transport and bot token; posting uses `chat.postMessage`.

History scopes depend on conversation type: `channels:history`,
`groups:history`, `im:history` and `mpim:history`. The manifest previously
included public-channel and DM history; private-channel and group-DM history
also need their scopes approved and the live app reinstalled by Derek.
Manifest changes alone do not grant live permissions. Live history reads
must be verified separately; this implementation is exercised with local
fake Slack servers, without changing the live Slack app.

## Secondary cron

Each agent may declare one independent secondary cron: a scheduled
turn that fires on its own interval, separate from the heartbeat and
from inbound Slack messages. It is opt-in and per-agent — one
agent's secondary cron does not affect another's, and an agent with
none configured has no secondary cron. The daemon runs it on its
own loop. On schedule it fires a front-end model turn in the
agent's conversation, with the configured prompt as the turn's
instruction; the turn follows the normal turn rules (tool
directives, rendering, posting, state saving) and may post to a
channel or run tools. A secondary-cron turn is a real turn: it
resets the heartbeat idle clock and escalation count. An empty
reply is a failed turn, retried once, as with a heartbeat turn.
The motivating use is Q's periodic drop-in: a secondary cron that
prompts Q, on his own interval, to drop into the bridge channel
and check on the crew, in Q fashion.

The daemon uses one persistent `secondary-cron` conversation key,
serialized with any inbound or heartbeat work for that key. The first
turn fires after a full interval; later ticks are independent of inbound
activity and heartbeat due times. Replies post to the agent's existing
`BRIDGE_CHANNEL_ID`, when configured. Without a bridge channel, turns
still run tools and persist their replies, but make no Slack posts;
`present_choices` returns a tool error because it needs a reply channel.
Conversation IDs remain in `state/conversations.json`. The latest
successful cron reply, collected prose, conversation ID and completion
time are saved atomically in `state/secondary-cron.json`. Two empty
replies fail the turn and leave that last successful reply intact.

## Configuration

Environment only, loaded at daemon boot. Two model points: a fast
front end (conversation + heartbeat, the same conversation) and the
strongest back end for sub agents. Each engine ships a default pair
and engages its fast mode where the CLI has one. All writers go
through one write path (`config_set` → single `.env` write), so
disk configuration and live configuration cannot drift apart.
Secondary cron (opt-in, per agent): a schedule and a prompt,
loaded at daemon boot with the rest of the environment. Unset
means no secondary cron. The settings are two environment
variables: `SECONDARY_CRON_INTERVAL_MINUTES` (how often the turn
fires, in minutes) and `SECONDARY_CRON_PROMPT` (the instruction
the turn runs).
Both values are required. The interval accepts finite positive fractional
minutes representable by the timer; invalid intervals or blank prompts
disable the loop. Configuration is captured at boot, so changes take
effect on the next daemon start.

## Spec mapping (Fleet Harness Spec §9, §13, §19.5)

- One engine conversation per thread; supervision merges, never
  clobbers; children outlive the service; identity read at
  conversation start; tool directives have three outcomes;
  presence while waiting (`· N sub agents`); app manifests
  least-privilege; adapters written from probes; two model points;
  conversational configuration; hash-first heartbeat; cross-session
  awareness (read and write any conversation the agent is part
  of — DM, channel, thread — from any turn); independent
  secondary cron (opt-in, per agent); empty reply is a failed
  turn, retried once; session naming carries the owning agent's id.
- Known deviations and resolved follow-ups:
  - **Birth-engine surfacing — implemented (§9).** `tmux_list`
    exposes the recorded birth `engine`, `model`, and `effort`;
    missing legacy metadata stays null. Heartbeat turns describe
    birth engines and annotate mismatches against one snapshot of
    the current sub-agent engine. Engine/model display and mismatch
    annotation already existed; the follow-up adds effort, consistent
    comparison/reporting, and regression coverage. A mismatch alone
    does not bypass the unchanged-screen skip.
  - **`@fh-job` — implemented for new sessions (§19.5).** Session
    creation queues a session-local option assignment with the
    final session name as the delegation job id. It joins directly
    to the metadata key and supervision's session list. The existing
    `<prefix>-<name>` naming is retained as required by this lane;
    no new naming convention or job registry is introduced.
  Existing sessions are not backfilled. Artifact-link enforcement,
  closed-job detection, and harvest-before-close automation remain
  outside this follow-up's scope; the option alone does not implement
  the wider session lifecycle rules.
