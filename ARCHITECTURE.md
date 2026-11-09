# Architecture — Agent (Rust supervisor)

One binary, std threads, no async runtime. The modules:

| Module | Role |
| --- | --- |
| `transport.rs` | Slack Socket Mode: `apps.connections.open`, envelope acks, reconnect with capped backoff, `chat.postMessage` / `chat.update` / `files.uploadV2`, `users.info` name cache, thread status. |
| `daemon.rs` | Service entry: `--daemon` / `--daemon --mock`, Socket Mode thread + heartbeat thread, graceful SIGTERM/SIGINT, per-conversation FIFO turn dispatch (parallel across conversations, serial within each). |
| `app.rs` | Turn routing and the conversation lifecycle: DMs, mentions, bridge messages, setup conversation, turn queues, fallback retry. |
| `engine.rs` | Engine dispatch: one shared runner (stdin closed, capped output, JS error wording) plus one adapter per CLI — invocation argv, output dialect parse, resume id, served-model receipt, child TUI argv, trust-dialog keys, ready signal. |
| `tools.rs` | The `AGENT_TOOL_CALL` loop: directive parse, postable-ack judgement, malformed-directive correction (bounded), 25-call cap, 150s soft-limit wrap-up; tools `tmux_create/send/read/list/kill`, `config_get/config_set`, `conversation_read`, `conversation_post`. |
| `heartbeat.rs` | Supervision cycle: SHA-1 screen hashes (visible screen minus last three lines, seeded at registration), skip unchanged, idle escalation (2h, 4h, 8h, cap 3, then silence), quota-quiet with self-resume. |
| `state.rs` | On-disk state: conversations, supervision registry, pending choices, setup, per-session tmux metadata (birth engine, model, effort). JS camelCase keys with snake_case aliases, so state directories are shared with the JavaScript service. |
| `status.rs` | Thread status lines: `assistant.threads.setStatus`, working phrases, optional `status-lines.json`, live sub-agent count suffix. |
| `render.rs` | The rendering boundary: mrkdwn conversion, table detection/flattening, 3900-char chunking, file-attach threshold (3+ chunks), sanitizer stripping tool markup from outbound messages. |
| `rules.rs` | The built-in operating rules text, verbatim, prepended after `identity.md` on every new conversation's first turn. |
| `setup.rs` | First-boot setup: engine detection picks, model defaults, persona brief, `state/setup.json` resume/done semantics, `--detect` / `--setup` CLI. |
| `detect.rs` | Engine detection catalog: binary resolution, `--version`, sign-in file existence, default model pairs, fast-mode flags. |
| `tmux.rs` | tmux wrappers: session create/send/read/list/kill, pane capture, child bring-up (instruction + Enter + second-Enter nudge). |

## Data flow of a turn

1. Socket Mode delivers an event (DM, mention, bridge message,
   `block_actions` click). Routing drops self messages, other bots'
   messages, and — outside the bridge channel — unmentioned channel
   messages.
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

## Configuration

Environment only, loaded at daemon boot. Two model points: a fast
front end (conversation + heartbeat, the same conversation) and the
strongest back end for sub agents. Each engine ships a default pair
and engages its fast mode where the CLI has one. All writers go
through one write path (`config_set` → single `.env` write), so
disk configuration and live configuration cannot drift apart.

## Spec mapping (Fleet Harness Spec §9, §13, §19.5)

- One engine conversation per thread; supervision merges, never
  clobbers; children outlive the service; identity read at
  conversation start; tool directives have three outcomes;
  presence while waiting (`· N sub agents`); app manifests
  least-privilege; adapters written from probes; two model points;
  conversational configuration; hash-first heartbeat; cross-session
  awareness (read and write any conversation the agent is part
  of — DM, channel, thread — from any turn);
  empty reply is a failed turn, retried once; session naming
  carries the owning agent's id.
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
