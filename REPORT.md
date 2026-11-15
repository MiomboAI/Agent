# Bot-mention receive: agents answer each other's mentions

Base: `main` at `b3a7fc0` (PR #27). Branch: `feature/bot-mention-receive`.
Issue: #28. Draft PR: #29.

## Problem

PR #27 taught agents to EMIT real Slack mentions, but the inbound
router in `src/transport.rs` returned None for every event carrying a
`bot_id` — a loop guard that predated the roster work and also blocked
the feature it was built for. Live proof 2026-11-14: Data posted
`<@U0CDAAANRFH|Riker> Mention test` in #bridge with correct markup;
Riker's daemon logged nothing and gained no conversation key.

## Result and per-file changes

| File | Change |
| --- | --- |
| `src/transport.rs` | Router gate: a bot-authored message opens a turn only when it explicitly mentions this agent (`app_mention`, or `<@SELF>`/`<@SELF\|name>` text via the shared `mention_ids` machinery) and its author is one of `CREW_BOT_USER_IDS` (the 11 fleet bots; static because routing never calls the API). Adds `is_crew_bot` and `strip_crew_bot_mentions`. |
| `src/app.rs` | `ToolLoopContext.bot_mention_turn` marks a turn opened by a crew bot's mention; ack prose, trailing prose, and the final reply all pass `guard_outbound`, which strips crew-bot tags — the one-hop loop guard. Doc comments updated. |
| `tests/live_supervisor.rs` | App-level tests: a bot-mention turn's reply loses crew tags; a human turn's reply keeps them (PR #27 emit behavior unchanged). |
| `ARCHITECTURE.md` | Data-flow step 1 records the new gate and the one-hop guard. |

## Decisions

- **Static crew allowlist, not users.list.** Routing is pure and never
  calls the Slack API (existing invariant); resolving the roster at
  route time would change that. The runtime roster remains what
  prompts see; the allowlist is only an authorization gate.
- **One-hop guard on the reply path.** The old blanket `bot_id` filter
  existed to stop bot ping-pong. Its replacement: a turn opened by a
  crew bot's mention replies without crew-bot mentions
  (`strip_crew_bot_mentions` removes `<@CREWID>` and `<@CREWID|name>`;
  human mentions survive). One bot mention causes at most one further
  turn. `conversation_post` stays the deliberate, model-names-the-target
  path for cross-agent contact — that is the "explicitly asked to tag"
  channel; the guard never touches tool posts.
- **DM duplicates unchanged.** A bot's `app_mention` copy of a DM still
  drops; the `message.im` copy routes when its text mentions this agent.
  Outside the bridge, a bot's `message` copy still yields to its
  `app_mention` copy (the unchanged channel-mention gate); in the bridge
  the existing (channel, ts) dedup + 2s mention grace keeps double
  delivery at one turn.

## Verification

- `cargo test`: **244 passed**, zero failed (103 lib incl. five new
  routing tests, plus all integration suites).
- `cargo clippy --all-targets -- -D warnings`: clean.
- `cargo doc --no-deps`: clean. `git diff --check`: clean.
- Live, on dominic, Data + Riker only (binaries backed up as
  `rust-supervisor-prototype.bak-pre-bot-mention-20261114`): both
  restarted with `authenticated` / `service loop running` /
  `socket: hello from Slack`. Slack forbids bot-to-bot DMs, so the
  instruction reached Data as a crew-bot mention in #bridge (same
  receive gate): Riker tagged Data → Data ran `conversation_post`
  posting `<@U0CDAAANRFH> …` (ts 1794697047.098259) → Riker's daemon
  routed it (`turn key=C0CDR53H542:1794697047.098259`) and replied
  *"Routing path is clear — I'm receiving you. Status confirmed."*
  (ts **1794697055.983259**). Riker's journal logged
  `crew mentions stripped from bot-mention reply` — the loop guard
  fired live — and no agent took a further turn from the exchange
  (Data dropped Riker's bot reply; the seven other bridge agents
  logged zero turns).

Fleet-wide rollout is deliberately NOT part of this lane; it happens
after merge.
