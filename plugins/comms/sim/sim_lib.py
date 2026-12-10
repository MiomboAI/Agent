"""Inspectable Slack-equivalent local simulator store (`state/sim/`).

Reuses `plugins/comms/slack/slack_lib.py` directly for 100% behavioral parity on:
- Address parsing (`sim:dm:D1`, `sim:channel:C1`, `sim:channel:C1:ts`, `sim:bridge`)
- Inbound event routing (DM, `@mention`, ambient bridge, addressed-to-other, bot allowlist)
- One-hop bot-mention stripping (`reply_to_bot`)
- Rich Slack formatting (`<think>` stripping, `mrkdwn`, `markdown` table blocks,
  mention-safe 3900-char chunking, 3+-chunk file-attachment escalation)
- Liveness lease schedule-before-delete semantics (`slack_lib.Lease`)

Every rendered message, block, chunk, attachment, drop reason, and lease action is
persisted as structured JSON in `state/sim/` for complete end-to-end visibility.
"""

from __future__ import annotations

import datetime as _dt
import json
import os
import secrets
import sys
import threading
import time
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "lib"))
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "slack"))

from krill_plugin import atomic_write_json, ensure_private_dir, now_ms
from slack_lib import (
    SlackTarget,
    _MENTION_RE,
    is_silence_text,
    parse_slack_addr,
    plan_post,
    route_slack_event,
    strip_allowlisted_bot_mentions,
)

DEFAULT_BOT_USER_ID = "UAGENT01"

DEFAULT_ROSTER: list[dict[str, Any]] = [
    {"id": "UOWNER01", "name": "Derek", "username": "derek", "is_bot": False},
    {"id": "UAGENT01", "name": "Agent", "username": "agent", "is_bot": True},
    {"id": "UPEERB01", "name": "PeerBot", "username": "peerbot", "is_bot": True},
    {"id": "UBLKBT01", "name": "BlockedBot", "username": "blockedbot", "is_bot": True},
    {"id": "UCOLEG01", "name": "Alex", "username": "alex", "is_bot": False},
]


def _append_jsonl(path: Path, record: dict[str, Any]) -> None:
    ensure_private_dir(path.parent)
    line = (json.dumps(record, ensure_ascii=False) + "\n").encode("utf-8")
    fd = os.open(str(path), os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600)
    try:
        os.write(fd, line)
        os.fsync(fd)
    finally:
        os.close(fd)


def _read_jsonl(path: Path) -> list[dict[str, Any]]:
    if not path.is_file():
        return []
    out: list[dict[str, Any]] = []
    for raw in path.read_text(encoding="utf-8", errors="replace").splitlines():
        raw = raw.strip()
        if not raw:
            continue
        try:
            obj = json.loads(raw)
        except json.JSONDecodeError:
            continue
        if isinstance(obj, dict):
            out.append(obj)
    return out


def _safe_channel_file(channel: str) -> str:
    clean = "".join(c for c in channel if c.isalnum() or c in "-_")
    if not clean:
        raise ValueError(f"invalid channel id: {channel!r}")
    return f"{clean}.jsonl"


def explain_drop(
    event: dict[str, Any],
    bot_user_id: str,
    bridge_channel_id: str | None,
    bot_allowlist: set[str],
    owner_ids: set[str] | None = None,
    owner_only: bool = False,
) -> str:
    user = event.get("user")
    if not isinstance(user, str) or not user:
        return "missing_user"
    if user == bot_user_id:
        return "self_message"
    if event.get("subtype") is not None:
        return f"subtype:{event.get('subtype')}"
    etype = event.get("type") or ""
    if etype not in ("app_mention", "message", "message.im", "message.channels"):
        return f"unsupported_type:{etype}"
    raw_text = event.get("text") if isinstance(event.get("text"), str) else ""
    mentioned_ids = [m.group(1) for m in _MENTION_RE.finditer(raw_text)]
    is_app_mention = etype == "app_mention"
    mentions_self = is_app_mention or (bot_user_id in mentioned_ids)
    from_bot = event.get("bot_id") is not None
    if from_bot and user not in bot_allowlist:
        return "bot_not_allowlisted"
    if from_bot and not mentions_self:
        return "bot_without_mention"
    if not from_bot and owner_ids and owner_only and user not in owner_ids:
        return "not_in_owner_ids"
    channel = event.get("channel")
    if not isinstance(channel, str) or not channel:
        return "missing_channel"
    ch_type = event.get("channel_type") or (
        "im" if etype == "message.im" else ("channel" if etype == "message.channels" else "")
    )
    is_dm = ch_type == "im" or channel.startswith("D")
    if is_app_mention and is_dm:
        return "app_mention_in_dm"
    is_bridge = bool(bridge_channel_id) and channel == bridge_channel_id
    if not is_dm and not is_app_mention and not is_bridge:
        return "unmentioned_non_bridge_channel"
    return "dropped"


class SimWorkspace:
    """Local inspectable Slack workspace persisted under `<KRILL_ROOT>/state/sim/`."""

    def __init__(self, root: Path, bot_user_id: str | None = None) -> None:
        self.root = root
        self.sim_dir = root / "state" / "sim"
        self.wire_in_dir = self.sim_dir / "wire_in"
        self.channels_dir = self.sim_dir / "channels"
        self.attachments_dir = self.sim_dir / "attachments"
        self.audit_path = self.sim_dir / "audit.jsonl"
        self.roster_path = self.sim_dir / "roster.json"
        self.leases_path = self.sim_dir / "leases.json"
        self.bot_user_id = (
            bot_user_id
            or os.environ.get("SIM_BOT_USER_ID", "").strip()
            or DEFAULT_BOT_USER_ID
        )
        self._ch_lock = threading.Lock()
        for d in (self.sim_dir, self.wire_in_dir, self.channels_dir, self.attachments_dir):
            ensure_private_dir(d)
        if not self.roster_path.is_file():
            self.seed_roster(DEFAULT_ROSTER)

    def _next_ts(self) -> str:
        now = time.time()
        return f"{int(now)}.{int((now % 1) * 1_000_000):06d}"

    def record_audit(self, kind: str, **fields: Any) -> None:
        entry = {"ts_ms": now_ms(), "kind": kind, **fields}
        _append_jsonl(self.audit_path, entry)

    def seed_roster(self, people: list[dict[str, Any]]) -> None:
        atomic_write_json(self.roster_path, {"people": people})

    def list_people(self) -> list[dict[str, Any]]:
        if not self.roster_path.is_file():
            return list(DEFAULT_ROSTER)
        data = json.loads(self.roster_path.read_text(encoding="utf-8"))
        people = data.get("people") if isinstance(data, dict) else data
        return list(people or [])

    def enqueue_wire_event(self, event: dict[str, Any]) -> Path:
        ev = dict(event)
        ev.setdefault("ts", self._next_ts())
        ev.setdefault("type", "message")
        ts_ms = now_ms()
        tag = f"{ts_ms:013d}-{os.getpid()}-{secrets.token_hex(4)}.json"
        path = self.wire_in_dir / tag
        atomic_write_json(path, ev)
        return path

    def record_inbound_message(self, event: dict[str, Any]) -> None:
        channel = str(event.get("channel") or "").strip()
        if not channel:
            return
        record = {
            "direction": "in",
            "channel": channel,
            "ts": str(event.get("ts") or self._next_ts()),
            "thread_ts": event.get("thread_ts"),
            "user": event.get("user"),
            "bot_id": event.get("bot_id"),
            "type": event.get("type"),
            "text": str(event.get("text") or ""),
            "ts_ms": now_ms(),
        }
        with self._ch_lock:
            _append_jsonl(self.channels_dir / _safe_channel_file(channel), record)

    def deliver_rendered(
        self,
        addr: str,
        raw_text: str,
        bridge_channel_id: str | None = None,
        bot_allowlist: set[str] | None = None,
        reply_to_bot: bool = False,
        source: str = "outbox",
        stream_id: str | None = None,
        partial: bool = False,
    ) -> dict[str, Any]:
        target: SlackTarget = parse_slack_addr(addr, bridge_channel_id, prefix="sim")
        text_for_plan = raw_text
        mentions_stripped = False
        if reply_to_bot and bot_allowlist:
            stripped = strip_allowlisted_bot_mentions(text_for_plan, bot_allowlist)
            mentions_stripped = stripped != text_for_plan
            text_for_plan = stripped

        if is_silence_text(text_for_plan):
            self.record_audit(
                "outbound_empty",
                source=source,
                addr=addr,
                channel=target.channel,
                thread_ts=target.thread_ts,
                raw_text=raw_text,
            )
            return {"posted": False, "plan_kind": "empty"}

        plan = plan_post(text_for_plan)
        kind = plan["kind"]
        ts = self._next_ts()
        if kind == "empty":
            self.record_audit(
                "outbound_empty",
                source=source,
                addr=addr,
                channel=target.channel,
                thread_ts=target.thread_ts,
                raw_text=raw_text,
            )
            return {"posted": False, "plan_kind": "empty"}

        blocks: list[dict[str, Any]] | None = None
        chunks: list[str] = []
        rendered_text = ""
        attachment_file: str | None = None

        if kind == "markdown_block" and not partial:
            rendered_text = plan["fallback"]
            blocks = [{"type": "markdown", "text": plan["markdown"]}]
            chunks = [rendered_text]
        elif kind == "file_attach" and not partial:
            stamp = _dt.datetime.now(_dt.timezone.utc).strftime("%Y-%m-%d-%H-%M-%S")
            fname = f"reply-{stamp}-{secrets.token_hex(3)}.md"
            att_path = self.attachments_dir / fname
            fd = os.open(str(att_path), os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
            try:
                os.write(fd, plan["full"].encode("utf-8"))
                os.fsync(fd)
            finally:
                os.close(fd)
            attachment_file = str(att_path)
            rendered_text = plan["lead"]
            chunks = list(plan["chunks"])
        else:
            chunks = [plan["fallback"]] if kind == "markdown_block" else list(plan["chunks"])
            rendered_text = chunks[0] if partial else "\n\n".join(chunks)

        ch_path = self.channels_dir / _safe_channel_file(target.channel)
        now = now_ms()
        if stream_id:
            with self._ch_lock:
                rows = _read_jsonl(ch_path)
                existing_idx = next(
                    (i for i in range(len(rows) - 1, -1, -1) if rows[i].get("stream_id") == stream_id),
                    None,
                )
                if existing_idx is not None:
                    prev = rows[existing_idx]
                    updates = int(prev.get("stream_updates") or 0) + 1
                    prev.update({
                        "raw_text": raw_text,
                        "plan_kind": kind,
                        "text": rendered_text,
                        "blocks": blocks,
                        "chunks": chunks,
                        "chunk_count": len(chunks),
                        "attachment_file": attachment_file,
                        "reply_to_bot": reply_to_bot,
                        "mentions_stripped": mentions_stripped,
                        "partial": partial,
                        "stream_updates": updates,
                        "updated_ms": now,
                    })
                    payload_lines = "\n".join(json.dumps(r, ensure_ascii=False) for r in rows) + "\n"
                    tmp = ch_path.parent / f".{ch_path.name}.{os.getpid()}.{secrets.token_hex(3)}.tmp"
                    fd = os.open(str(tmp), os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
                    try:
                        os.write(fd, payload_lines.encode("utf-8"))
                        os.fsync(fd)
                    finally:
                        os.close(fd)
                    os.replace(tmp, ch_path)
                    self.record_audit(
                        "stream_update" if partial else "stream_finalize",
                        source=source,
                        addr=addr,
                        channel=target.channel,
                        stream_id=stream_id,
                        ts=prev.get("ts"),
                        plan_kind=kind,
                        stream_updates=updates,
                    )
                    return {
                        "posted": True,
                    "ts": prev.get("ts"),
                    "plan_kind": kind,
                    "chunk_count": len(chunks),
                    "attachment_file": attachment_file,
                    "mentions_stripped": mentions_stripped,
                    "stream_updates": updates,
                    "partial": partial,
                }

        entry = {
            "direction": "out",
            "source": source,
            "addr": addr,
            "channel": target.channel,
            "ts": ts,
            "thread_ts": target.thread_ts,
            "user": self.bot_user_id,
            "bot_id": "BSIMAGENT",
            "raw_text": raw_text,
            "plan_kind": kind,
            "text": rendered_text,
            "blocks": blocks,
            "chunks": chunks,
            "chunk_count": len(chunks),
            "attachment_file": attachment_file,
            "reply_to_bot": reply_to_bot,
            "mentions_stripped": mentions_stripped,
            "stream_id": stream_id,
            "partial": partial,
            "stream_updates": 0,
            "first_partial_ts_ms": now if partial else None,
            "ts_ms": now,
        }
        _append_jsonl(ch_path, entry)
        self.record_audit(
            "stream_post" if partial else "outbound_delivered",
            source=source,
            addr=addr,
            channel=target.channel,
            thread_ts=target.thread_ts,
            stream_id=stream_id,
            ts=ts,
            plan_kind=kind,
            chunk_count=len(chunks),
            has_markdown_block=blocks is not None,
            attachment_file=attachment_file,
            reply_to_bot=reply_to_bot,
            mentions_stripped=mentions_stripped,
        )
        return {
            "posted": True,
            "ts": ts,
            "plan_kind": kind,
            "chunk_count": len(chunks),
            "attachment_file": attachment_file,
            "mentions_stripped": mentions_stripped,
            "partial": partial,
        }

    def read_history(
        self,
        addr: str,
        bridge_channel_id: str | None = None,
        limit: int = 20,
    ) -> dict[str, Any]:
        target = parse_slack_addr(addr, bridge_channel_id, prefix="sim")
        rows = _read_jsonl(self.channels_dir / _safe_channel_file(target.channel))
        if target.thread_ts:
            rows = [
                r
                for r in rows
                if r.get("ts") == target.thread_ts or r.get("thread_ts") == target.thread_ts
            ]
        rows = rows[-max(1, min(200, limit)) :]
        messages = [
            {
                "ts": r.get("ts"),
                "thread_ts": r.get("thread_ts"),
                "user": r.get("user"),
                "direction": r.get("direction"),
                "text": r.get("text", ""),
                "plan_kind": r.get("plan_kind"),
                "blocks": r.get("blocks"),
                "chunks": r.get("chunks"),
                "attachment_file": r.get("attachment_file"),
                "mentions_stripped": r.get("mentions_stripped"),
            }
            for r in rows
        ]
        return {"ok": True, "channel": target.channel, "thread_ts": target.thread_ts, "messages": messages}

    def read_transcript(self, channel: str | None = None, limit: int = 100) -> dict[str, Any]:
        if channel:
            rows = _read_jsonl(self.channels_dir / _safe_channel_file(channel))
            return {"channel": channel, "messages": rows[-limit:]}
        all_channels: dict[str, list[dict[str, Any]]] = {}
        for p in sorted(self.channels_dir.glob("*.jsonl")):
            all_channels[p.stem] = _read_jsonl(p)[-limit:]
        return {"channels": all_channels}

    def read_audit(self, limit: int = 200) -> list[dict[str, Any]]:
        return _read_jsonl(self.audit_path)[-limit:]

    def read_leases(self) -> dict[str, Any]:
        if not self.leases_path.is_file():
            return {"scheduled": [], "ops": []}
        return json.loads(self.leases_path.read_text(encoding="utf-8"))


class SimLeaseApi:
    """Drop-in API adapter allowing `slack_lib.Lease` to run unmodified against `state/sim/leases.json`."""

    def __init__(self, ws: SimWorkspace) -> None:
        self.ws = ws

    def _load(self) -> dict[str, Any]:
        return self.ws.read_leases()

    def _save(self, state: dict[str, Any]) -> None:
        atomic_write_json(self.ws.leases_path, state)

    def scheduled_message_ids(self, channel: str) -> list[str]:
        state = self._load()
        state["ops"].append({"op": "list", "channel": channel, "ts_ms": now_ms()})
        self._save(state)
        return [str(m["id"]) for m in state["scheduled"] if m.get("channel") == channel]

    def post(self, method: str, body: dict[str, Any]) -> dict[str, Any]:
        state = self._load()
        if method == "chat.scheduleMessage":
            mid = f"QSIM-{now_ms()}-{secrets.token_hex(3)}"
            rec = {
                "id": mid,
                "channel": body["channel"],
                "text": body["text"],
                "post_at": body["post_at"],
                "created_ms": now_ms(),
            }
            state["scheduled"].append(rec)
            state["ops"].append({"op": "schedule", "id": mid, "channel": body["channel"], "ts_ms": now_ms()})
            self._save(state)
            self.ws.record_audit("lease_schedule", id=mid, channel=body["channel"], post_at=body["post_at"])
            return {"ok": True, "scheduled_message_id": mid}
        if method == "chat.deleteScheduledMessage":
            mid = str(body["scheduled_message_id"])
            state["scheduled"] = [m for m in state["scheduled"] if str(m.get("id")) != mid]
            state["ops"].append({"op": "delete", "id": mid, "channel": body["channel"], "ts_ms": now_ms()})
            self._save(state)
            self.ws.record_audit("lease_delete", id=mid, channel=body["channel"])
            return {"ok": True}
        raise RuntimeError(f"unsupported SimLeaseApi method: {method}")
