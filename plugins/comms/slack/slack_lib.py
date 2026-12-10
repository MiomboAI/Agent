"""Zero-dependency Slack API, rich formatting, routing, and liveness lease library."""

from __future__ import annotations

import datetime as _dt
import json
import os
import re
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass
from pathlib import Path
from typing import Any

DEFAULT_API_BASE = "https://slack.com/api"
MAX_SLACK_TEXT = 3900
LEASE_DEFAULT_MINUTES = 15
LEASE_MIN_MINUTES = 7
LEASE_MAX_MINUTES = 120 * 24 * 60

_MENTION_RE = re.compile(r"<@(U[A-Z0-9]+|W[A-Z0-9]+)(?:\|[^>]*)?>")
_THINK_RE = re.compile(r"(?is)<think>[\s\S]*?</think>")
_SILENCE_TOKENS = frozenset({"silence", "silent", "no_update", "no_reply", "heartbeat_ok"})


def is_silence_text(text: str) -> bool:
    """Return True if rendered text is empty or a bare internal silence sentinel."""
    visible = _THINK_RE.sub("", text or "").strip()
    if not visible:
        return True
    cleaned = visible.strip("`*_\"'.![]() \t\r\n")
    return not cleaned or cleaned.lower() in _SILENCE_TOKENS


def failure_banner_signature(text: str) -> str | None:
    """Return a canonical signature if `text` is a harness/provider failure banner, else None."""
    visible = _THINK_RE.sub("", text or "").strip()
    low = visible.lower()
    if (
        "usage limit" in low
        and ("reached" in low or "until the limit resets" in low or "reset" in low)
    ) or "quota exceeded" in low or "insufficient_quota" in low:
        return "quota"
    if low.startswith("(turn failed:"):
        if "429" in low or "rate limit" in low or "rate_limit" in low:
            return "rate_limit"
        if "quota" in low or "usage limit" in low or "credit" in low:
            return "quota"
        if "401" in low or "403" in low or "unauthorized" in low or "expired" in low:
            return "auth"
        return low[:96]
    return None
_INLINE_CODE_RE = re.compile(r"`[^`\n]+`")
_RESTORE_RE = re.compile("\x01(\\d+)\x02")
_PROSE_RULES: list[tuple[re.Pattern[str], str]] = [
    (re.compile(r"(?m)^#{1,6}\s+(.+)$"), r"*\1*"),
    (re.compile(r"(?m)^\s*(?:-{3,}|\*{3,}|_{3,})\s*$"), "──────────"),
    (re.compile(r"(?m)^(\s*)- \[ \]\s+"), r"\1☐ "),
    (re.compile(r"(?m)^(\s*)- \[[xX]\]\s+"), r"\1☑ "),
    (re.compile(r"\*\*\*([^\n*]+)\*\*\*"), r"*_\1_*"),
    (re.compile(r"\*\*([^\n*]+)\*\*"), r"*\1*"),
    (re.compile(r"(^|[^A-Za-z0-9_])__([^\n_]+)__([^A-Za-z0-9_]|$)"), r"\1*\2*\3"),
    (re.compile(r"~~([^\n~]+)~~"), r"~\1~"),
    (re.compile(r"!\[([^\]]*)\]\((https?:[^)\s]+)\)"), r"<\2|\1>"),
    (re.compile(r"\[([^\]]+)\]\((https?:[^)\s]+)\)"), r"<\2|\1>"),
    (re.compile(r"(?i)<br\s*/?>"), "\n"),
]


# ---------------------------------------------------------------------------
# Address parsing & routing
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class SlackTarget:
    channel: str
    thread_ts: str | None = None


def parse_slack_addr(
    addr: str,
    bridge_channel_id: str | None = None,
    prefix: str = "slack",
) -> SlackTarget:
    expected_prefix = f"{prefix}:"
    if not addr.startswith(expected_prefix):
        raise ValueError(f"expected {prefix}:* address, got {addr!r}")
    scope = addr[len(expected_prefix) :]
    if scope in ("bridge", "#bridge"):
        if not bridge_channel_id:
            raise ValueError("BRIDGE_CHANNEL_ID is not configured")
        return SlackTarget(channel=bridge_channel_id)
    parts = scope.split(":")
    if len(parts) == 2 and parts[0] in ("dm", "channel") and parts[1]:
        return SlackTarget(channel=parts[1])
    if len(parts) == 3 and parts[0] in ("dm", "channel") and parts[1] and parts[2]:
        return SlackTarget(channel=parts[1], thread_ts=parts[2])
    if len(parts) == 1 and parts[0]:
        return SlackTarget(channel=parts[0])
    if len(parts) == 2 and parts[0] and parts[1]:
        return SlackTarget(channel=parts[0], thread_ts=parts[1])
    raise ValueError(f"invalid {prefix} address: {addr!r}")


def parse_bot_allowlist(raw: str | None) -> set[str]:
    if not raw:
        return set()
    return {item.strip() for item in raw.split(",") if item.strip()}


def strip_allowlisted_bot_mentions(text: str, allowlist: set[str]) -> str:
    if not allowlist:
        return text

    def _replace(match: re.Match[str]) -> str:
        return "" if match.group(1) in allowlist else match.group(0)

    return _MENTION_RE.sub(_replace, text)


def route_slack_event(
    event: dict[str, Any],
    bot_user_id: str,
    bridge_channel_id: str | None,
    bot_allowlist: set[str],
    prefix: str = "slack",
    owner_ids: set[str] | None = None,
    owner_only: bool = False,
) -> tuple[dict[str, Any], str, str] | None:
    user = event.get("user")
    if not isinstance(user, str) or not user or user == bot_user_id:
        return None
    raw_text = event.get("text") if isinstance(event.get("text"), str) else ""
    has_rich_payload = bool(
        (isinstance(event.get("files"), list) and event["files"])
        or (isinstance(event.get("attachments"), list) and event["attachments"])
        or (isinstance(event.get("blocks"), list) and event["blocks"])
    )
    subtype = event.get("subtype")
    # Allow file_share and thread_broadcast subtypes (ordinary user posts with uploads/broadcasts);
    # keep ignoring edits, joins, leaves, deletions, bot_message noise.
    if subtype is not None and subtype not in ("file_share", "thread_broadcast"):
        return None

    etype = event.get("type") or ""
    if etype == "app_mention":
        is_app_mention, implied_type = True, ""
    elif etype == "message":
        is_app_mention, implied_type = False, ""
    elif etype == "message.im":
        is_app_mention, implied_type = False, "im"
    elif etype == "message.channels":
        is_app_mention, implied_type = False, "channel"
    else:
        return None

    mentioned_ids = [m.group(1) for m in _MENTION_RE.finditer(raw_text)]
    mentions_self = is_app_mention or (bot_user_id in mentioned_ids)
    from_bot = event.get("bot_id") is not None
    if from_bot and (user not in bot_allowlist or not mentions_self):
        return None
    if not raw_text.strip() and not has_rich_payload:
        return None
    trust: str | None = None
    if from_bot:
        trust = "peer"
    elif owner_ids:
        if user in owner_ids:
            trust = "owner"
        elif owner_only:
            return None
        else:
            trust = "external"

    channel = event.get("channel")
    if not isinstance(channel, str) or not channel:
        return None
    ch_type = event.get("channel_type") or implied_type
    is_dm = ch_type == "im" or channel.startswith("D")
    if is_app_mention and is_dm:
        return None
    is_bridge = bool(bridge_channel_id) and channel == bridge_channel_id
    if not is_dm and not is_app_mention and not is_bridge:
        return None

    ts = event.get("ts") if isinstance(event.get("ts"), str) else ""
    thread_ts = event.get("thread_ts") if isinstance(event.get("thread_ts"), str) else None
    if is_dm:
        addr = f"{prefix}:dm:{channel}:{thread_ts}" if thread_ts else f"{prefix}:dm:{channel}"
    elif is_bridge and not thread_ts:
        addr = f"{prefix}:channel:{channel}"
    else:
        addr = f"{prefix}:channel:{channel}:{thread_ts or ts}"

    ambient = is_bridge and not mentions_self
    addressed_to_other = is_bridge and any(uid != bot_user_id for uid in mentioned_ids) and not mentions_self
    clean_text = re.sub(rf"<@{re.escape(bot_user_id)}(?:\|[^>]*)?>", "", raw_text).strip()

    normalized: dict[str, Any] = {
        "id": f"{prefix}-{channel}-{ts}",
        "addr": addr,
        "kind": "message",
        "sender": user,
        "text": clean_text,
        "ts_ms": int(time.time() * 1000),
        "from_bot": from_bot,
        "ambient": ambient,
        "addressed_to_other": addressed_to_other,
    }
    if trust is not None:
        normalized["trust"] = trust
    return normalized, channel, ts


# ---------------------------------------------------------------------------
# Rich Slack formatting (mrkdwn, markdown table blocks, mention-safe chunking)
# ---------------------------------------------------------------------------


def _is_table_header(line: str) -> bool:
    t = line.strip()
    return len(t) >= 2 and t.startswith("|") and t.endswith("|") and t.count("|") >= 2


def _is_table_sep(line: str) -> bool:
    t = line.strip()
    if "-" not in t:
        return False
    inner = t.strip("|")
    return bool(inner) and all(c in "|:-\t " for c in inner)


def has_markdown_table(text: str) -> bool:
    unquoted, _ = _hold_fences(text)
    lines = unquoted.splitlines()
    return any(_is_table_header(lines[i]) and _is_table_sep(lines[i + 1]) for i in range(len(lines) - 1))


def _table_cells(line: str) -> list[str]:
    return [cell.strip() for cell in line.strip().strip("|").split("|")]


def flatten_tables(text: str) -> str:
    lines = text.splitlines()
    out: list[str] = []
    i = 0
    while i < len(lines):
        if i + 1 < len(lines) and _is_table_header(lines[i]) and _is_table_sep(lines[i + 1]):
            out.append(f"*{' — '.join(_table_cells(lines[i]))}*")
            i += 2
            while i < len(lines) and lines[i].strip().startswith("|") and lines[i].strip().endswith("|"):
                out.append(" — ".join(_table_cells(lines[i])))
                i += 1
            continue
        out.append(lines[i])
        i += 1
    return "\n".join(out)


def _hold_fences(text: str) -> tuple[str, list[str]]:
    held: list[str] = []
    out: list[str] = []
    rest = text
    while True:
        start = rest.find("```")
        if start < 0:
            out.append(rest)
            break
        out.append(rest[:start])
        after = rest[start:]
        end = after.find("```", 3)
        if end >= 0:
            piece = after[: end + 3]
            held.append(piece)
            out.append(f"\x01{len(held) - 1}\x02")
            rest = after[end + 3 :]
        else:
            held.append(after)
            out.append(f"\x01{len(held) - 1}\x02")
            rest = ""
    return "".join(out), held


def to_slack_mrkdwn(text: str) -> str:
    body, held = _hold_fences(text)
    body = flatten_tables(body)

    def _hold_inline(match: re.Match[str]) -> str:
        held.append(match.group(0))
        return f"\x01{len(held) - 1}\x02"

    body = _INLINE_CODE_RE.sub(_hold_inline, body)
    for pattern, replacement in _PROSE_RULES:
        body = pattern.sub(replacement, body)
    return _RESTORE_RE.sub(lambda m: held[int(m.group(1))], body)


def _mention_safe_cut(text: str, cut: int) -> int:
    start = text.rfind("<", 0, cut)
    if start <= 0 or not text[start:].startswith("<@"):
        return cut
    if start + 2 >= len(text) or text[start + 2] not in ("U", "W"):
        return cut
    end = text.find(">", start)
    if end < 0 or end < cut:
        return cut
    inner = text[start + 2 : end].split("|", 1)[0]
    return start if inner.isalnum() else cut


def chunk_text(text: str) -> list[str]:
    rest = text.strip()
    if not rest:
        return []
    chunks: list[str] = []
    while len(rest) > MAX_SLACK_TEXT:
        nl = rest.rfind("\n", 0, MAX_SLACK_TEXT)
        cut = nl if nl >= (MAX_SLACK_TEXT * 2) // 5 else MAX_SLACK_TEXT
        cut = _mention_safe_cut(rest, cut)
        chunks.append(rest[:cut].strip())
        rest = rest[cut:].strip()
    if rest:
        chunks.append(rest)
    return chunks


def plan_post(raw: str) -> dict[str, Any]:
    stripped = _THINK_RE.sub("", raw).strip()
    clean = to_slack_mrkdwn(stripped)
    if not clean.strip():
        return {"kind": "empty"}
    if has_markdown_table(stripped) and len(stripped) <= 12_000:
        fallback = clean if len(clean) <= MAX_SLACK_TEXT else clean[: MAX_SLACK_TEXT - 1].rstrip() + "…"
        return {"kind": "markdown_block", "fallback": fallback, "markdown": stripped}
    chunks = chunk_text(clean)
    if len(chunks) >= 3:
        return {"kind": "file_attach", "full": clean, "lead": chunks[0], "chunks": chunks}
    return {"kind": "text_chunks", "chunks": chunks}


# ---------------------------------------------------------------------------
# Slack Web API client + opt-in liveness lease
# ---------------------------------------------------------------------------


_PERMANENT_SLACK_ERRORS = frozenset({
    "channel_not_found",
    "not_in_channel",
    "is_archived",
    "msg_too_long",
    "no_text",
    "invalid_blocks",
    "invalid_blocks_format",
    "invalid_arguments",
    "cant_update_message",
    "message_not_found",
    "thread_not_found",
    "account_inactive",
    "token_revoked",
    "invalid_auth",
    "missing_scope",
    "not_allowed_token_type",
    "restricted_action",
})


class SlackApiError(RuntimeError):
    """Structured Slack Web API failure distinguishing permanent vs transient errors."""

    def __init__(self, message: str, *, code: str = "unknown_error", permanent: bool = False) -> None:
        super().__init__(message)
        self.code = code
        self.permanent = permanent


class SlackApi:
    def __init__(self, bot_token: str, base_url: str = DEFAULT_API_BASE) -> None:
        self.bot_token = bot_token
        self.base_url = base_url.rstrip("/")

    @classmethod
    def from_env(cls) -> "SlackApi":
        token = os.environ.get("SLACK_BOT_TOKEN", "").strip()
        if not token:
            raise ValueError("missing SLACK_BOT_TOKEN in environment")
        base = os.environ.get("SLACK_API_BASE", "").strip() or DEFAULT_API_BASE
        return cls(token, base)

    def _request(self, method: str, req_fn) -> dict[str, Any]:
        for attempt in range(2):
            req = req_fn()
            retry_after = None
            http_status = 200
            try:
                with urllib.request.urlopen(req, timeout=30) as resp:
                    http_status = getattr(resp, "status", 200) or 200
                    retry_after = resp.headers.get("Retry-After")
                    raw = resp.read().decode("utf-8", errors="replace")
            except urllib.error.HTTPError as err:
                try:
                    http_status = err.code
                    retry_after = err.headers.get("Retry-After") if err.headers else None
                    raw = err.read().decode("utf-8", errors="replace")
                finally:
                    err.close()
            except urllib.error.URLError as err:
                raise SlackApiError(f"{method}: transport error: {err}", code="transport_error", permanent=False) from err
            try:
                data = json.loads(raw)
            except json.JSONDecodeError:
                if http_status >= 500 and attempt == 0:
                    time.sleep(1.0)
                    continue
                raise SlackApiError(
                    f"{method}: non-JSON HTTP {http_status} response: {raw[:160].strip()}",
                    code=f"http_{http_status}",
                    permanent=False,
                ) from None
            if not isinstance(data, dict):
                raise SlackApiError(f"{method}: unexpected JSON payload", code="invalid_response", permanent=False)
            if data.get("ok") is True:
                return data
            err_code = str(data.get("error") or "unknown_error")
            if err_code == "ratelimited" and attempt == 0:
                wait = min(10, int(retry_after)) if retry_after and retry_after.isdigit() else 1
                time.sleep(wait)
                continue
            raise SlackApiError(
                f"{method} failed: {err_code}",
                code=err_code,
                permanent=err_code in _PERMANENT_SLACK_ERRORS,
            )
        raise SlackApiError(f"{method} failed: ratelimited", code="ratelimited", permanent=False)

    def post(self, method: str, body: dict[str, Any], token: str | None = None) -> dict[str, Any]:
        tok = token or self.bot_token
        url = f"{self.base_url}/{method}"
        payload = json.dumps(body).encode("utf-8")
        headers = {
            "Authorization": f"Bearer {tok}",
            "Content-Type": "application/json; charset=utf-8",
        }
        return self._request(method, lambda: urllib.request.Request(url, data=payload, headers=headers, method="POST"))

    def get(self, method: str, params: dict[str, str]) -> dict[str, Any]:
        qs = urllib.parse.urlencode(params)
        url = f"{self.base_url}/{method}?{qs}"
        headers = {"Authorization": f"Bearer {self.bot_token}"}
        return self._request(method, lambda: urllib.request.Request(url, headers=headers, method="GET"))

    def auth_user_id(self) -> str:
        data = self.post("auth.test", {})
        uid = data.get("user_id")
        if not isinstance(uid, str) or not uid:
            raise RuntimeError("auth.test: missing user_id")
        return uid

    def open_socket_url(self, app_token: str) -> str:
        data = self.post("apps.connections.open", {}, token=app_token)
        url = data.get("url")
        if not isinstance(url, str) or not url:
            raise RuntimeError("apps.connections.open: missing url")
        return url

    def upload_file(
        self,
        target: SlackTarget,
        source: Path | bytes | str,
        *,
        filename: str | None = None,
        title: str | None = None,
        initial_comment: str | None = None,
    ) -> dict[str, Any]:
        """Upload any file (image, PDF, markdown, diff, CSV, binary) via Slack's 3-step external upload API."""
        if isinstance(source, Path):
            raw = source.read_bytes()
            fname = filename or source.name
        elif isinstance(source, bytes):
            raw = source
            fname = filename or "attachment.bin"
        else:
            raw = source.encode("utf-8")
            fname = filename or "attachment.txt"

        if not raw:
            raise ValueError("cannot upload empty file to Slack")

        # Step 1: request an external upload URL (form-urlencoded per Slack spec).
        step1_params = {"filename": fname, "length": str(len(raw))}
        step1_body = urllib.parse.urlencode(step1_params).encode("utf-8")
        step1_headers = {
            "Authorization": f"Bearer {self.bot_token}",
            "Content-Type": "application/x-www-form-urlencoded; charset=utf-8",
        }
        step1 = self._request(
            "files.getUploadURLExternal",
            lambda: urllib.request.Request(
                f"{self.base_url}/files.getUploadURLExternal",
                data=step1_body,
                headers=step1_headers,
                method="POST",
            ),
        )
        upload_url = str(step1.get("upload_url") or "").strip()
        file_id = str(step1.get("file_id") or "").strip()
        if not upload_url or not file_id:
            raise RuntimeError("files.getUploadURLExternal: missing upload_url or file_id")

        # Step 2: upload raw bytes to the signed Slack upload URL.
        up_req = urllib.request.Request(
            upload_url,
            data=raw,
            headers={"Content-Type": "application/octet-stream"},
            method="POST",
        )
        try:
            with urllib.request.urlopen(up_req, timeout=60) as resp:
                if resp.status >= 400:
                    raise RuntimeError(f"upload_url returned HTTP {resp.status}")
                resp.read()
        except urllib.error.HTTPError as err:
            body_err = err.read().decode("utf-8", errors="replace")[:300]
            raise RuntimeError(f"upload_url failed ({err.code}): {body_err}") from err
        except urllib.error.URLError as err:
            raise RuntimeError(f"upload_url transport error: {err}") from err

        # Step 3: complete upload and share into target channel / thread.
        complete_body: dict[str, Any] = {
            "files": [{"id": file_id, "title": title or fname}],
            "channel_id": target.channel,
        }
        if target.thread_ts:
            complete_body["thread_ts"] = target.thread_ts
        if initial_comment:
            complete_body["initial_comment"] = initial_comment
        done = self.post("files.completeUploadExternal", complete_body)
        return {"posted": True, "file_id": file_id, "filename": fname, "files": done.get("files") or []}

    def upload_text_file(
        self,
        channel: str,
        thread_ts: str | None,
        filename: str,
        content: str,
        initial_comment: str,
    ) -> dict[str, Any]:
        return self.upload_file(
            SlackTarget(channel=channel, thread_ts=thread_ts),
            content,
            filename=filename,
            title=filename,
            initial_comment=initial_comment,
        )

    def post_rich(
        self,
        target: SlackTarget,
        text: str = "",
        *,
        blocks: list[dict[str, Any]] | None = None,
        attachments: list[dict[str, Any]] | None = None,
        unfurl_links: bool = False,
        unfurl_media: bool = True,
    ) -> dict[str, Any]:
        """Post a rich Slack message with explicit Block Kit `blocks` and/or `attachments`."""
        fallback = text.strip() or "(rich message)"
        body: dict[str, Any] = {
            "channel": target.channel,
            "text": fallback,
            "unfurl_links": unfurl_links,
            "unfurl_media": unfurl_media,
        }
        if target.thread_ts:
            body["thread_ts"] = target.thread_ts
        if blocks is not None:
            body["blocks"] = blocks
        if attachments is not None:
            body["attachments"] = attachments
        data = self.post("chat.postMessage", body)
        return {"posted": True, "ts": data.get("ts"), "channel": data.get("channel") or target.channel}

    def send_choices(
        self,
        target: SlackTarget,
        question: str,
        options: list[str],
        *,
        addr: str | None = None,
        action_prefix: str = "krill_choice",
    ) -> dict[str, Any]:
        """Post an interactive Block Kit button prompt whose clicks route back via `block_actions`."""
        clean_q = question.strip()
        clean_opts = [o.strip() for o in options if o.strip()]
        if not clean_q:
            raise ValueError("choices question must not be empty")
        if len(clean_opts) < 2 or len(clean_opts) > 25:
            raise ValueError("choices requires between 2 and 25 options")
        elements: list[dict[str, Any]] = []
        for idx, opt in enumerate(clean_opts):
            val_obj: dict[str, Any] = {"index": idx, "label": opt[:400], "question": clean_q[:300]}
            if addr:
                val_obj["addr"] = addr
            val_str = json.dumps(val_obj, separators=(",", ":"), ensure_ascii=False)
            if len(val_str) > 1950:
                val_obj["question"] = clean_q[:120]
                val_obj["label"] = opt[:160]
                val_str = json.dumps(val_obj, separators=(",", ":"), ensure_ascii=False)
            if len(val_str) > 1950:
                val_obj.pop("question", None)
                val_obj["label"] = opt[:80]
                val_str = json.dumps(val_obj, separators=(",", ":"), ensure_ascii=False)
            btn: dict[str, Any] = {
                "type": "button",
                "action_id": f"{action_prefix}_{idx}",
                "text": {"type": "plain_text", "text": opt[:75], "emoji": True},
                "value": val_str,
            }
            if idx == 0:
                btn["style"] = "primary"
            elements.append(btn)
        # Slack actions block allows up to 25 elements per block (keep 5 per row for readability).
        blocks: list[dict[str, Any]] = [
            {"type": "section", "text": {"type": "mrkdwn", "text": to_slack_mrkdwn(clean_q)}},
        ]
        for start in range(0, len(elements), 5):
            blocks.append({"type": "actions", "elements": elements[start : start + 5]})
        return self.post_rich(target, text=clean_q, blocks=blocks)

    def update_choices_resolved(
        self,
        channel: str,
        ts: str,
        question: str,
        chosen: str,
        by_user: str,
    ) -> dict[str, Any]:
        """Replace choice buttons with a clean confirmation record after a click."""
        summary = f"{to_slack_mrkdwn(question)}\n\n✓ *{chosen}* _(chosen by {by_user})_"
        blocks = [
            {"type": "section", "text": {"type": "mrkdwn", "text": to_slack_mrkdwn(question)}},
            {
                "type": "context",
                "elements": [{"type": "mrkdwn", "text": f"✓ Selected *{chosen}* by {by_user}"}],
            },
        ]
        return self.update_message(channel, ts, summary, blocks=blocks)

    def update_message(
        self,
        channel: str,
        ts: str,
        text: str = "",
        *,
        blocks: list[dict[str, Any]] | None = None,
        attachments: list[dict[str, Any]] | None = None,
    ) -> dict[str, Any]:
        body: dict[str, Any] = {"channel": channel, "ts": ts, "text": text or "(updated)"}
        if blocks is not None:
            body["blocks"] = blocks
        if attachments is not None:
            body["attachments"] = attachments
        data = self.post("chat.update", body)
        return {"updated": True, "ts": data.get("ts") or ts, "channel": channel}

    def delete_message(self, channel: str, ts: str) -> dict[str, Any]:
        self.post("chat.delete", {"channel": channel, "ts": ts})
        return {"deleted": True, "ts": ts, "channel": channel}

    def post_ephemeral(
        self,
        target: SlackTarget,
        user_id: str,
        text: str = "",
        *,
        blocks: list[dict[str, Any]] | None = None,
    ) -> dict[str, Any]:
        body: dict[str, Any] = {
            "channel": target.channel,
            "user": user_id,
            "text": to_slack_mrkdwn(text) if text else "(ephemeral)",
        }
        if target.thread_ts:
            body["thread_ts"] = target.thread_ts
        if blocks is not None:
            body["blocks"] = blocks
        data = self.post("chat.postEphemeral", body)
        return {"posted": True, "ephemeral": True, "message_ts": data.get("message_ts")}

    def add_reaction(self, channel: str, ts: str, emoji: str) -> dict[str, Any]:
        clean = emoji.strip().strip(":")
        if not clean:
            raise ValueError("emoji name must not be empty")
        self.post("reactions.add", {"channel": channel, "timestamp": ts, "name": clean})
        return {"reacted": True, "emoji": clean, "ts": ts}

    def remove_reaction(self, channel: str, ts: str, emoji: str) -> dict[str, Any]:
        clean = emoji.strip().strip(":")
        if not clean:
            raise ValueError("emoji name must not be empty")
        self.post("reactions.remove", {"channel": channel, "timestamp": ts, "name": clean})
        return {"unreacted": True, "emoji": clean, "ts": ts}

    def schedule_message(
        self,
        target: SlackTarget,
        post_at: int,
        text: str,
        *,
        blocks: list[dict[str, Any]] | None = None,
    ) -> dict[str, Any]:
        body: dict[str, Any] = {
            "channel": target.channel,
            "post_at": int(post_at),
            "text": to_slack_mrkdwn(text),
        }
        if target.thread_ts:
            body["thread_ts"] = target.thread_ts
        if blocks is not None:
            body["blocks"] = blocks
        data = self.post("chat.scheduleMessage", body)
        return {
            "scheduled": True,
            "scheduled_message_id": data.get("scheduled_message_id"),
            "post_at": data.get("post_at") or post_at,
        }

    def set_thread_status(
        self,
        channel: str,
        thread_ts: str,
        status: str,
        *,
        loading_messages: list[str] | None = None,
    ) -> dict[str, Any]:
        body: dict[str, Any] = {"channel_id": channel, "thread_ts": thread_ts, "status": status}
        if loading_messages:
            body["loading_messages"] = loading_messages[:10]
        self.post("assistant.threads.setStatus", body)
        return {"ok": True, "channel": channel, "thread_ts": thread_ts, "status": status}

    def send_rendered(self, target: SlackTarget, text: str) -> dict[str, Any]:
        if is_silence_text(text):
            return {"posted": False}
        plan = plan_post(text)
        kind = plan["kind"]
        if kind == "empty":
            return {"posted": False}
        if kind == "markdown_block":
            body: dict[str, Any] = {
                "channel": target.channel,
                "text": plan["fallback"],
                "blocks": [{"type": "markdown", "text": plan["markdown"]}],
            }
            if target.thread_ts:
                body["thread_ts"] = target.thread_ts
            data = self.post("chat.postMessage", body)
            return {"posted": True, "ts": data.get("ts")}
        if kind == "text_chunks":
            return self._post_chunks(target, plan["chunks"])
        stamp = _dt.datetime.now(_dt.timezone.utc).strftime("%Y-%m-%d-%H-%M-%S")
        filename = f"reply-{stamp}.md"
        try:
            self.upload_text_file(target.channel, target.thread_ts, filename, plan["full"], plan["lead"])
            return {"posted": True, "file": filename}
        except Exception as exc:
            print(f"slack: file upload failed ({exc}); falling back to chunks", file=sys.stderr)
            res = self._post_chunks(target, plan["chunks"])
            res["fallback"] = True
            return res

    def send_partial_rendered(self, target: SlackTarget, text: str) -> dict[str, Any]:
        """Post the first in-progress streamed snapshot as ONE Slack message so subsequent
        `update_rendered(..., partial=True/False)` calls always edit it cleanly in place."""
        if is_silence_text(text):
            return {"posted": False}
        plan = plan_post(text)
        kind = plan["kind"]
        if kind == "empty":
            return {"posted": False}
        preview = plan["fallback"] if kind == "markdown_block" else plan["chunks"][0]
        if len(preview) > MAX_SLACK_TEXT - 4:
            preview = preview[: MAX_SLACK_TEXT - 4].rstrip() + " …"
        body: dict[str, Any] = {"channel": target.channel, "text": preview}
        if target.thread_ts:
            body["thread_ts"] = target.thread_ts
        data = self.post("chat.postMessage", body)
        return {"posted": True, "ts": data.get("ts")}

    def update_rendered(self, target: SlackTarget, existing_ts: str, text: str, partial: bool = False) -> dict[str, Any]:
        """Update an in-progress streamed Slack message in place via `chat.update`."""
        if is_silence_text(text):
            return {"posted": False, "ts": existing_ts}
        plan = plan_post(text)
        kind = plan["kind"]
        if kind == "empty":
            return {"posted": False, "ts": existing_ts}
        if partial:
            # Keep partial snapshots lightweight plain mrkdwn (first chunk + ellipsis indicator).
            preview = plan["fallback"] if kind == "markdown_block" else plan["chunks"][0]
            if len(preview) > MAX_SLACK_TEXT - 4:
                preview = preview[: MAX_SLACK_TEXT - 4].rstrip() + " …"
            data = self.post("chat.update", {"channel": target.channel, "ts": existing_ts, "text": preview})
            return {"posted": True, "ts": data.get("ts") or existing_ts, "updated": True}
        if kind == "markdown_block":
            data = self.post(
                "chat.update",
                {
                    "channel": target.channel,
                    "ts": existing_ts,
                    "text": plan["fallback"],
                    "blocks": [{"type": "markdown", "text": plan["markdown"]}],
                },
            )
            return {"posted": True, "ts": data.get("ts") or existing_ts, "updated": True}
        if kind == "text_chunks":
            chunks = plan["chunks"]
            data = self.post("chat.update", {"channel": target.channel, "ts": existing_ts, "text": chunks[0]})
            last_ts = data.get("ts") or existing_ts
            if len(chunks) > 1:
                extra = self._post_chunks(target, chunks[1:])
                last_ts = extra.get("ts") or last_ts
            return {"posted": True, "ts": last_ts, "updated": True}
        # file_attach: update placeholder to lead summary and upload full markdown file
        self.post("chat.update", {"channel": target.channel, "ts": existing_ts, "text": plan["lead"]})
        stamp = _dt.datetime.now(_dt.timezone.utc).strftime("%Y-%m-%d-%H-%M-%S")
        filename = f"reply-{stamp}.md"
        try:
            self.upload_text_file(target.channel, target.thread_ts, filename, plan["full"], "Full output attached:")
            return {"posted": True, "ts": existing_ts, "file": filename, "updated": True}
        except Exception as exc:
            print(f"slack: file upload failed ({exc}); falling back to chunks", file=sys.stderr)
            res = self._post_chunks(target, plan["chunks"][1:])
            res["fallback"] = True
            return res

    def _post_chunks(self, target: SlackTarget, chunks: list[str]) -> dict[str, Any]:
        last_ts = None
        for chunk in chunks:
            body: dict[str, Any] = {"channel": target.channel, "text": chunk}
            if target.thread_ts:
                body["thread_ts"] = target.thread_ts
            data = self.post("chat.postMessage", body)
            last_ts = data.get("ts")
        return {"posted": True, "ts": last_ts}

    def read_history(self, target: SlackTarget, limit: int = 20, cursor: str | None = None) -> dict[str, Any]:
        method = "conversations.replies" if target.thread_ts else "conversations.history"
        params = {"channel": target.channel, "limit": str(max(1, min(100, limit)))}
        if target.thread_ts:
            params["ts"] = target.thread_ts
        if cursor:
            params["cursor"] = cursor
        return self.get(method, params)

    def list_people(self) -> list[dict[str, Any]]:
        people: dict[str, dict[str, Any]] = {}
        cursor = ""
        seen: set[str] = set()
        for _ in range(100):
            params = {"limit": "200"}
            if cursor:
                params["cursor"] = cursor
            data = self.get("users.list", params)
            for member in data.get("members") or []:
                uid = str(member.get("id") or "").strip()
                if not uid or uid == "USLACKBOT" or member.get("deleted") is True:
                    continue
                prof = member.get("profile") or {}
                name = (
                    str(prof.get("display_name") or "").strip()
                    or str(prof.get("real_name") or "").strip()
                    or str(member.get("real_name") or "").strip()
                    or str(member.get("name") or "").strip()
                    or uid
                )
                entry: dict[str, Any] = {"id": uid, "name": name, "is_bot": bool(member.get("is_bot"))}
                if member.get("name"):
                    entry["username"] = str(member["name"]).strip()
                people[uid] = entry
            cursor = str((data.get("response_metadata") or {}).get("next_cursor") or "").strip()
            if not cursor:
                return [people[k] for k in sorted(people)]
            if cursor in seen:
                raise RuntimeError("users.list: repeated cursor")
            seen.add(cursor)
        raise RuntimeError("users.list: exceeded 100 pages")

    def scheduled_messages(self, channel: str) -> list[dict[str, Any]]:
        items: list[dict[str, Any]] = []
        cursor = ""
        seen: set[str] = set()
        for _ in range(100):
            body: dict[str, Any] = {"channel": channel, "limit": 100}
            if cursor:
                body["cursor"] = cursor
            data = self.post("chat.scheduledMessages.list", body)
            for msg in data.get("scheduled_messages") or []:
                if isinstance(msg, dict) and msg.get("id") is not None:
                    items.append(msg)
            cursor = str((data.get("response_metadata") or {}).get("next_cursor") or "").strip()
            if not cursor:
                return items
            if cursor in seen:
                raise RuntimeError("chat.scheduledMessages.list: repeated cursor")
            seen.add(cursor)
        raise RuntimeError("chat.scheduledMessages.list: exceeded 100 pages")

    def scheduled_message_ids(self, channel: str) -> list[str]:
        return [
            str(msg["id"]).strip()
            for msg in self.scheduled_messages(channel)
            if str(msg.get("id") or "").strip()
        ]


class Lease:
    """Rolling Slack scheduled-message alarm: schedules replacement before deleting old alarms."""

    def __init__(self, api: SlackApi, channel: str, minutes: int, agent_name: str) -> None:
        if not channel.strip():
            raise ValueError("LIVENESS_CHANNEL_ID must not be empty")
        if not (LEASE_MIN_MINUTES <= minutes <= LEASE_MAX_MINUTES):
            raise ValueError(f"LIVENESS_LEASE_MINUTES must be between {LEASE_MIN_MINUTES} and {LEASE_MAX_MINUTES}")
        self.api = api
        self.channel = channel.strip()
        self.duration_secs = minutes * 60
        self.agent_name = agent_name
        self.pending_ids: list[str] | None = None

    @classmethod
    def from_env(cls, api: SlackApi, agent_name: str) -> "Lease | None":
        ch = os.environ.get("LIVENESS_CHANNEL_ID", "").strip()
        if not ch:
            return None
        raw_min = os.environ.get("LIVENESS_LEASE_MINUTES", "").strip()
        minutes = int(raw_min) if raw_min else LEASE_DEFAULT_MINUTES
        return cls(api, ch, minutes, agent_name)

    def _lease_prefix(self) -> str:
        return f"⚠ {self.agent_name} has been silent since "

    def renew(self, now_secs: int) -> None:
        prefix = self._lease_prefix()
        if self.pending_ids is None:
            if hasattr(self.api, "scheduled_messages"):
                self.pending_ids = [
                    str(m["id"]).strip()
                    for m in self.api.scheduled_messages(self.channel)
                    if str(m.get("id") or "").strip()
                    and (not m.get("text") or str(m.get("text")).startswith(prefix))
                ]
            else:
                self.pending_ids = self.api.scheduled_message_ids(self.channel)
        iso = _dt.datetime.fromtimestamp(now_secs, _dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.000Z")
        text = f"{prefix}{iso}"
        data = self.api.post(
            "chat.scheduleMessage",
            {"channel": self.channel, "text": text, "post_at": now_secs + self.duration_secs},
        )
        new_id = str(data.get("scheduled_message_id") or "").strip()
        if not new_id:
            raise RuntimeError("chat.scheduleMessage: missing scheduled_message_id")
        old_ids = self.pending_ids
        self.pending_ids = [new_id]
        for old in old_ids:
            try:
                self.api.post("chat.deleteScheduledMessage", {"channel": self.channel, "scheduled_message_id": old})
            except Exception as exc:
                print(f"slack lease: could not delete old alarm {old}: {exc}", file=sys.stderr)
