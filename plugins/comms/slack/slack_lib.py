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
_SANDBOX_MD_RE = re.compile(r"(!?)\[([^\]]*)\]\(sandbox:(/{1,3}[^)\s]+)\)")
_SANDBOX_BARE_RE = re.compile(r"<?sandbox:(/{1,3}[^\s<>()]+)>?")
_MAX_SANDBOX_UPLOAD_BYTES = 50 * 1024 * 1024
_SENSITIVE_FILE_NAMES = frozenset({
    ".env",
    "id_rsa",
    "id_ed25519",
    "id_ecdsa",
    "id_dsa",
    "credentials.json",
    "auth.json",
    "token.json",
    "secrets.json",
})
_SENSITIVE_EXTS = frozenset({".pem", ".key", ".p12", ".pfx", ".jks"})
_SENSITIVE_DIRS = frozenset({".ssh", ".aws", ".gnupg"})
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


def load_participated_threads(
    root: Path,
    *,
    prefix: str = "slack",
    max_threads: int = 4096,
) -> list[tuple[str, str]]:
    """Load persisted `(channel, thread_ts)` channel threads from `state/threads/*.json`."""
    threads_dir = root / "state" / "threads"
    if not threads_dir.is_dir():
        return []
    wanted_prefix = f"{prefix}:channel:"
    scored: list[tuple[int, str, str]] = []
    try:
        entries = list(threads_dir.glob("*.json"))
    except OSError:
        return []
    for p in entries:
        try:
            rec = json.loads(p.read_text(encoding="utf-8"))
        except Exception:
            continue
        if not isinstance(rec, dict):
            continue
        addr = rec.get("addr")
        if not isinstance(addr, str) or not addr.startswith(wanted_prefix):
            continue
        rest = addr[len(wanted_prefix) :]
        if ":" not in rest:
            continue
        ch, tts = rest.split(":", 1)
        if ch and tts and not ch.startswith("D"):
            scored.append((int(rec.get("updated_ms") or 0), ch, tts))
    scored.sort(key=lambda item: item[0])
    seen: set[tuple[str, str]] = set()
    ordered: list[tuple[str, str]] = []
    for _, ch, tts in scored[-max_threads:]:
        pair = (ch, tts)
        if pair not in seen:
            seen.add(pair)
            ordered.append(pair)
    return ordered


def route_slack_event(
    event: dict[str, Any],
    bot_user_id: str,
    bridge_channel_id: str | None,
    bot_allowlist: set[str],
    prefix: str = "slack",
    owner_ids: set[str] | None = None,
    owner_only: bool = False,
    participated_threads: Any = None,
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
    elif etype in ("message.groups", "message.mpim"):
        is_app_mention, implied_type = False, "group"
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
    ts = event.get("ts") if isinstance(event.get("ts"), str) else ""
    thread_ts = event.get("thread_ts") if isinstance(event.get("thread_ts"), str) else None
    in_participated_thread = bool(
        not is_dm
        and participated_threads
        and thread_ts
        and thread_ts != ts
        and (channel, thread_ts) in participated_threads
    )
    if not is_dm and not is_app_mention and not is_bridge and not in_participated_thread:
        return None

    if is_dm:
        addr = f"{prefix}:dm:{channel}:{thread_ts}" if thread_ts else f"{prefix}:dm:{channel}"
    elif is_bridge and not thread_ts:
        addr = f"{prefix}:channel:{channel}"
    else:
        addr = f"{prefix}:channel:{channel}:{thread_ts or ts}"

    addressed_to_other = (
        (is_bridge or in_participated_thread)
        and any(uid != bot_user_id for uid in mentioned_ids)
        and not mentions_self
    )
    ambient = (is_bridge and not mentions_self) or (in_participated_thread and addressed_to_other)
    clean_text = re.sub(rf"<@{re.escape(bot_user_id)}(?:\|[^>]*)?>", "", raw_text).strip()

    normalized: dict[str, Any] = {
        "id": f"{prefix}-{channel}-{ts}",
        "addr": addr,
        "kind": "message",
        "sender": user,
        "sender_id": user,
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


def _is_sensitive_upload_path(path: Path) -> bool:
    """Block auto-uploading private keys, .env files, or credential stores via sandbox: links."""
    candidates = [path]
    try:
        resolved = path.resolve()
        if resolved != path:
            candidates.append(resolved)
    except OSError:
        pass
    for p in candidates:
        name = p.name.lower()
        if (
            name in _SENSITIVE_FILE_NAMES
            or name.startswith(".env.")
            or name.endswith(".env")
            or p.suffix.lower() in _SENSITIVE_EXTS
            or any(part.lower() in _SENSITIVE_DIRS for part in p.parts)
        ):
            return True
    return False


def _normalize_sandbox_path(raw_path: str) -> Path:
    decoded = urllib.parse.unquote(raw_path)
    return Path("/" + decoded.lstrip("/"))


def resolve_sandbox_links(api: "SlackApi", target: SlackTarget, text: str) -> str:
    """Auto-upload local files referenced by ChatGPT-style `sandbox:/...` links and rewrite them.

    Preserves code fences and inline code untouched, deduplicates uploads when the same file is
    referenced multiple times in one message, refuses sensitive files (`.env`, private keys, etc.),
    and degrades gracefully if an upload fails or a path does not exist.
    """
    if not text or "sandbox:/" not in text:
        return text

    body, held = _hold_fences(text)

    def _hold_inline(match: re.Match[str]) -> str:
        held.append(match.group(0))
        return f"\x01{len(held) - 1}\x02"

    body = _INLINE_CODE_RE.sub(_hold_inline, body)
    if "sandbox:/" not in body:
        return _RESTORE_RE.sub(lambda m: held[int(m.group(1))], body)

    uploaded: dict[str, str | None] = {}

    def _upload_once(raw_path: str, title_hint: str) -> tuple[str | None, str]:
        local_path = _normalize_sandbox_path(raw_path)
        fname = local_path.name or "file"
        try:
            key = os.path.realpath(str(local_path))
        except OSError:
            key = str(local_path)
        if key in uploaded:
            return uploaded[key], fname
        if not local_path.is_file() or _is_sensitive_upload_path(local_path):
            uploaded[key] = None
            return None, fname
        try:
            size = local_path.stat().st_size
        except OSError:
            uploaded[key] = None
            return None, fname
        if size <= 0 or size > _MAX_SANDBOX_UPLOAD_BYTES:
            uploaded[key] = None
            return None, fname
        try:
            res = api.upload_file(target, local_path, title=title_hint or fname)
        except Exception as exc:
            print(f"slack: auto-upload for sandbox:{local_path} failed: {exc}", file=sys.stderr, flush=True)
            uploaded[key] = None
            return None, fname
        permalink = ""
        files = res.get("files")
        if isinstance(files, list):
            for f in files:
                if isinstance(f, dict):
                    url = str(f.get("permalink") or f.get("url_private") or "").strip()
                    if url:
                        permalink = url
                        break
        uploaded[key] = permalink
        return permalink, fname

    def _replace_md(match: re.Match[str]) -> str:
        label = match.group(2).strip()
        raw_path = match.group(3)
        res, fname = _upload_once(raw_path, label)
        if res is None:
            return match.group(0)
        display = label or fname
        if res:
            return f"[{display}]({res})"
        return f"{display} (uploaded to Slack)"

    def _replace_bare(match: re.Match[str]) -> str:
        raw_path = match.group(1)
        trimmed = raw_path.rstrip(".,;:!?")
        punct = raw_path[len(trimmed) :]
        if not trimmed:
            return match.group(0)
        res, fname = _upload_once(trimmed, "")
        if res is None:
            return match.group(0)
        if res:
            return f"{res}{punct}"
        return f"{fname} (uploaded to Slack){punct}"

    body = _SANDBOX_MD_RE.sub(_replace_md, body)
    body = _SANDBOX_BARE_RE.sub(_replace_bare, body)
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

    def auth_info(self) -> tuple[str, str | None]:
        data = self.post("auth.test", {})
        uid = data.get("user_id")
        if not isinstance(uid, str) or not uid:
            raise RuntimeError("auth.test: missing user_id")
        tid = data.get("team_id")
        return uid, (tid if isinstance(tid, str) and tid else None)

    def auth_user_id(self) -> str:
        return self.auth_info()[0]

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

    def start_stream(
        self,
        target: SlackTarget,
        *,
        chunks: list[dict[str, Any]],
        task_display_mode: str = "plan",
        recipient_user_id: str | None = None,
        recipient_team_id: str | None = None,
    ) -> dict[str, Any]:
        """Start a native Slack streaming message (`chat.startStream`) with typed `chunks`."""
        body: dict[str, Any] = {
            "channel": target.channel,
            "task_display_mode": task_display_mode,
            "chunks": chunks,
        }
        if target.thread_ts:
            body["thread_ts"] = target.thread_ts
        if recipient_user_id:
            body["recipient_user_id"] = recipient_user_id
        if recipient_team_id:
            body["recipient_team_id"] = recipient_team_id
        data = self.post("chat.startStream", body)
        return {
            "started": True,
            "ts": str(data.get("ts") or ""),
            "channel": str(data.get("channel") or target.channel),
        }

    def append_stream(
        self,
        channel: str,
        ts: str,
        *,
        chunks: list[dict[str, Any]],
    ) -> dict[str, Any]:
        """Append typed `chunks` (`plan_update`, `task_update`, `markdown_text`) to an active stream."""
        data = self.post("chat.appendStream", {"channel": channel, "ts": ts, "chunks": chunks})
        return {"appended": True, "ts": str(data.get("ts") or ts), "channel": channel}

    def stop_stream(
        self,
        channel: str,
        ts: str,
        *,
        chunks: list[dict[str, Any]] | None = None,
        blocks: list[dict[str, Any]] | None = None,
    ) -> dict[str, Any]:
        """Finalize an active native Slack stream (`chat.stopStream`)."""
        body: dict[str, Any] = {"channel": channel, "ts": ts}
        if chunks:
            body["chunks"] = chunks
        if blocks:
            body["blocks"] = blocks
        data = self.post("chat.stopStream", body)
        return {"stopped": True, "ts": str(data.get("ts") or ts), "channel": channel}

    def send_rendered(self, target: SlackTarget, text: str) -> dict[str, Any]:
        if is_silence_text(text):
            return {"posted": False}
        if "sandbox:/" in text:
            text = resolve_sandbox_links(self, target, text)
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


MAX_STREAM_MARKDOWN_CHARS = 11_500
MAX_STREAM_TASKS = 50
MAX_STREAM_DURATION_SECS = 540.0
_VALID_TASK_STATUSES = frozenset({"pending", "in_progress", "complete", "error"})
_STREAM_FALLBACK_ERRORS = frozenset({
    "invalid_thread_ts",
    "channel_type_not_supported",
    "missing_recipient_user_id",
    "missing_recipient_team_id",
    "unknown_method",
    "missing_scope",
    "not_allowed_token_type",
    "invalid_chunks",
    "message_not_in_streaming_state",
    "streaming_mode_mismatch",
    "cannot_provide_both_markdown_text_and_chunks",
    "msg_too_long",
    "enterprise_is_restricted",
    "invalid_arguments",
})


def _normalize_progress(progress: dict[str, Any] | None) -> tuple[str | None, list[dict[str, str]]]:
    """Validate and bound a `TurnProgress` payload into `(title, tasks)` ready for Slack."""
    if not isinstance(progress, dict):
        return None, []
    raw_tasks = progress.get("tasks")
    tasks: list[dict[str, str]] = []
    if isinstance(raw_tasks, list):
        overflow = 0
        seen: set[str] = set()
        for idx, item in enumerate(raw_tasks):
            if not isinstance(item, dict):
                continue
            tid = str(item.get("id") or f"task_{idx + 1}").strip()[:64]
            title = " ".join(str(item.get("title") or "").split())[:150]
            if not tid or not title or tid in seen:
                continue
            status = str(item.get("status") or "in_progress").strip().lower()
            if status not in _VALID_TASK_STATUSES:
                status = "in_progress"
            if len(tasks) >= MAX_STREAM_TASKS - 1 and len(raw_tasks) > MAX_STREAM_TASKS:
                overflow += 1
                continue
            seen.add(tid)
            entry: dict[str, str] = {"id": tid, "title": title, "status": status}
            for opt in ("details", "output"):
                val = item.get(opt)
                if isinstance(val, str) and val.strip():
                    entry[opt] = val.strip()[:2000]
            tasks.append(entry)
        if overflow > 0:
            tasks.append({
                "id": "krill_more",
                "title": f"+{overflow} more step{'s' if overflow != 1 else ''}",
                "status": "complete" if all(t["status"] == "complete" for t in tasks) else "in_progress",
            })
    raw_title = progress.get("title")
    title_str = " ".join(str(raw_title).split())[:150] if isinstance(raw_title, str) and raw_title.strip() else None
    if not title_str and tasks:
        done = sum(1 for t in tasks if t["status"] == "complete")
        title_str = f"{done}/{len(tasks)} complete"
    return title_str, tasks


def build_plan_block(progress: dict[str, Any] | None) -> dict[str, Any] | None:
    """Build a static Slack Block Kit `plan` block (used outside native threads, e.g. top-level DMs)."""
    title, tasks = _normalize_progress(progress)
    if not tasks:
        return None
    return {
        "type": "plan",
        "title": title or f"{sum(1 for t in tasks if t['status'] == 'complete')}/{len(tasks)} complete",
        "tasks": [
            {"task_id": t["id"], "title": t["title"], "status": t["status"]}
            for t in tasks[:MAX_STREAM_TASKS]
        ],
    }


class SlackStreamSession:
    """Delivers one turn's progressive updates to Slack using native `chat.*Stream` plan cards.

    Automatically reconciles append-only deltas (`plan_update`, `task_update`, `markdown_text`),
    guards Slack's 10-minute / 12k-char / 50-task stream limits, and falls back seamlessly to
    `chat.postMessage`/`chat.update` (with static `plan` blocks where supported) for top-level
    DMs, oversized file attachments, or workspaces/channels where streaming is unavailable.
    """

    def __init__(
        self,
        api: SlackApi,
        target: SlackTarget,
        *,
        recipient_user_id: str | None = None,
        recipient_team_id: str | None = None,
        native_enabled: bool = True,
    ) -> None:
        self.api = api
        self.target = target
        self.recipient_user_id = recipient_user_id if (recipient_user_id or "").startswith(("U", "W")) else None
        self.recipient_team_id = recipient_team_id or None
        is_dm = target.channel.startswith("D")
        can_native = (
            native_enabled
            and bool(target.thread_ts)
            and (is_dm or (bool(self.recipient_user_id) and bool(self.recipient_team_id)))
        )
        self.mode: str = "native" if can_native else "draft"
        self.ts: str | None = None
        self._started_at: float = 0.0
        self._plan_title: str | None = None
        self._tasks: dict[str, dict[str, str]] = {}
        self._last_source_text: str = ""
        self._md_sent: int = 0
        self._last_draft_sig: str = ""
        self._plan_blocks_supported: bool = True

    def _stage_progress_chunks(
        self,
        progress: dict[str, Any] | None,
        *,
        finalize: bool = False,
        failed: bool = False,
    ) -> tuple[list[dict[str, Any]], str | None, dict[str, dict[str, str]]]:
        """Compute minimal delta `plan_update` + `task_update` chunks without mutating self."""
        next_title = self._plan_title
        next_tasks = {k: dict(v) for k, v in self._tasks.items()}
        chunks: list[dict[str, Any]] = []
        terminal = "error" if failed else "complete"

        in_title, in_tasks = _normalize_progress(progress)
        if in_tasks:
            seen_ids: set[str] = set()
            for task in in_tasks:
                tid = task["id"]
                seen_ids.add(tid)
                prev = next_tasks.get(tid)
                status = terminal if (finalize and task["status"] in ("pending", "in_progress")) else task["status"]
                upd: dict[str, Any] = {
                    "type": "task_update",
                    "id": tid,
                    "title": task["title"],
                    "status": status,
                }
                field_changed = False
                next_row: dict[str, str] = {
                    "title": task["title"],
                    "status": status,
                    "details": prev["details"] if prev else "",
                    "output": prev["output"] if prev else "",
                }
                for opt in ("details", "output"):
                    inc = task.get(opt, "")
                    prev_val = next_row[opt]
                    if inc and inc != prev_val:
                        delta = inc[len(prev_val):] if inc.startswith(prev_val) else (f" · {inc}" if prev_val else inc)
                        if delta:
                            upd[opt] = delta
                            next_row[opt] = (prev_val + delta) if not inc.startswith(prev_val) else inc
                            field_changed = True
                if prev is None or prev["title"] != task["title"] or prev["status"] != status or field_changed:
                    chunks.append(upd)
                next_tasks[tid] = next_row

            # Close out any previously emitted row omitted from the latest snapshot.
            for old_id, old_row in list(next_tasks.items()):
                if old_id not in seen_ids and old_row["status"] in ("pending", "in_progress"):
                    old_row["status"] = terminal
                    chunks.append({
                        "type": "task_update",
                        "id": old_id,
                        "title": old_row["title"],
                        "status": terminal,
                    })

        if finalize and next_tasks:
            for tid, row in next_tasks.items():
                if row["status"] in ("pending", "in_progress"):
                    row["status"] = terminal
                    chunks.append({
                        "type": "task_update",
                        "id": tid,
                        "title": row["title"],
                        "status": terminal,
                    })

        desired_title: str | None = None
        if finalize and next_tasks:
            done = sum(1 for r in next_tasks.values() if r["status"] == "complete")
            desired_title = "Failed" if failed else f"{done}/{len(next_tasks)} complete"
        elif in_title:
            desired_title = in_title
        if desired_title and desired_title != next_title:
            chunks.insert(0, {"type": "plan_update", "title": desired_title})
            next_title = desired_title

        return chunks, next_title, next_tasks

    def _stage_text_delta(self, text: str) -> tuple[str, bool, str, int]:
        """Return `(delta, overflowed, next_source_text, next_md_sent)` for append-only `markdown_text`."""
        if not text or is_silence_text(text):
            return "", False, self._last_source_text, self._md_sent
        if self._md_sent == 0:
            delta = text
        elif text.startswith(self._last_source_text):
            delta = text[len(self._last_source_text):]
        else:
            delta = "\n\n" + text
        if not delta:
            return "", False, text, self._md_sent
        if self._md_sent + len(delta) > MAX_STREAM_MARKDOWN_CHARS:
            return "", True, self._last_source_text, self._md_sent
        return delta, False, text, self._md_sent + len(delta)

    def _commit(
        self,
        title: str | None,
        tasks: dict[str, dict[str, str]],
        source_text: str,
        md_sent: int,
    ) -> None:
        self._plan_title = title
        self._tasks = tasks
        self._last_source_text = source_text
        self._md_sent = md_sent

    def _abort_open_message(self) -> None:
        if not self.ts:
            return
        ts = self.ts
        self.ts = None
        if self.mode == "native":
            try:
                self.api.stop_stream(self.target.channel, ts)
            except Exception:
                pass
        try:
            self.api.delete_message(self.target.channel, ts)
        except Exception:
            pass

    def _deliver_draft(
        self,
        text: str,
        progress: dict[str, Any] | None,
        *,
        partial: bool,
        failed: bool = False,
    ) -> None:
        if is_silence_text(text) and not partial:
            self._abort_open_message()
            return
        plan_blk = build_plan_block(progress) if self._plan_blocks_supported else None
        if plan_blk is not None and not partial:
            for t in plan_blk["tasks"]:
                if t["status"] in ("pending", "in_progress"):
                    t["status"] = "error" if failed else "complete"
            done = sum(1 for t in plan_blk["tasks"] if t["status"] == "complete")
            plan_blk["title"] = "Failed" if failed else f"{done}/{len(plan_blk['tasks'])} complete"

        has_text = bool(text) and not is_silence_text(text)
        post_plan = plan_post(text) if has_text else {"kind": "empty"}
        is_file_attach = post_plan["kind"] == "file_attach"
        sig = json.dumps({"p": plan_blk, "t": text if has_text else "", "partial": partial}, sort_keys=True)
        if partial and sig == self._last_draft_sig:
            return

        if plan_blk is not None and not is_file_attach and (not has_text or len(text) <= MAX_STREAM_MARKDOWN_CHARS):
            blocks: list[dict[str, Any]] = [plan_blk]
            if has_text:
                md_text = text if not partial else (text[: MAX_SLACK_TEXT - 4].rstrip() + " …" if len(text) > MAX_SLACK_TEXT - 4 else text)
                blocks.append({"type": "markdown", "text": md_text})
            fallback = to_slack_mrkdwn(text)[:MAX_SLACK_TEXT] if has_text else plan_blk["title"]
            try:
                if self.ts:
                    self.api.update_message(self.target.channel, self.ts, fallback, blocks=blocks)
                else:
                    res = self.api.post_rich(self.target, fallback, blocks=blocks)
                    if res.get("ts"):
                        self.ts = str(res["ts"])
                self._last_draft_sig = sig
                if not partial:
                    self.ts = None
                return
            except SlackApiError as exc:
                if exc.code in ("invalid_blocks", "invalid_blocks_format"):
                    self._plan_blocks_supported = False
                elif exc.code in ("message_not_found", "cant_update_message") and not partial:
                    self.ts = None
                    self.api.send_rendered(self.target, text)
                    return
                else:
                    raise

        if plan_blk is not None and is_file_attach and not partial:
            # Finalize the plan card with a concise lead, then attach the full markdown file.
            lead = str(post_plan.get("lead") or "Full output attached:")
            blocks = [plan_blk, {"type": "markdown", "text": lead[:MAX_SLACK_TEXT]}]
            try:
                if self.ts:
                    self.api.update_message(self.target.channel, self.ts, lead, blocks=blocks)
                    self.ts = None
                else:
                    self.api.post_rich(self.target, lead, blocks=blocks)
                stamp = _dt.datetime.now(_dt.timezone.utc).strftime("%Y-%m-%d-%H-%M-%S")
                self.api.upload_text_file(
                    self.target.channel,
                    self.target.thread_ts,
                    f"reply-{stamp}.md",
                    str(post_plan.get("full") or text),
                    "Full output attached:",
                )
                return
            except SlackApiError as exc:
                if exc.code in ("invalid_blocks", "invalid_blocks_format"):
                    self._plan_blocks_supported = False
                else:
                    raise

        # Classic mrkdwn / chunk / file-attach path
        if partial:
            if not has_text:
                return
            if self.ts:
                self.api.update_rendered(self.target, self.ts, text, partial=True)
            else:
                res = self.api.send_partial_rendered(self.target, text)
                if res.get("ts"):
                    self.ts = str(res["ts"])
            self._last_draft_sig = sig
        else:
            if self.ts:
                try:
                    self.api.update_rendered(self.target, self.ts, text, partial=False)
                except SlackApiError as exc:
                    if exc.code in ("message_not_found", "cant_update_message"):
                        self.api.send_rendered(self.target, text)
                    else:
                        raise
                self.ts = None
            else:
                self.api.send_rendered(self.target, text)

    def push(
        self,
        text: str,
        progress: dict[str, Any] | None = None,
        *,
        partial: bool,
        failed: bool = False,
    ) -> None:
        """Process one streamed partial or final outbox message for this turn."""
        if self.mode != "native":
            self._deliver_draft(text, progress, partial=partial, failed=failed)
            return

        if partial:
            # Close before Slack's 10-minute stream cap so tasks never auto-error.
            if self.ts and (time.monotonic() - self._started_at) >= MAX_STREAM_DURATION_SECS:
                fin_chunks, next_title, next_tasks = self._stage_progress_chunks(progress, finalize=True, failed=False)
                try:
                    self.api.stop_stream(self.target.channel, self.ts, chunks=fin_chunks or None)
                except Exception:
                    pass
                self._commit(next_title, next_tasks, self._last_source_text, self._md_sent)
                self.ts = None
                self.mode = "draft"
                return

            prog_chunks, next_title, next_tasks = self._stage_progress_chunks(progress, finalize=False)
            delta, overflowed, next_src, next_sent = self._stage_text_delta(text)
            chunks = list(prog_chunks)
            if delta and not overflowed:
                chunks.append({"type": "markdown_text", "text": delta})
            if not chunks:
                return
            if self.ts is None:
                try:
                    res = self.api.start_stream(
                        self.target,
                        chunks=chunks,
                        task_display_mode="plan",
                        recipient_user_id=self.recipient_user_id,
                        recipient_team_id=self.recipient_team_id,
                    )
                except SlackApiError as exc:
                    if exc.code in _STREAM_FALLBACK_ERRORS:
                        self.mode = "draft"
                        self._deliver_draft(text, progress, partial=True, failed=failed)
                        return
                    raise
                if res.get("ts"):
                    self.ts = str(res["ts"])
                    self._started_at = time.monotonic()
                    self._commit(next_title, next_tasks, next_src, next_sent)
            else:
                try:
                    self.api.append_stream(self.target.channel, self.ts, chunks=chunks)
                    self._commit(next_title, next_tasks, next_src, next_sent)
                except SlackApiError as exc:
                    if exc.code in _STREAM_FALLBACK_ERRORS:
                        self.ts = None
                        self.mode = "draft"
                    else:
                        raise
            return

        # Final delivery (`partial=False`) in native mode
        if is_silence_text(text):
            self._abort_open_message()
            return

        post_plan = plan_post(text)
        is_file_attach = post_plan["kind"] == "file_attach"
        prog_chunks, next_title, next_tasks = self._stage_progress_chunks(
            progress, finalize=True, failed=failed
        )
        delta, overflowed, next_src, next_sent = self._stage_text_delta(text)

        if self.ts is not None:
            ts = self.ts
            if is_file_attach or overflowed:
                try:
                    self.api.stop_stream(self.target.channel, ts, chunks=prog_chunks or None)
                except SlackApiError as exc:
                    if exc.code not in _STREAM_FALLBACK_ERRORS:
                        raise
                self.ts = None
                self.api.send_rendered(self.target, text)
                return
            final_chunks = list(prog_chunks)
            if delta:
                final_chunks.append({"type": "markdown_text", "text": delta})
            try:
                self.api.stop_stream(self.target.channel, ts, chunks=final_chunks or None)
                self._commit(next_title, next_tasks, next_src, next_sent)
                self.ts = None
                return
            except SlackApiError as exc:
                if exc.code in _STREAM_FALLBACK_ERRORS:
                    self.ts = None
                    if delta or self._md_sent == 0:
                        self.api.send_rendered(self.target, text)
                    return
                raise

        # No stream was opened yet (fast turn): open+stop native stream if we have progress tasks!
        if next_tasks and not is_file_attach and not overflowed:
            chunks = list(prog_chunks)
            if delta:
                chunks.append({"type": "markdown_text", "text": delta})
            try:
                res = self.api.start_stream(
                    self.target,
                    chunks=chunks,
                    task_display_mode="plan",
                    recipient_user_id=self.recipient_user_id,
                    recipient_team_id=self.recipient_team_id,
                )
            except SlackApiError as exc:
                if exc.code in _STREAM_FALLBACK_ERRORS:
                    self.mode = "draft"
                    self._deliver_draft(text, progress, partial=False, failed=failed)
                    return
                raise
            started_ts = str(res.get("ts") or "")
            self._commit(next_title, next_tasks, next_src, next_sent)
            if started_ts:
                try:
                    self.api.stop_stream(self.target.channel, started_ts)
                except SlackApiError as exc:
                    if exc.code not in _STREAM_FALLBACK_ERRORS:
                        raise
            return

        if next_tasks:
            self.mode = "draft"
            self._deliver_draft(text, progress, partial=False, failed=failed)
        else:
            self.api.send_rendered(self.target, text)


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
