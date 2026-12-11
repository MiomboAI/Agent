"""Inbound Slack rich-message & interactive-action normalization.

Separates inbound parsing, cached user resolution, private file ingestion,
attachment/Block Kit text extraction, mid-thread context hydration, and
`block_actions` routing cleanly from the Slack HTTP/rendering library.
"""

from __future__ import annotations

import json
import os
import re
import shutil
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "lib"))
from krill_plugin import atomic_write_bytes

MAX_DOWNLOAD_BYTES = 25 * 1024 * 1024
MAX_IMAGE_DOWNLOAD_BYTES = 50 * 1024 * 1024
VIEWABLE_IMAGE_TARGET_BYTES = 3_500_000
MAX_INLINE_TEXT_BYTES = 4096
MAX_INLINE_TEXT_CHARS = 2400
USER_CACHE_TTL_SECS = 600.0
THREAD_CONTEXT_LIMIT = 12
_MENTION_RE = re.compile(r"<@(U[A-Z0-9]+|W[A-Z0-9]+)(?:\|([^>]*))?>")
_SAFE_NAME_RE = re.compile(r"[^A-Za-z0-9._-]+")


class SlackUserCache:
    """Thread-safe best-effort TTL cache mapping Slack user IDs to display names."""

    def __init__(self, api: Any, ttl_secs: float = USER_CACHE_TTL_SECS) -> None:
        self._api = api
        self._ttl = ttl_secs
        self._lock = threading.Lock()
        self._names: dict[str, str] = {}
        self._last_bulk: float = 0.0
        self._miss_at: dict[str, float] = {}

    def refresh_bulk(self) -> None:
        now = time.monotonic()
        with self._lock:
            if self._last_bulk > 0.0 and (now - self._last_bulk) < self._ttl:
                return
            self._last_bulk = now
        try:
            fresh: dict[str, str] = {}
            for person in self._api.list_people():
                uid = str(person.get("id") or "").strip()
                name = str(person.get("name") or "").strip()
                if uid and name:
                    fresh[uid] = name
            if fresh:
                with self._lock:
                    self._names.update(fresh)
        except Exception:
            pass

    def resolve_name(self, user_id: str) -> str | None:
        uid = user_id.strip()
        if not uid:
            return None
        now = time.monotonic()
        with self._lock:
            cached = self._names.get(uid)
            need_bulk = self._last_bulk == 0.0 or (now - self._last_bulk) >= self._ttl
            if cached is not None and not need_bulk:
                return cached
        if need_bulk:
            self.refresh_bulk()
            with self._lock:
                if uid in self._names:
                    return self._names[uid]
        with self._lock:
            if uid in self._names:
                return self._names[uid]
            if now - self._miss_at.get(uid, 0.0) < 300.0:
                return None
            self._miss_at[uid] = now
        try:
            data = self._api.get("users.info", {"user": uid})
            member = data.get("user") or {}
            prof = member.get("profile") or {}
            name = (
                str(prof.get("display_name") or "").strip()
                or str(prof.get("real_name") or "").strip()
                or str(member.get("real_name") or "").strip()
                or str(member.get("name") or "").strip()
            )
            if name:
                with self._lock:
                    self._names[uid] = name
                return name
        except Exception:
            pass
        return None

    def format_sender(self, user_id: str) -> str:
        name = self.resolve_name(user_id)
        if name and name != user_id:
            return f"{name} ({user_id})"
        return user_id

    def annotate_mentions(self, text: str) -> str:
        """Annotate bare `<@U...>` tokens with cached names (`<@U...|Name>`) for model clarity."""
        if "<@" not in text:
            return text

        def _repl(match: re.Match[str]) -> str:
            uid = match.group(1)
            label = match.group(2)
            if label:
                return match.group(0)
            name = self._names.get(uid)
            return f"<@{uid}|{name}>" if name else match.group(0)

        return _MENTION_RE.sub(_repl, text)


def _human_size(num_bytes: int | None) -> str:
    if num_bytes is None or num_bytes < 0:
        return "unknown size"
    if num_bytes < 1024:
        return f"{num_bytes} B"
    if num_bytes < 1024 * 1024:
        return f"{num_bytes / 1024:.1f} KB"
    return f"{num_bytes / (1024 * 1024):.1f} MB"


def _safe_filename(raw: str, fallback: str) -> str:
    base = Path(raw or fallback).name
    cleaned = _SAFE_NAME_RE.sub("_", base).strip("._")
    return cleaned[:96] or fallback


def _is_text_mimetype(mime: str, filename: str) -> bool:
    m = mime.lower()
    if m.startswith("text/") or m in (
        "application/json",
        "application/xml",
        "application/javascript",
        "application/x-yaml",
        "application/yaml",
        "application/toml",
    ):
        return True
    ext = Path(filename).suffix.lower()
    return ext in {
        ".txt", ".md", ".json", ".yaml", ".yml", ".toml", ".csv", ".tsv",
        ".py", ".rs", ".ts", ".tsx", ".js", ".jsx", ".sh", ".sql", ".log", ".diff", ".patch",
    }


def downscale_image_for_viewing(
    src: Path,
    mime: str,
    max_bytes: int = VIEWABLE_IMAGE_TARGET_BYTES,
) -> tuple[Path, str, int] | None:
    """Create a private (`0600`) downscaled JPEG sibling for oversized images (>3.5 MB)
    while preserving the full-resolution original untouched. Uses whichever local tool is
    available (`PIL`, macOS `sips`, `ffmpeg`, `magick`, `convert`) with zero hard deps."""
    if not mime.lower().startswith("image/"):
        return None
    try:
        if not src.is_file() or src.stat().st_size <= max_bytes:
            return None
    except OSError:
        return None

    dest = src.with_name(f"{src.stem}.view.jpg")
    tmp = src.with_name(f".{dest.name}.{os.getpid()}.tmp.jpg")

    def _finish() -> tuple[Path, str, int] | None:
        try:
            sz = tmp.stat().st_size
            if 0 < sz <= max_bytes:
                os.chmod(tmp, 0o600)
                os.replace(tmp, dest)
                return dest, "image/jpeg", sz
        except OSError:
            pass
        tmp.unlink(missing_ok=True)
        return None

    # 1. Try Pillow if installed
    try:
        from PIL import Image  # type: ignore

        for max_dim, quality in ((2048, 86), (1280, 76)):
            with Image.open(src) as img:
                img = img.convert("RGB")
                img.thumbnail((max_dim, max_dim))
                img.save(tmp, format="JPEG", quality=quality, optimize=True)
            res = _finish()
            if res is not None:
                return res
    except Exception:
        tmp.unlink(missing_ok=True)

    # 2. Try native host CLI tools (`sips`, `ffmpeg`, `magick`, `convert`)
    for max_dim, ff_q, im_q in ((2048, "4", "82"), (1280, "7", "72")):
        vf = f"scale='min({max_dim},iw)':'min({max_dim},ih)':force_original_aspect_ratio=decrease"
        geom = f"{max_dim}x{max_dim}>"
        cmds = [
            ["sips", "-Z", str(max_dim), "-s", "format", "jpeg", "-s", "formatOptions", im_q, str(src), "--out", str(tmp)],
            ["ffmpeg", "-y", "-v", "error", "-i", str(src), "-frames:v", "1", "-vf", vf, "-q:v", ff_q, str(tmp)],
            ["magick", str(src), "-resize", geom, "-quality", im_q, str(tmp)],
            ["convert", str(src), "-resize", geom, "-quality", im_q, str(tmp)],
        ]
        for cmd in cmds:
            if not shutil.which(cmd[0]):
                continue
            tmp.unlink(missing_ok=True)
            try:
                proc = subprocess.run(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=20, check=False)
            except (OSError, subprocess.SubprocessError):
                continue
            if proc.returncode == 0:
                res = _finish()
                if res is not None:
                    return res
    tmp.unlink(missing_ok=True)
    return None


def _is_trusted_slack_file_url(url: str) -> bool:
    """Verify URL points to a trusted Slack HTTPS file host before sending `SLACK_BOT_TOKEN`."""
    parsed = urllib.parse.urlparse(url)
    host = (parsed.hostname or "").lower()
    if parsed.scheme == "http" and host in ("127.0.0.1", "localhost", "::1"):
        # Allow local mock servers during offline tests when explicitly pointed at loopback.
        return True
    if parsed.scheme != "https" or not host:
        return False
    allowed_suffixes = (".slack.com", ".slack-edge.com", ".slack-files.com")
    if host == "slack.com" or any(host.endswith(s) for s in allowed_suffixes):
        return True
    extra = os.environ.get("SLACK_FILE_ALLOWED_HOSTS", "").strip()
    if extra:
        allowed_extra = {h.strip().lower() for h in extra.split(",") if h.strip()}
        if host in allowed_extra:
            return True
    return False


class _SafeSlackRedirectHandler(urllib.request.HTTPRedirectHandler):
    """Strip Authorization header if a redirect ever leaves trusted Slack file domains."""

    def redirect_request(self, req, fp, code, msg, headers, newurl):  # type: ignore[override]
        new_req = super().redirect_request(req, fp, code, msg, headers, newurl)
        if new_req is not None and not _is_trusted_slack_file_url(newurl):
            new_req.remove_header("Authorization")
            new_req.remove_header("authorization")
        return new_req


def download_slack_file(
    root: Path,
    bot_token: str,
    file_obj: dict[str, Any],
    ts_tag: str,
) -> dict[str, Any]:
    """Download one Slack private file safely into `state/attachments/slack/` (mode 0600)."""
    fid = str(file_obj.get("id") or "file").strip()
    name = str(file_obj.get("name") or file_obj.get("title") or f"{fid}.bin").strip()
    mime = str(file_obj.get("mimetype") or "application/octet-stream").strip()
    size = file_obj.get("size") if isinstance(file_obj.get("size"), int) else None
    permalink = str(file_obj.get("permalink") or "").strip()
    url = str(file_obj.get("url_private_download") or file_obj.get("url_private") or "").strip()
    limit_bytes = MAX_IMAGE_DOWNLOAD_BYTES if mime.lower().startswith("image/") else MAX_DOWNLOAD_BYTES
    info: dict[str, Any] = {
        "id": fid,
        "name": name,
        "mimetype": mime,
        "size": size,
        "permalink": permalink,
        "local_path": None,
        "view_path": None,
        "view_mimetype": None,
        "view_size": None,
        "inline_preview": None,
        "note": None,
    }
    if not url or not bot_token:
        info["note"] = "no downloadable URL"
        return info
    if not _is_trusted_slack_file_url(url):
        info["note"] = "refused untrusted file host"
        return info
    if size is not None and size > limit_bytes:
        info["note"] = f"exceeds {limit_bytes // (1024 * 1024)} MB download limit"
        return info

    try:
        opener = urllib.request.build_opener(_SafeSlackRedirectHandler())
        req = urllib.request.Request(url, headers={"Authorization": f"Bearer {bot_token}"}, method="GET")
        with opener.open(req, timeout=25) as resp:
            ctype = (resp.headers.get("Content-Type") or "").lower()
            raw = resp.read(limit_bytes + 1)
        if len(raw) > limit_bytes:
            info["note"] = f"exceeds {limit_bytes // (1024 * 1024)} MB download limit"
            return info
        # Slack redirects unauthenticated/missing-files:read downloads to an HTML login page.
        if "text/html" in ctype and "html" not in mime.lower():
            info["note"] = "download requires files:read scope"
            return info
    except (urllib.error.URLError, urllib.error.HTTPError, OSError) as exc:
        info["note"] = f"download failed: {exc}"
        return info

    attach_dir = root / "state" / "attachments" / "slack"
    safe_ts = _SAFE_NAME_RE.sub("_", ts_tag or str(int(time.time())))[:24]
    safe_name = _safe_filename(name, f"{fid}.bin")
    dest = attach_dir / f"{safe_ts}-{fid[:12]}-{safe_name}"
    atomic_write_bytes(dest, raw)

    info["local_path"] = str(dest)
    info["size"] = len(raw)
    if mime.lower().startswith("image/") and len(raw) > VIEWABLE_IMAGE_TARGET_BYTES:
        scaled = downscale_image_for_viewing(dest, mime)
        if scaled is not None:
            vpath, vmime, vsize = scaled
            info["view_path"] = str(vpath)
            info["view_mimetype"] = vmime
            info["view_size"] = vsize
    if _is_text_mimetype(mime, safe_name) and len(raw) <= MAX_INLINE_TEXT_BYTES:
        try:
            decoded = raw.decode("utf-8")
            if decoded.strip():
                info["inline_preview"] = decoded[:MAX_INLINE_TEXT_CHARS]
        except UnicodeDecodeError:
            pass
    return info


def extract_attachments_summary(attachments: list[Any]) -> list[str]:
    """Render Slack legacy/unfurled/forwarded `attachments` into readable lines."""
    lines: list[str] = []
    for att in attachments:
        if not isinstance(att, dict):
            continue
        parts: list[str] = []
        pretext = str(att.get("pretext") or "").strip()
        author = str(att.get("author_name") or "").strip()
        title = str(att.get("title") or "").strip()
        title_link = str(att.get("title_link") or "").strip()
        body = str(att.get("text") or "").strip()
        fallback = str(att.get("fallback") or "").strip()
        footer = str(att.get("footer") or "").strip()
        img = str(att.get("image_url") or att.get("thumb_url") or "").strip()
        if pretext:
            parts.append(pretext)
        if author:
            parts.append(f"Author: {author}")
        if title:
            parts.append(f"Title: {title}" + (f" ({title_link})" if title_link else ""))
        if body:
            parts.append(body)
        elif fallback and not parts:
            parts.append(fallback)
        for field in att.get("fields") or []:
            if isinstance(field, dict):
                ft = str(field.get("title") or "").strip()
                fv = str(field.get("value") or "").strip()
                if ft or fv:
                    parts.append(f"- {ft}: {fv}" if ft else f"- {fv}")
        if img:
            parts.append(f"Image: {img}")
        if footer:
            parts.append(f"({footer})")
        if parts:
            lines.append("[Slack attachment]\n" + "\n".join(parts))
    return lines


def _extract_rich_text_elements(elements: list[Any]) -> str:
    out: list[str] = []
    for elem in elements:
        if not isinstance(elem, dict):
            continue
        et = elem.get("type")
        if et == "text":
            out.append(str(elem.get("text") or ""))
        elif et == "link":
            url = str(elem.get("url") or "")
            lbl = str(elem.get("text") or url)
            out.append(f"{lbl} ({url})" if lbl and url and lbl != url else (lbl or url))
        elif et == "user":
            uid = str(elem.get("user_id") or "")
            if uid:
                out.append(f"<@{uid}>")
        elif et == "channel":
            cid = str(elem.get("channel_id") or "")
            if cid:
                out.append(f"<#{cid}>")
        elif et == "emoji":
            name = str(elem.get("name") or "")
            if name:
                out.append(f":{name}:")
        elif et in ("rich_text_section", "rich_text_preformatted", "rich_text_quote"):
            sub = _extract_rich_text_elements(elem.get("elements") or [])
            if et == "rich_text_preformatted":
                out.append(f"\n```\n{sub}\n```\n")
            elif et == "rich_text_quote":
                out.append(f"\n> {sub}\n")
            else:
                out.append(sub)
        elif et == "rich_text_list":
            for item in elem.get("elements") or []:
                if isinstance(item, dict):
                    sub = _extract_rich_text_elements(item.get("elements") or [])
                    if sub.strip():
                        out.append(f"\n- {sub.strip()}")
    return "".join(out)


def extract_blocks_summary(blocks: list[Any], base_text: str = "") -> list[str]:
    """Extract structured Block Kit details not already present in plain `text`."""
    extras: list[str] = []
    base_norm = " ".join(base_text.split())
    for blk in blocks:
        if not isinstance(blk, dict):
            continue
        btype = blk.get("type")
        if btype == "image":
            url = str(blk.get("image_url") or "").strip()
            alt = str(blk.get("alt_text") or "").strip()
            title_obj = blk.get("title")
            title = str(title_obj.get("text") or "").strip() if isinstance(title_obj, dict) else ""
            if url:
                label = title or alt or "image"
                extras.append(f"[Block image: {label} -> {url}]")
        elif btype == "table":
            rows = blk.get("rows") or []
            rendered: list[str] = []
            for row in rows:
                if not isinstance(row, list):
                    continue
                cells: list[str] = []
                for cell in row:
                    if isinstance(cell, dict):
                        if cell.get("type") == "raw_text":
                            cells.append(str(cell.get("text") or "").strip())
                        elif cell.get("type") == "rich_text":
                            cells.append(_extract_rich_text_elements(cell.get("elements") or []).strip())
                if cells:
                    rendered.append("| " + " | ".join(cells) + " |")
            if rendered:
                extras.append("[Block table]\n" + "\n".join(rendered))
        elif btype in ("header", "section", "markdown"):
            txt = ""
            if btype == "markdown":
                txt = str(blk.get("text") or "").strip()
            elif isinstance(blk.get("text"), dict):
                txt = str(blk["text"].get("text") or "").strip()
            if txt and " ".join(txt.split()) not in base_norm:
                extras.append(txt)
            for field in blk.get("fields") or []:
                if isinstance(field, dict):
                    ft = str(field.get("text") or "").strip()
                    if ft and " ".join(ft.split()) not in base_norm:
                        extras.append(ft)
        elif btype == "context":
            ctx_parts = []
            for el in blk.get("elements") or []:
                if isinstance(el, dict) and el.get("text"):
                    ctx_parts.append(str(el["text"]).strip())
            joined = " · ".join(ctx_parts)
            if joined and " ".join(joined.split()) not in base_norm:
                extras.append(f"[Context: {joined}]")
        elif btype == "rich_text" and not base_norm:
            rendered = _extract_rich_text_elements(blk.get("elements") or []).strip()
            if rendered:
                extras.append(rendered)
    return extras


def enrich_inbound_event(
    normalized: dict[str, Any],
    raw_event: dict[str, Any],
    *,
    root: Path | None = None,
    api: Any = None,
    user_cache: SlackUserCache | None = None,
    bot_token: str = "",
) -> dict[str, Any]:
    """Enrich a routed Slack event with resolved sender names, files, attachments, blocks, and thread context."""
    text = str(normalized.get("text") or "")
    ts = str(raw_event.get("ts") or "")
    channel = str(raw_event.get("channel") or "")
    thread_ts = raw_event.get("thread_ts") if isinstance(raw_event.get("thread_ts"), str) else None

    if user_cache is not None:
        raw_sender = str(normalized.get("sender") or "")
        normalized["sender"] = user_cache.format_sender(raw_sender)
        text = user_cache.annotate_mentions(text)

    sections: list[str] = []
    if text.strip():
        sections.append(text.strip())

    # 1. Slack uploaded files & images
    files = raw_event.get("files")
    if isinstance(files, list) and files:
        file_lines: list[str] = []
        for fobj in files:
            if not isinstance(fobj, dict):
                continue
            if root is not None and bot_token:
                dl = download_slack_file(root, bot_token, fobj, ts)
            else:
                dl = {
                    "name": str(fobj.get("name") or fobj.get("title") or "file"),
                    "mimetype": str(fobj.get("mimetype") or "application/octet-stream"),
                    "size": fobj.get("size") if isinstance(fobj.get("size"), int) else None,
                    "permalink": str(fobj.get("permalink") or ""),
                    "local_path": None,
                    "inline_preview": None,
                    "note": None,
                }
            meta = f"{dl['name']} ({dl['mimetype']}, {_human_size(dl['size'])})"
            if dl["local_path"]:
                if dl.get("view_path"):
                    line = (
                        f"[Attached file: {meta} -> {dl['local_path']} "
                        f"(viewable copy: {dl['view_path']}, {dl.get('view_mimetype') or 'image/jpeg'}, "
                        f"{_human_size(dl.get('view_size'))})]"
                    )
                else:
                    line = f"[Attached file: {meta} -> {dl['local_path']}]"
            elif dl["permalink"]:
                note = f" ({dl['note']})" if dl["note"] else ""
                line = f"[Attached file: {meta}{note} — {dl['permalink']}]"
            else:
                note = f" ({dl['note']})" if dl["note"] else ""
                line = f"[Attached file: {meta}{note}]"
            if dl.get("inline_preview"):
                line += f"\n```\n{dl['inline_preview']}\n```"
            file_lines.append(line)
        if file_lines:
            sections.append("\n".join(file_lines))

    # 2. Slack attachments (unfurls, forwarded messages, integration cards)
    attachments = raw_event.get("attachments")
    if isinstance(attachments, list) and attachments:
        sections.extend(extract_attachments_summary(attachments))

    # 3. Slack Block Kit content (tables, images, headers, sections, rich_text)
    blocks = raw_event.get("blocks")
    if isinstance(blocks, list) and blocks:
        sections.extend(extract_blocks_summary(blocks, base_text=text))

    body = "\n\n".join(s for s in sections if s.strip())

    # 4. Mid-thread @mention context hydration on first contact with an existing thread
    #    (skipped for control commands such as `/reset`, which the kernel matches verbatim).
    if (
        api is not None
        and root is not None
        and thread_ts
        and thread_ts != ts
        and not normalized.get("ambient")
        and not _is_control_command(body)
        and not _thread_has_session(root, str(normalized.get("addr") or ""))
    ):
        ctx = _fetch_thread_context(api, channel, thread_ts, exclude_ts=ts, user_cache=user_cache)
        if ctx:
            body = f"[Prior Slack thread context ({len(ctx)} earlier messages)]\n" + "\n".join(ctx) + "\n\n[Current message]\n" + body

    normalized["text"] = body
    return normalized


def _is_control_command(text: str) -> bool:
    return text.strip().lower() == "/reset"


def _fnv1a_hex(text: str) -> str:
    """Mirror of the kernel's `fnv1a_hex` thread-file naming (64-bit FNV-1a, 16 hex chars)."""
    h = 0xCBF29CE484222325
    for b in text.encode("utf-8"):
        h ^= b
        h = (h * 0x100000001B3) & 0xFFFFFFFFFFFFFFFF
    return f"{h:016x}"


def _thread_has_session(root: Path, addr: str) -> bool:
    """True when the kernel already holds a live engine session for `addr` (so no re-hydration)."""
    if not addr:
        return False
    path = root / "state" / "threads" / f"{_fnv1a_hex(addr)}.json"
    try:
        rec = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return False
    return bool(rec.get("session_id"))


def _fetch_thread_context(
    api: Any,
    channel: str,
    thread_ts: str,
    *,
    exclude_ts: str,
    user_cache: SlackUserCache | None,
) -> list[str]:
    try:
        from slack_lib import SlackTarget

        data = api.read_history(SlackTarget(channel=channel, thread_ts=thread_ts), limit=THREAD_CONTEXT_LIMIT + 2)
        msgs = data.get("messages") or []
    except Exception:
        return []
    out: list[str] = []
    for msg in msgs:
        if not isinstance(msg, dict):
            continue
        mts = str(msg.get("ts") or "")
        if mts == exclude_ts:
            continue
        uid = str(msg.get("user") or msg.get("bot_id") or "unknown")
        who = user_cache.format_sender(uid) if user_cache and uid.startswith(("U", "W")) else uid
        txt = str(msg.get("text") or "").strip()
        if user_cache and txt:
            txt = user_cache.annotate_mentions(txt)
        if not txt and isinstance(msg.get("files"), list) and msg["files"]:
            names = ", ".join(str(f.get("name") or "file") for f in msg["files"] if isinstance(f, dict))
            txt = f"[files: {names}]"
        if txt:
            out.append(f"- {who}: {txt[:400]}")
    return out[-THREAD_CONTEXT_LIMIT:]


def route_slack_interaction(
    payload: dict[str, Any],
    bot_user_id: str,
    bridge_channel_id: str | None,
    bot_allowlist: set[str],
    *,
    prefix: str = "slack",
    owner_ids: set[str] | None = None,
    owner_only: bool = False,
    user_cache: SlackUserCache | None = None,
) -> tuple[dict[str, Any], dict[str, Any]] | None:
    """Route a Slack Socket Mode `interactive` (`block_actions`) payload into a normalized inbox event.

    Returns `(normalized_event, meta)` where `meta` carries channel/message_ts/choice info
    so the listener can update resolved choice buttons in place.
    """
    if payload.get("type") != "block_actions":
        return None
    user_obj = payload.get("user") or {}
    uid = str(user_obj.get("id") or "").strip()
    if not uid or uid == bot_user_id:
        return None

    trust: str | None = None
    if owner_ids:
        if uid in owner_ids:
            trust = "owner"
        elif owner_only:
            return None
        else:
            trust = "external"

    actions = payload.get("actions") or []
    if not isinstance(actions, list) or not actions:
        return None
    action = actions[0] if isinstance(actions[0], dict) else None
    if action is None:
        return None

    channel_obj = payload.get("channel") or {}
    container = payload.get("container") or {}
    message = payload.get("message") or {}
    channel = str(channel_obj.get("id") or container.get("channel_id") or "").strip()
    msg_ts = str(message.get("ts") or container.get("message_ts") or "").strip()
    thread_ts = str(message.get("thread_ts") or container.get("thread_ts") or "").strip() or None
    action_ts = str(action.get("action_ts") or f"{time.time():.6f}").strip()
    action_id = str(action.get("action_id") or "action").strip()
    atype = str(action.get("type") or "button").strip()

    # Extract selected value / label across all Slack Block Kit interactive element types.
    raw_value: Any = action.get("value")
    label = ""
    if atype == "button":
        lbl_obj = action.get("text")
        label = str(lbl_obj.get("text") or "").strip() if isinstance(lbl_obj, dict) else ""
    elif atype in ("static_select", "external_select", "conversations_select", "channels_select", "users_select"):
        sel = action.get("selected_option") or {}
        if isinstance(sel, dict) and sel:
            raw_value = sel.get("value")
            lbl_obj = sel.get("text")
            label = str(lbl_obj.get("text") or "").strip() if isinstance(lbl_obj, dict) else ""
        else:
            raw_value = (
                action.get("selected_conversation")
                or action.get("selected_channel")
                or action.get("selected_user")
            )
    elif atype in ("multi_static_select", "checkboxes"):
        selected = action.get("selected_options") or []
        vals = [str(o.get("value") or "") for o in selected if isinstance(o, dict)]
        lbls = [
            str((o.get("text") or {}).get("text") or "")
            for o in selected
            if isinstance(o, dict)
        ]
        raw_value = ", ".join(v for v in vals if v)
        label = ", ".join(l for l in lbls if l)
    elif atype == "radio_buttons":
        sel = action.get("selected_option") or {}
        raw_value = sel.get("value") if isinstance(sel, dict) else None
        lbl_obj = sel.get("text") if isinstance(sel, dict) else None
        label = str(lbl_obj.get("text") or "").strip() if isinstance(lbl_obj, dict) else ""
    elif atype == "overflow":
        sel = action.get("selected_option") or {}
        raw_value = sel.get("value") if isinstance(sel, dict) else None
        lbl_obj = sel.get("text") if isinstance(sel, dict) else None
        label = str(lbl_obj.get("text") or "").strip() if isinstance(lbl_obj, dict) else ""
    elif atype == "datepicker":
        raw_value = action.get("selected_date")
    elif atype == "timepicker":
        raw_value = action.get("selected_time")
    elif atype == "plain_text_input":
        raw_value = action.get("value")

    # Decode structured choice button payload if produced by `send_choices`
    encoded_addr = None
    choice_question = None
    choice_label = label
    if isinstance(raw_value, str) and raw_value.startswith("{"):
        try:
            parsed = json.loads(raw_value)
            if isinstance(parsed, dict):
                if isinstance(parsed.get("addr"), str) and parsed["addr"].startswith(f"{prefix}:"):
                    encoded_addr = parsed["addr"]
                if isinstance(parsed.get("label"), str) and parsed["label"]:
                    choice_label = parsed["label"]
                if isinstance(parsed.get("question"), str):
                    choice_question = parsed["question"]
        except json.JSONDecodeError:
            pass

    if encoded_addr:
        addr = encoded_addr
    else:
        if not channel:
            return None
        is_dm = channel.startswith("D")
        is_bridge = bool(bridge_channel_id) and channel == bridge_channel_id
        if is_dm:
            addr = f"{prefix}:dm:{channel}:{thread_ts}" if thread_ts else f"{prefix}:dm:{channel}"
        elif is_bridge and not thread_ts:
            addr = f"{prefix}:channel:{channel}"
        else:
            addr = f"{prefix}:channel:{channel}:{thread_ts or msg_ts}"

    user_name = (
        str(user_obj.get("name") or user_obj.get("username") or "").strip()
        or (user_cache.resolve_name(uid) if user_cache else None)
    )
    sender = f"{user_name} ({uid})" if user_name and user_name != uid else uid

    chosen_display = choice_label or str(raw_value or "").strip() or action_id
    if choice_question:
        text = f"[Slack interactive choice] Selected \"{chosen_display}\" for question: {choice_question}"
    else:
        text = f"[Slack interactive action `{action_id}` ({atype})] Selected: {chosen_display}"

    normalized: dict[str, Any] = {
        "id": f"{prefix}-act-{channel}-{action_ts}",
        "addr": addr,
        "kind": "message",
        "sender": sender,
        "sender_id": uid,
        "text": text,
        "ts_ms": int(time.time() * 1000),
        "from_bot": False,
        "ambient": False,
        "addressed_to_other": False,
    }
    if trust is not None:
        normalized["trust"] = trust

    meta = {
        "channel": channel,
        "message_ts": msg_ts,
        "action_ts": action_ts,
        "action_id": action_id,
        "is_choice": choice_question is not None,
        "question": choice_question,
        "chosen": chosen_display,
        "user_id": uid,
        "user_name": user_name or uid,
    }
    return normalized, meta


def route_slack_slash_command(
    payload: dict[str, Any],
    bridge_channel_id: str | None,
    *,
    prefix: str = "slack",
    owner_ids: set[str] | None = None,
    owner_only: bool = False,
    user_cache: SlackUserCache | None = None,
) -> dict[str, Any] | None:
    """Route a Socket Mode `slash_commands` payload (e.g. `/reset`) into a normalized inbox message.

    Slash commands carry no thread, so they address the DM or the channel's top-level conversation.
    """
    command = str(payload.get("command") or "").strip()
    uid = str(payload.get("user_id") or "").strip()
    channel = str(payload.get("channel_id") or "").strip()
    if not command.startswith("/") or not uid or not channel:
        return None

    trust: str | None = None
    if owner_ids:
        if uid in owner_ids:
            trust = "owner"
        elif owner_only:
            return None
        else:
            trust = "external"

    is_dm = channel.startswith("D")
    addr = f"{prefix}:dm:{channel}" if is_dm else f"{prefix}:channel:{channel}"
    name = str(payload.get("user_name") or "").strip() or (user_cache.resolve_name(uid) if user_cache else None)
    sender = f"{name} ({uid})" if name and name != uid else uid
    text = f"{command} {str(payload.get('text') or '').strip()}".strip()
    trigger = str(payload.get("trigger_id") or f"{time.time():.6f}")

    normalized: dict[str, Any] = {
        "id": f"{prefix}-cmd-{channel}-{trigger}",
        "addr": addr,
        "kind": "message",
        "sender": sender,
        "sender_id": uid,
        "text": text,
        "ts_ms": int(time.time() * 1000),
        "from_bot": False,
        "ambient": False,
        "addressed_to_other": False,
    }
    if trust is not None:
        normalized["trust"] = trust
    return normalized
