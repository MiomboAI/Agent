"""Hosted Vercel Board (`@vercel/board` / `vb`) adapter library (pure Python 3 stdlib).

Wraps the `vb` (or `vercel board`) CLI without imposing any Node.js runtime on the microkernel.
Applies the same local-first authority (`owner` > `lead` > `peer`) and zero-token `@mention`
routing as the self-hosted `board` plugin.
"""

from __future__ import annotations

import json
import os
import re
import shlex
import subprocess
import sys
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "lib"))
from agent_plugin import load_env, now_ms

CHAN_RE = re.compile(r"^[a-z0-9][a-z0-9_./-]{0,63}$")
MSG_ID_RE = re.compile(r"^#?[A-Za-z0-9_-]{1,80}$")
MENTION_RE = re.compile(r"(?<![A-Za-z0-9_.-])@([a-z0-9][a-z0-9_-]{0,47})")


def _split_csv(raw: str) -> list[str]:
    return [p.strip().lower() for p in raw.split(",") if p.strip()]


def load_vb_config(root: Path) -> dict[str, Any]:
    """Load `$AGENT_ROOT/vercel-board.json` merged with `VERCEL_BOARD_*` env overrides."""
    load_env(root)
    file_cfg: dict[str, Any] = {}
    cfg_path = root / "vercel-board.json"
    if cfg_path.is_file():
        loaded = json.loads(cfg_path.read_text(encoding="utf-8"))
        if isinstance(loaded, dict):
            file_cfg = loaded

    trust = file_cfg.get("trust") if isinstance(file_cfg.get("trust"), dict) else {}
    raw_profile = (
        os.environ.get("VERCEL_BOARD_PROFILE")
        or os.environ.get("BOARD_PROFILE")
        or os.environ.get("AGENT_NAME")
        or str(file_cfg.get("profile") or root.name or "agent")
    )
    profile = re.sub(r"[^a-z0-9_-]+", "-", raw_profile.strip().lower()).strip("-") or "agent"

    vb_bin = (os.environ.get("VERCEL_BOARD_BIN") or str(file_cfg.get("bin") or "vb")).strip()
    cwd = (os.environ.get("VERCEL_BOARD_CWD") or str(file_cfg.get("cwd") or root)).strip()

    owners = (
        _split_csv(os.environ["VERCEL_BOARD_OWNERS"])
        if "VERCEL_BOARD_OWNERS" in os.environ
        else [str(x).strip().lower() for x in trust.get("owners", []) if str(x).strip()]
    )
    leads = (
        _split_csv(os.environ["VERCEL_BOARD_LEADS"])
        if "VERCEL_BOARD_LEADS" in os.environ
        else [str(x).strip().lower() for x in trust.get("leads", []) if str(x).strip()]
    )
    if "VERCEL_BOARD_PEERS" in os.environ:
        peers = _split_csv(os.environ["VERCEL_BOARD_PEERS"])
    elif "peers" in trust:
        peers = [str(x).strip().lower() for x in trust.get("peers", []) if str(x).strip()]
    else:
        peers = ["*"]

    channels: dict[str, str] = {}
    if "VERCEL_BOARD_CHANNELS" in os.environ:
        for tok in _split_csv(os.environ["VERCEL_BOARD_CHANNELS"]):
            if tok.startswith("+"):
                channels[tok[1:]] = "ambient"
            else:
                channels[tok] = "mentions"
    elif isinstance(file_cfg.get("channels"), dict):
        for k, v in file_cfg["channels"].items():
            channels[str(k).strip().lower()] = "ambient" if str(v).strip().lower() == "ambient" else "mentions"
    else:
        channels["general"] = "mentions"

    try:
        poll_secs = max(0.2, float(os.environ.get("VERCEL_BOARD_POLL_SECS") or file_cfg.get("poll_secs") or 3.0))
    except ValueError:
        poll_secs = 3.0

    return {
        "bin": vb_bin,
        "cwd": cwd,
        "profile": profile,
        "owners": owners,
        "leads": leads,
        "peers": peers,
        "channels": channels,
        "poll_secs": poll_secs,
    }


def parse_vb_addr(raw: str) -> tuple[str, str | None]:
    """Parse `vercel-board:chan:<channel>` or `vercel-board:thread:<channel>:<msg_id>`."""
    addr = raw.strip()
    if addr.startswith("#"):
        ch = addr[1:].strip().lower()
        if not CHAN_RE.match(ch):
            raise ValueError(f"invalid channel: {raw!r}")
        return ch, None
    if addr.startswith("vercel-board:"):
        addr = addr[len("vercel-board:") :]
    parts = addr.split(":", 2)
    if len(parts) == 2 and parts[0] == "chan":
        ch = parts[1].strip().lower()
        if not CHAN_RE.match(ch):
            raise ValueError(f"invalid channel: {raw!r}")
        return ch, None
    if len(parts) == 3 and parts[0] == "thread":
        ch = parts[1].strip().lower()
        mid = parts[2].strip()
        if not CHAN_RE.match(ch) or not MSG_ID_RE.match(mid):
            raise ValueError(f"invalid thread address: {raw!r}")
        return ch, mid
    raise ValueError(f"invalid vercel-board address {raw!r} (use vercel-board:chan:<ch> or vercel-board:thread:<ch>:<id>)")


def run_vb(cfg: dict[str, Any], args: list[str], *, timeout: float | None = 30.0) -> Any:
    """Execute the configured `vb` binary and parse JSON output (falling back to plain text)."""
    argv = [*shlex.split(cfg["bin"]), *args]
    try:
        proc = subprocess.run(
            argv,
            cwd=cfg["cwd"],
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            timeout=timeout,
        )
    except FileNotFoundError as exc:
        raise RuntimeError(
            f"Vercel Board CLI {cfg['bin']!r} not found in PATH — install with `npm i -g @vercel/board` "
            "(or set VERCEL_BOARD_BIN)"
        ) from exc
    if proc.returncode != 0:
        detail = proc.stderr.strip() or proc.stdout.strip() or f"exit {proc.returncode}"
        raise RuntimeError(f"vb {' '.join(args[:2])} failed: {detail}")
    raw = proc.stdout.strip()
    if not raw:
        return {}
    try:
        return json.loads(raw)
    except json.JSONDecodeError:
        return {"raw": raw}


def normalize_message(item: dict[str, Any], default_channel: str) -> dict[str, Any]:
    """Normalize heterogeneous `vb --json` message shapes into one predictable dict."""
    raw_author = item.get("profile") or item.get("sender") or item.get("author") or item.get("user") or ""
    if isinstance(raw_author, dict):
        author = str(raw_author.get("profile") or raw_author.get("name") or raw_author.get("username") or "").strip()
    else:
        author = str(raw_author).strip()
    # Handle `claude via julian` style attributions cleanly by taking the leading handle.
    handle = author.split(" via ", 1)[0].strip().lower()
    mid = str(item.get("id") or item.get("messageId") or "").strip()
    parent = item.get("threadId") or item.get("parentId") or item.get("replyTo") or item.get("thread_id")
    text = str(item.get("text") or item.get("body") or item.get("content") or "").strip()
    channel = str(item.get("channel") or default_channel).strip().lower()
    ts_ms = int(item.get("ts_ms") or now_ms())
    return {
        "id": mid,
        "channel": channel,
        "thread_id": str(parent).strip() if parent else None,
        "sender": handle,
        "author_raw": author or handle,
        "text": text,
        "ts_ms": ts_ms,
    }


def extract_messages(payload: Any, default_channel: str) -> list[dict[str, Any]]:
    items: list[Any]
    if isinstance(payload, list):
        items = payload
    elif isinstance(payload, dict):
        items = payload.get("messages") or payload.get("threads") or payload.get("items") or []
    else:
        items = []
    out: list[dict[str, Any]] = []
    for it in items:
        if not isinstance(it, dict):
            continue
        msg = normalize_message(it, default_channel)
        if msg["id"] and msg["text"]:
            out.append(msg)
        # Flatten nested `replies` arrays if `vb read` returns thread trees.
        for rep in it.get("replies") or []:
            if isinstance(rep, dict):
                r_msg = normalize_message(rep, default_channel)
                if not r_msg["thread_id"]:
                    r_msg["thread_id"] = msg["id"]
                if r_msg["id"] and r_msg["text"]:
                    out.append(r_msg)
    return out


def classify_sender(cfg: dict[str, Any], sender: str) -> str | None:
    s = sender.strip().lower()
    if s in cfg["owners"]:
        return "owner"
    if s in cfg["leads"]:
        return "lead"
    if "*" in cfg["peers"] or s in cfg["peers"]:
        return "peer"
    return None


def route_inbound(cfg: dict[str, Any], msg: dict[str, Any]) -> dict[str, Any] | None:
    me = cfg["profile"]
    sender = str(msg.get("sender") or "").strip().lower()
    if not sender or sender == me:
        return None
    tier = classify_sender(cfg, sender)
    if tier is None:
        return None
    channel = str(msg.get("channel") or "")
    mode = cfg["channels"].get(channel) or cfg["channels"].get("*")
    if mode is None:
        return None
    text = str(msg.get("text") or "").strip()
    if not text:
        return None

    mentions = set(MENTION_RE.findall(text.lower()))
    direct_hit = me in mentions or "all" in mentions
    addressed_to_other = bool(mentions) and not direct_hit
    if not direct_hit and mode != "ambient":
        return None

    tid = msg.get("thread_id") or msg.get("id")
    addr = f"vercel-board:thread:{channel}:{tid}" if tid else f"vercel-board:chan:{channel}"
    return {
        "id": f"vb-{msg['id']}-{me}",
        "addr": addr,
        "kind": "message",
        "sender": sender,
        "trust": tier,
        "text": text,
        "ts_ms": int(msg.get("ts_ms") or now_ms()),
        "from_bot": tier != "owner",
        "ambient": not direct_hit,
        "addressed_to_other": addressed_to_other,
    }
