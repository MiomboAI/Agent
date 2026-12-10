"""Lightweight multi-agent DM & group message board (pure Python 3 stdlib + SQLite WAL).

One 2-table SQLite WAL store (`messages` + `peers`), one tiny JSON-RPC surface, three transports:
  - Local path (`/srv/agent-board`): direct SQLite WAL, 0 daemons, 0 ports (<1 ms)
  - SSH (`ssh://[user@]host[:port]/path`): zero open ports, persistent JSON-line RPC stream
  - Tailnet HTTP (`http://100.x.y.z:7331`): optional stdlib hub with Bearer / per-principal tokens

Authority is strictly local to each receiving agent (`board.json` or `KRILL_BOARD_*` env vars):
  owner (human boss) > lead (coordinator agent) > peer (equal collaborator); unlisted dropped at 0 tokens.
"""

from __future__ import annotations

import hmac
import json
import os
import queue
import re
import shlex
import socket
import sqlite3
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from contextlib import closing
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any, Callable, Iterator

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "lib"))
from krill_plugin import (
    DirWatcher,
    classify_trust,
    ensure_private_dir,
    extract_mentions,
    load_env,
    now_ms,
)

HANDLE_RE = re.compile(r"^[a-z0-9][a-z0-9_-]{0,47}$")
ONLINE_WINDOW_MS = 90_000
DEFAULT_MAX_HOPS = 6


# ---------------------------------------------------------------------------
# Config, handles, addresses, trust & routing
# ---------------------------------------------------------------------------


def clean_handle(raw: str, label: str = "name") -> str:
    val = raw.strip().lower()
    if not HANDLE_RE.match(val):
        raise ValueError(f"invalid {label} {raw!r} (expected lowercase [a-z0-9][a-z0-9_-]*)")
    return val


def _split_csv(raw: str) -> list[str]:
    return [p.strip().lower() for p in raw.split(",") if p.strip()]


def dm_channel(a: str, b: str) -> str:
    x, y = sorted((clean_handle(a, "peer"), clean_handle(b, "peer")))
    return f"dm:{x}:{y}"


def parse_dm_peer(channel: str, me: str) -> str | None:
    if not channel.startswith("dm:"):
        return None
    parts = channel.split(":")
    if len(parts) != 3:
        return None
    _, a, b = parts
    if a == me:
        return b
    if b == me:
        return a
    return None


def parse_board_addr(raw: str, me: str) -> tuple[str, int | None]:
    """Resolve `board:dm:<peer>`, `board:dm:<a>:<b>`, `board:chan:<chan>`, or `board:thread:<chan>:<id>`."""
    addr = raw.strip()
    if addr.startswith("@"):
        return dm_channel(me, addr[1:]), None
    if addr.startswith("#"):
        return clean_handle(addr[1:], "channel"), None
    if addr.startswith("board:"):
        addr = addr[6:]
    parts = addr.split(":")
    if len(parts) == 2 and parts[0] == "dm":
        return dm_channel(me, parts[1]), None
    if len(parts) == 3 and parts[0] == "dm":
        return dm_channel(parts[1], parts[2]), None
    if len(parts) == 2 and parts[0] == "chan":
        return clean_handle(parts[1], "channel"), None
    if len(parts) == 3 and parts[0] == "thread":
        return clean_handle(parts[1], "channel"), int(parts[2])
    raise ValueError(
        f"invalid board address {raw!r} "
        "(use board:dm:<peer>, board:dm:<a>:<b>, board:chan:<chan>, or board:thread:<chan>:<id>)"
    )


def format_board_addr(channel: str, thread_id: int | None, me: str) -> str | None:
    if channel.startswith("dm:"):
        peer = parse_dm_peer(channel, me)
        return f"board:dm:{peer}" if peer else None
    if thread_id is not None:
        return f"board:thread:{channel}:{thread_id}"
    return f"board:chan:{channel}"


def load_board_config(root: Path) -> dict[str, Any]:
    """Load local `$KRILL_ROOT/board.json` merged with `KRILL_BOARD_*` env overrides."""
    load_env(root)
    file_cfg: dict[str, Any] = {}
    cfg_path = root / "board.json"
    if cfg_path.is_file():
        loaded = json.loads(cfg_path.read_text(encoding="utf-8"))
        if isinstance(loaded, dict):
            file_cfg = loaded

    trust = file_cfg.get("trust") if isinstance(file_cfg.get("trust"), dict) else {}
    raw_name = os.environ.get("KRILL_NAME") or str(file_cfg.get("name") or root.name or "agent")
    norm_name = re.sub(r"[^a-z0-9_-]+", "-", raw_name.strip().lower()).strip("-") or "agent"
    name = clean_handle(norm_name[:48], "agent name")

    board_uri = (os.environ.get("KRILL_BOARD") or str(file_cfg.get("board") or "")).strip()
    if not board_uri:
        board_uri = str(root / "state" / "board")

    owners = (
        _split_csv(os.environ["KRILL_BOARD_OWNERS"])
        if "KRILL_BOARD_OWNERS" in os.environ
        else [str(x).strip().lower() for x in trust.get("owners", []) if str(x).strip()]
    )
    leads = (
        _split_csv(os.environ["KRILL_BOARD_LEADS"])
        if "KRILL_BOARD_LEADS" in os.environ
        else [str(x).strip().lower() for x in trust.get("leads", []) if str(x).strip()]
    )
    if "KRILL_BOARD_PEERS" in os.environ:
        peers = _split_csv(os.environ["KRILL_BOARD_PEERS"])
    elif "peers" in trust:
        peers = [str(x).strip().lower() for x in trust.get("peers", []) if str(x).strip()]
    else:
        peers = ["*"]

    channels: dict[str, str] = {}
    if "KRILL_BOARD_CHANNELS" in os.environ:
        for tok in _split_csv(os.environ["KRILL_BOARD_CHANNELS"]):
            if tok == "*":
                channels["*"] = "mentions"
            elif tok == "+*":
                channels["*"] = "ambient"
            elif tok.startswith("+"):
                channels[clean_handle(tok[1:], "channel")] = "ambient"
            else:
                channels[clean_handle(tok, "channel")] = "mentions"
    elif isinstance(file_cfg.get("channels"), dict):
        for k, v in file_cfg["channels"].items():
            key = str(k).strip().lower()
            mode = str(v).strip().lower()
            chan_key = "*" if key == "*" else clean_handle(key, "channel")
            channels[chan_key] = "ambient" if mode == "ambient" else "mentions"
    else:
        # Default: wake whenever @mentioned in ANY channel (including brand-new project channels!)
        # while spending 0 LLM tokens on unmentioned chatter.
        channels["*"] = "mentions"

    try:
        max_hops = max(1, int(os.environ.get("KRILL_BOARD_MAX_HOPS") or file_cfg.get("max_hops") or DEFAULT_MAX_HOPS))
    except ValueError:
        max_hops = DEFAULT_MAX_HOPS

    return {
        "board": board_uri,
        "name": name,
        "summary": (os.environ.get("KRILL_BOARD_SUMMARY") or str(file_cfg.get("summary") or "")).strip(),
        "owners": owners,
        "leads": leads,
        "peers": peers,
        "channels": channels,
        "max_hops": max_hops,
        "token": (os.environ.get("KRILL_BOARD_TOKEN") or "").strip() or None,
        "ssh_bin": (os.environ.get("KRILL_BOARD_SSH_BIN") or "ssh").strip(),
        "remote_agent": (os.environ.get("KRILL_BOARD_REMOTE_AGENT") or "krill").strip(),
    }


def classify_sender(cfg: dict[str, Any], sender: str) -> str | None:
    """Compute sender trust tier strictly from THIS agent's local config (never self-declared)."""
    return classify_trust(cfg["owners"], cfg["leads"], cfg["peers"], sender)


def route_inbound(cfg: dict[str, Any], msg: dict[str, Any]) -> dict[str, Any] | None:
    """Decide whether `msg` should wake this agent; returns normalized inbox Event dict or None (0 tokens)."""
    me = cfg["name"]
    sender = str(msg.get("sender") or "").strip().lower()
    if not sender or sender == me:
        return None
    tier = classify_sender(cfg, sender)
    if tier is None:
        return None
    hop = int(msg.get("hop") or 0)
    if tier != "owner" and hop >= int(cfg["max_hops"]):
        return None

    channel = str(msg.get("channel") or "")
    thread_id = msg.get("thread_id")
    text = str(msg.get("text") or "").strip()
    if not text:
        return None

    if channel.startswith("dm:"):
        peer = parse_dm_peer(channel, me)
        if not peer:
            return None
        addr = f"board:dm:{peer}"
        ambient = False
        addressed_to_other = False
    else:
        mode = cfg["channels"].get(channel) or cfg["channels"].get("*")
        if mode is None:
            return None
        mentions = extract_mentions(text)
        direct_hit = me in mentions or "all" in mentions
        addressed_to_other = bool(mentions) and not direct_hit
        if not direct_hit and mode != "ambient":
            return None
        ambient = not direct_hit
        addr = format_board_addr(channel, thread_id, me)
        if not addr:
            return None

    return {
        "id": f"brd-{msg['id']}-{me}",
        "addr": addr,
        "kind": "message",
        "sender": sender,
        "trust": tier,
        "text": text,
        "ts_ms": int(msg.get("ts_ms") or now_ms()),
        "from_bot": tier != "owner",
        "ambient": ambient,
        "addressed_to_other": addressed_to_other,
        "_board_hop": hop,
        "_board_tier": tier,
    }


# ---------------------------------------------------------------------------
# Local SQLite WAL Store (2 tables) + JSON-RPC dispatcher
# ---------------------------------------------------------------------------


class LocalBoardStore:
    """Two-table SQLite WAL message board (`messages` + `peers`) with live edits & event hooks."""

    def __init__(
        self,
        board_dir: Path,
        on_event: Callable[[str, dict[str, Any]], None] | None = None,
    ) -> None:
        self.board_dir = board_dir
        self._on_event = on_event
        ensure_private_dir(board_dir)
        self.db_path = board_dir / "board.sqlite"
        self._init_db()

    def _emit(self, event_type: str, payload: dict[str, Any]) -> None:
        if self._on_event is not None:
            try:
                self._on_event(event_type, payload)
            except Exception:
                pass

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(str(self.db_path), timeout=10.0)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA busy_timeout=10000")
        conn.execute("PRAGMA synchronous=NORMAL")
        return conn

    def _init_db(self) -> None:
        # Fast-path: if schema is already up to date, take 0 write locks!
        if self.db_path.is_file():
            try:
                with closing(self._connect()) as conn:
                    names = {
                        r[0]
                        for r in conn.execute(
                            "SELECT name FROM sqlite_master WHERE type='table' AND name IN ('messages', 'peers')"
                        ).fetchall()
                    }
                    if names == {"messages", "peers"}:
                        cols = {r[1] for r in conn.execute("PRAGMA table_info(messages)").fetchall()}
                        if "updated_ms" in cols:
                            return
            except sqlite3.OperationalError:
                pass

        for attempt in range(15):
            try:
                with closing(self._connect()) as conn:
                    conn.execute("PRAGMA journal_mode=WAL")
                    conn.executescript(
                        """
                        CREATE TABLE IF NOT EXISTS messages (
                            id         INTEGER PRIMARY KEY AUTOINCREMENT,
                            channel    TEXT    NOT NULL,
                            thread_id  INTEGER,
                            sender     TEXT    NOT NULL,
                            text       TEXT    NOT NULL,
                            hop        INTEGER NOT NULL DEFAULT 0,
                            ts_ms      INTEGER NOT NULL,
                            updated_ms INTEGER NOT NULL DEFAULT 0
                        );
                        CREATE INDEX IF NOT EXISTS idx_messages_chan_id ON messages(channel, id);
                        CREATE TABLE IF NOT EXISTS peers (
                            name         TEXT    PRIMARY KEY,
                            host         TEXT    NOT NULL,
                            summary      TEXT    NOT NULL DEFAULT '',
                            model        TEXT    NOT NULL DEFAULT '',
                            last_seen_ms INTEGER NOT NULL
                        );
                        """
                    )
                    cols = {r[1] for r in conn.execute("PRAGMA table_info(messages)").fetchall()}
                    if "updated_ms" not in cols:
                        conn.execute("ALTER TABLE messages ADD COLUMN updated_ms INTEGER NOT NULL DEFAULT 0")
                    conn.execute("CREATE INDEX IF NOT EXISTS idx_messages_updated ON messages(updated_ms)")
                break
            except sqlite3.OperationalError as exc:
                if "locked" not in str(exc).lower() and "busy" not in str(exc).lower():
                    raise
                if attempt == 14:
                    raise
                time.sleep(0.02 * (attempt + 1))
        try:
            os.chmod(self.db_path, 0o600)
        except OSError:
            pass

    def tips(self) -> tuple[int, int]:
        """Return `(max_id, max_updated_ms)` currently stored."""
        with closing(self._connect()) as conn:
            row = conn.execute(
                "SELECT COALESCE(MAX(id), 0) AS tip_id, COALESCE(MAX(updated_ms), 0) AS tip_upd FROM messages"
            ).fetchone()
        return int(row["tip_id"]), int(row["tip_upd"])

    def read_edits(
        self,
        after_updated_ms: int,
        channel: str | None = None,
        thread_id: int | None = None,
        limit: int = 100,
    ) -> list[dict[str, Any]]:
        """Return messages edited strictly after `after_updated_ms` in chronological edit order."""
        clauses = ["updated_ms > ?"]
        args: list[Any] = [int(after_updated_ms)]
        if channel:
            clauses.append("channel = ?")
            args.append(str(channel).strip().lower())
        if thread_id is not None:
            tid = int(thread_id)
            clauses.append("(id = ? OR thread_id = ?)")
            args.extend([tid, tid])
        where = " AND ".join(clauses)
        with closing(self._connect()) as conn:
            rows = conn.execute(
                f"SELECT id, channel, thread_id, sender, text, hop, ts_ms, updated_ms "
                f"FROM messages WHERE {where} ORDER BY updated_ms ASC LIMIT ?",
                [*args, max(1, min(200, int(limit)))],
            ).fetchall()
        return [dict(r) for r in rows]

    def dispatch(self, op: str, params: dict[str, Any], auth_sender: str | None = None) -> dict[str, Any]:
        if op == "post":
            channel = str(params.get("channel") or "").strip().lower()
            if not channel or (not channel.startswith("dm:") and not HANDLE_RE.match(channel)):
                raise ValueError(f"invalid channel: {channel!r}")
            sender = clean_handle(auth_sender or str(params.get("sender") or ""), "sender")
            text = str(params.get("text") or "").strip()
            if not text:
                raise ValueError("message text must not be empty")
            thread_id = int(params["thread_id"]) if params.get("thread_id") is not None else None
            hop = max(0, int(params.get("hop") or 0))
            ts = now_ms()
            with closing(self._connect()) as conn:
                with conn:
                    cur = conn.execute(
                        "INSERT INTO messages(channel, thread_id, sender, text, hop, ts_ms, updated_ms) "
                        "VALUES (?, ?, ?, ?, ?, ?, 0)",
                        (channel, thread_id, sender, text, hop, ts),
                    )
                    msg_id = int(cur.lastrowid or 0)
            msg = {
                "id": msg_id,
                "channel": channel,
                "thread_id": thread_id,
                "sender": sender,
                "text": text,
                "hop": hop,
                "ts_ms": ts,
                "updated_ms": 0,
            }
            self._emit("message", msg)
            return msg

        if op == "edit":
            msg_id = int(params.get("id") or 0)
            if msg_id <= 0:
                raise ValueError("edit requires positive integer message id")
            sender = clean_handle(auth_sender or str(params.get("sender") or ""), "sender")
            text = str(params.get("text") or "").strip()
            if not text:
                raise ValueError("edited text must not be empty")
            with closing(self._connect()) as conn:
                conn.isolation_level = None
                conn.execute("BEGIN IMMEDIATE")
                try:
                    row = conn.execute(
                        "SELECT id, channel, thread_id, sender, text, hop, ts_ms, updated_ms "
                        "FROM messages WHERE id = ?",
                        (msg_id,),
                    ).fetchone()
                    if row is None:
                        raise ValueError(f"message #{msg_id} not found")
                    if str(row["sender"]).lower() != sender:
                        raise PermissionError(f"sender {sender!r} cannot edit message #{msg_id} owned by {row['sender']!r}")
                    max_upd_row = conn.execute("SELECT COALESCE(MAX(updated_ms), 0) AS m FROM messages").fetchone()
                    upd = max(now_ms(), int(max_upd_row["m"]) + 1)
                    conn.execute(
                        "UPDATE messages SET text = ?, updated_ms = ? WHERE id = ?",
                        (text, upd, msg_id),
                    )
                    conn.execute("COMMIT")
                except Exception:
                    conn.execute("ROLLBACK")
                    raise
            msg = {
                "id": int(row["id"]),
                "channel": str(row["channel"]),
                "thread_id": row["thread_id"],
                "sender": str(row["sender"]),
                "text": text,
                "hop": int(row["hop"]),
                "ts_ms": int(row["ts_ms"]),
                "updated_ms": upd,
            }
            self._emit("edit", msg)
            return msg

        if op == "read":
            channel = params.get("channel")
            thread_id = params.get("thread_id")
            after_id = int(params.get("after_id") or 0)
            limit = max(1, min(200, int(params.get("limit") or 50)))
            clauses = ["id > ?"]
            args: list[Any] = [after_id]
            if channel:
                clauses.append("channel = ?")
                args.append(str(channel).strip().lower())
            if thread_id is not None:
                tid = int(thread_id)
                clauses.append("(id = ? OR thread_id = ?)")
                args.extend([tid, tid])
            where = " AND ".join(clauses)
            with closing(self._connect()) as conn:
                if after_id > 0:
                    rows = conn.execute(
                        f"SELECT id, channel, thread_id, sender, text, hop, ts_ms, updated_ms "
                        f"FROM messages WHERE {where} ORDER BY id ASC LIMIT ?",
                        [*args, limit],
                    ).fetchall()
                else:
                    rows = list(
                        reversed(
                            conn.execute(
                                f"SELECT id, channel, thread_id, sender, text, hop, ts_ms, updated_ms "
                                f"FROM messages WHERE {where} ORDER BY id DESC LIMIT ?",
                                [*args, limit],
                            ).fetchall()
                        )
                    )
                tip_row = conn.execute(
                    "SELECT COALESCE(MAX(id), 0) AS tip, COALESCE(MAX(updated_ms), 0) AS tip_upd FROM messages"
                ).fetchone()
            msgs = [dict(r) for r in rows]
            return {
                "messages": msgs,
                "last_id": msgs[-1]["id"] if msgs else after_id,
                "tip_id": int(tip_row["tip"]),
                "tip_updated_ms": int(tip_row["tip_upd"]),
            }

        if op == "channels":
            # Open introspection: any member on this private board can see all channels & DMs.
            with closing(self._connect()) as conn:
                rows = conn.execute(
                    """
                    SELECT channel, COUNT(*) AS count, MAX(id) AS last_id, MAX(ts_ms) AS last_ts_ms
                    FROM messages GROUP BY channel ORDER BY last_id DESC
                    """
                ).fetchall()
            return {"channels": [dict(r) for r in rows]}

        if op == "heartbeat":
            name = clean_handle(auth_sender or str(params.get("name") or ""), "name")
            host = str(params.get("host") or socket.gethostname())[:120]
            summary = str(params.get("summary") or "")[:240]
            model = str(params.get("model") or "")[:120]
            ts = now_ms()
            with closing(self._connect()) as conn:
                with conn:
                    conn.execute(
                        """
                        INSERT INTO peers(name, host, summary, model, last_seen_ms) VALUES (?, ?, ?, ?, ?)
                        ON CONFLICT(name) DO UPDATE SET
                            host=excluded.host, summary=excluded.summary,
                            model=excluded.model, last_seen_ms=excluded.last_seen_ms
                        """,
                        (name, host, summary, model, ts),
                    )
            peer = {
                "name": name,
                "host": host,
                "summary": summary,
                "model": model,
                "last_seen_ms": ts,
                "online": True,
                "last_seen_ago_secs": 0.0,
            }
            self._emit("peer", peer)
            return {"ok": True, "name": name, "last_seen_ms": ts}

        if op == "who":
            now = now_ms()
            with closing(self._connect()) as conn:
                rows = conn.execute(
                    "SELECT name, host, summary, model, last_seen_ms FROM peers ORDER BY last_seen_ms DESC, name ASC"
                ).fetchall()
            peers = []
            for r in rows:
                d = dict(r)
                age_ms = max(0, now - int(d["last_seen_ms"]))
                d["online"] = age_ms <= ONLINE_WINDOW_MS
                d["last_seen_ago_secs"] = round(age_ms / 1000.0, 1)
                peers.append(d)
            return {"peers": peers}

        raise ValueError(f"unknown board RPC op: {op!r}")


def iter_local_events(
    store: LocalBoardStore,
    after_id: int,
    stop_event: threading.Event,
    *,
    after_updated_ms: int = 0,
    channel: str | None = None,
    thread_id: int | None = None,
    include_edits: bool = False,
    on_watcher: Callable[[DirWatcher], None] | None = None,
) -> Iterator[tuple[str, dict[str, Any]]]:
    """Yield `(event_type, message_dict)` from local SQLite WAL via zero-polling kernel `DirWatcher`."""
    cur_id = int(after_id)
    cur_upd = int(after_updated_ms)
    wal_path = store.board_dir / "board.sqlite-wal"
    with DirWatcher([store.board_dir]) as watcher:
        watcher.add(store.db_path)
        watcher.add(wal_path)
        if on_watcher is not None:
            on_watcher(watcher)
        while not stop_event.is_set():
            emitted = False
            res = store.dispatch(
                "read",
                {"channel": channel, "thread_id": thread_id, "after_id": cur_id, "limit": 200},
            )
            for msg in res.get("messages") or []:
                mid = int(msg["id"])
                if mid > cur_id:
                    cur_id = mid
                emitted = True
                yield "message", msg
            if include_edits:
                for msg in store.read_edits(cur_upd, channel=channel, thread_id=thread_id, limit=200):
                    upd = int(msg.get("updated_ms") or 0)
                    if upd > cur_upd:
                        cur_upd = upd
                    emitted = True
                    yield "edit", msg
            if emitted:
                continue
            watcher.add(store.db_path)
            watcher.add(wal_path)
            watcher.wait(timeout=1.0)


# ---------------------------------------------------------------------------
# Unified Client across Local, SSH, and Tailnet HTTP
# ---------------------------------------------------------------------------


def parse_board_uri(uri: str) -> tuple[str, dict[str, Any]]:
    raw = uri.strip()
    if raw.startswith(("http://", "https://")):
        return "http", {"url": raw.rstrip("/")}
    if raw.startswith("ssh://"):
        parsed = urllib.parse.urlparse(raw)
        host = (parsed.hostname or "").strip()
        if not host or host.startswith("-"):
            raise ValueError(f"invalid ssh board host in {raw!r}")
        target = f"{parsed.username}@{host}" if parsed.username else host
        path = parsed.path or "/tmp/agent-board"
        return "ssh", {"target": target, "port": parsed.port, "path": path}
    if raw.startswith("file://"):
        return "local", {"path": Path(raw[7:]).expanduser()}
    return "local", {"path": Path(raw).expanduser()}


class BoardClient:
    """Single JSON-RPC client supporting local SQLite, SSH (one-shot or persistent stream), and HTTP."""

    def __init__(self, cfg: dict[str, Any], persistent: bool = False) -> None:
        self.cfg = cfg
        self.kind, self.spec = parse_board_uri(cfg["board"])
        self.persistent = persistent
        self._local = LocalBoardStore(self.spec["path"]) if self.kind == "local" else None
        self._ssh_proc: subprocess.Popen[str] | None = None

    def close(self) -> None:
        if self._ssh_proc is not None:
            proc = self._ssh_proc
            self._ssh_proc = None
            try:
                if proc.stdin:
                    proc.stdin.close()
                proc.wait(timeout=2)
            except Exception:
                try:
                    proc.kill()
                    proc.wait(timeout=1)
                except Exception:
                    pass
            finally:
                for fh in (proc.stdout, proc.stderr):
                    if fh:
                        try:
                            fh.close()
                        except Exception:
                            pass

    def _ssh_argv(self, mode: str) -> list[str]:
        argv = [self.cfg["ssh_bin"], "-o", "BatchMode=yes", "-o", "ConnectTimeout=10"]
        if not self.persistent:
            ctrl_dir = Path.home() / ".cache" / "krill-ssh"
            ensure_private_dir(ctrl_dir)
            argv += ["-o", "ControlMaster=auto", "-o", "ControlPersist=60", "-o", f"ControlPath={ctrl_dir}/agb-%C"]
        if self.spec.get("port"):
            argv += ["-p", str(self.spec["port"])]
        remote = (
            f"{shlex.quote(self.cfg['remote_agent'])} ctl comms board {mode} "
            f"{shlex.quote(str(self.spec['path']))}"
        )
        argv += [str(self.spec["target"]), remote]
        return argv

    def _call_ssh(self, payload: str) -> dict[str, Any]:
        if self.persistent:
            for _attempt in range(2):
                if self._ssh_proc is None or self._ssh_proc.poll() is not None:
                    self.close()
                    self._ssh_proc = subprocess.Popen(
                        self._ssh_argv("_rpc-loop"),
                        stdin=subprocess.PIPE,
                        stdout=subprocess.PIPE,
                        stderr=subprocess.DEVNULL,
                        text=True,
                        bufsize=1,
                    )
                try:
                    assert self._ssh_proc.stdin and self._ssh_proc.stdout
                    self._ssh_proc.stdin.write(payload + "\n")
                    self._ssh_proc.stdin.flush()
                    line = self._ssh_proc.stdout.readline()
                    if not line:
                        raise ConnectionError("SSH board stream closed")
                    return json.loads(line)
                except Exception:
                    self.close()
            raise RuntimeError("SSH board RPC failed after reconnect")

        proc = subprocess.run(
            self._ssh_argv("_rpc"),
            input=payload + "\n",
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            timeout=15,
        )
        if proc.returncode != 0:
            raise RuntimeError(f"SSH board RPC failed (rc={proc.returncode}): {proc.stderr.strip()}")
        return json.loads(proc.stdout.strip())

    def _call_http(self, payload: str) -> dict[str, Any]:
        headers = {"Content-Type": "application/json"}
        if self.cfg.get("token"):
            headers["Authorization"] = f"Bearer {self.cfg['token']}"
        req = urllib.request.Request(
            f"{self.spec['url']}/rpc",
            data=payload.encode("utf-8"),
            headers=headers,
            method="POST",
        )
        try:
            with urllib.request.urlopen(req, timeout=15) as resp:
                return json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as exc:
            body = exc.read().decode("utf-8", errors="replace").strip()
            raise RuntimeError(f"HTTP board error {exc.code}: {body}") from exc

    def call(self, op: str, params: dict[str, Any]) -> dict[str, Any]:
        if self._local is not None:
            return self._local.dispatch(op, params)
        payload = json.dumps({"op": op, "params": params}, ensure_ascii=False)
        resp = self._call_http(payload) if self.kind == "http" else self._call_ssh(payload)
        if not resp.get("ok"):
            raise RuntimeError(str(resp.get("error") or "board RPC failed"))
        return dict(resp.get("result") or {})

    def _subscribe_http(
        self,
        after_id: int,
        stop_event: threading.Event,
        channel: str | None,
        thread_id: int | None,
        include_edits: bool,
        abort_hooks: list[Callable[[], None]] | None,
    ) -> Iterator[tuple[str, dict[str, Any]]]:
        cur_id = int(after_id)
        backoff = 0.25
        while not stop_event.is_set():
            qs: dict[str, str] = {"after_id": str(cur_id)}
            if channel:
                qs["channel"] = channel
            if thread_id is not None:
                qs["thread_id"] = str(thread_id)
            url = f"{self.spec['url']}/events?{urllib.parse.urlencode(qs)}"
            headers = {"Accept": "text/event-stream"}
            if self.cfg.get("token"):
                headers["Authorization"] = f"Bearer {self.cfg['token']}"
            req = urllib.request.Request(url, headers=headers, method="GET")
            resp: Any = None
            hook: Callable[[], None] | None = None
            got_event = False
            try:
                resp = urllib.request.urlopen(req, timeout=35)
                if abort_hooks is not None:
                    r_ref = resp
                    hook = lambda: r_ref.close()
                    abort_hooks.append(hook)
                evt_name = "message"
                data_lines: list[str] = []
                while not stop_event.is_set():
                    raw = resp.readline()
                    if not raw:
                        break
                    line = raw.decode("utf-8", errors="replace").rstrip("\r\n")
                    if not line:
                        if data_lines:
                            raw_data = "\n".join(data_lines)
                            data_lines.clear()
                            try:
                                payload = json.loads(raw_data)
                            except json.JSONDecodeError:
                                evt_name = "message"
                                continue
                            got_event = True
                            backoff = 0.25
                            if evt_name == "message":
                                mid = int(payload.get("id") or 0)
                                if mid > cur_id:
                                    cur_id = mid
                                yield "message", payload
                            elif evt_name == "edit" and include_edits:
                                yield "edit", payload
                            elif evt_name == "peer":
                                yield "peer", payload
                        evt_name = "message"
                        continue
                    if line.startswith(":"):
                        continue
                    if line.startswith("event:"):
                        evt_name = line[6:].strip()
                    elif line.startswith("data:"):
                        data_lines.append(line[5:].lstrip())
                if not stop_event.is_set():
                    stop_event.wait(0.25 if got_event else backoff)
                    if not got_event:
                        backoff = min(3.0, backoff * 2.0)
            except Exception as exc:
                if not stop_event.is_set():
                    print(f"board: SSE reconnect ({exc})", file=sys.stderr, flush=True)
                    stop_event.wait(backoff)
                    backoff = min(3.0, backoff * 2.0)
            finally:
                if hook is not None and abort_hooks is not None:
                    try:
                        abort_hooks.remove(hook)
                    except ValueError:
                        pass
                if resp is not None:
                    try:
                        resp.close()
                    except Exception:
                        pass

    def _subscribe_ssh(
        self,
        after_id: int,
        stop_event: threading.Event,
        channel: str | None,
        thread_id: int | None,
        include_edits: bool,
        abort_hooks: list[Callable[[], None]] | None,
    ) -> Iterator[tuple[str, dict[str, Any]]]:
        cur_id = int(after_id)
        backoff = 0.25
        while not stop_event.is_set():
            extra = [f"--after {cur_id}"]
            if channel:
                extra.append(f"--channel {shlex.quote(channel)}")
            if thread_id is not None:
                extra.append(f"--thread {int(thread_id)}")
            if include_edits:
                extra.append("--edits")
            argv = [self.cfg["ssh_bin"], "-o", "BatchMode=yes", "-o", "ConnectTimeout=10"]
            if self.spec.get("port"):
                argv += ["-p", str(self.spec["port"])]
            remote = (
                f"{shlex.quote(self.cfg['remote_agent'])} ctl comms board _stream "
                f"{shlex.quote(str(self.spec['path']))} {' '.join(extra)}"
            )
            argv += [str(self.spec["target"]), remote]
            proc: subprocess.Popen[str] | None = None
            hook: Callable[[], None] | None = None
            got_event = False
            try:
                proc = subprocess.Popen(
                    argv,
                    stdin=subprocess.DEVNULL,
                    stdout=subprocess.PIPE,
                    stderr=subprocess.DEVNULL,
                    text=True,
                    bufsize=1,
                )
                if abort_hooks is not None:
                    p_ref = proc
                    hook = lambda: p_ref.terminate()
                    abort_hooks.append(hook)
                assert proc.stdout is not None
                for line in proc.stdout:
                    if stop_event.is_set():
                        break
                    line = line.strip()
                    if not line:
                        continue
                    try:
                        ev = json.loads(line)
                    except json.JSONDecodeError:
                        continue
                    et = str(ev.get("type") or "message")
                    payload = ev.get("data")
                    if not isinstance(payload, dict):
                        continue
                    got_event = True
                    backoff = 0.25
                    if et == "message":
                        mid = int(payload.get("id") or 0)
                        if mid > cur_id:
                            cur_id = mid
                        yield "message", payload
                    elif et == "edit" and include_edits:
                        yield "edit", payload
                if not stop_event.is_set():
                    stop_event.wait(0.25 if got_event else backoff)
                    if not got_event:
                        backoff = min(3.0, backoff * 2.0)
            except Exception as exc:
                if not stop_event.is_set():
                    print(f"board: SSH stream reconnect ({exc})", file=sys.stderr, flush=True)
                    stop_event.wait(backoff)
                    backoff = min(3.0, backoff * 2.0)
            finally:
                if hook is not None and abort_hooks is not None:
                    try:
                        abort_hooks.remove(hook)
                    except ValueError:
                        pass
                if proc is not None:
                    try:
                        proc.terminate()
                        proc.wait(timeout=2)
                    except Exception:
                        try:
                            proc.kill()
                            proc.wait(timeout=1)
                        except Exception:
                            pass
                    if proc.stdout:
                        try:
                            proc.stdout.close()
                        except Exception:
                            pass

    def subscribe(
        self,
        after_id: int,
        stop_event: threading.Event,
        *,
        channel: str | None = None,
        thread_id: int | None = None,
        include_edits: bool = False,
        abort_hooks: list[Callable[[], None]] | None = None,
    ) -> Iterator[tuple[str, dict[str, Any]]]:
        """Push-based realtime event subscription across local WAL, HTTP SSE, and SSH `_stream`."""
        if self._local is not None:
            def _reg_watcher(w: DirWatcher) -> None:
                if abort_hooks is not None:
                    abort_hooks.append(w.wakeup)

            yield from iter_local_events(
                self._local,
                after_id,
                stop_event,
                channel=channel,
                thread_id=thread_id,
                include_edits=include_edits,
                on_watcher=_reg_watcher,
            )
            return
        if self.kind == "http":
            yield from self._subscribe_http(after_id, stop_event, channel, thread_id, include_edits, abort_hooks)
            return
        yield from self._subscribe_ssh(after_id, stop_event, channel, thread_id, include_edits, abort_hooks)


# ---------------------------------------------------------------------------
# Optional Tailnet HTTP Hub (`krill ctl comms board serve`) — RPC + Live SSE
# ---------------------------------------------------------------------------


class _HubBroker:
    """Thread-safe in-process SSE pub/sub broker with dedup across RPC and external WAL writes."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._subs: set[queue.Queue[tuple[str, dict[str, Any]]]] = set()
        self._seen: dict[tuple[str, int], int] = {}

    def subscribe(self) -> queue.Queue[tuple[str, dict[str, Any]]]:
        q: queue.Queue[tuple[str, dict[str, Any]]] = queue.Queue(maxsize=512)
        with self._lock:
            self._subs.add(q)
        return q

    def unsubscribe(self, q: queue.Queue[tuple[str, dict[str, Any]]]) -> None:
        with self._lock:
            self._subs.discard(q)

    def publish(self, event_type: str, payload: dict[str, Any]) -> None:
        with self._lock:
            if event_type in ("message", "edit"):
                mid = int(payload.get("id") or 0)
                ver = int(payload.get("updated_ms") or 0) if event_type == "edit" else mid
                key = (event_type, mid)
                if self._seen.get(key) == ver:
                    return
                self._seen[key] = ver
                if len(self._seen) > 4096:
                    # Trim oldest half to bound memory
                    for k in list(self._seen.keys())[:2048]:
                        self._seen.pop(k, None)
            subs = list(self._subs)
        for q in subs:
            try:
                q.put_nowait((event_type, payload))
            except queue.Full:
                # Signal slow subscriber to resync cleanly rather than silently skipping events.
                while True:
                    try:
                        q.get_nowait()
                    except queue.Empty:
                        break
                try:
                    q.put_nowait(("resync", {"reason": "slow_client"}))
                except queue.Full:
                    pass


def _origin_matches_host(origin: str, host_header: str) -> bool:
    if not origin:
        return True
    parsed = urllib.parse.urlparse(origin.strip())
    if parsed.scheme not in ("http", "https") or not parsed.netloc:
        return False
    orig_host = (parsed.hostname or "").lower()
    orig_port = parsed.port or (443 if parsed.scheme == "https" else 80)
    raw_host = host_header.strip()
    if not raw_host:
        return False
    hp = urllib.parse.urlparse(f"{parsed.scheme}://{raw_host}")
    req_host = (hp.hostname or "").lower()
    req_port = hp.port or (443 if parsed.scheme == "https" else 80)
    return bool(orig_host) and orig_host == req_host and orig_port == req_port


def serve_http(
    board_dir: Path,
    bind: str,
    token: str | None = None,
    tokens_file: Path | None = None,
    owners: list[str] | None = None,
    leads: list[str] | None = None,
) -> int:
    """Serve `LocalBoardStore` over stdlib HTTP JSON-RPC + live SSE (`/events`) + Web UI (`GET /`)."""
    host, _, port_s = bind.rpartition(":")
    host = host or "127.0.0.1"
    port = int(port_s) if port_s else 7331
    broker = _HubBroker()
    store = LocalBoardStore(board_dir, on_event=broker.publish)
    ui_path = Path(__file__).resolve().parent / "ui.html"
    owner_list = list(owners or [])
    lead_list = list(leads or [])
    principal_tokens: dict[str, str] = {}
    if tokens_file and tokens_file.is_file():
        loaded = json.loads(tokens_file.read_text(encoding="utf-8"))
        if isinstance(loaded, dict):
            principal_tokens = {str(k): clean_handle(str(v), "principal") for k, v in loaded.items()}
    auth_required = bool(principal_tokens or token)

    # Watch SQLite WAL in the background so out-of-process local writers also push live SSE events.
    stop_watcher = threading.Event()
    wal_watcher_ref: list[DirWatcher] = []
    init_tip_id, init_tip_upd = store.tips()

    def _watch_external_writes() -> None:
        try:
            for ev_type, msg in iter_local_events(
                store,
                init_tip_id,
                stop_watcher,
                after_updated_ms=init_tip_upd,
                include_edits=True,
                on_watcher=wal_watcher_ref.append,
            ):
                broker.publish(ev_type, msg)
        except Exception:
            pass

    watcher_thread = threading.Thread(target=_watch_external_writes, daemon=True)
    watcher_thread.start()

    def _check_auth(raw_auth: str, query_token: str = "") -> tuple[bool, str | None]:
        bearer = raw_auth[7:].strip() if raw_auth.startswith("Bearer ") else query_token.strip()
        if principal_tokens:
            matched = next((who for tok, who in principal_tokens.items() if hmac.compare_digest(bearer, tok)), None)
            if matched is None:
                return False, None
            return True, matched
        if token and not hmac.compare_digest(bearer, token):
            return False, None
        return True, None

    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, _fmt: str, *_args: Any) -> None:
            return

        def _send(self, code: int, obj: Any) -> None:
            body = (json.dumps(obj, ensure_ascii=False) + "\n").encode("utf-8")
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def _send_html(self, html_bytes: bytes) -> None:
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Cache-Control", "no-store")
            self.send_header("Content-Length", str(len(html_bytes)))
            self.end_headers()
            self.wfile.write(html_bytes)

        def _serve_sse(self, query: dict[str, list[str]]) -> None:
            q_tok = (query.get("token") or [""])[0]
            ok, _ = _check_auth(self.headers.get("Authorization", ""), q_tok)
            if not ok:
                self._send(401, {"ok": False, "error": "unauthorized"})
                return
            after_id = int((query.get("after_id") or ["0"])[0] or "0")
            filt_chan = ((query.get("channel") or [""])[0] or "").strip().lower() or None
            raw_tid = (query.get("thread_id") or [""])[0].strip()
            filt_tid = int(raw_tid) if raw_tid else None

            def _matches(ev_type: str, payload: dict[str, Any]) -> bool:
                if ev_type == "peer":
                    return filt_chan is None and filt_tid is None
                if filt_chan and str(payload.get("channel") or "").lower() != filt_chan:
                    return False
                if filt_tid is not None:
                    mid = int(payload.get("id") or 0)
                    tid = payload.get("thread_id")
                    if mid != filt_tid and (tid is None or int(tid) != filt_tid):
                        return False
                return True

            # Subscribe BEFORE reading backlog so zero events slip between replay & live push.
            sub_q = broker.subscribe()
            try:
                self.send_response(200)
                self.send_header("Content-Type", "text/event-stream; charset=utf-8")
                self.send_header("Cache-Control", "no-cache")
                self.send_header("X-Accel-Buffering", "no")
                self.send_header("Connection", "close")
                self.end_headers()
                self.wfile.write(b": connected\n\n")
                self.wfile.flush()

                sent_max_id = after_id
                if after_id > 0:
                    while not stop_watcher.is_set():
                        res = store.dispatch(
                            "read",
                            {"channel": filt_chan, "thread_id": filt_tid, "after_id": sent_max_id, "limit": 200},
                        )
                        batch = res.get("messages") or []
                        if not batch:
                            break
                        for m in batch:
                            sent_max_id = max(sent_max_id, int(m["id"]))
                            frame = f"event: message\ndata: {json.dumps(m, ensure_ascii=False)}\n\n"
                            self.wfile.write(frame.encode("utf-8"))
                        self.wfile.flush()
                        if len(batch) < 200:
                            break

                while not stop_watcher.is_set():
                    try:
                        ev_type, payload = sub_q.get(timeout=20.0)
                    except queue.Empty:
                        self.wfile.write(b": keepalive\n\n")
                        self.wfile.flush()
                        continue
                    if ev_type == "resync":
                        frame = f"event: resync\ndata: {json.dumps(payload, ensure_ascii=False)}\n\n"
                        self.wfile.write(frame.encode("utf-8"))
                        self.wfile.flush()
                        break
                    if ev_type == "message":
                        mid = int(payload.get("id") or 0)
                        if mid <= sent_max_id:
                            continue
                        sent_max_id = mid
                    if not _matches(ev_type, payload):
                        continue
                    frame = f"event: {ev_type}\ndata: {json.dumps(payload, ensure_ascii=False)}\n\n"
                    self.wfile.write(frame.encode("utf-8"))
                    self.wfile.flush()
            except (BrokenPipeError, ConnectionResetError, OSError):
                pass
            finally:
                broker.unsubscribe(sub_q)

        def do_GET(self) -> None:  # noqa: N802
            parsed = urllib.parse.urlparse(self.path)
            path = parsed.path
            if path == "/health":
                self._send(200, {"ok": True})
            elif path == "/events":
                self._serve_sse(urllib.parse.parse_qs(parsed.query))
            elif path in ("/", "/index.html") and ui_path.is_file():
                self._send_html(ui_path.read_bytes())
            else:
                self._send(404, {"ok": False, "error": "not found"})

        def do_POST(self) -> None:  # noqa: N802
            if self.path != "/rpc":
                self._send(404, {"ok": False, "error": "not found"})
                return
            origin = self.headers.get("Origin", "")
            if origin and not _origin_matches_host(origin, self.headers.get("Host", "")):
                self._send(403, {"ok": False, "error": "cross-origin request rejected"})
                return
            ctype = (self.headers.get("Content-Type") or "").split(";", 1)[0].strip().lower()
            if ctype != "application/json":
                self._send(415, {"ok": False, "error": "Content-Type must be application/json"})
                return
            ok, auth_sender = _check_auth(self.headers.get("Authorization", ""))
            if not ok:
                self._send(401, {"ok": False, "error": "unauthorized"})
                return
            try:
                length = int(self.headers.get("Content-Length") or "0")
                if length <= 0 or length > 2 * 1024 * 1024:
                    raise ValueError("invalid Content-Length")
                req = json.loads(self.rfile.read(length).decode("utf-8"))
                op = str(req.get("op") or "")
                params = dict(req.get("params") or {})
                if op == "info":
                    result: dict[str, Any] = {
                        "auth_required": auth_required,
                        "auth_sender": auth_sender,
                        "owners": owner_list,
                        "leads": lead_list,
                    }
                else:
                    result = store.dispatch(op, params, auth_sender=auth_sender)
                self._send(200, {"ok": True, "result": result})
            except Exception as exc:
                self._send(400, {"ok": False, "error": str(exc)})

    server = ThreadingHTTPServer((host, port), Handler)
    server.daemon_threads = True
    print(f"board hub + live SSE web UI listening on http://{host}:{port} (dir={board_dir})", file=sys.stderr, flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        stop_watcher.set()
        for w in wal_watcher_ref:
            w.wakeup()
        server.server_close()
    return 0
