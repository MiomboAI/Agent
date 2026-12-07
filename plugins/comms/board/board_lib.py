"""Lightweight multi-agent DM & group message board (pure Python 3 stdlib + SQLite WAL).

One 2-table SQLite WAL store (`messages` + `peers`), one tiny JSON-RPC surface, three transports:
  - Local path (`/srv/agent-board`): direct SQLite WAL, 0 daemons, 0 ports (<1 ms)
  - SSH (`ssh://[user@]host[:port]/path`): zero open ports, persistent JSON-line RPC stream
  - Tailnet HTTP (`http://100.x.y.z:7331`): optional stdlib hub with Bearer / per-principal tokens

Authority is strictly local to each receiving agent (`board.json` or `AGENT_BOARD_*` env vars):
  owner (human boss) > lead (coordinator agent) > peer (equal collaborator); unlisted dropped at 0 tokens.
"""

from __future__ import annotations

import hmac
import json
import os
import re
import shlex
import socket
import sqlite3
import subprocess
import sys
import urllib.error
import urllib.parse
import urllib.request
from contextlib import closing
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
import time

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "lib"))
from agent_plugin import ensure_private_dir, load_env, now_ms

HANDLE_RE = re.compile(r"^[a-z0-9][a-z0-9_-]{0,47}$")
MENTION_RE = re.compile(r"(?<![A-Za-z0-9_.-])@([a-z0-9][a-z0-9_-]{0,47})")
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
    """Load local `$AGENT_ROOT/board.json` merged with `AGENT_BOARD_*` env overrides."""
    load_env(root)
    file_cfg: dict[str, Any] = {}
    cfg_path = root / "board.json"
    if cfg_path.is_file():
        loaded = json.loads(cfg_path.read_text(encoding="utf-8"))
        if isinstance(loaded, dict):
            file_cfg = loaded

    trust = file_cfg.get("trust") if isinstance(file_cfg.get("trust"), dict) else {}
    raw_name = os.environ.get("AGENT_NAME") or str(file_cfg.get("name") or root.name or "agent")
    norm_name = re.sub(r"[^a-z0-9_-]+", "-", raw_name.strip().lower()).strip("-") or "agent"
    name = clean_handle(norm_name[:48], "agent name")

    board_uri = (os.environ.get("AGENT_BOARD") or str(file_cfg.get("board") or "")).strip()
    if not board_uri:
        board_uri = str(root / "state" / "board")

    owners = (
        _split_csv(os.environ["AGENT_BOARD_OWNERS"])
        if "AGENT_BOARD_OWNERS" in os.environ
        else [str(x).strip().lower() for x in trust.get("owners", []) if str(x).strip()]
    )
    leads = (
        _split_csv(os.environ["AGENT_BOARD_LEADS"])
        if "AGENT_BOARD_LEADS" in os.environ
        else [str(x).strip().lower() for x in trust.get("leads", []) if str(x).strip()]
    )
    if "AGENT_BOARD_PEERS" in os.environ:
        peers = _split_csv(os.environ["AGENT_BOARD_PEERS"])
    elif "peers" in trust:
        peers = [str(x).strip().lower() for x in trust.get("peers", []) if str(x).strip()]
    else:
        peers = ["*"]

    channels: dict[str, str] = {}
    if "AGENT_BOARD_CHANNELS" in os.environ:
        for tok in _split_csv(os.environ["AGENT_BOARD_CHANNELS"]):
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
        max_hops = max(1, int(os.environ.get("AGENT_BOARD_MAX_HOPS") or file_cfg.get("max_hops") or DEFAULT_MAX_HOPS))
    except ValueError:
        max_hops = DEFAULT_MAX_HOPS

    return {
        "board": board_uri,
        "name": name,
        "summary": (os.environ.get("AGENT_BOARD_SUMMARY") or str(file_cfg.get("summary") or "")).strip(),
        "owners": owners,
        "leads": leads,
        "peers": peers,
        "channels": channels,
        "max_hops": max_hops,
        "token": (os.environ.get("AGENT_BOARD_TOKEN") or "").strip() or None,
        "ssh_bin": (os.environ.get("AGENT_BOARD_SSH_BIN") or "ssh").strip(),
        "remote_agent": (os.environ.get("AGENT_BOARD_REMOTE_AGENT") or "agent").strip(),
    }


def classify_sender(cfg: dict[str, Any], sender: str) -> str | None:
    """Compute sender trust tier strictly from THIS agent's local config (never self-declared)."""
    s = sender.strip().lower()
    if s in cfg["owners"]:
        return "owner"
    if s in cfg["leads"]:
        return "lead"
    if "*" in cfg["peers"] or s in cfg["peers"]:
        return "peer"
    return None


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
        mentions = set(MENTION_RE.findall(text.lower()))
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
    """Two-table SQLite WAL message board (`messages` + `peers`)."""

    def __init__(self, board_dir: Path) -> None:
        self.board_dir = board_dir
        ensure_private_dir(board_dir)
        self.db_path = board_dir / "board.sqlite"
        self._init_db()

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(str(self.db_path), timeout=10.0)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA busy_timeout=10000")
        conn.execute("PRAGMA synchronous=NORMAL")
        return conn

    def _init_db(self) -> None:
        # Fast-path: if schema is already initialized, take 0 write locks!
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
                            id        INTEGER PRIMARY KEY AUTOINCREMENT,
                            channel   TEXT    NOT NULL,
                            thread_id INTEGER,
                            sender    TEXT    NOT NULL,
                            text      TEXT    NOT NULL,
                            hop       INTEGER NOT NULL DEFAULT 0,
                            ts_ms     INTEGER NOT NULL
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
                        "INSERT INTO messages(channel, thread_id, sender, text, hop, ts_ms) VALUES (?, ?, ?, ?, ?, ?)",
                        (channel, thread_id, sender, text, hop, ts),
                    )
                    msg_id = int(cur.lastrowid or 0)
            return {
                "id": msg_id,
                "channel": channel,
                "thread_id": thread_id,
                "sender": sender,
                "text": text,
                "hop": hop,
                "ts_ms": ts,
            }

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
                        f"SELECT id, channel, thread_id, sender, text, hop, ts_ms FROM messages WHERE {where} ORDER BY id ASC LIMIT ?",
                        [*args, limit],
                    ).fetchall()
                else:
                    rows = list(
                        reversed(
                            conn.execute(
                                f"SELECT id, channel, thread_id, sender, text, hop, ts_ms FROM messages WHERE {where} ORDER BY id DESC LIMIT ?",
                                [*args, limit],
                            ).fetchall()
                        )
                    )
                tip_row = conn.execute("SELECT COALESCE(MAX(id), 0) AS tip FROM messages").fetchone()
            msgs = [dict(r) for r in rows]
            return {"messages": msgs, "last_id": msgs[-1]["id"] if msgs else after_id, "tip_id": int(tip_row["tip"])}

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
            argv += ["-o", "ControlMaster=auto", "-o", "ControlPersist=60", "-o", "ControlPath=/tmp/agb-ssh-%C"]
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
                        stderr=subprocess.PIPE,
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


# ---------------------------------------------------------------------------
# Optional Tailnet HTTP Hub (`agent ctl comms board serve`)
# ---------------------------------------------------------------------------


def serve_http(
    board_dir: Path,
    bind: str,
    token: str | None = None,
    tokens_file: Path | None = None,
    owners: list[str] | None = None,
    leads: list[str] | None = None,
) -> int:
    """Serve `LocalBoardStore` over a tiny stdlib HTTP JSON-RPC + Slack-like Web UI (`GET /`)."""
    host, _, port_s = bind.rpartition(":")
    host = host or "127.0.0.1"
    port = int(port_s) if port_s else 7331
    store = LocalBoardStore(board_dir)
    ui_path = Path(__file__).resolve().parent / "ui.html"
    owner_list = list(owners or [])
    lead_list = list(leads or [])
    principal_tokens: dict[str, str] = {}
    if tokens_file and tokens_file.is_file():
        loaded = json.loads(tokens_file.read_text(encoding="utf-8"))
        if isinstance(loaded, dict):
            principal_tokens = {str(k): clean_handle(str(v), "principal") for k, v in loaded.items()}
    auth_required = bool(principal_tokens or token)

    class Handler(BaseHTTPRequestHandler):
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

        def do_GET(self) -> None:  # noqa: N802
            path = urllib.parse.urlparse(self.path).path
            if path == "/health":
                self._send(200, {"ok": True})
            elif path in ("/", "/index.html") and ui_path.is_file():
                self._send_html(ui_path.read_bytes())
            else:
                self._send(404, {"ok": False, "error": "not found"})

        def do_POST(self) -> None:  # noqa: N802
            if self.path != "/rpc":
                self._send(404, {"ok": False, "error": "not found"})
                return
            auth_sender: str | None = None
            raw_auth = self.headers.get("Authorization", "")
            bearer = raw_auth[7:].strip() if raw_auth.startswith("Bearer ") else ""
            if principal_tokens:
                matched = next((who for tok, who in principal_tokens.items() if hmac.compare_digest(bearer, tok)), None)
                if matched is None:
                    self._send(401, {"ok": False, "error": "unauthorized"})
                    return
                auth_sender = matched
            elif token and not hmac.compare_digest(bearer, token):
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
    print(f"board hub + web UI listening on http://{host}:{port} (dir={board_dir})", file=sys.stderr, flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
    return 0
