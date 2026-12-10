"""Zero-dependency Python 3 stdlib SDK shared by Agent engine and comms plugins.

Provides:
- Instance layout & `.env` loading (`krill_root`, `load_env`)
- Private (`0600`) atomic JSON writes and inbox/outbox Maildir spool helpers
- Engine plugin helpers (`read_prompt`, `emit_turn`, `run_cli`, `first_json_object`)
- Pure-stdlib RFC 6455 `WebSocketClient` (`ws://` and `wss://`) for comms plugins
"""

from __future__ import annotations

import ctypes
import json
import os
import re
import select
import sys
import time
from pathlib import Path
from typing import Any, Iterator

_SEQ = 0


def now_ms() -> int:
    return int(time.time() * 1000)


def krill_root() -> Path:
    raw = os.environ.get("KRILL_ROOT", "").strip()
    return Path(raw) if raw else Path.cwd()


def load_env(root: Path | None = None) -> None:
    """Load key=value lines from `.env` without overriding existing environment variables."""
    root = root or krill_root()
    env_file = Path(os.environ.get("KRILL_ENV_FILE") or (root / ".env"))
    if not env_file.is_file():
        return
    for raw_line in env_file.read_text(encoding="utf-8", errors="replace").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, val = line.split("=", 1)
        key = key.strip()
        if not key or not all(c.isupper() or c.isdigit() or c == "_" for c in key):
            continue
        if key in os.environ:
            continue
        val = val.strip()
        if len(val) >= 2 and val[0] == val[-1] and val[0] in ("'", '"'):
            val = val[1:-1]
        os.environ[key] = val


def ensure_private_dir(path: Path) -> None:
    path.mkdir(parents=True, exist_ok=True)
    try:
        os.chmod(path, 0o700)
    except OSError:
        pass


def atomic_write_bytes(path: Path, payload: bytes) -> None:
    """Write raw bytes atomically with mode 0600 inside a 0700 parent directory."""
    global _SEQ
    ensure_private_dir(path.parent)
    while True:
        _SEQ += 1
        tmp = path.parent / f".{path.name}.{os.getpid()}.{_SEQ}.tmp"
        try:
            fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
            break
        except FileExistsError:
            continue
    try:
        with os.fdopen(fd, "wb") as f:
            f.write(payload)
            f.flush()
            os.fsync(f.fileno())
        os.chmod(tmp, 0o600)
        os.replace(tmp, path)
    except Exception:
        try:
            tmp.unlink(missing_ok=True)
        except OSError:
            pass
        raise


def atomic_write_text(path: Path, text: str) -> None:
    """Write UTF-8 text atomically with mode 0600 inside a 0700 parent directory."""
    atomic_write_bytes(path, text.encode("utf-8"))


def atomic_write_json(path: Path, data: Any) -> None:
    """Write JSON atomically with mode 0600 inside a 0700 parent directory."""
    payload = (json.dumps(data, indent=2, ensure_ascii=False) + "\n").encode("utf-8")
    atomic_write_bytes(path, payload)


def is_pid_alive(pid: int | None) -> bool:
    """Return True if `pid` refers to a live, non-zombie POSIX process."""
    if not pid or pid <= 0:
        return False
    stat_path = Path(f"/proc/{pid}/stat")
    if stat_path.is_file():
        try:
            raw = stat_path.read_text(encoding="utf-8", errors="replace")
            rparen = raw.rfind(")")
            if rparen > 0 and raw[rparen + 2 : rparen + 3] == "Z":
                return False
        except OSError:
            return False
    try:
        os.kill(pid, 0)
        return True
    except ProcessLookupError:
        return False
    except PermissionError:
        return True


def push_inbox(root: Path, event: dict[str, Any]) -> Path:
    """Persist one normalized inbound Event atomically into `state/inbox/`."""
    global _SEQ
    _SEQ += 1
    inbox = root / "state" / "inbox"
    ts_ms = int(event.get("ts_ms") or now_ms())
    event.setdefault("ts_ms", ts_ms)
    raw_id = str(event.get("id") or f"evt-{ts_ms}-{os.getpid()}-{_SEQ}")
    event["id"] = raw_id
    stem = "".join(c for c in raw_id if c.isalnum() or c in "-_")[:48]
    path = inbox / f"{ts_ms:013d}-{_SEQ:06d}-{stem}.json"
    atomic_write_json(path, event)
    return path


def push_signal(
    root: Path,
    addr: str,
    sig_id: str,
    sender: str,
    text: str,
    ts_ms: int | None = None,
) -> Path:
    """Push a standard non-ambient `kind: "signal"` wake-up into `state/inbox/`."""
    return push_inbox(
        root,
        {
            "id": sig_id,
            "addr": addr,
            "kind": "signal",
            "sender": sender,
            "text": text,
            "ts_ms": ts_ms if ts_ms is not None else now_ms(),
            "from_bot": False,
            "ambient": False,
            "addressed_to_other": False,
        },
    )


def poll_outbox(root: Path, plugin_name: str) -> Iterator[tuple[Path, dict[str, Any]]]:
    """Yield `(path, outbound_dict)` chronologically from `state/outbox/<plugin_name>/`."""
    outbox = root / "state" / "outbox" / plugin_name
    if not outbox.is_dir():
        return
    files = sorted(
        p
        for p in outbox.iterdir()
        if p.suffix == ".json" and not p.name.startswith(".") and p.is_file()
    )
    for path in files:
        try:
            data = json.loads(path.read_text(encoding="utf-8"))
        except Exception as exc:
            print(f"{plugin_name}: skipping corrupt outbox {path.name}: {exc}", file=sys.stderr)
            continue
        yield path, data


class DirWatcher:
    """Zero-polling kernel filesystem watcher (`inotify` on Linux, `kqueue` on macOS/BSD).

    Supports explicit `wakeup()` via a self-pipe so signal handlers or sibling threads can
    unblock `wait()` in sub-millisecond latency without busy loops.
    """

    _IN_NONBLOCK = 0o0004000
    _IN_CLOEXEC = 0o2000000
    _IN_MASK = 0x00000002 | 0x00000008 | 0x00000080 | 0x00000100  # MODIFY|CLOSE_WRITE|MOVED_TO|CREATE

    def __init__(self, paths: list[Path] | None = None) -> None:
        self._closed = False
        self._wake_r, self._wake_w = os.pipe()
        os.set_blocking(self._wake_r, False)
        os.set_blocking(self._wake_w, False)
        self._watched: dict[Path, int] = {}
        self._inotify_fd: int | None = None
        self._libc: Any = None
        self._kq: Any = None
        self.backend = "fallback"

        if sys.platform.startswith("linux"):
            try:
                libc = ctypes.CDLL("libc.so.6", use_errno=True)
                libc.inotify_init1.argtypes = [ctypes.c_int]
                libc.inotify_init1.restype = ctypes.c_int
                libc.inotify_add_watch.argtypes = [ctypes.c_int, ctypes.c_char_p, ctypes.c_uint32]
                libc.inotify_add_watch.restype = ctypes.c_int
                fd = libc.inotify_init1(self._IN_NONBLOCK | self._IN_CLOEXEC)
                if fd >= 0:
                    self._libc = libc
                    self._inotify_fd = fd
                    self.backend = "inotify"
            except Exception:
                pass
        elif hasattr(select, "kqueue"):
            try:
                self._kq = select.kqueue()
                self._kq.control(
                    [select.kevent(self._wake_r, filter=select.KQ_FILTER_READ, flags=select.KQ_EV_ADD | select.KQ_EV_CLEAR)],
                    0,
                )
                self.backend = "kqueue"
            except Exception:
                self._kq = None

        for p in paths or []:
            self.add(p)

    def add(self, path: Path) -> bool:
        """Register an existing file or directory for kernel change notifications."""
        if self._closed:
            return False
        resolved = Path(path)
        if resolved in self._watched or not resolved.exists():
            return resolved in self._watched
        if self._inotify_fd is not None and self._libc is not None:
            wd = self._libc.inotify_add_watch(self._inotify_fd, os.fsencode(str(resolved)), self._IN_MASK)
            if wd >= 0:
                self._watched[resolved] = wd
                return True
        elif self._kq is not None:
            o_flags = getattr(os, "O_EVTONLY", os.O_RDONLY)
            try:
                fd = os.open(str(resolved), o_flags)
                fflags = (
                    select.KQ_NOTE_WRITE
                    | select.KQ_NOTE_EXTEND
                    | select.KQ_NOTE_RENAME
                    | select.KQ_NOTE_ATTRIB
                    | select.KQ_NOTE_DELETE
                )
                self._kq.control(
                    [
                        select.kevent(
                            fd,
                            filter=select.KQ_FILTER_VNODE,
                            flags=select.KQ_EV_ADD | select.KQ_EV_CLEAR,
                            fflags=fflags,
                        )
                    ],
                    0,
                )
                self._watched[resolved] = fd
                return True
            except OSError:
                pass
        return False

    def wakeup(self) -> None:
        if self._closed:
            return
        try:
            os.write(self._wake_w, b"w")
        except OSError:
            pass

    def _drain_fd(self, fd: int) -> None:
        while True:
            try:
                chunk = os.read(fd, 4096)
                if not chunk:
                    break
            except (BlockingIOError, InterruptedError, OSError):
                break

    def wait(self, timeout: float | None = None) -> bool:
        """Block until a watched path changes or `wakeup()` fires; returns False on timeout."""
        if self._closed:
            return False
        if self._inotify_fd is not None:
            rlist = [self._inotify_fd, self._wake_r]
            try:
                ready, _, _ = select.select(rlist, [], [], timeout)
            except (InterruptedError, ValueError, OSError):
                return True
            if not ready:
                return False
            for fd in ready:
                self._drain_fd(fd)
            return True
        if self._kq is not None:
            try:
                events = self._kq.control(None, 32, timeout)
            except (InterruptedError, ValueError, OSError):
                return True
            if not events:
                return False
            self._drain_fd(self._wake_r)
            return True
        # Non-Linux/non-BSD fallback
        step = 0.25 if timeout is None else min(timeout, 0.25)
        try:
            ready, _, _ = select.select([self._wake_r], [], [], step)
        except (InterruptedError, ValueError, OSError):
            return True
        if ready:
            self._drain_fd(self._wake_r)
            return True
        return False

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        for fd in (self._wake_r, self._wake_w):
            try:
                os.close(fd)
            except OSError:
                pass
        if self._inotify_fd is not None:
            try:
                os.close(self._inotify_fd)
            except OSError:
                pass
            self._inotify_fd = None
        if self._kq is not None:
            for fd in self._watched.values():
                try:
                    os.close(fd)
                except OSError:
                    pass
            try:
                self._kq.close()
            except OSError:
                pass
            self._kq = None
        self._watched.clear()

    def __enter__(self) -> DirWatcher:
        return self

    def __exit__(self, *_exc: Any) -> None:
        self.close()


# ---------------------------------------------------------------------------
# Shared local-first trust & @mention helpers (used across comms plugins)
# ---------------------------------------------------------------------------

_MENTION_HANDLE_RE = re.compile(r"(?<![A-Za-z0-9_.-])@([a-zA-Z0-9][a-zA-Z0-9_-]{0,47})")


def extract_mentions(text: str) -> set[str]:
    """Extract lowercase `@handle` mentions from message text (ignoring email addresses)."""
    return {m.lower() for m in _MENTION_HANDLE_RE.findall(text)}


def classify_trust(
    owners: list[str] | set[str],
    leads: list[str] | set[str],
    peers: list[str] | set[str],
    sender: str,
) -> str | None:
    """Resolve locally verified trust tier (`owner` > `lead` > `peer`) or `None` to drop."""
    s = sender.strip().lower()
    if not s:
        return None
    if s in owners:
        return "owner"
    if s in leads:
        return "lead"
    if "*" in peers or s in peers:
        return "peer"
    return None


# ---------------------------------------------------------------------------
# Engine plugin helpers
# ---------------------------------------------------------------------------


def engine_config(plugin_file: str | Path) -> dict[str, Any]:
    """Resolve binary, model, effort, service_tier, and extra_args for an engine plugin.

    Priority (zero allowlists — any CLI-compatible model passes straight through):
      1) KRILL_MODEL / KRILL_EFFORT / KRILL_SERVICE_TIER (front-end .env or worker --model)
      2) <ENGINE>_MODEL / <ENGINE>_EFFORT / <ENGINE>_SERVICE_TIER / <ENGINE>_BIN / <ENGINE>_EXTRA_ARGS
      3) Default values from `plugin.json` beside `run` (single source of truth).
    """
    pdir = Path(plugin_file).resolve().parent
    manifest_path = pdir / "plugin.json"
    manifest: dict[str, Any] = {}
    if manifest_path.is_file():
        try:
            loaded = json.loads(manifest_path.read_text(encoding="utf-8"))
            if isinstance(loaded, dict):
                manifest = loaded
        except Exception:
            pass
    name = str(manifest.get("name") or pdir.name).strip()
    prefix = name.upper().replace("-", "_")

    def _pick(shared_key: str, manifest_key: str) -> str:
        val = (
            os.environ.get(f"KRILL_{shared_key}", "").strip()
            or os.environ.get(f"{prefix}_{shared_key}", "").strip()
            or str(manifest.get(manifest_key) or "").strip()
        )
        return val

    binary = (
        os.environ.get(f"{prefix}_BIN", "").strip()
        or str(manifest.get("binary") or name).strip()
    )
    raw_extra = os.environ.get(f"{prefix}_EXTRA_ARGS", "").strip()
    if raw_extra:
        import shlex

        extra_args = shlex.split(raw_extra)
    else:
        extra_args = []
    return {
        "name": name,
        "binary": binary,
        "model": _pick("MODEL", "default_model"),
        "effort": _pick("EFFORT", "default_effort"),
        "service_tier": _pick("SERVICE_TIER", "default_service_tier"),
        "extra_args": extra_args,
        "session_id": os.environ.get("KRILL_SESSION_ID", "").strip() or None,
    }


def read_prompt() -> str:
    return sys.stdin.read()


def normalize_usage(
    *,
    input_tokens: int | None = None,
    output_tokens: int | None = None,
    cache_read_tokens: int | None = None,
    cache_write_tokens: int | None = None,
    cost_usd: float | None = None,
) -> dict[str, Any] | None:
    """Build a compact normalized per-turn usage dictionary, or None when empty."""
    out: dict[str, Any] = {}
    for key, val in (
        ("input_tokens", input_tokens),
        ("output_tokens", output_tokens),
        ("cache_read_tokens", cache_read_tokens),
        ("cache_write_tokens", cache_write_tokens),
    ):
        if isinstance(val, (int, float)) and val > 0:
            out[key] = int(val)
    if isinstance(cost_usd, (int, float)) and cost_usd > 0:
        out["cost_usd"] = round(float(cost_usd), 6)
    return out or None


def extract_usage(raw: Any, *, cost_usd: float | None = None) -> dict[str, Any] | None:
    """Extract normalized usage fields defensively from any CLI engine's JSON usage payload."""
    if not isinstance(raw, dict):
        return normalize_usage(cost_usd=cost_usd)

    def _first_num(obj: dict[str, Any], *keys: str) -> float | None:
        for k in keys:
            v = obj.get(k)
            if isinstance(v, (int, float)) and not isinstance(v, bool):
                return float(v)
        return None

    inp = _first_num(raw, "input_tokens", "inputTokens", "input", "prompt_tokens", "promptTokens")
    outp = _first_num(raw, "output_tokens", "outputTokens", "output", "completion_tokens", "completionTokens")
    cr = _first_num(
        raw,
        "cache_read_tokens",
        "cache_read_input_tokens",
        "cacheReadInputTokens",
        "cacheRead",
        "cached_input_tokens",
        "cached_tokens",
        "cachedTokens",
    )
    cw = _first_num(
        raw,
        "cache_write_tokens",
        "cache_creation_input_tokens",
        "cacheCreationInputTokens",
        "cacheWrite",
    )
    if cr is None and isinstance(raw.get("prompt_tokens_details"), dict):
        cr = _first_num(raw["prompt_tokens_details"], "cached_tokens")
    if cr is None and isinstance(raw.get("input_tokens_details"), dict):
        cr = _first_num(raw["input_tokens_details"], "cached_tokens")
    cost = cost_usd
    if cost is None:
        cost = _first_num(raw, "cost_usd", "total_cost_usd", "costUSD", "totalCostUSD")
    if cost is None and isinstance(raw.get("cost"), dict):
        cost = _first_num(raw["cost"], "total", "total_usd", "usd")
    return normalize_usage(
        input_tokens=int(inp) if inp is not None else None,
        output_tokens=int(outp) if outp is not None else None,
        cache_read_tokens=int(cr) if cr is not None else None,
        cache_write_tokens=int(cw) if cw is not None else None,
        cost_usd=cost,
    )


def merge_usage(acc: dict[str, Any], delta: dict[str, Any] | None) -> dict[str, Any]:
    """Accumulate per-step usage dicts within a single multi-step CLI turn."""
    if not delta:
        return acc
    for k in ("input_tokens", "output_tokens", "cache_read_tokens", "cache_write_tokens"):
        if k in delta:
            acc[k] = int(acc.get(k, 0)) + int(delta[k])
    if "cost_usd" in delta:
        acc["cost_usd"] = round(float(acc.get("cost_usd", 0.0)) + float(delta["cost_usd"]), 6)
    return acc


def emit_turn(
    response: str,
    session_id: str | None = None,
    served_model: str | None = None,
    usage: dict[str, Any] | None = None,
) -> None:
    payload: dict[str, Any] = {"response": response}
    if session_id:
        payload["session_id"] = session_id
    if served_model:
        payload["served_model"] = served_model
    if isinstance(usage, dict) and usage:
        payload["usage"] = usage
    sys.stdout.write(json.dumps(payload, ensure_ascii=False) + "\n")
    sys.stdout.flush()


class StreamEmitter:
    """Live reply streaming for engine plugins.

    When the kernel sets `KRILL_STREAM=1`, emits throttled `{"partial": "<cumulative text>"}` stdout
    lines ahead of the final `emit_turn` line; the kernel relays them to the comms plugin as in-place
    message edits. A no-op otherwise (detached workers, evals, CLI use).
    """

    def __init__(self, min_interval: float = 0.25) -> None:
        self.enabled = os.environ.get("KRILL_STREAM", "").strip() == "1"
        self.text = ""
        self._min = min_interval
        self._last = 0.0
        self._sent = ""

    def reset(self) -> None:
        """Start a new assistant message (e.g. after a tool step); the next partial replaces the old text."""
        self.text = ""

    def append(self, delta: str) -> None:
        if self.enabled and delta:
            self.text += delta
            self._maybe_emit()

    def set(self, text: str) -> None:
        """Replace the streamed text wholesale (for engines that only report whole messages)."""
        if self.enabled and text:
            self.text = text
            self._maybe_emit(force=True)

    def _maybe_emit(self, force: bool = False) -> None:
        now = time.monotonic()
        if self.text and self.text != self._sent and (force or now - self._last >= self._min):
            sys.stdout.write(json.dumps({"partial": self.text}, ensure_ascii=False) + "\n")
            sys.stdout.flush()
            self._sent = self.text
            self._last = now


def emit_progress(message: str) -> None:
    """Emit one concise live progress line to stderr (captured live by detached workers)."""
    clean = " ".join(message.strip().split())
    if not clean:
        return
    if len(clean) > 220:
        clean = clean[:217] + "..."
    stamp = time.strftime("%H:%M:%S", time.gmtime())
    sys.stderr.write(f"[{stamp}] {clean}\n")
    sys.stderr.flush()


def extract_error_message(obj: Any) -> str | None:
    """Find a human-readable upstream error in one CLI JSON event/result (any engine's shape)."""
    if not isinstance(obj, dict):
        return None
    candidates: list[Any] = [obj]
    for key in ("message", "payload", "item", "result"):
        if isinstance(obj.get(key), dict):
            candidates.append(obj[key])
    for c in candidates:
        err = c.get("error")
        if isinstance(err, str) and err.strip():
            return err.strip()
        if isinstance(err, dict):
            msg = err.get("message") or err.get("detail")
            if isinstance(msg, str) and msg.strip():
                name = err.get("name") or err.get("code") or err.get("type")
                return f"{name}: {msg.strip()}" if isinstance(name, str) and name else msg.strip()
        for key in ("errorMessage", "error_message"):
            if isinstance(c.get(key), str) and c[key].strip():
                return c[key].strip()
        if str(c.get("type") or "").lower() in ("error", "turn.failed") and isinstance(c.get("message"), str):
            return c["message"].strip()
        if c.get("is_error") is True and isinstance(c.get("result"), str) and c["result"].strip():
            return c["result"].strip()
    return None


def _error_from_text(text: str) -> str | None:
    """Scan CLI stdout (one JSON doc or JSONL) from the end for the most recent upstream error."""
    stripped = text.strip()
    if not stripped:
        return None
    docs: list[str] = [stripped]
    docs.extend(reversed([ln.strip() for ln in stripped.splitlines() if ln.strip().startswith("{")]))
    for doc in docs:
        try:
            msg = extract_error_message(json.loads(doc))
        except (json.JSONDecodeError, ValueError):
            continue
        if msg:
            return msg
    return None


def _report_cli_failure(argv: list[str], rc: int, upstream: str | None, tail: str) -> None:
    """Write one concise, human-readable failure line LAST on stderr (the kernel keeps the stderr tail)."""
    engine = Path(argv[0]).name
    if upstream:
        clean = " ".join(upstream.split())
        sys.stderr.write(f"{engine}: {clean[:400]}\n")
    else:
        detail = f": {tail[-500:]}" if tail else ""
        sys.stderr.write(f"engine exited with code {rc}: {argv[0]}{detail}\n")


class CliStreamError(RuntimeError):
    """Raised by `run_cli_stream(..., capture_stderr=True)` when the engine CLI exits non-zero."""

    def __init__(self, returncode: int, stderr: str, stdout_tail: str) -> None:
        super().__init__(f"engine exited with code {returncode}")
        self.returncode = returncode
        self.stderr = stderr
        self.stdout_tail = stdout_tail


def run_cli_stream(argv: list[str], *, capture_stderr: bool = False) -> Iterator[dict[str, Any]]:
    """Run a streaming JSONL engine CLI and yield parsed JSON objects line-by-line in real time."""
    import subprocess
    import threading

    workdir = os.environ.get("KRILL_WORKDIR") or os.getcwd()
    proc = subprocess.Popen(
        argv,
        cwd=workdir,
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE if capture_stderr else None,
        text=True,
        bufsize=1,
    )
    err_chunks: list[str] = []
    err_thread = None
    if capture_stderr and proc.stderr is not None:
        def _drain_err() -> None:
            try:
                err_chunks.append(proc.stderr.read(65536))  # type: ignore[union-attr]
            except OSError:
                pass
            finally:
                try:
                    proc.stderr.close()  # type: ignore[union-attr]
                except OSError:
                    pass

        err_thread = threading.Thread(target=_drain_err, daemon=True)
        err_thread.start()

    tail_lines: list[str] = []
    last_error: str | None = None
    assert proc.stdout is not None
    try:
        for raw_line in proc.stdout:
            line = raw_line.strip()
            if not line:
                continue
            tail_lines.append(line)
            if len(tail_lines) > 10:
                tail_lines.pop(0)
            if not line.startswith("{"):
                continue
            try:
                obj = json.loads(line)
            except json.JSONDecodeError:
                continue
            if isinstance(obj, dict):
                last_error = extract_error_message(obj) or last_error
                yield obj
    finally:
        proc.stdout.close()
        rc = proc.wait()
        if err_thread is not None:
            err_thread.join(timeout=1.0)
    if rc != 0:
        tail = "\n".join(tail_lines)[-500:]
        if capture_stderr:
            raise CliStreamError(rc or 1, "".join(err_chunks).strip(), tail)
        _report_cli_failure(argv, rc, last_error, tail)
        sys.exit(rc or 1)


def run_messages_stream(argv: list[str], engine: str, stream: "StreamEmitter") -> tuple[str, str | None, str | None, dict[str, Any] | None]:
    """Run a CLI that emits Anthropic-Messages-style NDJSON (claude `stream-json`, grok
    `streaming-messages-json`): relay text deltas to `stream`, surface tool progress, and return
    `(reply_text, session_id, served_model, usage)` from the final `result` event."""
    sid: str | None = None
    result_ev: dict[str, Any] | None = None
    for ev in run_cli_stream(argv):
        if isinstance(ev.get("session_id"), str):
            sid = ev["session_id"]
        etype = ev.get("type")
        if etype == "stream_event":
            se = ev.get("event") or {}
            stype = se.get("type")
            if stype == "message_start":
                stream.reset()
            elif stype == "content_block_delta":
                delta = se.get("delta") or {}
                if delta.get("type") == "text_delta":
                    stream.append(str(delta.get("text") or ""))
            elif stype == "content_block_start":
                block = se.get("content_block") or {}
                if block.get("type") == "tool_use" and block.get("name"):
                    emit_progress(f"tool: {block['name']}")
        elif etype == "result":
            result_ev = ev
    if result_ev is None:
        sys.stderr.write(f"no result in {engine} output\n")
        sys.exit(1)
    text = result_ev.get("result")
    if result_ev.get("is_error") or not isinstance(text, str) or not text:
        sub = result_ev.get("subtype")
        detail = extract_error_message(result_ev) or f"no result in {engine} output{f' (subtype {sub})' if sub else ''}"
        sys.stderr.write(f"{engine}: {' '.join(str(detail).split())[:400]}\n")
        sys.exit(1)
    cost = result_ev.get("total_cost_usd")
    cost = float(cost) if isinstance(cost, (int, float)) and not isinstance(cost, bool) else None
    usage: dict[str, Any] = {}
    usage_map = result_ev.get("modelUsage")
    if isinstance(result_ev.get("usage"), dict):
        merge_usage(usage, extract_usage(result_ev["usage"], cost_usd=cost))
    elif isinstance(usage_map, dict):
        for entry in usage_map.values():
            merge_usage(usage, extract_usage(entry))
        if cost and not usage.get("cost_usd"):
            merge_usage(usage, extract_usage({}, cost_usd=cost))
    served = next(iter(usage_map.keys()), None) if isinstance(usage_map, dict) and usage_map else None
    return text, (result_ev.get("session_id") or sid), served, (usage or None)


def run_cli(argv: list[str]) -> str:
    """Run an engine CLI with /dev/null stdin, streaming stderr live to the caller."""
    import subprocess

    workdir = os.environ.get("KRILL_WORKDIR") or os.getcwd()
    proc = subprocess.run(
        argv,
        cwd=workdir,
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        text=True,
    )
    if proc.returncode != 0:
        out = proc.stdout or ""
        _report_cli_failure(argv, proc.returncode, _error_from_text(out), out.strip())
        sys.exit(proc.returncode or 1)
    return proc.stdout


def first_json_object(text: str, engine: str) -> dict[str, Any]:
    start = text.find("{")
    end = text.rfind("}")
    if start < 0 or end <= start:
        sys.stderr.write(f"no JSON object in {engine} output\n")
        sys.exit(1)
    return json.loads(text[start : end + 1])


def json_lines(text: str) -> Iterator[dict[str, Any]]:
    for line in text.splitlines():
        line = line.strip()
        if not line.startswith("{"):
            continue
        try:
            val = json.loads(line)
            if isinstance(val, dict):
                yield val
        except json.JSONDecodeError:
            continue


# ---------------------------------------------------------------------------
# Pure-stdlib RFC 6455 WebSocket client (ws:// and wss://)
# ---------------------------------------------------------------------------


class WebSocketError(RuntimeError):
    """Raised on WebSocket handshake or framing failure."""


class WebSocketClient:
    """Minimal RFC 6455 text/ping/pong/close WebSocket client using Python stdlib only."""

    _GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"

    def __init__(self, sock: Any) -> None:
        self._sock = sock
        self._buf = bytearray()

    @classmethod
    def connect(cls, url: str, timeout: float = 15.0) -> "WebSocketClient":
        import base64
        import hashlib
        import secrets
        import socket
        import ssl
        from urllib.parse import urlparse

        parsed = urlparse(url)
        if parsed.scheme not in ("ws", "wss"):
            raise WebSocketError(f"unsupported websocket scheme: {parsed.scheme}")
        host = parsed.hostname or "127.0.0.1"
        port = parsed.port or (443 if parsed.scheme == "wss" else 80)
        path = parsed.path or "/"
        if parsed.query:
            path = f"{path}?{parsed.query}"

        raw = socket.create_connection((host, port), timeout=timeout)
        sock: socket.socket = raw
        if parsed.scheme == "wss":
            ctx = ssl.create_default_context()
            sock = ctx.wrap_socket(raw, server_hostname=host)

        key = base64.b64encode(secrets.token_bytes(16)).decode("ascii")
        host_hdr = host if port in (80, 443) else f"{host}:{port}"
        req = (
            f"GET {path} HTTP/1.1\r\n"
            f"Host: {host_hdr}\r\n"
            f"Upgrade: websocket\r\n"
            f"Connection: Upgrade\r\n"
            f"Sec-WebSocket-Key: {key}\r\n"
            f"Sec-WebSocket-Version: 13\r\n\r\n"
        ).encode("ascii")
        sock.sendall(req)

        client = cls(sock)
        header_bytes = client._read_until(b"\r\n\r\n", max_bytes=32768)
        lines = header_bytes.decode("iso-8859-1").split("\r\n")
        if not lines or "101" not in lines[0]:
            client.close()
            raise WebSocketError(f"websocket upgrade rejected: {lines[0] if lines else 'empty'}")
        headers: dict[str, str] = {}
        for line in lines[1:]:
            if ":" in line:
                k, v = line.split(":", 1)
                headers[k.strip().lower()] = v.strip()
        expected = base64.b64encode(hashlib.sha1((key + cls._GUID).encode("ascii")).digest()).decode(
            "ascii"
        )
        if headers.get("sec-websocket-accept") != expected:
            client.close()
            raise WebSocketError("invalid Sec-WebSocket-Accept header")
        return client

    def settimeout(self, timeout: float | None) -> None:
        self._sock.settimeout(timeout)

    def send_text(self, text: str) -> None:
        self._send_frame(0x1, text.encode("utf-8"))

    def send_ping(self, payload: bytes = b"") -> None:
        self._send_frame(0x9, payload)

    def send_pong(self, payload: bytes = b"") -> None:
        self._send_frame(0xA, payload)

    def close(self) -> None:
        try:
            self._send_frame(0x8, b"")
        except OSError:
            pass
        try:
            self._sock.close()
        except OSError:
            pass

    def recv(self) -> tuple[str, str | bytes] | None:
        """Read one frame: returns `('text', str)`, `('ping', bytes)`, `('pong', bytes)`,
        `('close', bytes)`, or `None` on socket timeout."""
        import socket
        import struct

        try:
            head = self._read_exact(2)
        except socket.timeout:
            return None
        b0, b1 = head[0], head[1]
        opcode = b0 & 0x0F
        masked = bool(b1 & 0x80)
        length = b1 & 0x7F
        if length == 126:
            length = struct.unpack("!H", self._read_exact(2))[0]
        elif length == 127:
            length = struct.unpack("!Q", self._read_exact(8))[0]
        mask_key = self._read_exact(4) if masked else b""
        payload = bytearray(self._read_exact(length))
        if masked:
            for i in range(length):
                payload[i] ^= mask_key[i & 3]
        raw = bytes(payload)
        if opcode == 0x1:
            return ("text", raw.decode("utf-8", errors="replace"))
        if opcode == 0x8:
            return ("close", raw)
        if opcode == 0x9:
            return ("ping", raw)
        if opcode == 0xA:
            return ("pong", raw)
        return ("binary", raw)

    def _send_frame(self, opcode: int, data: bytes) -> None:
        import secrets
        import struct

        header = bytearray([0x80 | (opcode & 0x0F)])
        length = len(data)
        if length < 126:
            header.append(0x80 | length)
        elif length < 65536:
            header.append(0x80 | 126)
            header.extend(struct.pack("!H", length))
        else:
            header.append(0x80 | 127)
            header.extend(struct.pack("!Q", length))
        mask = secrets.token_bytes(4)
        header.extend(mask)
        masked = bytes(b ^ mask[i & 3] for i, b in enumerate(data))
        self._sock.sendall(bytes(header) + masked)

    def _read_until(self, marker: bytes, max_bytes: int) -> bytes:
        while True:
            idx = self._buf.find(marker)
            if idx >= 0:
                end = idx + len(marker)
                out = bytes(self._buf[:end])
                del self._buf[:end]
                return out
            if len(self._buf) > max_bytes:
                raise WebSocketError("websocket handshake header too large")
            chunk = self._sock.recv(4096)
            if not chunk:
                raise WebSocketError("EOF during websocket handshake")
            self._buf.extend(chunk)

    def _read_exact(self, n: int) -> bytes:
        while len(self._buf) < n:
            chunk = self._sock.recv(max(4096, n - len(self._buf)))
            if not chunk:
                raise WebSocketError("websocket closed unexpectedly")
            self._buf.extend(chunk)
        out = bytes(self._buf[:n])
        del self._buf[:n]
        return out
