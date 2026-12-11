"""Zero-dependency Python 3 stdlib SDK shared by Agent engine and comms plugins.

Provides:
- Instance layout & `.env` loading (`krill_root`, `load_env`)
- Private (`0600`) atomic JSON writes and inbox/outbox Maildir spool helpers
- Engine plugin helpers (`read_prompt`, `emit_turn`, `run_cli`, `first_json_object`)
- Pure-stdlib RFC 6455 `WebSocketClient` (`ws://` and `wss://`) for comms plugins
"""

from __future__ import annotations

import collections
import contextlib
import ctypes
import json
import os
import re
import select
import selectors
import sys
import tempfile
import time
from pathlib import Path
from typing import Any, Iterator

_SEQ = 0
MAX_WS_FRAME_BYTES = 16 * 1024 * 1024


def now_ms() -> int:
    return int(time.time() * 1000)


def krill_root() -> Path:
    raw = os.environ.get("KRILL_ROOT", "").strip()
    return Path(raw) if raw else Path.cwd()


def parse_env_file(env_file: Path) -> dict[str, str]:
    """Parse key=value lines from a `.env` file into a dict without mutating `os.environ`."""
    out: dict[str, str] = {}
    if not env_file.is_file():
        return out
    for raw_line in env_file.read_text(encoding="utf-8", errors="replace").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#"):
            continue
        if line.startswith("export "):
            line = line[7:].strip()
        if "=" not in line:
            continue
        key, val = line.split("=", 1)
        key = key.strip()
        if not key or not all(c.isupper() or c.isdigit() or c == "_" for c in key):
            continue
        val = val.strip()
        if len(val) >= 2 and val[0] == val[-1] and val[0] in ("'", '"'):
            val = val[1:-1]
        out[key] = val
    return out


def load_env(root: Path | None = None) -> None:
    """Load key=value lines from `.env` without overriding existing environment variables.

    Skips when `KRILL_ENV_FRESH=1` (already freshly built by `krill boot` so deleted/edited keys
    take effect live on `krill ctl restart`).
    """
    if os.environ.get("KRILL_ENV_FRESH") == "1":
        return
    root = root or krill_root()
    env_file = Path(os.environ.get("KRILL_ENV_FILE") or (root / ".env"))
    for key, val in parse_env_file(env_file).items():
        if key not in os.environ and key != "KRILL_ENV_FRESH":
            os.environ[key] = val


@contextlib.contextmanager
def prompt_file(prompt: str) -> Iterator[str]:
    """Write `prompt` to a private (`0600`) temp file for CLIs supporting `--prompt-file`."""
    fd, raw_path = tempfile.mkstemp(prefix="krill-prompt-", suffix=".txt")
    path = Path(raw_path)
    try:
        os.chmod(path, 0o600)
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            fh.write(prompt)
        yield str(path)
    finally:
        path.unlink(missing_ok=True)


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
    pid = os.getpid()
    raw_id = str(event.get("id") or f"evt-{ts_ms}-{pid}-{_SEQ}")
    event["id"] = raw_id
    stem = "".join(c for c in raw_id if c.isalnum() or c in "-_")[:48]
    path = inbox / f"{ts_ms:013d}-{pid}-{_SEQ:06d}-{stem}.json"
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
    """Yield `(path, outbound_dict)` chronologically from `state/outbox/<plugin_name>/`.

    Quarantines persistently corrupt files (>0.5s old) into `.corrupt/` so malformed JSON never
    triggers an endless stderr spin-loop.
    """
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
            try:
                age = time.time() - path.stat().st_mtime
            except OSError:
                age = 1.0
            if age >= 0.5:
                print(f"{plugin_name}: quarantining corrupt outbox {path.name}: {exc}", file=sys.stderr, flush=True)
                corrupt_dir = outbox / ".corrupt"
                try:
                    ensure_private_dir(corrupt_dir)
                    os.replace(path, corrupt_dir / path.name)
                except OSError:
                    path.unlink(missing_ok=True)
            continue
        if not isinstance(data, dict):
            corrupt_dir = outbox / ".corrupt"
            try:
                ensure_private_dir(corrupt_dir)
                os.replace(path, corrupt_dir / path.name)
            except OSError:
                path.unlink(missing_ok=True)
            continue
        yield path, data


class DirWatcher:
    """Zero-polling kernel filesystem watcher (`inotify` on Linux, `kqueue` on macOS/BSD).

    Tracks `(dev, ino)` per watched path so recreated files (e.g. SQLite WAL checkpoints or
    atomic renames) re-attach cleanly without missing events, and uses `selectors.DefaultSelector`
    instead of `select.select` so file descriptors >= 1024 never busy-spin.
    """

    _IN_NONBLOCK = 0o0004000
    _IN_CLOEXEC = 0o2000000
    _IN_DELETE_SELF = 0x00000400
    _IN_MOVE_SELF = 0x00000800
    _IN_IGNORED = 0x00008000
    _IN_MASK = 0x00000002 | 0x00000008 | 0x00000080 | 0x00000100 | _IN_DELETE_SELF | _IN_MOVE_SELF  # MODIFY|CLOSE_WRITE|MOVED_TO|CREATE|DELETE_SELF|MOVE_SELF

    def __init__(self, paths: list[Path] | None = None) -> None:
        self._closed = False
        self._wake_r, self._wake_w = os.pipe()
        os.set_blocking(self._wake_r, False)
        os.set_blocking(self._wake_w, False)
        # path -> (wd_or_fd, st_dev, st_ino, st_ctime_ns)
        self._watched: dict[Path, tuple[int, int, int, int]] = {}
        self._desired: list[Path] = []
        self._inotify_fd: int | None = None
        self._libc: Any = None
        self._kq: Any = None
        self._sel: selectors.BaseSelector | None = None
        self.backend = "fallback"

        if sys.platform.startswith("linux"):
            try:
                libc = ctypes.CDLL("libc.so.6", use_errno=True)
                libc.inotify_init1.argtypes = [ctypes.c_int]
                libc.inotify_init1.restype = ctypes.c_int
                libc.inotify_add_watch.argtypes = [ctypes.c_int, ctypes.c_char_p, ctypes.c_uint32]
                libc.inotify_add_watch.restype = ctypes.c_int
                libc.inotify_rm_watch.argtypes = [ctypes.c_int, ctypes.c_int]
                libc.inotify_rm_watch.restype = ctypes.c_int
                fd = libc.inotify_init1(self._IN_NONBLOCK | self._IN_CLOEXEC)
                if fd >= 0:
                    self._libc = libc
                    self._inotify_fd = fd
                    self._sel = selectors.DefaultSelector()
                    self._sel.register(self._inotify_fd, selectors.EVENT_READ)
                    self._sel.register(self._wake_r, selectors.EVENT_READ)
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

        if self._sel is None and self._kq is None:
            self._sel = selectors.DefaultSelector()
            self._sel.register(self._wake_r, selectors.EVENT_READ)

        for p in paths or []:
            self.add(p)

    def _remove_watch(self, path: Path) -> None:
        prev = self._watched.pop(path, None)
        if prev is None:
            return
        handle = prev[0]
        if self._inotify_fd is not None and self._libc is not None:
            try:
                self._libc.inotify_rm_watch(self._inotify_fd, handle)
            except Exception:
                pass
        elif self._kq is not None:
            try:
                os.close(handle)
            except OSError:
                pass

    def _refresh_watches(self) -> None:
        """Re-attach watches for any registered path that was recreated or replaced (even if inode was reused)."""
        for p in self._desired:
            self.add(p)

    def add(self, path: Path) -> bool:
        """Register (or refresh on recreation/replacement) an existing file or directory for kernel notifications."""
        if self._closed:
            return False
        resolved = Path(path)
        if resolved not in self._desired:
            self._desired.append(resolved)
        try:
            st = os.stat(resolved)
        except OSError:
            self._remove_watch(resolved)
            return False
        prev = self._watched.get(resolved)
        if self._inotify_fd is not None and self._libc is not None:
            # Always call inotify_add_watch: it is idempotent (~1us) for a live watch on the same
            # dentry and reliably re-attaches a fresh wd even when a deleted dir/file reuses the
            # exact same (st_dev, st_ino) on tmpfs/ext4!
            wd = self._libc.inotify_add_watch(self._inotify_fd, os.fsencode(str(resolved)), self._IN_MASK)
            if wd >= 0:
                if prev is not None and prev[0] != wd:
                    try:
                        self._libc.inotify_rm_watch(self._inotify_fd, prev[0])
                    except Exception:
                        pass
                self._watched[resolved] = (wd, st.st_dev, st.st_ino, st.st_ctime_ns)
                return True
            self._remove_watch(resolved)
            return False
        if prev is not None and prev[1] == st.st_dev and prev[2] == st.st_ino and prev[3] == st.st_ctime_ns:
            return True
        if prev is not None:
            self._remove_watch(resolved)
        if self._kq is not None:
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
                self._watched[resolved] = (fd, st.st_dev, st.st_ino, st.st_ctime_ns)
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
        import struct

        dead_wds: set[int] = set()
        is_inotify = self._inotify_fd is not None and fd == self._inotify_fd
        while True:
            try:
                chunk = os.read(fd, 4096)
                if not chunk:
                    break
                if is_inotify:
                    off = 0
                    n = len(chunk)
                    while off + 16 <= n:
                        wd, mask, _cookie, name_len = struct.unpack_from("<iIII", chunk, off)
                        if mask & (self._IN_DELETE_SELF | self._IN_MOVE_SELF | self._IN_IGNORED):
                            dead_wds.add(wd)
                        off += 16 + name_len
            except (BlockingIOError, InterruptedError, OSError):
                break
        if dead_wds:
            for p, entry in list(self._watched.items()):
                if entry[0] in dead_wds:
                    self._watched.pop(p, None)

    def wait(self, timeout: float | None = None) -> bool:
        """Block until a watched path changes or `wakeup()` fires; returns False on timeout."""
        if self._closed:
            return False
        self._refresh_watches()
        if self._kq is not None:
            try:
                events = self._kq.control(None, 32, timeout)
            except (InterruptedError, ValueError, OSError):
                return True
            if not events:
                return False
            self._drain_fd(self._wake_r)
            dead_fds = {
                ev.ident
                for ev in events
                if ev.filter == select.KQ_FILTER_VNODE
                and (ev.fflags & (select.KQ_NOTE_DELETE | select.KQ_NOTE_RENAME))
            }
            for p, entry in list(self._watched.items()):
                if entry[0] in dead_fds:
                    self._remove_watch(p)
            self._refresh_watches()
            return True
        if self._sel is not None:
            wait_t = timeout if self._inotify_fd is not None else (0.25 if timeout is None else min(timeout, 0.25))
            try:
                events = self._sel.select(timeout=wait_t)
            except (InterruptedError, ValueError, OSError):
                return True
            if not events:
                return False
            for key, _ in events:
                self._drain_fd(int(key.fileobj))
            self._refresh_watches()
            return True
        return False

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        if self._sel is not None:
            try:
                self._sel.close()
            except OSError:
                pass
            self._sel = None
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
            for entry in self._watched.values():
                try:
                    os.close(entry[0])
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


_MAX_TASK_TITLE_CHARS = 76
_MAX_PROGRESS_TASKS = 48
_SENSITIVE_CMD_MARKERS = ("TOKEN=", "API_KEY=", "SECRET=", "PASSWORD=", "AUTHORIZATION:", "BEARER ")


def _compact_task_title(text: str, max_chars: int = _MAX_TASK_TITLE_CHARS) -> str:
    clean = " ".join(str(text or "").split())
    if len(clean) <= max_chars:
        return clean
    return clean[: max_chars - 1].rstrip() + "…"


def _summarize_shell_cmd(raw: str) -> str:
    first_line = next(
        (ln.strip() for ln in str(raw or "").splitlines() if ln.strip() and not ln.strip().startswith("#")),
        "",
    )
    cmd = first_line
    for _ in range(3):
        if "&&" in cmd:
            head, rest = cmd.split("&&", 1)
            h = head.strip()
            if h.startswith(("cd ", "set ", "export ")):
                cmd = rest.strip()
                continue
        break
    if "<<" in cmd:
        cmd = cmd.split("<<", 1)[0].strip()
    collapsed = " ".join(cmd.split())
    if not collapsed:
        return "Run shell command"
    upper = collapsed.upper()
    if any(m in upper for m in _SENSITIVE_CMD_MARKERS):
        prog = next((tok for tok in collapsed.split() if "=" not in tok), "command")
        return _compact_task_title(f"Run {prog}")
    first = collapsed.split()[0]
    if first in ("rg", "grep", "ag", "fd", "find"):
        return _compact_task_title(f"Search: {collapsed}")
    if first in ("cat", "head", "tail", "sed", "nl"):
        return _compact_task_title(f"Read: {collapsed}")
    return _compact_task_title(f"Run {collapsed}")


def summarize_tool_title(tool_name: str, args: Any = None) -> str:
    """Build a short, human-readable, secret-safe task title from a tool call name and arguments."""
    name = str(tool_name or "tool").strip() or "tool"
    low = name.lower()
    d = args if isinstance(args, dict) else {}
    desc = d.get("description")
    if isinstance(desc, str) and desc.strip():
        return _compact_task_title(desc)
    if low in ("bash", "shell", "command_execution", "exec", "run_command"):
        cmd = d.get("command") or d.get("cmd") or ""
        return _summarize_shell_cmd(str(cmd))
    if low in ("read", "read_file", "view_image"):
        p = str(d.get("file_path") or d.get("path") or "").strip()
        base = Path(p).name if p else ""
        verb = "Inspect" if low == "view_image" else "Read"
        return _compact_task_title(f"{verb} {base}" if base else f"{verb} file")
    if low in ("edit", "write", "edit_file", "write_file", "notebookedit", "file_change"):
        p = str(d.get("file_path") or d.get("path") or "").strip()
        if not p and isinstance(d.get("changes"), list) and d["changes"]:
            first = d["changes"][0]
            if isinstance(first, dict):
                p = str(first.get("path") or "")
            elif isinstance(first, str):
                p = first
        base = Path(p).name if p else ""
        return _compact_task_title(f"Edit {base}" if base else "Edit files")
    if low in ("grep", "glob", "search", "websearch", "web_search", "find"):
        q = str(d.get("pattern") or d.get("query") or "").strip()
        return _compact_task_title(f"Search {q}" if q else f"Run {name}")
    if low in ("webfetch", "web_fetch"):
        url = str(d.get("url") or "").strip()
        if url:
            from urllib.parse import urlparse

            host = urlparse(url).hostname or url
            return _compact_task_title(f"Fetch {host}")
    if low in ("agent", "task", "subagent"):
        prompt = str(d.get("prompt") or "").strip()
        return _compact_task_title(f"Subagent: {prompt}" if prompt else "Run subagent")
    return _compact_task_title(f"Run {name}")


def _normalize_task_status(raw: str | None) -> str:
    low = str(raw or "").strip().lower()
    if low in ("complete", "completed", "done", "ok", "success", "succeeded"):
        return "complete"
    if low in ("error", "failed", "failure"):
        return "error"
    if low in ("pending", "todo", "queued"):
        return "pending"
    return "in_progress"


class ProgressTracker:
    """Structured live task/plan progress emitter for CLI engine plugins (`KRILL_STREAM=1`).

    Emits `{"progress": {"title": ..., "tasks": [...]}}` JSONL lines on stdout, which the Rust
    kernel relays cleanly to comms plugins (e.g. Slack native `chat.*Stream` plan cards).
    """

    def __init__(self, *, enabled: bool | None = None) -> None:
        self.enabled = (
            enabled if enabled is not None else os.environ.get("KRILL_STREAM", "").strip() == "1"
        )
        self._plan_tasks: list[dict[str, str]] = []
        self._tool_order: list[str] = []
        self._tools: dict[str, dict[str, str]] = {}
        self._seq = 0
        self._last_payload = ""

    def set_plan(self, items: list[tuple[str, str]]) -> None:
        """Replace authored plan steps from `[(title, status), ...]` and emit if changed."""
        if not self.enabled:
            return
        plan: list[dict[str, str]] = []
        for idx, (title, status) in enumerate(items[:_MAX_PROGRESS_TASKS], start=1):
            clean = _compact_task_title(title)
            if not clean:
                continue
            plan.append({
                "id": f"plan_{idx}",
                "title": clean,
                "status": _normalize_task_status(status),
            })
        if plan:
            self._plan_tasks = plan
            self._emit()

    def upsert_plan_step(self, step_id: str, title: str | None = None, status: str | None = None) -> None:
        """Add or update one authored plan step (e.g. Claude `TaskCreate` / `TaskUpdate`)."""
        if not self.enabled:
            return
        sid = f"plan_{step_id}"
        for entry in self._plan_tasks:
            if entry["id"] == sid:
                if title:
                    entry["title"] = _compact_task_title(title)
                if status:
                    entry["status"] = _normalize_task_status(status)
                self._emit()
                return
        if title and len(self._plan_tasks) < _MAX_PROGRESS_TASKS:
            self._plan_tasks.append({
                "id": sid,
                "title": _compact_task_title(title),
                "status": _normalize_task_status(status or "pending"),
            })
            self._emit()

    def start_tool(self, task_id: str | None, tool_name: str, args: Any = None) -> str:
        """Record a running tool call and emit a progress snapshot (when no authored plan overrides it)."""
        self._seq += 1
        tid = str(task_id or "").strip() or f"tool_{self._seq}"
        if not self.enabled:
            return tid
        title = summarize_tool_title(tool_name, args)
        if tid not in self._tools:
            if len(self._tool_order) >= _MAX_PROGRESS_TASKS:
                tid = "tool_overflow"
            if tid not in self._tools:
                self._tool_order.append(tid)
        self._tools[tid] = {"id": tid, "title": title, "status": "in_progress"}
        if not self._plan_tasks:
            self._emit()
        return tid

    def finish_tool(self, task_id: str | None) -> None:
        """Mark a previously started tool call complete."""
        if not self.enabled or not task_id:
            return
        entry = self._tools.get(str(task_id))
        if entry is None:
            return
        if entry["status"] != "complete":
            entry["status"] = "complete"
            if not self._plan_tasks:
                self._emit()

    def snapshot(self) -> dict[str, Any] | None:
        tasks = self._plan_tasks if self._plan_tasks else [self._tools[k] for k in self._tool_order]
        if not tasks:
            return None
        done = sum(1 for t in tasks if t["status"] == "complete")
        total = len(tasks)
        active = next((t["title"] for t in tasks if t["status"] == "in_progress"), None)
        if active:
            title = f"{done}/{total} complete · {active}" if done > 0 else active
        else:
            title = f"{done}/{total} complete"
        return {"title": title, "tasks": tasks}

    def _emit(self) -> None:
        snap = self.snapshot()
        if not snap:
            return
        line = json.dumps({"progress": snap}, ensure_ascii=False)
        if line != self._last_payload:
            self._last_payload = line
            sys.stdout.write(line + "\n")
            sys.stdout.flush()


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


def run_cli_stream(
    argv: list[str],
    *,
    capture_stderr: bool = False,
    stderr_out: list[str] | None = None,
    stdin_text: str | None = None,
) -> Iterator[dict[str, Any]]:
    """Run a streaming JSONL engine CLI and yield parsed JSON objects line-by-line in real time.

    When `stdin_text` is provided, pipes it cleanly on a background writer thread (avoiding argv
    exposure and 128 KiB `E2BIG` limits). Always drains stderr to EOF in a bounded 64 KiB tail
    so verbose CLIs never hit `SIGPIPE`, and terminates children cleanly on early generator exit.
    """
    import subprocess
    import threading

    want_err = capture_stderr or stderr_out is not None
    workdir = os.environ.get("KRILL_WORKDIR") or os.getcwd()
    proc = subprocess.Popen(
        argv,
        cwd=workdir,
        stdin=subprocess.PIPE if stdin_text is not None else subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE if want_err else None,
        text=True,
        bufsize=1,
    )
    in_thread = None
    if stdin_text is not None and proc.stdin is not None:
        def _feed_stdin() -> None:
            try:
                proc.stdin.write(stdin_text)  # type: ignore[union-attr]
                proc.stdin.flush()  # type: ignore[union-attr]
            except OSError:
                pass
            finally:
                try:
                    proc.stdin.close()  # type: ignore[union-attr]
                except OSError:
                    pass

        in_thread = threading.Thread(target=_feed_stdin, daemon=True)
        in_thread.start()

    err_tail: collections.deque[str] = collections.deque()
    err_bytes = [0]
    err_thread = None
    if want_err and proc.stderr is not None:
        def _drain_err() -> None:
            try:
                while True:
                    chunk = proc.stderr.read(4096)  # type: ignore[union-attr]
                    if not chunk:
                        break
                    err_tail.append(chunk)
                    err_bytes[0] += len(chunk)
                    while err_bytes[0] > 65536 and len(err_tail) > 1:
                        err_bytes[0] -= len(err_tail.popleft())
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
    completed_stream = False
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
        completed_stream = True
    finally:
        try:
            proc.stdout.close()
        except OSError:
            pass
        if not completed_stream and proc.poll() is None:
            try:
                proc.terminate()
                proc.wait(timeout=2.0)
            except Exception:
                try:
                    proc.kill()
                    proc.wait(timeout=1.0)
                except Exception:
                    pass
            rc = proc.returncode if proc.returncode is not None else -1
        else:
            rc = proc.wait()
        if in_thread is not None:
            in_thread.join(timeout=1.0)
        if err_thread is not None:
            err_thread.join(timeout=1.0)
            if stderr_out is not None and err_tail:
                stderr_out.append("".join(err_tail)[-65536:])
    if completed_stream and rc != 0:
        tail = "\n".join(tail_lines)[-500:]
        err_text = "".join(err_tail)[-65536:].strip()
        if capture_stderr:
            raise CliStreamError(rc or 1, err_text, tail)
        if err_text:
            sys.stderr.write(err_text + ("\n" if not err_text.endswith("\n") else ""))
        _report_cli_failure(argv, rc, last_error, tail)
        sys.exit(rc or 1)


def _record_message_tool_use(
    tracker: "ProgressTracker",
    tool_id: str,
    name: str,
    inp: dict[str, Any],
) -> None:
    low = name.lower()
    if low == "todowrite" and isinstance(inp.get("todos"), list):
        items = [
            (str(t.get("content") or t.get("subject") or ""), str(t.get("status") or "pending"))
            for t in inp["todos"]
            if isinstance(t, dict)
        ]
        tracker.set_plan(items)
        return
    if low == "taskcreate" and inp.get("subject"):
        tracker.upsert_plan_step(tool_id, str(inp["subject"]), "pending")
        return
    if low == "taskupdate" and inp.get("taskId"):
        tracker.upsert_plan_step(
            str(inp["taskId"]),
            str(inp["subject"]) if inp.get("subject") else None,
            str(inp["status"]) if inp.get("status") else None,
        )
        return
    tracker.start_tool(tool_id, name, inp)


def run_messages_stream(
    argv: list[str],
    engine: str,
    stream: "StreamEmitter",
    *,
    stdin_text: str | None = None,
) -> tuple[str, str | None, str | None, dict[str, Any] | None]:
    """Run a CLI that emits Anthropic-Messages-style NDJSON (claude `stream-json`, grok
    `streaming-messages-json`): relay text deltas to `stream`, emit structured tool/plan progress,
    and return `(reply_text, session_id, served_model, usage)` from the final `result` event."""
    sid: str | None = None
    result_ev: dict[str, Any] | None = None
    tracker = ProgressTracker(enabled=stream.enabled)
    pending_blocks: dict[int, dict[str, Any]] = {}
    recorded_tool_ids: set[str] = set()
    for ev in run_cli_stream(argv, stdin_text=stdin_text):
        if isinstance(ev.get("session_id"), str):
            sid = ev["session_id"]
        etype = ev.get("type")
        if etype == "stream_event":
            se = ev.get("event") or {}
            stype = se.get("type")
            if stype == "message_start":
                stream.reset()
                pending_blocks.clear()
            elif stype == "content_block_start":
                idx = se.get("index")
                block = se.get("content_block") or {}
                if block.get("type") == "tool_use" and block.get("name"):
                    tname = str(block["name"])
                    tid = str(block.get("id") or f"blk_{idx}")
                    emit_progress(f"tool: {tname}")
                    if isinstance(idx, int):
                        pending_blocks[idx] = {
                            "id": tid,
                            "name": tname,
                            "input": block.get("input") if isinstance(block.get("input"), dict) else {},
                            "parts": [],
                        }
            elif stype == "content_block_delta":
                delta = se.get("delta") or {}
                dtype = delta.get("type")
                if dtype == "text_delta":
                    stream.append(str(delta.get("text") or ""))
                elif dtype == "input_json_delta":
                    idx = se.get("index")
                    if isinstance(idx, int) and idx in pending_blocks:
                        pending_blocks[idx]["parts"].append(str(delta.get("partial_json") or ""))
            elif stype == "content_block_stop":
                idx = se.get("index")
                blk = pending_blocks.pop(idx, None) if isinstance(idx, int) else None
                if blk is not None:
                    raw_json = "".join(blk["parts"]).strip()
                    inp = blk["input"]
                    if raw_json:
                        try:
                            parsed = json.loads(raw_json)
                            if isinstance(parsed, dict):
                                inp = parsed
                        except json.JSONDecodeError:
                            pass
                    recorded_tool_ids.add(blk["id"])
                    _record_message_tool_use(tracker, blk["id"], blk["name"], inp)
        elif etype == "assistant":
            msg = ev.get("message") or {}
            for block in msg.get("content") or []:
                if isinstance(block, dict) and block.get("type") == "tool_use" and block.get("name"):
                    tid = str(block.get("id") or "")
                    if tid and tid not in recorded_tool_ids:
                        recorded_tool_ids.add(tid)
                        inp = block.get("input") if isinstance(block.get("input"), dict) else {}
                        _record_message_tool_use(tracker, tid, str(block["name"]), inp)
        elif etype == "user":
            msg = ev.get("message") or {}
            for block in msg.get("content") or []:
                if isinstance(block, dict) and block.get("type") == "tool_result":
                    tuid = block.get("tool_use_id")
                    if isinstance(tuid, str) and tuid:
                        tracker.finish_tool(tuid)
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


def run_cli(argv: list[str], *, stdin_text: str | None = None) -> str:
    """Run an engine CLI (optional stdin text), streaming stderr live to the caller."""
    import subprocess

    workdir = os.environ.get("KRILL_WORKDIR") or os.getcwd()
    proc = subprocess.run(
        argv,
        cwd=workdir,
        input=stdin_text,
        stdin=None if stdin_text is not None else subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        text=True,
    )
    if proc.returncode != 0:
        out = proc.stdout or ""
        _report_cli_failure(argv, proc.returncode, _error_from_text(out), out.strip())
        sys.exit(proc.returncode or 1)
    return proc.stdout


def first_json_object(text: str, engine: str) -> dict[str, Any]:
    """Decode the first valid JSON object in `text` (tolerant of leading/trailing logs)."""
    dec = json.JSONDecoder()
    idx = 0
    while True:
        start = text.find("{", idx)
        if start < 0:
            break
        try:
            obj, _ = dec.raw_decode(text, start)
            if isinstance(obj, dict):
                return obj
        except json.JSONDecodeError:
            pass
        idx = start + 1
    sys.stderr.write(f"no JSON object in {engine} output\n")
    sys.exit(1)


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
        try:
            if parsed.scheme == "wss":
                ctx = ssl.create_default_context()
                sock = ctx.wrap_socket(raw, server_hostname=host)
        except Exception:
            try:
                raw.close()
            except OSError:
                pass
            raise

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
        client = cls(sock)
        try:
            sock.sendall(req)
            header_bytes = client._read_until(b"\r\n\r\n", max_bytes=32768)
        except Exception:
            client.close()
            raise
        lines = header_bytes.decode("iso-8859-1").split("\r\n")
        status_parts = lines[0].split(None, 2) if lines else []
        if len(status_parts) < 2 or not status_parts[0].startswith("HTTP/") or status_parts[1] != "101":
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
        """Read one logical message (reassembling RFC 6455 fragmented frames) or control frame:
        returns `('text', str)`, `('binary', bytes)`, `('ping', bytes)`, `('pong', bytes)`,
        `('close', bytes)`, or `None` on idle socket timeout."""
        import socket
        import struct

        frag_opcode: int | None = None
        frag_buf = bytearray()

        while True:
            idle_start = len(self._buf) == 0 and frag_opcode is None
            try:
                head = self._read_exact(2, allow_idle_timeout=idle_start)
            except socket.timeout:
                if idle_start:
                    return None
                raise WebSocketError("websocket timed out mid-frame") from None
            if head is None:
                return None
            b0, b1 = head[0], head[1]
            fin = bool(b0 & 0x80)
            opcode = b0 & 0x0F
            masked = bool(b1 & 0x80)
            length = b1 & 0x7F
            if length == 126:
                ext = self._read_exact(2)
                assert ext is not None
                length = struct.unpack("!H", ext)[0]
            elif length == 127:
                ext = self._read_exact(8)
                assert ext is not None
                length = struct.unpack("!Q", ext)[0]
            if length > MAX_WS_FRAME_BYTES:
                raise WebSocketError(f"websocket frame exceeded {MAX_WS_FRAME_BYTES} byte cap")
            mask_key = self._read_exact(4) if masked else b""
            assert mask_key is not None
            body = self._read_exact(length)
            assert body is not None
            if masked:
                payload = bytearray(body)
                for i in range(length):
                    payload[i] ^= mask_key[i & 3]
                raw = bytes(payload)
            else:
                raw = body

            # Control frames (close=0x8, ping=0x9, pong=0xA) may arrive interleaved inside fragments.
            if opcode == 0x8:
                return ("close", raw)
            if opcode == 0x9:
                if frag_opcode is not None:
                    try:
                        self.send_pong(raw)
                    except OSError:
                        pass
                    continue
                return ("ping", raw)
            if opcode == 0xA:
                if frag_opcode is not None:
                    continue
                return ("pong", raw)

            if opcode in (0x1, 0x2):
                if fin and frag_opcode is None:
                    if opcode == 0x1:
                        return ("text", raw.decode("utf-8", errors="replace"))
                    return ("binary", raw)
                frag_opcode = opcode
                frag_buf.clear()
                frag_buf.extend(raw)
                if len(frag_buf) > MAX_WS_FRAME_BYTES:
                    raise WebSocketError("fragmented websocket message exceeded size cap")
                continue

            if opcode == 0x0:
                if frag_opcode is None:
                    raise WebSocketError("unexpected websocket continuation frame")
                frag_buf.extend(raw)
                if len(frag_buf) > MAX_WS_FRAME_BYTES:
                    raise WebSocketError("fragmented websocket message exceeded size cap")
                if fin:
                    done_op = frag_opcode
                    data = bytes(frag_buf)
                    frag_opcode = None
                    frag_buf.clear()
                    if done_op == 0x1:
                        return ("text", data.decode("utf-8", errors="replace"))
                    return ("binary", data)
                continue

            raise WebSocketError(f"unsupported websocket opcode: {opcode}")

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

    def _read_exact(self, n: int, *, allow_idle_timeout: bool = False) -> bytes | None:
        import socket

        while len(self._buf) < n:
            try:
                chunk = self._sock.recv(max(4096, n - len(self._buf)))
            except socket.timeout:
                if allow_idle_timeout and len(self._buf) == 0:
                    return None
                raise WebSocketError("websocket timed out mid-frame") from None
            if not chunk:
                raise WebSocketError("websocket closed unexpectedly")
            self._buf.extend(chunk)
        out = bytes(self._buf[:n])
        del self._buf[:n]
        return out
