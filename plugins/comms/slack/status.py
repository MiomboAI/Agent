"""Persona loading-phrase status manager for Slack (`assistant.threads.setStatus`).

Keeps Slack's native typing-indicator analogue alive across:
- Top-level DMs (`slack:dm:<channel>`) via each inbound message's `ts`
- Threaded DMs and channel mentions (`slack:dm:<ch>:<ts>`, `slack:channel:<ch>:<ts>`)
- Top-level `#bridge` mentions (never flashing on unmentioned `ambient` chatter)
- Interactive Block Kit button clicks (`block_actions`)
- Phase transitions (`thinking` -> `working`) and re-application after mid-turn posts
  (Slack auto-clears `assistant.threads.setStatus` whenever the bot posts a message)
- Detached background workers (`state/workers/*/meta.json`) with `· N sub agent(s)` suffix

Single-writer design: inbound/outbox threads only update lightweight locked state and
signal `wakeup()`, while the dedicated status thread performs all Slack HTTP calls
sequentially so `setStatus` and `clearStatus` can never race out of order or block
message delivery.
"""

from __future__ import annotations

import collections
from dataclasses import dataclass
import json
import sys
import threading
import time
from pathlib import Path
from typing import Any, Callable

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "lib"))
from krill_plugin import is_pid_alive
from slack_lib import SlackApiError, parse_slack_addr

PHASE_THINKING = "thinking"
PHASE_WORKING = "working"

DEFAULT_STATUS_LINES: dict[str, tuple[str, ...]] = {
    PHASE_THINKING: (
        "is thinking...",
        "is reviewing the data...",
        "is considering the variables...",
        "is formulating a response...",
    ),
    PHASE_WORKING: (
        "is working on it...",
        "is gathering the relevant data...",
        "is verifying the details...",
        "is assembling the results...",
    ),
}

MAX_LOADING_MESSAGES = 10
MAX_STATUS_CHARS = 100
INBOUND_GRACE_SECS = 15.0
WORKER_SPAWN_GRACE_MS = 5_000
ERROR_BACKOFF_SECS = 30.0
ERROR_LOG_THROTTLE_SECS = 60.0
MAX_TRACKED_TARGETS = 256

_DISABLE_ERRORS = frozenset({
    "missing_scope",
    "not_allowed_token_type",
    "unknown_method",
    "account_inactive",
    "token_revoked",
    "invalid_auth",
})


def format_status_line(line: str, sub_agents: int = 0) -> str:
    """Format one status line with an optional sub-agent count suffix within Slack's cap."""
    clean = " ".join(line.split())
    if sub_agents <= 0:
        return clean[:MAX_STATUS_CHARS]
    suffix = " · 1 sub agent" if sub_agents == 1 else f" · {sub_agents} sub agents"
    budget = max(1, MAX_STATUS_CHARS - len(suffix))
    if len(clean) > budget:
        clean = clean[: max(1, budget - 1)].rstrip() + "…"
    return f"{clean}{suffix}"


def rotate_lines(lines: list[str], offset: int) -> list[str]:
    """Rotate `lines` left by `offset` so successive turns lead with fresh persona phrases."""
    if not lines:
        return []
    k = offset % len(lines)
    return lines[k:] + lines[:k]


def _clean_string_list(val: Any) -> list[str]:
    if not isinstance(val, list) or not val:
        return []
    out: list[str] = []
    for item in val:
        if not isinstance(item, str) or not item.strip():
            return []
        out.append(item.strip())
    return out


class StatusLineCache:
    """Live-reloading `status-lines.json` cache (re-reads automatically on mtime/size change)."""

    def __init__(self, root: Path) -> None:
        self._path = root / "status-lines.json"
        self._sig: tuple[int, int] | None = None
        self._parsed: dict[str, list[str]] | None = None

    def _reload_if_needed(self) -> dict[str, list[str]] | None:
        try:
            st = self._path.stat()
            sig = (st.st_mtime_ns, st.st_size)
        except OSError:
            self._sig = None
            self._parsed = None
            return None
        if sig == self._sig:
            return self._parsed
        self._sig = sig
        self._parsed = None
        try:
            data = json.loads(self._path.read_text(encoding="utf-8"))
        except Exception:
            return None
        if isinstance(data, list):
            lines = _clean_string_list(data)
            if lines:
                self._parsed = {PHASE_THINKING: lines, PHASE_WORKING: lines}
        elif isinstance(data, dict):
            parsed: dict[str, list[str]] = {}
            for key in (PHASE_THINKING, PHASE_WORKING, "lines"):
                lines = _clean_string_list(data.get(key))
                if lines:
                    parsed[key] = lines
            if parsed:
                self._parsed = parsed
        return self._parsed

    def lines_for(self, phase: str) -> list[str]:
        norm_phase = PHASE_WORKING if phase == PHASE_WORKING else PHASE_THINKING
        parsed = self._reload_if_needed()
        if parsed:
            if norm_phase in parsed:
                return list(parsed[norm_phase])
            for fallback_key in (PHASE_THINKING, "lines", PHASE_WORKING):
                if fallback_key in parsed:
                    return list(parsed[fallback_key])
        return list(DEFAULT_STATUS_LINES[norm_phase])


def count_running_workers_by_addr(root: Path, *, now_ms: int | None = None) -> dict[str, int]:
    """Count live detached workers (`state/workers/*/meta.json`) grouped by Slack `notify_addr`."""
    wroot = root / "state" / "workers"
    if not wroot.is_dir():
        return {}
    now_epoch_ms = int(time.time() * 1000) if now_ms is None else now_ms
    counts: dict[str, int] = {}
    try:
        entries = list(wroot.iterdir())
    except OSError:
        return {}
    for wdir in entries:
        if not wdir.is_dir():
            continue
        meta_path = wdir / "meta.json"
        try:
            meta = json.loads(meta_path.read_text(encoding="utf-8"))
        except Exception:
            continue
        if not isinstance(meta, dict) or meta.get("status") != "running":
            continue
        addr = meta.get("notify_addr")
        if not isinstance(addr, str) or not addr.startswith("slack:"):
            continue
        pid = meta.get("pid")
        alive = False
        if isinstance(pid, int) and pid > 0:
            alive = is_pid_alive(pid)
        else:
            spawn_path = wdir / "spawn.json"
            try:
                spawn = json.loads(spawn_path.read_text(encoding="utf-8"))
                spid = spawn.get("pid") if isinstance(spawn, dict) else None
                if isinstance(spid, int) and spid > 0:
                    alive = is_pid_alive(spid)
            except Exception:
                pass
            if not alive:
                started_ms = meta.get("started_ms")
                if isinstance(started_ms, (int, float)) and (now_epoch_ms - int(started_ms)) < WORKER_SPAWN_GRACE_MS:
                    alive = True
        if alive:
            counts[addr] = counts.get(addr, 0) + 1
    return counts


@dataclass
class _PendingTurn:
    channel: str
    status_ts: str
    count: int
    started_monotonic: float
    seen_in_active: bool = False
    phase: str = PHASE_THINKING
    token: int = 0
    sync_with_queued: bool = False


@dataclass(frozen=True)
class _StatusState:
    channel: str
    status_ts: str
    phase: str
    sub_agents: int
    post_epoch: int


class SlackStatusManager:
    """Reconciles inbound Slack events, `run/active.json`, and running workers into `setStatus`."""

    def __init__(
        self,
        root: Path,
        api: Any,
        *,
        bridge_channel: str | None = None,
        wakeup: Callable[[], None] | None = None,
    ) -> None:
        self._root = root
        self._api = api
        self._bridge_channel = bridge_channel
        self._wakeup = wakeup
        self._lines = StatusLineCache(root)
        self._lock = threading.Lock()
        self._targets: collections.OrderedDict[str, tuple[str, str]] = collections.OrderedDict()
        self._pending: dict[str, _PendingTurn] = {}
        self._post_epoch: dict[str, int] = {}
        self._last_active_started_ms: dict[str, int] = {}
        self._finished_started_ms: dict[str, int] = {}
        self._last_final_wall_ms: dict[str, int] = {}
        self._applied: dict[str, _StatusState] = {}
        self._failed_until: dict[_StatusState, float] = {}
        self._last_log_at: dict[str, float] = {}
        self._rotation_seq: dict[str, int] = {}
        self._next_token = 0
        self._has_workers = False
        self.disabled = False

    def _wake(self) -> None:
        if self._wakeup is not None:
            try:
                self._wakeup()
            except Exception:
                pass

    def _remember_target_locked(self, addr: str, channel: str, status_ts: str) -> None:
        self._targets[addr] = (channel, status_ts)
        self._targets.move_to_end(addr)
        while len(self._targets) > MAX_TRACKED_TARGETS:
            old_addr, _ = self._targets.popitem(last=False)
            if old_addr not in self._pending and old_addr not in self._applied:
                self._post_epoch.pop(old_addr, None)

    @property
    def has_active_work(self) -> bool:
        with self._lock:
            return bool(self._pending or self._applied or self._has_workers)

    def on_inbound(
        self,
        addr: str,
        channel: str,
        status_ts: str,
        *,
        now: float | None = None,
    ) -> int | None:
        """Register an inbound non-ambient Slack event so status lights up immediately."""
        if self.disabled or not addr.startswith("slack:") or not channel or not status_ts:
            return None
        ts_now = time.monotonic() if now is None else now
        with self._lock:
            self._remember_target_locked(addr, channel, status_ts)
            self._finished_started_ms.pop(addr, None)
            self._last_final_wall_ms.pop(addr, None)
            self._next_token += 1
            tok = self._next_token
            prev = self._pending.get(addr)
            if prev is not None:
                prev.count += 1
                prev.channel = channel
                prev.status_ts = status_ts
                prev.started_monotonic = ts_now
                prev.token = tok
                prev.sync_with_queued = False
            else:
                self._pending[addr] = _PendingTurn(
                    channel=channel,
                    status_ts=status_ts,
                    count=1,
                    started_monotonic=ts_now,
                    token=tok,
                )
        self._wake()
        return tok

    def on_inbound_aborted(self, addr: str, token: int | None) -> None:
        """Undo `on_inbound` if enrichment/dedup aborted before pushing to the kernel inbox."""
        if not addr.startswith("slack:"):
            return
        changed = False
        with self._lock:
            p = self._pending.get(addr)
            if p is not None:
                if p.count > 1:
                    p.count -= 1
                    changed = True
                elif token is None or p.token == token:
                    del self._pending[addr]
                    changed = True
        if changed:
            self._wake()

    def on_partial_post(
        self,
        addr: str,
        *,
        has_progress: bool = False,
        posted_new_message: bool = False,
    ) -> None:
        """Advance to `working` on tool/progress updates and re-apply after mid-turn posts."""
        if self.disabled or not addr.startswith("slack:"):
            return
        if not has_progress and not posted_new_message:
            return
        changed = False
        with self._lock:
            p = self._pending.get(addr)
            if p is None and addr in self._applied:
                ap = self._applied[addr]
                p = _PendingTurn(
                    channel=ap.channel,
                    status_ts=ap.status_ts,
                    count=1,
                    started_monotonic=time.monotonic(),
                    seen_in_active=True,
                    phase=ap.phase,
                )
                self._pending[addr] = p
            if p is not None and has_progress and p.phase != PHASE_WORKING:
                p.phase = PHASE_WORKING
                changed = True
            if posted_new_message:
                self._post_epoch[addr] = self._post_epoch.get(addr, 0) + 1
                changed = True
        if changed:
            self._wake()

    def on_final_post(self, addr: str, *, now: float | None = None) -> None:
        """Mark the current turn delivered; clears status or re-applies for queued turns/workers."""
        if self.disabled or not addr.startswith("slack:"):
            return
        ts_now = time.monotonic() if now is None else now
        with self._lock:
            # Slack auto-clears status on chat.postMessage, so bump post_epoch in case
            # background workers or a queued turn still need the indicator re-applied.
            self._post_epoch[addr] = self._post_epoch.get(addr, 0) + 1
            p = self._pending.get(addr)
            if p is not None and p.count > 1:
                p.count -= 1
                p.phase = PHASE_THINKING
                p.started_monotonic = ts_now
                p.seen_in_active = False
            else:
                if p is not None:
                    del self._pending[addr]
                started_ms = self._last_active_started_ms.get(addr)
                if started_ms is not None:
                    self._finished_started_ms[addr] = started_ms
                self._last_final_wall_ms[addr] = int(time.time() * 1000)
        self._wake()

    def _read_active_turns(self) -> list[dict[str, Any]]:
        active_path = self._root / "run" / "active.json"
        if not active_path.is_file():
            return []
        try:
            snap = json.loads(active_path.read_text(encoding="utf-8"))
            turns = snap.get("active")
            return [t for t in turns if isinstance(t, dict)] if isinstance(turns, list) else []
        except Exception:
            return []

    def _resolve_target_locked(self, addr: str) -> tuple[str, str] | None:
        try:
            target = parse_slack_addr(addr, self._bridge_channel)
        except ValueError:
            return None
        if target.thread_ts:
            return (target.channel, target.thread_ts)
        return self._targets.get(addr)

    def _log_error(self, key: str, msg: str, now: float) -> None:
        prev = self._last_log_at.get(key, 0.0)
        if now - prev >= ERROR_LOG_THROTTLE_SECS:
            self._last_log_at[key] = now
            print(msg, file=sys.stderr, flush=True)

    @staticmethod
    def _is_disable_error(exc: Exception) -> bool:
        if isinstance(exc, SlackApiError) and exc.code in _DISABLE_ERRORS:
            return True
        low = str(exc).lower()
        return any(code in low for code in _DISABLE_ERRORS)

    def reconcile(
        self,
        active_turns: list[dict[str, Any]] | None = None,
        worker_counts: dict[str, int] | None = None,
        *,
        now: float | None = None,
    ) -> None:
        """Compute desired vs applied thread statuses and apply diffs sequentially."""
        if self.disabled:
            return
        ts_now = time.monotonic() if now is None else now
        turns = self._read_active_turns() if active_turns is None else active_turns
        workers = count_running_workers_by_addr(self._root) if worker_counts is None else worker_counts

        active_by_addr: dict[str, dict[str, Any]] = {}
        for turn in turns:
            addr = str(turn.get("addr") or "")
            if addr.startswith("slack:"):
                active_by_addr[addr] = turn

        to_clear: list[tuple[str, str, str]] = []
        to_set: list[tuple[str, _StatusState, bool]] = []

        with self._lock:
            self._has_workers = any(c > 0 for c in workers.values())
            now_wall_ms = int(time.time() * 1000)

            # Refresh observed started_ms and drop finished suppressions once active.json moves on.
            for addr, turn in active_by_addr.items():
                sms = turn.get("started_ms")
                if isinstance(sms, int):
                    self._last_active_started_ms[addr] = sms
                    if self._finished_started_ms.get(addr) != sms:
                        self._finished_started_ms.pop(addr, None)
            for addr in list(self._last_active_started_ms):
                if addr not in active_by_addr:
                    self._last_active_started_ms.pop(addr, None)
                    self._finished_started_ms.pop(addr, None)
            if self._last_final_wall_ms:
                self._last_final_wall_ms = {
                    a: ms
                    for a, ms in self._last_final_wall_ms.items()
                    if a in active_by_addr or (now_wall_ms - ms) < 60_000
                }

            desired: dict[str, _StatusState] = {}

            # 1) Tracked non-ambient inbound turns (top-level DMs, threads, bridge mentions, buttons).
            for addr, p in list(self._pending.items()):
                turn = active_by_addr.get(addr)
                is_live = (
                    turn is not None
                    and turn.get("started_ms") != self._finished_started_ms.get(addr)
                )
                if is_live:
                    p.seen_in_active = True
                    raw_q = turn.get("queued")
                    if isinstance(raw_q, int) and raw_q >= 0:
                        if raw_q > 0:
                            p.sync_with_queued = True
                            p.count = max(p.count, 1 + raw_q)
                        elif p.sync_with_queued:
                            # Previously queued message was steered into the active turn.
                            p.count = 1
                            p.sync_with_queued = False
                elif p.seen_in_active:
                    if p.count > 1 and (ts_now - p.started_monotonic) < INBOUND_GRACE_SECS:
                        p.count -= 1
                        p.seen_in_active = False
                        p.phase = PHASE_THINKING
                    else:
                        del self._pending[addr]
                        continue
                elif (ts_now - p.started_monotonic) >= INBOUND_GRACE_SECS:
                    del self._pending[addr]
                    continue

                sub = workers.get(addr, 0)
                phase = PHASE_WORKING if (p.phase == PHASE_WORKING or sub > 0) else PHASE_THINKING
                desired[addr] = _StatusState(
                    channel=p.channel,
                    status_ts=p.status_ts,
                    phase=phase,
                    sub_agents=sub,
                    post_epoch=self._post_epoch.get(addr, 0),
                )

            # 2) Active turns not in `_pending` (e.g. thread turns surviving a slack restart,
            #    or worker-completion synthesis signals). Never flash ambient `#bridge` chatter.
            for addr, turn in active_by_addr.items():
                if addr in desired:
                    continue
                sms = turn.get("started_ms")
                if sms == self._finished_started_ms.get(addr):
                    continue
                if isinstance(sms, int) and sms <= self._last_final_wall_ms.get(addr, 0):
                    continue
                kind = str(turn.get("kind") or "")
                sender = str(turn.get("sender") or "")
                try:
                    target = parse_slack_addr(addr, self._bridge_channel)
                except ValueError:
                    continue
                is_bridge = bool(self._bridge_channel) and target.channel == self._bridge_channel
                resolved: tuple[str, str] | None = None
                if kind == "message" and target.thread_ts and not is_bridge:
                    resolved = (target.channel, target.thread_ts)
                elif kind == "signal" and sender.startswith("worker:"):
                    resolved = self._resolve_target_locked(addr)
                if resolved is None:
                    continue
                sub = workers.get(addr, 0)
                phase = PHASE_WORKING if (sub > 0 or sender.startswith("worker:")) else PHASE_THINKING
                desired[addr] = _StatusState(
                    channel=resolved[0],
                    status_ts=resolved[1],
                    phase=phase,
                    sub_agents=sub,
                    post_epoch=self._post_epoch.get(addr, 0),
                )

            # 3) Running detached subagent workers keep `working · N sub agent(s)` alive between turns.
            for addr, sub in workers.items():
                if sub <= 0 or addr in desired:
                    continue
                resolved = self._resolve_target_locked(addr)
                if resolved is None:
                    continue
                desired[addr] = _StatusState(
                    channel=resolved[0],
                    status_ts=resolved[1],
                    phase=PHASE_WORKING,
                    sub_agents=sub,
                    post_epoch=self._post_epoch.get(addr, 0),
                )

            # 4) Diff desired vs applied.
            for addr, prev in list(self._applied.items()):
                want = desired.get(addr)
                if want is None or (prev.channel, prev.status_ts) != (want.channel, want.status_ts):
                    to_clear.append((addr, prev.channel, prev.status_ts))
                    del self._applied[addr]

            for addr, want in desired.items():
                prev = self._applied.get(addr)
                if prev == want:
                    continue
                if ts_now < self._failed_until.get(want, 0.0):
                    continue
                advance_rotation = prev is None or prev.phase != want.phase or prev.status_ts != want.status_ts
                to_set.append((addr, want, advance_rotation))

            # Evict expired error-backoff entries to keep memory bounded.
            if self._failed_until:
                self._failed_until = {k: v for k, v in self._failed_until.items() if v > ts_now}

        # Execute Slack API calls outside the lock.
        for _addr, ch, tts in to_clear:
            if self.disabled:
                return
            try:
                self._api.set_thread_status(ch, tts, "")
            except Exception as exc:
                if self._is_disable_error(exc):
                    self.disabled = True
                    print(
                        f"slack: assistant.threads.setStatus unavailable ({exc}); disabling status indicator",
                        file=sys.stderr,
                        flush=True,
                    )
                    return
                self._log_error(f"clear:{ch}:{tts}", f"slack: clearStatus failed for {ch}/{tts}: {exc}", ts_now)

        for addr, want, advance_rotation in to_set:
            if self.disabled:
                return
            raw_lines = self._lines.lines_for(want.phase)
            if advance_rotation:
                self._rotation_seq[want.phase] = self._rotation_seq.get(want.phase, 0) + 1
            offset = max(0, self._rotation_seq.get(want.phase, 1) - 1)
            rotated = rotate_lines(raw_lines, offset)
            loading = [format_status_line(line, want.sub_agents) for line in rotated[:MAX_LOADING_MESSAGES]]
            status_text = loading[0]
            try:
                self._api.set_thread_status(want.channel, want.status_ts, status_text, loading_messages=loading)
            except Exception as exc:
                if self._is_disable_error(exc):
                    self.disabled = True
                    print(
                        f"slack: assistant.threads.setStatus unavailable ({exc}); disabling status indicator",
                        file=sys.stderr,
                        flush=True,
                    )
                    return
                with self._lock:
                    self._failed_until[want] = ts_now + ERROR_BACKOFF_SECS
                self._log_error(
                    f"set:{want.channel}:{want.status_ts}",
                    f"slack: setStatus failed for {want.channel}/{want.status_ts}: {exc}",
                    ts_now,
                )
                continue
            with self._lock:
                self._applied[addr] = want
                self._failed_until.pop(want, None)

    def clear_all(self) -> None:
        """Best-effort clear of every active Slack status indicator on graceful shutdown."""
        if self.disabled:
            return
        with self._lock:
            items = [(ap.channel, ap.status_ts) for ap in self._applied.values()]
            self._applied.clear()
        for ch, tts in items:
            try:
                self._api.set_thread_status(ch, tts, "")
            except Exception:
                pass
