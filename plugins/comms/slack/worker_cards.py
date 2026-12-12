"""Live Slack progress cards for detached `krill ctl workers` sub-agents.

Watches `$KRILL_ROOT/state/workers/*/meta.json` and maintains one live, in-place
updated Slack Block Kit `plan` card (with automatic mrkdwn fallback) per Slack
`notify_addr` for each active worker batch:

- Keeps worker lifecycles cleanly separated from front-end turn streams so detached
  workers running across turns (or longer than Slack's 10-minute native stream cap)
  continue updating smoothly until every worker in the batch reaches a terminal state.
- Works identically on top-level DMs (`slack:dm:<ch>`), threaded DMs, channels, and
  `#bridge` addresses via `chat.postMessage` + `chat.update`.
- Diff-gated and throttled (`MIN_UPDATE_INTERVAL_SECS`) with immediate flush on
  blocked or terminal transitions, secret-redacted activity lines, and zero replay
  of historical finished workers on daemon restart.
"""

from __future__ import annotations

from dataclasses import dataclass, field
import json
import re
import sys
import threading
import time
from pathlib import Path
from typing import Any, Callable

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "lib"))
from krill_plugin import is_pid_alive
from slack_lib import SlackApiError, build_plan_block, parse_slack_addr

WORKER_SPAWN_GRACE_MS = 5_000
DEFAULT_MIN_SHOW_DELAY_SECS = 1.0
DEFAULT_MIN_UPDATE_INTERVAL_SECS = 2.0
ELAPSED_BUCKET_SECS = 10
ERROR_BACKOFF_SECS = 15.0
ERROR_LOG_THROTTLE_SECS = 60.0
MAX_TASK_TITLE_CHARS = 150
MAX_ACTIVITY_CHARS = 64

_ANSI_RE = re.compile(r"\x1b\[[0-9;?]*[ -/]*[@-~]|\x1b\][^\x07\x1b]*(?:\x07|\x1b\\)")
_SENSITIVE_MARKERS = (
    "TOKEN=",
    "API_KEY=",
    "SECRET=",
    "PASSWORD=",
    "AUTHORIZATION:",
    "BEARER ",
)
_SECRET_TOKEN_RE = re.compile(r"\b(?:xox[baprs]-[A-Za-z0-9-]+|sk-[A-Za-z0-9_-]{12,}|gh[pousr]_[A-Za-z0-9]{12,})\b")

_DISABLE_ERRORS = frozenset({
    "account_inactive",
    "token_revoked",
    "invalid_auth",
    "not_allowed_token_type",
})
_DROP_BATCH_ERRORS = frozenset({
    "channel_not_found",
    "not_in_channel",
    "is_archived",
    "restricted_action",
})
_TERMINAL_STATES = frozenset({"completed", "failed", "killed", "crashed"})


@dataclass(frozen=True)
class WorkerSnapshot:
    name: str
    notify_addr: str
    engine: str
    model: str
    state: str  # running | blocked | completed | failed | killed | crashed
    last_activity: str
    step_count: int
    started_ms: int
    duration_ms: int | None
    exit_code: int | None
    blocked_reason: str
    error: str


def _sanitize_activity(raw: str) -> str:
    """Strip ANSI codes, collapse whitespace, and redact credential-looking snippets."""
    cleaned = " ".join(_ANSI_RE.sub("", str(raw or "")).split())
    if not cleaned:
        return ""
    upper = cleaned.upper()
    if any(m in upper for m in _SENSITIVE_MARKERS) or _SECRET_TOKEN_RE.search(cleaned):
        # Preserve only a safe command/tool prefix when present.
        prefix = cleaned.split(":", 1)[0].strip() if ":" in cleaned else ""
        if prefix and len(prefix) <= 24 and not any(m in prefix.upper() for m in _SENSITIVE_MARKERS):
            return f"{prefix}: [redacted]"
        return "[redacted]"
    if len(cleaned) > MAX_ACTIVITY_CHARS:
        return cleaned[: MAX_ACTIVITY_CHARS - 1].rstrip() + "…"
    return cleaned


def _format_elapsed(ms: int, *, quantize: bool) -> str:
    secs = max(0, int(ms // 1000))
    if quantize:
        if secs < ELAPSED_BUCKET_SECS:
            return ""
        secs = (secs // ELAPSED_BUCKET_SECS) * ELAPSED_BUCKET_SECS
    if secs < 60:
        return f"{secs}s"
    mins, rem = divmod(secs, 60)
    if mins < 60:
        return f"{mins}m {rem}s" if rem else f"{mins}m"
    hrs, rem_m = divmod(mins, 60)
    return f"{hrs}h {rem_m}m" if rem_m else f"{hrs}h"


def _is_worker_alive(wdir: Path, meta: dict[str, Any], now_epoch_ms: int) -> bool:
    pid = meta.get("pid")
    if isinstance(pid, int) and pid > 0:
        return is_pid_alive(pid)
    spawn_path = wdir / "spawn.json"
    try:
        spawn = json.loads(spawn_path.read_text(encoding="utf-8"))
        spid = spawn.get("pid") if isinstance(spawn, dict) else None
        if isinstance(spid, int) and spid > 0:
            return is_pid_alive(spid)
    except Exception:
        pass
    started_ms = meta.get("started_ms")
    return isinstance(started_ms, (int, float)) and (now_epoch_ms - int(started_ms)) < WORKER_SPAWN_GRACE_MS


def scan_slack_workers(root: Path, *, now_ms: int | None = None) -> dict[str, WorkerSnapshot]:
    """Read all `state/workers/*/meta.json` targeting Slack addresses keyed by worker name."""
    wroot = root / "state" / "workers"
    if not wroot.is_dir():
        return {}
    now_epoch_ms = int(time.time() * 1000) if now_ms is None else now_ms
    out: dict[str, WorkerSnapshot] = {}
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
        if not isinstance(meta, dict):
            continue
        addr = meta.get("notify_addr")
        if not isinstance(addr, str) or not addr.startswith("slack:"):
            continue
        name = str(meta.get("name") or wdir.name).strip()
        if not name:
            continue
        raw_status = str(meta.get("status") or "").strip().lower()
        if (wdir / "killed").exists() or raw_status == "killed":
            state = "killed"
        elif raw_status in ("completed", "failed"):
            state = raw_status
        elif raw_status in ("running", "blocked", "starting"):
            if not _is_worker_alive(wdir, meta, now_epoch_ms):
                state = "crashed"
            elif raw_status == "blocked":
                state = "blocked"
            else:
                state = "running"
        else:
            continue

        engine = str(meta.get("engine") or "worker").strip() or "worker"
        model = str(meta.get("served_model") or meta.get("model") or "").strip()
        started_ms = int(meta.get("started_ms") or now_epoch_ms)
        raw_dur = meta.get("duration_ms")
        dur_ms = int(raw_dur) if isinstance(raw_dur, (int, float)) and raw_dur >= 0 else None
        raw_exit = meta.get("exit_code")
        exit_code = int(raw_exit) if isinstance(raw_exit, int) and not isinstance(raw_exit, bool) else None

        out[name] = WorkerSnapshot(
            name=name,
            notify_addr=addr,
            engine=engine,
            model=model,
            state=state,
            last_activity=_sanitize_activity(str(meta.get("last_activity") or "")),
            step_count=int(meta.get("step_count") or 0),
            started_ms=started_ms,
            duration_ms=dur_ms,
            exit_code=exit_code,
            blocked_reason=_sanitize_activity(str(meta.get("blocked_reason") or "")),
            error=_sanitize_activity(str(meta.get("error") or "")),
        )
    return out


def _slack_task_status(state: str) -> str:
    if state == "running":
        return "in_progress"
    if state == "blocked":
        return "pending"
    if state == "completed":
        return "complete"
    return "error"


def _format_worker_row(w: WorkerSnapshot, now_epoch_ms: int) -> dict[str, str]:
    tag = f"{w.engine}/{w.model}" if (w.model and w.model != w.engine) else w.engine
    elapsed_ms = w.duration_ms if (w.duration_ms is not None and w.state in _TERMINAL_STATES) else max(0, now_epoch_ms - w.started_ms)
    parts = [f"{w.name} ({tag})"]

    if w.state == "running":
        if w.last_activity and w.last_activity.lower() not in ("starting", "running"):
            parts.append(w.last_activity)
        elif w.step_count > 0:
            parts.append(f"step {w.step_count}")
        else:
            parts.append("running")
        el = _format_elapsed(elapsed_ms, quantize=True)
        if el:
            parts.append(el)
    elif w.state == "blocked":
        parts.append(f"blocked: {w.blocked_reason}" if w.blocked_reason else "awaiting input")
        el = _format_elapsed(elapsed_ms, quantize=True)
        if el:
            parts.append(el)
    elif w.state == "completed":
        el = _format_elapsed(elapsed_ms, quantize=False)
        parts.append(f"done ({el})" if el else "done")
    elif w.state == "killed":
        el = _format_elapsed(elapsed_ms, quantize=False)
        parts.append(f"cancelled ({el})" if el else "cancelled")
    elif w.state == "crashed":
        parts.append("exited unexpectedly")
    else:  # failed
        el = _format_elapsed(elapsed_ms, quantize=False)
        if w.exit_code is not None and w.exit_code != 0:
            parts.append(f"failed (exit {w.exit_code}, {el})" if el else f"failed (exit {w.exit_code})")
        else:
            parts.append(f"failed ({el})" if el else "failed")

    title = " · ".join(parts)
    if len(title) > MAX_TASK_TITLE_CHARS:
        title = title[: MAX_TASK_TITLE_CHARS - 1].rstrip() + "…"
    return {
        "id": f"worker_{w.name}",
        "title": title,
        "status": _slack_task_status(w.state),
        "state": w.state,
    }


def build_worker_card_payload(
    workers: list[WorkerSnapshot],
    *,
    now_ms: int | None = None,
) -> tuple[dict[str, Any], str]:
    """Build `(progress_dict, fallback_mrkdwn)` for a batch of Slack workers."""
    now_epoch_ms = int(time.time() * 1000) if now_ms is None else now_ms
    ordered = sorted(workers, key=lambda w: (w.started_ms, w.name))
    rows = [_format_worker_row(w, now_epoch_ms) for w in ordered]

    total = len(ordered)
    done = sum(1 for w in ordered if w.state == "completed")
    running = sum(1 for w in ordered if w.state == "running")
    blocked = sum(1 for w in ordered if w.state == "blocked")
    errored = sum(1 for w in ordered if w.state in ("failed", "killed", "crashed"))

    noun = "Sub-agent" if total == 1 else "Sub-agents"
    if running == 0 and blocked == 0:
        if total == 1:
            if done == 1:
                title = f"{noun}: complete"
            elif ordered[0].state == "killed":
                title = f"{noun}: cancelled"
            else:
                title = f"{noun}: failed"
        elif errored == 0:
            title = f"{noun}: {done}/{total} complete"
        else:
            title = f"{noun}: {done}/{total} complete · {errored} failed"
    else:
        bits: list[str] = []
        if done > 0:
            bits.append(f"{done}/{total} complete")
        if running > 0:
            bits.append(f"{running} running")
        if blocked > 0:
            bits.append(f"{blocked} blocked")
        if errored > 0:
            bits.append(f"{errored} failed")
        title = f"{noun}: " + " · ".join(bits)

    progress = {
        "title": title,
        "tasks": [{"id": r["id"], "title": r["title"], "status": r["status"]} for r in rows],
    }
    icon_map = {
        "running": "⏳",
        "blocked": "⏸️",
        "completed": "✅",
        "killed": "🛑",
        "failed": "❌",
        "crashed": "❌",
    }
    lines = [f"*{title}*"]
    for r in rows:
        lines.append(f"• {icon_map.get(r['state'], '•')} {r['title']}")
    return progress, "\n".join(lines)


@dataclass
class _WorkerBatch:
    addr: str
    worker_names: list[str] = field(default_factory=list)
    first_seen_mono: float = 0.0
    channel: str = ""
    ts: str | None = None
    last_sig: str = ""
    last_sent_mono: float = 0.0
    last_states: dict[str, str] = field(default_factory=dict)


class SlackWorkerCardManager:
    """Reconciles `state/workers/*/meta.json` into live in-place Slack progress cards."""

    def __init__(
        self,
        root: Path,
        api: Any,
        *,
        bridge_channel: str | None = None,
        on_card_posted: Callable[[str], None] | None = None,
        min_show_delay_secs: float = DEFAULT_MIN_SHOW_DELAY_SECS,
        min_update_interval_secs: float = DEFAULT_MIN_UPDATE_INTERVAL_SECS,
    ) -> None:
        self._root = root
        self._api = api
        self._bridge_channel = bridge_channel
        self._on_card_posted = on_card_posted
        self._min_show_delay_secs = max(0.0, float(min_show_delay_secs))
        self._min_update_interval_secs = max(0.0, float(min_update_interval_secs))
        self._lock = threading.Lock()
        self._batches: dict[str, _WorkerBatch] = {}
        self._ignored_terminal: set[str] = set()
        self._retry_after: dict[str, float] = {}
        self._last_log_at: dict[str, float] = {}
        self._plan_blocks_supported = True
        self.disabled = False

        # Snapshot already-finished workers on startup so restarts never replay old cards.
        for name, snap in scan_slack_workers(root).items():
            if snap.state in _TERMINAL_STATES:
                self._ignored_terminal.add(name)

    @property
    def has_active_workers(self) -> bool:
        with self._lock:
            return bool(self._batches)

    def _log_throttled(self, key: str, msg: str, now_mono: float) -> None:
        if (now_mono - self._last_log_at.get(key, 0.0)) >= ERROR_LOG_THROTTLE_SECS:
            self._last_log_at[key] = now_mono
            print(msg, file=sys.stderr, flush=True)

    def _post_or_update(
        self,
        batch: _WorkerBatch,
        progress: dict[str, Any],
        fallback_mrkdwn: str,
    ) -> tuple[bool, bool]:
        """Deliver card via Block Kit `plan` (or mrkdwn fallback). Returns `(ok, posted_new)`."""
        target = parse_slack_addr(batch.addr, self._bridge_channel)
        plan_blk = build_plan_block(progress) if self._plan_blocks_supported else None
        blocks = [plan_blk] if plan_blk is not None else None

        for _ in range(2):
            try:
                if batch.ts:
                    self._api.update_message(
                        batch.channel or target.channel,
                        batch.ts,
                        fallback_mrkdwn,
                        blocks=blocks,
                    )
                    return True, False
                res = self._api.post_rich(target, fallback_mrkdwn, blocks=blocks)
                if res.get("ts"):
                    batch.ts = str(res["ts"])
                    batch.channel = str(res.get("channel") or target.channel)
                    return True, True
                return True, False
            except SlackApiError as exc:
                if blocks is not None and exc.code in ("invalid_blocks", "invalid_blocks_format"):
                    self._plan_blocks_supported = False
                    blocks = None
                    continue
                if batch.ts and exc.code in ("message_not_found", "cant_update_message"):
                    batch.ts = None
                    continue
                raise
        return False, False

    def reconcile(self, *, now_mono: float | None = None, now_ms: int | None = None) -> None:
        """Scan live worker state and post/update/finalize per-address Slack worker cards."""
        if self.disabled:
            return
        t_mono = time.monotonic() if now_mono is None else now_mono
        t_ms = int(time.time() * 1000) if now_ms is None else now_ms
        all_workers = scan_slack_workers(self._root, now_ms=t_ms)

        # Prune ignored names whose worker directories were cleaned up from disk.
        self._ignored_terminal.intersection_update(all_workers.keys())

        with self._lock:
            # 1) Attach newly active workers to their address's active batch.
            for name, snap in sorted(all_workers.items(), key=lambda kv: (kv[1].started_ms, kv[0])):
                if name in self._ignored_terminal:
                    continue
                if snap.state not in _TERMINAL_STATES:
                    batch = self._batches.get(snap.notify_addr)
                    if batch is None:
                        batch = _WorkerBatch(addr=snap.notify_addr, first_seen_mono=t_mono)
                        self._batches[snap.notify_addr] = batch
                    if name not in batch.worker_names:
                        batch.worker_names.append(name)

            # 2) Ignore terminal workers that were never part of any open batch (e.g. finished before first scan).
            tracked_names = {n for b in self._batches.values() for n in b.worker_names}
            for name, snap in all_workers.items():
                if snap.state in _TERMINAL_STATES and name not in tracked_names:
                    self._ignored_terminal.add(name)

            batches_snapshot = list(self._batches.items())

        # 3) Reconcile each open batch sequentially (single-writer, no lock held across Slack HTTP).
        for addr, batch in batches_snapshot:
            if t_mono < self._retry_after.get(addr, 0.0):
                continue

            snaps = [all_workers[n] for n in batch.worker_names if n in all_workers]
            if not snaps:
                with self._lock:
                    self._batches.pop(addr, None)
                continue

            all_terminal = all(s.state in _TERMINAL_STATES for s in snaps)

            # Never post a retroactive brand-new card for workers that already finished before
            # an in-progress card was ever shown (prevents flash clutter on sub-second workers).
            if batch.ts is None and all_terminal:
                with self._lock:
                    for s in snaps:
                        self._ignored_terminal.add(s.name)
                    self._batches.pop(addr, None)
                continue

            if batch.ts is None and (t_mono - batch.first_seen_mono) < self._min_show_delay_secs:
                continue

            progress, fallback_mrkdwn = build_worker_card_payload(snaps, now_ms=t_ms)
            sig = json.dumps(progress, sort_keys=True)
            cur_states = {s.name: s.state for s in snaps}
            urgent = (
                batch.ts is None
                or all_terminal
                or cur_states != batch.last_states
            )

            if sig == batch.last_sig and not all_terminal:
                continue
            if not urgent and (t_mono - batch.last_sent_mono) < self._min_update_interval_secs:
                continue

            try:
                ok, posted_new = self._post_or_update(batch, progress, fallback_mrkdwn)
                if ok:
                    batch.last_sig = sig
                    batch.last_sent_mono = t_mono
                    batch.last_states = cur_states
                    self._retry_after.pop(addr, None)
                    if posted_new and self._on_card_posted is not None:
                        try:
                            self._on_card_posted(addr)
                        except Exception:
                            pass
                    if all_terminal:
                        with self._lock:
                            for s in snaps:
                                self._ignored_terminal.add(s.name)
                            self._batches.pop(addr, None)
            except ValueError as exc:
                self._log_throttled(f"addr:{addr}", f"slack worker cards: invalid addr {addr!r}: {exc}", t_mono)
                with self._lock:
                    for s in snaps:
                        self._ignored_terminal.add(s.name)
                    self._batches.pop(addr, None)
            except SlackApiError as exc:
                if exc.code in _DISABLE_ERRORS:
                    self.disabled = True
                    print(f"slack worker cards: disabled ({exc})", file=sys.stderr, flush=True)
                    return
                if exc.code in _DROP_BATCH_ERRORS:
                    self._log_throttled(f"drop:{addr}", f"slack worker cards: dropping {addr}: {exc}", t_mono)
                    with self._lock:
                        for s in snaps:
                            self._ignored_terminal.add(s.name)
                        self._batches.pop(addr, None)
                else:
                    self._retry_after[addr] = t_mono + ERROR_BACKOFF_SECS
                    self._log_throttled(f"err:{addr}", f"slack worker cards: update failed on {addr}: {exc}", t_mono)
            except Exception as exc:
                self._retry_after[addr] = t_mono + ERROR_BACKOFF_SECS
                self._log_throttled(f"err:{addr}", f"slack worker cards: update failed on {addr}: {exc}", t_mono)
