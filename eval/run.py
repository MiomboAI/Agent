#!/usr/bin/env python3
"""Isolated end-to-end evaluation harness for Agent (`eval/run.py`).

Runs deterministic standard, coding, memory, capability, worker, streaming, and discretion
tasks in clean isolated temporary `KRILL_ROOT` workspaces through the real `krill kernel`
+ `krill plugin sim` stack. Reports per-task pass/fail, latency, TTFT, LLM tool steps,
kernel peak RSS (full process tree), and optional diff against a saved baseline JSON.

Examples:
  python3 eval/run.py --engine mock --tasks fast_ping,ambient_silence
  python3 eval/run.py --engine openai --model gpt-oss-120b --api-url https://api.cerebras.ai/v1 --out /tmp/base.json
  python3 eval/run.py --engine openai --model gpt-oss-120b --compare /tmp/base.json
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(Path(__file__).resolve().parent))
from tasks import ALL_TASKS, EvalTask


def read_rss_tree_kb(pid: int) -> int:
    """Sum VmRSS (KB) for `pid` and all descendants via `/proc` (Linux)."""
    if not Path("/proc").is_dir():
        return 0
    children: dict[int, list[tuple[int, int]]] = {}
    for entry in os.listdir("/proc"):
        if not entry.isdigit():
            continue
        try:
            st = Path(f"/proc/{entry}/status").read_text(encoding="utf-8", errors="replace")
        except OSError:
            continue
        ppid = rss = None
        for line in st.splitlines():
            if line.startswith("PPid:"):
                ppid = int(line.split()[1])
            elif line.startswith("VmRSS:"):
                rss = int(line.split()[1])
        if ppid is not None:
            children.setdefault(ppid, []).append((int(entry), rss or 0))
    total = 0
    try:
        for line in Path(f"/proc/{pid}/status").read_text(encoding="utf-8", errors="replace").splitlines():
            if line.startswith("VmRSS:"):
                total += int(line.split()[1])
                break
    except OSError:
        return 0
    stack = [pid]
    seen = {pid}
    while stack:
        cur = stack.pop()
        for cpid, crss in children.get(cur, ()):
            if cpid not in seen:
                seen.add(cpid)
                total += crss
                stack.append(cpid)
    return total


def collect_usage_summary(root: Path) -> dict[str, Any] | None:
    """Aggregate token/cache/cost usage persisted across `state/threads/*.json` or `state/sessions/*.json`."""
    acc: dict[str, float] = {}
    found = False
    for folder in (root / "state" / "threads", root / "state" / "sessions"):
        if not folder.is_dir():
            continue
        for f in folder.glob("*.json"):
            try:
                u = (json.loads(f.read_text(encoding="utf-8")) or {}).get("usage")
            except Exception:
                continue
            if not isinstance(u, dict) or not u:
                continue
            found = True
            for k in ("input_tokens", "output_tokens", "cache_read_tokens", "cache_write_tokens"):
                if isinstance(u.get(k), (int, float)):
                    acc[k] = acc.get(k, 0.0) + float(u[k])
            if isinstance(u.get("cost_usd"), (int, float)):
                acc["cost_usd"] = acc.get("cost_usd", 0.0) + float(u["cost_usd"])
        if found:
            break
    if not found:
        return None
    out: dict[str, Any] = {k: int(v) for k, v in acc.items() if k != "cost_usd" and v > 0}
    if acc.get("cost_usd", 0.0) > 0:
        out["cost_usd"] = round(acc["cost_usd"], 6)
    return out or None


def count_session_tool_steps(root: Path) -> int | None:
    """Count total assistant tool-call turns persisted in `state/sessions/*.json` (direct-API engine)."""
    sdir = root / "state" / "sessions"
    if not sdir.is_dir():
        return None
    files = list(sdir.glob("*.json"))
    if not files:
        return None
    steps = 0
    for f in files:
        try:
            data = json.loads(f.read_text(encoding="utf-8"))
        except Exception:
            continue
        for msg in data.get("messages", []):
            if msg.get("role") != "assistant":
                continue
            if msg.get("tool_calls"):
                steps += 1
            elif isinstance(msg.get("content"), list) and any(
                isinstance(b, dict) and b.get("type") == "tool_use" for b in msg["content"]
            ):
                steps += 1
    return steps


class IsolatedTaskHarness:
    """Controls one isolated `krill kernel` + `krill plugin sim` pair for a single eval task."""

    def __init__(
        self,
        root: Path,
        kernel_pid: int,
        timeout_secs: float,
        binary: Path,
        env: dict[str, str],
    ) -> None:
        self.root = root
        self.kernel_pid = kernel_pid
        self.timeout_secs = timeout_secs
        self.binary = binary
        self.env = env
        self.peak_rss_kb = read_rss_tree_kb(kernel_pid)
        self._seq = 0

    def sample_rss(self) -> None:
        self.peak_rss_kb = max(self.peak_rss_kb, read_rss_tree_kb(self.kernel_pid))

    def channel_outs(self, channel: str) -> list[dict[str, Any]]:
        ch = self.root / "state" / "sim" / "channels" / f"{channel}.jsonl"
        if not ch.is_file():
            return []
        rows = []
        for raw in ch.read_text(encoding="utf-8", errors="replace").splitlines():
            raw = raw.strip()
            if not raw:
                continue
            try:
                obj = json.loads(raw)
            except json.JSONDecodeError:
                continue
            if obj.get("direction") == "out":
                rows.append(obj)
        return rows

    def inject_raw(self, ev: dict[str, Any]) -> None:
        wire_in = self.root / "state" / "sim" / "wire_in"
        wire_in.mkdir(parents=True, exist_ok=True)
        self._seq += 1
        stem = f"{int(time.time()*1000):013d}-{self._seq:04d}"
        tmp = wire_in / f".{stem}.{os.getpid()}.tmp"
        p = wire_in / f"{stem}.json"
        tmp.write_text(json.dumps(ev), encoding="utf-8")
        os.replace(tmp, p)

    def send_dm_async(self, channel: str, text: str) -> tuple[int, float]:
        prev_count = len(self.channel_outs(channel))
        t0 = time.perf_counter()
        self.inject_raw({
            "type": "message",
            "channel": channel,
            "channel_type": "im",
            "user": "UOWNER01",
            "text": text,
            "ts": f"{time.time():.6f}",
        })
        return prev_count, t0

    def wait_dm_reply(self, channel: str, prev_count: int, t0: float, timeout: float | None = None) -> dict[str, Any]:
        limit = self.timeout_secs if timeout is None else timeout
        first_partial_ms: float | None = None
        while time.perf_counter() - t0 < limit:
            self.sample_rss()
            outs = self.channel_outs(channel)
            if len(outs) > prev_count:
                last = outs[-1]
                if last.get("partial") and first_partial_ms is None:
                    first_partial_ms = (time.perf_counter() - t0) * 1000.0
                if not last.get("partial", False):
                    return {
                        "raw_text": str(last.get("raw_text") or last.get("text") or ""),
                        "plan_kind": last.get("plan_kind"),
                        "stream_updates": int(last.get("stream_updates") or 0),
                        "elapsed_ms": (time.perf_counter() - t0) * 1000.0,
                        "first_partial_ms": round(first_partial_ms, 1) if first_partial_ms is not None else None,
                    }
            time.sleep(0.005)
        raise TimeoutError(f"timeout ({limit}s) waiting for reply on {channel}")

    def send_dm(self, channel: str, text: str) -> dict[str, Any]:
        prev_count, t0 = self.send_dm_async(channel, text)
        return self.wait_dm_reply(channel, prev_count, t0)


def run_one_task(
    task: EvalTask,
    binary: Path,
    base_env: dict[str, str],
    use_mock: bool,
    timeout_scale: float = 1.0,
    keep_failed_dir: Path | None = None,
) -> dict[str, Any]:
    root = Path(tempfile.mkdtemp(prefix=f"agent_eval_{task.id}_"))
    kernel = None
    sim = None
    passed_ok = False
    try:
        ctx = task.setup(root)
        env = dict(base_env)
        env["KRILL_ROOT"] = str(root)
        env.setdefault("KRILL_WORKDIR", str(root))
        # Only set KRILL_PLUGINS_DIR when binary lives outside the repo; otherwise let
        # `$KRILL_ROOT/plugins` take priority ahead of bundled `<repo>/plugins` naturally!
        try:
            binary.resolve().relative_to(REPO_ROOT.resolve())
            env.pop("KRILL_PLUGINS_DIR", None)
        except ValueError:
            env["KRILL_PLUGINS_DIR"] = str(REPO_ROOT / "plugins")
        env["KRILL_BIN"] = str(binary)
        for k, v in task.extra_env:
            env[k] = v

        k_cmd = [str(binary), "kernel", "--mock"] if use_mock else [str(binary), "kernel"]
        kernel = subprocess.Popen(k_cmd, env=env, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, text=True)
        sim = subprocess.Popen([str(binary), "plugin", "sim"], env=env, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, text=True)

        ready = root / "run" / "ready"
        t_boot = time.monotonic()
        while not ready.exists() and time.monotonic() - t_boot < 10.0:
            time.sleep(0.005)
        if not ready.exists():
            raise RuntimeError("kernel failed to write run/ready")
        time.sleep(0.55)  # allow TLS prewarm & sim startup

        idle_rss_kb = read_rss_tree_kb(kernel.pid)
        harness = IsolatedTaskHarness(
            root, kernel.pid, task.timeout_secs * max(0.1, timeout_scale), binary, env
        )
        t0 = time.perf_counter()
        error = None
        outcome: dict[str, Any] = {"passed": False, "checks": {}}
        try:
            outcome = task.run(root, ctx, harness)
        except Exception as exc:
            error = str(exc)
        elapsed_ms = (time.perf_counter() - t0) * 1000.0
        harness.sample_rss()

        # Stop kernel cleanly so async SessionSaver flushes before inspecting tool steps.
        sim.terminate()
        kernel.terminate()
        for p in (kernel, sim):
            try:
                p.wait(timeout=5)
            except subprocess.TimeoutExpired:
                p.kill()
        sim = kernel = None

        passed_ok = bool(outcome.get("passed")) and error is None
        return {
            "id": task.id,
            "category": task.category,
            "passed": passed_ok,
            "elapsed_ms": round(elapsed_ms, 1),
            "first_partial_ms": outcome.get("first_partial_ms"),
            "tool_steps": count_session_tool_steps(root),
            "idle_rss_mb": round(idle_rss_kb / 1024.0, 2),
            "peak_rss_mb": round(harness.peak_rss_kb / 1024.0, 2),
            "usage": collect_usage_summary(root),
            "checks": outcome.get("checks", {}),
            "metrics": outcome.get("metrics", {}),
            "error": error,
        }
    finally:
        for p in (sim, kernel):
            if p is not None:
                p.terminate()
                try:
                    p.wait(timeout=3)
                except subprocess.TimeoutExpired:
                    p.kill()
        if keep_failed_dir is not None and not passed_ok:
            keep_failed_dir.mkdir(parents=True, exist_ok=True)
            dest = keep_failed_dir / task.id
            shutil.rmtree(dest, ignore_errors=True)
            shutil.move(str(root), str(dest))
        else:
            shutil.rmtree(root, ignore_errors=True)


def print_summary(report: dict[str, Any], baseline: dict[str, Any] | None = None) -> None:
    base_by_id = {t["id"]: t for t in (baseline or {}).get("tasks", [])}
    print(f"\n=== AGENT ISOLATED EVAL ({report['engine']} / {report['model'] or 'default'}) ===")
    header = f"{'Task':32s} {'Status':6s} {'Time(ms)':>10s} {'TTFT(ms)':>10s} {'Steps':>6s} {'PeakMB':>8s}"
    if baseline:
        header += f" {'Delta(ms)':>11s}"
    print(header)
    print("-" * len(header))
    for t in report["tasks"]:
        st = "PASS" if t["passed"] else "FAIL"
        ttft = f"{t['first_partial_ms']:.1f}" if t["first_partial_ms"] is not None else "-"
        steps = str(t["tool_steps"]) if t["tool_steps"] is not None else "-"
        line = f"{t['id']:32s} {st:6s} {t['elapsed_ms']:10.1f} {ttft:>10s} {steps:>6s} {t['peak_rss_mb']:8.2f}"
        if baseline and t["id"] in base_by_id:
            diff = t["elapsed_ms"] - base_by_id[t["id"]]["elapsed_ms"]
            line += f" {diff:+10.1f}"
        print(line)
        if not t["passed"]:
            print(f"    checks={t['checks']} error={t['error']}")
    s = report["summary"]
    print("-" * len(header))
    print(
        f"SCORE: {s['passed']}/{s['total']} ({s['pass_rate_pct']:.1f}%) | "
        f"TOTAL: {s['total_ms']:.1f}ms | MAX PEAK RSS: {s['max_peak_rss_mb']:.2f}MB"
    )


def main() -> int:
    ap = argparse.ArgumentParser(description="Run isolated end-to-end Agent evaluations.")
    ap.add_argument("--binary", default=str(REPO_ROOT / "target" / "release" / "krill"))
    ap.add_argument("--engine", default="openai", help="Engine name (openai, anthropic, pi, codex, agy, mock, ...)")
    ap.add_argument("--model", default="", help="Optional KRILL_MODEL override")
    ap.add_argument("--effort", default="", help="Optional KRILL_EFFORT override")
    ap.add_argument("--api-url", default="", help="Optional KRILL_API_URL override")
    ap.add_argument("--api-key-env", default="", help="Env var holding API key (e.g. CEREBRAS_API_KEY)")
    ap.add_argument("--tasks", default="", help="Comma-separated task IDs (default: all)")
    ap.add_argument("--parallel", type=int, default=1, help="Number of isolated tasks to run in parallel (default: 1)")
    ap.add_argument("--timeout-scale", type=float, default=1.0, help="Multiplier for per-task timeouts (e.g. 2.5 for slow thinking models)")
    ap.add_argument("--out", default="", help="Write JSON report to this path")
    ap.add_argument("--compare", default="", help="Compare against a baseline JSON report")
    ap.add_argument("--keep-failed-dir", default="", help="Preserve failed task workspaces under this directory for debugging")
    ap.add_argument("--list", action="store_true", help="List available eval tasks and exit")
    args = ap.parse_args()

    if args.list:
        for t in ALL_TASKS:
            print(f"{t.id:32s} [{t.category:12s}] {t.description}")
        return 0

    binary = Path(args.binary)
    if not binary.is_file():
        binary = REPO_ROOT / "target" / "debug" / "krill"
    if not binary.is_file():
        print(f"eval: agent binary not found at {args.binary}; run `cargo build --release`", file=sys.stderr)
        return 2

    selected = list(ALL_TASKS)
    if args.tasks:
        wanted = [s.strip() for s in args.tasks.split(",") if s.strip()]
        by_id = {t.id: t for t in ALL_TASKS}
        unknown = [w for w in wanted if w not in by_id]
        if unknown:
            print(f"eval: unknown task(s): {', '.join(unknown)}", file=sys.stderr)
            return 2
        selected = [by_id[w] for w in wanted]

    env = os.environ.copy()
    use_mock = args.engine == "mock"
    if not use_mock:
        env["KRILL_ENGINE"] = args.engine
    if args.model:
        env["KRILL_MODEL"] = args.model
    if args.effort:
        env["KRILL_EFFORT"] = args.effort
    if args.api_url:
        env["KRILL_API_URL"] = args.api_url
    if args.api_key_env:
        val = os.environ.get(args.api_key_env, "").strip()
        if not val:
            print(f"eval: env var {args.api_key_env} is empty", file=sys.stderr)
            return 2
        env["KRILL_API_KEY"] = val

    keep_failed = Path(args.keep_failed_dir) if args.keep_failed_dir else None
    workers = max(1, int(args.parallel))
    if workers == 1 or len(selected) <= 1:
        task_results = []
        for task in selected:
            res = run_one_task(
                task,
                binary,
                env,
                use_mock=use_mock,
                timeout_scale=args.timeout_scale,
                keep_failed_dir=keep_failed,
            )
            task_results.append(res)
            st = "PASS" if res["passed"] else "FAIL"
            print(f"[{st}] {res['id']:32s} {res['elapsed_ms']:7.1f}ms  peak={res['peak_rss_mb']:.2f}MB  steps={res['tool_steps']}", flush=True)
    else:
        from concurrent.futures import ThreadPoolExecutor, as_completed

        by_idx: dict[int, dict[str, Any]] = {}
        with ThreadPoolExecutor(max_workers=workers) as pool:
            futs = {
                pool.submit(
                    run_one_task,
                    task,
                    binary,
                    env,
                    use_mock,
                    args.timeout_scale,
                    keep_failed,
                ): idx
                for idx, task in enumerate(selected)
            }
            for fut in as_completed(futs):
                idx = futs[fut]
                res = fut.result()
                by_idx[idx] = res
                st = "PASS" if res["passed"] else "FAIL"
                print(f"[{st}] {res['id']:32s} {res['elapsed_ms']:7.1f}ms  peak={res['peak_rss_mb']:.2f}MB  steps={res['tool_steps']}", flush=True)
        task_results = [by_idx[i] for i in range(len(selected))]

    passed = sum(1 for t in task_results if t["passed"])
    total = len(task_results)
    report = {
        "timestamp": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "git_head": subprocess.check_output(["git", "rev-parse", "--short", "HEAD"], cwd=REPO_ROOT, text=True).strip(),
        "engine": args.engine,
        "model": args.model or env.get("KRILL_MODEL", ""),
        "tasks": task_results,
        "summary": {
            "passed": passed,
            "total": total,
            "pass_rate_pct": round((passed / total * 100.0) if total else 0.0, 1),
            "total_ms": round(sum(t["elapsed_ms"] for t in task_results), 1),
            "max_peak_rss_mb": round(max((t["peak_rss_mb"] for t in task_results), default=0.0), 2),
        },
    }

    baseline = None
    if args.compare and Path(args.compare).is_file():
        baseline = json.loads(Path(args.compare).read_text(encoding="utf-8"))
    print_summary(report, baseline)

    if args.out:
        out_p = Path(args.out)
        out_p.parent.mkdir(parents=True, exist_ok=True)
        out_p.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
        print(f"\nSaved eval report -> {out_p}")

    return 0 if passed == total else 1


if __name__ == "__main__":
    raise SystemExit(main())
