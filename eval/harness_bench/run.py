#!/usr/bin/env python3
"""Head-to-head coding & agentic eval benchmark runner (`eval/harness_bench/run.py`).

Eval-engineering features:
  - 61 deterministic, outcome-based tasks split into `dev` and untouched `holdout` suites (including `production_frustration` and `resilience`)
  - $0 `--self-check` proving every unsolved workspace fails cleanly before any model runs
  - Multi-trial `--rounds K` reporting `pass@k`, `pass^k` (all-pass reliability), and median latency/tokens
  - Arm-order counterbalancing (alternates arm order on even rounds to cancel route/cache bias)
  - Optional `--concurrency N` with isolated per-worker SSE logging proxies for fast iteration
  - Automatic process-group/workspace teardown and failure-trace capture
"""

from __future__ import annotations

import argparse
import concurrent.futures
import json
import shutil
import statistics
import subprocess
import sys
import tempfile
import threading
from pathlib import Path
from typing import Any

# Support running both as `python3 -m eval.harness_bench.run` and `python3 eval/harness_bench/run.py`
if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
    from harness_bench import BenchTask  # type: ignore
    from harness_bench.proxy import (  # type: ignore
        LoggingApiProxy,
        load_provider_credentials,
        summarize_calls,
    )
    from harness_bench.runners import (  # type: ignore
        DEFAULT_KRILL_BIN,
        DEFAULT_FREEHAND_SRC,
        run_krill,
        run_freehand,
        run_openclaw,
    )
    from harness_bench.tasks_agentic import AGENTIC_TASKS  # type: ignore
    from harness_bench.tasks_coding import CODING_TASKS  # type: ignore
    from harness_bench.tasks_ecosystem import ECOSYSTEM_TASKS  # type: ignore
    from harness_bench.tasks_frustration import FRUSTRATION_TASKS  # type: ignore
    from harness_bench.tasks_hard import HARD_TASKS  # type: ignore
    from harness_bench.tasks_holdout import HOLDOUT_TASKS  # type: ignore
    from harness_bench.tasks_multimodal import MULTIMODAL_TASKS  # type: ignore
    from harness_bench.tasks_multitask import MULTITASK_TASKS  # type: ignore
    from harness_bench.tasks_realtime import REALTIME_TASKS  # type: ignore
    from harness_bench.tasks_resilience import RESILIENCE_TASKS  # type: ignore
    from harness_bench.tasks_workers import WORKER_TASKS  # type: ignore
else:
    from . import BenchTask
    from .proxy import (
        LoggingApiProxy,
        load_provider_credentials,
        summarize_calls,
    )
    from .runners import DEFAULT_KRILL_BIN, DEFAULT_FREEHAND_SRC, run_krill, run_freehand, run_openclaw
    from .tasks_agentic import AGENTIC_TASKS
    from .tasks_coding import CODING_TASKS
    from .tasks_ecosystem import ECOSYSTEM_TASKS
    from .tasks_frustration import FRUSTRATION_TASKS
    from .tasks_hard import HARD_TASKS
    from .tasks_holdout import HOLDOUT_TASKS
    from .tasks_multimodal import MULTIMODAL_TASKS
    from .tasks_multitask import MULTITASK_TASKS
    from .tasks_realtime import REALTIME_TASKS
    from .tasks_resilience import RESILIENCE_TASKS
    from .tasks_workers import WORKER_TASKS

ALL_TASKS: list[BenchTask] = (
    CODING_TASKS
    + AGENTIC_TASKS
    + ECOSYSTEM_TASKS
    + MULTITASK_TASKS
    + HOLDOUT_TASKS
    + HARD_TASKS
    + WORKER_TASKS
    + MULTIMODAL_TASKS
    + REALTIME_TASKS
    + FRUSTRATION_TASKS
    + RESILIENCE_TASKS
)
TASK_BY_ID: dict[str, BenchTask] = {t.id: t for t in ALL_TASKS}

MODEL_ALIASES: dict[str, tuple[str, str]] = {
    "kimi": ("fireworks", "accounts/fireworks/routers/kimi-k3p1-pro-ultrafast"),
    "kimi-direct": ("moonshotai", "kimi-k3"),
    "deepseek": ("fireworks", "accounts/fireworks/routers/deepseek-v4p1-flash-1017-ultrafast"),
    "deepseek-direct": ("deepseek", "deepseek-reasoner"),
    "deepseek-reasoner": ("deepseek", "deepseek-reasoner"),
    "deepseek-chat": ("deepseek", "deepseek-chat"),
    "glm": ("zai-coding", "glm-5.4"),
    "glm-5.4": ("zai-coding", "glm-5.4"),
    "glm-direct": ("zai", "glm-5.4"),
    "mimo": ("xiaomi", "mimo-v2.6-flash"),
    "mimo-pro": ("xiaomi", "mimo-v2.6-pro"),
    "grok": ("xai", "grok-4.7"),
}


def resolve_model_spec(m_alias: str) -> tuple[str, str, str]:
    """Return `(model_id, api_key, upstream_base)` for the given model alias or raw model ID."""
    if m_alias in MODEL_ALIASES:
        provider, model_id = MODEL_ALIASES[m_alias]
    elif m_alias.lower().startswith("glm-"):
        provider, model_id = "zai-coding", m_alias
    elif m_alias.lower().startswith("deepseek-"):
        provider, model_id = "deepseek", m_alias
    else:
        provider, model_id = "fireworks", m_alias
    api_key, upstream_base = load_provider_credentials(provider)
    return model_id, api_key, upstream_base


def rubric_score(checks: dict[str, bool]) -> float:
    if not checks:
        return 0.0
    return sum(1 for v in checks.values() if v) / len(checks)


def _cleanup_workspace_artifacts(ws: Path) -> None:
    """Reap any detached stray subprocesses referencing `ws` and remove sibling temp metadata."""
    try:
        subprocess.run(["pkill", "-KILL", "-f", str(ws)], capture_output=True, timeout=3, check=False)
    except Exception:
        pass
    shutil.rmtree(ws, ignore_errors=True)
    for extra in (
        ws.parent / f".turn_timings_{ws.name}.json",
        ws.parent / f".cancel_meta_{ws.name}.json",
        ws.parent / f".worker_meta_{ws.name}.json",
        ws.parent / f".mcp_srv_{ws.name}",
        ws.parent / f".rt_board_data_{ws.name}",
        ws.parent / f".rt_board_daemon_{ws.name}.py",
        ws.parent / f".rt_vb_srv_{ws.name}",
        ws.parent / f".rt_vb_daemon_{ws.name}.py",
    ):
        if extra.is_dir():
            shutil.rmtree(extra, ignore_errors=True)
        elif extra.is_file():
            extra.unlink(missing_ok=True)


def run_self_check(tasks: list[BenchTask]) -> int:
    """Verify every task's initial unsolved workspace fails verification cleanly (0 crashes)."""
    bad = 0
    for task in tasks:
        ws = Path(tempfile.mkdtemp(prefix=f"sc_{task.id}_"))
        try:
            prompts, verifier = task.setup(ws)
            passed, checks, detail = verifier(ws, [""] * len(prompts))
            status = "FAIL-UNEXPECTED-PASS" if passed else "OK (unsolved fails as expected)"
            if passed:
                bad += 1
            print(
                f"[{task.split:7s}|{task.category:20s}] {task.id:42s} turns={len(prompts)} -> {status} | {detail[:55]}"
            )
        except Exception as exc:
            bad += 1
            print(f"[{task.split:7s}|{task.category:20s}] {task.id:42s} -> CRASH: {exc}")
        finally:
            _cleanup_workspace_artifacts(ws)
    print(f"\nSelf-check complete: {len(tasks) - bad}/{len(tasks)} tasks healthy.")
    return 1 if bad else 0


def aggregate_arm(records: list[dict[str, Any]]) -> dict[str, Any]:
    n = len(records)
    if n == 0:
        return {}
    passed = sum(1 for r in records if r["passed"])
    rubric = 100.0 * sum(r["rubric_score"] for r in records) / n
    wall = sum(r["wall_ms"] for r in records) / n / 1000.0
    med_wall = statistics.median(r["wall_ms"] for r in records) / 1000.0
    api = sum(r["api_ms"] for r in records) / n / 1000.0
    calls = sum(r["api_calls"] for r in records) / n
    tools = sum(r["tool_calls"] for r in records) / n
    pt = sum(r["prompt_tokens"] for r in records)
    cached = sum(r["cached_tokens"] for r in records)
    uncached = sum(r["uncached_input_tokens"] for r in records)
    out = sum(r["completion_tokens"] for r in records)
    eff50 = sum(r["eff_cost_50_3"] for r in records) / n
    eff80 = sum(r["eff_cost_80_4"] for r in records) / n

    # Multi-trial pass@k (at least 1 trial passed) & pass^k (ALL trials passed) across unique tasks
    by_task: dict[str, list[bool]] = {}
    for r in records:
        by_task.setdefault(r["task"], []).append(bool(r["passed"]))
    n_tasks = len(by_task)
    pass_at_k = sum(1 for vs in by_task.values() if any(vs))
    pass_pow_k = sum(1 for vs in by_task.values() if all(vs))
    max_k = max((len(vs) for vs in by_task.values()), default=1)

    return {
        "n": n,
        "n_tasks": n_tasks,
        "k": max_k,
        "passed": passed,
        "pass_pct": round(100.0 * passed / n, 1),
        "pass_at_k": pass_at_k,
        "pass_pow_k": pass_pow_k,
        "rubric_pct": round(rubric, 1),
        "wall_s": round(wall, 2),
        "med_wall_s": round(med_wall, 2),
        "api_s": round(api, 2),
        "calls": round(calls, 2),
        "tools": round(tools, 2),
        "prompt_tokens": round(pt / n),
        "uncached_tokens": round(uncached / n),
        "cache_pct": round(100.0 * cached / pt, 1) if pt else 0.0,
        "output_tokens": round(out / n),
        "eff50": round(eff50),
        "eff80": round(eff80),
    }


def print_scorecard(records: list[dict[str, Any]]) -> None:
    models = list(dict.fromkeys(r["model"] for r in records))
    arms = list(dict.fromkeys(r["arm"] for r in records))
    categories = list(dict.fromkeys(r["category"] for r in records))
    task_ids = list(dict.fromkeys(r["task"] for r in records))

    for m in models:
        print(f"\n==================== SCORECARD: {m.upper()} ====================")
        print(
            f"{'Arm':14s} {'Pass':>12s} {'Rubric':>7s} {'Wall':>7s} {'MedW':>6s} {'Calls':>6s} "
            f"{'InTok':>7s} {'Uncach':>7s} {'Cache':>6s} {'Out':>6s} {'Eff50':>7s} {'Eff80':>7s}"
        )
        for arm in arms:
            rows = [r for r in records if r["model"] == m and r["arm"] == arm]
            a = aggregate_arm(rows)
            if not a:
                continue
            print(
                f"{arm:14s} {a['passed']:2d}/{a['n']:<2d} ({a['pass_pct']:4.0f}%) "
                f"{a['rubric_pct']:5.1f}% {a['wall_s']:6.2f}s {a['med_wall_s']:5.1f}s {a['calls']:6.2f} "
                f"{a['prompt_tokens']:7d} {a['uncached_tokens']:7d} {a['cache_pct']:5.1f}% "
                f"{a['output_tokens']:6d} {a['eff50']:7d} {a['eff80']:7d}"
            )
            if a["k"] > 1:
                print(
                    f"  -> reliability (k={a['k']}): pass@k={a['pass_at_k']}/{a['n_tasks']} "
                    f"({100.0 * a['pass_at_k'] / a['n_tasks']:.1f}%), "
                    f"pass^k={a['pass_pow_k']}/{a['n_tasks']} ({100.0 * a['pass_pow_k'] / a['n_tasks']:.1f}%)"
                )

        print("\nBy Category:")
        for cat in categories:
            parts = []
            for arm in arms:
                rows = [r for r in records if r["model"] == m and r["arm"] == arm and r["category"] == cat]
                a = aggregate_arm(rows)
                if a:
                    parts.append(f"{arm}={a['passed']}/{a['n']}({a['rubric_pct']:.0f}%,{a['wall_s']:.1f}s)")
            print(f"  {cat:22s}: " + " | ".join(parts))

        print("\nFull Per-Task Breakdown (all tasks):")
        for tid in task_ids:
            parts = []
            for arm in arms:
                rows = [r for r in records if r["model"] == m and r["arm"] == arm and r["task"] == tid]
                if not rows:
                    continue
                p_cnt = sum(1 for r in rows if r["passed"])
                rub = 100.0 * sum(r["rubric_score"] for r in rows) / len(rows)
                wall = sum(r["wall_ms"] for r in rows) / len(rows) / 1000.0
                calls = sum(r["api_calls"] for r in rows) / len(rows)
                tok = sum(r["prompt_tokens"] for r in rows) / len(rows)
                mark = "PASS" if p_cnt == len(rows) else f"FAIL({p_cnt}/{len(rows)})"
                extra = ""
                if p_cnt < len(rows):
                    fails = [r["detail"] for r in rows if not r["passed"]]
                    extra = f" [{fails[0][:38]}]"
                parts.append(f"{arm}:{mark} {rub:3.0f}% {wall:4.1f}s {calls:4.1f}c {tok:6.0f}in{extra}")
            print(f"  {tid:42s} | " + " || ".join(parts))


def _run_task_pair(
    api_key: str,
    upstream_base: str,
    rnd: int,
    m_alias: str,
    model_id: str,
    task: BenchTask,
    arm_order: list[str],
    krill_bin: Path,
    fh_src: Path,
    print_lock: threading.Lock,
) -> list[dict[str, Any]]:
    """Run all arms for one (round, model, task) back-to-back through a dedicated isolated proxy."""
    proxy = LoggingApiProxy(api_key, upstream_base=upstream_base)
    out_records: list[dict[str, Any]] = []
    try:
        for arm in arm_order:
            ws = Path(tempfile.mkdtemp(prefix=f"hb_{task.id}_"))
            try:
                prompts, verifier = task.setup(ws)
                h_cfg = task.harness_env(ws) if task.harness_env else None
                proxy.reset()
                if arm == "krill":
                    replies, wall_ms, run_err = run_krill(
                        proxy.url,
                        model_id,
                        ws,
                        prompts,
                        krill_bin=krill_bin,
                        timeout_s=task.timeout_s,
                        max_steps=task.max_steps,
                        harness_cfg=h_cfg,
                        interrupt_spec=task.interrupt_spec,
                    )
                elif arm == "freehand":
                    replies, wall_ms, run_err = run_freehand(
                        proxy.url,
                        model_id,
                        ws,
                        prompts,
                        freehand_src=fh_src,
                        timeout_s=task.timeout_s,
                        max_steps=task.max_steps,
                        harness_cfg=h_cfg,
                        interrupt_spec=task.interrupt_spec,
                    )
                elif arm == "openclaw":
                    replies, wall_ms, run_err = run_openclaw(
                        proxy.url,
                        model_id,
                        ws,
                        prompts,
                        timeout_s=task.timeout_s,
                        harness_cfg=h_cfg,
                        interrupt_spec=task.interrupt_spec,
                    )
                else:
                    raise ValueError(f"Unknown arm: {arm}")

                calls = proxy.snapshot()
                passed, checks, detail = verifier(ws, replies)
                if run_err:
                    passed = False
                    detail = f"run_err={run_err} | {detail}"
                rscore = rubric_score(checks) if not run_err else 0.0
                stats = summarize_calls(calls, wall_ms)
                wmeta_path = ws.parent / f".worker_meta_{ws.name}.json"
                wmeta = {}
                if wmeta_path.is_file():
                    try:
                        wmeta = json.loads(wmeta_path.read_text(encoding="utf-8"))
                    except Exception:
                        pass
                rec: dict[str, Any] = {
                    "round": rnd,
                    "model": m_alias,
                    "task": task.id,
                    "split": task.split,
                    "category": task.category,
                    "arm": arm,
                    "passed": passed,
                    "rubric_score": round(rscore, 4),
                    "checks": checks,
                    "detail": detail,
                    "workers_used": wmeta.get("workers", []),
                    **stats,
                }
                if not passed:
                    rec["failure_tool_trace"] = [
                        {"step": idx + 1, "tools": c["tools"], "err": c["error"]}
                        for idx, c in enumerate(calls)
                    ]
                    rec["failure_replies"] = [r[:500] for r in replies]
                out_records.append(rec)
                mark = "PASS" if passed else "FAIL"
                with print_lock:
                    print(
                        f"[r{rnd} {m_alias:8s} {task.id:40s} {arm:8s}] {mark} "
                        f"rub={100*rscore:3.0f}% wall={stats['wall_ms']:6.0f}ms "
                        f"calls={stats['api_calls']:2d} in={stats['prompt_tokens']:6d} "
                        f"cache={stats['cache_hit_pct']:4.1f}% out={stats['completion_tokens']:4d} "
                        f"| {detail[:50]}",
                        flush=True,
                    )
            finally:
                _cleanup_workspace_artifacts(ws)
    finally:
        proxy.stop()
    return out_records


def main() -> int:
    ap = argparse.ArgumentParser(description="Harness-agnostic coding & agentic eval benchmark")
    ap.add_argument("--self-check", action="store_true", help="Run $0 verifier sanity check on selected tasks")
    ap.add_argument(
        "--models",
        default="deepseek-direct",
        help="Comma-separated model aliases (deepseek-direct,deepseek,kimi,kimi-direct,glm,mimo,grok) or full IDs",
    )
    ap.add_argument("--arms", default="krill,freehand", help="Comma-separated arms: krill,freehand,openclaw")
    ap.add_argument("--split", choices=["all", "dev", "holdout"], default="all", help="Task split filter")
    ap.add_argument("--tasks", default="", help="Comma-separated task IDs (overrides --split)")
    ap.add_argument("--categories", default="", help="Filter by category")
    ap.add_argument("--rounds", type=int, default=1, help="Number of rounds per task (alternates arm order)")
    ap.add_argument("--concurrency", type=int, default=1, help="Parallel task pairs (isolated proxy per worker)")
    ap.add_argument("--krill-bin", default=str(DEFAULT_KRILL_BIN))
    ap.add_argument("--freehand-src", default=str(DEFAULT_FREEHAND_SRC))
    ap.add_argument("--out", default="", help="Write full JSON results to this path")
    ap.add_argument("--compare", nargs=2, metavar=("BASE", "CAND"), help="Print scorecards for two saved JSON runs")
    args = ap.parse_args()

    if args.compare:
        for label, path in [("BASELINE", args.compare[0]), ("CANDIDATE", args.compare[1])]:
            print(f"\n### {label}: {path}")
            print_scorecard(json.loads(Path(path).read_text(encoding="utf-8")))
        return 0

    selected = list(ALL_TASKS)
    if args.tasks:
        wanted = [t.strip() for t in args.tasks.split(",") if t.strip()]
        selected = [TASK_BY_ID[t] for t in wanted]
    else:
        if args.split != "all":
            selected = [t for t in selected if t.split == args.split]
        if args.categories:
            cats = {c.strip() for c in args.categories.split(",") if c.strip()}
            selected = [t for t in selected if t.category in cats]

    if args.self_check:
        return run_self_check(selected)

    models = [m.strip() for m in args.models.split(",") if m.strip()]
    arms = [a.strip() for a in args.arms.split(",") if a.strip()]
    krill_bin = Path(args.krill_bin)
    fh_src = Path(args.freehand_src)
    model_specs = {m: resolve_model_spec(m) for m in models}
    print_lock = threading.Lock()

    jobs: list[tuple[int, str, str, BenchTask, list[str]]] = []
    for rnd in range(1, args.rounds + 1):
        # Counterbalance arm order across odd/even rounds to cancel route/cache-order bias.
        arm_order = list(arms) if (rnd % 2 == 1) else list(reversed(arms))
        for m_alias in models:
            model_id = model_specs[m_alias][0]
            for task in selected:
                jobs.append((rnd, m_alias, model_id, task, arm_order))

    records: list[dict[str, Any]] = []
    if args.concurrency <= 1:
        for rnd, m_alias, model_id, task, arm_order in jobs:
            _, api_key, upstream_base = model_specs[m_alias]
            records.extend(
                _run_task_pair(
                    api_key, upstream_base, rnd, m_alias, model_id, task, arm_order, krill_bin, fh_src, print_lock
                )
            )
    else:
        ordered: list[list[dict[str, Any]] | None] = [None] * len(jobs)
        with concurrent.futures.ThreadPoolExecutor(max_workers=args.concurrency) as pool:
            futs = {
                pool.submit(
                    _run_task_pair,
                    model_specs[m_alias][1],
                    model_specs[m_alias][2],
                    rnd,
                    m_alias,
                    model_id,
                    task,
                    arm_order,
                    krill_bin,
                    fh_src,
                    print_lock,
                ): idx
                for idx, (rnd, m_alias, model_id, task, arm_order) in enumerate(jobs)
            }
            for fut in concurrent.futures.as_completed(futs):
                ordered[futs[fut]] = fut.result()
        for chunk in ordered:
            if chunk:
                records.extend(chunk)

    print_scorecard(records)
    if args.out:
        Path(args.out).write_text(json.dumps(records, indent=2), encoding="utf-8")
        print(f"\nSaved full results to {args.out}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
