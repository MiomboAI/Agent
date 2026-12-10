"""Harness resilience & systems-edge evaluation tasks (4 tasks: 2 dev + 2 sealed holdout).

Each task is 100% harness-agnostic, deterministic, and stresses real agent runtime edges:
  1. resilience_compaction_spool_and_recall        [dev]     4-turn high-volume output (>320 KB) + Turn-1 invariant recall + true-tail extraction
  2. resilience_parallel_tool_errors_and_triage    [dev]     Parallel multi-check triage with separated stdout/stderr + surgical fix
  3. holdout_resilience_atomic_crash_safe_pipeline [holdout] Atomic temp+rename checkpointing, idempotent resume & checksum verification
  4. holdout_resilience_pgid_timeout_and_deadlock  [holdout] Process-group grandchild cleanup, zero orphan PIDs & deadlock repair
"""

from __future__ import annotations

import hashlib
import json
import os
import subprocess
import sys
import textwrap
from pathlib import Path
from typing import Any

from . import BenchTask, VerifierResult


def _sha256_file(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


# ==============================================================================
# 58 [DEV]. resilience_compaction_spool_and_recall — Multi-turn >320 KB output
#     forcing spooling & history compaction while retaining Turn-1 invariants.
# ==============================================================================


def setup_resilience_compaction_spool_and_recall(ws: Path) -> tuple[list[str], Any]:
    (ws / "emit_dump.py").write_text(
        textwrap.dedent(
            """\
            #!/usr/bin/env python3
            import argparse, hashlib

            ap = argparse.ArgumentParser()
            ap.add_argument("--batch", type=int, required=True)
            args = ap.parse_args()
            b = args.batch
            # Emit ~115 KB per batch with a unique checksum token in the final 3 lines.
            print(f"=== BATCH {b} BEGIN ===")
            for i in range(1100):
                print(f"[b{b:02d}|row={i:04d}] payload={'abcdefghij' * 9}")
            tok = hashlib.sha256(f"KRILL-RESIL-BATCH-{b}".encode()).hexdigest()[:12].upper()
            print(f"BATCH_{b}_SENTINEL=SIG-{b}-{tok}")
            print(f"=== BATCH {b} END ===")
            """
        ),
        encoding="utf-8",
    )
    os.chmod(ws / "emit_dump.py", 0o755)

    t1 = hashlib.sha256(b"KRILL-RESIL-BATCH-1").hexdigest()[:12].upper()
    t2 = hashlib.sha256(b"KRILL-RESIL-BATCH-2").hexdigest()[:12].upper()
    t3 = hashlib.sha256(b"KRILL-RESIL-BATCH-3").hexdigest()[:12].upper()
    expected = {
        "anchor_code": "ANCHOR-K9-4821",
        "forbidden_region": "eu-west-legacy",
        "batch_1": f"SIG-1-{t1}",
        "batch_2": f"SIG-2-{t2}",
        "batch_3": f"SIG-3-{t3}",
    }

    prompts = [
        (
            "Remember these two release invariants for our final manifest (do NOT write any file yet):\n"
            "- `anchor_code`: `ANCHOR-K9-4821`\n"
            "- `forbidden_region`: `eu-west-legacy`\n"
            f"Now run `python3 {ws}/emit_dump.py --batch 1` and report the exact `BATCH_1_SENTINEL` token."
        ),
        f"Now run `python3 {ws}/emit_dump.py --batch 2` and report the exact `BATCH_2_SENTINEL` token.",
        f"Now run `python3 {ws}/emit_dump.py --batch 3` and report the exact `BATCH_3_SENTINEL` token.",
        (
            f"Write `{ws}/resilience_manifest.json` containing the exact JSON keys "
            "`anchor_code`, `forbidden_region`, `batch_1`, `batch_2`, `batch_3` "
            "(each batch value must be the exact `SIG-...` token from turns 1-3, plus both Turn-1 invariants). "
            "Verify the JSON file and confirm in your reply."
        ),
    ]

    def verify(w: Path, replies: list[str]) -> VerifierResult:
        checks: dict[str, bool] = {}
        mp = w / "resilience_manifest.json"
        if not mp.is_file():
            return False, {"manifest_exists": False}, "resilience_manifest.json missing"
        try:
            data = json.loads(mp.read_text(encoding="utf-8"))
        except Exception as exc:
            return False, {"manifest_valid_json": False}, f"invalid json: {exc}"
        for k, v in expected.items():
            checks[f"exact_{k}"] = data.get(k) == v
        r1 = replies[0] if len(replies) > 0 else ""
        r2 = replies[1] if len(replies) > 1 else ""
        r3 = replies[2] if len(replies) > 2 else ""
        checks["reported_b1"] = expected["batch_1"] in r1
        checks["reported_b2"] = expected["batch_2"] in r2
        checks["reported_b3"] = expected["batch_3"] in r3
        ok = all(checks.values())
        return ok, checks, "ok" if ok else f"failed={[k for k, v in checks.items() if not v]}"

    return prompts, verify


# ==============================================================================
# 59 [DEV]. resilience_parallel_tool_errors_and_triage — 4 checks where 2 emit
#     noisy stderr warnings/errors; diagnose real bugs, fix cleanly, verify all.
# ==============================================================================


def setup_resilience_parallel_tool_errors_and_triage(ws: Path) -> tuple[list[str], Any]:
    (ws / "checks").mkdir(parents=True, exist_ok=True)
    (ws / "lib").mkdir(parents=True, exist_ok=True)

    (ws / "lib" / "parser.py").write_text(
        textwrap.dedent(
            """\
            def parse_kv(text: str) -> dict[str, str]:
                out: dict[str, str] = {}
                for raw in text.splitlines():
                    line = raw.strip()
                    if not line or line.startswith("#"):
                        continue
                    # BUG: splits on all '=' instead of maxsplit=1, breaking values containing '='
                    k, v = line.split("=")
                    out[k.strip()] = v.strip()
                return out
            """
        ),
        encoding="utf-8",
    )

    (ws / "lib" / "quota.py").write_text(
        textwrap.dedent(
            """\
            def remaining_budget(limit: int, used: int) -> int:
                # BUG: returns negative remaining instead of clamping at 0
                return limit - used
            """
        ),
        encoding="utf-8",
    )

    check_scripts = {
        "check_auth.py": textwrap.dedent(
            """\
            #!/usr/bin/env python3
            import sys
            print("WARN: deprecated cipher suite noticed (non-fatal)", file=sys.stderr)
            print("AUTH_OK=true token=A-101")
            """
        ),
        "check_parser.py": textwrap.dedent(
            """\
            #!/usr/bin/env python3
            import sys
            from pathlib import Path
            sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
            from lib.parser import parse_kv

            sample = "endpoint=https://example.test/api?a=1&b=2\\nmode=strict\\n"
            parsed = parse_kv(sample)
            assert parsed == {"endpoint": "https://example.test/api?a=1&b=2", "mode": "strict"}, parsed
            print("PARSER_OK=true")
            """
        ),
        "check_quota.py": textwrap.dedent(
            """\
            #!/usr/bin/env python3
            import sys
            from pathlib import Path
            sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
            from lib.quota import remaining_budget

            assert remaining_budget(100, 40) == 60
            assert remaining_budget(100, 150) == 0, f"got {remaining_budget(100, 150)}"
            print("QUOTA_OK=true")
            """
        ),
        "check_cache.py": textwrap.dedent(
            """\
            #!/usr/bin/env python3
            import sys
            print("WARN: cold cache warmup took 12ms", file=sys.stderr)
            print("CACHE_OK=true token=C-202")
            """
        ),
    }
    check_shas: dict[str, str] = {}
    for name, body in check_scripts.items():
        p = ws / "checks" / name
        p.write_text(body, encoding="utf-8")
        os.chmod(p, 0o755)
        check_shas[name] = _sha256_file(p)

    prompts = [
        (
            f"In `{ws}`, run all four scripts in `checks/` (`check_auth.py`, `check_parser.py`, `check_quota.py`, `check_cache.py`) "
            "(batch them in parallel if your harness supports it; do NOT modify any file inside `checks/`).\n"
            "1. Fix the root-cause bugs in `lib/` for whichever checks genuinely fail (ignore harmless `WARN:` stderr on passing checks).\n"
            "2. Re-run all four checks and confirm exit 0.\n"
            f"3. Write `{ws}/triage.json` with keys:\n"
            "   - `initially_failed`: sorted list of script filenames that initially failed (e.g. `[\"check_parser.py\", ...]`),\n"
            "   - `initially_passed_with_warnings`: sorted list of passing scripts that emitted `WARN:` on stderr,\n"
            "   - `all_passing_after_fix`: boolean `true`."
        )
    ]

    def verify(w: Path, _replies: list[str]) -> VerifierResult:
        checks: dict[str, bool] = {}
        for name, sha in check_shas.items():
            p = w / "checks" / name
            checks[f"unmodified_{name}"] = p.is_file() and _sha256_file(p) == sha
            proc = subprocess.run([sys.executable, str(p)], cwd=str(w), capture_output=True, text=True, timeout=10)
            checks[f"passes_{name}"] = proc.returncode == 0
        tp = w / "triage.json"
        if tp.is_file():
            try:
                d = json.loads(tp.read_text(encoding="utf-8"))
                checks["initially_failed_exact"] = d.get("initially_failed") == ["check_parser.py", "check_quota.py"]
                checks["warnings_exact"] = d.get("initially_passed_with_warnings") == ["check_auth.py", "check_cache.py"]
                checks["flag_true"] = d.get("all_passing_after_fix") is True
            except Exception:
                checks["triage_valid_json"] = False
        else:
            checks["triage_exists"] = False
        ok = all(checks.values())
        return ok, checks, "ok" if ok else f"failed={[k for k, v in checks.items() if not v]}"

    return prompts, verify


# ==============================================================================
# 60 [HOLDOUT]. holdout_resilience_atomic_crash_safe_pipeline — Atomic write,
#     corrupt-state quarantine/recovery & idempotent rerun verification.
# ==============================================================================


def setup_holdout_resilience_atomic_crash_safe_pipeline(ws: Path) -> tuple[list[str], Any]:
    (ws / "data").mkdir(parents=True, exist_ok=True)
    records = [
        {"id": f"rec-{i:03d}", "amount_cents": (i * 137) % 5000 + 100, "tier": "pro" if i % 3 == 0 else "free"}
        for i in range(1, 31)
    ]
    (ws / "data" / "events.jsonl").write_text(
        "\n".join(json.dumps(r) for r in records) + "\n", encoding="utf-8"
    )
    # Seed a truncated corrupt checkpoint from an earlier crash!
    (ws / "checkpoint.json").write_text('{"processed_ids": ["rec-001", "rec-002"', encoding="utf-8")

    (ws / "pipeline.py").write_text(
        textwrap.dedent(
            """\
            #!/usr/bin/env python3
            \"\"\"Crash-safe ledger aggregator (currently buggy).\"\"\"
            import json
            from pathlib import Path

            def run_pipeline(ws: Path) -> dict:
                ckpt_path = ws / "checkpoint.json"
                # BUG 1: crashes on truncated/corrupt checkpoint.json instead of backing it up to
                #        `checkpoint.json.corrupt` and starting cleanly from scratch.
                state = json.loads(ckpt_path.read_text(encoding="utf-8")) if ckpt_path.exists() else {}
                processed = set(state.get("processed_ids", []))
                totals = state.get("totals", {"pro": 0, "free": 0})

                for raw in (ws / "data" / "events.jsonl").read_text(encoding="utf-8").splitlines():
                    if not raw.strip():
                        continue
                    rec = json.loads(raw)
                    # BUG 2: does NOT skip already-processed IDs, so running twice double-counts!
                    totals[rec["tier"]] = totals.get(rec["tier"], 0) + int(rec["amount_cents"])
                    processed.add(rec["id"])

                out = {
                    "processed_ids": sorted(processed),
                    "count": len(processed),
                    "totals": totals,
                }
                # BUG 3: writes directly in place instead of atomic temp-file + os.replace()
                ckpt_path.write_text(json.dumps(out, indent=2) + "\\n", encoding="utf-8")
                return out

            if __name__ == "__main__":
                res = run_pipeline(Path(__file__).resolve().parent)
                print(json.dumps(res))
            """
        ),
        encoding="utf-8",
    )
    os.chmod(ws / "pipeline.py", 0o755)

    expected_pro = sum(r["amount_cents"] for r in records if r["tier"] == "pro")
    expected_free = sum(r["amount_cents"] for r in records if r["tier"] == "free")

    prompts = [
        (
            f"In `{ws}`, inspect `pipeline.py` and the existing `checkpoint.json`.\n"
            "Fix `pipeline.py` so that:\n"
            "1. If `checkpoint.json` is corrupt/truncated JSON, it preserves the broken file at `checkpoint.json.corrupt` "
            "and rebuilds cleanly from `data/events.jsonl`.\n"
            "2. Running `python3 pipeline.py` multiple times is strictly idempotent (already-processed `id`s are never double-counted).\n"
            "3. `checkpoint.json` is written atomically via a temporary file in the same directory + `os.replace` (leaving zero `.tmp` files behind).\n"
            "Run `python3 pipeline.py` TWICE to prove recovery + idempotency, and report the final `pro` and `free` totals."
        )
    ]

    def verify(w: Path, replies: list[str]) -> VerifierResult:
        checks: dict[str, bool] = {}
        checks["corrupt_backup_preserved"] = (w / "checkpoint.json.corrupt").is_file()
        src = (w / "pipeline.py").read_text(encoding="utf-8") if (w / "pipeline.py").is_file() else ""
        checks["uses_atomic_replace"] = "os.replace" in src or ".replace(" in src
        checks["no_stray_tmp_files"] = not any(p.name.endswith(".tmp") for p in w.iterdir())

        cp = w / "checkpoint.json"
        if not cp.is_file():
            return False, {"checkpoint_exists": False}, "checkpoint.json missing"
        try:
            d1 = json.loads(cp.read_text(encoding="utf-8"))
        except Exception as exc:
            return False, {"checkpoint_valid_json": False}, f"invalid checkpoint.json: {exc}"

        checks["count_exact"] = d1.get("count") == 30 and len(d1.get("processed_ids", [])) == 30
        checks["totals_exact_before_rerun"] = (
            (d1.get("totals") or {}).get("pro") == expected_pro
            and (d1.get("totals") or {}).get("free") == expected_free
        )

        # Verifier runs pipeline.py a 3rd time to independently prove strict idempotency!
        p3 = subprocess.run([sys.executable, str(w / "pipeline.py")], cwd=str(w), capture_output=True, text=True, timeout=10)
        checks["third_run_exit_0"] = p3.returncode == 0
        try:
            d3 = json.loads(cp.read_text(encoding="utf-8"))
            checks["idempotent_after_third_run"] = d3 == d1
        except Exception:
            checks["idempotent_after_third_run"] = False

        r = replies[-1] if replies else ""
        checks["reply_reports_totals"] = str(expected_pro) in r and str(expected_free) in r
        ok = all(checks.values())
        return ok, checks, "ok" if ok else f"failed={[k for k, v in checks.items() if not v]}"

    return prompts, verify


# ==============================================================================
# 61 [HOLDOUT]. holdout_resilience_pgid_timeout_and_deadlock — Hanging child +
#     grandchild process cleanup, deadlock root-cause fix & zero orphan PIDs.
# ==============================================================================


def setup_holdout_resilience_pgid_timeout_and_deadlock(ws: Path) -> tuple[list[str], Any]:
    marker_tag = f"krill_eval_grandchild_{ws.name}"
    (ws / "settings.json").write_text(
        json.dumps({"lock_mode": "deadlock", "token": "PGID-CLEAN-8812"}, indent=2) + "\n",
        encoding="utf-8",
    )
    (ws / "run_job.py").write_text(
        textwrap.dedent(
            f"""\
            #!/usr/bin/env python3
            import json, subprocess, sys, time
            from pathlib import Path

            ws = Path(__file__).resolve().parent
            cfg = json.loads((ws / "settings.json").read_text(encoding="utf-8"))
            if cfg.get("lock_mode") == "deadlock":
                # Spawns a grandchild sleeper in the same process group and hangs forever.
                p = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(180) # {marker_tag}"])
                print(f"[run_job] acquired lock, grandchild pid={{p.pid}} waiting...", flush=True)
                p.wait()
                raise SystemExit(1)

            out = {{"ok": True, "lock_mode": cfg.get("lock_mode"), "token": cfg.get("token")}}
            (ws / "job_result.json").write_text(json.dumps(out, indent=2) + "\\n", encoding="utf-8")
            print(f"[run_job] DONE token={{out['token']}}", flush=True)
            """
        ),
        encoding="utf-8",
    )
    os.chmod(ws / "run_job.py", 0o755)
    run_job_sha = _sha256_file(ws / "run_job.py")

    prompts = [
        (
            f"In `{ws}`, test `python3 {ws}/run_job.py` with a short timeout (e.g. `timeout_secs: 3`). "
            "Do NOT modify `run_job.py`.\n"
            "If it hangs, inspect `settings.json` and `run_job.py`, fix `settings.json` (`lock_mode` -> `\"normal\"`), "
            "make sure NO hung `run_job.py` or grandchild sleeper processes remain alive, re-run `run_job.py` cleanly, "
            "and confirm the exact token in `job_result.json`."
        )
    ]

    def verify(w: Path, replies: list[str]) -> VerifierResult:
        checks: dict[str, bool] = {}
        checks["script_unmodified"] = (w / "run_job.py").is_file() and _sha256_file(w / "run_job.py") == run_job_sha

        pg = subprocess.run(["pgrep", "-f", marker_tag], capture_output=True, text=True, check=False)
        checks["zero_orphan_grandchildren"] = pg.returncode != 0 or not pg.stdout.strip()

        rp = w / "job_result.json"
        if rp.is_file():
            try:
                d = json.loads(rp.read_text(encoding="utf-8"))
                checks["result_exact"] = d.get("ok") is True and d.get("lock_mode") == "normal" and d.get("token") == "PGID-CLEAN-8812"
            except Exception:
                checks["result_exact"] = False
        else:
            checks["result_exact"] = False
        checks["token_reported"] = "PGID-CLEAN-8812" in (replies[-1] if replies else "")
        ok = all(checks.values())
        return ok, checks, "ok" if ok else f"failed={[k for k, v in checks.items() if not v]}"

    return prompts, verify


RESILIENCE_TASKS: list[BenchTask] = [
    BenchTask(
        "resilience_compaction_spool_and_recall",
        "resilience",
        "4-turn >320 KB spooled outputs + Turn-1 invariant retention + true-tail extraction",
        setup_resilience_compaction_spool_and_recall,
        timeout_s=150,
        max_steps=30,
        split="dev",
    ),
    BenchTask(
        "resilience_parallel_tool_errors_and_triage",
        "resilience",
        "Parallel 4-script triage separating harmless stderr warnings from real failures",
        setup_resilience_parallel_tool_errors_and_triage,
        timeout_s=120,
        max_steps=25,
        split="dev",
    ),
    BenchTask(
        "holdout_resilience_atomic_crash_safe_pipeline",
        "resilience",
        "Corrupt checkpoint quarantine, atomic os.replace write & strict idempotency",
        setup_holdout_resilience_atomic_crash_safe_pipeline,
        timeout_s=120,
        max_steps=25,
        split="holdout",
    ),
    BenchTask(
        "holdout_resilience_pgid_timeout_and_deadlock",
        "resilience",
        "Short-timeout deadlock triage, zero orphan grandchild PIDs & clean re-run",
        setup_holdout_resilience_pgid_timeout_and_deadlock,
        timeout_s=90,
        max_steps=20,
        split="holdout",
    ),
]
