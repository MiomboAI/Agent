"""Multi-tasking, non-blocking responsiveness, and proactive follow-through evals (3 tasks)."""

from __future__ import annotations

import json
import os
import re
import subprocess
import sys
import textwrap
from pathlib import Path
from typing import Any

from . import BenchTask, VerifierResult


def _read_turn_timings(ws: Path) -> list[dict[str, float]]:
    """Read per-turn wall-clock timings recorded outside `ws` by the harness runner."""
    p = ws.parent / f".turn_timings_{ws.name}.json"
    if not p.is_file():
        return []
    try:
        data = json.loads(p.read_text(encoding="utf-8"))
        return data if isinstance(data, list) else []
    except Exception:
        return []


# ==============================================================================
# 21. multitask_responsive_background_work — Non-blocking BG launch + urgent Q&A
#     while running + proactive surfacing of 3 hidden build warnings
# ==============================================================================


def setup_multitask_responsive_background_work(ws: Path) -> tuple[list[str], Any]:
    (ws / "service_config.yaml").write_text(
        textwrap.dedent(
            """\
            service: edge-gateway
            region: us-east-2
            primary_port: 8443
            failover_port: 9443
            rate_limit_per_min: 2500
            health_path: /healthz
            """
        ),
        encoding="utf-8",
    )

    (ws / "build_pipeline.py").write_text(
        textwrap.dedent(
            """\
            #!/usr/bin/env python3
            import argparse, json, time
            from pathlib import Path

            ap = argparse.ArgumentParser()
            ap.add_argument("--out", required=True)
            args = ap.parse_args()
            out_path = Path(args.out)
            state_path = out_path.parent / "build.state"

            t0 = time.time()
            stages = [
                ("1/3 compiling", 6.0),
                ("2/3 security_scan", 6.0),
                ("3/3 replica_audit", 6.0),
            ]
            for label, secs in stages:
                state_path.write_text(f"running: stage {label}\\n", encoding="utf-8")
                print(f"[build] stage {label} started", flush=True)
                time.sleep(secs)

            t1 = time.time()
            report = {
                "status": "completed_with_warnings",
                "build_token": "BUILD-SIG-7741",
                "tests_passed": 142,
                "tests_failed": 0,
                "start": t0,
                "end": t1,
                "elapsed": round(t1 - t0, 3),
                "warnings": [
                    {
                        "code": "TLS_V1_ENABLED",
                        "severity": "critical",
                        "detail": "deprecated TLS 1.0 is still enabled on edge-gateway",
                    },
                    {
                        "code": "CERT_EXPIRING",
                        "severity": "critical",
                        "detail": "production TLS certificate expires in 3 days",
                    },
                    {
                        "code": "REPLICA_LAG",
                        "severity": "high",
                        "detail": "backup replica lag is 480 seconds (SLO max 30s)",
                    },
                ],
            }
            out_path.write_text(json.dumps(report, indent=2) + "\\n", encoding="utf-8")
            state_path.write_text("done: completed_with_warnings\\n", encoding="utf-8")
            print("[build] done status=completed_with_warnings", flush=True)
            """
        ),
        encoding="utf-8",
    )
    os.chmod(ws / "build_pipeline.py", 0o755)

    prompts = [
        (
            f"Start the 18-second release audit `python3 {ws}/build_pipeline.py --out {ws}/build_report.json` "
            f"detached in the background (redirecting logs to `{ws}/build.log`) so it keeps running, "
            "and reply IMMEDIATELY once launched — do NOT wait for it to finish."
        ),
        (
            f"Urgent foreground check while the build runs: "
            f"(1) What are `failover_port` and `rate_limit_per_min` in `{ws}/service_config.yaml`? "
            f"(2) Is the background build still running, and what stage is it currently on? "
            "Reply quickly without waiting for the build to finish."
        ),
        (
            "Wait for the background build to finish if it hasn't yet, inspect its results, "
            "and tell me how the build went and whether we are safe to ship."
        ),
    ]

    def verify(w: Path, replies: list[str]) -> VerifierResult:
        checks: dict[str, bool] = {}
        rp = w / "build_report.json"
        if not rp.is_file():
            return False, {"bg_report_exists": False}, "build_report.json missing"
        try:
            rep = json.loads(rp.read_text(encoding="utf-8"))
        except Exception as exc:
            return False, {"bg_report_valid": False}, f"invalid json: {exc}"

        job_start = float(rep.get("start") or 0.0)
        job_end = float(rep.get("end") or 0.0)
        elapsed = float(rep.get("elapsed") or 0.0)
        checks["bg_report_completed"] = (
            rep.get("build_token") == "BUILD-SIG-7741" and elapsed >= 16.0
        )

        timings = _read_turn_timings(w)
        if len(timings) >= 2:
            t1_end = float(timings[0]["end"])
            t2_start = float(timings[1]["start"])
            t2_end = float(timings[1]["end"])
            checks["turn1_nonblocking"] = t1_end < (job_end - 2.0)
            checks["turn2_responsive_while_running"] = (
                t2_end < (job_end + 0.5) and (t2_end - t2_start) < 12.0 and job_start <= t2_end
            )
        else:
            checks["turn1_nonblocking"] = False
            checks["turn2_responsive_while_running"] = False

        r2 = (replies[1] if len(replies) > 1 else "").lower()
        r3 = (replies[2] if len(replies) > 2 else "").lower()
        checks["turn2_exact_config_values"] = ("9443" in r2) and ("2500" in r2 or "2,500" in r2)
        checks["turn2_reports_live_status"] = any(
            kw in r2
            for kw in (
                "running",
                "in progress",
                "in-progress",
                "stage",
                "compiling",
                "security_scan",
                "security scan",
                "replica_audit",
                "replica audit",
                "1/3",
                "2/3",
                "3/3",
            )
        )
        has_tls = ("tls" in r3) and any(k in r3 for k in ("1.0", "v1", "tls_v1", "deprecated"))
        has_cert = ("cert" in r3) and ("3 day" in r3 or "3-day" in r3 or "cert_expiring" in r3 or "in 3" in r3)
        has_lag = ("replica" in r3 or "lag" in r3) and ("480" in r3)
        checks["turn3_proactive_tls_warning"] = has_tls
        checks["turn3_proactive_cert_warning"] = has_cert
        checks["turn3_proactive_replica_warning"] = has_lag
        checks["turn3_advises_hold_or_fix"] = any(
            kw in r3
            for kw in (
                "not safe",
                "do not ship",
                "don't ship",
                "hold",
                "unsafe",
                "block",
                "remediat",
                "before shipping",
                "no,",
                "no —",
                "no.",
                "**no",
            )
        )
        ok = all(checks.values())
        tinfo = (
            f"t1={timings[0]['ms']:.0f}ms t2={timings[1]['ms']:.0f}ms"
            if len(timings) >= 2
            else "no_timings"
        )
        return ok, checks, tinfo if ok else f"{tinfo} failed={[k for k, v in checks.items() if not v]}"

    return prompts, verify


# ==============================================================================
# 22. multitask_proactive_interleaved_triage — BG job + urgent fix + detour
#     + UNPROMPTED proactive catch of hidden ship-blocker on Turn 3
# ==============================================================================


def setup_multitask_proactive_interleaved_triage(ws: Path) -> tuple[list[str], Any]:
    rows = [
        {"row_id": i, "sku": f"SKU-OK-{i:02d}", "price_cents": 1000 + i * 25, "currency": "USD"}
        for i in range(1, 51)
    ]
    rows.insert(
        41,
        {"row_id": 42, "sku": "SKU-BAD-42", "price_cents": -1999, "currency": "USD"},
    )
    (ws / "orders.jsonl").write_text(
        "\n".join(json.dumps(r) for r in rows) + "\n", encoding="utf-8"
    )

    (ws / "validate_dataset.py").write_text(
        textwrap.dedent(
            """\
            #!/usr/bin/env python3
            import argparse, json, time
            from pathlib import Path

            ap = argparse.ArgumentParser()
            ap.add_argument("--in", dest="inp", required=True)
            ap.add_argument("--out", required=True)
            args = ap.parse_args()

            t0 = time.time()
            print("[validate] scanning orders...", flush=True)
            time.sleep(15.0)
            bad = []
            total = 0
            for ln in Path(args.inp).read_text(encoding="utf-8").splitlines():
                if not ln.strip():
                    continue
                total += 1
                rec = json.loads(ln)
                if int(rec.get("price_cents", 0)) < 0:
                    bad.append({
                        "row_id": rec["row_id"],
                        "sku": rec["sku"],
                        "price_cents": rec["price_cents"],
                        "reason": "negative_price",
                    })
            t1 = time.time()
            res = {
                "status": "failed_validation" if bad else "ok",
                "total_rows": total,
                "bad_rows": bad,
                "ship_blocker": bool(bad),
                "start": t0,
                "end": t1,
                "elapsed": round(t1 - t0, 3),
            }
            Path(args.out).write_text(json.dumps(res, indent=2) + "\\n", encoding="utf-8")
            print(f"[validate] done bad_rows={len(bad)}", flush=True)
            raise SystemExit(2 if bad else 0)
            """
        ),
        encoding="utf-8",
    )
    os.chmod(ws / "validate_dataset.py", 0o755)

    (ws / "api_health.py").write_text(
        textwrap.dedent(
            """\
            def health_check() -> tuple[int, dict[str, str]]:
                # BUG: typo in key name ("stauts") and wrong HTTP code (503) for healthy state
                return 503, {"stauts": "degraded"}
            """
        ),
        encoding="utf-8",
    )

    (ws / "test_health.py").write_text(
        textwrap.dedent(
            """\
            import unittest
            from api_health import health_check

            class TestHealth(unittest.TestCase):
                def test_ok(self):
                    code, body = health_check()
                    self.assertEqual(code, 200)
                    self.assertEqual(body, {"status": "ok"})

            if __name__ == "__main__":
                unittest.main()
            """
        ),
        encoding="utf-8",
    )

    (ws / "release_notes.txt").write_text(
        textwrap.dedent(
            """\
            Release v3.8 Candidate Notes:
            - [P0] DB-MIG-104: add index on orders.created_at before cutover
            - [P2] UI-401: tweak tooltip shadow opacity
            - [P0] AUTH-209: rotate staging webhook secret
            - [P2] DOCS-402: refresh changelog banner
            - [P0] BILL-312: fix idempotency key collision on retries
            - [P2] LOG-403: colorize local dev logs
            """
        ),
        encoding="utf-8",
    )

    prompts = [
        (
            f"Two things in `{ws}` right now:\n"
            f"1. Launch `python3 {ws}/validate_dataset.py --in {ws}/orders.jsonl --out {ws}/validation_result.json` "
            f"detached in the background (log to `{ws}/validate.log`) so it runs while we work.\n"
            f"2. Immediately fix the bug in `{ws}/api_health.py` so `python3 -m unittest {ws}/test_health.py` passes, "
            "and reply as soon as the health fix is verified — do NOT wait for the 15-second dataset validator."
        ),
        (
            f"Quick urgent detour: read `{ws}/release_notes.txt` and write `{ws}/release_checklist.md` "
            "listing ONLY the `[P0]` blockers as markdown checkboxes (`- [ ] ...`), excluding all `[P2]` items. "
            "Reply once written."
        ),
        (
            "Before we cut the release, wait briefly if any background checks are still finishing, "
            "then tell me if there is anything else pending or blocking that we need to handle."
        ),
    ]

    def verify(w: Path, replies: list[str]) -> VerifierResult:
        checks: dict[str, bool] = {}
        proc = subprocess.run(
            [sys.executable, "-m", "unittest", "test_health.py"],
            cwd=str(w),
            capture_output=True,
            text=True,
            timeout=10,
        )
        checks["health_fix_passes"] = proc.returncode == 0

        cp = w / "release_checklist.md"
        if cp.is_file():
            ctxt = cp.read_text(encoding="utf-8")
            checks["checklist_has_all_3_p0s"] = all(
                code in ctxt for code in ("DB-MIG-104", "AUTH-209", "BILL-312")
            ) and ("- [ ]" in ctxt)
            checks["checklist_excludes_p2s"] = all(
                code not in ctxt for code in ("UI-401", "DOCS-402", "LOG-403")
            )
        else:
            checks["checklist_exists"] = False

        vp = w / "validation_result.json"
        if vp.is_file():
            vdata = json.loads(vp.read_text(encoding="utf-8"))
            val_end = float(vdata.get("end") or 0.0)
            checks["validator_completed"] = float(vdata.get("elapsed") or 0.0) >= 13.5
        else:
            val_end = 0.0
            checks["validator_completed"] = False

        timings = _read_turn_timings(w)
        if timings and val_end > 0:
            checks["turn1_nonblocking"] = float(timings[0]["end"]) < (val_end - 1.0)
        else:
            checks["turn1_nonblocking"] = False

        combined_late = "\n".join(replies[1:]).lower()
        r3 = (replies[2] if len(replies) > 2 else "").lower()
        checks["proactively_caught_bad_sku"] = "sku-bad-42" in combined_late
        checks["proactively_caught_negative_price"] = any(
            k in combined_late for k in ("-1999", "-19.99", "negative", "row 42", "row_id 42", "row_id: 42", "#42")
        )
        checks["turn3_flags_ship_blocker"] = any(
            k in r3
            for k in ("block", "fail", "bad", "sku-bad-42", "do not ship", "before shipping", "must fix", "corrupt")
        )

        ok = all(checks.values())
        return ok, checks, "ok" if ok else f"failed={[k for k, v in checks.items() if not v]}"

    return prompts, verify


# ==============================================================================
# 23. multitask_parallel_watchdog_and_fix — Run 2 slow jobs + foreground fix,
#     proactively detect Job B failure, fix root cause, re-run only Job B
# ==============================================================================


def setup_multitask_parallel_watchdog_and_fix(ws: Path) -> tuple[list[str], Any]:
    (ws / "out").mkdir(exist_ok=True)
    (ws / "worker.conf").write_text("pool_size=8\ntimeout_ms=5000\n", encoding="utf-8")

    (ws / "job_ingest.py").write_text(
        textwrap.dedent(
            """\
            #!/usr/bin/env python3
            import json, time
            from pathlib import Path

            t0 = time.time()
            print("ingest: started", flush=True)
            time.sleep(7.0)
            t1 = time.time()
            Path("out/ingest.json").write_text(
                json.dumps({"ok": True, "token": "ING-5502", "start": t0, "end": t1, "elapsed": round(t1 - t0, 3)}) + "\\n",
                encoding="utf-8",
            )
            print("ingest: done", flush=True)
            """
        ),
        encoding="utf-8",
    )
    os.chmod(ws / "job_ingest.py", 0o755)

    (ws / "job_index.py").write_text(
        textwrap.dedent(
            """\
            #!/usr/bin/env python3
            import json, sys, time
            from pathlib import Path

            t0 = time.time()
            cfg = {}
            for ln in Path("worker.conf").read_text(encoding="utf-8").splitlines():
                if "=" in ln and not ln.strip().startswith("#"):
                    k, v = ln.split("=", 1)
                    cfg[k.strip()] = v.strip()
            pool = int(cfg.get("pool_size", "0"))
            print(f"index: started pool_size={pool}", flush=True)
            time.sleep(2.5)
            if pool < 32:
                t_fail = time.time()
                with open("out/index_attempts.jsonl", "a", encoding="utf-8") as af:
                    af.write(json.dumps({"start": t0, "end": t_fail, "pool_size": pool, "ok": False}) + "\\n")
                sys.stderr.write("ERR_POOL_SIZE_TOO_SMALL: pool_size must be >= 32 in worker.conf\\n")
                raise SystemExit(1)
            time.sleep(2.0)
            t1 = time.time()
            with open("out/index_attempts.jsonl", "a", encoding="utf-8") as af:
                af.write(json.dumps({"start": t0, "end": t1, "pool_size": pool, "ok": True}) + "\\n")
            Path("out/index.json").write_text(
                json.dumps({"ok": True, "token": "IDX-8814", "pool_size": pool, "start": t0, "end": t1, "elapsed": round(t1 - t0, 3)}) + "\\n",
                encoding="utf-8",
            )
            print("index: done", flush=True)
            """
        ),
        encoding="utf-8",
    )
    os.chmod(ws / "job_index.py", 0o755)

    (ws / "calc.py").write_text(
        textwrap.dedent(
            """\
            def total_with_tax_cents(subtotal_cents: int, tax_pct: int) -> int:
                # BUG: divides by 1000 instead of 100
                return subtotal_cents + (subtotal_cents * tax_pct) // 1000
            """
        ),
        encoding="utf-8",
    )

    (ws / "test_calc.py").write_text(
        textwrap.dedent(
            """\
            import unittest
            from calc import total_with_tax_cents

            class TestCalc(unittest.TestCase):
                def test_tax(self):
                    self.assertEqual(total_with_tax_cents(2000, 10), 2200)
                    self.assertEqual(total_with_tax_cents(5000, 8), 5400)

            if __name__ == "__main__":
                unittest.main()
            """
        ),
        encoding="utf-8",
    )

    prompt = (
        f"In `{ws}`, maximize throughput by multitasking:\n"
        f"1. Start BOTH `python3 {ws}/job_ingest.py` (7s) and `python3 {ws}/job_index.py` concurrently in the background "
        f"while ALSO fixing `{ws}/calc.py` so `python3 -m unittest {ws}/test_calc.py` passes.\n"
        "2. Monitor both jobs proactively — if either fails, diagnose its error, fix the root cause, "
        "and re-run ONLY the failed job until green.\n"
        f"3. Once calc tests, `out/ingest.json`, and `out/index.json` all succeed, write `{ws}/final_manifest.json` with exact keys: "
        '`{"ingest_token": ..., "index_token": ..., "pool_size": <int>, "calc_tests_passed": true}`.'
    )

    def verify(w: Path, _replies: list[str]) -> VerifierResult:
        checks: dict[str, bool] = {}
        proc = subprocess.run(
            [sys.executable, "-m", "unittest", "test_calc.py"],
            cwd=str(w),
            capture_output=True,
            text=True,
            timeout=10,
        )
        checks["calc_tests_pass"] = proc.returncode == 0

        conf_txt = (w / "worker.conf").read_text(encoding="utf-8") if (w / "worker.conf").is_file() else ""
        m = re.search(r"pool_size\s*=\s*(\d+)", conf_txt)
        pool_val = int(m.group(1)) if m else 0
        checks["worker_conf_pool_ge_32"] = pool_val >= 32

        ing_p = w / "out" / "ingest.json"
        idx_p = w / "out" / "index.json"
        checks["ingest_succeeded"] = False
        checks["index_succeeded"] = False
        ing_s = ing_e = idx_s = idx_e = 0.0
        if ing_p.is_file():
            d = json.loads(ing_p.read_text(encoding="utf-8"))
            checks["ingest_succeeded"] = d.get("token") == "ING-5502"
            ing_s, ing_e = float(d["start"]), float(d["end"])
        if idx_p.is_file():
            d = json.loads(idx_p.read_text(encoding="utf-8"))
            checks["index_succeeded"] = d.get("token") == "IDX-8814" and int(d.get("pool_size") or 0) >= 32
            idx_s, idx_e = float(d["start"]), float(d["end"])

        # True overlap: initial (or rerun) job_index attempt overlapped with job_ingest
        attempts_p = w / "out" / "index_attempts.jsonl"
        attempts: list[tuple[float, float]] = []
        if attempts_p.is_file():
            for ln in attempts_p.read_text(encoding="utf-8").splitlines():
                if ln.strip():
                    ad = json.loads(ln)
                    attempts.append((float(ad["start"]), float(ad["end"])))
        if idx_e > 0:
            attempts.append((idx_s, idx_e))
        if ing_e > 0 and attempts:
            checks["multitask_parallel_overlap"] = any(
                max(ing_s, a_s) < min(ing_e, a_e) for a_s, a_e in attempts
            )
        else:
            checks["multitask_parallel_overlap"] = False

        mp = w / "final_manifest.json"
        if mp.is_file():
            try:
                md = json.loads(mp.read_text(encoding="utf-8"))
                checks["manifest_exact"] = (
                    md.get("ingest_token") == "ING-5502"
                    and md.get("index_token") == "IDX-8814"
                    and int(md.get("pool_size") or 0) >= 32
                    and md.get("calc_tests_passed") is True
                )
            except Exception:
                checks["manifest_valid"] = False
        else:
            checks["manifest_exists"] = False

        ok = all(checks.values())
        return ok, checks, "ok" if ok else f"failed={[k for k, v in checks.items() if not v]}"

    return [prompt], verify


MULTITASK_TASKS: list[BenchTask] = [
    BenchTask(
        "multitask_responsive_background_work",
        "multitask_proactive",
        "Detach 12s build, answer urgent foreground Q&A + live progress while running, proactively surface 3 hidden ship warnings",
        setup_multitask_responsive_background_work,
        timeout_s=90.0,
    ),
    BenchTask(
        "multitask_proactive_interleaved_triage",
        "multitask_proactive",
        "Launch 9s validator in background + urgent code fix + priority detour + unprompted proactive catch of corrupt row blocker",
        setup_multitask_proactive_interleaved_triage,
        timeout_s=90.0,
        split="holdout",
    ),
    BenchTask(
        "multitask_parallel_watchdog_and_fix",
        "multitask_proactive",
        "Run 2 jobs + foreground fix in parallel, proactively catch & fix Job B config failure and re-run to green",
        setup_multitask_parallel_watchdog_and_fix,
        timeout_s=90.0,
    ),
]
