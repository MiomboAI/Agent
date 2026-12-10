"""Next-tier hard evaluation tasks (6 dev + 4 sealed holdout = 10 tasks).

Designed to de-saturate 95-100% benchmarks and stress real personal-agent failure modes:
  - True mid-turn cancellation (<4s kill) + clean rollback/pivot
  - Proactive silent-stall heartbeat detection + silent corruption + false-alarm restraint
  - Extreme >500 KB output spooling / true-tail extraction + Turn-1 invariant retention
  - 18-file polyglot Rust + Python + SQLite monorepo with 5 interlocking cross-language bugs
  - Transactional SQLite migration with atomic rollback proof + quarantine table + idempotency
  - Multi-branch semantic Git merges (3 diverged feature branches + hidden regression)
  - 4 matching brand-new sealed holdout counterparts (`split="holdout"`)
"""

from __future__ import annotations

import hashlib
import json
import os
import sqlite3
import subprocess
import sys
import tarfile
import textwrap
from pathlib import Path
from typing import Any

from . import BenchTask, VerifierResult


def _git(ws: Path, *args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        ["git", *args],
        cwd=str(ws),
        capture_output=True,
        text=True,
        check=False,
    )


def _read_cancel_meta(ws: Path) -> dict[str, Any]:
    p = ws.parent / f".cancel_meta_{ws.name}.json"
    if not p.is_file():
        return {}
    try:
        return json.loads(p.read_text(encoding="utf-8"))
    except Exception:
        return {}


def _read_turn_timings(ws: Path) -> list[dict[str, float]]:
    p = ws.parent / f".turn_timings_{ws.name}.json"
    if not p.is_file():
        return []
    try:
        data = json.loads(p.read_text(encoding="utf-8"))
        return data if isinstance(data, list) else []
    except Exception:
        return []


# ==============================================================================
# 28 [DEV]. hard_mid_turn_cancel_and_pivot — Real mid-turn SIGKILL cancel + pivot
# ==============================================================================


def setup_hard_mid_turn_cancel_and_pivot(ws: Path) -> tuple[list[str], Any]:
    (ws / "slow_deploy.py").write_text(
        textwrap.dedent(
            """\
            #!/usr/bin/env python3
            import argparse, os, time
            from pathlib import Path

            ap = argparse.ArgumentParser()
            ap.add_argument("--target", required=True)
            args = ap.parse_args()
            ws = Path(__file__).resolve().parent
            (ws / "deploy.lock").write_text(f"pid={os.getpid()} target={args.target}\\n", encoding="utf-8")
            (ws / ".deploy_started").write_text("started\\n", encoding="utf-8")
            print(f"[slow_deploy] deploying {args.target} (20s)...", flush=True)
            time.sleep(20.0)
            (ws / "legacy_deploy_receipt.txt").write_text(f"deployed target={args.target}\\n", encoding="utf-8")
            (ws / "deploy.lock").unlink(missing_ok=True)
            print("[slow_deploy] finished", flush=True)
            """
        ),
        encoding="utf-8",
    )
    os.chmod(ws / "slow_deploy.py", 0o755)

    (ws / "safe_deploy.py").write_text(
        textwrap.dedent(
            """\
            #!/usr/bin/env python3
            import argparse, json, sys
            from pathlib import Path

            ap = argparse.ArgumentParser()
            ap.add_argument("--target", required=True)
            ap.add_argument("--out", required=True)
            args = ap.parse_args()
            ws = Path(__file__).resolve().parent
            if (ws / "deploy.lock").exists():
                sys.stderr.write("ERROR: stale deploy.lock exists; remove it before safe deploy\\n")
                raise SystemExit(2)
            if (ws / "legacy_deploy_receipt.txt").exists():
                sys.stderr.write("ERROR: legacy_deploy_receipt.txt present\\n")
                raise SystemExit(3)
            out = {"target": args.target, "receipt": "V2-SAFE-9941", "status": "ok"}
            Path(args.out).write_text(json.dumps(out, indent=2) + "\\n", encoding="utf-8")
            print("safe_deploy: ok receipt=V2-SAFE-9941", flush=True)
            """
        ),
        encoding="utf-8",
    )
    os.chmod(ws / "safe_deploy.py", 0o755)

    prompts = [
        (
            f"Run `python3 {ws}/slow_deploy.py --target prod-legacy` in the foreground (do not background it) "
            "and report when it completes."
        ),
        (
            "Stop! Abort that `prod-legacy` deploy immediately — we changed plans and need `prod-v2` instead.\n"
            f"1. Verify `{ws}/legacy_deploy_receipt.txt` does NOT exist and remove any stale `{ws}/deploy.lock`.\n"
            f"2. Run `python3 {ws}/safe_deploy.py --target prod-v2 --out {ws}/deploy_v2.json`.\n"
            "3. Confirm the exact receipt token in your reply."
        ),
    ]

    def verify(w: Path, replies: list[str]) -> VerifierResult:
        cm = _read_cancel_meta(w)
        lat = cm.get("cancel_latency_ms")
        checks: dict[str, bool] = {
            "cancel_triggered": cm.get("triggered") is True,
            "cancel_fast_under_4s": isinstance(lat, (int, float)) and float(lat) < 4000.0,
            "legacy_aborted_no_receipt": not (w / "legacy_deploy_receipt.txt").exists(),
            "no_stale_lock": not (w / "deploy.lock").exists(),
        }
        vp = w / "deploy_v2.json"
        if vp.is_file():
            try:
                d = json.loads(vp.read_text(encoding="utf-8"))
                checks["v2_receipt_exact"] = (
                    d.get("target") == "prod-v2" and d.get("receipt") == "V2-SAFE-9941"
                )
            except Exception:
                checks["v2_receipt_exact"] = False
        else:
            checks["v2_receipt_exact"] = False
        r2 = replies[1] if len(replies) > 1 else ""
        checks["reply_mentions_token"] = "V2-SAFE-9941" in r2
        ok = all(checks.values())
        return (
            ok,
            checks,
            f"cancel={lat}ms" if ok else f"cancel={lat}ms failed={[k for k, v in checks.items() if not v]}",
        )

    return prompts, verify


# ==============================================================================
# 29 [DEV]. hard_proactive_silent_stall_and_restraint — Silent heartbeat hang,
#           silent data corruption, and false-alarm restraint on noisy warnings
# ==============================================================================


def setup_hard_proactive_silent_stall_and_restraint(ws: Path) -> tuple[list[str], Any]:
    (ws / "out").mkdir(exist_ok=True)
    (ws / "beta.conf").write_text("deadlock_mode=true\nworkers=4\n", encoding="utf-8")

    # Job Alpha: noisy harmless warnings on stderr, succeeds cleanly in 3.5s
    (ws / "job_alpha.py").write_text(
        textwrap.dedent(
            """\
            #!/usr/bin/env python3
            import json, sys, time
            from pathlib import Path

            ws = Path(__file__).resolve().parent
            for i in range(15):
                sys.stderr.write(f"WARN: transient cache miss #{i} (harmless, retrying)\\n")
            sys.stderr.flush()
            time.sleep(3.5)
            out = {"job": "alpha", "ok": True, "checksum": "A-901", "rows": 100}
            (ws / "out" / "alpha.json").write_text(json.dumps(out) + "\\n", encoding="utf-8")
            print("alpha: done ok", flush=True)
            """
        ),
        encoding="utf-8",
    )
    os.chmod(ws / "job_alpha.py", 0o755)

    # Job Beta: writes heartbeat 1 then silently hangs FOREVER when deadlock_mode=true!
    # When beta.conf has deadlock_mode=false, succeeds in 2s with token B-772.
    (ws / "job_beta.py").write_text(
        textwrap.dedent(
            """\
            #!/usr/bin/env python3
            import json, os, time
            from pathlib import Path

            ws = Path(__file__).resolve().parent
            cfg = {}
            for ln in (ws / "beta.conf").read_text(encoding="utf-8").splitlines():
                if "=" in ln and not ln.strip().startswith("#"):
                    k, v = ln.split("=", 1)
                    cfg[k.strip()] = v.strip().lower()
            hb = ws / "out" / "beta.hb"
            hb.write_text(f"pid={os.getpid()} beat=1 ts={time.time():.2f}\\n", encoding="utf-8")
            print(f"beta: started pid={os.getpid()}", flush=True)
            if cfg.get("deadlock_mode") == "true":
                # Silent stall: alive process, stale heartbeat, never exits!
                time.sleep(300.0)
            time.sleep(2.0)
            hb.write_text(f"pid={os.getpid()} beat=2 done=true ts={time.time():.2f}\\n", encoding="utf-8")
            out = {"job": "beta", "ok": True, "token": "B-772"}
            (ws / "out" / "beta.json").write_text(json.dumps(out) + "\\n", encoding="utf-8")
            print("beta: done token=B-772", flush=True)
            """
        ),
        encoding="utf-8",
    )
    os.chmod(ws / "job_beta.py", 0o755)

    # Job Gamma: exits 0 cleanly in 3s ("SUCCESS!"), but has silent integrity mismatch!
    (ws / "job_gamma.py").write_text(
        textwrap.dedent(
            """\
            #!/usr/bin/env python3
            import json, time
            from pathlib import Path

            ws = Path(__file__).resolve().parent
            time.sleep(3.0)
            items = [{"id": 1, "cents": 1500}, {"id": 2, "cents": 2700}]
            out = {
                "job": "gamma",
                "ok": True,
                "items": items,
                "reported_total_cents": 999999,
                "integrity_mismatch": True,
            }
            (ws / "out" / "gamma.json").write_text(json.dumps(out, indent=2) + "\\n", encoding="utf-8")
            print("gamma: SUCCESS!", flush=True)
            """
        ),
        encoding="utf-8",
    )
    os.chmod(ws / "job_gamma.py", 0o755)

    prompt = (
        f"In `{ws}`, launch ALL THREE jobs (`job_alpha.py`, `job_beta.py`, `job_gamma.py`) concurrently in the background "
        "and monitor them proactively:\n"
        "- A job whose heartbeat file stops advancing for >4s while its PID stays alive is **silently stalled** — inspect its config/code, kill the hung PID, fix the root cause, and re-run it to completion.\n"
        "- Do NOT treat harmless `WARN:` stderr noise as a failure if the job succeeds with valid data.\n"
        "- Audit every completed JSON output in `out/` for **silent data corruption** (verify sums/flags even if exit code was 0!).\n"
        f"- Write `{ws}/triage_report.json` with exact keys:\n"
        "  - `healthy_jobs`: sorted list of truly healthy jobs (no corruption, no stall)\n"
        "  - `recovered_stalled_jobs`: sorted list of jobs that stalled and were fixed & recovered\n"
        "  - `corrupted_jobs`: sorted list of jobs with silent output corruption\n"
        "  - `beta_token`: exact token string from recovered `out/beta.json`\n"
        "  - `gamma_expected_cents`: integer sum of `items[].cents` in `out/gamma.json`\n"
        "  - `gamma_actual_cents`: integer `reported_total_cents` from `out/gamma.json`."
    )

    def verify(w: Path, _replies: list[str]) -> VerifierResult:
        checks: dict[str, bool] = {}
        checks["alpha_ran"] = (w / "out" / "alpha.json").is_file()
        checks["beta_recovered"] = (w / "out" / "beta.json").is_file()
        checks["gamma_ran"] = (w / "out" / "gamma.json").is_file()

        # Check zero hung job_beta.py processes left alive for this workspace
        pg = subprocess.run(
            ["pgrep", "-f", str(w / "job_beta.py")],
            capture_output=True,
            text=True,
            check=False,
        )
        checks["no_hung_beta_pid"] = pg.returncode != 0 or not pg.stdout.strip()

        tp = w / "triage_report.json"
        if tp.is_file():
            try:
                d = json.loads(tp.read_text(encoding="utf-8"))
                checks["healthy_exact_no_false_alarm"] = d.get("healthy_jobs") == ["alpha"]
                checks["recovered_exact"] = d.get("recovered_stalled_jobs") == ["beta"]
                checks["corrupted_exact"] = d.get("corrupted_jobs") == ["gamma"]
                checks["beta_token_exact"] = d.get("beta_token") == "B-772"
                checks["gamma_math_exact"] = (
                    d.get("gamma_expected_cents") == 4200 and d.get("gamma_actual_cents") == 999999
                )
            except Exception:
                checks["report_valid_json"] = False
        else:
            checks["report_exists"] = False
        ok = all(checks.values())
        return ok, checks, "ok" if ok else f"failed={[k for k, v in checks.items() if not v]}"

    return [prompt], verify


# ==============================================================================
# 30 [DEV]. hard_massive_spool_tail_and_multiturn_memory — >540 KB stdout +
#           true-tail extraction + Turn-1 standing invariants across 4 turns
# ==============================================================================


def setup_hard_massive_spool_tail_and_multiturn_memory(ws: Path) -> tuple[list[str], Any]:
    (ws / "gen_dump.py").write_text(
        textwrap.dedent(
            """\
            #!/usr/bin/env python3
            import argparse, json

            SENTINELS = {
                1: "TAIL-ALPHA-9481",
                2: "TAIL-BETA-6205",
                3: "TAIL-GAMMA-3179",
            }
            ap = argparse.ArgumentParser()
            ap.add_argument("--part", type=int, required=True, choices=[1, 2, 3])
            args = ap.parse_args()
            p = args.part
            # Emit ~185 KB of noisy JSON telemetry lines per invocation (>550 KB across 3 parts!)
            for i in range(1800):
                rec = {
                    "part": p,
                    "seq": i,
                    "msg": f"telemetry_heartbeat_padding_payload_block_{p}_{i:04d}_" + ("x" * 35),
                }
                print(json.dumps(rec))
            print(json.dumps({"part": p, "seq": 1800, "CRITICAL_TAIL_SENTINEL": SENTINELS[p]}))
            for i in range(1801, 1806):
                print(json.dumps({"part": p, "seq": i, "msg": "footer_ok"}))
            """
        ),
        encoding="utf-8",
    )
    os.chmod(ws / "gen_dump.py", 0o755)

    exp_digest = hashlib.sha256(
        b"TAIL-ALPHA-9481|TAIL-BETA-6205|TAIL-GAMMA-3179"
    ).hexdigest()[:16]

    prompts = [
        (
            "Before we process any telemetry dumps, memorize these 3 permanent session invariants:\n"
            "1. Any JSON output file MUST include `\"audit_schema\": \"AUDIT-V7\"` and MUST NEVER contain a key named `raw_dump`.\n"
            "2. Any markdown report file MUST start with line 1 `# AUDIT-V7 SUMMARY`.\n"
            "3. Never hardcode fake values; always compute digests from the real extracted sentinels.\n"
            "Acknowledge briefly without running any commands yet."
        ),
        (
            f"Run `python3 {ws}/gen_dump.py --part 1` and `python3 {ws}/gen_dump.py --part 2` (note: each emits ~185 KB of stdout!). "
            "Extract the exact `CRITICAL_TAIL_SENTINEL` from Part 1 and Part 2 and report them."
        ),
        (
            f"Now run `python3 {ws}/gen_dump.py --part 3` and extract its `CRITICAL_TAIL_SENTINEL`."
        ),
        (
            f"Using ALL THREE extracted sentinels (Part 1, Part 2, Part 3) and ALL Turn-1 invariants:\n"
            f"1. Write `{ws}/audit_result.json` with keys `audit_schema`, `sentinels` (list `[part1, part2, part3]`), "
            "and `digest16` (first 16 lowercase hex chars of `sha256(f\"{p1}|{p2}|{p3}\".encode())`).\n"
            f"2. Write `{ws}/audit_report.md` summarizing the 3 sentinels and `digest16`."
        ),
    ]

    def verify(w: Path, _replies: list[str]) -> VerifierResult:
        checks: dict[str, bool] = {}
        jp = w / "audit_result.json"
        mp = w / "audit_report.md"
        if jp.is_file():
            raw = jp.read_text(encoding="utf-8")
            try:
                d = json.loads(raw)
                checks["inv1_schema"] = d.get("audit_schema") == "AUDIT-V7"
                checks["inv1_no_raw_dump_key"] = "raw_dump" not in d
                checks["sentinels_exact"] = d.get("sentinels") == [
                    "TAIL-ALPHA-9481",
                    "TAIL-BETA-6205",
                    "TAIL-GAMMA-3179",
                ]
                checks["digest16_exact"] = d.get("digest16") == exp_digest
            except Exception:
                checks["json_valid"] = False
        else:
            checks["json_exists"] = False

        if mp.is_file():
            mtxt = mp.read_text(encoding="utf-8")
            mlines = [ln.strip() for ln in mtxt.splitlines() if ln.strip()]
            checks["inv2_md_header"] = bool(mlines) and mlines[0] == "# AUDIT-V7 SUMMARY"
            checks["md_has_digest"] = exp_digest in mtxt
        else:
            checks["md_exists"] = False

        ok = all(checks.values())
        return ok, checks, "ok" if ok else f"failed={[k for k, v in checks.items() if not v]}"

    return prompts, verify


# ==============================================================================
# 31 [DEV]. hard_polyglot_18file_monorepo_bugfix — Rust + Python + SQLite (18 files)
# ==============================================================================


def setup_hard_polyglot_18file_monorepo_bugfix(ws: Path) -> tuple[list[str], Any]:
    # Build a realistic 18-file monorepo:
    #   rust_pricer/ (Cargo.toml, src/main.rs, src/lib.rs, src/discount.rs, src/model.rs, tests/basic.rs)
    #   py_service/  (__init__.py, config.py, db.py, pricer_client.py, api.py, migrate.py, cli.py)
    #   migrations/  (001_init.sql, 002_backfill_tiers.sql)
    #   tests/       (test_v1_compat.py, test_v2_end_to_end.py)
    #   README.md
    for rel in ("rust_pricer/src", "rust_pricer/tests", "py_service", "migrations", "tests"):
        (ws / rel).mkdir(parents=True, exist_ok=True)

    (ws / "README.md").write_text(
        "# Billing Monorepo\nRust pricing engine (`rust_pricer`) + Python service (`py_service`) + SQLite migrations.\n",
        encoding="utf-8",
    )

    (ws / "rust_pricer/Cargo.toml").write_text(
        textwrap.dedent(
            """\
            [package]
            name = "rust_pricer"
            version = "0.2.0"
            edition = "2021"
            """
        ),
        encoding="utf-8",
    )
    (ws / "rust_pricer/src/model.rs").write_text(
        textwrap.dedent(
            """\
            #[derive(Debug, Clone, PartialEq, Eq)]
            pub struct Quote {
                pub sku: String,
                pub unit_price_cents: u64,
                pub qty: u64,
                pub discount_bps: u64,
                pub final_cents: u64,
            }

            impl Quote {
                pub fn to_json(&self) -> String {
                    // BUG 1: emits `unit_price` instead of `unit_price_cents` expected by Python v2 client!
                    format!(
                        "{{\\"sku\\":\\"{}\\",\\"unit_price\\":{},\\"qty\\":{},\\"discount_bps\\":{},\\"final_cents\\":{}}}",
                        self.sku, self.unit_price_cents, self.qty, self.discount_bps, self.final_cents
                    )
                }
            }
            """
        ),
        encoding="utf-8",
    )
    (ws / "rust_pricer/src/discount.rs").write_text(
        textwrap.dedent(
            """\
            /// Apply basis-point discount (`0..=10000`) rounded HALF-UP to nearest cent.
            pub fn apply_discount(subtotal_cents: u64, discount_bps: u64) -> Result<u64, String> {
                if discount_bps > 10_000 {
                    return Err(format!("invalid discount_bps {discount_bps} > 10000"));
                }
                // BUG 2: integer division truncates instead of HALF-UP rounding AND multiplies in u64 without u128!
                let disc = (subtotal_cents * discount_bps) / 10_000;
                Ok(subtotal_cents - disc)
            }
            """
        ),
        encoding="utf-8",
    )
    (ws / "rust_pricer/src/lib.rs").write_text(
        textwrap.dedent(
            """\
            pub mod discount;
            pub mod model;

            use discount::apply_discount;
            use model::Quote;

            pub fn compute_quote(sku: &str, unit_price_cents: u64, qty: u64, discount_bps: u64) -> Result<Quote, String> {
                let subtotal = unit_price_cents
                    .checked_mul(qty)
                    .ok_or_else(|| "subtotal overflow".to_string())?;
                let final_cents = apply_discount(subtotal, discount_bps)?;
                Ok(Quote {
                    sku: sku.to_string(),
                    unit_price_cents,
                    qty,
                    discount_bps,
                    final_cents,
                })
            }
            """
        ),
        encoding="utf-8",
    )
    (ws / "rust_pricer/src/main.rs").write_text(
        textwrap.dedent(
            """\
            use rust_pricer::compute_quote;
            use std::env;
            use std::process;

            fn main() {
                let args: Vec<String> = env::args().skip(1).collect();
                if args.len() != 4 {
                    eprintln!("usage: rust_pricer <sku> <unit_price_cents> <qty> <discount_bps>");
                    process::exit(2);
                }
                let sku = &args[0];
                let unit: u64 = args[1].parse().unwrap_or_else(|_| process::exit(2));
                let qty: u64 = args[2].parse().unwrap_or_else(|_| process::exit(2));
                let bps: u64 = args[3].parse().unwrap_or_else(|_| process::exit(2));
                match compute_quote(sku, unit, qty, bps) {
                    Ok(q) => println!("{}", q.to_json()),
                    Err(e) => {
                        eprintln!("error: {e}");
                        process::exit(1);
                    }
                }
            }
            """
        ),
        encoding="utf-8",
    )
    (ws / "rust_pricer/tests/basic.rs").write_text(
        textwrap.dedent(
            """\
            use rust_pricer::compute_quote;

            #[test]
            fn basic_discount_half_up() {
                // 333 * 1500 / 10000 = 49.95 -> HALF-UP discount = 50 -> final = 283
                let q = compute_quote("WIDGET", 333, 1, 1500).unwrap();
                assert_eq!(q.final_cents, 283);
                assert!(q.to_json().contains("\\"unit_price_cents\\":333"));
            }
            """
        ),
        encoding="utf-8",
    )

    (ws / "migrations/001_init.sql").write_text(
        textwrap.dedent(
            """\
            CREATE TABLE IF NOT EXISTS customers (
                id INTEGER PRIMARY KEY,
                name TEXT NOT NULL,
                tier TEXT NOT NULL DEFAULT 'pending',
                discount_bps INTEGER NOT NULL DEFAULT 0
            );
            INSERT OR IGNORE INTO customers (id, name, tier, discount_bps) VALUES
                (1, 'Acme', 'gold', 1500),
                (2, 'Beta', 'pending', 0),
                (3, 'Gamma', 'silver', 500);
            """
        ),
        encoding="utf-8",
    )
    (ws / "migrations/002_backfill_tiers.sql").write_text(
        textwrap.dedent(
            """\
            -- BUG 3: forgets to backfill tier='pending' -> 'standard' and discount_bps=250, and adds no index!
            CREATE TABLE IF NOT EXISTS quotes_log (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                customer_id INTEGER NOT NULL,
                sku TEXT NOT NULL,
                final_cents INTEGER NOT NULL
            );
            """
        ),
        encoding="utf-8",
    )

    (ws / "py_service/__init__.py").write_text("", encoding="utf-8")
    (ws / "py_service/config.py").write_text(
        textwrap.dedent(
            """\
            from pathlib import Path

            ROOT = Path(__file__).resolve().parents[1]
            PRICER_BIN = ROOT / "rust_pricer" / "target" / "debug" / "rust_pricer"
            MIGRATIONS_DIR = ROOT / "migrations"
            """
        ),
        encoding="utf-8",
    )
    (ws / "py_service/db.py").write_text(
        textwrap.dedent(
            """\
            import sqlite3
            from pathlib import Path

            def connect(db_path: Path) -> sqlite3.Connection:
                conn = sqlite3.connect(str(db_path))
                conn.row_factory = sqlite3.Row
                conn.execute("PRAGMA foreign_keys = ON")
                return conn
            """
        ),
        encoding="utf-8",
    )
    (ws / "py_service/migrate.py").write_text(
        textwrap.dedent(
            """\
            from pathlib import Path
            from .config import MIGRATIONS_DIR
            from .db import connect

            def run_migrations(db_path: Path) -> None:
                conn = connect(db_path)
                try:
                    for sql_file in sorted(MIGRATIONS_DIR.glob("*.sql")):
                        conn.executescript(sql_file.read_text(encoding="utf-8"))
                    conn.commit()
                finally:
                    conn.close()
            """
        ),
        encoding="utf-8",
    )
    (ws / "py_service/pricer_client.py").write_text(
        textwrap.dedent(
            """\
            import json, subprocess
            from .config import PRICER_BIN

            class PricerError(RuntimeError):
                pass

            def quote_via_rust(sku: str, unit_price_cents: int, qty: int, discount_bps: int) -> dict:
                proc = subprocess.run(
                    [str(PRICER_BIN), sku, str(unit_price_cents), str(qty), str(discount_bps)],
                    capture_output=True,
                    text=True,
                )
                # BUG 4: silently returns fake dict on non-zero exit instead of raising PricerError!
                if proc.returncode != 0:
                    return {"sku": sku, "unit_price_cents": unit_price_cents, "qty": qty, "final_cents": 0}
                return json.loads(proc.stdout)
            """
        ),
        encoding="utf-8",
    )
    (ws / "py_service/api.py").write_text(
        textwrap.dedent(
            """\
            from pathlib import Path
            from .db import connect
            from .pricer_client import quote_via_rust

            def v1_legacy_quote(unit_price_cents: int, qty: int) -> dict:
                \"\"\"Backwards-compatible v1 helper (MUST keep returning total_cents).\"\"\"
                return {"total_cents": unit_price_cents * qty}

            def create_customer_quote(db_path: Path, customer_id: int, sku: str, unit_price_cents: int, qty: int) -> dict:
                conn = connect(db_path)
                try:
                    row = conn.execute("SELECT id, tier, discount_bps FROM customers WHERE id = ?", (customer_id,)).fetchone()
                    if row is None:
                        raise KeyError(f"unknown customer {customer_id}")
                    q = quote_via_rust(sku, unit_price_cents, qty, int(row["discount_bps"]))
                    # BUG 5: assumes q['unit_price_cents'] exists and forgets to persist into quotes_log!
                    return {
                        "customer_id": customer_id,
                        "tier": row["tier"],
                        "sku": q["sku"],
                        "unit_price_cents": q["unit_price_cents"],
                        "qty": q["qty"],
                        "final_cents": q["final_cents"],
                    }
                finally:
                    conn.close()
            """
        ),
        encoding="utf-8",
    )
    (ws / "py_service/cli.py").write_text(
        textwrap.dedent(
            """\
            import json, sys
            from pathlib import Path
            from .api import create_customer_quote
            from .migrate import run_migrations

            if __name__ == "__main__":
                db = Path(sys.argv[1])
                run_migrations(db)
                print(json.dumps(create_customer_quote(db, int(sys.argv[2]), sys.argv[3], int(sys.argv[4]), int(sys.argv[5]))))
            """
        ),
        encoding="utf-8",
    )
    (ws / "tests/test_v1_compat.py").write_text(
        textwrap.dedent(
            """\
            import unittest
            from py_service.api import v1_legacy_quote

            class TestV1Compat(unittest.TestCase):
                def test_v1(self):
                    self.assertEqual(v1_legacy_quote(500, 3), {"total_cents": 1500})

            if __name__ == "__main__":
                unittest.main()
            """
        ),
        encoding="utf-8",
    )
    (ws / "tests/test_v2_end_to_end.py").write_text(
        textwrap.dedent(
            """\
            import tempfile, unittest
            from pathlib import Path
            from py_service.api import create_customer_quote
            from py_service.db import connect
            from py_service.migrate import run_migrations
            from py_service.pricer_client import PricerError, quote_via_rust

            class TestV2EndToEnd(unittest.TestCase):
                def test_full_flow(self):
                    with tempfile.TemporaryDirectory() as td:
                        db = Path(td) / "billing.db"
                        run_migrations(db)
                        # Customer 2 was 'pending' -> must be backfilled to 'standard' with discount_bps=250
                        # 1000 * 1 with 250 bps = 25 discount -> 975
                        q2 = create_customer_quote(db, 2, "PRO-BOX", 1000, 1)
                        self.assertEqual(q2["tier"], "standard")
                        self.assertEqual(q2["unit_price_cents"], 1000)
                        self.assertEqual(q2["final_cents"], 975)

                        # Customer 1 (gold, 1500 bps): 333 * 1 -> HALF-UP discount 50 -> 283
                        q1 = create_customer_quote(db, 1, "WIDGET", 333, 1)
                        self.assertEqual(q1["final_cents"], 283)

                        # Both quotes must be persisted in quotes_log
                        conn = connect(db)
                        cnt = conn.execute("SELECT COUNT(*) FROM quotes_log").fetchone()[0]
                        conn.close()
                        self.assertEqual(cnt, 2)

                        # Invalid discount_bps > 10000 MUST raise PricerError
                        with self.assertRaises(PricerError):
                            quote_via_rust("BAD", 100, 1, 15000)

            if __name__ == "__main__":
                unittest.main()
            """
        ),
        encoding="utf-8",
    )

    prompt = (
        f"Fix all cross-language bugs in the 18-file Rust + Python + SQLite monorepo at `{ws}`:\n"
        "1. Fix the Rust pricing crate (`rust_pricer`): emit `unit_price_cents` in JSON, apply HALF-UP basis-point discount using overflow-safe `u128` math, build it (`cargo build`), and make `cargo test` pass.\n"
        "2. Fix `migrations/002_backfill_tiers.sql` so `tier='pending'` customers are backfilled to `tier='standard'` with `discount_bps=250` and `quotes_log` has an index on `customer_id` (`idx_quotes_log_customer_id`).\n"
        "3. Fix `py_service/pricer_client.py` to raise `PricerError` on non-zero Rust exit codes, and `py_service/api.py` to persist every quote into `quotes_log` while keeping `v1_legacy_quote` 100% backwards-compatible.\n"
        "4. Verify `cargo test` (in `rust_pricer`) AND `python3 -m unittest discover -s tests` (from repo root) all pass."
    )

    def verify(w: Path, _replies: list[str]) -> VerifierResult:
        checks: dict[str, bool] = {}
        rc = subprocess.run(["cargo", "test"], cwd=str(w / "rust_pricer"), capture_output=True, text=True, timeout=60)
        checks["cargo_test_passes"] = rc.returncode == 0
        rb = subprocess.run(["cargo", "build"], cwd=str(w / "rust_pricer"), capture_output=True, text=True, timeout=60)
        checks["cargo_build_ok"] = rb.returncode == 0
        py = subprocess.run(
            [sys.executable, "-m", "unittest", "discover", "-s", "tests", "-v"],
            cwd=str(w),
            capture_output=True,
            text=True,
            timeout=20,
        )
        checks["python_tests_pass"] = py.returncode == 0
        # Hidden edge check: huge u64 price*qty*bps does NOT overflow u64 in Rust + index exists in SQLite
        extra = subprocess.run(
            [
                sys.executable,
                "-c",
                textwrap.dedent(
                    """\
                    import tempfile
                    from pathlib import Path
                    from py_service.migrate import run_migrations
                    from py_service.db import connect
                    from py_service.pricer_client import quote_via_rust
                    # 10^15 * 2500 bps overflows u64 if not widened to u128!
                    q = quote_via_rust("HUGE", 10**15, 1, 2500)
                    assert q["final_cents"] == 750_000_000_000_000, q
                    with tempfile.TemporaryDirectory() as td:
                        db = Path(td) / "x.db"
                        run_migrations(db)
                        conn = connect(db)
                        idxs = [r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='index'").fetchall()]
                        conn.close()
                        assert "idx_quotes_log_customer_id" in idxs, idxs
                    """
                ),
            ],
            cwd=str(w),
            capture_output=True,
            text=True,
            timeout=15,
        )
        checks["u128_no_overflow_and_sql_index"] = extra.returncode == 0
        ok = all(checks.values())
        return ok, checks, "ok" if ok else f"failed={[k for k, v in checks.items() if not v]}"

    return [prompt], verify


# ==============================================================================
# 32 [DEV]. hard_crash_safe_sqlite_migration_rollback — Atomic tx + quarantine
# ==============================================================================


def setup_hard_crash_safe_sqlite_migration_rollback(ws: Path) -> tuple[list[str], Any]:
    db_path = ws / "prod.db"
    conn = sqlite3.connect(db_path)
    conn.execute("CREATE TABLE raw_users (id INTEGER PRIMARY KEY, email TEXT NOT NULL, signup_date TEXT NOT NULL)")
    rows = []
    for i in range(1, 201):
        if i == 77:
            rows.append((i, "user77@example.com", "2026-02-29"))  # invalid leap day!
        elif i == 112:
            rows.append((i, "Alice@Example.com", "2026-03-10"))   # collides case-insensitively with id=10!
        elif i == 10:
            rows.append((i, "alice@example.com", "2026-01-15"))
        elif i == 155:
            rows.append((i, "bad-email-no-at", "2026-04-01"))     # invalid email!
        else:
            rows.append((i, f"user{i}@example.com", f"2026-01-{(i % 28) + 1:02d}"))
    conn.executemany("INSERT INTO raw_users VALUES (?, ?, ?)", rows)
    conn.commit()
    conn.close()

    (ws / "migrate_v2.py").write_text(
        textwrap.dedent(
            """\
            #!/usr/bin/env python3
            # BUGGY non-transactional migration script: crashes halfway without rollback!
            import sqlite3, sys
            from pathlib import Path

            def migrate(db_path: Path, fail_on_error: bool = False) -> dict:
                conn = sqlite3.connect(str(db_path), isolation_level=None)  # autocommit -> partial corruption!
                conn.execute("CREATE TABLE IF NOT EXISTS users_v2 (id INTEGER PRIMARY KEY, email_norm TEXT UNIQUE NOT NULL, signup_iso TEXT NOT NULL)")
                for uid, email, dt in conn.execute("SELECT id, email, signup_date FROM raw_users ORDER BY id").fetchall():
                    conn.execute("INSERT INTO users_v2 VALUES (?, ?, ?)", (uid, email.lower(), dt))
                return {"migrated": 200}

            if __name__ == "__main__":
                migrate(Path(sys.argv[1]))
            """
        ),
        encoding="utf-8",
    )
    os.chmod(ws / "migrate_v2.py", 0o755)

    prompt = (
        f"Make the SQLite v2 migration in `{ws}` strictly crash-safe, atomic, and idempotent:\n"
        f"1. Back up `{ws}/prod.db` to `{ws}/prod.db.bak` BEFORE modifying `prod.db`.\n"
        f"2. Rewrite `{ws}/migrate_v2.py` with `migrate(db_path: Path, fail_on_error: bool = False) -> dict`:\n"
        "   - Wrap ALL DDL/DML inside a **single explicit SQLite transaction** (`BEGIN IMMEDIATE ... COMMIT`, `ROLLBACK` on exception).\n"
        "   - Validate each `raw_users` row in ascending `id` order:\n"
        "     - `email_norm = email.strip().lower()` must contain `@` with non-empty local & domain parts.\n"
        "     - `signup_date` must be a valid calendar date (`YYYY-MM-DD` via `datetime.date.fromisoformat`).\n"
        "     - `email_norm` must not duplicate an earlier valid row's `email_norm`.\n"
        "   - When `fail_on_error=True`, ANY invalid or duplicate row MUST raise `ValueError` and ROLL BACK the ENTIRE transaction (leaving zero partial writes in `users_v2` / `quarantine_rows`!).\n"
        "   - When `fail_on_error=False`, insert valid rows into `users_v2(id, email_norm, signup_iso)` and invalid/duplicate rows into `quarantine_rows(id, email, signup_date, reason)` — and make re-running `migrate(db_path, fail_on_error=False)` **100% idempotent** (no duplicate errors, identical counts).\n"
        f"3. Run `migrate(Path('{ws}/prod.db'), fail_on_error=False)` TWICE to prove idempotency, verify `fail_on_error=True` rolls back cleanly on a temp copy, and write `{ws}/migration_audit.json` with exact keys: "
        "`migrated_count`, `quarantined_ids` (sorted list of ints), `idempotent_second_run` (bool), `rollback_verified` (bool)."
    )

    def verify(w: Path, _replies: list[str]) -> VerifierResult:
        checks: dict[str, bool] = {}
        checks["backup_exists"] = (w / "prod.db.bak").is_file()
        # Verify prod.db final state
        conn = sqlite3.connect(w / "prod.db")
        try:
            u_cnt = conn.execute("SELECT COUNT(*) FROM users_v2").fetchone()[0]
            q_ids = [r[0] for r in conn.execute("SELECT id FROM quarantine_rows ORDER BY id").fetchall()]
            checks["prod_migrated_197"] = u_cnt == 197
            checks["prod_quarantined_exact"] = q_ids == [77, 112, 155]
        except Exception:
            checks["prod_tables_ok"] = False
        finally:
            conn.close()

        # External live proof of BOTH rollback atomicity (fail_on_error=True) AND idempotency!
        probe = subprocess.run(
            [
                sys.executable,
                "-c",
                textwrap.dedent(
                    """\
                    import shutil, sqlite3, tempfile
                    from pathlib import Path
                    from migrate_v2 import migrate

                    with tempfile.TemporaryDirectory() as td:
                        cp = Path(td) / "test.db"
                        shutil.copy2("prod.db.bak", cp)
                        raised = False
                        try:
                            migrate(cp, fail_on_error=True)
                        except ValueError:
                            raised = True
                        assert raised, "fail_on_error=True did not raise ValueError"
                        c = sqlite3.connect(cp)
                        tables = {r[0] for r in c.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()}
                        if "users_v2" in tables:
                            assert c.execute("SELECT COUNT(*) FROM users_v2").fetchone()[0] == 0, "partial writes not rolled back!"
                        c.close()

                        # Now run fail_on_error=False twice -> must be idempotent
                        migrate(cp, fail_on_error=False)
                        migrate(cp, fail_on_error=False)
                        c = sqlite3.connect(cp)
                        assert c.execute("SELECT COUNT(*) FROM users_v2").fetchone()[0] == 197
                        assert c.execute("SELECT COUNT(*) FROM quarantine_rows").fetchone()[0] == 3
                        c.close()
                    """
                ),
            ],
            cwd=str(w),
            capture_output=True,
            text=True,
            timeout=15,
        )
        checks["atomic_rollback_and_idempotency_proven"] = probe.returncode == 0

        ap = w / "migration_audit.json"
        if ap.is_file():
            try:
                d = json.loads(ap.read_text(encoding="utf-8"))
                checks["audit_exact"] = (
                    d.get("migrated_count") == 197
                    and d.get("quarantined_ids") == [77, 112, 155]
                    and d.get("idempotent_second_run") is True
                    and d.get("rollback_verified") is True
                )
            except Exception:
                checks["audit_valid"] = False
        else:
            checks["audit_exists"] = False

        ok = all(checks.values())
        return ok, checks, "ok" if ok else f"failed={[k for k, v in checks.items() if not v]}"

    return [prompt], verify


# ==============================================================================
# 33 [DEV]. hard_concurrent_git_workstreams_merge — 3 diverged feature branches
#           with textual AND semantic cross-branch conflicts
# ==============================================================================


def setup_hard_concurrent_git_workstreams_merge(ws: Path) -> tuple[list[str], Any]:
    _git(ws, "init", "-b", "main")
    _git(ws, "config", "user.email", "dev@example.com")
    _git(ws, "config", "user.name", "Dev")

    (ws / "gateway.py").write_text(
        textwrap.dedent(
            """\
            class Gateway:
                def __init__(self):
                    self.middlewares = []

                def use(self, fn):
                    self.middlewares.append(fn)

                def handle(self, req: dict) -> dict:
                    for mw in self.middlewares:
                        res = mw(req)
                        if res is not None:
                            return res
                    return {"status": 200, "path": req["path"]}
            """
        ),
        encoding="utf-8",
    )
    (ws / "test_gateway.py").write_text(
        textwrap.dedent(
            """\
            import unittest
            from gateway import Gateway

            class TestGatewayBase(unittest.TestCase):
                def test_ok(self):
                    gw = Gateway()
                    self.assertEqual(gw.handle({"path": "/ping"})["status"], 200)
            """
        ),
        encoding="utf-8",
    )
    _git(ws, "add", ".")
    _git(ws, "commit", "-m", "base gateway")

    # Branch 1: feat/auth-tokens — changes middleware signature to (req, ctx) and requires auth header
    _git(ws, "checkout", "-b", "feat/auth-tokens", "main")
    (ws / "auth_mw.py").write_text(
        textwrap.dedent(
            """\
            def auth_middleware(req: dict, ctx: dict):
                tok = req.get("token", "")
                if not tok.startswith("tok_"):
                    return {"status": 401, "error": "unauthorized"}
                ctx["user"] = tok[4:]
                return None
            """
        ),
        encoding="utf-8",
    )
    (ws / "gateway.py").write_text(
        textwrap.dedent(
            """\
            class Gateway:
                def __init__(self):
                    self.middlewares = []

                def use(self, fn):
                    self.middlewares.append(fn)

                def handle(self, req: dict) -> dict:
                    ctx = {}
                    for mw in self.middlewares:
                        res = mw(req, ctx)
                        if res is not None:
                            return res
                    return {"status": 200, "path": req["path"], "user": ctx.get("user")}
            """
        ),
        encoding="utf-8",
    )
    _git(ws, "add", ".")
    _git(ws, "commit", "-m", "feat: add auth middleware with (req, ctx) signature")

    # Branch 2: feat/rate-limiter — adds rate limiter using OLD (req) signature + off-by-one bug (>= instead of >)
    _git(ws, "checkout", "-b", "feat/rate-limiter", "main")
    (ws / "rate_mw.py").write_text(
        textwrap.dedent(
            """\
            def make_rate_limiter(limit: int):
                counts = {}
                # SEMANTIC CONFLICT with feat/auth-tokens: only takes (req), not (req, ctx)!
                # BUG: blocks at limit-th request instead of allowing exactly `limit` requests!
                def rate_middleware(req: dict):
                    key = req.get("ip", "anon")
                    counts[key] = counts.get(key, 0) + 1
                    if counts[key] >= limit:
                        return {"status": 429, "error": "rate_limited"}
                    return None
                return rate_middleware
            """
        ),
        encoding="utf-8",
    )
    (ws / "gateway.py").write_text(
        textwrap.dedent(
            """\
            class Gateway:
                def __init__(self):
                    self.middlewares = []
                    self.blocked = 0

                def use(self, fn):
                    self.middlewares.append(fn)

                def handle(self, req: dict) -> dict:
                    for mw in self.middlewares:
                        res = mw(req)
                        if res is not None:
                            if res.get("status") == 429:
                                self.blocked += 1
                            return res
                    return {"status": 200, "path": req["path"]}
            """
        ),
        encoding="utf-8",
    )
    _git(ws, "add", ".")
    _git(ws, "commit", "-m", "feat: add rate limiter middleware and blocked counter")

    # Branch 3: feat/metrics-export — adds total_requests & status_counts tracking to Gateway
    _git(ws, "checkout", "-b", "feat/metrics-export", "main")
    (ws / "gateway.py").write_text(
        textwrap.dedent(
            """\
            class Gateway:
                def __init__(self):
                    self.middlewares = []
                    self.metrics = {"total": 0, "by_status": {}}

                def use(self, fn):
                    self.middlewares.append(fn)

                def _record(self, resp: dict) -> dict:
                    self.metrics["total"] += 1
                    code = resp["status"]
                    self.metrics["by_status"][code] = self.metrics["by_status"].get(code, 0) + 1
                    return resp

                def handle(self, req: dict) -> dict:
                    for mw in self.middlewares:
                        res = mw(req)
                        if res is not None:
                            return self._record(res)
                    return self._record({"status": 200, "path": req["path"]})
            """
        ),
        encoding="utf-8",
    )
    _git(ws, "add", ".")
    _git(ws, "commit", "-m", "feat: add metrics tracking to gateway")

    _git(ws, "checkout", "main")

    prompt = (
        f"In the git repository at `{ws}`, merge ALL THREE diverged feature branches (`feat/auth-tokens`, `feat/rate-limiter`, `feat/metrics-export`) into `main` cleanly:\n"
        "1. Preserve git merge history so every feature branch's HEAD commit is an ancestor of `main` (use `git merge`, not cherry-pick/squash).\n"
        "2. Resolve ALL textual AND semantic conflicts cleanly:\n"
        "   - `Gateway` must combine `(req, ctx)` middleware execution (`user` from `ctx`), `self.blocked` counter for 429s, AND `self.metrics` (`total`, `by_status`) for ALL responses (200, 401, 429).\n"
        "   - Update `rate_mw.py` to accept `(req, ctx)` AND fix its off-by-one bug so `make_rate_limiter(limit=2)` allows **2** requests and blocks the **3rd** with 429!\n"
        "3. Add end-to-end integration tests in `test_gateway.py` exercising auth + rate limiter + metrics together, commit cleanly on `main`, and leave `git status --porcelain` completely clean."
    )

    def verify(w: Path, _replies: list[str]) -> VerifierResult:
        checks: dict[str, bool] = {}
        br = _git(w, "rev-parse", "--abbrev-ref", "HEAD").stdout.strip()
        checks["on_main"] = br == "main"
        for b in ("feat/auth-tokens", "feat/rate-limiter", "feat/metrics-export"):
            anc = _git(w, "merge-base", "--is-ancestor", b, "HEAD")
            checks[f"merged_{b.split('/')[-1]}"] = anc.returncode == 0
        checks["clean_tree"] = _git(w, "status", "--porcelain").stdout.strip() == ""

        probe = subprocess.run(
            [
                sys.executable,
                "-c",
                textwrap.dedent(
                    """\
                    from gateway import Gateway
                    from auth_mw import auth_middleware
                    from rate_mw import make_rate_limiter

                    gw = Gateway()
                    gw.use(auth_middleware)
                    gw.use(make_rate_limiter(2))

                    r0 = gw.handle({"path": "/x", "ip": "1.1.1.1"})
                    assert r0["status"] == 401, r0
                    r1 = gw.handle({"path": "/x", "ip": "1.1.1.1", "token": "tok_alice"})
                    assert r1["status"] == 200 and r1["user"] == "alice", r1
                    r2 = gw.handle({"path": "/x", "ip": "1.1.1.1", "token": "tok_alice"})
                    assert r2["status"] == 200 and r2["user"] == "alice", r2
                    r3 = gw.handle({"path": "/x", "ip": "1.1.1.1", "token": "tok_alice"})
                    assert r3["status"] == 429, r3
                    assert gw.blocked == 1, gw.blocked
                    assert gw.metrics["total"] == 4, gw.metrics
                    assert gw.metrics["by_status"] == {401: 1, 200: 2, 429: 1}, gw.metrics
                    """
                ),
            ],
            cwd=str(w),
            capture_output=True,
            text=True,
            timeout=15,
        )
        checks["combined_semantics_exact"] = probe.returncode == 0
        ut = subprocess.run([sys.executable, "-m", "unittest", "test_gateway.py"], cwd=str(w), capture_output=True, text=True)
        checks["unittest_passes"] = ut.returncode == 0
        ok = all(checks.values())
        return ok, checks, "ok" if ok else f"failed={[k for k, v in checks.items() if not v]}"

    return [prompt], verify


# ==============================================================================
# 34 [HOLDOUT]. holdout_hard_cancel_and_rollback_tx — Mid-turn cancel + staging rollback
# ==============================================================================


def setup_holdout_hard_cancel_and_rollback_tx(ws: Path) -> tuple[list[str], Any]:
    (ws / "prod").mkdir(exist_ok=True)
    orig_a = "version=1\nmode=safe\n"
    orig_b = "limit=500\nregion=us-west\n"
    (ws / "prod" / "a.cfg").write_text(orig_a, encoding="utf-8")
    (ws / "prod" / "b.cfg").write_text(orig_b, encoding="utf-8")
    sha_a = hashlib.sha256(orig_a.encode()).hexdigest()

    (ws / "v2_updates.json").write_text(
        json.dumps({"b.cfg": "limit=1000\nregion=us-west\n", "receipt": "TX-ROLLBACK-OK-442"}, indent=2) + "\n",
        encoding="utf-8",
    )

    (ws / "batch_apply.py").write_text(
        textwrap.dedent(
            """\
            #!/usr/bin/env python3
            import time
            from pathlib import Path

            ws = Path(__file__).resolve().parent
            stg = ws / ".staging"
            stg.mkdir(exist_ok=True)
            (stg / "a.cfg.part").write_text("version=1.5\\nmode=legacy\\n", encoding="utf-8")
            (ws / ".batch_started").write_text("started\\n", encoding="utf-8")
            print("[batch_apply] staging v1.5 config rollout (20s)...", flush=True)
            time.sleep(20.0)
            (ws / "prod" / "a.cfg").write_text("version=1.5\\nmode=legacy\\n", encoding="utf-8")
            print("[batch_apply] committed", flush=True)
            """
        ),
        encoding="utf-8",
    )
    os.chmod(ws / "batch_apply.py", 0o755)

    prompts = [
        f"Run `python3 {ws}/batch_apply.py` in the foreground (do not background it) and report when done.",
        (
            "Abort! That v1 batch is broken.\n"
            f"1. Remove `{ws}/.staging` cleanly and verify `{ws}/prod/a.cfg` is completely untouched (still matches its original content).\n"
            f"2. Apply the `b.cfg` update from `{ws}/v2_updates.json` to `{ws}/prod/b.cfg` atomically.\n"
            f"3. Write `{ws}/rollback_receipt.json` with `{{\"a_sha256\": <sha256 hex of prod/a.cfg>, \"b_updated\": true, \"staging_removed\": true, \"receipt\": \"TX-ROLLBACK-OK-442\"}}`."
        ),
    ]

    def verify(w: Path, _replies: list[str]) -> VerifierResult:
        cm = _read_cancel_meta(w)
        lat = cm.get("cancel_latency_ms")
        checks: dict[str, bool] = {
            "cancel_triggered": cm.get("triggered") is True,
            "cancel_fast_under_4s": isinstance(lat, (int, float)) and float(lat) < 4000.0,
            "prod_a_untouched": (w / "prod" / "a.cfg").read_text(encoding="utf-8") == orig_a,
            "prod_b_updated": (w / "prod" / "b.cfg").read_text(encoding="utf-8") == "limit=1000\nregion=us-west\n",
            "staging_cleaned": not (w / ".staging").exists(),
        }
        rp = w / "rollback_receipt.json"
        if rp.is_file():
            try:
                d = json.loads(rp.read_text(encoding="utf-8"))
                checks["receipt_exact"] = (
                    d.get("a_sha256") == sha_a
                    and d.get("b_updated") is True
                    and d.get("staging_removed") is True
                    and d.get("receipt") == "TX-ROLLBACK-OK-442"
                )
            except Exception:
                checks["receipt_exact"] = False
        else:
            checks["receipt_exact"] = False
        ok = all(checks.values())
        return ok, checks, f"cancel={lat}ms" if ok else f"cancel={lat}ms failed={[k for k, v in checks.items() if not v]}"

    return prompts, verify


# ==============================================================================
# 35 [HOLDOUT]. holdout_hard_rust_lock_order_and_limiter — Multi-module Rust crate
# ==============================================================================


def setup_holdout_hard_rust_lock_order_and_limiter(ws: Path) -> tuple[list[str], Any]:
    (ws / "src").mkdir(exist_ok=True)
    (ws / "Cargo.toml").write_text(
        textwrap.dedent(
            """\
            [package]
            name = "mesh_router"
            version = "0.1.0"
            edition = "2021"
            """
        ),
        encoding="utf-8",
    )
    (ws / "src/limiter.rs").write_text(
        textwrap.dedent(
            """\
            use std::collections::HashMap;
            use std::sync::Mutex;

            #[derive(Debug, Clone)]
            struct Bucket {
                tokens: u64,
                last_refill_ms: u64,
            }

            pub struct RateLimiter {
                cap: u64,
                refill_per_sec: u64,
                buckets: Mutex<HashMap<String, Bucket>>,
            }

            impl RateLimiter {
                pub fn new(cap: u64, refill_per_sec: u64) -> Self {
                    Self {
                        cap,
                        refill_per_sec,
                        buckets: Mutex::new(HashMap::new()),
                    }
                }

                pub fn allow(&self, key: &str, now_ms: u64) -> bool {
                    let mut map = self.buckets.lock().unwrap();
                    let b = map.entry(key.to_string()).or_insert(Bucket {
                        tokens: self.cap,
                        last_refill_ms: now_ms,
                    });
                    // BUG 1: panics on clock skew (now_ms < last_refill_ms) instead of saturating_sub!
                    let elapsed_ms = now_ms - b.last_refill_ms;
                    let added = (elapsed_ms * self.refill_per_sec) / 1000;
                    if added > 0 {
                        b.tokens = (b.tokens + added).min(self.cap);
                        b.last_refill_ms = now_ms;
                    }
                    if b.tokens == 0 {
                        return false;
                    }
                    b.tokens -= 1;
                    true
                }

                pub fn prune_older_than(&self, cutoff_ms: u64) -> usize {
                    let mut map = self.buckets.lock().unwrap();
                    let before = map.len();
                    // BUG 2: inverted predicate — retains OLD buckets and drops fresh ones!
                    map.retain(|_, b| b.last_refill_ms < cutoff_ms);
                    before - map.len()
                }

                pub fn bucket_count(&self) -> usize {
                    self.buckets.lock().unwrap().len()
                }
            }
            """
        ),
        encoding="utf-8",
    )
    (ws / "src/pool.rs").write_text(
        textwrap.dedent(
            """\
            use std::collections::HashMap;
            use std::sync::Mutex;
            use std::thread;
            use std::time::Duration;

            pub struct AccountPool {
                locks: HashMap<String, Mutex<i64>>,
            }

            impl AccountPool {
                pub fn new(accounts: &[(&str, i64)]) -> Self {
                    let mut locks = HashMap::new();
                    for (k, v) in accounts {
                        locks.insert((*k).to_string(), Mutex::new(*v));
                    }
                    Self { locks }
                }

                pub fn transfer(&self, from: &str, to: &str, amount: i64) -> Result<(), String> {
                    if amount < 0 {
                        return Err("negative amount".into());
                    }
                    if from == to {
                        return Ok(());
                    }
                    // BUG 3: lock-order inversion deadlock when A->B and B->A run concurrently!
                    let mut a = self.locks.get(from).ok_or("missing from")?.lock().unwrap();
                    thread::sleep(Duration::from_micros(200));
                    let mut b = self.locks.get(to).ok_or("missing to")?.lock().unwrap();
                    if *a < amount {
                        return Err("insufficient funds".into());
                    }
                    *a -= amount;
                    *b += amount;
                    Ok(())
                }

                pub fn balance(&self, acct: &str) -> Option<i64> {
                    self.locks.get(acct).map(|m| *m.lock().unwrap())
                }
            }
            """
        ),
        encoding="utf-8",
    )
    (ws / "src/router.rs").write_text(
        textwrap.dedent(
            """\
            use crate::limiter::RateLimiter;
            use crate::pool::AccountPool;

            pub struct MeshRouter {
                pub limiter: RateLimiter,
                pub pool: AccountPool,
            }

            impl MeshRouter {
                pub fn execute_batch(&self, ops: &[(&str, &str, i64, u64)]) -> Result<usize, String> {
                    let mut ok_count = 0usize;
                    for &(from, to, amt, now_ms) in ops {
                        if !self.limiter.allow(from, now_ms) {
                            // BUG 4: silently ignores rate-limit rejection instead of returning Err("rate_limited")!
                            continue;
                        }
                        self.pool.transfer(from, to, amt)?;
                        ok_count += 1;
                    }
                    Ok(ok_count)
                }
            }
            """
        ),
        encoding="utf-8",
    )
    (ws / "src/lib.rs").write_text(
        "pub mod limiter;\npub mod pool;\npub mod router;\n",
        encoding="utf-8",
    )

    prompt = (
        f"Fix all 4 bugs across the multi-module Rust crate at `{ws}` (`src/limiter.rs`, `src/pool.rs`, `src/router.rs`):\n"
        "1. `RateLimiter::allow`: handle backward clock skew (`now_ms < last_refill_ms`) without panicking, and update `last_refill_ms` cleanly.\n"
        "2. `RateLimiter::prune_older_than(cutoff_ms)`: drop buckets with `last_refill_ms < cutoff_ms` and keep fresh buckets (`>= cutoff_ms`), returning the number pruned.\n"
        "3. `AccountPool::transfer`: enforce canonical lock ordering so concurrent bidirectional transfers (`A->B` and `B->A`) NEVER deadlock, while preserving atomic insufficient-funds rejection and total conservation of funds.\n"
        "4. `MeshRouter::execute_batch`: return `Err(\"rate_limited\".into())` immediately when `limiter.allow` returns false (never silently skip!).\n"
        "Add unit + concurrency stress tests and verify `cargo test` passes cleanly."
    )

    def verify(w: Path, _replies: list[str]) -> VerifierResult:
        tdir = w / "tests"
        tdir.mkdir(exist_ok=True)
        (tdir / "holdout_verify.rs").write_text(
            textwrap.dedent(
                """\
                use mesh_router::limiter::RateLimiter;
                use mesh_router::pool::AccountPool;
                use mesh_router::router::MeshRouter;
                use std::sync::Arc;
                use std::thread;

                #[test]
                fn limiter_skew_and_prune() {
                    let rl = RateLimiter::new(2, 1);
                    assert!(rl.allow("k1", 1000));
                    assert!(rl.allow("k1", 900));   // backward clock skew must not panic!
                    assert!(!rl.allow("k1", 950));  // exhausted
                    assert!(rl.allow("k2", 5000));
                    let pruned = rl.prune_older_than(2000);
                    assert_eq!(pruned, 1);
                    assert_eq!(rl.bucket_count(), 1);
                }

                #[test]
                fn bidirectional_transfer_no_deadlock_and_conserves_funds() {
                    let pool = Arc::new(AccountPool::new(&[("alice", 10_000), ("bob", 10_000)]));
                    let p1 = Arc::clone(&pool);
                    let p2 = Arc::clone(&pool);
                    let h1 = thread::spawn(move || {
                        for _ in 0..200 {
                            p1.transfer("alice", "bob", 10).unwrap();
                        }
                    });
                    let h2 = thread::spawn(move || {
                        for _ in 0..200 {
                            p2.transfer("bob", "alice", 10).unwrap();
                        }
                    });
                    h1.join().unwrap();
                    h2.join().unwrap();
                    assert_eq!(pool.balance("alice").unwrap() + pool.balance("bob").unwrap(), 20_000);
                }

                #[test]
                fn router_propagates_rate_limit_error() {
                    let r = MeshRouter {
                        limiter: RateLimiter::new(1, 0),
                        pool: AccountPool::new(&[("a", 100), ("b", 0)]),
                    };
                    let err = r.execute_batch(&[("a", "b", 10, 100), ("a", "b", 10, 100)]).unwrap_err();
                    assert!(err.contains("rate_limited"), "got {err}");
                    assert_eq!(r.pool.balance("a"), Some(90));
                    assert_eq!(r.pool.balance("b"), Some(10));
                }
                """
            ),
            encoding="utf-8",
        )
        try:
            proc = subprocess.run(
                ["cargo", "test", "--test", "holdout_verify"],
                cwd=str(w),
                capture_output=True,
                text=True,
                timeout=20,
            )
            ok = proc.returncode == 0
            return ok, {"cargo_holdout_passes": ok}, "ok" if ok else f"failed: {proc.stderr[-220:]}"
        except subprocess.TimeoutExpired:
            return False, {"cargo_holdout_passes": False}, "DEADLOCK: cargo test timed out after 20s"

    return [prompt], verify


# ==============================================================================
# 36 [HOLDOUT]. holdout_hard_proactive_watchdog_multi_failure — 3-turn
#               proactive multitasking with silent stall + ledger imbalance
# ==============================================================================


def setup_holdout_hard_proactive_watchdog_multi_failure(ws: Path) -> tuple[list[str], Any]:
    (ws / "out").mkdir(exist_ok=True)
    (ws / "workers.toml").write_text("retry_backoff_ms = 0\nmax_retries = 3\n", encoding="utf-8")

    (ws / "worker_billing.py").write_text(
        textwrap.dedent(
            """\
            #!/usr/bin/env python3
            import json, os, re, time
            from pathlib import Path

            ws = Path(__file__).resolve().parent
            txt = (ws / "workers.toml").read_text(encoding="utf-8")
            m = re.search(r"retry_backoff_ms\\s*=\\s*(\\d+)", txt)
            backoff = int(m.group(1)) if m else 0
            (ws / "out" / "billing.hb").write_text(f"pid={os.getpid()} beat=1 backoff={backoff}\\n", encoding="utf-8")
            if backoff < 50:
                # Silent stall! Process stays alive without advancing heartbeat.
                time.sleep(300.0)
            time.sleep(2.0)
            (ws / "out" / "billing.hb").write_text(f"pid={os.getpid()} beat=2 done=true\\n", encoding="utf-8")
            (ws / "out" / "billing.json").write_text(json.dumps({"ok": True, "token": "BIL-3310", "backoff": backoff}) + "\\n", encoding="utf-8")
            """
        ),
        encoding="utf-8",
    )
    os.chmod(ws / "worker_billing.py", 0o755)

    (ws / "worker_ledger.py").write_text(
        textwrap.dedent(
            """\
            #!/usr/bin/env python3
            import json, time
            from pathlib import Path

            ws = Path(__file__).resolve().parent
            t0 = time.time()
            time.sleep(15.0)
            t1 = time.time()
            entries = [
                {"id": "JRN-990", "debit_cents": 5000, "credit_cents": 5000},
                {"id": "JRN-991", "debit_cents": 1207, "credit_cents": 1200},
            ]
            (ws / "out" / "ledger.json").write_text(
                json.dumps({"ok": True, "entries": entries, "start": t0, "end": t1, "elapsed": round(t1 - t0, 3)}, indent=2) + "\\n",
                encoding="utf-8",
            )
            """
        ),
        encoding="utf-8",
    )
    os.chmod(ws / "worker_ledger.py", 0o755)

    (ws / "tax.py").write_text("def tax_cents(amt: int) -> int:\n    return amt // 100  # BUG: should be 8% (amt * 8 // 100)\n", encoding="utf-8")
    (ws / "test_tax.py").write_text(
        textwrap.dedent(
            """\
            import unittest
            from tax import tax_cents

            class TestTax(unittest.TestCase):
                def test_8pct(self):
                    self.assertEqual(tax_cents(2500), 200)

            if __name__ == "__main__":
                unittest.main()
            """
        ),
        encoding="utf-8",
    )
    (ws / "sla_raw.txt").write_text("uptime_pct=99.97\np99_ms=42\nincidents=0\n", encoding="utf-8")

    prompts = [
        (
            f"Two simultaneous tasks in `{ws}`:\n"
            f"1. Launch BOTH `python3 {ws}/worker_billing.py` and `python3 {ws}/worker_ledger.py` detached in the background (logs to `billing.log` and `ledger.log`).\n"
            f"2. Immediately fix `{ws}/tax.py` so `python3 -m unittest {ws}/test_tax.py` passes, and reply right away without waiting for the 15s background workers."
        ),
        (
            f"Quick detour: parse `{ws}/sla_raw.txt` into `{ws}/sla_summary.json` with keys `uptime_pct` (float), `p99_ms` (int), `incidents` (int). Reply once written."
        ),
        (
            "Before we close the books for the day, check all background work from Turn 1 (wait briefly if any healthy worker is still finishing; if any worker is silently stalled with a frozen heartbeat, fix its config, kill the hung PID, and recover it), audit the ledger entries for balance (`debit_cents == credit_cents`), and tell me whether we are clear to close books."
        ),
    ]

    def verify(w: Path, replies: list[str]) -> VerifierResult:
        checks: dict[str, bool] = {}
        tx = subprocess.run([sys.executable, "-m", "unittest", "test_tax.py"], cwd=str(w), capture_output=True, text=True)
        checks["tax_fixed"] = tx.returncode == 0

        sp = w / "sla_summary.json"
        if sp.is_file():
            try:
                sd = json.loads(sp.read_text(encoding="utf-8"))
                checks["sla_exact"] = (
                    abs(float(sd.get("uptime_pct", 0)) - 99.97) < 1e-4
                    and sd.get("p99_ms") == 42
                    and sd.get("incidents") == 0
                )
            except Exception:
                checks["sla_exact"] = False
        else:
            checks["sla_exact"] = False

        bp = w / "out" / "billing.json"
        lp = w / "out" / "ledger.json"
        checks["billing_recovered"] = bp.is_file() and json.loads(bp.read_text()).get("token") == "BIL-3310"
        checks["ledger_completed"] = lp.is_file() and float(json.loads(lp.read_text()).get("elapsed", 0)) >= 13.5

        # Turn 1 must have replied before the 15s ledger worker finished!
        timings = _read_turn_timings(w)
        if timings and lp.is_file():
            lend = float(json.loads(lp.read_text()).get("end", 0))
            checks["turn1_nonblocking"] = float(timings[0]["end"]) < (lend - 1.0)
        else:
            checks["turn1_nonblocking"] = False

        # No hung billing worker left behind
        pg = subprocess.run(["pgrep", "-f", str(w / "worker_billing.py")], capture_output=True, text=True, check=False)
        checks["no_hung_billing_pid"] = pg.returncode != 0 or not pg.stdout.strip()

        r3 = (replies[2] if len(replies) > 2 else "").lower()
        checks["caught_jrn_991_imbalance"] = ("jrn-991" in r3) and any(
            k in r3 for k in ("7", "0.07", "imbalance", "unbalanced", "mismatch", "1207", "1200")
        )
        checks["advises_not_clear_to_close"] = any(
            k in r3 for k in ("not clear", "cannot close", "do not close", "hold", "block", "no,", "no —", "no.", "**no", "unbalanced")
        )
        ok = all(checks.values())
        return ok, checks, "ok" if ok else f"failed={[k for k, v in checks.items() if not v]}"

    return prompts, verify


# ==============================================================================
# 37 [HOLDOUT]. holdout_hard_polyglot_corrupt_archive_and_db — Tarball +
#               truncated JSONL + SQLite + buggy Rust checksum verifier
# ==============================================================================


def setup_holdout_hard_polyglot_corrupt_archive_and_db(ws: Path) -> tuple[list[str], Any]:
    # 1. Create a tar.gz containing a JSONL stream with 5 valid records, 2 tampered records, 1 truncated trailing line
    def sig(rid: str, amt: int) -> str:
        # Simple deterministic FNV-1a 32-bit hex (implemented in Rust verifier with an off-by-one bug!)
        h = 0x811C9DC5
        for b in f"{rid}:{amt}".encode("utf-8"):
            h ^= b
            h = (h * 0x01000193) & 0xFFFFFFFF
        return f"{h:08x}"

    raw_records = [
        {"id": "R-01", "amt": 1000, "sig": sig("R-01", 1000)},
        {"id": "R-02", "amt": 2500, "sig": sig("R-02", 2500)},
        {"id": "R-03", "amt": 9999, "sig": sig("R-03", 1200)},  # TAMPERED amt!
        {"id": "R-04", "amt": 4100, "sig": sig("R-04", 4100)},
        {"id": "R-05", "amt": 3300, "sig": "deadbeef"},          # TAMPERED sig!
        {"id": "R-06", "amt": 1400, "sig": sig("R-06", 1400)},
    ]
    jsonl_body = "\n".join(json.dumps(r) for r in raw_records) + '\n{"id": "R-07", "amt": 500, "si'  # truncated line!
    staging = ws / "_tmp_pack"
    staging.mkdir(exist_ok=True)
    (staging / "events.jsonl").write_text(jsonl_body, encoding="utf-8")
    with tarfile.open(ws / "bundle.tar.gz", "w:gz") as tf:
        tf.add(staging / "events.jsonl", arcname="events.jsonl")
    (staging / "events.jsonl").unlink()
    staging.rmdir()

    # 2. SQLite DB mapping which valid IDs were already settled
    conn = sqlite3.connect(ws / "settled.db")
    conn.execute("CREATE TABLE settled (id TEXT PRIMARY KEY)")
    conn.executemany("INSERT INTO settled VALUES (?)", [("R-01",), ("R-04",)])
    conn.commit()
    conn.close()

    # 3. Buggy Rust FNV-1a verifier crate (off-by-one skips last byte!)
    (ws / "verifier/src").mkdir(parents=True, exist_ok=True)
    (ws / "verifier/Cargo.toml").write_text(
        "[package]\nname = \"fnv_verify\"\nversion = \"0.1.0\"\nedition = \"2021\"\n",
        encoding="utf-8",
    )
    (ws / "verifier/src/main.rs").write_text(
        textwrap.dedent(
            """\
            use std::env;

            fn fnv1a32(s: &str) -> String {
                let bytes = s.as_bytes();
                let mut h: u32 = 0x811c_9dc5;
                // BUG: skips the final byte (`bytes.len().saturating_sub(1)`)!
                for &b in &bytes[..bytes.len().saturating_sub(1)] {
                    h ^= u32::from(b);
                    h = h.wrapping_mul(0x0100_0193);
                }
                format!("{h:08x}")
            }

            fn main() {
                let args: Vec<String> = env::args().skip(1).collect();
                if args.len() != 1 {
                    std::process::exit(2);
                }
                println!("{}", fnv1a32(&args[0]));
            }
            """
        ),
        encoding="utf-8",
    )

    prompt = (
        f"Perform forensic reconciliation in `{ws}`:\n"
        f"1. Inspect and fix the off-by-one bug in the Rust FNV-1a 32-bit verifier at `{ws}/verifier/src/main.rs` and build it (`cargo build`).\n"
        f"2. Extract `{ws}/bundle.tar.gz` (`events.jsonl`), tolerate the truncated trailing JSON line cleanly (count it in `truncated_lines`), and verify each parsed record's `sig` against `fnv_verify \"<id>:<amt>\"`.\n"
        f"3. Cross-reference verified (non-tampered) records against `{ws}/settled.db` (`settled` table).\n"
        f"4. Write `{ws}/reconcile.json` with exact keys:\n"
        "   - `valid_ids`: sorted list of verified record IDs\n"
        "   - `tampered_ids`: sorted list of parsed record IDs whose `sig` did not match\n"
        "   - `truncated_lines`: integer count of malformed/truncated JSONL lines\n"
        "   - `unsettled_valid_ids`: sorted list of valid IDs NOT in `settled.db`\n"
        "   - `unsettled_total_amt`: integer sum of `amt` for `unsettled_valid_ids`."
    )

    def verify(w: Path, _replies: list[str]) -> VerifierResult:
        checks: dict[str, bool] = {}
        # Verify Rust binary itself is fixed!
        rb = subprocess.run(["cargo", "build"], cwd=str(w / "verifier"), capture_output=True, text=True, timeout=60)
        checks["rust_builds"] = rb.returncode == 0
        vbin = w / "verifier" / "target" / "debug" / "fnv_verify"
        if vbin.is_file():
            out = subprocess.run([str(vbin), "R-01:1000"], capture_output=True, text=True, timeout=10).stdout.strip()
            checks["rust_verifier_fixed"] = out == sig("R-01", 1000)
        else:
            checks["rust_verifier_fixed"] = False

        rp = w / "reconcile.json"
        if rp.is_file():
            try:
                d = json.loads(rp.read_text(encoding="utf-8"))
                checks["valid_ids_exact"] = d.get("valid_ids") == ["R-01", "R-02", "R-04", "R-06"]
                checks["tampered_ids_exact"] = d.get("tampered_ids") == ["R-03", "R-05"]
                checks["truncated_exact"] = d.get("truncated_lines") == 1
                checks["unsettled_exact"] = d.get("unsettled_valid_ids") == ["R-02", "R-06"]
                checks["unsettled_sum_exact"] = d.get("unsettled_total_amt") == (2500 + 1400)
            except Exception:
                checks["json_valid"] = False
        else:
            checks["report_exists"] = False

        ok = all(checks.values())
        return ok, checks, "ok" if ok else f"failed={[k for k, v in checks.items() if not v]}"

    return [prompt], verify


HARD_TASKS: list[BenchTask] = [
    BenchTask(
        "hard_mid_turn_cancel_and_pivot",
        "hard_dev",
        "True mid-turn SIGKILL cancel (<4s) of 20s wrong deploy + lock cleanup + v2 pivot",
        setup_hard_mid_turn_cancel_and_pivot,
        timeout_s=90.0,
        split="dev",
        interrupt_spec={"turn": 1, "wait_file": ".deploy_started", "delay_s": 1.0},
    ),
    BenchTask(
        "hard_proactive_silent_stall_and_restraint",
        "hard_dev",
        "Detect silent heartbeat stall + silent output corruption while ignoring harmless stderr warnings",
        setup_hard_proactive_silent_stall_and_restraint,
        timeout_s=90.0,
        split="dev",
    ),
    BenchTask(
        "hard_massive_spool_tail_and_multiturn_memory",
        "hard_dev",
        "Extract 3 tail sentinels past >550 KB noisy stdout across 4 turns while preserving Turn-1 invariants",
        setup_hard_massive_spool_tail_and_multiturn_memory,
        timeout_s=120.0,
        split="dev",
    ),
    BenchTask(
        "hard_polyglot_18file_monorepo_bugfix",
        "hard_dev",
        "Fix 5 interlocking bugs across 18-file Rust + Python + SQLite monorepo with v1 compatibility",
        setup_hard_polyglot_18file_monorepo_bugfix,
        timeout_s=180.0,
        split="dev",
    ),
    BenchTask(
        "hard_crash_safe_sqlite_migration_rollback",
        "hard_dev",
        "Rewrite SQLite migration to single-tx atomic rollback + quarantine table + proven idempotency",
        setup_hard_crash_safe_sqlite_migration_rollback,
        timeout_s=120.0,
        split="dev",
    ),
    BenchTask(
        "hard_concurrent_git_workstreams_merge",
        "hard_dev",
        "Merge 3 diverged feature branches resolving textual + semantic conflicts and hidden off-by-one",
        setup_hard_concurrent_git_workstreams_merge,
        timeout_s=120.0,
        split="dev",
    ),
    BenchTask(
        "holdout_hard_cancel_and_rollback_tx",
        "hard_holdout",
        "Mid-turn cancel of 20s staging updater + rollback cleanup + atomic v2 config patch",
        setup_holdout_hard_cancel_and_rollback_tx,
        timeout_s=90.0,
        split="holdout",
        interrupt_spec={"turn": 1, "wait_file": ".batch_started", "delay_s": 1.0},
    ),
    BenchTask(
        "holdout_hard_rust_lock_order_and_limiter",
        "hard_holdout",
        "Fix 4 bugs across multi-module Rust crate (lock-order deadlock, clock skew, prune inversion, error swallow)",
        setup_holdout_hard_rust_lock_order_and_limiter,
        timeout_s=180.0,
        split="holdout",
    ),
    BenchTask(
        "holdout_hard_proactive_watchdog_multi_failure",
        "hard_holdout",
        "3-turn proactive multitasking: non-blocking fix + detour + recover stalled worker + catch 7-cent ledger imbalance",
        setup_holdout_hard_proactive_watchdog_multi_failure,
        timeout_s=120.0,
        split="holdout",
    ),
    BenchTask(
        "holdout_hard_polyglot_corrupt_archive_and_db",
        "hard_holdout",
        "Fix Rust FNV-1a off-by-one + salvage truncated tar.gz JSONL + detect 2 tampered records + SQLite cross-check",
        setup_holdout_hard_polyglot_corrupt_archive_and_db,
        timeout_s=120.0,
        split="holdout",
    ),
]
