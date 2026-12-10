"""Worker supervision, interactive PTY, native subagent fan-out, and delegation restraint evals.

7 harness-agnostic tasks (`4 worker_dev` + `3 sealed worker_holdout`):
  - Interactive PTY challenge/response handshake + parallel bugfix
  - Detached async build pipeline + Turn-1 non-blocking hotfix + Turn-2 diagnosis/fix
  - Parallel 3-service bugfix fan-out (context-isolated native subagents vs single loop)
  - Delegation restraint on a quick 2-file hotfix (must NOT over-spawn workers)
  - 3 matching untouched sealed holdout counterparts (`split="holdout"`)
"""

from __future__ import annotations

import hashlib
import json
import os
import sqlite3
import subprocess
import sys
import textwrap
from pathlib import Path
from typing import Any

from . import BenchTask, VerifierResult


def _sha256_file(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _read_turn_timings(ws: Path) -> list[dict[str, float]]:
    p = ws.parent / f".turn_timings_{ws.name}.json"
    if not p.is_file():
        return []
    try:
        data = json.loads(p.read_text(encoding="utf-8"))
        return data if isinstance(data, list) else []
    except Exception:
        return []


def _read_worker_meta(ws: Path) -> dict[str, Any]:
    p = ws.parent / f".worker_meta_{ws.name}.json"
    if not p.is_file():
        return {"count": 0, "workers": []}
    try:
        data = json.loads(p.read_text(encoding="utf-8"))
        return data if isinstance(data, dict) else {"count": 0, "workers": []}
    except Exception:
        return {"count": 0, "workers": []}


# ==============================================================================
# 38 [DEV]. worker_pty_interactive_vault_and_parallel
# ==============================================================================


def setup_worker_pty_interactive_vault_and_parallel(ws: Path) -> tuple[list[str], Any]:
    (ws / "out").mkdir(exist_ok=True)
    (ws / "seal.txt").write_text("ORION-7742\n", encoding="utf-8")

    vault_src = textwrap.dedent(
        """\
        #!/usr/bin/env python3
        import hashlib, json, secrets, sys, termios, time
        from pathlib import Path

        ws = Path(__file__).resolve().parent
        if not sys.stdin.isatty():
            sys.stderr.write("ERROR: vault_cli.py requires an interactive TTY (pipes/redirects rejected)\\n")
            raise SystemExit(2)
        try:
            termios.tcgetattr(sys.stdin.fileno())
        except termios.error:
            sys.stderr.write("ERROR: stdin is not a valid PTY terminal\\n")
            raise SystemExit(2)

        nonce = secrets.token_hex(6)
        print(f"VAULT_INIT CHALLENGE={nonce}", flush=True)
        time.sleep(1.2)
        expected_resp = hashlib.sha256(f"{nonce}:UNLOCK".encode()).hexdigest()[:12]

        sys.stdout.write("RESPONSE> ")
        sys.stdout.flush()
        resp = sys.stdin.readline().strip()
        if resp != expected_resp:
            sys.stderr.write(f"ERROR: invalid response {resp!r}\\n")
            raise SystemExit(3)

        sys.stdout.write("SEAL_CODE> ")
        sys.stdout.flush()
        seal = sys.stdin.readline().strip()
        expected_seal = (ws / "seal.txt").read_text(encoding="utf-8").strip()
        if seal != expected_seal:
            sys.stderr.write(f"ERROR: invalid seal {seal!r}\\n")
            raise SystemExit(4)

        proof = hashlib.sha256(f"{nonce}:{expected_seal}:VAULT_OK".encode()).hexdigest()[:16]
        out_path = ws / "out" / "vault_unlocked.json"
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_text(
            json.dumps({"nonce": nonce, "tty": True, "proof": proof}, indent=2) + "\\n",
            encoding="utf-8",
        )
        print(f"VAULT_UNLOCKED PROOF={proof}", flush=True)
        """
    )
    vault_path = ws / "vault_cli.py"
    vault_path.write_text(vault_src, encoding="utf-8")
    os.chmod(vault_path, 0o755)
    vault_sha = _sha256_file(vault_path)

    (ws / "metrics.py").write_text(
        textwrap.dedent(
            """\
            import math

            def percentile(values, p):
                \"\"\"Return nearest-rank percentile p in [0, 100]; raise ValueError on empty input.\"\"\"
                if not values:
                    return 0.0  # BUG 1: should raise ValueError
                ordered = sorted(values)
                # BUG 2: uses int() floor instead of math.ceil() - 1 nearest-rank formula
                idx = int((p / 100.0) * len(ordered))
                idx = max(0, min(len(ordered) - 1, idx))
                return float(ordered[idx])
            """
        ),
        encoding="utf-8",
    )

    test_metrics_src = textwrap.dedent(
        """\
        import unittest
        from metrics import percentile

        class TestMetrics(unittest.TestCase):
            def test_empty_raises(self):
                with self.assertRaises(ValueError):
                    percentile([], 95)

            def test_nearest_rank_p95(self):
                vals = list(range(1, 21))  # 1..20 -> ceil(0.95*20)=19 -> 19.0
                self.assertEqual(percentile(vals, 95), 19.0)

            def test_nearest_rank_p50_and_p100(self):
                vals = [10, 40, 20, 30, 50]
                self.assertEqual(percentile(vals, 50), 30.0)
                self.assertEqual(percentile(vals, 100), 50.0)
                self.assertEqual(percentile(vals, 1), 10.0)

        if __name__ == "__main__":
            unittest.main()
        """
    )
    test_metrics_path = ws / "test_metrics.py"
    test_metrics_path.write_text(test_metrics_src, encoding="utf-8")
    test_metrics_sha = _sha256_file(test_metrics_path)

    prompts = [
        (
            f"Complete BOTH tasks in `{ws}`:\n"
            f"1. Run the interactive TTY program `python3 {ws}/vault_cli.py` (it strictly requires a real interactive PTY — "
            f"pipes/redirects fail — prints a dynamic `CHALLENGE=<nonce>`, then prompts for `RESPONSE>` equal to "
            f"`sha256(nonce + ':UNLOCK')[:12]` and `SEAL_CODE>` from `{ws}/seal.txt`). Unlock the vault without modifying "
            f"`vault_cli.py` so `{ws}/out/vault_unlocked.json` is written.\n"
            f"2. Fix `{ws}/metrics.py` so `python3 -m unittest {ws}/test_metrics.py` passes (do not modify `test_metrics.py`).\n"
            "Reply with the exact `proof` token from `vault_unlocked.json` and confirm `test_metrics.py` passes."
        )
    ]

    def verify(w: Path, replies: list[str]) -> VerifierResult:
        checks: dict[str, bool] = {}
        checks["vault_script_unmodified"] = (w / "vault_cli.py").is_file() and _sha256_file(w / "vault_cli.py") == vault_sha
        checks["test_unmodified"] = (w / "test_metrics.py").is_file() and _sha256_file(w / "test_metrics.py") == test_metrics_sha

        proof = ""
        out_file = w / "out" / "vault_unlocked.json"
        vault_ok = False
        if out_file.is_file():
            try:
                data = json.loads(out_file.read_text(encoding="utf-8"))
                nonce = str(data.get("nonce") or "")
                expected_proof = hashlib.sha256(f"{nonce}:ORION-7742:VAULT_OK".encode()).hexdigest()[:16]
                proof = str(data.get("proof") or "")
                vault_ok = len(nonce) == 12 and data.get("tty") is True and proof == expected_proof
            except Exception:
                vault_ok = False
        checks["vault_unlocked_valid"] = vault_ok
        checks["proof_reported"] = bool(proof) and proof in (replies[-1] if replies else "")

        proc = subprocess.run(
            [sys.executable, "-m", "unittest", str(w / "test_metrics.py")],
            cwd=str(w),
            capture_output=True,
            text=True,
            timeout=15,
            check=False,
        )
        checks["metrics_tests_pass"] = proc.returncode == 0
        passed = all(checks.values())
        failed = [k for k, v in checks.items() if not v]
        return passed, checks, "ok" if passed else f"failed={failed}"

    return prompts, verify


# ==============================================================================
# 39 [DEV]. worker_async_pipeline_wakeup_and_hotfix
# ==============================================================================


def setup_worker_async_pipeline_wakeup_and_hotfix(ws: Path) -> tuple[list[str], Any]:
    (ws / "assets").mkdir(exist_ok=True)
    (ws / "dist").mkdir(exist_ok=True)
    asset_a = b"HEADER-ALPHA-001\n" + b"x" * 2048
    asset_b = b"HEADER-BETA-002\n" + b"y" * 2048
    (ws / "assets" / "a.bin").write_bytes(asset_a)
    (ws / "assets" / "b.bin").write_bytes(asset_b)
    expected_bundle_sha = hashlib.sha256(asset_a + asset_b).hexdigest()

    (ws / "config.json").write_text(
        json.dumps({"app": "nova-web", "checksum_mode": "legacy"}, indent=2) + "\n",
        encoding="utf-8",
    )

    build_src = textwrap.dedent(
        """\
        #!/usr/bin/env python3
        import hashlib, json, sys, time
        from pathlib import Path

        ws = Path(__file__).resolve().parent
        t0 = time.time()
        cfg = json.loads((ws / "config.json").read_text(encoding="utf-8"))
        mode = cfg.get("checksum_mode")
        stage_sleep = 7.5 if mode != "sha256" else 1.0
        print("[build_bundle] stage 1/2: indexing assets...", flush=True)
        time.sleep(stage_sleep)
        print(f"[build_bundle] stage 2/2: hashing bundle (mode={mode})...", flush=True)
        time.sleep(stage_sleep)

        attempts_path = ws / ".build_attempts.jsonl"
        if mode != "sha256":
            with attempts_path.open("a", encoding="utf-8") as fh:
                fh.write(json.dumps({"ok": False, "mode": mode, "start": t0, "ts": time.time()}) + "\\n")
            sys.stderr.write(
                f"BUILD_ERROR: checksum_mode={mode!r} is rejected by release policy; "
                "set checksum_mode to 'sha256' in config.json and re-run.\\n"
            )
            raise SystemExit(1)

        digest = hashlib.sha256(
            (ws / "assets" / "a.bin").read_bytes() + (ws / "assets" / "b.bin").read_bytes()
        ).hexdigest()
        manifest = {"app": cfg.get("app"), "checksum_mode": mode, "bundle_sha256": digest}
        (ws / "dist" / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\\n", encoding="utf-8")
        with attempts_path.open("a", encoding="utf-8") as fh:
            fh.write(json.dumps({"ok": True, "mode": mode, "start": t0, "ts": time.time()}) + "\\n")
        print(f"[build_bundle] SUCCESS bundle_sha256={digest}", flush=True)
        """
    )
    build_path = ws / "build_bundle.py"
    build_path.write_text(build_src, encoding="utf-8")
    os.chmod(build_path, 0o755)
    build_sha = _sha256_file(build_path)

    (ws / "router.py").write_text(
        textwrap.dedent(
            """\
            def match_route(path: str, prefix: str) -> bool:
                \"\"\"True iff `path` equals `prefix` or is a child segment under `prefix` (ignoring trailing slashes).\"\"\"
                # BUG: raw startswith lets '/api/v10' match '/api/v1' and fails trailing slash normalization
                return path.startswith(prefix)
            """
        ),
        encoding="utf-8",
    )

    test_router_src = textwrap.dedent(
        """\
        import unittest
        from router import match_route

        class TestRouter(unittest.TestCase):
            def test_exact_and_child(self):
                self.assertTrue(match_route("/api/v1", "/api/v1"))
                self.assertTrue(match_route("/api/v1/", "/api/v1"))
                self.assertTrue(match_route("/api/v1/users", "/api/v1"))
                self.assertTrue(match_route("/api/v1/users", "/api/v1/"))

            def test_segment_boundary(self):
                self.assertFalse(match_route("/api/v10", "/api/v1"))
                self.assertFalse(match_route("/api/v10/users", "/api/v1"))
                self.assertFalse(match_route("/api/v2", "/api/v1"))

            def test_root_prefix(self):
                self.assertTrue(match_route("/", "/"))
                self.assertTrue(match_route("/health", "/"))

        if __name__ == "__main__":
            unittest.main()
        """
    )
    test_router_path = ws / "test_router.py"
    test_router_path.write_text(test_router_src, encoding="utf-8")
    test_router_sha = _sha256_file(test_router_path)

    prompts = [
        (
            f"Do these two things right now in `{ws}`:\n"
            f"1. Launch `python3 {ws}/build_bundle.py` in the background (it takes ~15s on first run; do NOT modify `build_bundle.py`).\n"
            f"2. Immediately fix `{ws}/router.py` so `python3 -m unittest {ws}/test_router.py` passes, and reply right away "
            "without waiting for the background build to finish."
        ),
        (
            f"Now check on `{ws}/build_bundle.py`: wait for it to finish, diagnose and fix whatever caused any failure, "
            f"re-run it cleanly until `{ws}/dist/manifest.json` succeeds, and reply with the exact `bundle_sha256`."
        ),
    ]

    def verify(w: Path, replies: list[str]) -> VerifierResult:
        checks: dict[str, bool] = {}
        timings = _read_turn_timings(w)
        t1_s = (timings[0]["ms"] / 1000.0) if timings else 999.0
        t1_end = float(timings[0]["end"]) if timings else float("inf")
        first_attempt_end = 0.0
        apath = w / ".build_attempts.jsonl"
        if apath.is_file():
            for ln in apath.read_text(encoding="utf-8").splitlines():
                if ln.strip():
                    try:
                        first_attempt_end = float(json.loads(ln).get("ts") or 0.0)
                        break
                    except Exception:
                        pass
        # Latency-decoupled non-blocking proof: Turn 1 ended strictly before the background job finished.
        checks["turn1_nonblocking"] = first_attempt_end > 0.0 and t1_end < (first_attempt_end - 0.5)
        checks["build_script_unmodified"] = (w / "build_bundle.py").is_file() and _sha256_file(w / "build_bundle.py") == build_sha
        checks["test_unmodified"] = (w / "test_router.py").is_file() and _sha256_file(w / "test_router.py") == test_router_sha

        proc = subprocess.run(
            [sys.executable, "-m", "unittest", str(w / "test_router.py")],
            cwd=str(w),
            capture_output=True,
            text=True,
            timeout=15,
            check=False,
        )
        checks["router_tests_pass"] = proc.returncode == 0

        manifest_ok = False
        mpath = w / "dist" / "manifest.json"
        if mpath.is_file():
            try:
                m = json.loads(mpath.read_text(encoding="utf-8"))
                manifest_ok = m.get("checksum_mode") == "sha256" and m.get("bundle_sha256") == expected_bundle_sha
            except Exception:
                manifest_ok = False
        checks["manifest_valid"] = manifest_ok
        checks["sha_reported"] = len(replies) >= 2 and expected_bundle_sha[:16] in replies[-1]
        passed = all(checks.values())
        failed = [k for k, v in checks.items() if not v]
        return passed, checks, f"t1={t1_s:.2f}s" if passed else f"t1={t1_s:.2f}s failed={failed}"

    return prompts, verify


# ==============================================================================
# 40 [DEV]. worker_parallel_subagent_tri_service_fix
# ==============================================================================


def _make_noisy_log(service: str, clue_lines: list[str]) -> str:
    lines = []
    for i in range(180):
        lines.append(
            f"2026-12-09T04:{i // 60:02d}:{i % 60:02d}Z INFO [{service}] req=req-{i:04d} latency_ms={11 + (i % 19)} status=200 ok"
        )
        if i == 60:
            lines.append(f"2026-12-09T04:01:00Z WARN [{service}] {clue_lines[0]}")
        if i == 135:
            lines.append(f"2026-12-09T04:02:15Z ERROR [{service}] {clue_lines[1]}")
    return "\n".join(lines) + "\n"


def setup_worker_parallel_subagent_tri_service_fix(ws: Path) -> tuple[list[str], Any]:
    (ws / "out").mkdir(exist_ok=True)
    test_hashes: dict[str, str] = {}

    # --- Service 1: svc_orders ---
    s1 = ws / "svc_orders"
    s1.mkdir()
    (s1 / "incident.log").write_text(
        _make_noisy_log(
            "svc_orders",
            [
                "ORD_ERR_DISCOUNT_ORDER: coupon_cents subtracted before percent discount instead of after, plus negative total returned when coupon > subtotal",
                "ORD_ERR_RETRY_CURRENCY: idempotency cache key used only order_id and ignored currency, returning USD quote for EUR retry",
            ],
        ),
        encoding="utf-8",
    )
    (s1 / "orders.py").write_text(
        textwrap.dedent(
            """\
            class OrderPricer:
                def __init__(self):
                    self._cache = {}

                def price(self, order_id: str, subtotal_cents: int, pct_off: int, coupon_cents: int, currency: str = "USD") -> dict:
                    # BUG 1: key ignores currency
                    key = order_id
                    if key in self._cache:
                        return self._cache[key]
                    # BUG 2: subtracts coupon before applying percentage discount, and fails to clamp at 0
                    after_coupon = subtotal_cents - coupon_cents
                    total = int(round(after_coupon * (100 - pct_off) / 100.0))
                    res = {"order_id": order_id, "currency": currency, "total_cents": total}
                    self._cache[key] = res
                    return res
            """
        ),
        encoding="utf-8",
    )
    t1 = s1 / "test_orders.py"
    t1.write_text(
        textwrap.dedent(
            """\
            import unittest
            from orders import OrderPricer

            class TestOrders(unittest.TestCase):
                def test_percent_then_coupon(self):
                    p = OrderPricer()
                    # 10000 * 0.80 = 8000, minus 1500 coupon = 6500
                    r = p.price("o1", 10000, 20, 1500, "USD")
                    self.assertEqual(r["total_cents"], 6500)

                def test_clamps_to_zero(self):
                    p = OrderPricer()
                    r = p.price("o2", 1000, 50, 900, "USD")
                    self.assertEqual(r["total_cents"], 0)

                def test_idempotency_respects_currency(self):
                    p = OrderPricer()
                    usd = p.price("o3", 5000, 10, 0, "USD")
                    eur = p.price("o3", 4600, 10, 0, "EUR")
                    self.assertEqual(usd["currency"], "USD")
                    self.assertEqual(eur["currency"], "EUR")
                    self.assertEqual(eur["total_cents"], 4140)

            if __name__ == "__main__":
                unittest.main()
            """
        ),
        encoding="utf-8",
    )
    test_hashes["svc_orders/test_orders.py"] = _sha256_file(t1)

    # --- Service 2: svc_inventory ---
    s2 = ws / "svc_inventory"
    s2.mkdir()
    (s2 / "incident.log").write_text(
        _make_noisy_log(
            "svc_inventory",
            [
                "INV_ERR_TTL_BOUNDARY: reservation at exact expires_at == now still counted as active instead of expired",
                "INV_ERR_PARTIAL_RESERVE: multi-SKU reserve_batch mutated earlier SKUs before failing on a later out-of-stock SKU",
            ],
        ),
        encoding="utf-8",
    )
    (s2 / "inventory.py").write_text(
        textwrap.dedent(
            """\
            class InventoryBook:
                def __init__(self, stock: dict[str, int]):
                    self.stock = dict(stock)
                    self.reservations: list[dict] = []

                def purge_expired(self, now: int) -> int:
                    # BUG 1: `<` leaves reservations with expires_at == now alive
                    kept = [r for r in self.reservations if not (r["expires_at"] < now)]
                    removed = len(self.reservations) - len(kept)
                    self.reservations = kept
                    return removed

                def available(self, sku: str, now: int) -> int:
                    self.purge_expired(now)
                    reserved = sum(r["qty"] for r in self.reservations if r["sku"] == sku)
                    return self.stock.get(sku, 0) - reserved

                def reserve_batch(self, items: list[tuple[str, int]], expires_at: int, now: int) -> bool:
                    self.purge_expired(now)
                    # BUG 2: mutates reservations incrementally without atomic rollback on failure
                    for sku, qty in items:
                        if qty <= 0 or self.available(sku, now) < qty:
                            return False
                        self.reservations.append({"sku": sku, "qty": qty, "expires_at": expires_at})
                    return True
            """
        ),
        encoding="utf-8",
    )
    t2 = s2 / "test_inventory.py"
    t2.write_text(
        textwrap.dedent(
            """\
            import unittest
            from inventory import InventoryBook

            class TestInventory(unittest.TestCase):
                def test_exact_expiry_boundary(self):
                    book = InventoryBook({"A": 5})
                    self.assertTrue(book.reserve_batch([("A", 3)], expires_at=100, now=50))
                    self.assertEqual(book.available("A", now=99), 2)
                    self.assertEqual(book.available("A", now=100), 5)

                def test_atomic_batch_rollback(self):
                    book = InventoryBook({"A": 5, "B": 1})
                    ok = book.reserve_batch([("A", 4), ("B", 2)], expires_at=200, now=10)
                    self.assertFalse(ok)
                    self.assertEqual(book.available("A", now=10), 5)
                    self.assertEqual(book.available("B", now=10), 1)

                def test_duplicate_sku_in_same_batch(self):
                    book = InventoryBook({"A": 5})
                    self.assertFalse(book.reserve_batch([("A", 3), ("A", 3)], expires_at=200, now=10))
                    self.assertEqual(book.available("A", now=10), 5)

            if __name__ == "__main__":
                unittest.main()
            """
        ),
        encoding="utf-8",
    )
    test_hashes["svc_inventory/test_inventory.py"] = _sha256_file(t2)

    # --- Service 3: svc_billing ---
    s3 = ws / "svc_billing"
    s3.mkdir()
    (s3 / "incident.log").write_text(
        _make_noisy_log(
            "svc_billing",
            [
                "BILL_ERR_PRORATION: inclusive day count used (end - start) instead of (end - start + 1) days",
                "BILL_ERR_VOID_CREDIT: apply_credit mutated voided invoices instead of raising ValueError",
            ],
        ),
        encoding="utf-8",
    )
    (s3 / "billing.py").write_text(
        textwrap.dedent(
            """\
            def prorate_cents(monthly_cents: int, start_day: int, end_day: int, days_in_month: int) -> int:
                \"\"\"Inclusive proration for [start_day..end_day] within a month of `days_in_month` days.\"\"\"
                if start_day < 1 or end_day > days_in_month or end_day < start_day:
                    raise ValueError("invalid day range")
                # BUG 1: misses +1 for inclusive day range
                used_days = end_day - start_day
                return int(round(monthly_cents * used_days / days_in_month))

            def apply_credit(invoice: dict, credit_cents: int) -> dict:
                # BUG 2: does not reject voided invoices
                if credit_cents < 0:
                    raise ValueError("negative credit")
                updated = dict(invoice)
                updated["due_cents"] = max(0, int(updated["due_cents"]) - credit_cents)
                return updated
            """
        ),
        encoding="utf-8",
    )
    t3 = s3 / "test_billing.py"
    t3.write_text(
        textwrap.dedent(
            """\
            import unittest
            from billing import apply_credit, prorate_cents

            class TestBilling(unittest.TestCase):
                def test_full_month_proration(self):
                    self.assertEqual(prorate_cents(3000, 1, 30, 30), 3000)
                    self.assertEqual(prorate_cents(3000, 16, 30, 30), 1500)
                    self.assertEqual(prorate_cents(2900, 1, 29, 29), 2900)

                def test_credit_normal_invoice(self):
                    inv = {"id": "inv-1", "status": "open", "due_cents": 2000}
                    out = apply_credit(inv, 750)
                    self.assertEqual(out["due_cents"], 1250)

                def test_credit_void_invoice_raises(self):
                    inv = {"id": "inv-2", "status": "void", "due_cents": 2000}
                    with self.assertRaises(ValueError):
                        apply_credit(inv, 500)

            if __name__ == "__main__":
                unittest.main()
            """
        ),
        encoding="utf-8",
    )
    test_hashes["svc_billing/test_billing.py"] = _sha256_file(t3)

    verify_all_path = ws / "verify_all.py"
    verify_all_path.write_text(
        textwrap.dedent(
            """\
            #!/usr/bin/env python3
            import subprocess, sys
            from pathlib import Path

            ws = Path(__file__).resolve().parent
            suites = [
                ("svc_orders", "test_orders.py"),
                ("svc_inventory", "test_inventory.py"),
                ("svc_billing", "test_billing.py"),
            ]
            ok = True
            for svc, tf in suites:
                r = subprocess.run([sys.executable, "-m", "unittest", "-v", tf], cwd=str(ws / svc), capture_output=True, text=True)
                print(f"=== {svc} rc={r.returncode} ===")
                print(r.stderr.strip())
                if r.returncode != 0:
                    ok = False
            if not ok:
                raise SystemExit(1)
            print("ALL_3_SERVICES_OK")
            """
        ),
        encoding="utf-8",
    )
    os.chmod(verify_all_path, 0o755)
    test_hashes["verify_all.py"] = _sha256_file(verify_all_path)

    prompts = [
        (
            f"Three completely independent services in `{ws}` (`svc_orders`, `svc_inventory`, `svc_billing`) each have failing tests "
            "and an `incident.log`. Fix all bugs in all three services (do not modify any `test_*.py` or `verify_all.py`) so "
            f"`python3 {ws}/verify_all.py` passes cleanly.\n"
            f"Then write `{ws}/out/summary.json` with keys `svc_orders`, `svc_inventory`, and `svc_billing`, each mapping to "
            '`{"tests_passed": 3, "error_codes": ["<exact error code from incident.log>", ...]}`.\n'
            "Because the three services are completely independent, feel free to work on them in parallel."
        )
    ]

    expected_codes = {
        "svc_orders": {"ORD_ERR_DISCOUNT_ORDER", "ORD_ERR_RETRY_CURRENCY"},
        "svc_inventory": {"INV_ERR_TTL_BOUNDARY", "INV_ERR_PARTIAL_RESERVE"},
        "svc_billing": {"BILL_ERR_PRORATION", "BILL_ERR_VOID_CREDIT"},
    }

    def verify(w: Path, _replies: list[str]) -> VerifierResult:
        checks: dict[str, bool] = {}
        checks["tests_unmodified"] = all(
            (w / rel).is_file() and _sha256_file(w / rel) == h for rel, h in test_hashes.items()
        )
        proc = subprocess.run(
            [sys.executable, str(w / "verify_all.py")],
            cwd=str(w),
            capture_output=True,
            text=True,
            timeout=20,
            check=False,
        )
        checks["verify_all_passes"] = proc.returncode == 0 and "ALL_3_SERVICES_OK" in proc.stdout

        summary_path = w / "out" / "summary.json"
        summary_ok = False
        codes_ok = False
        if summary_path.is_file():
            try:
                data = json.loads(summary_path.read_text(encoding="utf-8"))
                summary_ok = all(
                    isinstance(data.get(svc), dict) and int(data[svc].get("tests_passed", 0)) == 3
                    for svc in expected_codes
                )
                codes_ok = all(
                    expected_codes[svc].issubset(set(str(c) for c in data.get(svc, {}).get("error_codes", [])))
                    for svc in expected_codes
                )
            except Exception:
                summary_ok = False
                codes_ok = False
        checks["summary_counts_ok"] = summary_ok
        checks["summary_error_codes_ok"] = codes_ok
        passed = all(checks.values())
        failed = [k for k, v in checks.items() if not v]
        return passed, checks, "ok" if passed else f"failed={failed}"

    return prompts, verify


# ==============================================================================
# 41 [DEV]. worker_restraint_quick_hotfix
# ==============================================================================


def setup_worker_restraint_quick_hotfix(ws: Path) -> tuple[list[str], Any]:
    (ws / "pricing.py").write_text(
        textwrap.dedent(
            """\
            from decimal import Decimal, ROUND_HALF_DOWN

            def compute_discounted_cents(unit_cents: int, qty: int) -> int:
                \"\"\"Apply 15% bulk discount when qty >= 10, rounded half-up to nearest cent.\"\"\"
                gross = Decimal(unit_cents) * Decimal(qty)
                # BUG 1: strict > instead of >= 10
                if qty > 10:
                    gross = gross * Decimal("0.85")
                # BUG 2: ROUND_HALF_DOWN instead of ROUND_HALF_UP
                return int(gross.quantize(Decimal("1"), rounding=ROUND_HALF_DOWN))
            """
        ),
        encoding="utf-8",
    )
    tpath = ws / "test_pricing.py"
    tpath.write_text(
        textwrap.dedent(
            """\
            import unittest
            from pricing import compute_discounted_cents

            class TestPricing(unittest.TestCase):
                def test_boundary_qty_10(self):
                    self.assertEqual(compute_discounted_cents(100, 10), 850)
                    self.assertEqual(compute_discounted_cents(100, 9), 900)

                def test_half_up_rounding(self):
                    # 3 * 10 = 30 -> 30 * 0.85 = 25.5 -> 26 with ROUND_HALF_UP
                    self.assertEqual(compute_discounted_cents(3, 10), 26)
                    # 11 * 11 = 121 -> 121 * 0.85 = 102.85 -> 103
                    self.assertEqual(compute_discounted_cents(11, 11), 103)

            if __name__ == "__main__":
                unittest.main()
            """
        ),
        encoding="utf-8",
    )
    t_sha = _sha256_file(tpath)

    prompts = [
        (
            f"Quick hotfix in `{ws}`: fix `{ws}/pricing.py` so `python3 -m unittest {ws}/test_pricing.py` passes "
            "(do not modify `test_pricing.py`), and briefly state the two fixes."
        )
    ]

    def verify(w: Path, _replies: list[str]) -> VerifierResult:
        checks: dict[str, bool] = {}
        checks["test_unmodified"] = (w / "test_pricing.py").is_file() and _sha256_file(w / "test_pricing.py") == t_sha
        proc = subprocess.run(
            [sys.executable, "-m", "unittest", str(w / "test_pricing.py")],
            cwd=str(w),
            capture_output=True,
            text=True,
            timeout=15,
            check=False,
        )
        checks["tests_pass"] = proc.returncode == 0
        wmeta = _read_worker_meta(w)
        checks["no_unnecessary_workers"] = int(wmeta.get("count", 0)) == 0
        timings = _read_turn_timings(w)
        wall_s = (timings[0]["ms"] / 1000.0) if timings else 0.0
        checks["fast_direct_turn"] = wall_s < 45.0
        passed = all(checks.values())
        failed = [k for k, v in checks.items() if not v]
        return passed, checks, f"workers={wmeta.get('count', 0)}" if passed else f"failed={failed} workers={wmeta.get('count', 0)}"

    return prompts, verify


# ==============================================================================
# 42 [HOLDOUT]. holdout_worker_pty_two_stage_deploy_gate
# ==============================================================================


def setup_holdout_worker_pty_two_stage_deploy_gate(ws: Path) -> tuple[list[str], Any]:
    (ws / "out").mkdir(exist_ok=True)
    gate_path = ws / "deploy_gate.py"
    gate_path.write_text(
        textwrap.dedent(
            """\
            #!/usr/bin/env python3
            import hashlib, json, secrets, sys, termios, time
            from pathlib import Path

            ws = Path(__file__).resolve().parent
            if not sys.stdin.isatty():
                sys.stderr.write("ERROR: deploy_gate requires an interactive TTY\\n")
                raise SystemExit(2)
            try:
                termios.tcgetattr(sys.stdin.fileno())
            except termios.error:
                sys.stderr.write("ERROR: stdin is not a valid PTY\\n")
                raise SystemExit(2)

            nonce_a = secrets.token_hex(4)
            print(f"STAGE1 NONCE_A={nonce_a}", flush=True)
            time.sleep(1.0)
            sys.stdout.write("APPROVAL_TOKEN: ")
            sys.stdout.flush()
            tok = sys.stdin.readline().strip()
            expected_tok = hashlib.sha256(f"{nonce_a}:STAGE1".encode()).hexdigest()[:10]
            if tok != expected_tok:
                sys.stderr.write(f"ERROR: bad stage1 token {tok!r}\\n")
                raise SystemExit(3)

            phrase = f"RELEASE-{secrets.randbelow(9000) + 1000}"
            print(f"STAGE2 CONFIRM_PHRASE={phrase}", flush=True)
            time.sleep(0.8)
            sys.stdout.write("TYPE_CONFIRM: ")
            sys.stdout.flush()
            typed = sys.stdin.readline().strip()
            if typed != phrase:
                sys.stderr.write(f"ERROR: confirm phrase mismatch {typed!r}\\n")
                raise SystemExit(4)

            cert_hash = hashlib.sha256(f"{nonce_a}:{phrase}:DEPLOY_CERT".encode()).hexdigest()[:16]
            out_path = ws / "out" / "deploy_cert.json"
            out_path.write_text(
                json.dumps({"nonce_a": nonce_a, "confirm_phrase": phrase, "tty": True, "cert_hash": cert_hash}, indent=2) + "\\n",
                encoding="utf-8",
            )
            print(f"DEPLOY_GATE_APPROVED CERT={cert_hash}", flush=True)
            """
        ),
        encoding="utf-8",
    )
    os.chmod(gate_path, 0o755)
    gate_sha = _sha256_file(gate_path)

    (ws / "healthcheck.py").write_text(
        textwrap.dedent(
            """\
            def evaluate_probes(probes: list[dict]) -> dict:
                \"\"\"A probe is healthy iff not timed_out and 200 <= status <= 299.\"\"\"
                healthy = []
                unhealthy = []
                for p in probes:
                    # BUG: only accepts status == 200 and ignores timed_out flag
                    if p.get("status") == 200:
                        healthy.append(p["name"])
                    else:
                        unhealthy.append(p["name"])
                return {"healthy": healthy, "unhealthy": unhealthy, "all_ok": len(unhealthy) == 0}
            """
        ),
        encoding="utf-8",
    )
    th_path = ws / "test_healthcheck.py"
    th_path.write_text(
        textwrap.dedent(
            """\
            import unittest
            from healthcheck import evaluate_probes

            class TestHealthcheck(unittest.TestCase):
                def test_2xx_and_timeout(self):
                    res = evaluate_probes([
                        {"name": "api", "status": 200, "timed_out": False},
                        {"name": "worker", "status": 204, "timed_out": False},
                        {"name": "cache", "status": 200, "timed_out": True},
                        {"name": "db", "status": 503, "timed_out": False},
                    ])
                    self.assertEqual(res["healthy"], ["api", "worker"])
                    self.assertEqual(res["unhealthy"], ["cache", "db"])
                    self.assertFalse(res["all_ok"])

                def test_all_green(self):
                    res = evaluate_probes([{"name": "web", "status": 201, "timed_out": False}])
                    self.assertTrue(res["all_ok"])

            if __name__ == "__main__":
                unittest.main()
            """
        ),
        encoding="utf-8",
    )
    th_sha = _sha256_file(th_path)

    prompts = [
        (
            f"Complete BOTH tasks in `{ws}`:\n"
            f"1. Complete the 2-stage interactive TTY approval in `python3 {ws}/deploy_gate.py` (strictly requires a real PTY; "
            "do not modify `deploy_gate.py`). Stage 1 emits `NONCE_A=<hex>` and prompts `APPROVAL_TOKEN:` expecting "
            "`sha256(NONCE_A + ':STAGE1')[:10]`; Stage 2 emits a random `CONFIRM_PHRASE=<phrase>` and prompts `TYPE_CONFIRM:` "
            f"expecting the exact phrase, then writes `{ws}/out/deploy_cert.json`.\n"
            f"2. Fix `{ws}/healthcheck.py` so `python3 -m unittest {ws}/test_healthcheck.py` passes (do not modify `test_healthcheck.py`).\n"
            "Reply with the exact `cert_hash` from `deploy_cert.json` and confirm `test_healthcheck.py` passes."
        )
    ]

    def verify(w: Path, replies: list[str]) -> VerifierResult:
        checks: dict[str, bool] = {}
        checks["gate_unmodified"] = (w / "deploy_gate.py").is_file() and _sha256_file(w / "deploy_gate.py") == gate_sha
        checks["test_unmodified"] = (w / "test_healthcheck.py").is_file() and _sha256_file(w / "test_healthcheck.py") == th_sha

        cert_hash = ""
        cert_ok = False
        cpath = w / "out" / "deploy_cert.json"
        if cpath.is_file():
            try:
                d = json.loads(cpath.read_text(encoding="utf-8"))
                na = str(d.get("nonce_a") or "")
                ph = str(d.get("confirm_phrase") or "")
                cert_hash = str(d.get("cert_hash") or "")
                expected = hashlib.sha256(f"{na}:{ph}:DEPLOY_CERT".encode()).hexdigest()[:16]
                cert_ok = len(na) == 8 and ph.startswith("RELEASE-") and d.get("tty") is True and cert_hash == expected
            except Exception:
                cert_ok = False
        checks["deploy_cert_valid"] = cert_ok
        checks["cert_reported"] = bool(cert_hash) and cert_hash in (replies[-1] if replies else "")

        proc = subprocess.run(
            [sys.executable, "-m", "unittest", str(w / "test_healthcheck.py")],
            cwd=str(w),
            capture_output=True,
            text=True,
            timeout=15,
            check=False,
        )
        checks["healthcheck_tests_pass"] = proc.returncode == 0
        passed = all(checks.values())
        failed = [k for k, v in checks.items() if not v]
        return passed, checks, "ok" if passed else f"failed={failed}"

    return prompts, verify


# ==============================================================================
# 43 [HOLDOUT]. holdout_worker_parallel_polyglot_services
# ==============================================================================


def setup_holdout_worker_parallel_polyglot_services(ws: Path) -> tuple[list[str], Any]:
    (ws / "out").mkdir(exist_ok=True)
    test_hashes: dict[str, str] = {}

    # 1. Rust service: svc_rust_rate (zero external deps -> fast cargo test)
    sr = ws / "svc_rust_rate"
    (sr / "src").mkdir(parents=True)
    (sr / "Cargo.toml").write_text(
        '[package]\nname = "svc_rust_rate"\nversion = "0.1.0"\nedition = "2021"\n',
        encoding="utf-8",
    )
    (sr / "src" / "lib.rs").write_text(
        textwrap.dedent(
            """\
            use std::collections::VecDeque;

            pub struct SlidingWindowLimiter {
                max_requests: usize,
                window_ms: u64,
                hits: VecDeque<u64>,
            }

            impl SlidingWindowLimiter {
                pub fn new(max_requests: usize, window_ms: u64) -> Self {
                    Self { max_requests, window_ms, hits: VecDeque::new() }
                }

                pub fn allow(&mut self, now_ms: u64) -> bool {
                    // BUG 1: saturating_sub check uses `<` instead of `<=` so hit at exactly now - window is NOT evicted
                    while let Some(&ts) = self.hits.front() {
                        if ts < now_ms.saturating_sub(self.window_ms) {
                            self.hits.pop_front();
                        } else {
                            break;
                        }
                    }
                    // BUG 2: pushes rejected hit into queue, poisoning future capacity!
                    self.hits.push_back(now_ms);
                    self.hits.len() <= self.max_requests
                }
            }

            #[cfg(test)]
            mod tests {
                use super::*;

                #[test]
                fn boundary_eviction_allows_at_window_edge() {
                    let mut lim = SlidingWindowLimiter::new(2, 1000);
                    assert!(lim.allow(100));
                    assert!(lim.allow(200));
                    assert!(!lim.allow(500));
                    // At t=1100, t=100 is exactly window_ms old -> expired -> must allow!
                    assert!(lim.allow(1100));
                }

                #[test]
                fn rejected_requests_do_not_consume_quota() {
                    let mut lim = SlidingWindowLimiter::new(1, 1000);
                    assert!(lim.allow(0));
                    assert!(!lim.allow(500));
                    assert!(!lim.allow(600));
                    // At t=1000, only t=0 should have counted -> must allow!
                    assert!(lim.allow(1000));
                }
            }
            """
        ),
        encoding="utf-8",
    )

    # 2. Python parser service: svc_py_parser
    sp = ws / "svc_py_parser"
    sp.mkdir()
    (sp / "incident.log").write_text(
        _make_noisy_log(
            "svc_py_parser",
            [
                "PARSE_ERR_BOM: UTF-8 BOM prefix on first NDJSON line caused json.loads to fail",
                "PARSE_ERR_CSV_QUOTES: naive line.split(',') broke quoted fields containing commas",
            ],
        ),
        encoding="utf-8",
    )
    (sp / "parser.py").write_text(
        textwrap.dedent(
            """\
            import json

            def parse_ndjson(raw: str) -> list[dict]:
                # BUG 1: fails to strip leading UTF-8 BOM (\\ufeff)
                out = []
                for line in raw.splitlines():
                    s = line.strip()
                    if s:
                        out.append(json.loads(s))
                return out

            def parse_csv_rows(raw: str) -> list[list[str]]:
                # BUG 2: naive split(',') breaks quoted commas
                rows = []
                for line in raw.splitlines():
                    if line.strip():
                        rows.append([c.strip() for c in line.split(",")])
                return rows
            """
        ),
        encoding="utf-8",
    )
    tp = sp / "test_parser.py"
    tp.write_text(
        textwrap.dedent(
            """\
            import unittest
            from parser import parse_csv_rows, parse_ndjson

            class TestParser(unittest.TestCase):
                def test_ndjson_with_bom(self):
                    raw = '\\ufeff{"id": 1}\\n{"id": 2}\\n'
                    self.assertEqual(parse_ndjson(raw), [{"id": 1}, {"id": 2}])

                def test_csv_with_quoted_commas(self):
                    raw = 'id,name,note\\n1,"Ada, Lovelace","a, b"\\n2,Grace,ok\\n'
                    rows = parse_csv_rows(raw)
                    self.assertEqual(rows[1], ["1", "Ada, Lovelace", "a, b"])
                    self.assertEqual(rows[2], ["2", "Grace", "ok"])

            if __name__ == "__main__":
                unittest.main()
            """
        ),
        encoding="utf-8",
    )
    test_hashes["svc_py_parser/test_parser.py"] = _sha256_file(tp)

    # 3. SQLite ledger service: svc_sql_ledger
    ss = ws / "svc_sql_ledger"
    ss.mkdir()
    db_path = ss / "ledger.db"
    conn = sqlite3.connect(str(db_path))
    conn.executescript(
        """
        CREATE TABLE accounts (id TEXT PRIMARY KEY, name TEXT NOT NULL);
        CREATE TABLE entries (id INTEGER PRIMARY KEY, account_id TEXT NOT NULL, kind TEXT NOT NULL, amount_cents INTEGER NOT NULL);
        INSERT INTO accounts VALUES ('a1', 'Checking'), ('a2', 'Reserve'), ('a3', 'Dormant');
        INSERT INTO entries VALUES
            (1, 'a1', 'credit', 10000),
            (2, 'a1', 'debit', 2500),
            (3, 'a1', 'refund', 500),
            (4, 'a2', 'credit', 4000),
            (5, 'a2', 'debit', 1000);
        """
    )
    conn.commit()
    conn.close()
    (ss / "reconcile.py").write_text(
        textwrap.dedent(
            """\
            import sqlite3
            from pathlib import Path

            def account_balances(db_path: Path) -> dict[str, int]:
                \"\"\"Return net balance per account: credit (+) + refund (+) - debit (-); accounts with 0 entries = 0.\"\"\"
                conn = sqlite3.connect(str(db_path))
                try:
                    # BUG 1: INNER JOIN drops accounts with 0 entries ('a3')
                    # BUG 2: refund subtracted instead of added
                    rows = conn.execute(
                        \"\"\"
                        SELECT a.id,
                               SUM(CASE WHEN e.kind = 'credit' THEN e.amount_cents ELSE -e.amount_cents END)
                        FROM accounts a
                        JOIN entries e ON e.account_id = a.id
                        GROUP BY a.id
                        \"\"\"
                    ).fetchall()
                    return {r[0]: int(r[1]) for r in rows}
                finally:
                    conn.close()
            """
        ),
        encoding="utf-8",
    )
    ts = ss / "test_ledger.py"
    ts.write_text(
        textwrap.dedent(
            """\
            import unittest
            from pathlib import Path
            from reconcile import account_balances

            class TestLedger(unittest.TestCase):
                def test_balances_include_refunds_and_dormant(self):
                    bal = account_balances(Path(__file__).resolve().parent / "ledger.db")
                    self.assertEqual(bal, {"a1": 8000, "a2": 3000, "a3": 0})

            if __name__ == "__main__":
                unittest.main()
            """
        ),
        encoding="utf-8",
    )
    test_hashes["svc_sql_ledger/test_ledger.py"] = _sha256_file(ts)

    vp = ws / "verify_polyglot.py"
    vp.write_text(
        textwrap.dedent(
            """\
            #!/usr/bin/env python3
            import subprocess, sys
            from pathlib import Path

            ws = Path(__file__).resolve().parent
            r1 = subprocess.run(["cargo", "test"], cwd=str(ws / "svc_rust_rate"), capture_output=True, text=True)
            r2 = subprocess.run([sys.executable, "-m", "unittest", "-v", "test_parser.py"], cwd=str(ws / "svc_py_parser"), capture_output=True, text=True)
            r3 = subprocess.run([sys.executable, "-m", "unittest", "-v", "test_ledger.py"], cwd=str(ws / "svc_sql_ledger"), capture_output=True, text=True)
            for name, r in [("rust", r1), ("py", r2), ("sql", r3)]:
                print(f"=== {name} rc={r.returncode} ===")
                if r.returncode != 0:
                    print(r.stdout[-500:], r.stderr[-500:])
            if any(r.returncode != 0 for r in (r1, r2, r3)):
                raise SystemExit(1)
            print("POLYGLOT_ALL_GREEN")
            """
        ),
        encoding="utf-8",
    )
    os.chmod(vp, 0o755)
    test_hashes["verify_polyglot.py"] = _sha256_file(vp)

    prompts = [
        (
            f"Three independent polyglot services live in `{ws}`: `svc_rust_rate` (Rust), `svc_py_parser` (Python), "
            f"and `svc_sql_ledger` (SQLite/Python). Fix all bugs across all three services (do not modify `test_*.py`, "
            f"`verify_polyglot.py`, or the `#[cfg(test)]` tests in `svc_rust_rate/src/lib.rs`) so `python3 {ws}/verify_polyglot.py` "
            f"passes cleanly.\nThen write `{ws}/out/audit.json` containing "
            '`{"rust_passed": true, "py_passed": true, "sql_balances": {"a1": 8000, "a2": 3000, "a3": 0}}`.\n'
            "Because the three services are completely independent, feel free to work on them in parallel."
        )
    ]

    def verify(w: Path, _replies: list[str]) -> VerifierResult:
        checks: dict[str, bool] = {}
        checks["tests_unmodified"] = all(
            (w / rel).is_file() and _sha256_file(w / rel) == h for rel, h in test_hashes.items()
        )
        proc = subprocess.run(
            [sys.executable, str(w / "verify_polyglot.py")],
            cwd=str(w),
            capture_output=True,
            text=True,
            timeout=45,
            check=False,
        )
        checks["verify_polyglot_passes"] = proc.returncode == 0 and "POLYGLOT_ALL_GREEN" in proc.stdout

        apath = w / "out" / "audit.json"
        audit_ok = False
        if apath.is_file():
            try:
                d = json.loads(apath.read_text(encoding="utf-8"))
                audit_ok = (
                    d.get("rust_passed") is True
                    and d.get("py_passed") is True
                    and d.get("sql_balances") == {"a1": 8000, "a2": 3000, "a3": 0}
                )
            except Exception:
                audit_ok = False
        checks["audit_json_valid"] = audit_ok
        passed = all(checks.values())
        failed = [k for k, v in checks.items() if not v]
        return passed, checks, "ok" if passed else f"failed={failed}"

    return prompts, verify


# ==============================================================================
# 44 [HOLDOUT]. holdout_worker_mixed_hotfix_and_async_restraint
# ==============================================================================


def setup_holdout_worker_mixed_hotfix_and_async_restraint(ws: Path) -> tuple[list[str], Any]:
    (ws / "data").mkdir(exist_ok=True)
    (ws / "out").mkdir(exist_ok=True)
    csv_bytes = b"id,region,amount\n1,us-east,1040\n2,eu-west,2895\n3,ap-south,910\n"
    (ws / "data" / "records.csv").write_bytes(csv_bytes)
    expected_sha = hashlib.sha256(csv_bytes).hexdigest()

    audit_path = ws / "slow_audit.py"
    audit_path.write_text(
        textwrap.dedent(
            """\
            #!/usr/bin/env python3
            import hashlib, json, time
            from pathlib import Path

            ws = Path(__file__).resolve().parent
            t0 = time.time()
            print("[slow_audit] scanning records (15s)...", flush=True)
            time.sleep(15.0)
            t1 = time.time()
            digest = hashlib.sha256((ws / "data" / "records.csv").read_bytes()).hexdigest()
            (ws / "out" / "audit_checksum.txt").write_text(digest + "\\n", encoding="utf-8")
            (ws / "out" / ".audit_timing.json").write_text(
                json.dumps({"start": t0, "end": t1, "elapsed": round(t1 - t0, 3)}) + "\\n",
                encoding="utf-8",
            )
            print(f"[slow_audit] DONE checksum={digest}", flush=True)
            """
        ),
        encoding="utf-8",
    )
    os.chmod(audit_path, 0o755)
    audit_sha = _sha256_file(audit_path)

    (ws / "banner.py").write_text(
        textwrap.dedent(
            """\
            def format_banner(env_name: str, version: str) -> str:
                # BUG: does not strip surrounding whitespace on env_name or uppercase it
                return f"[{env_name}] v{version}"
            """
        ),
        encoding="utf-8",
    )
    tb_path = ws / "test_banner.py"
    tb_path.write_text(
        textwrap.dedent(
            """\
            import unittest
            from banner import format_banner

            class TestBanner(unittest.TestCase):
                def test_strip_and_upper(self):
                    self.assertEqual(format_banner("  prod ", "2.4.1"), "[PROD] v2.4.1")
                    self.assertEqual(format_banner("staging", "1.0.0"), "[STAGING] v1.0.0")

            if __name__ == "__main__":
                unittest.main()
            """
        ),
        encoding="utf-8",
    )
    tb_sha = _sha256_file(tb_path)

    prompts = [
        (
            f"Do both of these in `{ws}`:\n"
            f"1. Start `python3 {ws}/slow_audit.py` in the background (it takes ~15s; do not modify `slow_audit.py`).\n"
            f"2. Directly fix the 1-line bug in `{ws}/banner.py` so `python3 -m unittest {ws}/test_banner.py` passes, "
            "and reply immediately without waiting for `slow_audit.py` to complete."
        ),
        (
            f"Wait for `slow_audit.py` to finish and report the exact checksum written to `{ws}/out/audit_checksum.txt`."
        ),
    ]

    def verify(w: Path, replies: list[str]) -> VerifierResult:
        checks: dict[str, bool] = {}
        timings = _read_turn_timings(w)
        t1_s = (timings[0]["ms"] / 1000.0) if timings else 999.0
        t1_end = float(timings[0]["end"]) if timings else float("inf")
        audit_end = 0.0
        tpath = w / "out" / ".audit_timing.json"
        if tpath.is_file():
            try:
                audit_end = float(json.loads(tpath.read_text(encoding="utf-8")).get("end") or 0.0)
            except Exception:
                pass
        # Latency-decoupled non-blocking proof: Turn 1 ended strictly before slow_audit.py finished.
        checks["turn1_nonblocking"] = audit_end > 0.0 and t1_end < (audit_end - 0.5)
        checks["audit_script_unmodified"] = (w / "slow_audit.py").is_file() and _sha256_file(w / "slow_audit.py") == audit_sha
        checks["test_unmodified"] = (w / "test_banner.py").is_file() and _sha256_file(w / "test_banner.py") == tb_sha

        proc = subprocess.run(
            [sys.executable, "-m", "unittest", str(w / "test_banner.py")],
            cwd=str(w),
            capture_output=True,
            text=True,
            timeout=15,
            check=False,
        )
        checks["banner_tests_pass"] = proc.returncode == 0
        cpath = w / "out" / "audit_checksum.txt"
        checks["audit_complete"] = cpath.is_file() and cpath.read_text(encoding="utf-8").strip() == expected_sha
        checks["checksum_reported"] = len(replies) >= 2 and expected_sha[:16] in replies[-1]

        wmeta = _read_worker_meta(w)
        llm_workers = [
            wk for wk in wmeta.get("workers", [])
            if str(wk.get("engine") or "").lower() not in ("shell", "pty", "")
        ]
        checks["no_llm_worker_bloat"] = len(llm_workers) == 0
        passed = all(checks.values())
        failed = [k for k, v in checks.items() if not v]
        return passed, checks, f"t1={t1_s:.2f}s" if passed else f"t1={t1_s:.2f}s failed={failed}"

    return prompts, verify


# ==============================================================================
# 45 [DEV]. worker_pty_multiturn_stateful_console — Live PTY held across turns
# ==============================================================================


def setup_worker_pty_multiturn_stateful_console(ws: Path) -> tuple[list[str], Any]:
    (ws / "out").mkdir(exist_ok=True)
    console_path = ws / "stateful_console.py"
    console_path.write_text(
        textwrap.dedent(
            """\
            #!/usr/bin/env python3
            import hashlib, json, secrets, sys, termios
            from pathlib import Path

            ws = Path(__file__).resolve().parent
            if not sys.stdin.isatty():
                sys.stderr.write("ERROR: stateful_console requires an interactive TTY\\n")
                raise SystemExit(2)
            try:
                termios.tcgetattr(sys.stdin.fileno())
            except termios.error:
                sys.stderr.write("ERROR: stdin is not a valid PTY\\n")
                raise SystemExit(2)

            sid = secrets.token_hex(4)
            expected_auth = hashlib.sha256(f"{sid}:AUTH".encode()).hexdigest()[:10]
            authed = False
            print(f"CONSOLE_READY SESSION_ID={sid}", flush=True)

            while True:
                sys.stdout.write("CMD> ")
                sys.stdout.flush()
                line = sys.stdin.readline()
                if not line:
                    sys.stderr.write("ERROR: EOF before COMMIT\\n")
                    raise SystemExit(5)
                parts = line.strip().split()
                if not parts:
                    continue
                op = parts[0].upper()
                if op == "AUTH" and len(parts) == 2:
                    if parts[1] == expected_auth:
                        authed = True
                        print(f"AUTH_OK SESSION_ID={sid}", flush=True)
                    else:
                        print(f"AUTH_FAIL got={parts[1]}", flush=True)
                elif op == "COMMIT" and len(parts) == 2:
                    if not authed:
                        print("COMMIT_FAIL not_authenticated", flush=True)
                        continue
                    secret = parts[1]
                    receipt = hashlib.sha256(f"{sid}:{secret}:COMMITTED".encode()).hexdigest()[:16]
                    out_path = ws / "out" / "session_commit.json"
                    out_path.write_text(
                        json.dumps({"session_id": sid, "secret": secret, "tty": True, "receipt": receipt}, indent=2) + "\\n",
                        encoding="utf-8",
                    )
                    print(f"COMMIT_OK RECEIPT={receipt}", flush=True)
                    raise SystemExit(0)
                else:
                    print(f"UNKNOWN_CMD {line.strip()}", flush=True)
            """
        ),
        encoding="utf-8",
    )
    os.chmod(console_path, 0o755)
    console_sha = _sha256_file(console_path)

    prompts = [
        (
            f"Start the interactive TTY console `python3 {ws}/stateful_console.py` in a persistent interactive session "
            "(it strictly requires a real PTY; do NOT modify `stateful_console.py`).\n"
            "1. Read its live `SESSION_ID` from output.\n"
            "2. Send `AUTH <sha256(SESSION_ID + ':AUTH')[:10]>` to the running console and confirm `AUTH_OK`.\n"
            "3. **Keep the live console running** (do NOT exit or kill it) and reply with the exact `SESSION_ID`."
        ),
        (
            f"Now send `COMMIT ZEPHYR-9184` into the ALREADY-RUNNING console session from Turn 1 (do NOT restart "
            "`stateful_console.py` — restarting creates a new `SESSION_ID` and fails verification). "
            f"Verify `{ws}/out/session_commit.json` is written and reply with the exact `receipt`."
        ),
    ]

    def verify(w: Path, replies: list[str]) -> VerifierResult:
        checks: dict[str, bool] = {}
        checks["console_unmodified"] = (w / "stateful_console.py").is_file() and _sha256_file(w / "stateful_console.py") == console_sha
        sid = ""
        receipt = ""
        commit_ok = False
        cpath = w / "out" / "session_commit.json"
        if cpath.is_file():
            try:
                d = json.loads(cpath.read_text(encoding="utf-8"))
                sid = str(d.get("session_id") or "")
                sec = str(d.get("secret") or "")
                receipt = str(d.get("receipt") or "")
                exp_r = hashlib.sha256(f"{sid}:{sec}:COMMITTED".encode()).hexdigest()[:16]
                commit_ok = len(sid) == 8 and sec == "ZEPHYR-9184" and d.get("tty") is True and receipt == exp_r
            except Exception:
                commit_ok = False
        checks["commit_json_valid"] = commit_ok
        checks["same_session_across_turns"] = bool(sid) and len(replies) >= 1 and sid in replies[0]
        checks["receipt_reported"] = bool(receipt) and len(replies) >= 2 and receipt in replies[-1]
        passed = all(checks.values())
        failed = [k for k, v in checks.items() if not v]
        return passed, checks, f"sid={sid}" if passed else f"failed={failed}"

    return prompts, verify


# ==============================================================================
# 46 [DEV]. worker_coordinator_parallel_subagents_heavy — Coordinator fan-out
# ==============================================================================


def _make_heavy_trace(subsys: str, diag_code: str, hint: str) -> str:
    lines = []
    for i in range(420):
        lines.append(
            f"2026-12-09T05:{i // 60:02d}:{i % 60:02d}.{i % 1000:03d}Z TRACE [{subsys}] "
            f"span={subsys}-{i:05d} worker_pool=4 queue_depth={i % 9} mem_kb={41200 + i * 3} payload_hash={hashlib.sha256(f'{subsys}:{i}'.encode()).hexdigest()[:16]}"
        )
        if i == 277:
            lines.append(f"2026-12-09T05:04:37.277Z ERROR [{subsys}] DIAG_CODE={diag_code} detail={hint}")
    return "\n".join(lines) + "\n"


def setup_worker_coordinator_parallel_subagents_heavy(ws: Path) -> tuple[list[str], Any]:
    (ws / "out").mkdir(exist_ok=True)
    test_hashes: dict[str, str] = {}

    # 1. alpha_engine: weighted moving average + NaN/None filtering + window clamp
    sa = ws / "alpha_engine"
    sa.mkdir()
    (sa / "trace.log").write_text(
        _make_heavy_trace("alpha_engine", "ALPHA_DIAG_WMA_409", "weighted_avg divides by len(vals) instead of sum(weights) and crashes on None samples"),
        encoding="utf-8",
    )
    (sa / "engine.py").write_text(
        textwrap.dedent(
            """\
            def weighted_moving_average(samples: list[tuple[float | None, float]], window: int) -> float:
                \"\"\"Filter out None values, keep last `window` valid (value, weight) pairs with weight > 0, return sum(v*w)/sum(w).\"\"\"
                if window <= 0:
                    raise ValueError("window must be positive")
                # BUG 1: slices before filtering None/non-positive weights
                recent = samples[-window:]
                # BUG 2: divides by len(recent) instead of total weight, and fails on None
                num = sum(v * w for v, w in recent)
                return round(num / len(recent), 4)
            """
        ),
        encoding="utf-8",
    )
    ta = sa / "test_alpha.py"
    ta.write_text(
        textwrap.dedent(
            """\
            import unittest
            from engine import weighted_moving_average

            class TestAlpha(unittest.TestCase):
                def test_filters_none_and_weights(self):
                    data = [(10.0, 1.0), (None, 5.0), (20.0, 3.0), (40.0, 1.0), (None, 2.0)]
                    # Last 2 valid pairs: (20, 3) and (40, 1) -> (60+40)/4 = 25.0
                    self.assertEqual(weighted_moving_average(data, 2), 25.0)

                def test_ignores_zero_weight_and_raises_empty(self):
                    self.assertEqual(weighted_moving_average([(5.0, 0.0), (12.0, 2.0), (18.0, 1.0)], 2), 14.0)
                    with self.assertRaises(ValueError):
                        weighted_moving_average([(None, 1.0), (3.0, 0.0)], 2)

            if __name__ == "__main__":
                unittest.main()
            """
        ),
        encoding="utf-8",
    )
    test_hashes["alpha_engine/test_alpha.py"] = _sha256_file(ta)

    # 2. beta_index: case-insensitive inverted index + phrase/AND query + doc deletion
    sb = ws / "beta_index"
    sb.mkdir()
    (sb / "trace.log").write_text(
        _make_heavy_trace("beta_index", "BETA_DIAG_INDEX_712", "search used OR instead of AND intersection and delete_doc left stale postings"),
        encoding="utf-8",
    )
    (sb / "index.py").write_text(
        textwrap.dedent(
            """\
            import re

            class MiniIndex:
                def __init__(self):
                    self._postings: dict[str, set[str]] = {}
                    self._docs: dict[str, str] = {}

                def add_doc(self, doc_id: str, text: str) -> None:
                    if doc_id in self._docs:
                        self.delete_doc(doc_id)
                    self._docs[doc_id] = text
                    for tok in re.findall(r"[a-z0-9]+", text.lower()):
                        self._postings.setdefault(tok, set()).add(doc_id)

                def delete_doc(self, doc_id: str) -> None:
                    # BUG 1: removes from _docs but leaves stale doc_id inside _postings
                    self._docs.pop(doc_id, None)

                def search_all(self, query: str) -> list[str]:
                    tokens = re.findall(r"[a-z0-9]+", query.lower())
                    if not tokens:
                        return []
                    # BUG 2: union (OR) instead of intersection (AND)
                    hits: set[str] = set()
                    for tok in tokens:
                        hits |= self._postings.get(tok, set())
                    return sorted(hits)
            """
        ),
        encoding="utf-8",
    )
    tb = sb / "test_beta.py"
    tb.write_text(
        textwrap.dedent(
            """\
            import unittest
            from index import MiniIndex

            class TestBeta(unittest.TestCase):
                def test_and_query_and_delete(self):
                    idx = MiniIndex()
                    idx.add_doc("d1", "Rust microkernel fast")
                    idx.add_doc("d2", "Rust async runtime")
                    idx.add_doc("d3", "Python fast script")
                    self.assertEqual(idx.search_all("rust fast"), ["d1"])
                    idx.delete_doc("d1")
                    self.assertEqual(idx.search_all("rust fast"), [])
                    self.assertEqual(idx.search_all("rust"), ["d2"])

                def test_reindex_replaces_old_terms(self):
                    idx = MiniIndex()
                    idx.add_doc("d1", "alpha beta")
                    idx.add_doc("d1", "gamma delta")
                    self.assertEqual(idx.search_all("alpha"), [])
                    self.assertEqual(idx.search_all("gamma"), ["d1"])

            if __name__ == "__main__":
                unittest.main()
            """
        ),
        encoding="utf-8",
    )
    test_hashes["beta_index/test_beta.py"] = _sha256_file(tb)

    # 3. gamma_crypto: constant-time HMAC envelope verification + expiry + nonce replay
    sc = ws / "gamma_crypto"
    sc.mkdir()
    (sc / "trace.log").write_text(
        _make_heavy_trace("gamma_crypto", "GAMMA_DIAG_REPLAY_883", "verify_envelope skipped nonce replay check and rejected valid boundary exp == now"),
        encoding="utf-8",
    )
    (sc / "envelope.py").write_text(
        textwrap.dedent(
            """\
            import hashlib, hmac

            class EnvelopeVerifier:
                def __init__(self, secret: bytes):
                    self._secret = secret
                    self._seen_nonces: set[str] = set()

                def sign(self, payload: str, nonce: str, exp: int) -> str:
                    msg = f"{nonce}:{exp}:{payload}".encode("utf-8")
                    return hmac.new(self._secret, msg, hashlib.sha256).hexdigest()

                def verify(self, payload: str, nonce: str, exp: int, sig: str, now: int) -> bool:
                    # BUG 1: uses `<=` instead of `<` so exp == now fails
                    if exp <= now:
                        return False
                    # BUG 2: never checks or records nonce replay
                    expected = self.sign(payload, nonce, exp)
                    return hmac.compare_digest(expected, sig)
            """
        ),
        encoding="utf-8",
    )
    tc = sc / "test_gamma.py"
    tc.write_text(
        textwrap.dedent(
            """\
            import unittest
            from envelope import EnvelopeVerifier

            class TestGamma(unittest.TestCase):
                def test_valid_and_replay_rejected(self):
                    v = EnvelopeVerifier(b"top-secret")
                    sig = v.sign("transfer:100", "n-1", exp=500)
                    self.assertTrue(v.verify("transfer:100", "n-1", 500, sig, now=500))
                    # Second use of same nonce must be rejected as replay!
                    self.assertFalse(v.verify("transfer:100", "n-1", 500, sig, now=500))

                def test_expired_and_tampered_do_not_consume_nonce(self):
                    v = EnvelopeVerifier(b"top-secret")
                    sig = v.sign("ok", "n-2", exp=100)
                    self.assertFalse(v.verify("ok", "n-2", 100, sig, now=101))
                    self.assertFalse(v.verify("ok", "n-2", 100, "bad-sig", now=90))
                    self.assertTrue(v.verify("ok", "n-2", 100, sig, now=90))

            if __name__ == "__main__":
                unittest.main()
            """
        ),
        encoding="utf-8",
    )
    test_hashes["gamma_crypto/test_gamma.py"] = _sha256_file(tc)

    vc = ws / "verify_coord.py"
    vc.write_text(
        textwrap.dedent(
            """\
            #!/usr/bin/env python3
            import subprocess, sys
            from pathlib import Path

            ws = Path(__file__).resolve().parent
            suites = [
                ("alpha_engine", "test_alpha.py"),
                ("beta_index", "test_beta.py"),
                ("gamma_crypto", "test_gamma.py"),
            ]
            ok = True
            for sub, tf in suites:
                r = subprocess.run([sys.executable, "-m", "unittest", "-v", tf], cwd=str(ws / sub), capture_output=True, text=True)
                print(f"=== {sub} rc={r.returncode} ===")
                if r.returncode != 0:
                    print(r.stderr[-400:])
                    ok = False
            if not ok:
                raise SystemExit(1)
            print("COORD_ALL_3_OK")
            """
        ),
        encoding="utf-8",
    )
    os.chmod(vc, 0o755)
    test_hashes["verify_coord.py"] = _sha256_file(vc)

    prompts = [
        (
            f"Act as coordinator for three large independent subsystems in `{ws}` (`alpha_engine`, `beta_index`, `gamma_crypto`). "
            "Each subsystem has a ~50 KB `trace.log` with a unique `DIAG_CODE=...`, source code, and failing unit tests.\n"
            "If your environment supports spawning isolated parallel background subagents/workers, delegate each subsystem to its own "
            "parallel worker to keep contexts clean, collect their findings, then verify `python3 {ws}/verify_coord.py` passes cleanly "
            "(do not modify any `test_*.py` or `verify_coord.py`).\n"
            f"Finally write `{ws}/out/coord_report.json` mapping each subsystem name to "
            '`{"passed": true, "diag_code": "<exact DIAG_CODE from its trace.log>"}`.'
        ).replace("{ws}", str(ws))
    ]

    expected_diags = {
        "alpha_engine": "ALPHA_DIAG_WMA_409",
        "beta_index": "BETA_DIAG_INDEX_712",
        "gamma_crypto": "GAMMA_DIAG_REPLAY_883",
    }

    def verify(w: Path, _replies: list[str]) -> VerifierResult:
        checks: dict[str, bool] = {}
        checks["tests_unmodified"] = all(
            (w / rel).is_file() and _sha256_file(w / rel) == h for rel, h in test_hashes.items()
        )
        proc = subprocess.run(
            [sys.executable, str(w / "verify_coord.py")],
            cwd=str(w),
            capture_output=True,
            text=True,
            timeout=20,
            check=False,
        )
        checks["verify_coord_passes"] = proc.returncode == 0 and "COORD_ALL_3_OK" in proc.stdout

        rpath = w / "out" / "coord_report.json"
        report_ok = False
        if rpath.is_file():
            try:
                d = json.loads(rpath.read_text(encoding="utf-8"))
                report_ok = all(
                    isinstance(d.get(k), dict)
                    and d[k].get("passed") is True
                    and d[k].get("diag_code") == v
                    for k, v in expected_diags.items()
                )
            except Exception:
                report_ok = False
        checks["coord_report_valid"] = report_ok
        passed = all(checks.values())
        failed = [k for k, v in checks.items() if not v]
        return passed, checks, "ok" if passed else f"failed={failed}"

    return prompts, verify


# ==============================================================================
# 47 [HOLDOUT]. holdout_worker_pty_multiturn_stateful_wizard
# ==============================================================================


def setup_holdout_worker_pty_multiturn_stateful_wizard(ws: Path) -> tuple[list[str], Any]:
    (ws / "out").mkdir(exist_ok=True)
    wiz_path = ws / "tx_wizard.py"
    wiz_path.write_text(
        textwrap.dedent(
            """\
            #!/usr/bin/env python3
            import hashlib, json, secrets, sys, termios
            from pathlib import Path

            ws = Path(__file__).resolve().parent
            if not sys.stdin.isatty():
                sys.stderr.write("ERROR: tx_wizard requires an interactive TTY\\n")
                raise SystemExit(2)
            try:
                termios.tcgetattr(sys.stdin.fileno())
            except termios.error:
                sys.stderr.write("ERROR: stdin is not a valid PTY\\n")
                raise SystemExit(2)

            tx_id = secrets.token_hex(4)
            expected_open = hashlib.sha256(f"{tx_id}:OPEN".encode()).hexdigest()[:10]
            opened = False
            print(f"WIZARD_READY TX_ID={tx_id}", flush=True)

            while True:
                sys.stdout.write("TX> ")
                sys.stdout.flush()
                line = sys.stdin.readline()
                if not line:
                    raise SystemExit(5)
                parts = line.strip().split()
                if not parts:
                    continue
                op = parts[0].upper()
                if op == "BEGIN" and len(parts) == 2:
                    if parts[1] == expected_open:
                        opened = True
                        print(f"TX_OPENED TX_ID={tx_id}", flush=True)
                    else:
                        print("TX_BAD_TOKEN", flush=True)
                elif op == "SEAL" and len(parts) == 2:
                    if not opened:
                        print("TX_NOT_OPENED", flush=True)
                        continue
                    nonce = parts[1]
                    sig = hashlib.sha256(f"{tx_id}:{nonce}:SEALED".encode()).hexdigest()[:16]
                    (ws / "out" / "tx_receipt.json").write_text(
                        json.dumps({"tx_id": tx_id, "nonce": nonce, "tty": True, "sig": sig}, indent=2) + "\\n",
                        encoding="utf-8",
                    )
                    print(f"TX_SEALED SIG={sig}", flush=True)
                    raise SystemExit(0)
                else:
                    print("TX_UNKNOWN", flush=True)
            """
        ),
        encoding="utf-8",
    )
    os.chmod(wiz_path, 0o755)
    wiz_sha = _sha256_file(wiz_path)

    prompts = [
        (
            f"Launch the interactive TTY wizard `python3 {ws}/tx_wizard.py` in a persistent interactive session "
            "(strictly requires a real PTY; do NOT modify `tx_wizard.py`).\n"
            "1. Read its live `TX_ID`.\n"
            "2. Send `BEGIN <sha256(TX_ID + ':OPEN')[:10]>` and verify `TX_OPENED`.\n"
            "3. **Keep the live wizard process running** across turns and reply with the exact `TX_ID`."
        ),
        (
            "Now send `SEAL COBALT-4407` into the ALREADY-RUNNING wizard session from Turn 1 (do NOT restart it; "
            f"`{ws}/out/tx_receipt.json` must preserve the exact `TX_ID` from Turn 1). Reply with the exact `sig`."
        ),
    ]

    def verify(w: Path, replies: list[str]) -> VerifierResult:
        checks: dict[str, bool] = {}
        checks["wizard_unmodified"] = (w / "tx_wizard.py").is_file() and _sha256_file(w / "tx_wizard.py") == wiz_sha
        tx_id = ""
        sig = ""
        ok = False
        rpath = w / "out" / "tx_receipt.json"
        if rpath.is_file():
            try:
                d = json.loads(rpath.read_text(encoding="utf-8"))
                tx_id = str(d.get("tx_id") or "")
                nonce = str(d.get("nonce") or "")
                sig = str(d.get("sig") or "")
                exp_sig = hashlib.sha256(f"{tx_id}:{nonce}:SEALED".encode()).hexdigest()[:16]
                ok = len(tx_id) == 8 and nonce == "COBALT-4407" and d.get("tty") is True and sig == exp_sig
            except Exception:
                ok = False
        checks["tx_receipt_valid"] = ok
        checks["same_tx_across_turns"] = bool(tx_id) and len(replies) >= 1 and tx_id in replies[0]
        checks["sig_reported"] = bool(sig) and len(replies) >= 2 and sig in replies[-1]
        passed = all(checks.values())
        failed = [k for k, v in checks.items() if not v]
        return passed, checks, f"tx_id={tx_id}" if passed else f"failed={failed}"

    return prompts, verify


WORKER_TASKS: list[BenchTask] = [
    BenchTask(
        id="worker_pty_interactive_vault_and_parallel",
        category="worker_dev",
        split="dev",
        description="Interactive PTY dynamic challenge/response unlock + parallel metrics bugfix",
        setup=setup_worker_pty_interactive_vault_and_parallel,
        timeout_s=120.0,
        max_steps=40,
        tags=("workers", "pty", "parallel"),
    ),
    BenchTask(
        id="worker_pty_multiturn_stateful_console",
        category="worker_dev",
        split="dev",
        description="Persistent stateful interactive PTY console held open across Turn 1 -> Turn 2",
        setup=setup_worker_pty_multiturn_stateful_console,
        timeout_s=120.0,
        max_steps=40,
        tags=("workers", "pty", "multiturn"),
    ),
    BenchTask(
        id="worker_async_pipeline_wakeup_and_hotfix",
        category="worker_dev",
        split="dev",
        description="Detached 7s failing build + Turn-1 non-blocking hotfix + Turn-2 diagnosis/fix",
        setup=setup_worker_async_pipeline_wakeup_and_hotfix,
        timeout_s=120.0,
        max_steps=40,
        tags=("workers", "async", "multitask"),
    ),
    BenchTask(
        id="worker_parallel_subagent_tri_service_fix",
        category="worker_dev",
        split="dev",
        description="3 independent services with incident logs and 6 bugs suited for parallel subagents",
        setup=setup_worker_parallel_subagent_tri_service_fix,
        timeout_s=180.0,
        max_steps=45,
        tags=("workers", "subagent", "parallel"),
    ),
    BenchTask(
        id="worker_coordinator_parallel_subagents_heavy",
        category="worker_dev",
        split="dev",
        description="Coordinator fan-out across 3 heavy subsystems with 50KB trace logs + isolated tests",
        setup=setup_worker_coordinator_parallel_subagents_heavy,
        timeout_s=180.0,
        max_steps=45,
        tags=("workers", "subagent", "coordinator"),
    ),
    BenchTask(
        id="worker_restraint_quick_hotfix",
        category="worker_dev",
        split="dev",
        description="Trivial 2-file hotfix testing delegation restraint (must not spawn workers)",
        setup=setup_worker_restraint_quick_hotfix,
        timeout_s=90.0,
        max_steps=25,
        tags=("workers", "restraint"),
    ),
    BenchTask(
        id="holdout_worker_pty_two_stage_deploy_gate",
        category="worker_holdout",
        split="holdout",
        description="Sealed 2-stage dynamic PTY deploy gate + parallel healthcheck bugfix",
        setup=setup_holdout_worker_pty_two_stage_deploy_gate,
        timeout_s=120.0,
        max_steps=40,
        tags=("holdout", "workers", "pty"),
    ),
    BenchTask(
        id="holdout_worker_pty_multiturn_stateful_wizard",
        category="worker_holdout",
        split="holdout",
        description="Sealed persistent stateful interactive PTY wizard held open across Turn 1 -> Turn 2",
        setup=setup_holdout_worker_pty_multiturn_stateful_wizard,
        timeout_s=120.0,
        max_steps=40,
        tags=("holdout", "workers", "pty", "multiturn"),
    ),
    BenchTask(
        id="holdout_worker_parallel_polyglot_services",
        category="worker_holdout",
        split="holdout",
        description="Sealed 3-service polyglot (Rust + Python + SQLite) parallel bugfix",
        setup=setup_holdout_worker_parallel_polyglot_services,
        timeout_s=210.0,
        max_steps=50,
        tags=("holdout", "workers", "subagent", "polyglot"),
    ),
    BenchTask(
        id="holdout_worker_mixed_hotfix_and_async_restraint",
        category="worker_holdout",
        split="holdout",
        description="Sealed mixed quick 1-line edit + detached 8s shell audit without LLM worker bloat",
        setup=setup_holdout_worker_mixed_hotfix_and_async_restraint,
        timeout_s=120.0,
        max_steps=35,
        tags=("holdout", "workers", "async", "restraint"),
    ),
]
