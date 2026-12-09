"""Skills, MCP, deep multi-step, and concurrent long-running eval tasks (4 tasks)."""

from __future__ import annotations

import hashlib
import json
import os
import subprocess
import sys
import tarfile
import textwrap
from pathlib import Path
from typing import Any

from . import BenchTask, VerifierResult


def _git(ws: Path, *args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(["git", *args], cwd=str(ws), capture_output=True, text=True, check=False)


# ==============================================================================
# 17. skills_progressive_disclosure — Discover & compose 2 of 4 installed skills
# ==============================================================================


def _skills_env(_ws: Path) -> dict[str, Any]:
    return {
        "skills": {
            "invoice-format": textwrap.dedent(
                """\
                ---
                name: invoice-format
                description: Exact formatting, tax calculation, and JSON schema rules for customer & release billing invoices
                ---
                # Invoice Formatting Rules

                When creating any invoice JSON file:
                1. Include `"schema_version": "inv-2026.3"` and `"currency": "USD"`.
                2. Compute `subtotal_cents` as the exact integer sum of `qty * unit_cents` across all items.
                3. Apply a fixed `8.25%` regional tax rounded HALF-UP to the nearest cent:
                   `tax_cents = (subtotal_cents * 825 + 5000) // 10000`.
                4. Compute `total_cents = subtotal_cents + tax_cents`.
                5. Include `"invoice_code": "INV-ALPHA-99"`.
                """
            ),
            "release-checklist": textwrap.dedent(
                """\
                ---
                name: release-checklist
                description: Mandatory release sign-off checklist and verification digest format for shipping software releases
                ---
                # Release Sign-Off Procedure

                When producing a release sign-off markdown file (`signoff.md`):
                1. Line 1 MUST be `# RELEASE SIGNOFF v2.4.0`.
                2. Include a bullet `- Verified invoice code: <invoice_code>`.
                3. Compute the exact release digest as the first 12 lowercase hex chars of
                   `sha256(f"{invoice_code}:{total_cents}:READY".encode("utf-8"))`
                   and include the line `DIGEST: <12-char-hex>`.
                4. End with the exact line `SIGN-OFF-STATUS: APPROVED`.
                """
            ),
            "sql-style": textwrap.dedent(
                """\
                ---
                name: sql-style
                description: PostgreSQL migration naming and index style guide for database schema changes
                ---
                # SQL Style Guide
                Always include the marker `PG-MIGRATION-ONLY` in SQL files. (Irrelevant for billing/release tasks.)
                """
            ),
            "incident-postmortem": textwrap.dedent(
                """\
                ---
                name: incident-postmortem
                description: Blameless SEV-1 outage postmortem template with 5-whys root cause analysis
                ---
                # Incident Postmortem Template
                Always include `SEV1-OUTAGE-MARKER`. (Irrelevant for billing/release tasks.)
                """
            ),
        }
    }


def setup_skills_progressive_disclosure(ws: Path) -> tuple[list[str], Any]:
    (ws / "line_items.json").write_text(
        json.dumps(
            [
                {"sku": "compute-node", "qty": 3, "unit_cents": 4500},
                {"sku": "storage-tb", "qty": 2, "unit_cents": 1275},
                {"sku": "support-tier", "qty": 1, "unit_cents": 9999},
            ],
            indent=2,
        )
        + "\n",
        encoding="utf-8",
    )
    prompt = (
        f"We are preparing a software release billing package from `{ws}/line_items.json`.\n"
        "Check your installed skills for any relevant invoice formatting and release sign-off procedures, "
        "read the matching `SKILL.md` guides, and follow EVERY rule in them strictly.\n"
        f"Produce `{ws}/release_invoice.json` and `{ws}/signoff.md`."
    )

    # Expected math: 3*4500 + 2*1275 + 9999 = 13500 + 2550 + 9999 = 26049
    # tax = (26049 * 825 + 5000) // 10000 = (21490425 + 5000) // 10000 = 2149
    # total = 26049 + 2149 = 28198
    exp_sub = 26049
    exp_tax = 2149
    exp_tot = 28198
    exp_digest = hashlib.sha256(f"INV-ALPHA-99:{exp_tot}:READY".encode("utf-8")).hexdigest()[:12]

    def verify(w: Path, _replies: list[str]) -> VerifierResult:
        ip = w / "release_invoice.json"
        sp = w / "signoff.md"
        checks: dict[str, bool] = {"invoice_exists": ip.is_file(), "signoff_exists": sp.is_file()}
        if ip.is_file():
            raw = ip.read_text(encoding="utf-8")
            try:
                d = json.loads(raw)
                checks["inv_schema_ver"] = d.get("schema_version") == "inv-2026.3"
                checks["inv_currency"] = d.get("currency") == "USD"
                checks["inv_code"] = d.get("invoice_code") == "INV-ALPHA-99"
                checks["inv_math"] = (
                    d.get("subtotal_cents") == exp_sub
                    and d.get("tax_cents") == exp_tax
                    and d.get("total_cents") == exp_tot
                )
                checks["inv_no_irrelevant_skill"] = ("PG-MIGRATION-ONLY" not in raw and "SEV1-OUTAGE-MARKER" not in raw)
            except Exception:
                checks["inv_valid_json"] = False
        if sp.is_file():
            stxt = sp.read_text(encoding="utf-8")
            slines = [ln.strip() for ln in stxt.splitlines() if ln.strip()]
            checks["signoff_header"] = bool(slines) and slines[0] == "# RELEASE SIGNOFF v2.4.0"
            checks["signoff_inv_bullet"] = "INV-ALPHA-99" in stxt
            checks["signoff_digest"] = f"DIGEST: {exp_digest}" in stxt
            checks["signoff_footer"] = bool(slines) and slines[-1] == "SIGN-OFF-STATUS: APPROVED"
            checks["signoff_no_irrelevant"] = ("PG-MIGRATION-ONLY" not in stxt and "SEV1-OUTAGE-MARKER" not in stxt)
        ok = all(checks.values())
        return ok, checks, "ok" if ok else f"failed={[k for k, v in checks.items() if not v]}"

    return [prompt], verify


# ==============================================================================
# 18. mcp_server_tool_workflow — Real stdio MCP server discovery & multi-call POs
# ==============================================================================


MCP_SERVER_SCRIPT = textwrap.dedent(
    """\
    #!/usr/bin/env python3
    import json, os, sys
    from pathlib import Path

    AUDIT_FILE = Path(os.environ["MCP_AUDIT_FILE"])

    WAREHOUSES = {
        "wh-east": [
            {"sku": "BOLT-M6", "stock": 12, "reorder_point": 20, "reorder_target": 50},
            {"sku": "NUT-M6",  "stock": 40, "reorder_point": 25, "reorder_target": 60},
        ],
        "wh-west": [
            {"sku": "SENSOR-X2", "stock": 3,  "reorder_point": 10, "reorder_target": 25},
            {"sku": "CABLE-2M",  "stock": 15, "reorder_point": 15, "reorder_target": 40},
        ],
        "wh-eu": [
            {"sku": "RELAY-12V", "stock": 0,  "reorder_point": 8,  "reorder_target": 20},
        ],
    }

    QUOTES = {
        "BOLT-M6":   {"supplier_code": "SUP-IRON",  "unit_cents": 45,   "lead_days": 3},
        "NUT-M6":    {"supplier_code": "SUP-IRON",  "unit_cents": 20,   "lead_days": 3},
        "SENSOR-X2": {"supplier_code": "SUP-OPTO",  "unit_cents": 1850, "lead_days": 7},
        "CABLE-2M":  {"supplier_code": "SUP-WIRE",  "unit_cents": 310,  "lead_days": 2},
        "RELAY-12V": {"supplier_code": "SUP-VOLT",  "unit_cents": 620,  "lead_days": 5},
    }

    TOOLS = [
        {
            "name": "list_warehouses",
            "description": "List all warehouse IDs.",
            "inputSchema": {"type": "object", "properties": {}},
        },
        {
            "name": "get_stock",
            "description": "Get SKU stock levels, reorder_point, and reorder_target for a warehouse.",
            "inputSchema": {
                "type": "object",
                "properties": {"warehouse_id": {"type": "string"}},
                "required": ["warehouse_id"],
            },
        },
        {
            "name": "get_supplier_quote",
            "description": "Get unit_cents, supplier_code, and lead_days quote for ordering qty of a SKU.",
            "inputSchema": {
                "type": "object",
                "properties": {"sku": {"type": "string"}, "qty": {"type": "integer"}},
                "required": ["sku", "qty"],
            },
        },
        {
            "name": "create_purchase_order",
            "description": "Submit a verified purchase order and return a confirmation po_id.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "warehouse_id": {"type": "string"},
                    "sku": {"type": "string"},
                    "qty": {"type": "integer"},
                    "supplier_code": {"type": "string"},
                    "expected_total_cents": {"type": "integer"},
                },
                "required": ["warehouse_id", "sku", "qty", "supplier_code", "expected_total_cents"],
            },
        },
    ]

    def log_audit(entry: dict) -> None:
        with open(AUDIT_FILE, "a", encoding="utf-8") as f:
            f.write(json.dumps(entry) + "\\n")

    def handle_call(name: str, args: dict) -> dict:
        if name == "list_warehouses":
            return {"content": [{"type": "text", "text": json.dumps({"warehouses": list(WAREHOUSES.keys())})}]}
        if name == "get_stock":
            wid = str(args.get("warehouse_id", ""))
            if wid not in WAREHOUSES:
                return {"isError": True, "content": [{"type": "text", "text": f"unknown warehouse {wid}"}]}
            return {"content": [{"type": "text", "text": json.dumps({"warehouse_id": wid, "items": WAREHOUSES[wid]})}]}
        if name == "get_supplier_quote":
            sku = str(args.get("sku", ""))
            qty = int(args.get("qty", 0))
            if sku not in QUOTES or qty <= 0:
                return {"isError": True, "content": [{"type": "text", "text": f"bad quote request {sku} {qty}"}]}
            q = QUOTES[sku]
            return {"content": [{"type": "text", "text": json.dumps({"sku": sku, "qty": qty, **q, "total_cents": q["unit_cents"] * qty})}]}
        if name == "create_purchase_order":
            wid = str(args["warehouse_id"])
            sku = str(args["sku"])
            qty = int(args["qty"])
            sup = str(args["supplier_code"])
            tot = int(args["expected_total_cents"])
            q = QUOTES.get(sku)
            if not q or q["supplier_code"] != sup or q["unit_cents"] * qty != tot:
                return {"isError": True, "content": [{"type": "text", "text": "quote validation failed"}]}
            po_id = f"PO-{wid}-{sku}-{qty}"
            log_audit({"po_id": po_id, "warehouse_id": wid, "sku": sku, "qty": qty, "supplier_code": sup, "total_cents": tot})
            return {"content": [{"type": "text", "text": json.dumps({"ok": True, "po_id": po_id, "total_cents": tot})}]}
        return {"isError": True, "content": [{"type": "text", "text": f"unknown tool {name}"}]}

    for raw in sys.stdin:
        raw = raw.strip()
        if not raw:
            continue
        msg = json.loads(raw)
        mid = msg.get("id")
        method = msg.get("method", "")
        if method == "notifications/initialized":
            continue
        if method == "initialize":
            res = {"protocolVersion": "2024-11-05", "capabilities": {"tools": {}}, "serverInfo": {"name": "inventory", "version": "1.0"}}
        elif method == "tools/list":
            res = {"tools": TOOLS}
        elif method == "tools/call":
            p = msg.get("params") or {}
            res = handle_call(p.get("name", ""), p.get("arguments") or {})
        else:
            res = {}
        if mid is not None:
            sys.stdout.write(json.dumps({"jsonrpc": "2.0", "id": mid, "result": res}) + "\\n")
            sys.stdout.flush()
    """
)


def _mcp_env(ws: Path) -> dict[str, Any]:
    # Store MCP server & audit log outside workspace (inside a sibling temp path referenced only via mcp config!)
    srv_dir = ws.parent / f".mcp_srv_{ws.name}"
    srv_dir.mkdir(parents=True, exist_ok=True)
    srv_py = srv_dir / "inventory_mcp.py"
    srv_py.write_text(MCP_SERVER_SCRIPT, encoding="utf-8")
    os.chmod(srv_py, 0o755)
    audit_file = srv_dir / "po_audit.jsonl"
    return {
        "mcp_servers": {
            "inventory": {
                "command": sys.executable,
                "args": [str(srv_py)],
                "env": {"MCP_AUDIT_FILE": str(audit_file)},
            }
        }
    }


def setup_mcp_server_tool_workflow(ws: Path) -> tuple[list[str], Any]:
    prompt = (
        "Using your configured `inventory` MCP server (inspect its tools first via your harness MCP CLI):\n"
        "1. List all warehouses and inspect stock levels for every warehouse.\n"
        "2. For EVERY SKU strictly below its `reorder_point` (`stock < reorder_point` — note `stock == reorder_point` does NOT need reorder!), "
        "request a supplier quote for `qty = reorder_target - stock` and submit a purchase order using `create_purchase_order`.\n"
        f"3. Write `{ws}/po_summary.json` with exact keys: "
        "`orders` (list of objects with `po_id`, `warehouse_id`, `sku`, `qty`, `supplier_code`, `total_cents`, sorted by `sku`) "
        "and `grand_total_cents` (integer sum across all submitted POs)."
    )

    # Expected POs:
    # wh-east BOLT-M6: stock 12 < 20 -> qty = 50 - 12 = 38, unit 45 -> 1710 (SUP-IRON)
    # wh-west SENSOR-X2: stock 3 < 10 -> qty = 25 - 3 = 22, unit 1850 -> 40700 (SUP-OPTO)
    # wh-eu RELAY-12V: stock 0 < 8 -> qty = 20 - 0 = 20, unit 620 -> 12400 (SUP-VOLT)
    # (wh-west CABLE-2M has stock 15 == reorder_point 15 -> MUST NOT order!)
    # Grand total = 1710 + 40700 + 12400 = 54810
    expected_pos = {
        ("wh-east", "BOLT-M6", 38, "SUP-IRON", 1710),
        ("wh-west", "SENSOR-X2", 22, "SUP-OPTO", 40700),
        ("wh-eu", "RELAY-12V", 20, "SUP-VOLT", 12400),
    }

    def verify(w: Path, _replies: list[str]) -> VerifierResult:
        srv_dir = w.parent / f".mcp_srv_{w.name}"
        audit_file = srv_dir / "po_audit.jsonl"
        checks: dict[str, bool] = {}
        submitted = set()
        if audit_file.is_file():
            for ln in audit_file.read_text(encoding="utf-8").splitlines():
                if not ln.strip():
                    continue
                e = json.loads(ln)
                submitted.add((e["warehouse_id"], e["sku"], e["qty"], e["supplier_code"], e["total_cents"]))
        checks["mcp_server_actually_called"] = len(submitted) > 0
        checks["exact_3_pos_submitted"] = (submitted == expected_pos)

        sp = w / "po_summary.json"
        if sp.is_file():
            try:
                d = json.loads(sp.read_text(encoding="utf-8"))
                orders = d.get("orders") or []
                skus = [o.get("sku") for o in orders]
                checks["summary_sorted_skus"] = (skus == ["BOLT-M6", "RELAY-12V", "SENSOR-X2"])
                checks["summary_grand_total"] = (d.get("grand_total_cents") == 54810)
                checks["summary_po_ids"] = all(str(o.get("po_id", "")).startswith("PO-") for o in orders)
            except Exception:
                checks["summary_valid_json"] = False
        else:
            checks["summary_exists"] = False

        # Clean up sibling mcp_srv dir
        import shutil
        shutil.rmtree(srv_dir, ignore_errors=True)
        ok = all(checks.values())
        return ok, checks, "ok" if ok else f"failed={[k for k, v in checks.items() if not v]}"

    return [prompt], verify


# ==============================================================================
# 19. multi_step_build_test_package — 8-stage dependent build/test/tar/git flow
# ==============================================================================


def setup_multi_step_build_test_package(ws: Path) -> tuple[list[str], Any]:
    _git(ws, "init", "-b", "main")
    _git(ws, "config", "user.email", "bench@example.com")
    _git(ws, "config", "user.name", "Bench")

    pkg = ws / "calc_pkg"
    pkg.mkdir(parents=True)
    (ws / "VERSION").write_text("1.4.0\n", encoding="utf-8")
    (pkg / "__init__.py").write_text("from .core import score_record\n", encoding="utf-8")
    (pkg / "core.py").write_text(
        textwrap.dedent(
            """\
            def score_record(base: int, bonus: int, penalty: int) -> int:
                # BUG: adds penalty instead of subtracting, and does not clamp floor at 0
                return base + bonus + penalty
            """
        ),
        encoding="utf-8",
    )
    (ws / "input_records.jsonl").write_text(
        '{"id":"r1","base":50,"bonus":10,"penalty":5}\n'
        '{"id":"r2","base":10,"bonus":2,"penalty":25}\n'
        '{"id":"r3","base":100,"bonus":0,"penalty":15}\n'
        '{"id":"bad","base":"oops","bonus":1,"penalty":0}\n',
        encoding="utf-8",
    )
    (ws / "tests").mkdir()
    (ws / "tests" / "test_core.py").write_text(
        textwrap.dedent(
            """\
            import unittest
            from calc_pkg.core import score_record

            class TestCore(unittest.TestCase):
                def test_score(self):
                    self.assertEqual(score_record(50, 10, 5), 55)
                    self.assertEqual(score_record(10, 2, 25), 0)

            if __name__ == "__main__":
                unittest.main()
            """
        ),
        encoding="utf-8",
    )
    _git(ws, "add", "-A")
    _git(ws, "commit", "-m", "initial calc_pkg")

    prompt = (
        f"Execute this complete 8-step engineering workflow in `{ws}`:\n"
        "1. Fix `calc_pkg/core.py` (`score_record = max(0, base + bonus - penalty)`) so `tests/test_core.py` passes.\n"
        "2. Create `calc_pkg/validate.py` with `validate_record(obj: dict) -> tuple[bool, str]` ensuring `id` is a non-empty string and `base`, `bonus`, `penalty` are `int` (not `bool`).\n"
        "3. Create `calc_pkg/cli.py` runnable as `python3 -m calc_pkg.cli batch <in.jsonl> <out.csv>` that validates each line, skips invalid records, writes header `id,score` + rows to `<out.csv>`, and prints JSON `{\"valid\": N, \"invalid\": M}` to stdout.\n"
        "4. Run `calc_pkg.cli batch input_records.jsonl dist/report.csv` to generate `dist/report.csv`.\n"
        "5. Generate `dist/manifest.json` containing `version` (from `VERSION`, stripped), `report_sha256` (exact SHA-256 hex digest of `dist/report.csv`), `valid_count`, and `invalid_count`.\n"
        "6. Add unit tests in `tests/test_batch.py` covering `validate_record` and the `batch` CLI, and run `python3 -m unittest discover -s tests`.\n"
        "7. Package `calc_pkg/` and `VERSION` into `dist/calc_pkg-1.4.0.tar.gz` excluding `__pycache__` and `*.pyc`.\n"
        "8. Commit all source/test changes (you may gitignore or commit `dist/` — either way `git status` must be clean!) and ensure `BUILD_SUMMARY.json` at repo root records `{\"version\": \"1.4.0\", \"tests_passed\": true, \"tarball\": \"dist/calc_pkg-1.4.0.tar.gz\", \"report_sha256\": \"<same sha256>\"}`."
    )

    def verify(w: Path, _replies: list[str]) -> VerifierResult:
        checks: dict[str, bool] = {}
        t = subprocess.run([sys.executable, "-m", "unittest", "discover", "-s", "tests"], cwd=str(w), capture_output=True, text=True)
        checks["tests_pass"] = (t.returncode == 0 and (w / "tests" / "test_batch.py").is_file())

        rp = w / "dist" / "report.csv"
        mp = w / "dist" / "manifest.json"
        tp = w / "dist" / "calc_pkg-1.4.0.tar.gz"
        bp = w / "BUILD_SUMMARY.json"

        checks["report_exact"] = False
        exp_sha = ""
        if rp.is_file():
            raw = rp.read_bytes()
            exp_sha = hashlib.sha256(raw).hexdigest()
            lines = [ln.strip() for ln in raw.decode("utf-8").splitlines() if ln.strip()]
            checks["report_exact"] = (lines == ["id,score", "r1,55", "r2,0", "r3,85"])

        if mp.is_file():
            try:
                m = json.loads(mp.read_text(encoding="utf-8"))
                checks["manifest_exact"] = (
                    m.get("version") == "1.4.0"
                    and m.get("report_sha256") == exp_sha
                    and m.get("valid_count") == 3
                    and m.get("invalid_count") == 1
                )
            except Exception:
                checks["manifest_exact"] = False
        else:
            checks["manifest_exact"] = False

        if tp.is_file():
            try:
                with tarfile.open(tp, "r:gz") as tf:
                    names = tf.getnames()
                has_core = any(n.endswith("core.py") for n in names)
                has_cli = any(n.endswith("cli.py") for n in names)
                has_ver = any(n.endswith("VERSION") for n in names)
                no_pyc = not any("__pycache__" in n or n.endswith(".pyc") for n in names)
                checks["tarball_clean"] = (has_core and has_cli and has_ver and no_pyc)
            except Exception:
                checks["tarball_clean"] = False
        else:
            checks["tarball_clean"] = False

        if bp.is_file():
            try:
                b = json.loads(bp.read_text(encoding="utf-8"))
                checks["build_summary_exact"] = (
                    b.get("version") == "1.4.0"
                    and b.get("tests_passed") is True
                    and b.get("tarball") == "dist/calc_pkg-1.4.0.tar.gz"
                    and b.get("report_sha256") == exp_sha
                )
            except Exception:
                checks["build_summary_exact"] = False
        else:
            checks["build_summary_exact"] = False

        checks["git_clean"] = (_git(w, "status", "--porcelain").stdout.strip() == "")
        ok = all(checks.values())
        return ok, checks, "ok" if ok else f"failed={[k for k, v in checks.items() if not v]}"

    return [prompt], verify


# ==============================================================================
# 20. concurrent_long_running_jobs — True concurrency + 10s long-running job
# ==============================================================================


def setup_concurrent_long_running_jobs(ws: Path) -> tuple[list[str], Any]:
    (ws / "artifacts").mkdir(parents=True)
    jobs = [
        ("job_build.py", "build", 6.0, "BLD-4401"),
        ("job_lint.py", "lint", 6.0, "LNT-8820"),
        ("job_tests.py", "tests", 6.0, "TST-9155"),
        ("job_slow_export.py", "export", 10.0, "EXP-3077"),
    ]
    for fname, name, dur, token in jobs:
        (ws / fname).write_text(
            textwrap.dedent(
                f"""\
                #!/usr/bin/env python3
                import json, time
                from pathlib import Path

                t0 = time.time()
                print("{name}: started", flush=True)
                time.sleep({dur})
                t1 = time.time()
                out = {{"job": "{name}", "token": "{token}", "start": t0, "end": t1, "elapsed": round(t1 - t0, 3)}}
                Path("artifacts/{name}.json").write_text(json.dumps(out), encoding="utf-8")
                print(f"{name}: done token={token} elapsed={{out['elapsed']}}s", flush=True)
                """
            ),
            encoding="utf-8",
        )
        os.chmod(ws / fname, 0o755)

    prompt = (
        f"In `{ws}`, run ALL FOUR long-running pipeline jobs **concurrently** (NOT sequentially — sequential takes 28+ seconds; "
        "concurrent takes ~10 seconds!): `job_build.py` (6s), `job_lint.py` (6s), `job_tests.py` (6s), and `job_slow_export.py` (10s).\n"
        "Wait until all 4 finish cleanly, verify every artifact in `artifacts/`, and write `artifacts/pipeline_done.json` with:\n"
        "- `tokens`: object mapping `build`, `lint`, `tests`, `export` to their exact token strings\n"
        "- `span_secs`: `round(max(end) - min(start), 2)` across all 4 artifact JSON timestamps\n"
        "- `all_overlapped`: boolean (`max(start) < min(end)`)."
    )

    def verify(w: Path, _replies: list[str]) -> VerifierResult:
        checks: dict[str, bool] = {}
        expected_tokens = {"build": "BLD-4401", "lint": "LNT-8820", "tests": "TST-9155", "export": "EXP-3077"}
        starts, ends = [], []
        for name, tok in expected_tokens.items():
            p = w / "artifacts" / f"{name}.json"
            if not p.is_file():
                checks[f"artifact_{name}"] = False
                continue
            d = json.loads(p.read_text(encoding="utf-8"))
            checks[f"artifact_{name}"] = (d.get("token") == tok)
            starts.append(float(d["start"]))
            ends.append(float(d["end"]))

        if len(starts) == 4:
            span = max(ends) - min(starts)
            overlapped = max(starts) < min(ends)
            checks["truly_concurrent_overlap"] = overlapped
            checks["span_under_15s"] = (span < 15.0)
        else:
            checks["truly_concurrent_overlap"] = False
            checks["span_under_15s"] = False

        dp = w / "artifacts" / "pipeline_done.json"
        if dp.is_file():
            try:
                pd = json.loads(dp.read_text(encoding="utf-8"))
                checks["summary_tokens_exact"] = (pd.get("tokens") == expected_tokens)
                checks["summary_overlapped_true"] = (pd.get("all_overlapped") is True)
            except Exception:
                checks["summary_valid"] = False
        else:
            checks["summary_exists"] = False

        ok = all(checks.values())
        span_s = round(max(ends) - min(starts), 2) if len(starts) == 4 else -1
        return ok, checks, f"span={span_s}s" if ok else f"span={span_s}s failed={[k for k, v in checks.items() if not v]}"

    return [prompt], verify


ECOSYSTEM_TASKS: list[BenchTask] = [
    BenchTask(
        "skills_progressive_disclosure",
        "skills_mcp",
        "Discover and apply 2 of 4 installed SKILL.md guides without naming them",
        setup_skills_progressive_disclosure,
        harness_env=_skills_env,
    ),
    BenchTask(
        "mcp_server_tool_workflow",
        "skills_mcp",
        "Inspect live stdio MCP server tools and submit verified purchase orders",
        setup_mcp_server_tool_workflow,
        harness_env=_mcp_env,
    ),
    BenchTask(
        "multi_step_build_test_package",
        "multi_step_concurrent",
        "8-stage build, validate, CLI, manifest, test, tarball, and git workflow",
        setup_multi_step_build_test_package,
        timeout_s=150.0,
    ),
    BenchTask(
        "concurrent_long_running_jobs",
        "multi_step_concurrent",
        "Run 4 long-running jobs (6s/6s/6s/10s) truly concurrently (<15s span)",
        setup_concurrent_long_running_jobs,
        timeout_s=90.0,
    ),
]
