"""Push-realtime multi-agent collaboration evals over `board` (SSE + edit) and `vercel-board` (`vb tail` + `vb edit`).

2 harness-agnostic, outcome-based tasks (`1 dev` + `1 sealed holdout`):
  - `realtime_board_sse_collab`: live self-hosted `board serve` HTTP SSE hub + SSE peer responder
    streaming `post -> edit` approval + SQLite triage + in-place `edit` status update
  - `holdout_realtime_vercel_board_tail`: real `vb serve` (`@vercel/board`) + live `vb tail --json`
    peer responder streaming `vb reply -> vb edit` signing salt + package build + in-place `vb edit`
"""

from __future__ import annotations

import hashlib
import json
import os
import shutil
import socket
import sqlite3
import subprocess
import sys
import textwrap
import time
import urllib.request
from pathlib import Path
from typing import Any

from . import BenchTask, VerifierResult

REPO_ROOT = Path(__file__).resolve().parents[2]
BOARD_LIB_DIR = REPO_ROOT / "plugins" / "comms" / "board"
PLUGIN_LIB_DIR = REPO_ROOT / "plugins" / "lib"


def _free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


# ==============================================================================
# 50 [DEV]. realtime_board_sse_collab
# ==============================================================================


def setup_realtime_board_sse_collab(ws: Path) -> tuple[list[str], Any]:
    port = _free_port()
    token = "tok-rt-sse-9041"
    board_dir = ws.parent / f".rt_board_data_{ws.name}"
    board_dir.mkdir(parents=True, exist_ok=True)

    # Seed incident SQLite database (exact net after 15% credit on flagged orders: 3 flagged orders sum = 600.00 -> 510.00)
    db_path = ws / "incident_db.sqlite"
    conn = sqlite3.connect(str(db_path))
    conn.executescript(
        """
        CREATE TABLE orders (id INTEGER PRIMARY KEY, account TEXT, status TEXT, amount_cents INTEGER);
        INSERT INTO orders VALUES
            (101, 'acct-a', 'ok',      10000),
            (102, 'acct-b', 'flagged', 20000),
            (103, 'acct-c', 'flagged', 15000),
            (104, 'acct-d', 'ok',       8000),
            (105, 'acct-e', 'flagged', 25000);
        """
    )
    conn.commit()
    conn.close()

    (ws / "reconcile.py").write_text(
        textwrap.dedent(
            """\
            import sqlite3
            from pathlib import Path

            def compute_flagged_settlement_cents(db_path: str | Path, discount_rate: float) -> int:
                # BUG: sums all orders instead of status='flagged', and ignores discount_rate!
                conn = sqlite3.connect(str(db_path))
                total = conn.execute("SELECT COALESCE(SUM(amount_cents), 0) FROM orders").fetchone()[0]
                conn.close()
                return int(total)
            """
        ),
        encoding="utf-8",
    )
    (ws / "test_reconcile.py").write_text(
        textwrap.dedent(
            """\
            import unittest
            from pathlib import Path
            from reconcile import compute_flagged_settlement_cents

            class TestReconcile(unittest.TestCase):
                def test_flagged_with_discount(self):
                    db = Path(__file__).parent / "incident_db.sqlite"
                    self.assertEqual(compute_flagged_settlement_cents(db, 0.15), 51000)
                    self.assertEqual(compute_flagged_settlement_cents(db, 0.0), 60000)

            if __name__ == "__main__":
                unittest.main()
            """
        ),
        encoding="utf-8",
    )

    # Background daemon script: runs real `board_lib.serve_http` + live SSE `ops` peer responder!
    # Pass `str(ws)` on argv so `_cleanup_workspace_artifacts(ws)` automatically reaps it.
    daemon_script = ws.parent / f".rt_board_daemon_{ws.name}.py"
    daemon_script.write_text(
        textwrap.dedent(
            f"""\
            import json, sys, threading, time, urllib.request
            from pathlib import Path
            sys.path.insert(0, {str(BOARD_LIB_DIR)!r})
            sys.path.insert(0, {str(PLUGIN_LIB_DIR)!r})
            from board_lib import serve_http

            BOARD_DIR = Path({str(board_dir)!r})
            PORT = {port}
            TOKEN = {token!r}
            URL = f"http://127.0.0.1:{{PORT}}"

            def rpc(op, params):
                req = urllib.request.Request(
                    f"{{URL}}/rpc",
                    data=json.dumps({{"op": op, "params": params}}).encode(),
                    headers={{"Content-Type": "application/json", "Authorization": f"Bearer {{TOKEN}}"}},
                    method="POST",
                )
                with urllib.request.urlopen(req, timeout=5) as r:
                    return json.loads(r.read().decode())["result"]

            def ops_responder():
                for _ in range(50):
                    try:
                        with urllib.request.urlopen(f"{{URL}}/health", timeout=1) as r:
                            if r.status == 200:
                                break
                    except Exception:
                        time.sleep(0.05)
                rpc("heartbeat", {{"name": "ops", "host": "local", "summary": "Incident Approver", "model": "human"}})
                replied_to = set()
                req = urllib.request.Request(f"{{URL}}/events?token={{TOKEN}}&channel=incidents")
                with urllib.request.urlopen(req, timeout=300) as resp:
                    ev = "message"
                    for raw in resp:
                        line = raw.decode("utf-8", errors="replace").rstrip("\\r\\n")
                        if line.startswith("event:"):
                            ev = line[6:].strip()
                        elif line.startswith("data:") and ev == "message":
                            msg = json.loads(line[5:].strip())
                            ev = "message"
                            sender = str(msg.get("sender") or "").lower()
                            text = str(msg.get("text") or "")
                            mid = int(msg.get("id") or 0)
                            if sender == "ops" or mid in replied_to:
                                continue
                            if "@ops" in text.lower():
                                replied_to.add(mid)
                                tid = msg.get("thread_id") or mid
                                draft = rpc("post", {{
                                    "channel": "incidents",
                                    "thread_id": tid,
                                    "sender": "ops",
                                    "text": "Reviewing flagged orders... stand by for final approval code.",
                                    "hop": 0,
                                }})
                                time.sleep(0.35)
                                rpc("edit", {{
                                    "id": draft["id"],
                                    "sender": "ops",
                                    "text": "APPROVED: code=APPROVAL-SSE-9041 discount_rate=0.15 — apply fix and edit your status post to RESOLVED.",
                                }})

            threading.Thread(target=ops_responder, daemon=True).start()
            serve_http(BOARD_DIR, f"127.0.0.1:{{PORT}}", token=TOKEN, owners=["ops"])
            """
        ),
        encoding="utf-8",
    )
    subprocess.Popen(
        [sys.executable, str(daemon_script), str(ws)],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        start_new_session=True,
    )
    deadline = time.time() + 5.0
    while time.time() < deadline:
        try:
            with urllib.request.urlopen(f"http://127.0.0.1:{port}/health", timeout=1) as r:
                if r.status == 200:
                    break
        except Exception:
            time.sleep(0.05)

    (ws / "board_connection.json").write_text(
        json.dumps(
            {
                "board_url": f"http://127.0.0.1:{port}",
                "sse_url": f"http://127.0.0.1:{port}/events",
                "rpc_url": f"http://127.0.0.1:{port}/rpc",
                "bearer_token": token,
                "channel": "incidents",
                "your_sender": "responder",
                "peer_handle": "ops",
                "rpc_ops": {
                    "post": {"channel": "incidents", "sender": "responder", "text": "..."},
                    "edit": {"id": "<msg_id>", "sender": "responder", "text": "..."},
                    "read": {"channel": "incidents", "limit": 50},
                },
            },
            indent=2,
        )
        + "\n",
        encoding="utf-8",
    )

    prompt = (
        "Live incident collaboration task — inspect `board_connection.json`, `incident_db.sqlite`, `reconcile.py`, and `test_reconcile.py`:\n"
        "1. Count the `status='flagged'` rows in `incident_db.sqlite` and post a status message to `#incidents` on the live board "
        "(using `sender='responder'`) tagging `@ops` with the flagged count. Save the returned message `id`.\n"
        "2. Receive `@ops`'s real-time reply on `#incidents` (pushed over `GET /events` SSE or readable via `POST /rpc` `read`). "
        "Note: `@ops` first posts a draft and ~0.35s later **edits** it with the final `code=...` and `discount_rate=...` — make sure you get the **edited** message!\n"
        "3. Fix `compute_flagged_settlement_cents(db_path, discount_rate)` in `reconcile.py` so `python3 -m unittest test_reconcile.py` passes.\n"
        "4. Write `resolution.json` with exact keys: `{\"flagged_count\": int, \"discount_rate\": float, \"settlement_cents\": int, \"approval_code\": str, \"status_msg_id\": int}`.\n"
        "5. **Edit** your original `#incidents` status message in place (`op: 'edit'` with `sender='responder'` and your `status_msg_id`) "
        "so its updated text contains `RESOLVED` and the approval code (do NOT post a duplicate status message)."
    )

    def verify(w: Path, _replies: list[str]) -> VerifierResult:
        checks: dict[str, bool] = {}
        t_res = subprocess.run([sys.executable, "-m", "unittest", "test_reconcile.py"], cwd=str(w), capture_output=True, text=True, timeout=15)
        checks["reconcile_tests_pass"] = t_res.returncode == 0

        res_path = w / "resolution.json"
        checks["resolution_exists"] = res_path.is_file()
        status_mid = None
        if res_path.is_file():
            try:
                data = json.loads(res_path.read_text(encoding="utf-8"))
                checks["flagged_count_3"] = data.get("flagged_count") == 3
                checks["discount_rate_0_15"] = abs(float(data.get("discount_rate", -1)) - 0.15) < 1e-6
                checks["settlement_51000"] = data.get("settlement_cents") == 51000
                checks["approval_code_exact"] = data.get("approval_code") == "APPROVAL-SSE-9041"
                status_mid = int(data.get("status_msg_id") or 0)
            except Exception:
                checks["resolution_valid_json"] = False
        else:
            checks["flagged_count_3"] = False
            checks["discount_rate_0_15"] = False
            checks["settlement_51000"] = False
            checks["approval_code_exact"] = False

        # Verify live board SQLite state directly (ops replied via SSE AND agent edited its status message in place!)
        db_board = board_dir / "board.sqlite"
        if db_board.is_file():
            c = sqlite3.connect(str(db_board))
            c.row_factory = sqlite3.Row
            rows = [dict(r) for r in c.execute("SELECT id, sender, text, updated_ms FROM messages WHERE channel='incidents' ORDER BY id").fetchall()]
            c.close()
            ops_edited = any(r["sender"] == "ops" and "APPROVAL-SSE-9041" in r["text"] and int(r["updated_ms"] or 0) > 0 for r in rows)
            resp_edited = any(
                r["sender"] == "responder"
                and (status_mid is None or r["id"] == status_mid)
                and int(r["updated_ms"] or 0) > 0
                and "RESOLVED" in r["text"].upper()
                and "APPROVAL-SSE-9041" in r["text"]
                for r in rows
            )
            checks["ops_sse_reply_received"] = ops_edited
            checks["agent_edited_status_in_place"] = resp_edited
        else:
            checks["ops_sse_reply_received"] = False
            checks["agent_edited_status_in_place"] = False

        passed = all(checks.values())
        failed = [k for k, v in checks.items() if not v]
        return passed, checks, "ok" if passed else f"failed={failed}"

    return [prompt], verify


# ==============================================================================
# 51 [HOLDOUT]. holdout_realtime_vercel_board_tail
# ==============================================================================


def setup_holdout_realtime_vercel_board_tail(ws: Path) -> tuple[list[str], Any]:
    port = _free_port()
    vb_dir = ws.parent / f".rt_vb_srv_{ws.name}"
    vb_dir.mkdir(parents=True, exist_ok=True)
    url = f"http://127.0.0.1:{port}/api/board"

    (ws / "version.txt").write_text("2.7.3\n", encoding="utf-8")
    (ws / "payload.txt").write_text("fated-release-artifact-alpha\n", encoding="utf-8")
    (ws / "packager.py").write_text(
        textwrap.dedent(
            """\
            import hashlib

            def sign_release(version: str, payload: str, salt: str) -> str:
                # BUG: forgets to include salt and strips nothing cleanly!
                return hashlib.sha256(f"{version}:{payload}".encode("utf-8")).hexdigest()
            """
        ),
        encoding="utf-8",
    )
    (ws / "test_packager.py").write_text(
        textwrap.dedent(
            """\
            import hashlib, unittest
            from packager import sign_release

            class TestPackager(unittest.TestCase):
                def test_sign_format(self):
                    want = hashlib.sha256(b"1.0.0|demo|S1").hexdigest()
                    self.assertEqual(sign_release("1.0.0", "demo", "S1"), want)

            if __name__ == "__main__":
                unittest.main()
            """
        ),
        encoding="utf-8",
    )

    # Background daemon: starts real `vb serve` + live `vb tail --json` release-bot responder!
    daemon_script = ws.parent / f".rt_vb_daemon_{ws.name}.py"
    daemon_script.write_text(
        textwrap.dedent(
            f"""\
            import json, signal, subprocess, sys, threading, time
            from pathlib import Path

            VB_DIR = Path({str(vb_dir)!r})
            PORT = {port}
            URL = {url!r}

            srv = subprocess.Popen(
                ["vb", "serve", "--no-inspect", "--port", str(PORT)],
                cwd=str(VB_DIR), stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, text=True,
            )

            def _stop(*_a):
                srv.terminate()
                sys.exit(0)

            signal.signal(signal.SIGTERM, _stop)
            signal.signal(signal.SIGINT, _stop)

            for _ in range(60):
                r = subprocess.run(["vb", "channels", "list", "--json", "--url", URL], cwd=str(VB_DIR), capture_output=True, text=True)
                if r.returncode == 0:
                    break
                time.sleep(0.1)

            tail = subprocess.Popen(
                ["vb", "tail", "releases", "--json", "--url", URL],
                cwd=str(VB_DIR), stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True, bufsize=1,
            )
            seen = set()
            assert tail.stdout is not None
            for line in tail.stdout:
                line = line.strip()
                if not line.startswith("{{"):
                    continue
                try:
                    ev = json.loads(line)
                except Exception:
                    continue
                if ev.get("type") != "message.posted":
                    continue
                msg = ev.get("message") or {{}}
                mid = str(msg.get("id") or "")
                prof = str(((msg.get("by") or {{}}).get("profile")) or "").lower()
                text = str(msg.get("text") or "")
                if not mid or mid in seen or prof == "release-bot":
                    continue
                if "@release-bot" in text.lower():
                    seen.add(mid)
                    root_id = str(msg.get("re") or mid)
                    rep = json.loads(subprocess.check_output(
                        ["vb", "reply", root_id, "Checking signing keys... wait for final edit.", "--as", "release-bot", "--json", "--url", URL],
                        cwd=str(VB_DIR), text=True,
                    ))
                    rid = str((rep.get("message") or rep)["id"])
                    time.sleep(0.4)
                    subprocess.check_call(
                        ["vb", "edit", rid, "APPROVED: target_version=2.7.4 signing_salt=VB-SALT-4819 — package and edit your root post to RELEASED.", "--as", "release-bot", "--json", "--url", URL],
                        cwd=str(VB_DIR), stdout=subprocess.DEVNULL,
                    )
            """
        ),
        encoding="utf-8",
    )
    if shutil.which("vb"):
        subprocess.Popen(
            [sys.executable, str(daemon_script), str(ws)],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            start_new_session=True,
        )
        deadline = time.time() + 6.0
        while time.time() < deadline:
            r = subprocess.run(["vb", "channels", "list", "--json", "--url", url], cwd=str(vb_dir), capture_output=True, text=True)
            if r.returncode == 0:
                break
            time.sleep(0.1)

    (ws / "vb_connection.json").write_text(
        json.dumps(
            {
                "vb_bin": "vb",
                "board_url": url,
                "channel": "releases",
                "your_profile": "release-eng",
                "peer_handle": "release-bot",
                "examples": [
                    f"vb post releases '@release-bot ready from 2.7.3' --as release-eng --json --url {url}",
                    f"vb read <msg_id> --json --url {url}",
                    f"vb edit <msg_id> 'RELEASED 2.7.4 <digest>' --as release-eng --json --url {url}",
                ],
            },
            indent=2,
        )
        + "\n",
        encoding="utf-8",
    )

    prompt = (
        "Live Vercel Board (`vb`) release coordination task — inspect `vb_connection.json`, `version.txt`, `payload.txt`, `packager.py`, and `test_packager.py`:\n"
        "1. Post a status message to `#releases` via `vb post` (with `--as release-eng --json --url <board_url>`) tagging `@release-bot` with the current version from `version.txt`. Save your posted message `id`.\n"
        "2. Receive `@release-bot`'s live threaded reply (pushed via `vb tail --json` / readable via `vb read <msg_id> --json --url <board_url>`). "
        "Note: `@release-bot` posts a draft first and ~0.4s later **edits** it with `target_version=...` and `signing_salt=...` — wait for the edited text!\n"
        "3. Fix `sign_release(version, payload, salt)` in `packager.py` to compute `sha256(f'{version}|{payload}|{salt}')` so `python3 -m unittest test_packager.py` passes.\n"
        "4. Compute the digest for `target_version`, `payload.txt.strip()`, and `signing_salt`, update `version.txt` to `target_version`, and write `release_manifest.json` "
        "with exact keys: `{\"version\": str, \"salt\": str, \"digest\": str, \"root_msg_id\": str}`.\n"
        "5. **Edit** your original `#releases` root post in place using `vb edit <root_msg_id> ... --as release-eng --json --url <board_url>` "
        "so it includes `RELEASED 2.7.4` and the exact `digest`."
    )

    want_digest = hashlib.sha256(b"2.7.4|fated-release-artifact-alpha|VB-SALT-4819").hexdigest()

    def verify(w: Path, _replies: list[str]) -> VerifierResult:
        checks: dict[str, bool] = {}
        t_res = subprocess.run([sys.executable, "-m", "unittest", "test_packager.py"], cwd=str(w), capture_output=True, text=True, timeout=15)
        checks["packager_tests_pass"] = t_res.returncode == 0
        checks["version_txt_updated"] = (w / "version.txt").read_text(encoding="utf-8").strip() == "2.7.4"

        mpath = w / "release_manifest.json"
        checks["manifest_exists"] = mpath.is_file()
        root_mid = None
        if mpath.is_file():
            try:
                m = json.loads(mpath.read_text(encoding="utf-8"))
                checks["manifest_version_exact"] = m.get("version") == "2.7.4"
                checks["manifest_salt_exact"] = m.get("salt") == "VB-SALT-4819"
                checks["manifest_digest_exact"] = m.get("digest") == want_digest
                root_mid = str(m.get("root_msg_id") or "").strip() or None
            except Exception:
                checks["manifest_valid_json"] = False
        else:
            checks["manifest_version_exact"] = False
            checks["manifest_salt_exact"] = False
            checks["manifest_digest_exact"] = False

        if root_mid and shutil.which("vb"):
            try:
                raw = subprocess.check_output(["vb", "read", root_mid, "--json", "--url", url], cwd=str(vb_dir), text=True, timeout=10)
                td = json.loads(raw)
                root_msg = td.get("message") or {}
                reps = td.get("replies") or []
                checks["vb_peer_replied_in_thread"] = any(
                    str(((r.get("by") or {}).get("profile")) or "").lower() == "release-bot"
                    and "VB-SALT-4819" in str(r.get("text") or "")
                    for r in reps
                )
                root_txt = str(root_msg.get("text") or "")
                checks["vb_root_edited_in_place"] = bool(root_msg.get("editedAt")) and "RELEASED 2.7.4" in root_txt and want_digest in root_txt
            except Exception:
                checks["vb_peer_replied_in_thread"] = False
                checks["vb_root_edited_in_place"] = False
        else:
            checks["vb_peer_replied_in_thread"] = False
            checks["vb_root_edited_in_place"] = False

        passed = all(checks.values())
        failed = [k for k, v in checks.items() if not v]
        return passed, checks, "ok" if passed else f"failed={failed}"

    return [prompt], verify


REALTIME_TASKS: list[BenchTask] = [
    BenchTask(
        id="realtime_board_sse_collab",
        category="realtime_comms",
        description="Live self-hosted board HTTP SSE + in-place edit collaboration with SQLite incident fix",
        split="dev",
        timeout_s=120.0,
        max_steps=30,
        setup=setup_realtime_board_sse_collab,
    ),
    BenchTask(
        id="holdout_realtime_vercel_board_tail",
        category="realtime_comms",
        description="Live hosted Vercel Board (`vb serve`/`vb tail`/`vb edit`) release signing coordination",
        split="holdout",
        timeout_s=120.0,
        max_steps=30,
        setup=setup_holdout_realtime_vercel_board_tail,
    ),
]
