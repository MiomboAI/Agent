#!/usr/bin/env python3
"""Offline test suite for Python plugins: rich Slack formatting, Socket Mode WS + spool
continuity across kernel reloads, liveness lease, and all 7 unrestricted engine plugins."""

from __future__ import annotations

import base64
import hashlib
import http.server
import json
import os
import shutil
import socket
import struct
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
AGENT_BIN = REPO / "target" / "debug" / "agent"
if not AGENT_BIN.exists():
    AGENT_BIN = REPO / "target" / "release" / "agent"

sys.path.insert(0, str(REPO / "plugins" / "lib"))
sys.path.insert(0, str(REPO / "plugins" / "comms" / "slack"))

import slack_lib  # noqa: E402


class TestSlackRichFormattingAndRouting(unittest.TestCase):
    def test_mrkdwn_preserves_code_mentions_and_converts_markdown(self) -> None:
        raw = (
            "<think>internal</think>\n"
            "## Heading\n"
            "**Bold** and __strong__ and ~~gone~~ for <@U123456> and @here\n"
            "- [ ] todo\n"
            "- [x] done\n"
            "See [docs](https://example.com/a) and `**code**`\n"
            "```\n**fenced**\n```"
        )
        plan = slack_lib.plan_post(raw)
        self.assertEqual(plan["kind"], "text_chunks")
        rendered = plan["chunks"][0]
        self.assertNotIn("internal", rendered)
        self.assertIn("*Heading*", rendered)
        self.assertIn("*Bold* and *strong* and ~gone~ for <@U123456> and @here", rendered)
        self.assertIn("☐ todo", rendered)
        self.assertIn("☑ done", rendered)
        self.assertIn("<https://example.com/a|docs>", rendered)
        self.assertIn("`**code**`", rendered)
        self.assertIn("```\n**fenced**\n```", rendered)

    def test_table_uses_slack_markdown_block_with_flattened_fallback(self) -> None:
        raw = "| Name | Status |\n| --- | --- |\n| <@U123> | **ok** |"
        plan = slack_lib.plan_post(raw)
        self.assertEqual(plan["kind"], "markdown_block")
        self.assertEqual(plan["markdown"], raw)
        self.assertEqual(plan["fallback"], "*Name — Status*\n<@U123> — *ok*")

    def test_chunking_never_splits_mentions_and_escalates_three_chunks_to_file_attach(self) -> None:
        mention = "<@U0CD9PCJ39V>"
        long_two = ("a" * (slack_lib.MAX_SLACK_TEXT - 4)) + mention + " tail"
        chunks = slack_lib.chunk_text(long_two)
        self.assertEqual(len(chunks), 2)
        self.assertTrue(chunks[1].startswith(mention))

        long_three = "x" * (slack_lib.MAX_SLACK_TEXT * 2 + 500)
        plan = slack_lib.plan_post(long_three)
        self.assertEqual(plan["kind"], "file_attach")
        self.assertGreaterEqual(len(plan["chunks"]), 3)

    def test_routing_and_one_hop_bot_guard(self) -> None:
        bots = {"UBOT1"}
        self.assertIsNone(
            slack_lib.route_slack_event(
                {"type": "message", "channel": "D1", "channel_type": "im", "user": "USELF", "text": "hi", "ts": "1"},
                "USELF",
                None,
                bots,
            )
        )
        routed = slack_lib.route_slack_event(
            {"type": "app_mention", "channel": "C1", "user": "UBOT1", "bot_id": "B1", "text": "<@USELF> ping", "ts": "2.0"},
            "USELF",
            None,
            bots,
        )
        assert routed is not None
        ev, ch, ts = routed
        self.assertEqual((ch, ts), ("C1", "2.0"))
        self.assertTrue(ev["from_bot"])
        self.assertEqual(ev["addr"], "slack:channel:C1:2.0")
        self.assertEqual(ev["text"], "ping")

        guarded = slack_lib.strip_allowlisted_bot_mentions("Ask <@UBOT1|Data> and <@UHUMAN>.", bots)
        self.assertEqual(guarded, "Ask  and <@UHUMAN>.")


def _ws_send_text(conn: socket.socket, text: str) -> None:
    data = text.encode("utf-8")
    header = bytearray([0x81])
    if len(data) < 126:
        header.append(len(data))
    elif len(data) < 65536:
        header.append(126)
        header.extend(struct.pack("!H", len(data)))
    else:
        header.append(127)
        header.extend(struct.pack("!Q", len(data)))
    conn.sendall(bytes(header) + data)


def _ws_recv_text(conn: socket.socket) -> str | None:
    try:
        head = conn.recv(2)
    except socket.timeout:
        return None
    if len(head) < 2:
        return None
    masked = bool(head[1] & 0x80)
    length = head[1] & 0x7F
    if length == 126:
        length = struct.unpack("!H", conn.recv(2))[0]
    mask = conn.recv(4) if masked else b""
    payload = bytearray()
    while len(payload) < length:
        chunk = conn.recv(length - len(payload))
        if not chunk:
            break
        payload.extend(chunk)
    if masked:
        for i in range(len(payload)):
            payload[i] ^= mask[i & 3]
    return payload.decode("utf-8", errors="replace")


class TestSlackPluginEndToEnd(unittest.TestCase):
    def test_slack_plugin_buffers_via_spool_across_kernel_boot_with_rich_formatting_and_lease(self) -> None:
        root = Path(tempfile.mkdtemp(prefix="agent-v3-slack-"))
        records: list[tuple[str, str]] = []
        ws_acks: list[str] = []
        ws_outbound: list[str] = []
        ws_connected = threading.Event()
        stop_flag = threading.Event()

        # Minimal RFC 6455 local WebSocket server.
        ws_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        ws_sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        ws_sock.bind(("127.0.0.1", 0))
        ws_port = ws_sock.getsockname()[1]
        ws_sock.listen(1)
        ws_sock.settimeout(0.2)
        ws_url = f"ws://127.0.0.1:{ws_port}/ws"

        def ws_server() -> None:
            conn = None
            while not stop_flag.is_set():
                try:
                    conn, _ = ws_sock.accept()
                    break
                except socket.timeout:
                    continue
            if conn is None:
                return
            try:
                req = b""
                while b"\r\n\r\n" not in req:
                    req += conn.recv(4096)
                key = ""
                for line in req.decode("iso-8859-1").split("\r\n"):
                    if line.lower().startswith("sec-websocket-key:"):
                        key = line.split(":", 1)[1].strip()
                accept = base64.b64encode(
                    hashlib.sha1((key + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11").encode()).digest()
                ).decode()
                conn.sendall(
                    f"HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n"
                    f"Sec-WebSocket-Accept: {accept}\r\n\r\n".encode()
                )
                conn.settimeout(0.05)
                _ws_send_text(conn, json.dumps({"type": "hello"}))
                ws_connected.set()
                while not stop_flag.is_set():
                    while ws_outbound:
                        _ws_send_text(conn, ws_outbound.pop(0))
                    msg = _ws_recv_text(conn)
                    if msg:
                        ws_acks.append(msg)
            finally:
                conn.close()
                ws_sock.close()

        # Local fake Slack Web API server.
        class Handler(http.server.BaseHTTPRequestHandler):
            def log_message(self, format, *args):
                pass

            def _reply(self, payload: dict) -> None:
                raw = json.dumps(payload).encode()
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(raw)))
                self.end_headers()
                self.wfile.write(raw)

            def do_POST(self) -> None:
                n = int(self.headers.get("Content-Length", "0"))
                body = self.rfile.read(n).decode("utf-8", errors="replace")
                records.append((self.path, body))
                if self.path == "/auth.test":
                    self._reply({"ok": True, "user_id": "UBOTSELF"})
                elif self.path == "/apps.connections.open":
                    self._reply({"ok": True, "url": ws_url})
                elif self.path == "/chat.postMessage":
                    self._reply({"ok": True, "ts": "1700000001.001"})
                elif self.path == "/files.uploadV2":
                    self._reply({"ok": True})
                elif self.path == "/chat.scheduledMessages.list":
                    self._reply({"ok": True, "scheduled_messages": [{"id": "stale-9"}]})
                elif self.path == "/chat.scheduleMessage":
                    self._reply({"ok": True, "scheduled_message_id": "fresh-1"})
                elif self.path == "/chat.deleteScheduledMessage":
                    self._reply({"ok": True})
                else:
                    self._reply({"ok": False, "error": f"unhandled {self.path}"})

            def do_GET(self) -> None:
                records.append((self.path, ""))
                if self.path.startswith("/conversations.history"):
                    self._reply({"ok": True, "messages": [{"user": "UDEREK", "text": "prev", "ts": "1.0"}]})
                elif self.path.startswith("/users.list"):
                    self._reply({
                        "ok": True,
                        "members": [
                            {"id": "UDEREK", "name": "derek", "profile": {"display_name": "Derek"}, "is_bot": False},
                            {"id": "USLACKBOT", "name": "slackbot", "is_bot": True},
                        ],
                        "response_metadata": {"next_cursor": ""},
                    })
                else:
                    self._reply({"ok": False, "error": f"unhandled {self.path}"})

        httpd = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        api_base = f"http://127.0.0.1:{httpd.server_address[1]}"
        http_thread = threading.Thread(target=httpd.serve_forever, daemon=True)
        http_thread.start()
        ws_thread = threading.Thread(target=ws_server, daemon=True)
        ws_thread.start()

        env = os.environ.copy()
        env.update({
            "AGENT_ROOT": str(root),
            "AGENT_PLUGINS_DIR": str(REPO / "plugins"),
            "SLACK_BOT_TOKEN": "xoxb-test",
            "SLACK_APP_TOKEN": "xapp-test",
            "SLACK_API_BASE": api_base,
            "BRIDGE_CHANNEL_ID": "CBRIDGE",
            "SLACK_BOT_ALLOWLIST": "UCREWBOT",
        })

        slack_proc = subprocess.Popen(
            [str(AGENT_BIN), "plugin", "slack"],
            env=env,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        kernel_proc = None
        try:
            self.assertTrue(ws_connected.wait(timeout=5.0), "slack plugin did not connect to WS")

            # Push a DM BEFORE the kernel even boots -> proves spool buffers across reloads!
            ws_outbound.append(json.dumps({
                "envelope_id": "env-1",
                "type": "events_api",
                "payload": {
                    "event": {
                        "type": "message",
                        "channel": "DDM1",
                        "channel_type": "im",
                        "user": "UDEREK",
                        "text": "hello before kernel boot",
                        "ts": "1700000000.1",
                    }
                },
            }))

            deadline = time.time() + 3.0
            while not ws_acks and time.time() < deadline:
                time.sleep(0.03)
            self.assertTrue(any("env-1" in a for a in ws_acks))

            # Now boot the Rust microkernel in --mock mode -> picks up inbox file and writes outbox!
            kernel_proc = subprocess.Popen(
                [str(AGENT_BIN), "kernel", "--mock"],
                env=env,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
            )

            deadline = time.time() + 5.0
            posted = False
            while time.time() < deadline:
                if any(p == "/chat.postMessage" and "hello before kernel boot" in b for p, b in records):
                    posted = True
                    break
                time.sleep(0.05)
            self.assertTrue(posted, f"expected reply posted to Slack; records={records}")

            # Exercise `agent ctl read` and `agent ctl who` directly through the Slack plugin ctl.
            read_out = subprocess.check_output(
                [str(AGENT_BIN), "ctl", "read", "slack:dm:DDM1", "--limit", "5"], env=env, text=True
            )
            self.assertEqual(json.loads(read_out)["messages"][0]["text"], "prev")

            who_out = subprocess.check_output(
                [str(AGENT_BIN), "ctl", "who", "slack"], env=env, text=True
            )
            people = json.loads(who_out)["people"]
            self.assertEqual(len(people), 1)
            self.assertEqual(people[0]["id"], "UDEREK")

            # Exercise rich table send via `agent ctl send`.
            subprocess.check_call(
                [str(AGENT_BIN), "ctl", "send", "slack:dm:DDM1", "| Col | Val |\n| --- | --- |\n| a | 1 |"],
                env=env,
                stdout=subprocess.DEVNULL,
            )
            self.assertTrue(
                any(p == "/chat.postMessage" and '"type": "markdown"' in b for p, b in records),
                "table send must use Slack markdown block",
            )

            # Verify Lease schedule-before-delete order against fake Slack HTTP.
            lease = slack_lib.Lease(slack_lib.SlackApi("xoxb-test", api_base), "CALARM", 15, "Nova")
            lease.renew(1_793_450_096)
            paths = [p for p, _ in records]
            self.assertLess(paths.index("/chat.scheduledMessages.list"), paths.index("/chat.scheduleMessage"))
            self.assertLess(paths.index("/chat.scheduleMessage"), paths.index("/chat.deleteScheduledMessage"))
        finally:
            stop_flag.set()
            slack_proc.terminate()
            if kernel_proc:
                kernel_proc.terminate()
                kernel_proc.wait(timeout=5)
                for pipe in (kernel_proc.stdout, kernel_proc.stderr):
                    if pipe:
                        pipe.close()
            slack_proc.wait(timeout=5)
            for pipe in (slack_proc.stdout, slack_proc.stderr):
                if pipe:
                    pipe.close()
            httpd.shutdown()
            httpd.server_close()
            shutil.rmtree(root, ignore_errors=True)


class TestAllSevenEnginePlugins(unittest.TestCase):
    def test_all_seven_engine_plugins_invoke_unrestricted_flags_and_parse_output(self) -> None:
        tmp = Path(tempfile.mkdtemp(prefix="agent-v3-eng-"))
        try:
            cases = [
                ("agy", "AGY_BIN", "--dangerously-skip-permissions", "Gemini 4 Neon (High)",
                 '{"status":"SUCCESS","response":"agy-ok","conversation_id":"c1"}', "agy-ok", "c1"),
                ("claude", "CLAUDE_BIN", "--allowedTools" if os.geteuid() == 0 else "--dangerously-skip-permissions", "claude-sonnet-5-5",
                 '{"result":"cl-ok","session_id":"c2","modelUsage":{"claude-sonnet-5-5":{}}}', "cl-ok", "c2"),
                ("codex", "CODEX_BIN", "--dangerously-bypass-approvals-and-sandbox", "gpt-6.2-sol",
                 '{"type":"thread.started","thread_id":"c3"}\n{"type":"item.completed","item":{"type":"agent_message","text":"cx-ok"}}\n', "cx-ok", "c3"),
                ("pi", "PI_BIN", "--approve", "zai/glm-5.3-flash",
                 '{"type":"session","id":"c4"}\n{"type":"message_end","message":{"role":"assistant","model":"glm","content":[{"type":"text","text":"pi-ok"}]}}\n', "pi-ok", "c4"),
                ("kimi", "KIMI_BIN", "-p", "kimi-code/k3.1-pro-highspeed",
                 '{"role":"assistant","content":"km-ok"}\n{"type":"session.resume_hint","session_id":"c5"}\n', "km-ok", "c5"),
                ("grok", "GROK_BIN", "--always-approve", "grok-4.7",
                 '{"text":"gk-ok","sessionId":"c6","modelUsage":{"grok-4.7":{}}}', "gk-ok", "c6"),
                ("muse", "MUSE_BIN", "--yolo", "muse-wonder-full-1.0",
                 '{"stream":{"kind":"session","id":"c7"}}\n{"payload_type":"run.terminal.completed","payload":{"terminal":"completed","text":"ms-ok"}}\n', "ms-ok", "c7"),
            ]
            for name, bin_env, must_flag, default_model, fake_stdout, want_resp, want_sid in cases:
                argv_file = tmp / f"{name}.argv"
                shim = tmp / f"fake-{name}.sh"
                shim.write_text(
                    f"#!/bin/sh\nprintf '%s\\n' \"$*\" > {argv_file}\nprintf '%s\\n' '{fake_stdout}'\n",
                    encoding="utf-8",
                )
                shim.chmod(0o700)
                env = os.environ.copy()
                for k in ("AGENT_MODEL", "AGENT_EFFORT", "AGENT_SERVICE_TIER", "AGENT_SESSION_ID"):
                    env.pop(k, None)
                env[bin_env] = str(shim)
                env["AGENT_WORKDIR"] = str(tmp)

                run_script = REPO / "plugins" / "engines" / name / "run"
                out = subprocess.check_output([str(run_script)], input="hello", env=env, text=True)
                parsed = json.loads(out)
                self.assertEqual(parsed["response"], want_resp, f"engine={name}")
                self.assertEqual(parsed["session_id"], want_sid, f"engine={name}")
                argv_logged = argv_file.read_text(encoding="utf-8")
                self.assertIn(must_flag, argv_logged, f"engine={name} missing {must_flag}")
                self.assertIn(default_model, argv_logged, f"engine={name} missing default model {default_model}")
        finally:
            shutil.rmtree(tmp, ignore_errors=True)


class TestParallelMultiCliWorkers(unittest.TestCase):
    def test_workers_run_scrubs_frontend_model_and_supports_override(self) -> None:
        self.assertTrue(AGENT_BIN.is_file(), f"build agent first: {AGENT_BIN}")
        root = Path(tempfile.mkdtemp(prefix="agent-v3-wrk-run-"))
        try:
            plugins_dir = root / "plugins"
            eng_dir = plugins_dir / "engines" / "echoeng"
            eng_dir.mkdir(parents=True)
            runner = eng_dir / "run"
            runner.write_text(
                "#!/usr/bin/env python3\n"
                "import json, os, sys\n"
                "prompt = sys.stdin.read()\n"
                "print(json.dumps({\n"
                "    'response': f'model={os.environ.get(\"AGENT_MODEL\", \"DEFAULT\")}|prompt={prompt}',\n"
                "    'session_id': 'sid-sync-1',\n"
                "    'served_model': os.environ.get('AGENT_MODEL') or 'echo-default',\n"
                "}))\n",
                encoding="utf-8",
            )
            runner.chmod(0o755)
            # Symlink real workers plugin into this test plugins_dir
            (plugins_dir / "workers").symlink_to(REPO / "plugins" / "workers")
            (plugins_dir / "lib").symlink_to(REPO / "plugins" / "lib")

            (root / ".env").write_text(
                "AGENT_ENGINE=agy\nAGENT_MODEL=Gemini 4 Neon (High)\nAGENT_EFFORT=high\n",
                encoding="utf-8",
            )
            env = os.environ.copy()
            env.update({
                "AGENT_ROOT": str(root),
                "AGENT_PLUGINS_DIR": str(plugins_dir),
                "AGENT_ENGINE": "agy",
                "AGENT_MODEL": "Gemini 4 Neon (High)",
                "AGENT_EFFORT": "high",
            })

            # Without --model, front-end AGENT_MODEL MUST be scrubbed!
            out = json.loads(subprocess.check_output(
                [str(AGENT_BIN), "ctl", "workers", "run", "echoeng", "hello world"],
                env=env,
                text=True,
            ))
            self.assertTrue(out["ok"])
            self.assertEqual(out["response"], "model=DEFAULT|prompt=hello world")
            self.assertEqual(out["served_model"], "echo-default")

            # With explicit --model, override MUST pass through!
            out2 = json.loads(subprocess.check_output(
                [str(AGENT_BIN), "ctl", "workers", "run", "echoeng", "--model", "custom-x", "hi"],
                env=env,
                text=True,
            ))
            self.assertEqual(out2["response"], "model=custom-x|prompt=hi")
            self.assertEqual(out2["served_model"], "custom-x")
        finally:
            shutil.rmtree(root, ignore_errors=True)

    @unittest.skipUnless(shutil.which("tmux"), "tmux required for parallel worker test")
    def test_four_parallel_cli_tmux_workers_notify_kernel_resume_and_kill(self) -> None:
        self.assertTrue(AGENT_BIN.is_file(), f"build agent first: {AGENT_BIN}")
        root = Path(tempfile.mkdtemp(prefix="agent-v3-wrk-tmux-"))
        kernel_proc: subprocess.Popen[str] | None = None
        spawned_sessions: list[str] = []
        try:
            # Create fake shims for 4 distinct CLIs: claude, codex, kimi, agy
            shims_dir = root / "shims"
            shims_dir.mkdir(parents=True)
            timing_dir = root / "timings"
            timing_dir.mkdir(parents=True)

            cli_specs = [
                ("claude", "CLAUDE_BIN", "claude-sonnet-5-5",
                 '{"result":"claude-done","session_id":"sid-claude-1","modelUsage":{"claude-sonnet-5-5":{}}}'),
                ("codex", "CODEX_BIN", "gpt-6.2-sol",
                 '{"type":"thread.started","thread_id":"sid-codex-1"}\\n{"type":"item.completed","item":{"type":"agent_message","text":"codex-done"}}'),
                ("kimi", "KIMI_BIN", "kimi-code/k3.1-pro-highspeed",
                 '{"role":"assistant","content":"kimi-done"}\\n{"type":"session.resume_hint","session_id":"sid-kimi-1"}'),
                ("agy", "AGY_BIN", "Gemini 4 Neon (High)",
                 '{"status":"SUCCESS","response":"agy-done","conversation_id":"sid-agy-1"}'),
            ]

            env = os.environ.copy()
            env.update({
                "AGENT_ROOT": str(root),
                "AGENT_PLUGINS_DIR": str(REPO / "plugins"),
                "AGENT_ADDR": "cli:coord",
                # Deliberately set a front-end model that would break other CLIs if leaked!
                "AGENT_ENGINE": "pi",
                "AGENT_MODEL": "zai/glm-5.3-flash",
            })

            for eng, bin_var, default_model, stdout_payload in cli_specs:
                shim = shims_dir / f"fake-{eng}"
                shim.write_text(
                    "#!/usr/bin/env python3\n"
                    "import json, os, sys, time\n"
                    f"t0 = time.time()\n"
                    f"sys.stderr.write('progress from {eng}\\n')\n"
                    "sys.stderr.flush()\n"
                    "time.sleep(0.35)\n"
                    "t1 = time.time()\n"
                    f"open({str(timing_dir / (eng + '.json'))!r}, 'a').write(json.dumps({{'argv': sys.argv[1:], 't0': t0, 't1': t1, 'leaked_model': os.environ.get('AGENT_MODEL')}}) + '\\n')\n"
                    f"sys.stdout.write('{stdout_payload}\\n')\n",
                    encoding="utf-8",
                )
                shim.chmod(0o755)
                env[bin_var] = str(shim)

            # Start real Rust microkernel (--mock) to receive worker completion signals!
            kernel_proc = subprocess.Popen(
                [str(AGENT_BIN), "kernel", "--mock"],
                env=env,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
            )
            deadline = time.time() + 5.0
            while not (root / "run" / "ready").exists() and time.time() < deadline:
                time.sleep(0.03)
            self.assertTrue((root / "run" / "ready").exists())

            # Spawn all 4 CLIs simultaneously in parallel tmux sessions!
            t_start = time.time()
            for eng, _, _, _ in cli_specs:
                res = json.loads(subprocess.check_output(
                    [str(AGENT_BIN), "ctl", "workers", "spawn", eng, f"work for {eng}", "--name", f"job-{eng}"],
                    env=env,
                    text=True,
                ))
                self.assertTrue(res["spawned"])
                spawned_sessions.append(res["tmux_session"])

            # Wait for all 4 completion signals to flow through inbox -> kernel -> outbox/cli!
            outbox = root / "state" / "outbox" / "cli"
            deadline = time.time() + 10.0
            replies: list[dict] = []
            while time.time() < deadline:
                if outbox.is_dir():
                    files = sorted(p for p in outbox.iterdir() if p.suffix == ".json" and not p.name.startswith("."))
                    if len(files) >= 4:
                        replies = [json.loads(p.read_text(encoding="utf-8")) for p in files]
                        break
                time.sleep(0.05)
            elapsed = time.time() - t_start
            self.assertEqual(len(replies), 4, f"expected 4 wake-up replies from kernel, got {len(replies)}")

            # Verify genuine concurrency: each slept 0.35s, so overlapping intervals must intersect!
            intervals = []
            for eng, _, default_model, _ in cli_specs:
                rec = json.loads((timing_dir / f"{eng}.json").read_text(encoding="utf-8").splitlines()[0])
                intervals.append((rec["t0"], rec["t1"]))
                self.assertIsNone(rec["leaked_model"], f"{eng} leaked front-end AGENT_MODEL")
                self.assertIn(default_model, " ".join(rec["argv"]), f"{eng} did not use default model {default_model}")
            latest_start = max(t0 for t0, _ in intervals)
            earliest_end = min(t1 for _, t1 in intervals)
            self.assertLess(
                latest_start,
                earliest_end,
                f"expected all 4 tmux workers to overlap in parallel (elapsed={elapsed:.2f}s, intervals={intervals})",
            )

            # Verify list, peek, and read subcommands
            listed = json.loads(subprocess.check_output(
                [str(AGENT_BIN), "ctl", "workers", "list"], env=env, text=True
            ))
            by_name = {w["name"]: w for w in listed["workers"]}
            for eng, _, _, _ in cli_specs:
                self.assertEqual(by_name[f"job-{eng}"]["status"], "completed")
                self.assertEqual(by_name[f"job-{eng}"]["session_id"], f"sid-{eng}-1")

            read_cl = json.loads(subprocess.check_output(
                [str(AGENT_BIN), "ctl", "workers", "read", "job-claude"], env=env, text=True
            ))
            self.assertEqual(read_cl["result"]["response"], "claude-done")

            peek_cl = json.loads(subprocess.check_output(
                [str(AGENT_BIN), "ctl", "workers", "peek", "job-claude"], env=env, text=True
            ))
            self.assertIn("progress from claude", peek_cl["output"])

            # Verify --resume inherits engine + session_id from job-claude!
            res_resume = json.loads(subprocess.check_output(
                [str(AGENT_BIN), "ctl", "workers", "spawn", "--resume", "job-claude", "--name", "job-claude-2", "--no-notify", "follow up"],
                env=env,
                text=True,
            ))
            spawned_sessions.append(res_resume["tmux_session"])
            self.assertEqual(res_resume["engine"], "claude")
            deadline = time.time() + 5.0
            while time.time() < deadline:
                r2 = json.loads(subprocess.check_output(
                    [str(AGENT_BIN), "ctl", "workers", "read", "job-claude-2"], env=env, text=True
                ))
                if r2["meta"]["status"] == "completed":
                    break
                time.sleep(0.05)
            self.assertEqual(r2["meta"]["status"], "completed")
            claude_runs = [json.loads(line) for line in (timing_dir / "claude.json").read_text(encoding="utf-8").splitlines()]
            self.assertIn("--resume sid-claude-1", " ".join(claude_runs[-1]["argv"]))

            # Verify `workers kill` cleanly stops a long-running worker without spurious inbox alert!
            slow_shim = shims_dir / "fake-slow"
            slow_shim.write_text("#!/bin/sh\nsleep 30\n", encoding="utf-8")
            slow_shim.chmod(0o755)
            env_slow = env.copy()
            env_slow["KIMI_BIN"] = str(slow_shim)
            res_slow = json.loads(subprocess.check_output(
                [str(AGENT_BIN), "ctl", "workers", "spawn", "kimi", "--name", "job-slow", "wait forever"],
                env=env_slow,
                text=True,
            ))
            spawned_sessions.append(res_slow["tmux_session"])
            time.sleep(0.2)
            kill_out = json.loads(subprocess.check_output(
                [str(AGENT_BIN), "ctl", "workers", "kill", "job-slow"], env=env_slow, text=True
            ))
            self.assertTrue(kill_out["killed"])
            self.assertTrue(kill_out["was_live"])
            time.sleep(0.3)
            r_slow = json.loads(subprocess.check_output(
                [str(AGENT_BIN), "ctl", "workers", "read", "job-slow"], env=env_slow, text=True
            ))
            self.assertEqual(r_slow["meta"]["status"], "killed")
            self.assertFalse(r_slow["tmux_live"])
            # Still exactly 4 replies in outbox (no spurious notification for killed worker)
            outbox_count = len([p for p in outbox.iterdir() if p.suffix == ".json" and not p.name.startswith(".")])
            self.assertEqual(outbox_count, 4)
        finally:
            for sess in spawned_sessions:
                subprocess.run(["tmux", "kill-session", "-t", sess], stderr=subprocess.DEVNULL)
            if kernel_proc:
                kernel_proc.terminate()
                kernel_proc.wait(timeout=5)
                for pipe in (kernel_proc.stdout, kernel_proc.stderr):
                    if pipe:
                        pipe.close()
            shutil.rmtree(root, ignore_errors=True)


if __name__ == "__main__":
    unittest.main()
