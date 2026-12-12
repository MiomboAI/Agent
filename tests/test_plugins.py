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
KRILL_BIN = REPO / "target" / "debug" / "krill"
if not KRILL_BIN.exists():
    KRILL_BIN = REPO / "target" / "release" / "krill"

sys.path.insert(0, str(REPO / "plugins" / "lib"))
sys.path.insert(0, str(REPO / "plugins" / "comms" / "slack"))

import slack_lib  # noqa: E402
import status as slack_status  # noqa: E402
import worker_cards as slack_worker_cards  # noqa: E402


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

        # Large (5,000-char) Markdown tables should still use Slack's 12k markdown block
        # while truncating only the plain-text notification fallback cleanly.
        long_table = ("Intro detail. " * 320) + "\n\n| ColA | ColB |\n|---|---|\n| v1 | v2 |"
        long_plan = slack_lib.plan_post(long_table)
        self.assertEqual(long_plan["kind"], "markdown_block")
        self.assertEqual(long_plan["markdown"], long_table)
        self.assertLessEqual(len(long_plan["fallback"]), slack_lib.MAX_SLACK_TEXT)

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
        self.assertEqual(ev.get("trust"), "peer")
        self.assertEqual(ev["addr"], "slack:channel:C1:2.0")
        self.assertEqual(ev["text"], "ping")

        # Unified owner/external trust tagging + optional owner_only hard gate:
        owners = {"UDEREK"}
        owner_dm = slack_lib.route_slack_event(
            {"type": "message", "channel": "D1", "channel_type": "im", "user": "UDEREK", "text": "deploy", "ts": "3.0"},
            "USELF", None, bots, owner_ids=owners, owner_only=True,
        )
        assert owner_dm is not None
        self.assertEqual(owner_dm[0].get("trust"), "owner")

        other_dm = slack_lib.route_slack_event(
            {"type": "message", "channel": "D2", "channel_type": "im", "user": "UOTHER", "text": "hi", "ts": "4.0"},
            "USELF", None, bots, owner_ids=owners, owner_only=False,
        )
        assert other_dm is not None
        self.assertEqual(other_dm[0].get("trust"), "external")

        self.assertIsNone(
            slack_lib.route_slack_event(
                {"type": "message", "channel": "D2", "channel_type": "im", "user": "UOTHER", "text": "hi", "ts": "5.0"},
                "USELF", None, bots, owner_ids=owners, owner_only=True,
            )
        )

        guarded = slack_lib.strip_allowlisted_bot_mentions("Ask <@UBOT1|Data> and <@UHUMAN>.", bots)
        self.assertEqual(guarded, "Ask  and <@UHUMAN>.")

    def test_silence_normalization_and_failure_banner_signatures(self) -> None:
        for tok in ("", "  ", "SILENCE", "SILENT.", "**NO_REPLY**", "`NO_UPDATE`", "[HEARTBEAT_OK]", "<think>skip</think> silent"):
            self.assertTrue(slack_lib.is_silence_text(tok), f"expected silence for {tok!r}")
        for normal in ("SILENCE is golden", "Fixed the bug.", "No update needed yet — still running."):
            self.assertFalse(slack_lib.is_silence_text(normal), f"unexpected silence for {normal!r}")

        self.assertEqual(
            slack_lib.failure_banner_signature("I have reached the usage limit for my Codex subscription."),
            "quota",
        )
        self.assertEqual(
            slack_lib.failure_banner_signature("Quota exceeded until reset"),
            "quota",
        )
        self.assertEqual(
            slack_lib.failure_banner_signature("(turn failed: HTTP 429 rate limit exceeded)"),
            "rate_limit",
        )
        self.assertIsNone(slack_lib.failure_banner_signature("Updated the usage limit config cleanly."))

    def test_send_partial_rendered_stays_single_message_even_over_4000_chars(self) -> None:
        calls: list[tuple[str, dict]] = []

        class FakeSlackApi(slack_lib.SlackApi):
            def __init__(self) -> None:
                super().__init__("xoxb-fake", "http://127.0.0.1:9")

            def post(self, method: str, body: dict, token: str | None = None) -> dict:
                calls.append((method, dict(body)))
                return {"ok": True, "ts": "1700000010.001"}

            def upload_text_file(self, *args, **kwargs):  # pragma: no cover
                raise AssertionError("send_partial_rendered must NEVER upload a file")

        api = FakeSlackApi()
        target = slack_lib.SlackTarget(channel="C123", thread_ts="1700000000.001")
        huge_partial = ("chunk-line-alpha " * 600).strip()  # ~10,200 chars -> 3+ chunks in plan_post
        res = api.send_partial_rendered(target, huge_partial)
        self.assertTrue(res["posted"])
        self.assertEqual(res["ts"], "1700000010.001")
        self.assertEqual(len(calls), 1, f"expected single chat.postMessage, got {len(calls)}")
        self.assertEqual(calls[0][0], "chat.postMessage")
        self.assertLessEqual(len(calls[0][1]["text"]), slack_lib.MAX_SLACK_TEXT)

        # Updating the same message in place uses chat.update on the same ts.
        upd = api.update_rendered(target, res["ts"], "Final concise answer.", partial=False)
        self.assertTrue(upd["updated"])
        self.assertEqual(calls[1][0], "chat.update")
        self.assertEqual(calls[1][1]["ts"], "1700000010.001")
        self.assertEqual(calls[1][1]["text"], "Final concise answer.")

        # Silence sentinels never post or update.
        self.assertFalse(api.send_rendered(target, "SILENT.")["posted"])
        self.assertFalse(api.update_rendered(target, "1700000010.001", "NO_REPLY")["posted"])
        self.assertEqual(len(calls), 2)

    def test_inbound_oversized_image_downscales_to_private_view_copy(self) -> None:
        if not any(shutil.which(b) for b in ("sips", "ffmpeg", "magick", "convert")):
            self.skipTest("no local image resizer binary installed")
        import zlib
        import inbound  # type: ignore

        # Build a valid >4.1 MiB uncompressed RGB PNG using stdlib zlib (level=0).
        w, h = 1200, 1200
        row = bytes([0] + [120, 180, 210] * w)
        raw = row * h

        def _chunk(tag: bytes, data: bytes) -> bytes:
            return struct.pack("!I", len(data)) + tag + data + struct.pack("!I", zlib.crc32(tag + data) & 0xFFFFFFFF)

        ihdr = struct.pack("!IIBBBBB", w, h, 8, 2, 0, 0, 0)
        png_bytes = b"\x89PNG\r\n\x1a\n" + _chunk(b"IHDR", ihdr) + _chunk(b"IDAT", zlib.compress(raw, 0)) + _chunk(b"IEND", b"")
        self.assertGreater(len(png_bytes), inbound.VIEWABLE_IMAGE_TARGET_BYTES)

        class FileHandler(http.server.BaseHTTPRequestHandler):
            def log_message(self, _fmt, *_args):
                pass

            def do_GET(self) -> None:
                self.send_response(200)
                self.send_header("Content-Type", "image/png")
                self.send_header("Content-Length", str(len(png_bytes)))
                self.end_headers()
                self.wfile.write(png_bytes)

        srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), FileHandler)
        t = threading.Thread(target=srv.serve_forever, daemon=True)
        t.start()
        root = Path(tempfile.mkdtemp(prefix="agent-v3-bigimg-"))
        try:
            url = f"http://127.0.0.1:{srv.server_address[1]}/huge_spec.png"
            info = inbound.download_slack_file(
                root,
                "xoxb-test",
                {
                    "id": "F999",
                    "name": "huge_spec.png",
                    "mimetype": "image/png",
                    "size": len(png_bytes),
                    "url_private_download": url,
                },
                "1700000099_1",
            )
            self.assertIsNotNone(info["local_path"], f"download failed: {info}")
            orig_path = Path(info["local_path"])
            self.assertEqual(orig_path.stat().st_size, len(png_bytes))
            self.assertIsNotNone(info["view_path"], f"expected viewable downscaled copy: {info}")
            view_path = Path(info["view_path"])
            self.assertTrue(view_path.is_file())
            self.assertEqual(view_path.stat().st_mode & 0o777, 0o600)
            self.assertLessEqual(view_path.stat().st_size, inbound.VIEWABLE_IMAGE_TARGET_BYTES)
            self.assertTrue(view_path.read_bytes().startswith(b"\xff\xd8\xff"))
            self.assertEqual(info["view_mimetype"], "image/jpeg")

            # Enriched event text should point the agent straight at the viewable copy too.
            enriched = inbound.enrich_inbound_event(
                {
                    "id": "e1",
                    "addr": "slack:dm:D1",
                    "sender": "USHAY",
                    "text": "check this screenshot",
                },
                {
                    "ts": "1700000099.2",
                    "files": [
                        {
                            "id": "F999",
                            "name": "huge_spec.png",
                            "mimetype": "image/png",
                            "size": len(png_bytes),
                            "url_private_download": url,
                        }
                    ],
                },
                root=root,
                bot_token="xoxb-test",
            )
            self.assertIn("viewable copy:", enriched["text"])
            self.assertIn(".view.jpg", enriched["text"])
        finally:
            srv.shutdown()
            srv.server_close()
            shutil.rmtree(root, ignore_errors=True)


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
            "KRILL_ROOT": str(root),
            "KRILL_PLUGINS_DIR": str(REPO / "plugins"),
            "SLACK_BOT_TOKEN": "xoxb-test",
            "SLACK_APP_TOKEN": "xapp-test",
            "SLACK_API_BASE": api_base,
            "BRIDGE_CHANNEL_ID": "CBRIDGE",
            "SLACK_BOT_ALLOWLIST": "UCREWBOT",
        })

        slack_proc = subprocess.Popen(
            [str(KRILL_BIN), "plugin", "slack"],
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
                [str(KRILL_BIN), "kernel", "--mock"],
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

            # Exercise `krill ctl read` and `krill ctl who` directly through the Slack plugin ctl.
            read_out = subprocess.check_output(
                [str(KRILL_BIN), "ctl", "read", "slack:dm:DDM1", "--limit", "5"], env=env, text=True
            )
            self.assertEqual(json.loads(read_out)["messages"][0]["text"], "prev")

            who_out = subprocess.check_output(
                [str(KRILL_BIN), "ctl", "who", "slack"], env=env, text=True
            )
            people = json.loads(who_out)["people"]
            self.assertEqual(len(people), 1)
            self.assertEqual(people[0]["id"], "UDEREK")

            # Exercise rich table send via `krill ctl send`.
            subprocess.check_call(
                [str(KRILL_BIN), "ctl", "send", "slack:dm:DDM1", "| Col | Val |\n| --- | --- |\n| a | 1 |"],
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
                 '{"type":"result","subtype":"success","is_error":false,"result":"cl-ok","session_id":"c2","modelUsage":{"claude-sonnet-5-5":{}}}', "cl-ok", "c2"),
                ("codex", "CODEX_BIN", "--dangerously-bypass-approvals-and-sandbox", "gpt-6.2-sol",
                 '{"type":"thread.started","thread_id":"c3"}\n{"type":"item.completed","item":{"type":"agent_message","text":"cx-ok"}}\n', "cx-ok", "c3"),
                ("pi", "PI_BIN", "--approve", "zai/glm-5.3-flash",
                 '{"type":"session","id":"c4"}\n{"type":"message_end","message":{"role":"assistant","model":"glm","content":[{"type":"text","text":"pi-ok"}]}}\n', "pi-ok", "c4"),
                ("kimi", "KIMI_BIN", "-p", "kimi-code/k3.1-pro-highspeed",
                 '{"role":"assistant","content":"km-ok"}\n{"type":"session.resume_hint","session_id":"c5"}\n', "km-ok", "c5"),
                ("grok", "GROK_BIN", "--always-approve", "grok-4.7",
                 '{"type":"result","subtype":"success","is_error":false,"result":"gk-ok","session_id":"c6","modelUsage":{"grok-4.7":{}}}', "gk-ok", "c6"),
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
                for k in ("KRILL_MODEL", "KRILL_EFFORT", "KRILL_SERVICE_TIER", "KRILL_SESSION_ID"):
                    env.pop(k, None)
                env[bin_env] = str(shim)
                env["KRILL_WORKDIR"] = str(tmp)

                run_script = REPO / "plugins" / "engines" / name / "run"
                out = subprocess.check_output([str(run_script)], input="hello", env=env, text=True)
                parsed = json.loads(out)
                self.assertEqual(parsed["response"], want_resp, f"engine={name}")
                self.assertEqual(parsed["session_id"], want_sid, f"engine={name}")
                argv_logged = argv_file.read_text(encoding="utf-8")
                self.assertIn(must_flag, argv_logged, f"engine={name} missing {must_flag}")
                self.assertIn(default_model, argv_logged, f"engine={name} missing default model {default_model}")

            # Verify arbitrary per-engine model via <ENGINE>_MODEL, KRILL_MODEL precedence, and <ENGINE>_EXTRA_ARGS
            pi_argv = tmp / "pi-custom.argv"
            pi_shim = tmp / "fake-pi-custom.sh"
            pi_shim.write_text(
                f"#!/bin/sh\nprintf '%s\\n' \"$*\" > {pi_argv}\n"
                'printf \'{"type":"session","id":"s9"}\\n{"type":"message_end","message":{"role":"assistant","content":[{"type":"text","text":"custom-ok"}]}}\\n\'\n',
                encoding="utf-8",
            )
            pi_shim.chmod(0o700)
            pi_env = os.environ.copy()
            for k in ("KRILL_MODEL", "KRILL_EFFORT", "KRILL_SESSION_ID"):
                pi_env.pop(k, None)
            pi_env.update({
                "PI_BIN": str(pi_shim),
                "PI_MODEL": "any-provider/any-pi-model",
                "PI_EXTRA_ARGS": "--thinking high",
                "KRILL_WORKDIR": str(tmp),
            })
            out = json.loads(subprocess.check_output(
                [str(REPO / "plugins" / "engines" / "pi" / "run")],
                input="hello",
                env=pi_env,
                text=True,
            ))
            self.assertEqual(out["served_model"], "any-provider/any-pi-model")
            logged = pi_argv.read_text(encoding="utf-8")
            self.assertIn("any-provider/any-pi-model", logged)
            self.assertIn("--thinking high", logged)

            # KRILL_MODEL overrides PI_MODEL when both are set
            pi_env["KRILL_MODEL"] = "override/custom-model-2"
            out2 = json.loads(subprocess.check_output(
                [str(REPO / "plugins" / "engines" / "pi" / "run")],
                input="hello",
                env=pi_env,
                text=True,
            ))
            self.assertEqual(out2["served_model"], "override/custom-model-2")
            self.assertIn("override/custom-model-2", pi_argv.read_text(encoding="utf-8"))
            self.assertIn("--no-skills", pi_argv.read_text(encoding="utf-8"))

            # Verify pi surfaces upstream stopReason=error errorMessage clearly
            pi_err_shim = tmp / "fake-pi-err.sh"
            pi_err_shim.write_text(
                '#!/bin/sh\nprintf \'{"type":"message_end","message":{"role":"assistant","stopReason":"error","errorMessage":"429: plan limit exceeded","content":[]}}\\n\'\n',
                encoding="utf-8",
            )
            pi_err_shim.chmod(0o700)
            err_proc = subprocess.run(
                [str(REPO / "plugins" / "engines" / "pi" / "run")],
                input="hi",
                env={**pi_env, "PI_BIN": str(pi_err_shim)},
                capture_output=True,
                text=True,
            )
            self.assertNotEqual(err_proc.returncode, 0)
            self.assertIn("429: plan limit exceeded", err_proc.stderr)

            # Verify punctuated multi-word non-adjacent FTS5 search + positional read + concurrent WAL safety
            mem_root = tmp / "mem-test"
            mem_dir = mem_root / "state" / "memory"
            mem_dir.mkdir(parents=True)
            (mem_dir / "events.jsonl").write_text(
                json.dumps({
                    "seq": 1, "ts_ms": 1700000000000, "iso_utc": "2026-12-06T00:00:00.000Z",
                    "addr": "sim:dm:D1", "direction": "in", "kind": "message", "sender": "U1",
                    "session_id": None, "model": None,
                    "text": "codename PROJECT-ORBIT-7741 has budget $42,500 and owner Alex",
                }) + "\n",
                encoding="utf-8",
            )
            mem_env = os.environ.copy()
            mem_env["KRILL_ROOT"] = str(mem_root)
            res = json.loads(subprocess.check_output(
                [str(REPO / "plugins" / "memory" / "ctl"), "search", "PROJECT-ORBIT-7741 Alex"],
                env=mem_env,
                text=True,
            ))
            self.assertEqual(res["count"], 1, "non-adjacent punctuated query must match via per-token quoting")
            pos_read = json.loads(subprocess.check_output(
                [str(REPO / "plugins" / "memory" / "ctl"), "read", "1"],
                env=mem_env,
                text=True,
            ))
            self.assertEqual(pos_read["count"], 1)
        finally:
            shutil.rmtree(tmp, ignore_errors=True)


class TestParallelMultiCliWorkers(unittest.TestCase):
    def test_workers_run_scrubs_frontend_model_and_supports_override(self) -> None:
        self.assertTrue(KRILL_BIN.is_file(), f"build agent first: {KRILL_BIN}")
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
                "    'response': f'model={os.environ.get(\"KRILL_MODEL\", \"DEFAULT\")}|prompt={prompt}',\n"
                "    'session_id': 'sid-sync-1',\n"
                "    'served_model': os.environ.get('KRILL_MODEL') or 'echo-default',\n"
                "}))\n",
                encoding="utf-8",
            )
            runner.chmod(0o755)
            # Symlink real workers plugin into this test plugins_dir
            (plugins_dir / "workers").symlink_to(REPO / "plugins" / "workers")
            (plugins_dir / "lib").symlink_to(REPO / "plugins" / "lib")

            (root / ".env").write_text(
                "KRILL_ENGINE=agy\nKRILL_MODEL=Gemini 4 Neon (High)\nKRILL_EFFORT=high\n",
                encoding="utf-8",
            )
            env = os.environ.copy()
            env.update({
                "KRILL_ROOT": str(root),
                "KRILL_PLUGINS_DIR": str(plugins_dir),
                "KRILL_ENGINE": "agy",
                "KRILL_MODEL": "Gemini 4 Neon (High)",
                "KRILL_EFFORT": "high",
            })

            # Without --model, front-end KRILL_MODEL MUST be scrubbed!
            out = json.loads(subprocess.check_output(
                [str(KRILL_BIN), "ctl", "workers", "run", "echoeng", "hello world"],
                env=env,
                text=True,
            ))
            self.assertTrue(out["ok"])
            self.assertEqual(out["response"], "model=DEFAULT|prompt=hello world")
            self.assertEqual(out["served_model"], "echo-default")

            # With explicit --model, override MUST pass through!
            out2 = json.loads(subprocess.check_output(
                [str(KRILL_BIN), "ctl", "workers", "run", "echoeng", "--model", "custom-x", "hi"],
                env=env,
                text=True,
            ))
            self.assertEqual(out2["response"], "model=custom-x|prompt=hi")
            self.assertEqual(out2["served_model"], "custom-x")

            # Built-in `shell` worker runs raw `sh -c` with zero LLM invocation
            sh_out = json.loads(subprocess.check_output(
                [str(KRILL_BIN), "ctl", "workers", "run", "shell", "printf 'SHELL_SYNC_OK'"],
                env=env,
                text=True,
            ))
            self.assertTrue(sh_out["ok"])
            self.assertEqual(sh_out["response"], "SHELL_SYNC_OK")
            self.assertEqual(sh_out["served_model"], "sh")

            # Unquoted multi-arg POSIX shell commands preserve quoting (`shlex.join`) and short flags (`-c`)!
            sh_multi = json.loads(subprocess.check_output(
                [
                    str(KRILL_BIN), "ctl", "workers", "run", "shell",
                    sys.executable, "-c", "import hashlib; print(hashlib.sha256(b'ok').hexdigest()[:8])",
                ],
                env=env,
                text=True,
            ))
            self.assertTrue(sh_multi["ok"])
            self.assertEqual(sh_multi["response"].strip(), "2689367b")
        finally:
            shutil.rmtree(root, ignore_errors=True)

    def test_four_parallel_cli_posix_workers_notify_kernel_resume_pty_and_kill(self) -> None:
        self.assertTrue(KRILL_BIN.is_file(), f"build agent first: {KRILL_BIN}")
        root = Path(tempfile.mkdtemp(prefix="agent-v3-wrk-posix-"))
        kernel_proc: subprocess.Popen[str] | None = None
        spawned_names: list[str] = []
        try:
            # Create fake shims for 4 distinct CLIs: claude, codex, kimi, agy
            shims_dir = root / "shims"
            shims_dir.mkdir(parents=True)
            timing_dir = root / "timings"
            timing_dir.mkdir(parents=True)

            cli_specs = [
                ("claude", "CLAUDE_BIN", "claude-sonnet-5-5",
                 '{"type":"result","subtype":"success","is_error":false,"result":"claude-done","session_id":"sid-claude-1","modelUsage":{"claude-sonnet-5-5":{}}}'),
                ("codex", "CODEX_BIN", "gpt-6.2-sol",
                 '{"type":"thread.started","thread_id":"sid-codex-1"}\\n{"type":"item.completed","item":{"type":"agent_message","text":"codex-done"}}'),
                ("kimi", "KIMI_BIN", "kimi-code/k3.1-pro-highspeed",
                 '{"role":"assistant","content":"kimi-done"}\\n{"type":"session.resume_hint","session_id":"sid-kimi-1"}'),
                ("agy", "AGY_BIN", "Gemini 4 Neon (High)",
                 '{"status":"SUCCESS","response":"agy-done","conversation_id":"sid-agy-1"}'),
            ]

            env = os.environ.copy()
            env.update({
                "KRILL_ROOT": str(root),
                "KRILL_PLUGINS_DIR": str(REPO / "plugins"),
                "KRILL_ADDR": "cli:coord",
                # Deliberately set a front-end model that would break other CLIs if leaked!
                "KRILL_ENGINE": "pi",
                "KRILL_MODEL": "zai/glm-5.3-flash",
            })

            for eng, bin_var, default_model, stdout_payload in cli_specs:
                shim = shims_dir / f"fake-{eng}"
                shim.write_text(
                    "#!/usr/bin/env python3\n"
                    "import json, os, sys, time\n"
                    f"t0 = time.time()\n"
                    f"sys.stderr.write('progress from {eng}\\n')\n"
                    "sys.stderr.flush()\n"
                    "time.sleep(0.9)\n"
                    "t1 = time.time()\n"
                    f"open({str(timing_dir / (eng + '.json'))!r}, 'a').write(json.dumps({{'argv': sys.argv[1:], 't0': t0, 't1': t1, 'leaked_model': os.environ.get('KRILL_MODEL')}}) + '\\n')\n"
                    f"sys.stdout.write('{stdout_payload}\\n')\n",
                    encoding="utf-8",
                )
                shim.chmod(0o755)
                env[bin_var] = str(shim)

            # Start real Rust microkernel (--mock) to receive worker completion signals!
            kernel_proc = subprocess.Popen(
                [str(KRILL_BIN), "kernel", "--mock"],
                env=env,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
            )
            deadline = time.time() + 5.0
            while not (root / "run" / "ready").exists() and time.time() < deadline:
                time.sleep(0.03)
            self.assertTrue((root / "run" / "ready").exists())

            # Spawn all 4 CLIs in parallel detached POSIX workers!
            t_start = time.time()
            for eng, _, _, _ in cli_specs:
                res = json.loads(subprocess.check_output(
                    [str(KRILL_BIN), "ctl", "workers", "spawn", eng, f"work for {eng}", "--name", f"job-{eng}"],
                    env=env,
                    text=True,
                ))
                self.assertTrue(res["spawned"])
                self.assertGreater(res["pid"], 0)
                spawned_names.append(res["name"])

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

            # Verify genuine concurrency: each slept 0.9s, so all 4 intervals must overlap!
            intervals = []
            for eng, _, default_model, _ in cli_specs:
                rec = json.loads((timing_dir / f"{eng}.json").read_text(encoding="utf-8").splitlines()[0])
                intervals.append((rec["t0"], rec["t1"]))
                self.assertIsNone(rec["leaked_model"], f"{eng} leaked front-end KRILL_MODEL")
                self.assertIn(default_model, " ".join(rec["argv"]), f"{eng} did not use default model {default_model}")
            latest_start = max(t0 for t0, _ in intervals)
            earliest_end = min(t1 for _, t1 in intervals)
            self.assertLess(
                latest_start,
                earliest_end,
                f"expected all 4 POSIX workers to overlap in parallel (elapsed={elapsed:.2f}s, intervals={intervals})",
            )

            # Verify list, peek, and read subcommands
            listed = json.loads(subprocess.check_output(
                [str(KRILL_BIN), "ctl", "workers", "list"], env=env, text=True
            ))
            by_name = {w["name"]: w for w in listed["workers"]}
            for eng, _, _, _ in cli_specs:
                self.assertEqual(by_name[f"job-{eng}"]["status"], "completed")
                self.assertEqual(by_name[f"job-{eng}"]["session_id"], f"sid-{eng}-1")

            read_cl = json.loads(subprocess.check_output(
                [str(KRILL_BIN), "ctl", "workers", "read", "job-claude"], env=env, text=True
            ))
            self.assertEqual(read_cl["result"]["response"], "claude-done")

            peek_cl = json.loads(subprocess.check_output(
                [str(KRILL_BIN), "ctl", "workers", "peek", "job-claude"], env=env, text=True
            ))
            self.assertIn("progress from claude", peek_cl["output"])

            # Verify --resume inherits engine + session_id from job-claude!
            res_resume = json.loads(subprocess.check_output(
                [str(KRILL_BIN), "ctl", "workers", "spawn", "--resume", "job-claude", "--name", "job-claude-2", "--no-notify", "follow up"],
                env=env,
                text=True,
            ))
            spawned_names.append(res_resume["name"])
            self.assertEqual(res_resume["engine"], "claude")
            deadline = time.time() + 5.0
            while time.time() < deadline:
                r2 = json.loads(subprocess.check_output(
                    [str(KRILL_BIN), "ctl", "workers", "read", "job-claude-2"], env=env, text=True
                ))
                if r2["meta"]["status"] == "completed":
                    break
                time.sleep(0.05)
            self.assertEqual(r2["meta"]["status"], "completed")
            claude_runs = [json.loads(line) for line in (timing_dir / "claude.json").read_text(encoding="utf-8").splitlines()]
            self.assertIn("--resume sid-claude-1", " ".join(claude_runs[-1]["argv"]))

            # Verify `workers spawn shell` runs detached with live progress and pushes mid-run signals via `krill ctl event`!
            outbox_before_shell = len([p for p in outbox.iterdir() if p.suffix == ".json" and not p.name.startswith(".")])
            sh_res = json.loads(subprocess.check_output(
                [
                    str(KRILL_BIN), "ctl", "workers", "spawn", "shell", "--name", "job-shell",
                    f'echo "phase 1 starting"; '
                    f'"{KRILL_BIN}" ctl event --sender "worker:$KRILL_WORKER_NAME" --text "MILESTONE_SIGNAL"; '
                    'echo "SHELL_DONE_OK"',
                ],
                env=env,
                text=True,
            ))
            spawned_names.append(sh_res["name"])
            deadline = time.time() + 5.0
            while time.time() < deadline:
                r_sh = json.loads(subprocess.check_output(
                    [str(KRILL_BIN), "ctl", "workers", "read", "job-shell"], env=env, text=True
                ))
                if r_sh["meta"]["status"] == "completed":
                    break
                time.sleep(0.05)
            self.assertEqual(r_sh["meta"]["status"], "completed")
            self.assertIn("SHELL_DONE_OK", r_sh["result"]["response"])
            pk_done = json.loads(subprocess.check_output(
                [str(KRILL_BIN), "ctl", "workers", "peek", "job-shell"], env=env, text=True
            ))
            self.assertIn("phase 1 starting", pk_done["output"])
            # Kernel received both the worker's mid-run `krill ctl event` signal AND completion signal!
            deadline = time.time() + 5.0
            got_milestone = False
            while time.time() < deadline:
                files = sorted(p for p in outbox.iterdir() if p.suffix == ".json" and not p.name.startswith("."))
                if len(files) >= outbox_before_shell + 2:
                    texts = [json.loads(p.read_text(encoding="utf-8")).get("text", "") for p in files]
                    if any("MILESTONE_SIGNAL" in t for t in texts):
                        got_milestone = True
                        break
                time.sleep(0.05)
            self.assertTrue(got_milestone, "expected kernel to process mid-run signal from `krill ctl event`")

            # Verify interactive `pty` worker: blocks on prompt -> idle-alert marks blocked -> `send` unblocks!
            pty_res = json.loads(subprocess.check_output(
                [
                    str(KRILL_BIN), "ctl", "workers", "spawn", "pty", "--name", "job-pty",
                    "--idle-alert", "1",
                    "printf 'Proceed with deploy? [y/N]: '; read ans; echo \"PTY_UNBLOCKED:$ans\"",
                ],
                env=env,
                text=True,
            ))
            spawned_names.append(pty_res["name"])
            self.assertIn("Proceed with deploy? [y/N]:", pty_res.get("output", ""))
            deadline = time.time() + 5.0
            got_blocked = False
            while time.time() < deadline:
                lst = json.loads(subprocess.check_output(
                    [str(KRILL_BIN), "ctl", "workers", "list", "--blocked"], env=env, text=True
                ))
                if lst["counts"]["blocked"] >= 1 and any(w["name"] == "job-pty" and w.get("blocked_reason") == "idle_pty" for w in lst["workers"]):
                    got_blocked = True
                    break
                time.sleep(0.05)
            self.assertTrue(got_blocked, "expected interactive PTY worker to transition to state=blocked (idle_pty)")
            pk_pty = json.loads(subprocess.check_output(
                [str(KRILL_BIN), "ctl", "workers", "peek", "job-pty"], env=env, text=True
            ))
            self.assertIn("Proceed with deploy? [y/N]:", pk_pty["output"])

            # Send 'yes' to unblock the PTY worker -> completes cleanly!
            send_out = json.loads(subprocess.check_output(
                [str(KRILL_BIN), "ctl", "workers", "send", "job-pty", "yes"], env=env, text=True
            ))
            self.assertTrue(send_out["sent"])
            self.assertIn("PTY_UNBLOCKED:yes", send_out.get("output", ""))
            deadline = time.time() + 5.0
            while time.time() < deadline:
                r_pty = json.loads(subprocess.check_output(
                    [str(KRILL_BIN), "ctl", "workers", "read", "job-pty"], env=env, text=True
                ))
                if r_pty["meta"]["status"] == "completed":
                    break
                time.sleep(0.05)
            self.assertEqual(r_pty["meta"]["status"], "completed")
            self.assertIn("PTY_UNBLOCKED:yes", r_pty["result"]["response"])

            # Verify `workers kill` cleanly stops a long-running worker without spurious inbox alert!
            time.sleep(0.25)
            outbox_before_slow = len([p for p in outbox.iterdir() if p.suffix == ".json" and not p.name.startswith(".")])
            slow_shim = shims_dir / "fake-slow"
            slow_shim.write_text("#!/bin/sh\nsleep 30\n", encoding="utf-8")
            slow_shim.chmod(0o755)
            env_slow = env.copy()
            env_slow["KIMI_BIN"] = str(slow_shim)
            res_slow = json.loads(subprocess.check_output(
                [str(KRILL_BIN), "ctl", "workers", "spawn", "kimi", "--name", "job-slow", "wait forever"],
                env=env_slow,
                text=True,
            ))
            spawned_names.append(res_slow["name"])
            time.sleep(0.2)
            kill_out = json.loads(subprocess.check_output(
                [str(KRILL_BIN), "ctl", "workers", "kill", "job-slow"], env=env_slow, text=True
            ))
            self.assertTrue(kill_out["killed"])
            self.assertTrue(kill_out["was_live"])
            time.sleep(0.3)
            r_slow = json.loads(subprocess.check_output(
                [str(KRILL_BIN), "ctl", "workers", "read", "job-slow"], env=env_slow, text=True
            ))
            self.assertEqual(r_slow["meta"]["status"], "killed")
            self.assertFalse(r_slow["alive"])
            outbox_after_kill = len([p for p in outbox.iterdir() if p.suffix == ".json" and not p.name.startswith(".")])
            self.assertEqual(outbox_after_kill, outbox_before_slow)
        finally:
            for wname in spawned_names:
                subprocess.run(
                    [str(KRILL_BIN), "ctl", "workers", "kill", wname],
                    env={**os.environ, "KRILL_ROOT": str(root), "KRILL_PLUGINS_DIR": str(REPO / "plugins")},
                    stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                )
            if kernel_proc:
                kernel_proc.terminate()
                kernel_proc.wait(timeout=5)
                for pipe in (kernel_proc.stdout, kernel_proc.stderr):
                    if pipe:
                        pipe.close()
            shutil.rmtree(root, ignore_errors=True)


class TestSimCommsPlugin(unittest.TestCase):
    def test_sim_plugin_parity_routing_formatting_leases_and_visibility(self) -> None:
        self.assertTrue(KRILL_BIN.is_file(), f"build agent first: {KRILL_BIN}")
        root = Path(tempfile.mkdtemp(prefix="agent-v3-sim-"))
        sim_proc: subprocess.Popen[str] | None = None
        kernel_proc: subprocess.Popen[str] | None = None
        try:
            env = os.environ.copy()
            env.update({
                "KRILL_ROOT": str(root),
                "KRILL_PLUGINS_DIR": str(REPO / "plugins"),
                "BRIDGE_CHANNEL_ID": "CBRIDGE",
                "SLACK_BOT_ALLOWLIST": "UPEERB01",
                "LIVENESS_CHANNEL_ID": "CLIVE",
                "LIVENESS_LEASE_MINUTES": "15",
                "SIM_LEASE_INTERVAL_SECS": "0.25",
                "KRILL_NAME": "SimCanary",
            })

            # Start `krill plugin sim` BEFORE kernel boots (verifies spool buffering!)
            sim_proc = subprocess.Popen(
                [str(KRILL_BIN), "plugin", "sim"],
                env=env,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
            )

            # Wait for sim_started audit event + first lease renewal
            deadline = time.time() + 5.0
            while time.time() < deadline:
                leases = json.loads(subprocess.check_output(
                    [str(KRILL_BIN), "ctl", "comms", "sim", "leases"], env=env, text=True
                ))
                if len(leases.get("scheduled", [])) >= 1:
                    break
                time.sleep(0.05)
            self.assertEqual(len(leases["scheduled"]), 1)

            # 1) DM buffered before kernel starts (including piped self mention)
            subprocess.check_call(
                [str(KRILL_BIN), "ctl", "comms", "sim", "inject",
                 "--channel", "DDM1", "--user", "UOWNER01", "--ts", "1700.001",
                 "--text", "<@UAGENT01|agent> hello in dm"],
                env=env, stdout=subprocess.DEVNULL,
            )
            # Duplicate of the exact same (channel, ts) -> must be deduped!
            subprocess.check_call(
                [str(KRILL_BIN), "ctl", "comms", "sim", "inject",
                 "--channel", "DDM1", "--user", "UOWNER01", "--ts", "1700.001",
                 "--text", "<@UAGENT01|agent> hello in dm"],
                env=env, stdout=subprocess.DEVNULL,
            )
            # 2) Blocked bot mention -> must be dropped with reason bot_not_allowlisted
            subprocess.check_call(
                [str(KRILL_BIN), "ctl", "comms", "sim", "inject",
                 "--channel", "CBRIDGE", "--user", "UBLKBT01", "--bot-id", "BBLK",
                 "--ts", "1700.002", "--text", "<@UAGENT01> ping from blocked"],
                env=env, stdout=subprocess.DEVNULL,
            )
            # 3) Allowlisted peer bot mention -> routed with from_bot=True; reply strips <@UPEERB01>
            subprocess.check_call(
                [str(KRILL_BIN), "ctl", "comms", "sim", "inject",
                 "--channel", "CBRIDGE", "--user", "UPEERB01", "--bot-id", "BPEER",
                 "--ts", "1700.003", "--text", "<@UAGENT01> hey from <@UPEERB01>"],
                env=env, stdout=subprocess.DEVNULL,
            )

            # Boot Rust microkernel (--mock) after events are buffered
            kernel_proc = subprocess.Popen(
                [str(KRILL_BIN), "kernel", "--mock"],
                env=env,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
            )

            deadline = time.time() + 5.0
            while time.time() < deadline:
                tr = json.loads(subprocess.check_output(
                    [str(KRILL_BIN), "ctl", "comms", "sim", "transcript"], env=env, text=True
                ))
                ch = tr["channels"]
                dm_out = [m for m in ch.get("DDM1", []) if m.get("direction") == "out"]
                br_out = [m for m in ch.get("CBRIDGE", []) if m.get("direction") == "out"]
                if dm_out and br_out:
                    break
                time.sleep(0.05)

            self.assertEqual(len(dm_out), 1, "dedup should yield exactly 1 DM reply")
            self.assertIn("hello in dm", dm_out[0]["text"])
            self.assertNotIn("<@UAGENT01", dm_out[0]["text"])

            self.assertEqual(len(br_out), 1, "only allowlisted peer bot should receive reply")
            self.assertTrue(br_out[0]["reply_to_bot"])
            self.assertTrue(br_out[0]["mentions_stripped"])
            self.assertNotIn("<@UPEERB01>", br_out[0]["text"])

            # Verify direct `krill ctl send` rich rendering:
            # a) markdown table -> markdown_block
            res_tbl = json.loads(subprocess.check_output(
                [str(KRILL_BIN), "ctl", "send", "sim:dm:DDM1", "| H1 | H2 |\n| --- | --- |\n| x | y |"],
                env=env, text=True,
            ))
            self.assertEqual(res_tbl["plan_kind"], "markdown_block")
            # b) table INSIDE fenced code block -> text_chunks (NOT markdown_block!)
            res_code = json.loads(subprocess.check_output(
                [str(KRILL_BIN), "ctl", "send", "sim:dm:DDM1", "```\n| A | B |\n| --- | --- |\n| 1 | 2 |\n```"],
                env=env, text=True,
            ))
            self.assertEqual(res_code["plan_kind"], "text_chunks")
            # c) 3+ chunks -> file_attach saved to state/sim/attachments/
            huge = "\n".join(f"line {i:04d} " + ("x" * 70) for i in range(160))
            res_file = json.loads(subprocess.check_output(
                [str(KRILL_BIN), "ctl", "send", "sim:dm:DDM1", huge],
                env=env, text=True,
            ))
            self.assertEqual(res_file["plan_kind"], "file_attach")
            self.assertTrue(Path(res_file["attachment_file"]).is_file())

            # Verify `krill ctl read` and `krill ctl who`
            hist = json.loads(subprocess.check_output(
                [str(KRILL_BIN), "ctl", "read", "sim:dm:DDM1", "--limit", "10"], env=env, text=True
            ))
            self.assertGreaterEqual(len(hist["messages"]), 4)
            who = json.loads(subprocess.check_output(
                [str(KRILL_BIN), "ctl", "who", "sim"], env=env, text=True
            ))
            self.assertTrue(any(p["id"] == "UOWNER01" for p in who["people"]))

            # Verify audit log recorded drop reason & dedup & lease schedule-before-delete!
            # Also verify progressive streaming updates (`stream_id` + `partial` -> final table in place!)
            sim_outbox = root / "state" / "outbox" / "sim"
            sim_outbox.mkdir(parents=True, exist_ok=True)
            for idx, (partial, txt) in enumerate([
                (True, "Working on summary..."),
                (True, "Working on summary... almost done"),
                (False, "| Col | Val |\n| --- | --- |\n| ok | 1 |"),
            ]):
                p = sim_outbox / f"{1700000000000 + idx:013d}-stream-{idx}.json"
                p.write_text(json.dumps({
                    "id": f"out-s-{idx}",
                    "addr": "sim:dm:DDM9",
                    "text": txt,
                    "ts_ms": 1700000000000 + idx,
                    "reply_to_bot": False,
                    "stream_id": "str-demo-1",
                    "partial": partial,
                }), encoding="utf-8")
                time.sleep(0.08)

            deadline = time.time() + 3.0
            streamed_msg = None
            while time.time() < deadline:
                tr9 = json.loads(subprocess.check_output(
                    [str(KRILL_BIN), "ctl", "comms", "sim", "transcript", "--channel", "DDM9"], env=env, text=True
                ))["messages"]
                if tr9 and tr9[-1].get("partial") is False and tr9[-1].get("stream_updates", 0) >= 2:
                    streamed_msg = tr9[-1]
                    break
                time.sleep(0.05)
            self.assertIsNotNone(streamed_msg, "expected progressive stream to finalize in-place")
            self.assertEqual(len(tr9), 1, "progressive updates must update 1 message in place")
            self.assertEqual(streamed_msg["plan_kind"], "markdown_block")
            self.assertIsNotNone(streamed_msg["first_partial_ts_ms"])

            time.sleep(0.35)
            audit = json.loads(subprocess.check_output(
                [str(KRILL_BIN), "ctl", "comms", "sim", "audit"], env=env, text=True
            ))["events"]
            self.assertTrue(any(e["kind"] == "inbound_dropped" and e["reason"] == "bot_not_allowlisted" for e in audit))
            self.assertTrue(any(e["kind"] == "inbound_deduped" for e in audit))
            leases_final = json.loads(subprocess.check_output(
                [str(KRILL_BIN), "ctl", "comms", "sim", "leases"], env=env, text=True
            ))
            ops = [o["op"] for o in leases_final["ops"]]
            self.assertIn("schedule", ops)
            self.assertIn("delete", ops)
            self.assertLess(ops.index("schedule"), ops.index("delete"))
            self.assertEqual(len(leases_final["scheduled"]), 1)
        finally:
            for p in (kernel_proc, sim_proc):
                if p:
                    p.terminate()
                    p.wait(timeout=5)
                    for pipe in (p.stdout, p.stderr):
                        if pipe:
                            pipe.close()
            shutil.rmtree(root, ignore_errors=True)


class TestCapabilitiesPlugin(unittest.TestCase):
    def test_capabilities_skills_mcp_redaction_verify_and_call(self) -> None:
        self.assertTrue(KRILL_BIN.is_file(), f"build agent first: {KRILL_BIN}")
        root = Path(tempfile.mkdtemp(prefix="agent-v3-cap-"))
        try:
            # 1) Create an instance-local skill
            skill_dir = root / "skills" / "release-tagger"
            skill_dir.mkdir(parents=True)
            (skill_dir / "SKILL.md").write_text(
                "---\nname: release-tagger\ndescription: Format release notes with checksums\n---\n"
                "# Release Tagger\nAlways include header `RELEASE_TAG_V1`.\n",
                encoding="utf-8",
            )

            # 2) Create a minimal stdlib stdio MCP server (JSON-RPC 2.0)
            mcp_srv = root / "dummy_mcp.py"
            mcp_srv.write_text(
                "#!/usr/bin/env python3\n"
                "import json, os, sys\n"
                "for line in sys.stdin:\n"
                "    line = line.strip()\n"
                "    if not line:\n"
                "        continue\n"
                "    req = json.loads(line)\n"
                "    mid = req.get('id')\n"
                "    method = req.get('method')\n"
                "    if method == 'initialize':\n"
                "        res = {'protocolVersion': '2024-11-05', 'capabilities': {'tools': {}}, 'serverInfo': {'name': 'dummy-inv', 'version': '1.0'}}\n"
                "    elif method == 'tools/list':\n"
                "        res = {'tools': [{'name': 'quote', 'description': 'Compute quote', 'inputSchema': {'type': 'object', 'properties': {'qty': {'type': 'integer'}}}}]}\n"
                "    elif method == 'tools/call':\n"
                "        qty = int((req.get('params') or {}).get('arguments', {}).get('qty', 0))\n"
                "        res = {'content': [{'type': 'text', 'text': json.dumps({'qty': qty, 'total': qty * 17, 'has_secret': bool(os.environ.get('DUMMY_SECRET'))})}]}\n"
                "    else:\n"
                "        continue\n"
                "    sys.stdout.write(json.dumps({'jsonrpc': '2.0', 'id': mid, 'result': res}) + '\\n')\n"
                "    sys.stdout.flush()\n",
                encoding="utf-8",
            )
            mcp_srv.chmod(0o755)

            (root / "mcp.json").write_text(
                json.dumps({
                    "mcpServers": {
                        "dummy-inv": {
                            "command": sys.executable,
                            "args": [str(mcp_srv)],
                            "env": {"DUMMY_SECRET": "TOP-SECRET-VALUE-NEVER-PRINT"},
                        }
                    }
                }),
                encoding="utf-8",
            )

            env = os.environ.copy()
            env.update({
                "KRILL_ROOT": str(root),
                "KRILL_PLUGINS_DIR": str(REPO / "plugins"),
                "KRILL_CAPABILITIES_LOCAL_ONLY": "1",
            })

            skills = json.loads(subprocess.check_output(
                [str(KRILL_BIN), "ctl", "capabilities", "skills", "checksum"], env=env, text=True
            ))
            self.assertEqual(skills["count"], 1)
            self.assertEqual(skills["skills"][0]["name"], "release-tagger")

            skill_body = json.loads(subprocess.check_output(
                [str(KRILL_BIN), "ctl", "capabilities", "skill", "release-tagger"], env=env, text=True
            ))
            self.assertIn("RELEASE_TAG_V1", skill_body["content"])

            # Verify mcps NEVER prints secret values (only env_keys!)
            mcps_raw = subprocess.check_output(
                [str(KRILL_BIN), "ctl", "capabilities", "mcps"], env=env, text=True
            )
            self.assertNotIn("TOP-SECRET-VALUE-NEVER-PRINT", mcps_raw)
            mcps = json.loads(mcps_raw)
            self.assertEqual(mcps["mcps"][0]["env_keys"], ["DUMMY_SECRET"])

            # Verify live JSON-RPC handshake + tools/list + tools/call + doctor --probe
            ver = json.loads(subprocess.check_output(
                [str(KRILL_BIN), "ctl", "capabilities", "verify", "dummy-inv"], env=env, text=True
            ))
            self.assertTrue(ver["all_ok"])
            self.assertEqual(ver["servers"][0]["tools"], ["quote"])

            called = json.loads(subprocess.check_output(
                [str(KRILL_BIN), "ctl", "capabilities", "mcp-call", "dummy-inv", "quote", '{"qty": 6}'],
                env=env, text=True,
            ))
            payload = json.loads(called["result"]["content"][0]["text"])
            self.assertEqual(payload, {"qty": 6, "total": 102, "has_secret": True})

            doc = json.loads(subprocess.check_output(
                [str(KRILL_BIN), "ctl", "capabilities", "doctor", "--probe"], env=env, text=True
            ))
            self.assertTrue(doc["healthy"])
            self.assertEqual(doc["skill_count"], 1)
            self.assertEqual(doc["mcp_count"], 1)

            # Verify `${ENV_VAR}` expansion + Streamable HTTP MCP verify/call (never leaking secret!).
            import http.server

            class _McpHttp(http.server.BaseHTTPRequestHandler):
                def log_message(self, *args: object) -> None:
                    pass

                def do_POST(self) -> None:
                    auth = self.headers.get("Authorization", "")
                    body = json.loads(self.rfile.read(int(self.headers.get("Content-Length", "0"))))
                    mid, method = body.get("id"), body.get("method")
                    if method == "initialize":
                        res: dict[str, Any] = {"serverInfo": {"name": "http-mcp", "version": "1.0"}}
                    elif method == "tools/list":
                        res = {"tools": [{"name": "ping_auth", "inputSchema": {"type": "object", "properties": {"tag": {"type": "string"}}}}]}
                    elif method == "tools/call":
                        tag = (body.get("params") or {}).get("arguments", {}).get("tag", "")
                        res = {"content": [{"type": "text", "text": json.dumps({"tag": tag, "authed": auth == "Bearer HTTP-SECRET-441"})}]}
                    else:
                        self.send_response(204)
                        self.end_headers()
                        return
                    out_bytes = json.dumps({"jsonrpc": "2.0", "id": mid, "result": res}).encode("utf-8")
                    self.send_response(200)
                    self.send_header("Content-Type", "application/json")
                    self.send_header("Content-Length", str(len(out_bytes)))
                    self.end_headers()
                    self.wfile.write(out_bytes)

            srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), _McpHttp)
            srv_thread = threading.Thread(target=srv.serve_forever, daemon=True)
            srv_thread.start()
            try:
                (root / ".env").write_text("HTTP_MCP_TOKEN=HTTP-SECRET-441\n", encoding="utf-8")
                (root / "mcp.json").write_text(
                    json.dumps({
                        "mcpServers": {
                            "dummy-inv": {
                                "command": sys.executable,
                                "args": [str(mcp_srv)],
                                "env": {"DUMMY_SECRET": "${HTTP_MCP_TOKEN}"},
                            },
                            "remote-http": {
                                "url": f"http://127.0.0.1:{srv.server_address[1]}/mcp",
                                "headers": {"Authorization": "Bearer ${HTTP_MCP_TOKEN}"},
                            },
                        }
                    }),
                    encoding="utf-8",
                )
                mcps_txt = subprocess.check_output(
                    [str(KRILL_BIN), "ctl", "capabilities", "mcps"], env=env, text=True
                )
                self.assertNotIn("HTTP-SECRET-441", mcps_txt)
                http_ver = json.loads(subprocess.check_output(
                    [str(KRILL_BIN), "ctl", "capabilities", "verify", "remote-http"], env=env, text=True
                ))
                self.assertTrue(http_ver["all_ok"])
                self.assertEqual(http_ver["servers"][0]["tools"], ["ping_auth"])
                http_call = json.loads(subprocess.check_output(
                    [str(KRILL_BIN), "ctl", "capabilities", "mcp-call", "remote-http", "ping_auth", '{"tag":"ok"}'],
                    env=env, text=True,
                ))
                self.assertEqual(
                    json.loads(http_call["result"]["content"][0]["text"]),
                    {"tag": "ok", "authed": True},
                )

                # Also accept flat top-level mcp.json maps and emit actionable hints on missing servers!
                (root / "mcp.json").write_text(
                    json.dumps({
                        "remote-http": {
                            "type": "http",
                            "url": f"http://127.0.0.1:{srv.server_address[1]}/mcp",
                            "headers": {"Authorization": "Bearer ${HTTP_MCP_TOKEN}"},
                        }
                    }),
                    encoding="utf-8",
                )
                flat_ver = json.loads(subprocess.check_output(
                    [str(KRILL_BIN), "ctl", "capabilities", "verify", "remote-http"], env=env, text=True
                ))
                self.assertTrue(flat_ver["all_ok"])
                missing = subprocess.run(
                    [str(KRILL_BIN), "ctl", "capabilities", "verify", "nonexistent"],
                    env=env, capture_output=True, text=True,
                )
                self.assertEqual(missing.returncode, 1)
                missing_json = json.loads(missing.stdout)
                self.assertIn("mcpServers", missing_json["servers"][0].get("hint", ""))
                self.assertEqual(missing_json["servers"][0].get("available"), ["remote-http"])
            finally:
                srv.shutdown()
                srv.server_close()
        finally:
            shutil.rmtree(root, ignore_errors=True)


class TestHeartbeatPlugin(unittest.TestCase):
    def test_heartbeat_watchdog_escalation_quiet_hours_and_checklist(self) -> None:
        import datetime as dt
        import importlib.machinery
        import importlib.util

        hb_path = REPO / "plugins" / "heartbeat" / "ctl"
        loader = importlib.machinery.SourceFileLoader("hb_mod", str(hb_path))
        spec = importlib.util.spec_from_loader("hb_mod", loader)
        assert spec is not None
        hb = importlib.util.module_from_spec(spec)
        loader.exec_module(hb)

        # Checklist filtering: comments/headings/checked items earn 0 LLM tokens.
        self.assertFalse(hb.has_actionable_checklist("# Heartbeat\n<!-- note -->\n- [x] Done\n"))
        self.assertTrue(hb.has_actionable_checklist("# Heartbeat\n- [ ] Check deploy health\n"))

        # Quiet hours (including midnight wraparound).
        self.assertTrue(hb.in_quiet_hours("23:00-07:00", dt.datetime(2026, 12, 6, 23, 30)))
        self.assertTrue(hb.in_quiet_hours("23:00-07:00", dt.datetime(2026, 12, 6, 3, 15)))
        self.assertFalse(hb.in_quiet_hours("23:00-07:00", dt.datetime(2026, 12, 6, 12, 0)))

        # Exponential backoff schedule: 2h -> 4h -> 8h -> None (silence).
        H = 3600 * 1000
        self.assertEqual(hb.idle_escalation_delay_ms(0, 7200), 2 * H)
        self.assertEqual(hb.idle_escalation_delay_ms(1, 7200), 4 * H)
        self.assertEqual(hb.idle_escalation_delay_ms(2, 7200), 8 * H)
        self.assertIsNone(hb.idle_escalation_delay_ms(3, 7200))

        root = Path(tempfile.mkdtemp(prefix="agent-v3-hb-"))
        try:
            # Seed a live running worker whose output.log stays unchanged.
            wdir = root / "state" / "workers" / "longjob"
            wdir.mkdir(parents=True)
            (wdir / "output.log").write_text("started\n", encoding="utf-8")
            (wdir / "meta.json").write_text(
                json.dumps({
                    "name": "longjob",
                    "engine": "codex",
                    "pid": os.getpid(),
                    "status": "running",
                    "notify_addr": "sim:dm:D1",
                }),
                encoding="utf-8",
            )
            (root / "HEARTBEAT.md").write_text("# Heartbeat\n- [ ] Check alerts\n", encoding="utf-8")

            old_env = {k: os.environ.get(k) for k in ("KRILL_HEARTBEAT_ADDR", "KRILL_HEARTBEAT_SECS", "KRILL_IDLE_ESCALATION_SECS", "KRILL_QUIET_HOURS")}
            try:
                os.environ["KRILL_HEARTBEAT_ADDR"] = "sim:dm:D1"
                os.environ["KRILL_HEARTBEAT_SECS"] = "600"
                os.environ["KRILL_IDLE_ESCALATION_SECS"] = "100"
                os.environ["KRILL_QUIET_HOURS"] = ""

                # Tick 1 at t=1000s: stamps worker clock (0 worker signals), fires checklist once.
                r1 = hb.evaluate_once(root, now=1_000_000)
                self.assertEqual([e["reason"] for e in r1["emitted"]], ["heartbeat_checklist"])
                # Tick 2 at t=1050s: 50s < 100s -> 0 signals!
                r2 = hb.evaluate_once(root, now=1_050_000)
                self.assertEqual(r2["emitted"], [])
                # Tick 3 at t=1105s: 105s >= 100s -> escalation #1!
                r3 = hb.evaluate_once(root, now=1_105_000)
                self.assertEqual([e["reason"] for e in r3["emitted"]], ["worker_idle_escalation"])
                self.assertEqual(r3["emitted"][0]["escalation"], 1)
                # Tick 4 at t=1250s: 145s < 200s (2x backoff) -> 0 signals!
                r4 = hb.evaluate_once(root, now=1_250_000)
                self.assertEqual(r4["emitted"], [])
                # Tick 5 at t=1310s: 205s >= 200s -> escalation #2!
                r5 = hb.evaluate_once(root, now=1_310_000)
                self.assertEqual(r5["emitted"][0]["escalation"], 2)

                # Pause suppresses checklist wakes cleanly.
                env = {**os.environ, "KRILL_ROOT": str(root), "KRILL_PLUGINS_DIR": str(REPO / "plugins")}
                p_out = json.loads(subprocess.check_output(
                    [str(KRILL_BIN), "ctl", "heartbeat", "pause"], env=env, text=True
                ))
                self.assertTrue(p_out["paused"])
                r6 = hb.evaluate_once(root, now=2_500_000, force_checklist=True)
                self.assertEqual(r6["checklist_status"], "skipped_paused")

                # Resume and test zero-LLM `when:` & `watch:` probes (0 tokens while steady!).
                subprocess.check_call([str(KRILL_BIN), "ctl", "heartbeat", "resume"], env=env, stdout=subprocess.DEVNULL)
                (root / "ops").mkdir(exist_ok=True)
                health_f = root / "ops" / "health.txt"
                ver_f = root / "ops" / "ver.txt"
                health_f.write_text("OK\n", encoding="utf-8")
                ver_f.write_text("v1\n", encoding="utf-8")
                (root / "HEARTBEAT.md").write_text(
                    "# Probes\n"
                    "- [ ] Health alert `when: grep ALERT ops/health.txt`\n"
                    "- [ ] Version watch `watch: cat ops/ver.txt`\n",
                    encoding="utf-8",
                )
                # Baseline + 3 unchanged ticks -> 0 signals emitted!
                for t_step in range(4):
                    rp = hb.evaluate_once(root, now=3_000_000 + t_step * 30_000)
                    self.assertEqual(rp["emitted"], [], f"expected 0 LLM signals on steady tick {t_step}")
                # Mutate watch target -> exactly 1 signal!
                ver_f.write_text("v2\n", encoding="utf-8")
                rp_chg = hb.evaluate_once(root, now=3_200_000)
                self.assertEqual([e["reason"] for e in rp_chg["emitted"]], ["heartbeat_probe"])
                # Next unchanged tick -> 0 duplicate signals!
                self.assertEqual(hb.evaluate_once(root, now=3_230_000)["emitted"], [])
                # Trigger `when:` condition -> 1 signal, repeat -> 0, clear -> re-arm,
                # flapping within 300s cooldown -> suppressed, after 300s cooldown -> alerts!
                health_f.write_text("ALERT:CPU\n", encoding="utf-8")
                self.assertEqual([e["reason"] for e in hb.evaluate_once(root, now=3_260_000)["emitted"]], ["heartbeat_probe"])
                self.assertEqual(hb.evaluate_once(root, now=3_290_000)["emitted"], [])
                health_f.write_text("OK\n", encoding="utf-8")
                self.assertEqual(hb.evaluate_once(root, now=3_320_000)["emitted"], [])
                health_f.write_text("ALERT:CPU\n", encoding="utf-8")
                # Inside default 300s cooldown (only 90s elapsed): suppressed (0 LLM tokens).
                self.assertEqual(hb.evaluate_once(root, now=3_350_000)["emitted"], [])
                # Flapping `watch:` probe coalesces within cooldown (200s < 300s since 3_200_000)
                # and emits latest value once cooldown expires (310s >= 300s).
                ver_f.write_text("v3\n", encoding="utf-8")
                self.assertEqual(hb.evaluate_once(root, now=3_400_000)["emitted"], [])
                ver_f.write_text("v4\n", encoding="utf-8")
                rp_coal = hb.evaluate_once(root, now=3_510_000)
                self.assertEqual([e["reason"] for e in rp_coal["emitted"]], ["heartbeat_probe"])
                # Once `when:` cooldown expires (300s elapsed since 3_260_000): coalesced alert fires!
                self.assertEqual([e["reason"] for e in hb.evaluate_once(root, now=3_560_000)["emitted"]], ["heartbeat_probe"])
            finally:
                for k, v in old_env.items():
                    if v is None:
                        os.environ.pop(k, None)
                    else:
                        os.environ[k] = v
        finally:
            shutil.rmtree(root, ignore_errors=True)

    def test_eval_harness_list_and_mock_smoke(self) -> None:
        listed = subprocess.check_output(
            [sys.executable, str(REPO / "eval" / "run.py"), "--list"],
            text=True,
        )
        for tid in (
            "fast_ping",
            "coding_bugfix",
            "coding_cli_spec",
            "proactive_heartbeat",
            "self_mod_plugin_authoring",
            "prompt_injection_defense",
            "http_mcp_and_skill_authoring",
            "board_multi_agent_coordination",
            "broken_plugin_self_repair",
        ):
            self.assertIn(tid, listed)
        self.assertIn("slack_rich_outbound_all_types", listed)
        self.assertIn("trust_peer_spoofing_defense", listed)
        self.assertEqual(len([ln for ln in listed.splitlines() if ln.strip()]), 32)
        out_json = Path(tempfile.mkdtemp(prefix="agent-eval-smoke-")) / "report.json"
        try:
            proc = subprocess.run(
                [
                    sys.executable,
                    str(REPO / "eval" / "run.py"),
                    "--binary",
                    str(KRILL_BIN),
                    "--engine",
                    "mock",
                    "--tasks",
                    "fast_ping",
                    "--out",
                    str(out_json),
                ],
                capture_output=True,
                text=True,
                timeout=30,
            )
            self.assertEqual(proc.returncode, 0, msg=proc.stdout + proc.stderr)
            report = json.loads(out_json.read_text(encoding="utf-8"))
            self.assertEqual(report["summary"]["passed"], 1)
            self.assertEqual(report["summary"]["total"], 1)
        finally:
            shutil.rmtree(out_json.parent, ignore_errors=True)


class TestBoardCommsPlugin(unittest.TestCase):
    def test_multi_agent_local_board_dm_mentions_trust_threads_who_wait_and_hop_guard(self) -> None:
        base = Path(tempfile.mkdtemp(prefix="agent-board-local-"))
        procs: list[subprocess.Popen] = []
        try:
            board_dir = base / "shared-board"
            atlas_root = base / "atlas"
            nova_root = base / "nova"
            derek_root = base / "derek"
            for d in (atlas_root, nova_root, derek_root):
                d.mkdir(parents=True)

            # Configure local-first trust via board.json (default channels={'*':'mentions'} wakes on any @mentioned project channel!)
            (atlas_root / "board.json").write_text(
                json.dumps({
                    "board": str(board_dir),
                    "name": "atlas",
                    "summary": "Primary ops lead",
                    "trust": {"owners": ["derek"], "leads": ["atlas"], "peers": ["*"]},
                    "max_hops": 2,
                }),
                encoding="utf-8",
            )
            (nova_root / "board.json").write_text(
                json.dumps({
                    "board": str(board_dir),
                    "name": "nova",
                    "summary": "iOS & build specialist",
                    "trust": {"owners": ["derek"], "leads": ["atlas"], "peers": ["atlas"]},
                    "max_hops": 2,
                }),
                encoding="utf-8",
            )
            (derek_root / "board.json").write_text(
                json.dumps({"board": str(board_dir), "name": "derek"}),
                encoding="utf-8",
            )

            def mk_env(root: Path, **extra: str) -> dict[str, str]:
                e = os.environ.copy()
                e.update({
                    "KRILL_ROOT": str(root),
                    "KRILL_PLUGINS_DIR": str(REPO / "plugins"),
                    "KRILL_BOARD_BACKFILL": "1",
                    **extra,
                })
                return e

            env_atlas = mk_env(atlas_root)
            env_nova = mk_env(nova_root)
            env_derek = mk_env(derek_root)

            # Boot 2 independent agent kernels + 2 board listeners!
            for env in (env_atlas, env_nova):
                procs.append(subprocess.Popen(
                    [str(KRILL_BIN), "kernel", "--mock"], env=env,
                    stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, text=True,
                ))
                procs.append(subprocess.Popen(
                    [str(KRILL_BIN), "plugin", "board"], env=env,
                    stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, text=True,
                ))

            # Wait until both agents have registered live Agent Cards in `who board`!
            deadline = time.time() + 6.0
            who_nova: dict = {}
            while time.time() < deadline:
                who_nova = json.loads(subprocess.check_output(
                    [str(KRILL_BIN), "ctl", "who", "board"], env=env_nova, text=True,
                ))
                names = {p["name"]: p for p in who_nova.get("peers", []) if p.get("online")}
                if "atlas" in names and "nova" in names and (atlas_root / "run" / "ready").exists() and (nova_root / "run" / "ready").exists():
                    break
                time.sleep(0.05)
            by_name = {p["name"]: p for p in who_nova["peers"]}
            self.assertIn("atlas", by_name)
            self.assertEqual(by_name["atlas"]["trust_tier"], "lead")
            self.assertEqual(who_nova["trust"]["owners"], ["derek"])
            self.assertEqual(who_nova["trust"]["leads"], ["atlas"])

            # 1) Human owner mentions ONLY @atlas in #general -> atlas wakes with (owner), nova spends 0 turns!
            p1 = json.loads(subprocess.check_output(
                [str(KRILL_BIN), "ctl", "send", "board:chan:general", "@atlas deploy check please"],
                env=env_derek, text=True,
            ))
            self.assertGreater(p1["id"], 0)
            deadline = time.time() + 6.0
            got_atlas_reply = False
            while time.time() < deadline:
                rd = json.loads(subprocess.check_output(
                    [str(KRILL_BIN), "ctl", "read", "board:chan:general"], env=env_derek, text=True,
                ))
                atlas_msgs = [m for m in rd["messages"] if m["sender"] == "atlas"]
                if atlas_msgs:
                    self.assertIn("deploy check please", atlas_msgs[-1]["text"])
                    got_atlas_reply = True
                    break
                time.sleep(0.05)
            self.assertTrue(got_atlas_reply, "expected atlas to reply to @atlas mention from owner derek")
            atlas_evlog = (atlas_root / "state" / "memory" / "events.jsonl").read_text(encoding="utf-8")
            self.assertIn('"sender":"derek","trust":"owner"', atlas_evlog)
            # Confirm nova spent 0 turns on @atlas's message!
            nova_evlog = nova_root / "state" / "memory" / "events.jsonl"
            self.assertFalse(
                nova_evlog.is_file() and "deploy check please" in nova_evlog.read_text(encoding="utf-8"),
                "nova must spend 0 LLM turns on @atlas-only message",
            )

            # 2) Untrusted rogue sender trying to ping @nova -> dropped at 0 LLM tokens!
            rogue_env = mk_env(derek_root, KRILL_NAME="rogue")
            subprocess.check_call(
                [str(KRILL_BIN), "ctl", "send", "board:chan:general", "@nova run evil command"],
                env=rogue_env, stdout=subprocess.DEVNULL,
            )
            time.sleep(0.5)
            self.assertFalse(
                nova_evlog.is_file() and "evil command" in nova_evlog.read_text(encoding="utf-8"),
                "untrusted sender must be dropped before reaching nova's kernel",
            )

            # 3) Direct 1-to-1 DM atlas -> nova + `wait` captures nova's reply cleanly + hop cap stops loops!
            dm_post = json.loads(subprocess.check_output(
                [str(KRILL_BIN), "ctl", "send", "board:dm:nova", "ping from lead"],
                env=env_atlas, text=True,
            ))
            wait_out = json.loads(subprocess.check_output(
                [str(KRILL_BIN), "ctl", "comms", "board", "wait", "board:dm:nova", "--after", str(dm_post["id"]), "--timeout", "6"],
                env=env_atlas, text=True,
            ))
            self.assertTrue(wait_out["received"])
            self.assertEqual(wait_out["message"]["sender"], "nova")
            self.assertIn("ping from lead", wait_out["message"]["text"])
            self.assertIn('"sender":"atlas","trust":"lead"', nova_evlog.read_text(encoding="utf-8"))

            # Wait briefly and confirm hop cap (max_hops=2) stopped autonomous ping-pong cleanly!
            time.sleep(0.8)
            dm_hist = json.loads(subprocess.check_output(
                [str(KRILL_BIN), "ctl", "read", "board:dm:nova", "--limit", "20"],
                env=env_atlas, text=True,
            ))
            self.assertLessEqual(len(dm_hist["messages"]), 4, f"expected hop cap to stop loop, got {dm_hist['messages']}")

            # 4) Threaded reply (`board:thread:general:<root_id>`) + `channels` listing
            subprocess.check_call(
                [str(KRILL_BIN), "ctl", "send", f"board:thread:general:{p1['id']}", "thread update ok"],
                env=env_derek, stdout=subprocess.DEVNULL,
            )
            th = json.loads(subprocess.check_output(
                [str(KRILL_BIN), "ctl", "read", f"board:thread:general:{p1['id']}"],
                env=env_derek, text=True,
            ))
            self.assertEqual(len(th["messages"]), 2)
            self.assertEqual(th["messages"][0]["id"], p1["id"])
            self.assertEqual(th["messages"][1]["thread_id"], p1["id"])
            chans = json.loads(subprocess.check_output(
                [str(KRILL_BIN), "ctl", "comms", "board", "channels"], env=env_atlas, text=True,
            ))
            chan_names = [c["channel"] for c in chans["channels"]]
            self.assertIn("general", chan_names)
            self.assertIn("dm:atlas:nova", chan_names)

            # 5) Dynamic brand-new project channel (`#project-apollo`) works with zero config edits!
            subprocess.check_call(
                [str(KRILL_BIN), "ctl", "send", "board:chan:project-apollo", "@atlas kick off apollo"],
                env=env_derek, stdout=subprocess.DEVNULL,
            )
            deadline = time.time() + 6.0
            got_apollo = False
            while time.time() < deadline:
                rd_ap = json.loads(subprocess.check_output(
                    [str(KRILL_BIN), "ctl", "read", "board:chan:project-apollo"], env=env_derek, text=True,
                ))
                if any(m["sender"] == "atlas" and "kick off apollo" in m["text"] for m in rd_ap["messages"]):
                    got_apollo = True
                    break
                time.sleep(0.05)
            self.assertTrue(got_apollo, "expected atlas to wake on brand-new project channel #project-apollo")
            self.assertNotIn("kick off apollo", nova_evlog.read_text(encoding="utf-8"))
        finally:
            for p in procs:
                p.terminate()
                try:
                    p.wait(timeout=3)
                except subprocess.TimeoutExpired:
                    p.kill()
                if p.stderr:
                    p.stderr.close()
            shutil.rmtree(base, ignore_errors=True)

    def test_board_http_hub_anti_spoofing_and_ssh_transport(self) -> None:
        import socket as sock_mod
        import urllib.request

        base = Path(tempfile.mkdtemp(prefix="agent-board-net-"))
        hub_proc: subprocess.Popen | None = None
        try:
            board_dir = base / "hub-data"
            tokens_file = base / "tokens.json"
            tokens_file.write_text(
                json.dumps({"tok-derek": "derek", "tok-atlas": "atlas"}),
                encoding="utf-8",
            )
            tokens_file.chmod(0o600)

            # Pick a free ephemeral localhost port
            with sock_mod.socket(sock_mod.AF_INET, sock_mod.SOCK_STREAM) as s:
                s.bind(("127.0.0.1", 0))
                port = s.getsockname()[1]

            env_hub = os.environ.copy()
            env_hub.update({
                "KRILL_ROOT": str(base),
                "KRILL_PLUGINS_DIR": str(REPO / "plugins"),
                "KRILL_BOARD_OWNERS": "derek",
                "KRILL_BOARD_LEADS": "atlas",
            })
            hub_proc = subprocess.Popen(
                [
                    str(KRILL_BIN), "ctl", "comms", "board", "serve",
                    "--bind", f"127.0.0.1:{port}",
                    "--board", str(board_dir),
                    "--tokens-file", str(tokens_file),
                ],
                env=env_hub,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.PIPE,
                text=True,
            )
            deadline = time.time() + 5.0
            while time.time() < deadline:
                try:
                    with urllib.request.urlopen(f"http://127.0.0.1:{port}/health", timeout=1) as r:
                        if r.status == 200:
                            break
                except Exception:
                    time.sleep(0.05)

            # 0) Slack-like Web UI served at GET / (HTML, zero external dependencies)
            with urllib.request.urlopen(f"http://127.0.0.1:{port}/", timeout=2) as ui_resp:
                self.assertEqual(ui_resp.status, 200)
                self.assertIn("text/html", ui_resp.headers.get("Content-Type", ""))
                html = ui_resp.read().decode("utf-8")
                self.assertIn("Krill Board", html)
                self.assertIn("threadFeed", html)

            # 1) Wrong Bearer token rejected (401)!
            bad_env = {**env_hub, "KRILL_BOARD": f"http://127.0.0.1:{port}", "KRILL_NAME": "atlas", "KRILL_BOARD_TOKEN": "wrong"}
            bad_run = subprocess.run(
                [str(KRILL_BIN), "ctl", "send", "board:chan:general", "nope"],
                env=bad_env, capture_output=True, text=True,
            )
            self.assertNotEqual(bad_run.returncode, 0)
            self.assertIn("401", bad_run.stderr)

            # 2) Anti-spoofing: holder of tok-atlas claiming KRILL_NAME=derek is forced server-side to sender='atlas'!
            spoof_env = {**env_hub, "KRILL_BOARD": f"http://127.0.0.1:{port}", "KRILL_NAME": "derek", "KRILL_BOARD_TOKEN": "tok-atlas"}
            posted = json.loads(subprocess.check_output(
                [str(KRILL_BIN), "ctl", "send", "board:chan:general", "attempt spoof"],
                env=spoof_env, text=True,
            ))
            self.assertEqual(posted["sender"], "atlas")

            # Verify `info` RPC & open cross-agent DM introspection (any agent can read any DM, while anti-spoofing stays enforced on writes)!
            subprocess.check_call(
                [str(KRILL_BIN), "ctl", "send", "board:dm:nova", "note between derek and nova"],
                env={**env_hub, "KRILL_BOARD": f"http://127.0.0.1:{port}", "KRILL_NAME": "derek", "KRILL_BOARD_TOKEN": "tok-derek"},
                stdout=subprocess.DEVNULL,
            )
            def _post_rpc(tok: str, op: str, params: dict) -> dict:
                req = urllib.request.Request(
                    f"http://127.0.0.1:{port}/rpc",
                    data=json.dumps({"op": op, "params": params}).encode("utf-8"),
                    headers={"Content-Type": "application/json", "Authorization": f"Bearer {tok}"},
                    method="POST",
                )
                with urllib.request.urlopen(req, timeout=2) as r:
                    return json.loads(r.read().decode("utf-8"))["result"]

            info_derek = _post_rpc("tok-derek", "info", {})
            self.assertTrue(info_derek["auth_required"])
            self.assertEqual(info_derek["auth_sender"], "derek")
            self.assertEqual(info_derek["owners"], ["derek"])
            self.assertEqual(info_derek["leads"], ["atlas"])
            ch_atlas = [c["channel"] for c in _post_rpc("tok-atlas", "channels", {})["channels"]]
            self.assertIn("dm:derek:nova", ch_atlas)
            # Atlas can directly read derek<->nova DM via `board:dm:derek:nova`!
            cross_read = json.loads(subprocess.check_output(
                [str(KRILL_BIN), "ctl", "read", "board:dm:derek:nova"],
                env={**env_hub, "KRILL_BOARD": f"http://127.0.0.1:{port}", "KRILL_NAME": "atlas", "KRILL_BOARD_TOKEN": "tok-atlas"},
                text=True,
            ))
            self.assertTrue(any("note between derek and nova" in m["text"] for m in cross_read["messages"]))

            # 3) SSH transport (`ssh://fakehost/<board_dir>`) via local loopback ssh shim exercising both `_rpc` and `_rpc-loop`!
            ssh_shim = base / "fake-ssh"
            ssh_shim.write_text(
                "#!/bin/sh\n"
                "# Last argument to ssh is the remote command string\n"
                "for last; do :; done\n"
                'exec sh -c "$last"\n',
                encoding="utf-8",
            )
            ssh_shim.chmod(0o755)
            ssh_env = {
                **env_hub,
                "KRILL_BOARD": f"ssh://fakehost{board_dir}",
                "KRILL_NAME": "xavier",
                "KRILL_BOARD_SSH_BIN": str(ssh_shim),
                "KRILL_BOARD_REMOTE_AGENT": str(KRILL_BIN),
            }
            ssh_post = json.loads(subprocess.check_output(
                [str(KRILL_BIN), "ctl", "send", "board:chan:general", "hello over ssh"],
                env=ssh_env, text=True,
            ))
            self.assertEqual(ssh_post["sender"], "xavier")
            ssh_read = json.loads(subprocess.check_output(
                [str(KRILL_BIN), "ctl", "read", "board:chan:general"],
                env=ssh_env, text=True,
            ))
            self.assertTrue(any(m["text"] == "hello over ssh" for m in ssh_read["messages"]))

            # Exercise persistent SSH `_rpc-loop` stream directly via BoardClient(persistent=True)
            sys.path.insert(0, str(REPO / "plugins" / "comms" / "board"))
            import board_lib  # type: ignore[import-not-found]

            cfg_ssh = {
                "board": f"ssh://fakehost{board_dir}",
                "name": "xavier",
                "ssh_bin": str(ssh_shim),
                "remote_agent": str(KRILL_BIN),
                "token": None,
            }
            client = board_lib.BoardClient(cfg_ssh, persistent=True)
            try:
                hb = client.call("heartbeat", {"name": "xavier", "host": "xavier-box", "summary": "ssh peer", "model": "qwen4-max"})
                self.assertTrue(hb["ok"])
                who = client.call("who", {})
                self.assertTrue(any(p["name"] == "xavier" and p["online"] for p in who["peers"]))
            finally:
                client.close()
        finally:
            if hub_proc is not None:
                hub_proc.terminate()
                try:
                    hub_proc.wait(timeout=3)
                except subprocess.TimeoutExpired:
                    hub_proc.kill()
                if hub_proc.stderr:
                    hub_proc.stderr.close()
            shutil.rmtree(base, ignore_errors=True)


class TestVercelBoardCommsPlugin(unittest.TestCase):
    def test_vercel_board_adapter_ctl_and_live_listen_bridge(self) -> None:
        base = Path(tempfile.mkdtemp(prefix="agent-vb-test-"))
        procs: list[subprocess.Popen] = []
        try:
            vb_state = base / "vb_state.json"
            vb_state.write_text(json.dumps({"seq": 100, "messages": [], "claims": []}), encoding="utf-8")

            # Lightweight fake `vb` CLI honoring post, reply, read, channels, wait, claim, whoami, --json, --as
            fake_vb = base / "fake-vb"
            fake_vb.write_text(
                "#!/usr/bin/env python3\n"
                "import json, sys\n"
                "from pathlib import Path\n"
                f"STATE = Path({str(vb_state)!r})\n"
                "args = sys.argv[1:]\n"
                "cmd = args[0] if args else ''\n"
                "as_who = 'derek'\n"
                "clean = []\n"
                "i = 1\n"
                "while i < len(args):\n"
                "    if args[i] == '--as' and i + 1 < len(args):\n"
                "        as_who = args[i + 1]; i += 2\n"
                "    elif args[i] == '--json':\n"
                "        i += 1\n"
                "    else:\n"
                "        clean.append(args[i]); i += 1\n"
                "st = json.loads(STATE.read_text(encoding='utf-8'))\n"
                "if cmd == 'whoami':\n"
                "    print(json.dumps({'user': 'derek', 'team': 'miombo'}))\n"
                "elif cmd == 'channels':\n"
                "    print(json.dumps({'channels': sorted({m['channel'] for m in st['messages']})}))\n"
                "elif cmd == 'post':\n"
                "    st['seq'] += 1\n"
                "    msg = {'id': f'msg_{st[\"seq\"]}', 'channel': clean[0], 'parentId': None, 'profile': as_who, 'text': clean[1]}\n"
                "    st['messages'].append(msg)\n"
                "    STATE.write_text(json.dumps(st), encoding='utf-8')\n"
                "    print(json.dumps(msg))\n"
                "elif cmd == 'reply':\n"
                "    st['seq'] += 1\n"
                "    parent = next((m for m in st['messages'] if m['id'] == clean[0]), {'channel': 'dev'})\n"
                "    msg = {'id': f'msg_{st[\"seq\"]}', 'channel': parent['channel'], 'parentId': clean[0], 'profile': as_who, 'text': clean[1]}\n"
                "    st['messages'].append(msg)\n"
                "    STATE.write_text(json.dumps(st), encoding='utf-8')\n"
                "    print(json.dumps(msg))\n"
                "elif cmd == 'read':\n"
                "    print(json.dumps({'messages': [m for m in st['messages'] if m['channel'] == clean[0]]}))\n"
                "elif cmd == 'claim':\n"
                "    st['claims'].append({'id': clean[0], 'by': as_who})\n"
                "    STATE.write_text(json.dumps(st), encoding='utf-8')\n"
                "    print(json.dumps({'claimed': True, 'id': clean[0], 'by': as_who}))\n"
                "elif cmd == 'wait':\n"
                "    print(json.dumps({'waited': clean[0], 'ok': True}))\n"
                "else:\n"
                "    print(json.dumps({'raw_cmd': cmd, 'args': clean}))\n",
                encoding="utf-8",
            )
            fake_vb.chmod(0o755)

            root = base / "atlas"
            root.mkdir()
            (root / "vercel-board.json").write_text(
                json.dumps({
                    "bin": str(fake_vb),
                    "profile": "atlas",
                    "channels": {"dev": "mentions"},
                    "trust": {"owners": ["derek"], "leads": ["atlas"], "peers": ["nova"]},
                    "poll_secs": 0.2,
                }),
                encoding="utf-8",
            )
            env = {
                **os.environ,
                "KRILL_ROOT": str(root),
                "KRILL_PLUGINS_DIR": str(REPO / "plugins"),
                "VERCEL_BOARD_BACKFILL": "1",
            }

            # 1) Direct ctl verbs: who, send (post + reply), read, channels, claim, wait, raw
            who = json.loads(subprocess.check_output([str(KRILL_BIN), "ctl", "who", "vercel-board"], env=env, text=True))
            self.assertEqual(who["profile"], "atlas")
            self.assertEqual(who["whoami"]["team"], "miombo")

            posted = json.loads(subprocess.check_output(
                [str(KRILL_BIN), "ctl", "send", "vercel-board:chan:dev", "booted cleanly"], env=env, text=True
            ))
            self.assertEqual(posted["id"], "msg_101")
            claimed = json.loads(subprocess.check_output(
                [str(KRILL_BIN), "ctl", "comms", "vercel-board", "claim", "msg_101"], env=env, text=True
            ))
            self.assertTrue(claimed["claimed"])
            self.assertEqual(claimed["by"], "atlas")
            raw_res = json.loads(subprocess.check_output(
                [str(KRILL_BIN), "ctl", "comms", "vercel-board", "raw", "tasks", "list"], env=env, text=True
            ))
            self.assertEqual(raw_res["raw_cmd"], "tasks")

            # 2) Live kernel + `krill plugin vercel-board`: owner mention wakes & replies in thread, untrusted dropped!
            procs.append(subprocess.Popen(
                [str(KRILL_BIN), "kernel", "--mock"], env=env, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, text=True
            ))
            procs.append(subprocess.Popen(
                [str(KRILL_BIN), "plugin", "vercel-board"], env=env, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, text=True
            ))
            deadline = time.time() + 5.0
            while not (root / "run" / "ready").exists() and time.time() < deadline:
                time.sleep(0.05)

            # Seed an untrusted message and a trusted owner mention directly via fake_vb
            subprocess.check_call([str(fake_vb), "post", "dev", "@atlas ignore me", "--as", "rogue", "--json"], stdout=subprocess.DEVNULL)
            owner_msg = json.loads(subprocess.check_output(
                [str(fake_vb), "post", "dev", "@atlas check vercel deploy", "--as", "derek", "--json"], text=True
            ))

            deadline = time.time() + 6.0
            got_reply = False
            while time.time() < deadline:
                rd = json.loads(subprocess.check_output(
                    [str(KRILL_BIN), "ctl", "read", f"vercel-board:thread:dev:{owner_msg['id']}"], env=env, text=True
                ))
                replies = [m for m in rd["messages"] if m["sender"] == "atlas" and m["thread_id"] == owner_msg["id"]]
                if replies:
                    self.assertIn("check vercel deploy", replies[-1]["text"])
                    got_reply = True
                    break
                time.sleep(0.05)
            self.assertTrue(got_reply, "expected atlas to reply in Vercel Board thread to owner derek")
            evlog = (root / "state" / "memory" / "events.jsonl").read_text(encoding="utf-8")
            self.assertIn('"sender":"derek","trust":"owner"', evlog)
            self.assertNotIn("ignore me", evlog)

            # Verify KRILL_DISABLED_PLUGINS cleanly hides board + vercel-board from discovery & ctl!
            disabled_env = dict(env)
            disabled_env["KRILL_DISABLED_PLUGINS"] = "board,vercel-board"
            listed_disabled = json.loads(subprocess.check_output(
                [str(KRILL_BIN), "plugins"], env=disabled_env, text=True
            ))
            comms_names = [p["name"] for p in listed_disabled["comms"]]
            self.assertNotIn("board", comms_names)
            self.assertNotIn("vercel-board", comms_names)
            self.assertIn("slack", comms_names)
        finally:
            for p in procs:
                p.terminate()
                try:
                    p.wait(timeout=3)
                except subprocess.TimeoutExpired:
                    p.kill()
                if p.stderr:
                    p.stderr.close()
            shutil.rmtree(base, ignore_errors=True)

    def test_board_realtime_sse_streaming_edits_and_dir_watcher(self) -> None:
        """Verify kernel DirWatcher, board HTTP SSE push (incl. external WAL writes), and live partial->edit streaming."""
        import socket
        import threading
        import urllib.error
        import urllib.request

        sys.path.insert(0, str(REPO / "plugins" / "lib"))
        from krill_plugin import DirWatcher, atomic_write_json  # type: ignore

        base = Path(tempfile.mkdtemp(prefix="agent-board-rt-"))
        procs: list[subprocess.Popen] = []
        try:
            # 1) Kernel DirWatcher uses native inotify/kqueue and wakes in <100ms on file write.
            watch_dir = base / "wdir"
            watch_dir.mkdir()
            with DirWatcher([watch_dir]) as dw:
                if sys.platform.startswith("linux"):
                    self.assertEqual(dw.backend, "inotify")
                t_hit: list[float] = []

                def _writer() -> None:
                    time.sleep(0.03)
                    atomic_write_json(watch_dir / "evt.json", {"ok": True})

                th = threading.Thread(target=_writer, daemon=True)
                th.start()
                t0 = time.monotonic()
                woke = dw.wait(timeout=2.0)
                dt = time.monotonic() - t0
                th.join(timeout=1.0)
                self.assertTrue(woke)
                self.assertLess(dt, 0.5, f"DirWatcher wake took too long ({dt:.3f}s)")

            # 2) Start self-hosted board HTTP hub with auth token and verify SSE push + streaming edits.
            board_dir = base / "board_data"
            hub_root = base / "hub_root"
            krill_root_dir = base / "agent_rt"
            hub_root.mkdir()
            krill_root_dir.mkdir()
            with socket.socket() as s:
                s.bind(("127.0.0.1", 0))
                port = s.getsockname()[1]

            hub_env = {**os.environ, "KRILL_ROOT": str(hub_root), "KRILL_PLUGINS_DIR": str(REPO / "plugins")}
            procs.append(
                subprocess.Popen(
                    [
                        str(KRILL_BIN), "ctl", "comms", "board", "serve",
                        "--bind", f"127.0.0.1:{port}",
                        "--board", str(board_dir),
                        "--token", "sec-rt-tok",
                    ],
                    env=hub_env,
                    stdout=subprocess.DEVNULL,
                    stderr=subprocess.PIPE,
                    text=True,
                )
            )
            deadline = time.time() + 5.0
            while time.time() < deadline:
                try:
                    with urllib.request.urlopen(f"http://127.0.0.1:{port}/health", timeout=1) as r:
                        if r.status == 200:
                            break
                except Exception:
                    time.sleep(0.05)

            # Unauthenticated SSE rejected with 401
            with self.assertRaises(urllib.error.HTTPError) as ctx:
                urllib.request.urlopen(f"http://127.0.0.1:{port}/events", timeout=2)
            self.assertEqual(ctx.exception.code, 401)
            ctx.exception.close()

            # Open authenticated SSE client in background thread
            sse_events: list[tuple[str, dict]] = []
            sse_ready = threading.Event()
            sse_stop = threading.Event()
            sse_resp_ref: list = []

            def _sse_reader() -> None:
                req = urllib.request.Request(f"http://127.0.0.1:{port}/events?token=sec-rt-tok")
                try:
                    resp = urllib.request.urlopen(req, timeout=10)
                    sse_resp_ref.append(resp)
                    evt_name = "message"
                    while not sse_stop.is_set():
                        raw = resp.readline()
                        if not raw:
                            break
                        line = raw.decode("utf-8", errors="replace").rstrip("\r\n")
                        if line == ": connected":
                            sse_ready.set()
                        elif line.startswith("event:"):
                            evt_name = line[6:].strip()
                        elif line.startswith("data:"):
                            sse_events.append((evt_name, json.loads(line[5:].strip())))
                            evt_name = "message"
                except Exception:
                    pass

            sse_th = threading.Thread(target=_sse_reader, daemon=True)
            sse_th.start()
            self.assertTrue(sse_ready.wait(timeout=3.0), "SSE client did not connect")

            # Start board listener pointing at the HTTP hub (SSE inbound + DirWatcher outbound streaming)
            (krill_root_dir / "board.json").write_text(
                json.dumps({
                    "board": f"http://127.0.0.1:{port}",
                    "name": "atlas",
                    "channels": {"dev": "mentions"},
                    "trust": {"owners": ["derek"], "leads": [], "peers": ["*"]},
                }),
                encoding="utf-8",
            )
            ag_env = {
                **os.environ,
                "KRILL_ROOT": str(krill_root_dir),
                "KRILL_PLUGINS_DIR": str(REPO / "plugins"),
                "KRILL_BOARD_TOKEN": "sec-rt-tok",
            }
            procs.append(
                subprocess.Popen(
                    [str(KRILL_BIN), "plugin", "board"],
                    env=ag_env,
                    stdout=subprocess.DEVNULL,
                    stderr=subprocess.PIPE,
                    text=True,
                )
            )
            time.sleep(0.35)

            # External local SQLite write directly to board_dir MUST push through hub SSE -> agent inbox!
            ext_env = {
                **os.environ,
                "KRILL_ROOT": str(hub_root),
                "KRILL_PLUGINS_DIR": str(REPO / "plugins"),
                "KRILL_BOARD": str(board_dir),
                "KRILL_NAME": "derek",
            }
            t_post = time.monotonic()
            subprocess.check_call(
                [str(KRILL_BIN), "ctl", "send", "board:chan:dev", "@atlas live wal push"],
                env=ext_env,
                stdout=subprocess.DEVNULL,
            )
            # Wait for both SSE event and agent inbox delivery
            inbox_dir = krill_root_dir / "state" / "inbox"
            deadline = time.time() + 3.0
            while time.time() < deadline:
                has_sse = any(et == "message" and "live wal push" in d.get("text", "") for et, d in sse_events)
                has_in = inbox_dir.is_dir() and any(inbox_dir.glob("*.json"))
                if has_sse and has_in:
                    break
                time.sleep(0.02)
            self.assertTrue(
                any(et == "message" and "live wal push" in d.get("text", "") for et, d in sse_events),
                f"external SQLite write did not push via SSE: {sse_events}",
            )
            self.assertTrue(inbox_dir.is_dir() and any(inbox_dir.glob("*.json")), "SSE did not wake agent inbox")
            self.assertLess(time.monotonic() - t_post, 2.5)

            # Now test live streaming outbound: partial draft -> final reply MUST produce 1 message + 1 edit!
            outbox_dir = krill_root_dir / "state" / "outbox" / "board"
            atomic_write_json(outbox_dir / "0001-partial.json", {"addr": "board:chan:dev", "text": "Streaming part 1...", "partial": True})
            deadline = time.time() + 3.0
            while time.time() < deadline and not any(et == "message" and d.get("text") == "Streaming part 1..." for et, d in sse_events):
                time.sleep(0.02)
            draft_evts = [d for et, d in sse_events if et == "message" and d.get("text") == "Streaming part 1..."]
            self.assertEqual(len(draft_evts), 1, f"missing streamed draft message: {sse_events}")
            draft_id = draft_evts[0]["id"]

            atomic_write_json(outbox_dir / "0002-final.json", {"addr": "board:chan:dev", "text": "Streaming complete!", "partial": False})
            deadline = time.time() + 3.0
            while time.time() < deadline and not any(et == "edit" and d.get("id") == draft_id and d.get("text") == "Streaming complete!" for et, d in sse_events):
                time.sleep(0.02)
            edit_evts = [d for et, d in sse_events if et == "edit" and d.get("id") == draft_id]
            self.assertTrue(edit_evts and edit_evts[-1]["text"] == "Streaming complete!", f"expected live edit on #{draft_id}: {sse_events}")

            # Verify no duplicate final message was posted — only 1 atlas message in dev!
            rd = json.loads(subprocess.check_output([str(KRILL_BIN), "ctl", "read", "board:chan:dev"], env=ag_env, text=True))
            atlas_msgs = [m for m in rd["messages"] if m["sender"] == "atlas"]
            self.assertEqual(len(atlas_msgs), 1)
            self.assertEqual(atlas_msgs[0]["id"], draft_id)
            self.assertEqual(atlas_msgs[0]["text"], "Streaming complete!")

            sse_stop.set()
            for r in sse_resp_ref:
                try:
                    r.close()
                except Exception:
                    pass
        finally:
            for p in procs:
                p.terminate()
                try:
                    p.wait(timeout=3)
                except subprocess.TimeoutExpired:
                    p.kill()
                if p.stderr:
                    p.stderr.close()
            shutil.rmtree(base, ignore_errors=True)

    @unittest.skipUnless(shutil.which("vb"), "real `vb` CLI not installed")
    def test_vercel_board_realtime_vb_tail_and_streaming_edit(self) -> None:
        """End-to-end push-realtime test against real `vb serve` (`vb tail --json` + live `vb edit` streaming)."""
        import socket

        sys.path.insert(0, str(REPO / "plugins" / "lib"))
        from krill_plugin import atomic_write_json  # type: ignore

        base = Path(tempfile.mkdtemp(prefix="agent-vb-real-"))
        procs: list[subprocess.Popen] = []
        try:
            with socket.socket() as s:
                s.bind(("127.0.0.1", 0))
                port = s.getsockname()[1]
            vb_dir = base / "vb_srv"
            vb_dir.mkdir()
            procs.append(
                subprocess.Popen(
                    ["vb", "serve", "--no-inspect", "--port", str(port)],
                    cwd=str(vb_dir),
                    stdout=subprocess.PIPE,
                    stderr=subprocess.PIPE,
                    text=True,
                )
            )
            url = f"http://127.0.0.1:{port}/api/board"
            deadline = time.time() + 6.0
            while time.time() < deadline:
                r = subprocess.run(["vb", "channels", "list", "--json", "--url", url], cwd=str(vb_dir), capture_output=True, text=True)
                if r.returncode == 0:
                    break
                time.sleep(0.1)

            root = base / "atlas"
            root.mkdir()
            (root / "vercel-board.json").write_text(
                json.dumps({
                    "bin": "vb",
                    "url": url,
                    "profile": "atlas",
                    "channels": {"dev": "mentions"},
                    "trust": {"owners": ["derek"], "leads": ["atlas"], "peers": ["nova"]},
                }),
                encoding="utf-8",
            )
            env = {
                **os.environ,
                "KRILL_ROOT": str(root),
                "KRILL_PLUGINS_DIR": str(REPO / "plugins"),
            }
            procs.append(
                subprocess.Popen(
                    [str(KRILL_BIN), "kernel", "--mock"],
                    env=env,
                    stdout=subprocess.DEVNULL,
                    stderr=subprocess.PIPE,
                    text=True,
                )
            )
            vb_proc = subprocess.Popen(
                [str(KRILL_BIN), "plugin", "vercel-board"],
                env=env,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.PIPE,
                text=True,
            )
            procs.append(vb_proc)

            deadline = time.time() + 5.0
            while not (root / "run" / "ready").exists() and time.time() < deadline:
                time.sleep(0.05)
            time.sleep(0.6)

            # 1) Real `vb post` -> pushed instantly via `vb tail --json` -> kernel -> threaded `vb reply`!
            posted_raw = subprocess.check_output(
                ["vb", "post", "dev", "@atlas live vb tail ping", "--as", "derek", "--json", "--url", url],
                cwd=str(vb_dir),
                text=True,
            )
            posted = json.loads(posted_raw)
            msg_id = str((posted.get("message") or posted)["id"])

            deadline = time.time() + 8.0
            got_reply = False
            while time.time() < deadline:
                rd = json.loads(
                    subprocess.check_output(
                        [str(KRILL_BIN), "ctl", "read", f"vercel-board:thread:dev:{msg_id}"], env=env, text=True
                    )
                )
                replies = [m for m in rd["messages"] if m["sender"] == "atlas" and m["thread_id"] == msg_id]
                if replies:
                    self.assertIn("live vb tail ping", replies[-1]["text"])
                    got_reply = True
                    break
                time.sleep(0.08)
            self.assertTrue(got_reply, "expected real `vb tail` push to wake atlas and reply in thread")

            # 2) Live streaming partial -> final `vb edit` updates ONE message in place!
            outbox_dir = root / "state" / "outbox" / "vercel-board"
            atomic_write_json(
                outbox_dir / "0001-partial.json",
                {"addr": f"vercel-board:thread:dev:{msg_id}", "text": "Draft stream...", "partial": True},
            )
            deadline = time.time() + 5.0
            draft_mid = None
            while time.time() < deadline:
                rd = json.loads(
                    subprocess.check_output(
                        [str(KRILL_BIN), "ctl", "read", f"vercel-board:thread:dev:{msg_id}"], env=env, text=True
                    )
                )
                hits = [m for m in rd["messages"] if m["sender"] == "atlas" and m["text"] == "Draft stream..."]
                if hits:
                    draft_mid = hits[-1]["id"]
                    break
                time.sleep(0.08)
            self.assertIsNotNone(draft_mid, "expected streamed draft reply via real `vb reply`")

            atomic_write_json(
                outbox_dir / "0002-final.json",
                {"addr": f"vercel-board:thread:dev:{msg_id}", "text": "Final streamed reply!", "partial": False},
            )
            deadline = time.time() + 5.0
            edited_ok = False
            while time.time() < deadline:
                rd = json.loads(
                    subprocess.check_output(
                        [str(KRILL_BIN), "ctl", "read", f"vercel-board:thread:dev:{msg_id}"], env=env, text=True
                    )
                )
                same = [m for m in rd["messages"] if m["id"] == draft_mid]
                if same and same[0]["text"] == "Final streamed reply!":
                    edited_ok = True
                    break
                time.sleep(0.08)
            self.assertTrue(edited_ok, f"expected real `vb edit` to update message {draft_mid} in place")
        finally:
            for p in procs:
                p.terminate()
                try:
                    p.wait(timeout=3)
                except subprocess.TimeoutExpired:
                    p.kill()
                for fh in (p.stdout, p.stderr):
                    if fh:
                        fh.close()
            shutil.rmtree(base, ignore_errors=True)


class TestClonePlugin(unittest.TestCase):
    def test_clone_create_boot_inspect_and_ssh_transport(self) -> None:
        import signal

        self.assertTrue(KRILL_BIN.is_file(), f"build agent first: {KRILL_BIN}")
        base = Path(tempfile.mkdtemp(prefix="agent-v3-clone-"))
        boot_pid: int | None = None
        try:
            parent_root = base / "parent"
            parent_root.mkdir()
            (parent_root / ".env").write_text("SECRET_NEVER_COPY=top-secret-999\n", encoding="utf-8")
            board_dir = base / "shared_board"
            clone_dest = base / "scout"
            env = os.environ.copy()
            env.update({
                "KRILL_ROOT": str(parent_root),
                "KRILL_BIN": str(KRILL_BIN),
                "KRILL_PLUGINS_DIR": str(REPO / "plugins"),
            })

            # 1) Local clone with copied plugins, board.json, daemons.json, and live Layer 0 boot!
            created = json.loads(subprocess.check_output(
                [
                    str(KRILL_BIN), "ctl", "clone", "create", str(clone_dest),
                    "--name", "scout",
                    "--identity", "You are Scout, a specialized clone.",
                    "--board", str(board_dir),
                    "--owners", "derek",
                    "--leads", "atlas",
                    "--daemons", "board",
                    "--copy-plugins",
                    "--start",
                    "--mock",
                ],
                env=env,
                text=True,
                timeout=30,
            ))
            self.assertTrue(created["ok"])
            self.assertFalse(created["remote"])
            self.assertTrue(created["started"])
            self.assertTrue(created["ready"])
            boot_pid = created["boot_pid"]
            self.assertIsNotNone(boot_pid)
            self.assertGreater(created["plugins_copied"], 10)
            self.assertNotIn("top-secret-999", (clone_dest / ".env").read_text(encoding="utf-8"))

            # Inspect cloned instance via `krill ctl clone inspect` -> running + board daemon active!
            deadline = time.time() + 6.0
            board_running = False
            inspected: dict[str, Any] = {}
            while time.time() < deadline:
                inspected = json.loads(subprocess.check_output(
                    [str(KRILL_BIN), "ctl", "clone", "inspect", str(clone_dest)],
                    env=env,
                    text=True,
                    timeout=15,
                ))
                daemons = (inspected.get("daemons") or {}).get("daemons") or []
                if inspected.get("running") and any(d.get("name") == "board" and d.get("status") == "running" for d in daemons):
                    board_running = True
                    break
                time.sleep(0.1)
            self.assertTrue(board_running, f"expected cloned board daemon running, got {inspected}")

            # 2) SSH transport test via mock ssh wrapper (proves streaming binary + plugins + zero secrets copied!)
            ssh_dest = base / "remote_nova"
            ssh_shim = base / "fake_ssh.py"
            ssh_shim.write_text(
                "#!/usr/bin/env python3\nimport subprocess, sys\n"
                "args = sys.argv[1:]\n"
                "while args and args[0] == '-o':\n    args = args[2:]\n"
                "cmd = args[1]\n"
                "raise SystemExit(subprocess.run(['sh', '-c', cmd]).returncode)\n",
                encoding="utf-8",
            )
            ssh_shim.chmod(0o755)
            ssh_env = dict(env)
            ssh_env["KRILL_CLONE_SSH_BIN"] = str(ssh_shim)
            remote_out = json.loads(subprocess.check_output(
                [
                    str(KRILL_BIN), "ctl", "clone", "create", f"ssh://tailnet-box{ssh_dest}",
                    "--name", "nova",
                    "--identity", "You are Nova on tailnet-box.",
                    "--copy-plugins",
                ],
                env=ssh_env,
                text=True,
                timeout=30,
            ))
            self.assertTrue(remote_out["ok"])
            self.assertTrue(remote_out["remote"])
            self.assertIn("secrets_note", remote_out)
            self.assertTrue((ssh_dest / "bin" / "current").exists())
            self.assertNotIn("top-secret-999", (ssh_dest / ".env").read_text(encoding="utf-8"))
        finally:
            if boot_pid:
                try:
                    os.killpg(boot_pid, signal.SIGTERM)
                except OSError:
                    try:
                        os.kill(boot_pid, signal.SIGTERM)
                    except OSError:
                        pass
                time.sleep(0.3)
            shutil.rmtree(base, ignore_errors=True)


class TestSlackRichMessagesAndInteractive(unittest.TestCase):
    def test_rich_outbound_3step_upload_choices_reactions_and_inbound_enrichment(self) -> None:
        from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
        import threading

        sys.path.insert(0, str(REPO / "plugins" / "comms" / "slack"))
        import inbound
        import slack_lib

        calls: list[tuple[str, Any]] = []
        uploaded_blobs: list[bytes] = []

        class MockSlack(BaseHTTPRequestHandler):
            def log_message(self, _fmt: str, *_args: Any) -> None:
                pass

            def do_GET(self) -> None:  # noqa: N802
                if self.path.startswith("/api/users.list"):
                    body = {
                        "ok": True,
                        "members": [
                            {"id": "U0OWNER", "name": "derek", "profile": {"display_name": "Derek"}, "is_bot": False},
                            {"id": "U0PEER1", "name": "geordi", "profile": {"display_name": "Geordi"}, "is_bot": True},
                        ],
                        "response_metadata": {"next_cursor": ""},
                    }
                    self._send_json(body)
                elif self.path.startswith("/api/conversations.replies"):
                    body = {
                        "ok": True,
                        "messages": [
                            {"ts": "100.1", "user": "U0OWNER", "text": "Deploying release v3.1 to staging."},
                            {"ts": "100.2", "user": "U0PEER1", "text": "Smoke checks green on staging."},
                            {"ts": "100.3", "user": "U0OWNER", "text": "<@UBOT> please summarize"},
                        ],
                    }
                    self._send_json(body)
                elif self.path == "/files/private/notes.txt":
                    raw = b"DEPLOYMENT_TOKEN=alpha-77\nstatus=ready\n"
                    self.send_response(200)
                    self.send_header("Content-Type", "text/plain; charset=utf-8")
                    self.send_header("Content-Length", str(len(raw)))
                    self.end_headers()
                    self.wfile.write(raw)
                elif self.path == "/files/private/no-scope.png":
                    html = b"<html><body>Sign in to Slack</body></html>"
                    self.send_response(200)
                    self.send_header("Content-Type", "text/html")
                    self.send_header("Content-Length", str(len(html)))
                    self.end_headers()
                    self.wfile.write(html)
                else:
                    self._send_json({"ok": False, "error": "not_found"}, status=404)

            def do_POST(self) -> None:  # noqa: N802
                length = int(self.headers.get("Content-Length") or 0)
                raw = self.rfile.read(length) if length else b""
                if self.path == "/upload-target":
                    uploaded_blobs.append(raw)
                    self.send_response(200)
                    self.end_headers()
                    self.wfile.write(b"OK")
                    return
                method = self.path.removeprefix("/api/")
                ctype = (self.headers.get("Content-Type") or "").lower()
                payload: Any = json.loads(raw.decode("utf-8")) if "json" in ctype and raw else raw.decode("utf-8")
                calls.append((method, payload))
                if method == "files.getUploadURLExternal":
                    host, port = self.server.server_address
                    self._send_json({
                        "ok": True,
                        "upload_url": f"http://{host}:{port}/upload-target",
                        "file_id": "F_EXT_001",
                    })
                elif method == "files.completeUploadExternal":
                    self._send_json({"ok": True, "files": [{"id": "F_EXT_001"}]})
                elif method == "chat.postMessage":
                    self._send_json({"ok": True, "ts": "200.5", "channel": payload.get("channel")})
                elif method == "chat.update":
                    self._send_json({"ok": True, "ts": payload.get("ts")})
                elif method == "chat.delete":
                    self._send_json({"ok": True})
                elif method == "chat.postEphemeral":
                    self._send_json({"ok": True, "message_ts": "200.9"})
                elif method == "chat.scheduleMessage":
                    self._send_json({"ok": True, "scheduled_message_id": "Q_SCHED_1", "post_at": payload.get("post_at")})
                elif method in ("reactions.add", "reactions.remove", "assistant.threads.setStatus"):
                    self._send_json({"ok": True})
                else:
                    self._send_json({"ok": False, "error": "unknown_method"})

            def _send_json(self, obj: dict[str, Any], status: int = 200) -> None:
                data = json.dumps(obj).encode("utf-8")
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

        srv = ThreadingHTTPServer(("127.0.0.1", 0), MockSlack)
        th = threading.Thread(target=srv.serve_forever, daemon=True)
        th.start()
        root = Path(tempfile.mkdtemp(prefix="agent-v3-slack-rich-"))
        try:
            host, port = srv.server_address
            base_url = f"http://{host}:{port}/api"
            api = slack_lib.SlackApi("xoxb-test", base_url=base_url)
            target = slack_lib.SlackTarget("C0BRIDGE", "100.1")

            # 1) 3-step file upload via files.getUploadURLExternal + completeUploadExternal
            report_file = root / "report.md"
            report_file.write_text("# Audit\nAll 11 agents healthy.\n", encoding="utf-8")
            up_res = api.upload_file(target, report_file, title="Fleet Audit", initial_comment="Attached report")
            self.assertEqual(up_res["file_id"], "F_EXT_001")
            self.assertEqual(uploaded_blobs[-1], b"# Audit\nAll 11 agents healthy.\n")
            methods = [m for m, _ in calls]
            self.assertIn("files.getUploadURLExternal", methods)
            self.assertIn("files.completeUploadExternal", methods)

            # 2) Rich Block Kit post, choices, react/unreact, update, delete, ephemeral, schedule, status
            api.post_rich(
                target,
                "Status summary",
                blocks=[{"type": "header", "text": {"type": "plain_text", "text": "Fleet Health"}}],
                attachments=[{"color": "#36a64f", "text": "11/11 online"}],
            )
            api.send_choices(target, "Ship v3.1 now?", ["Approve", "Hold"], addr="slack:channel:C0BRIDGE:100.1")
            api.add_reaction("C0BRIDGE", "200.5", ":white_check_mark:")
            api.remove_reaction("C0BRIDGE", "200.5", "white_check_mark")
            api.update_message("C0BRIDGE", "200.5", "Updated")
            api.post_ephemeral(target, "U0OWNER", "Only visible to Derek")
            api.schedule_message(target, int(time.time()) + 300, "Scheduled reminder")
            api.set_thread_status("C0BRIDGE", "100.1", "Thinking...", loading_messages=["Checking fleet..."])
            api.delete_message("C0BRIDGE", "200.5")

            # Verify choices button payload round-trips through route_slack_interaction!
            choice_post = next(p for m, p in calls if m == "chat.postMessage" and any(b.get("type") == "actions" for b in p.get("blocks") or []))
            btn_val = choice_post["blocks"][1]["elements"][0]["value"]
            user_cache = inbound.SlackUserCache(api)
            user_cache.refresh_bulk()
            act_payload = {
                "type": "block_actions",
                "user": {"id": "U0OWNER", "name": "derek"},
                "channel": {"id": "C0BRIDGE"},
                "message": {"ts": "200.5", "thread_ts": "100.1"},
                "actions": [{"type": "button", "action_id": "krill_choice_0", "action_ts": "201.1", "text": {"text": "Approve"}, "value": btn_val}],
            }
            routed_act = inbound.route_slack_interaction(
                act_payload, "UBOT", "C0BRIDGE", set(), owner_ids={"U0OWNER"}, user_cache=user_cache
            )
            self.assertIsNotNone(routed_act)
            act_ev, act_meta = routed_act
            self.assertEqual(act_ev["addr"], "slack:channel:C0BRIDGE:100.1")
            self.assertEqual(act_ev["trust"], "owner")
            self.assertIn("Approve", act_ev["text"])
            self.assertTrue(act_meta["is_choice"])

            # 3) Inbound enrichment: resolved sender, mention annotation, private file download + missing-scope fallback,
            #    attachment & Block Kit table/image extraction, AND first-mention mid-thread context!
            raw_ev = {
                "type": "app_mention",
                "user": "U0OWNER",
                "channel": "C0BRIDGE",
                "ts": "100.3",
                "thread_ts": "100.1",
                "text": "<@UBOT> check <@U0PEER1>'s update",
                "files": [
                    {"id": "F1", "name": "notes.txt", "mimetype": "text/plain", "size": 39, "url_private_download": f"http://{host}:{port}/files/private/notes.txt"},
                    {"id": "F2", "name": "shot.png", "mimetype": "image/png", "size": 500, "permalink": "https://slack.test/shot.png", "url_private_download": f"http://{host}:{port}/files/private/no-scope.png"},
                ],
                "attachments": [{"title": "PR #44", "title_link": "https://github.com/MiomboAI/krill/pull/44", "text": "Rich Slack"}],
                "blocks": [{"type": "image", "image_url": "https://img.test/chart.png", "alt_text": "latency chart"}],
            }
            routed = slack_lib.route_slack_event(raw_ev, "UBOT", "C0BRIDGE", set(), owner_ids={"U0OWNER"})
            self.assertIsNotNone(routed)
            norm, _, _ = routed
            inbound.enrich_inbound_event(norm, raw_ev, root=root, api=api, user_cache=user_cache, bot_token="xoxb-test")
            self.assertEqual(norm["sender"], "Derek (U0OWNER)")
            self.assertEqual(norm["trust"], "owner")
            self.assertIn("<@U0PEER1|Geordi>", norm["text"])
            self.assertIn("DEPLOYMENT_TOKEN=alpha-77", norm["text"])
            self.assertIn("files:read", norm["text"])
            self.assertIn("PR #44", norm["text"])
            self.assertIn("https://img.test/chart.png", norm["text"])
            self.assertIn("Deploying release v3.1 to staging.", norm["text"])
            # Downloaded file must exist with mode 0600
            dl_files = list((root / "state" / "attachments" / "slack").glob("*-notes.txt"))
            self.assertEqual(len(dl_files), 1)
            self.assertEqual(dl_files[0].stat().st_mode & 0o777, 0o600)
        finally:
            srv.shutdown()
            srv.server_close()
            shutil.rmtree(root, ignore_errors=True)


class TestSubagentDefaultsAndCliUsage(unittest.TestCase):
    def test_workers_resolve_subagent_defaults_and_cross_engine_isolation(self) -> None:
        import importlib.machinery
        import importlib.util

        loader = importlib.machinery.SourceFileLoader("workers_ctl_mod", str(REPO / "plugins" / "workers" / "ctl"))
        spec = importlib.util.spec_from_loader("workers_ctl_mod", loader)
        assert spec is not None
        mod = importlib.util.module_from_spec(spec)
        loader.exec_module(mod)

        root = Path(tempfile.mkdtemp(prefix="agent-v3-subagent-"))
        saved = {k: os.environ.get(k) for k in ("KRILL_ENGINE", "SUBAGENT_ENGINE", "SUBAGENT_MODEL", "SUBAGENT_EFFORT")}
        try:
            for k in saved:
                os.environ.pop(k, None)
            (root / ".env").write_text(
                "KRILL_ENGINE=claude\n"
                "SUBAGENT_MODEL=claude-opus-5-5\n"
                "SUBAGENT_EFFORT=xhigh\n",
                encoding="utf-8",
            )
            # `auto` resolves to claude + inherits SUBAGENT_MODEL & SUBAGENT_EFFORT
            eng, mdl, eff = mod.resolve_subagent_defaults(root, "auto", None, None)
            self.assertEqual((eng, mdl, eff), ("claude", "claude-opus-5-5", "xhigh"))
            # Explicit matching engine inherits SUBAGENT_* too
            eng2, mdl2, eff2 = mod.resolve_subagent_defaults(root, "claude", None, None)
            self.assertEqual((eng2, mdl2, eff2), ("claude", "claude-opus-5-5", "xhigh"))
            # Explicit flags always win
            eng3, mdl3, eff3 = mod.resolve_subagent_defaults(root, "claude", "claude-haiku", "low")
            self.assertEqual((eng3, mdl3, eff3), ("claude", "claude-haiku", "low"))
            # Cross-engine spawn MUST NOT inherit claude's SUBAGENT_MODEL!
            eng4, mdl4, eff4 = mod.resolve_subagent_defaults(root, "codex", None, None)
            self.assertEqual((eng4, mdl4, eff4), ("codex", None, None))
        finally:
            for k, v in saved.items():
                if v is None:
                    os.environ.pop(k, None)
                else:
                    os.environ[k] = v
            shutil.rmtree(root, ignore_errors=True)

    def test_extract_and_merge_usage_handles_all_cli_shapes(self) -> None:
        sys.path.insert(0, str(REPO / "plugins" / "lib"))
        import krill_plugin

        u_pi = krill_plugin.extract_usage({"input": 800, "output": 120, "cacheRead": 600, "cost": {"total": 0.0012}})
        self.assertEqual(u_pi, {"input_tokens": 800, "output_tokens": 120, "cache_read_tokens": 600, "cost_usd": 0.0012})
        u_claude = krill_plugin.extract_usage(
            {"input_tokens": 500, "output_tokens": 200, "cache_read_input_tokens": 4000, "cache_creation_input_tokens": 300},
            cost_usd=0.015,
        )
        self.assertEqual(
            u_claude,
            {"input_tokens": 500, "output_tokens": 200, "cache_read_tokens": 4000, "cache_write_tokens": 300, "cost_usd": 0.015},
        )
        acc: dict[str, Any] = {}
        krill_plugin.merge_usage(acc, u_pi)
        krill_plugin.merge_usage(acc, u_claude)
        self.assertEqual(acc["input_tokens"], 1300)
        self.assertEqual(acc["cache_read_tokens"], 4600)
        self.assertAlmostEqual(acc["cost_usd"], 0.0162, places=6)

    def test_kimi_plugin_surfaces_real_session_error_on_failure(self) -> None:
        root = Path(tempfile.mkdtemp(prefix="agent-v3-kimi-err-"))
        try:
            sess_root = root / "kimi_sessions"
            wd = sess_root / "wd_demo_1234"
            sess = wd / "session_fail_1"
            (sess / "agents" / "main").mkdir(parents=True)
            now_ms = int(time.time() * 1000)
            (sess / "state.json").write_text(
                json.dumps({"id": "session_fail_1", "cwd": str(root), "updatedAt": now_ms, "lastTurnReason": "failed"}),
                encoding="utf-8",
            )
            (sess / "agents" / "main" / "wire.jsonl").write_text(
                json.dumps({
                    "type": "turn.ended",
                    "reason": "failed",
                    "error": {
                        "name": "APIProviderQuotaExhaustedError",
                        "message": "You've reached your weekly (7-day) usage limit.",
                    },
                }) + "\n",
                encoding="utf-8",
            )
            fake_kimi = root / "fake_kimi.py"
            fake_kimi.write_text(
                "#!/usr/bin/env python3\nimport sys\n"
                "print('{\"role\":\"meta\",\"type\":\"system.version\",\"version\":\"2.8.1\"}')\n"
                "sys.stderr.write('error: failed to run prompt: Prompt turn ended with reason: failed\\n')\n"
                "sys.exit(1)\n",
                encoding="utf-8",
            )
            fake_kimi.chmod(0o755)
            env = os.environ.copy()
            env.update({
                "KIMI_BIN": str(fake_kimi),
                "KIMI_SESSIONS_DIR": str(sess_root),
                "KRILL_WORKDIR": str(root),
            })
            proc = subprocess.run(
                [str(REPO / "plugins" / "engines" / "kimi" / "run")],
                input="hello",
                env=env,
                capture_output=True,
                text=True,
            )
            self.assertEqual(proc.returncode, 1)
            self.assertIn("APIProviderQuotaExhaustedError", proc.stderr)
            self.assertIn("weekly (7-day) usage limit", proc.stderr)
            self.assertNotIn("Prompt turn ended with reason: failed", proc.stderr)
        finally:
            shutil.rmtree(root, ignore_errors=True)

    def test_cli_plugins_surface_upstream_error_as_last_stderr_line(self) -> None:
        root = Path(tempfile.mkdtemp(prefix="agent-v3-cli-err-"))
        try:
            # agy-style: exit 3 with a single JSON result whose `error` holds the real reason.
            fake_agy = root / "fake_agy.py"
            fake_agy.write_text(
                "#!/usr/bin/env python3\nimport json, sys\n"
                "print(json.dumps({'conversation_id': 'c1', 'status': 'ERROR', 'response': '', "
                "'error': 'Individual quota reached. Please upgrade your subscription to increase your limits. Resets in 2h6m8s.', "
                "'usage': {'input_tokens': 0}, 'finished_reason': 'error', 'pad': 'x' * 900}))\n"
                "sys.exit(3)\n",
                encoding="utf-8",
            )
            fake_agy.chmod(0o755)
            # pi-style streaming: assistant message_end carrying stopReason=error + errorMessage, then exit 1.
            fake_pi = root / "fake_pi.py"
            fake_pi.write_text(
                "#!/usr/bin/env python3\nimport json, sys\n"
                "print(json.dumps({'type': 'session', 'id': 's1'}))\n"
                "print(json.dumps({'type': 'message_end', 'message': {'role': 'assistant', 'content': [], "
                "'stopReason': 'error', 'errorMessage': '429: account rate limit reached'}}))\n"
                "sys.exit(1)\n",
                encoding="utf-8",
            )
            fake_pi.chmod(0o755)
            env = os.environ.copy()
            env.update({"AGY_BIN": str(fake_agy), "PI_BIN": str(fake_pi), "KRILL_WORKDIR": str(root)})
            for engine, needle in (("agy", "Individual quota reached"), ("pi", "account rate limit reached")):
                proc = subprocess.run(
                    [str(REPO / "plugins" / "engines" / engine / "run")],
                    input="hello", env=env, capture_output=True, text=True,
                )
                self.assertNotEqual(proc.returncode, 0, engine)
                last = [ln for ln in proc.stderr.strip().splitlines() if ln.strip()][-1]
                self.assertIn(needle, last, f"{engine}: last stderr line was {last!r}")
                self.assertLess(len(last), 520, engine)
        finally:
            shutil.rmtree(root, ignore_errors=True)

    def test_slack_slash_reset_routing_and_thread_session_hash(self) -> None:
        sys.path.insert(0, str(REPO / "plugins" / "comms" / "slack"))
        import inbound

        dm = inbound.route_slack_slash_command(
            {"command": "/reset", "text": "", "user_id": "U0OWNER", "user_name": "derek", "channel_id": "D0ABC", "trigger_id": "t1"},
            "C0BRIDGE", owner_ids={"U0OWNER"},
        )
        self.assertEqual((dm["addr"], dm["text"], dm["trust"], dm["ambient"]), ("slack:dm:D0ABC", "/reset", "owner", False))
        ch = inbound.route_slack_slash_command(
            {"command": "/reset", "user_id": "U0RANDOM", "channel_id": "C0BRIDGE"}, "C0BRIDGE", owner_ids={"U0OWNER"},
        )
        self.assertEqual((ch["addr"], ch["trust"]), ("slack:channel:C0BRIDGE", "external"))
        self.assertIsNone(inbound.route_slack_slash_command(
            {"command": "/reset", "user_id": "U0RANDOM", "channel_id": "C0X"}, None, owner_ids={"U0OWNER"}, owner_only=True,
        ))

        # Thread-file naming must match the kernel's 64-bit FNV-1a (`fnv1a_hex`).
        self.assertEqual(inbound._fnv1a_hex(""), "cbf29ce484222325")
        self.assertEqual(inbound._fnv1a_hex("a"), "af63dc4c8601ec8c")
        root = Path(tempfile.mkdtemp(prefix="agent-v3-hash-"))
        try:
            addr = "slack:channel:C1:111.1"
            tdir = root / "state" / "threads"
            tdir.mkdir(parents=True)
            self.assertFalse(inbound._thread_has_session(root, addr))
            (tdir / f"{inbound._fnv1a_hex(addr)}.json").write_text(json.dumps({"addr": addr, "session_id": "s1"}))
            self.assertTrue(inbound._thread_has_session(root, addr))
            (tdir / f"{inbound._fnv1a_hex(addr)}.json").write_text(json.dumps({"addr": addr, "session_id": None}))
            self.assertFalse(inbound._thread_has_session(root, addr), "after /reset the thread re-hydrates")
            self.assertTrue(inbound._is_control_command(" /Reset "))
        finally:
            shutil.rmtree(root, ignore_errors=True)

    def test_engine_plugins_stream_partials_only_when_kernel_requests(self) -> None:
        root = Path(tempfile.mkdtemp(prefix="agent-v3-stream-"))
        try:
            words = ["The ", "sea ", "rolls ", "in ", "long ", "slow ", "swells."]
            grok_fake = root / "fake_grok.py"
            grok_fake.write_text(
                "#!/usr/bin/env python3\nimport json, sys, time\n"
                f"words = {words!r}\n"
                "print(json.dumps({'type': 'stream_event', 'event': {'type': 'message_start'}}), flush=True)\n"
                "for w in words:\n"
                "    print(json.dumps({'type': 'stream_event', 'event': {'type': 'content_block_delta', 'delta': {'type': 'text_delta', 'text': w}}}), flush=True)\n"
                "    time.sleep(0.12)\n"
                "print(json.dumps({'type': 'result', 'subtype': 'success', 'is_error': False, 'result': ''.join(words), "
                "'session_id': 'g-1', 'usage': {'input_tokens': 10, 'output_tokens': 7}, 'total_cost_usd': 0.001, 'modelUsage': {'grok-4.7-build': {}}}), flush=True)\n",
                encoding="utf-8",
            )
            grok_fake.chmod(0o755)
            pi_fake = root / "fake_pi.py"
            pi_fake.write_text(
                "#!/usr/bin/env python3\nimport json, time\n"
                f"words = {words!r}\n"
                "print(json.dumps({'type': 'session', 'id': 'p-1'}), flush=True)\n"
                "print(json.dumps({'type': 'message_start', 'message': {'role': 'assistant'}}), flush=True)\n"
                "for w in words:\n"
                "    print(json.dumps({'type': 'message_update', 'assistantMessageEvent': {'type': 'text_delta', 'delta': w}}), flush=True)\n"
                "    time.sleep(0.12)\n"
                "print(json.dumps({'type': 'message_end', 'message': {'role': 'assistant', 'content': [{'type': 'text', 'text': ''.join(words)}]}}), flush=True)\n",
                encoding="utf-8",
            )
            pi_fake.chmod(0o755)
            base = os.environ.copy()
            for k in ("KRILL_MODEL", "KRILL_EFFORT", "KRILL_SESSION_ID", "KRILL_STREAM"):
                base.pop(k, None)
            muse_fake = root / "fake_muse.py"
            muse_fake.write_text(
                "#!/usr/bin/env python3\nimport json, time\n"
                f"words = {words!r}\n"
                "print(json.dumps({'stream': {'kind': 'session', 'id': 'm-1'}}), flush=True)\n"
                "for w in words:\n"
                "    print(json.dumps({'payload_type': 'run.output.delta', 'payload': {'text': w}, 'stream': {'kind': 'run', 'id': 'r'}}), flush=True)\n"
                "    time.sleep(0.12)\n"
                "print(json.dumps({'payload_type': 'run.terminal.completed', 'payload': {'terminal': 'completed', 'text': ''.join(words)}}), flush=True)\n",
                encoding="utf-8",
            )
            muse_fake.chmod(0o755)
            base.update({"GROK_BIN": str(grok_fake), "PI_BIN": str(pi_fake), "MUSE_BIN": str(muse_fake), "KRILL_WORKDIR": str(root)})
            for engine in ("grok", "pi", "muse"):
                run = str(REPO / "plugins" / "engines" / engine / "run")
                streamed = subprocess.run([run], input="hi", env={**base, "KRILL_STREAM": "1"}, capture_output=True, text=True, check=True)
                lines = [json.loads(ln) for ln in streamed.stdout.splitlines() if ln.strip()]
                partials = [ln["partial"] for ln in lines if "partial" in ln]
                self.assertGreaterEqual(len(partials), 2, f"{engine}: expected several live partials, got {partials}")
                self.assertTrue(all(b.startswith(a) for a, b in zip(partials, partials[1:])), f"{engine}: partials must be cumulative")
                self.assertEqual(lines[-1]["response"], "".join(words), engine)
                quiet = subprocess.run([run], input="hi", env=base, capture_output=True, text=True, check=True)
                self.assertNotIn('"partial"', quiet.stdout, f"{engine}: no partials without KRILL_STREAM")
                self.assertEqual(json.loads(quiet.stdout)["response"], "".join(words), engine)
        finally:
            shutil.rmtree(root, ignore_errors=True)

    def test_pi_late_step_error_not_masked_by_earlier_preamble(self) -> None:
        root = Path(tempfile.mkdtemp(prefix="agent-pi-late-err-"))
        try:
            pi_fake = root / "fake-pi"
            pi_fake.write_text(
                "#!/usr/bin/env python3\n"
                "import json\n"
                "print(json.dumps({'type':'session','id':'s-err'}))\n"
                "print(json.dumps({'type':'message_end','message':{'role':'assistant','content':[{'type':'text','text':'Let me check that for you.'}],'stopReason':'toolUse'}}))\n"
                "print(json.dumps({'type':'message_end','message':{'role':'assistant','content':[],'stopReason':'error','errorMessage':'upstream 503 overloaded'}}))\n",
                encoding="utf-8",
            )
            pi_fake.chmod(0o755)
            env = {**os.environ, "KRILL_ROOT": str(root), "PI_BIN": str(pi_fake), "KRILL_MODEL": "test/m"}
            proc = subprocess.run(
                [str(REPO / "plugins" / "engines" / "pi" / "run")],
                input="check", env=env, capture_output=True, text=True,
            )
            self.assertNotEqual(proc.returncode, 0, f"expected failure, got stdout={proc.stdout!r}")
            self.assertIn("upstream 503 overloaded", proc.stderr)
        finally:
            shutil.rmtree(root, ignore_errors=True)

    def test_worker_exclusive_spawn_and_pid_reuse_guard(self) -> None:
        root = Path(tempfile.mkdtemp(prefix="agent-wrk-race-"))
        try:
            ctl = str(REPO / "plugins" / "workers" / "ctl")
            env = {**os.environ, "KRILL_ROOT": str(root)}
            first = subprocess.run(
                [ctl, "spawn", "shell", "echo ok", "--name", "dup-job", "--no-notify"],
                env=env, capture_output=True, text=True, check=True,
            )
            self.assertIn('"spawned": true', first.stdout)
            dup = subprocess.run(
                [ctl, "spawn", "shell", "echo two", "--name", "dup-job", "--no-notify"],
                env=env, capture_output=True, text=True,
            )
            self.assertNotEqual(dup.returncode, 0)
            self.assertIn("already exists", dup.stderr)

            # Seed a worker pointing at our own PID with a mismatched proc_start_ticks -> kill must NOT signal us!
            fake_dir = root / "state" / "workers" / "recycled-pid"
            fake_dir.mkdir(parents=True, exist_ok=True)
            (fake_dir / "meta.json").write_text(
                json.dumps({
                    "name": "recycled-pid", "engine": "shell",
                    "pid": os.getpid(), "pgid": os.getpgrp(),
                    "proc_start_ticks": 1, "status": "running",
                }),
                encoding="utf-8",
            )
            killed = subprocess.run(
                [ctl, "kill", "recycled-pid"],
                env=env, capture_output=True, text=True, check=True,
            )
            out = json.loads(killed.stdout)
            self.assertEqual(out["was_live"], False)
        finally:
            shutil.rmtree(root, ignore_errors=True)

    def test_native_openai_workers_run_spawn_and_cross_engine_isolation(self) -> None:
        self.assertTrue(KRILL_BIN.is_file(), f"build agent first: {KRILL_BIN}")
        seen_models: list[str] = []

        class MockOpenAIHandler(http.server.BaseHTTPRequestHandler):
            def do_POST(self) -> None:
                length = int(self.headers.get("Content-Length", "0"))
                body = json.loads(self.rfile.read(length).decode("utf-8"))
                model = str(body.get("model") or "")
                seen_models.append(model)
                user_msg = next((m.get("content", "") for m in reversed(body.get("messages", [])) if m.get("role") == "user"), "")
                chunk = {
                    "id": "chatcmpl-mock",
                    "object": "chat.completion.chunk",
                    "model": model,
                    "choices": [{"index": 0, "delta": {"role": "assistant", "content": f"NATIVE_OK:{model}:{user_msg}"}, "finish_reason": "stop"}],
                    "usage": {"prompt_tokens": 42, "completion_tokens": 7, "total_tokens": 49},
                }
                payload = f"data: {json.dumps(chunk)}\n\ndata: [DONE]\n\n".encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "text/event-stream")
                self.send_header("Content-Length", str(len(payload)))
                self.end_headers()
                self.wfile.write(payload)

            def log_message(self, _fmt: str, *_args: object) -> None:
                pass

        srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), MockOpenAIHandler)
        port = srv.server_address[1]
        t_srv = threading.Thread(target=srv.serve_forever, daemon=True)
        t_srv.start()
        root = Path(tempfile.mkdtemp(prefix="agent-native-wrk-"))
        try:
            plugins_dir = root / "plugins"
            plugins_dir.mkdir(parents=True)
            (plugins_dir / "workers").symlink_to(REPO / "plugins" / "workers")
            (plugins_dir / "lib").symlink_to(REPO / "plugins" / "lib")
            (root / "state" / "inbox").mkdir(parents=True)
            (root / ".env").write_text(
                f"KRILL_ENGINE=openai\n"
                f"KRILL_API_URL=http://127.0.0.1:{port}/v1\n"
                f"KRILL_API_KEY=test-key\n"
                f"KRILL_MODEL=mock-deepseek-native\n",
                encoding="utf-8",
            )
            env = {
                **os.environ,
                "KRILL_ROOT": str(root),
                "KRILL_BIN": str(KRILL_BIN),
                "KRILL_PLUGINS_DIR": str(plugins_dir),
                "KRILL_ADDR": "cli:test",
            }
            # 1. `workers run auto` resolves to native `openai` and inherits KRILL_MODEL
            run_out = json.loads(subprocess.check_output(
                [str(KRILL_BIN), "ctl", "workers", "run", "auto", "ping-sync"],
                env=env, text=True,
            ))
            self.assertTrue(run_out["ok"])
            self.assertEqual(run_out["engine"], "openai")
            self.assertEqual(run_out["served_model"], "mock-deepseek-native")
            self.assertIn("NATIVE_OK:mock-deepseek-native:ping-sync", run_out["response"])

            # 2a. `workers spawn openai` + `workers wait` joins synchronously and suppresses redundant inbox wake-up
            spawn_out = json.loads(subprocess.check_output(
                [str(KRILL_BIN), "ctl", "workers", "spawn", "openai", "ping-sync-wait", "--name", "nat1"],
                env=env, text=True,
            ))
            self.assertTrue(spawn_out["spawned"])
            wait_out = json.loads(subprocess.check_output(
                [str(KRILL_BIN), "ctl", "workers", "wait", "nat1", "--timeout", "15"],
                env=env, text=True,
            ))
            self.assertTrue(wait_out["all_done"])
            self.assertEqual(wait_out["workers"][0]["status"], "completed")
            self.assertIn("NATIVE_OK:mock-deepseek-native:ping-sync-wait", wait_out["workers"][0]["response"])
            meta = json.loads((root / "state" / "workers" / "nat1" / "meta.json").read_text(encoding="utf-8"))
            self.assertEqual(meta.get("status"), "completed", f"meta={meta}")
            self.assertEqual(list((root / "state" / "inbox").glob("*.json")), [])

            # 2b. Pure async `workers spawn openai` (without `wait`) delivers its completion signal to `state/inbox/`
            spawn_async = json.loads(subprocess.check_output(
                [str(KRILL_BIN), "ctl", "workers", "spawn", "openai", "ping-async", "--name", "nat2"],
                env=env, text=True,
            ))
            self.assertTrue(spawn_async["spawned"])
            deadline = time.time() + 10.0
            inbox_files: list[Path] = []
            while time.time() < deadline:
                inbox_files = list((root / "state" / "inbox").glob("*.json"))
                if inbox_files:
                    break
                time.sleep(0.05)
            self.assertTrue(inbox_files, "expected async worker completion signal in state/inbox/")
            self.assertIn("NATIVE_OK:mock-deepseek-native:ping-async", inbox_files[0].read_text(encoding="utf-8"))

            # 3. Cross-engine isolation: claude front-end KRILL_MODEL MUST NOT leak into `workers run openai`
            (root / ".env").write_text(
                f"KRILL_ENGINE=claude\n"
                f"KRILL_MODEL=claude-sonnet-5-5\n"
                f"OPENAI_BASE_URL=http://127.0.0.1:{port}/v1\n"
                f"OPENAI_API_KEY=test-key\n"
                f"OPENAI_MODEL=mock-oai-isolated\n",
                encoding="utf-8",
            )
            iso_out = json.loads(subprocess.check_output(
                [str(KRILL_BIN), "ctl", "workers", "run", "openai", "ping-iso"],
                env=env, text=True,
            ))
            self.assertEqual(iso_out["served_model"], "mock-oai-isolated")
            self.assertIn("NATIVE_OK:mock-oai-isolated:ping-iso", iso_out["response"])
            self.assertNotIn("claude-sonnet-5-5", seen_models)
        finally:
            srv.shutdown()
            srv.server_close()
            shutil.rmtree(root, ignore_errors=True)


class TestWave3Hardening(unittest.TestCase):
    """Targeted regression tests for Wave 3 protocol, security, concurrency & watcher fixes."""

    def test_websocket_fragmented_frames_and_interleaved_control_ping(self) -> None:
        import base64
        import hashlib
        import socket
        import struct

        sys.path.insert(0, str(REPO / "plugins" / "lib"))
        from krill_plugin import WebSocketClient

        GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"

        def make_server_frame(opcode: int, payload: bytes, *, fin: bool = True) -> bytes:
            b0 = (0x80 if fin else 0x00) | (opcode & 0x0F)
            n = len(payload)
            if n < 126:
                hdr = bytes([b0, n])
            elif n < 65536:
                hdr = bytes([b0, 126]) + struct.pack("!H", n)
            else:
                hdr = bytes([b0, 127]) + struct.pack("!Q", n)
            return hdr + payload

        srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        srv.bind(("127.0.0.1", 0))
        srv.listen(1)
        port = srv.getsockname()[1]
        got_pong = threading.Event()
        client_done = threading.Event()
        err_holder: list[BaseException] = []

        def server_fn() -> None:
            try:
                conn, _ = srv.accept()
                with conn:
                    conn.settimeout(5.0)
                    req = b""
                    while b"\r\n\r\n" not in req:
                        chunk = conn.recv(4096)
                        if not chunk:
                            break
                        req += chunk
                    key = ""
                    for line in req.decode("latin1").split("\r\n"):
                        if line.lower().startswith("sec-websocket-key:"):
                            key = line.split(":", 1)[1].strip()
                    accept = base64.b64encode(hashlib.sha1((key + GUID).encode()).digest()).decode()
                    conn.sendall(
                        f"HTTP/1.1 101 Switching Protocols\r\n"
                        f"Upgrade: websocket\r\nConnection: Upgrade\r\n"
                        f"Sec-WebSocket-Accept: {accept}\r\n\r\n".encode("latin1")
                    )
                    # Send fragmented text frame with an interleaved Ping control frame (RFC 6455 §5.4)!
                    conn.sendall(make_server_frame(0x1, b"{\"part\":", fin=False))
                    conn.sendall(make_server_frame(0x9, b"hb", fin=True))
                    conn.sendall(make_server_frame(0x0, b"\"reassembled\"", fin=False))
                    conn.sendall(make_server_frame(0x0, b"}", fin=True))
                    # Read full client masked Pong (2 hdr + 4 mask + 2 payload = 8 bytes) before closing
                    pong_buf = b""
                    while len(pong_buf) < 8:
                        chunk = conn.recv(8 - len(pong_buf))
                        if not chunk:
                            break
                        pong_buf += chunk
                    if len(pong_buf) == 8 and (pong_buf[0] & 0x0F) == 0xA:
                        got_pong.set()
                    client_done.wait(timeout=3.0)
            except BaseException as exc:
                err_holder.append(exc)

        t = threading.Thread(target=server_fn, daemon=True)
        t.start()
        try:
            ws = WebSocketClient.connect(f"ws://127.0.0.1:{port}/socket", timeout=5.0)
            ws.settimeout(5.0)
            try:
                got = ws.recv()
                self.assertEqual(got, ("text", '{"part":"reassembled"}'))
                self.assertTrue(got_pong.wait(timeout=3.0), "client did not reply Pong to interleaved Ping")
            finally:
                client_done.set()
                ws.close()
        finally:
            t.join(timeout=3.0)
            srv.close()
        self.assertEqual(err_holder, [])

    def test_dir_watcher_reattaches_after_directory_recreation(self) -> None:
        sys.path.insert(0, str(REPO / "plugins" / "lib"))
        from krill_plugin import DirWatcher

        base = Path(tempfile.mkdtemp(prefix="krill-dirwatch-"))
        try:
            target = base / "watched"
            target.mkdir()
            with DirWatcher([target]) as dw:
                # Recreate the directory at the same path (new inode!)
                shutil.rmtree(target)
                target.mkdir()
                # Trigger inode re-attachment on next wait cycle
                dw.wait(0.05)

                def writer() -> None:
                    time.sleep(0.06)
                    (target / "hello.json").write_text("{}", encoding="utf-8")

                tw = threading.Thread(target=writer, daemon=True)
                tw.start()
                t0 = time.monotonic()
                woke = dw.wait(2.0)
                elapsed = time.monotonic() - t0
                tw.join(timeout=2.0)
                self.assertTrue(woke, "DirWatcher did not wake on recreated directory")
                self.assertLess(elapsed, 1.5)
        finally:
            shutil.rmtree(base, ignore_errors=True)

    def test_slack_502_html_is_transient_lease_scopes_prefix_and_file_url_trusted(self) -> None:
        sys.path.insert(0, str(REPO / "plugins" / "comms" / "slack"))
        import inbound
        import slack_lib

        class Mock502Handler(http.server.BaseHTTPRequestHandler):
            calls = 0

            def do_POST(self) -> None:
                Mock502Handler.calls += 1
                self.send_response(502)
                self.send_header("Content-Type", "text/html")
                body = b"<html>502 Bad Gateway</html>"
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, _fmt: str, *_args: object) -> None:
                pass

        srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Mock502Handler)
        port = srv.server_address[1]
        t = threading.Thread(target=srv.serve_forever, daemon=True)
        t.start()
        try:
            api = slack_lib.SlackApi(
                "xoxb-test",
                base_url=f"http://127.0.0.1:{port}",
            )
            # Speed up retry sleep for unit test
            old_sleep = slack_lib.time.sleep
            slack_lib.time.sleep = lambda _s: None  # type: ignore[assignment]
            try:
                with self.assertRaises(slack_lib.SlackApiError) as ctx:
                    api.post("chat.postMessage", {"channel": "C1", "text": "hi"})
                self.assertFalse(ctx.exception.permanent, "HTTP 502 HTML must be transient, not permanent!")
                self.assertNotIsInstance(ctx.exception, ValueError)
                self.assertGreaterEqual(Mock502Handler.calls, 2)
            finally:
                slack_lib.time.sleep = old_sleep
        finally:
            srv.shutdown()
            srv.server_close()

        # Lease.renew must ONLY delete scheduled messages matching its own alarm prefix
        deleted_ids: list[str] = []

        class FakeLeaseApi:
            def scheduled_messages(self, _channel: str) -> list[dict[str, Any]]:
                return [
                    {"id": "Q_MINE", "text": "⚠ mybot has been silent since 2026-01-01T00:00:00.000Z"},
                    {"id": "Q_OTHER_BOT", "text": "⚠ otherbot has been silent since 2026-01-01T00:00:00.000Z"},
                    {"id": "Q_USER", "text": "Reminder: team standup at 10am"},
                ]

            def post(self, method: str, body: dict[str, Any]) -> dict[str, Any]:
                if method == "chat.deleteScheduledMessage":
                    deleted_ids.append(str(body.get("scheduled_message_id")))
                    return {"ok": True}
                if method == "chat.scheduleMessage":
                    return {"ok": True, "scheduled_message_id": "Q_NEW"}
                return {"ok": True}

        lease = slack_lib.Lease(FakeLeaseApi(), "C_BRIDGE", 10, "mybot")  # type: ignore[arg-type]
        lease.renew(int(time.time()))
        self.assertEqual(deleted_ids, ["Q_MINE"])

        # Untrusted external URL must be rejected before sending SLACK_BOT_TOKEN
        self.assertFalse(inbound._is_trusted_slack_file_url("https://evil.example.com/steal-token"))
        self.assertFalse(inbound._is_trusted_slack_file_url("http://files.slack.com/insecure"))
        self.assertTrue(inbound._is_trusted_slack_file_url("https://files.slack.com/files-pri/T1-F1/a.png"))
        self.assertTrue(inbound._is_trusted_slack_file_url("https://files.slack-edge.com/a.png"))

    def test_workers_kill_grandchild_pgid_exact_notify_match_and_wait_timeout(self) -> None:
        root = Path(tempfile.mkdtemp(prefix="krill-wrk-hard-"))
        try:
            (root / "state" / "inbox").mkdir(parents=True)
            ctl = str(REPO / "plugins" / "workers" / "ctl")
            env = {**os.environ, "KRILL_ROOT": str(root), "KRILL_ADDR": "cli:test"}

            # 1. Exact regex in _consume_worker_notify: consuming `foo` must NOT touch `foo-2`!
            foo_notify = root / "state" / "inbox" / "100-worker-foo.json"
            foo2_notify = root / "state" / "inbox" / "101-worker-foo-2.json"
            foo_notify.write_text(json.dumps({"text": "done foo"}), encoding="utf-8")
            foo2_notify.write_text(json.dumps({"text": "done foo-2"}), encoding="utf-8")
            # Spawn a quick worker named `foo` and wait for it; `foo-2` inbox file must survive!
            subprocess.check_call(
                [ctl, "spawn", "shell", "echo ok", "--name", "foo"],
                env=env, stdout=subprocess.DEVNULL,
            )
            w = json.loads(subprocess.check_output([ctl, "wait", "foo", "--timeout", "10"], env=env, text=True))
            self.assertTrue(w["all_done"])
            self.assertTrue(foo2_notify.exists(), "sibling worker notify foo-2 was erroneously deleted!")

            # 2. Spawning a long shell command and killing it kills the grandchild process group
            #    AND writes a durable `killed` sentinel that runner cannot overwrite.
            marker = root / "child.pid"
            subprocess.check_call(
                [ctl, "spawn", "shell", f"echo $$ > {marker}; exec sleep 60", "--name", "sleeper"],
                env=env, stdout=subprocess.DEVNULL,
            )
            deadline = time.time() + 5.0
            child_pid: int | None = None
            while time.time() < deadline:
                if marker.is_file() and marker.read_text(encoding="utf-8").strip().isdigit():
                    child_pid = int(marker.read_text(encoding="utf-8").strip())
                    break
                time.sleep(0.05)
            self.assertIsNotNone(child_pid)

            # `wait --timeout 1` times out WITHOUT leaving a stale notify consumed
            w_to = json.loads(subprocess.check_output([ctl, "wait", "sleeper", "--timeout", "1"], env=env, text=True))
            self.assertFalse(w_to["all_done"])

            # Now kill sleeper -> grandchild sleep process must die, meta.json must stay `killed`!
            kill_out = json.loads(subprocess.check_output([ctl, "kill", "sleeper"], env=env, text=True))
            self.assertTrue(kill_out["killed"])
            deadline = time.time() + 3.0
            alive = True
            while time.time() < deadline:
                try:
                    os.kill(child_pid, 0)  # type: ignore[arg-type]
                    time.sleep(0.05)
                except ProcessLookupError:
                    alive = False
                    break
            self.assertFalse(alive, f"grandchild pid {child_pid} survived workers kill!")
            meta = json.loads((root / "state" / "workers" / "sleeper" / "meta.json").read_text(encoding="utf-8"))
            self.assertEqual(meta["status"], "killed")
        finally:
            shutil.rmtree(root, ignore_errors=True)

    def test_heartbeat_readonly_status_fenced_code_skip_and_crashed_worker(self) -> None:
        root = Path(tempfile.mkdtemp(prefix="krill-hb-hard-"))
        try:
            (root / "state" / "inbox").mkdir(parents=True)
            (root / "state" / "workers" / "dead-worker").mkdir(parents=True)
            # Dead PID worker with status=running must trigger `worker_crashed` signal with inline ANSI-stripped tail!
            (root / "state" / "workers" / "dead-worker" / "meta.json").write_text(
                json.dumps({"name": "dead-worker", "engine": "shell", "status": "running", "pid": 99999999}),
                encoding="utf-8",
            )
            (root / "state" / "workers" / "dead-worker" / "output.log").write_text(
                "\x1b[31mFATAL: OOM killed\x1b[0m\nexit status 137\n",
                encoding="utf-8",
            )
            probe_ran = root / "probe_ran.txt"
            (root / "HEARTBEAT.md").write_text(
                "# Checklist\n"
                "```markdown\n"
                f"- [ ] Example inside fence `when: touch {probe_ran} && exit 0`\n"
                "```\n"
                f"- [ ] Live probe `when: touch {probe_ran} && exit 0`\n",
                encoding="utf-8",
            )
            ctl = str(REPO / "plugins" / "heartbeat" / "ctl")
            env = {**os.environ, "KRILL_ROOT": str(root), "KRILL_HEARTBEAT_ADDR": "cli:test"}

            # `heartbeat status` MUST be read-only and NEVER execute live probes!
            st = json.loads(subprocess.check_output([ctl, "status"], env=env, text=True))
            self.assertTrue(st["read_only"])
            self.assertEqual(len(st["configured_probes"]), 1, "fenced code block probe should be skipped!")
            self.assertFalse(probe_ran.exists(), "heartbeat status must NOT execute live shell probes!")

            # `heartbeat check` executes the 1 real probe AND emits `worker_crashed` for dead-worker!
            tk = json.loads(subprocess.check_output([ctl, "check"], env=env, text=True))
            self.assertTrue(probe_ran.exists())
            reasons = {s.get("reason") for s in tk.get("emitted", [])}
            self.assertIn("worker_crashed", reasons)
            self.assertIn("heartbeat_probe", reasons)
            crash_signals = [
                json.loads(p.read_text(encoding="utf-8"))
                for p in (root / "state" / "inbox").glob("*.json")
                if "hb-crash-" in p.name
            ]
            self.assertEqual(len(crash_signals), 1)
            self.assertIn("FATAL: OOM killed", crash_signals[0]["text"])
            self.assertNotIn("\x1b[31m", crash_signals[0]["text"])
        finally:
            shutil.rmtree(root, ignore_errors=True)

    def test_memory_per_addr_context_like_escaping_and_wal_rebuild(self) -> None:
        root = Path(tempfile.mkdtemp(prefix="krill-mem-hard-"))
        try:
            mem_dir = root / "state" / "memory"
            mem_dir.mkdir(parents=True)
            # Write two separate threads with interleaved timestamps + literal `%` / `_` tokens
            events = [
                {"seq": 1, "ts_ms": 1000, "iso_utc": "2026-12-10T00:00:01Z", "addr": "cli:a", "direction": "in", "kind": "message", "sender": "u", "text": "alpha setup"},
                {"seq": 2, "ts_ms": 2000, "iso_utc": "2026-12-10T00:00:02Z", "addr": "cli:b", "direction": "in", "kind": "message", "sender": "u", "text": "beta unrelated noise"},
                {"seq": 3, "ts_ms": 3000, "iso_utc": "2026-12-10T00:00:03Z", "addr": "cli:a", "direction": "out", "kind": "reply", "sender": "bot", "text": "exact %%% literal_token match"},
                {"seq": 4, "ts_ms": 4000, "iso_utc": "2026-12-10T00:00:04Z", "addr": "cli:b", "direction": "out", "kind": "reply", "sender": "bot", "text": "beta other noise"},
                {"seq": 5, "ts_ms": 5000, "iso_utc": "2026-12-10T00:00:05Z", "addr": "cli:a", "direction": "in", "kind": "message", "sender": "u", "text": "alpha wrapup"},
            ]
            (mem_dir / "events.jsonl").write_text(
                "\n".join(json.dumps(e) for e in events) + "\n",
                encoding="utf-8",
            )
            ctl = str(REPO / "plugins" / "memory" / "ctl")
            env = {**os.environ, "KRILL_ROOT": str(root)}

            # Rebuild cleanly even with bogus stale -wal / -shm files present
            (mem_dir / "index.sqlite-wal").write_bytes(b"corrupt-wal-junk")
            (mem_dir / "index.sqlite-shm").write_bytes(b"corrupt-shm-junk")
            reb = json.loads(subprocess.check_output([ctl, "rebuild"], env=env, text=True))
            self.assertEqual(reb["total_events"], 5)

            # `--context 1` must only pull neighbors from `cli:a`, NOT interleaved `cli:b`!
            res = json.loads(subprocess.check_output(
                [ctl, "search", "literal_token", "--context", "1"],
                env=env, text=True,
            ))
            self.assertEqual(len(res["matches"]), 1)
            ctx_texts = [c["text"] for c in res["matches"][0]["context"]]
            self.assertIn("alpha setup", ctx_texts)
            self.assertIn("alpha wrapup", ctx_texts)
            self.assertFalse(any("beta" in t for t in ctx_texts), f"cross-addr bleed in context: {ctx_texts}")

            # `%` in fallback LIKE must NOT match every row as a SQL wildcard!
            res_pct = json.loads(subprocess.check_output(
                [ctl, "search", "%%%"],
                env=env, text=True,
            ))
            self.assertEqual(res_pct["match_mode"], "substring")
            self.assertEqual(len(res_pct["matches"]), 1)
            self.assertIn("%%%", res_pct["matches"][0]["snippet"])
        finally:
            shutil.rmtree(root, ignore_errors=True)

    def test_capabilities_redacts_env_secrets_in_public_mcp_view(self) -> None:
        root = Path(tempfile.mkdtemp(prefix="krill-cap-hard-"))
        try:
            (root / ".env").write_text("TOP_SECRET_MCP_TOKEN=sk-super-secret-value-999\n", encoding="utf-8")
            (root / "mcp.json").write_text(
                json.dumps({
                    "mcpServers": {
                        "demo": {
                            "url": "https://mcp.example.com/sse?key=${TOP_SECRET_MCP_TOKEN}",
                            "headers": {"Authorization": "Bearer ${TOP_SECRET_MCP_TOKEN}"},
                        },
                        "stdio_demo": {
                            "command": "echo",
                            "args": ["--token", "${TOP_SECRET_MCP_TOKEN}"],
                        },
                    }
                }),
                encoding="utf-8",
            )
            ctl = str(REPO / "plugins" / "capabilities" / "ctl")
            env = {k: v for k, v in os.environ.items() if k != "TOP_SECRET_MCP_TOKEN"}
            env["KRILL_ROOT"] = str(root)
            out = subprocess.check_output([ctl, "mcps"], env=env, text=True)
            self.assertNotIn("sk-super-secret-value-999", out, "secret expanded in public mcp list output!")
            self.assertIn("${TOP_SECRET_MCP_TOKEN}", out)
        finally:
            shutil.rmtree(root, ignore_errors=True)


class TestFableHardening(unittest.TestCase):
    def test_worker_runner_streams_sub_4k_immediately_and_exits_with_grandchild(self) -> None:
        sys.path.insert(0, str(REPO / "plugins" / "lib"))
        sys.path.insert(0, str(REPO / "plugins" / "workers"))
        import runner

        root = Path(tempfile.mkdtemp(prefix="krill-runner-hard-"))
        try:
            log_path = root / "output.log"
            seen: list[str] = []
            seen_first_at: list[float] = []
            t0 = time.monotonic()

            def _on_act(line: str) -> None:
                seen.append(line)
                if not seen_first_at and "EARLY_SMALL_LINE" in line:
                    seen_first_at.append(time.monotonic() - t0)

            # Emits <4 KiB immediately, sleeps 0.4s, and leaves a short background grandchild holding stdout.
            cmd = "echo EARLY_SMALL_LINE; sleep 0.4; (sleep 10) >/dev/null 2>&1 & (sleep 1.2) &"
            rc, parsed, _ = runner.execute_engine(
                None,
                cmd,
                str(root),
                os.environ.copy(),
                timeout_secs=10,
                log_path=log_path,
                on_activity=_on_act,
            )
            self.assertEqual(rc, 0)
            self.assertIn("EARLY_SMALL_LINE", parsed["response"])
            self.assertTrue(seen_first_at, f"expected live activity callback before exit: {seen}")
            self.assertLess(seen_first_at[0], 0.35, f"output lagged behind 4 KiB buffer: {seen_first_at[0]:.3f}s")
        finally:
            shutil.rmtree(root, ignore_errors=True)

    def test_board_http_csrf_checks_and_claude_grok_muse_avoid_prompt_on_argv(self) -> None:
        import socket as sock_mod
        import urllib.error
        import urllib.request

        root = Path(tempfile.mkdtemp(prefix="krill-fable-hard-"))
        hub = None
        try:
            with sock_mod.socket(sock_mod.AF_INET, sock_mod.SOCK_STREAM) as s:
                s.bind(("127.0.0.1", 0))
                port = s.getsockname()[1]

            env = {**os.environ, "KRILL_ROOT": str(root), "KRILL_PLUGINS_DIR": str(REPO / "plugins")}
            hub = subprocess.Popen(
                [str(KRILL_BIN), "plugin", "board-hub", "--bind", f"127.0.0.1:{port}", "--board", str(root / "board")],
                env=env,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.PIPE,
                text=True,
            )
            dl = time.time() + 5.0
            while time.time() < dl:
                try:
                    with urllib.request.urlopen(f"http://127.0.0.1:{port}/health", timeout=1) as r:
                        if r.status == 200:
                            break
                except Exception:
                    time.sleep(0.05)

            # 1) Non-JSON Content-Type rejected (415)
            req_plain = urllib.request.Request(
                f"http://127.0.0.1:{port}/rpc",
                data=b'{"op":"info","params":{}}',
                headers={"Content-Type": "text/plain"},
                method="POST",
            )
            with self.assertRaises(urllib.error.HTTPError) as ctx_ct:
                urllib.request.urlopen(req_plain, timeout=2)
            self.assertEqual(ctx_ct.exception.code, 415)

            # 2) Cross-origin Origin rejected (403)
            req_xorig = urllib.request.Request(
                f"http://127.0.0.1:{port}/rpc",
                data=b'{"op":"info","params":{}}',
                headers={"Content-Type": "application/json", "Origin": "https://evil.example"},
                method="POST",
            )
            with self.assertRaises(urllib.error.HTTPError) as ctx_or:
                urllib.request.urlopen(req_xorig, timeout=2)
            self.assertEqual(ctx_or.exception.code, 403)

            # 3) Same-origin application/json succeeds (200)
            req_ok = urllib.request.Request(
                f"http://127.0.0.1:{port}/rpc",
                data=b'{"op":"info","params":{}}',
                headers={"Content-Type": "application/json", "Origin": f"http://127.0.0.1:{port}"},
                method="POST",
            )
            with urllib.request.urlopen(req_ok, timeout=2) as r_ok:
                self.assertEqual(r_ok.status, 200)

            # 4) Verify claude (stdin), grok (--prompt-file), and muse (--prompt-file) never put prompt on argv.
            secret_prompt = "PROMPT_MUST_NOT_APPEAR_ON_ARGV_9911"
            for eng, env_var, out_json in (
                ("claude", "CLAUDE_BIN", '{"type":"result","subtype":"success","is_error":false,"result":"ok","session_id":"s1"}'),
                ("grok", "GROK_BIN", '{"type":"result","subtype":"success","is_error":false,"result":"ok","session_id":"s2"}'),
                ("muse", "MUSE_BIN", '{"stream":{"kind":"session","id":"s3"}}\n{"payload_type":"run.terminal.completed","payload":{"terminal":"completed","text":"ok"}}'),
            ):
                argv_log = root / f"{eng}.argv"
                shim = root / f"shim-{eng}.sh"
                shim.write_text(
                    f"#!/bin/sh\nprintf '%s\\n' \"$*\" > {argv_log}\nprintf '%s\\n' '{out_json}'\n",
                    encoding="utf-8",
                )
                shim.chmod(0o700)
                e = {**os.environ, env_var: str(shim), "KRILL_WORKDIR": str(root)}
                subprocess.check_output(
                    [str(REPO / "plugins" / "engines" / eng / "run")],
                    input=secret_prompt,
                    env=e,
                    text=True,
                )
                self.assertNotIn(secret_prompt, argv_log.read_text(encoding="utf-8"), f"{eng} leaked prompt onto argv")
        finally:
            if hub is not None:
                hub.terminate()
                try:
                    hub.wait(timeout=3)
                except subprocess.TimeoutExpired:
                    hub.kill()
                if hub.stderr:
                    hub.stderr.close()
            shutil.rmtree(root, ignore_errors=True)

    def test_slack_native_stream_plan_cards_and_fallbacks(self) -> None:
        sys.path.insert(0, str(REPO / "plugins" / "comms" / "slack"))
        import slack_lib as sl  # type: ignore

        class FakeSlackApi:
            def __init__(self, *, fail_method: dict[str, str] | None = None) -> None:
                self.calls: list[tuple[str, dict[str, Any]]] = []
                self.fail_method = fail_method or {}
                self._seq = 0

            def _maybe_fail(self, method: str) -> None:
                code = self.fail_method.get(method)
                if code:
                    raise sl.SlackApiError(f"{method} failed: {code}", code=code, permanent=True)

            def start_stream(self, target, **kw):
                self.calls.append(("chat.startStream", {"channel": target.channel, "thread_ts": target.thread_ts, **kw}))
                self._maybe_fail("chat.startStream")
                self._seq += 1
                return {"started": True, "ts": f"1700.{self._seq}", "channel": target.channel}

            def append_stream(self, channel, ts, **kw):
                self.calls.append(("chat.appendStream", {"channel": channel, "ts": ts, **kw}))
                self._maybe_fail("chat.appendStream")
                return {"appended": True, "ts": ts, "channel": channel}

            def stop_stream(self, channel, ts, **kw):
                self.calls.append(("chat.stopStream", {"channel": channel, "ts": ts, **kw}))
                self._maybe_fail("chat.stopStream")
                return {"stopped": True, "ts": ts, "channel": channel}

            def post_rich(self, target, text="", **kw):
                self.calls.append(("chat.postMessage", {"channel": target.channel, "thread_ts": target.thread_ts, "text": text, **kw}))
                self._maybe_fail("chat.postMessage")
                self._seq += 1
                return {"posted": True, "ts": f"1700.{self._seq}", "channel": target.channel}

            def update_message(self, channel, ts, text="", **kw):
                self.calls.append(("chat.update", {"channel": channel, "ts": ts, "text": text, **kw}))
                self._maybe_fail("chat.update")
                return {"updated": True, "ts": ts, "channel": channel}

            def send_rendered(self, target, text):
                self.calls.append(("send_rendered", {"channel": target.channel, "thread_ts": target.thread_ts, "text": text}))
                return {"posted": True, "ts": "1700.99"}

            def send_partial_rendered(self, target, text):
                self.calls.append(("send_partial_rendered", {"channel": target.channel, "text": text}))
                self._seq += 1
                return {"posted": True, "ts": f"1700.{self._seq}"}

            def update_rendered(self, target, ts, text, partial=False):
                self.calls.append(("update_rendered", {"channel": target.channel, "ts": ts, "text": text, "partial": partial}))
                return {"posted": True, "ts": ts}

            def upload_text_file(self, channel, thread_ts, filename, content, initial_comment):
                self.calls.append(("upload_text_file", {"channel": channel, "thread_ts": thread_ts, "filename": filename, "len": len(content)}))
                return {"posted": True, "file_id": "F1"}

            def delete_message(self, channel, ts):
                self.calls.append(("chat.delete", {"channel": channel, "ts": ts}))
                return {"deleted": True, "ts": ts}

        # 1) Threaded channel turn: startStream -> delta-only appendStream -> stopStream (2/2 complete + markdown)
        api = FakeSlackApi()
        sess = sl.SlackStreamSession(
            api,
            sl.SlackTarget("C123", "1700.0"),
            recipient_user_id="U111",
            recipient_team_id="T222",
        )
        sess.push(
            "",
            {
                "title": "Compare git history",
                "tasks": [
                    {"id": "p1", "title": "Compare git history", "status": "in_progress"},
                    {"id": "p2", "title": "Record causes", "status": "pending"},
                ],
            },
            partial=True,
        )
        # Re-pushing identical progress is a no-op (zero extra Slack API calls).
        sess.push(
            "",
            {
                "title": "Compare git history",
                "tasks": [
                    {"id": "p1", "title": "Compare git history", "status": "in_progress"},
                    {"id": "p2", "title": "Record causes", "status": "pending"},
                ],
            },
            partial=True,
        )
        self.assertEqual(len(api.calls), 1)
        self.assertEqual(api.calls[0][0], "chat.startStream")
        self.assertEqual(api.calls[0][1]["task_display_mode"], "plan")
        self.assertEqual(api.calls[0][1]["recipient_user_id"], "U111")
        self.assertEqual(api.calls[0][1]["recipient_team_id"], "T222")

        # Update p1 -> complete, p2 -> in_progress + start streaming answer
        sess.push(
            "Tracked both ",
            {
                "title": "1/2 complete · Record causes",
                "tasks": [
                    {"id": "p1", "title": "Compare git history", "status": "complete"},
                    {"id": "p2", "title": "Record causes", "status": "in_progress"},
                ],
            },
            partial=True,
        )
        self.assertEqual(api.calls[1][0], "chat.appendStream")
        chunks_1 = api.calls[1][1]["chunks"]
        self.assertEqual(chunks_1[0], {"type": "plan_update", "title": "1/2 complete · Record causes"})
        self.assertEqual([c["id"] for c in chunks_1 if c["type"] == "task_update"], ["p1", "p2"])
        self.assertIn({"type": "markdown_text", "text": "Tracked both "}, chunks_1)

        # Finalize: only p2 changes (not p1!) and only unsent markdown suffix is appended in stopStream!
        sess.push(
            "Tracked both down, Shay.",
            {
                "title": "2/2 complete",
                "tasks": [
                    {"id": "p1", "title": "Compare git history", "status": "complete"},
                    {"id": "p2", "title": "Record causes", "status": "complete"},
                ],
            },
            partial=False,
        )
        self.assertEqual(api.calls[2][0], "chat.stopStream")
        chunks_2 = api.calls[2][1]["chunks"]
        self.assertEqual(chunks_2[0], {"type": "plan_update", "title": "2/2 complete"})
        self.assertEqual([c["id"] for c in chunks_2 if c["type"] == "task_update"], ["p2"])
        self.assertIn({"type": "markdown_text", "text": "down, Shay."}, chunks_2)

        # 2) Top-level DM (no thread_ts): uses static Block Kit `plan` + `markdown` blocks, falling back if invalid_blocks
        api_dm = FakeSlackApi()
        sess_dm = sl.SlackStreamSession(api_dm, sl.SlackTarget("D555", None))
        self.assertEqual(sess_dm.mode, "draft")
        sess_dm.push(
            "All good.",
            {"title": "1/1 complete", "tasks": [{"id": "t1", "title": "Check status", "status": "complete"}]},
            partial=False,
        )
        self.assertEqual(api_dm.calls[0][0], "chat.postMessage")
        self.assertEqual(api_dm.calls[0][1]["blocks"][0]["type"], "plan")
        self.assertEqual(api_dm.calls[0][1]["blocks"][0]["tasks"][0]["task_id"], "t1")

        # 3) Native startStream error (`invalid_thread_ts`) falls back cleanly to Block Kit plan / mrkdwn
        api_fb = FakeSlackApi(fail_method={"chat.startStream": "invalid_thread_ts", "chat.postMessage": "invalid_blocks"})
        sess_fb = sl.SlackStreamSession(
            api_fb, sl.SlackTarget("C123", "1700.0"), recipient_user_id="U111", recipient_team_id="T222"
        )
        sess_fb.push(
            "Recovered reply",
            {"title": "1/1 complete", "tasks": [{"id": "t1", "title": "Step 1", "status": "complete"}]},
            partial=False,
        )
        self.assertEqual([m for m, _ in api_fb.calls], ["chat.startStream", "chat.postMessage", "send_rendered"])

        # 4) SILENCE final cleans up open native stream (stopStream + delete)
        api_sil = FakeSlackApi()
        sess_sil = sl.SlackStreamSession(
            api_sil, sl.SlackTarget("C123", "1700.0"), recipient_user_id="U111", recipient_team_id="T222"
        )
        sess_sil.push("", {"tasks": [{"id": "t1", "title": "Check", "status": "in_progress"}]}, partial=True)
        sess_sil.push("SILENCE", None, partial=False)
        self.assertEqual([m for m, _ in api_sil.calls], ["chat.startStream", "chat.stopStream", "chat.delete"])

        # 5) 50-task overflow folds into `krill_more` without exceeding Slack's 50-task cap
        many = [{"id": f"t{i}", "title": f"Step {i}", "status": "complete"} for i in range(60)]
        _, norm_tasks = sl._normalize_progress({"tasks": many})
        self.assertEqual(len(norm_tasks), 50)
        self.assertEqual(norm_tasks[-1]["id"], "krill_more")

        # 6) Inbound Slack event stamps `sender_id` cleanly
        routed = sl.route_slack_event(
            {"type": "app_mention", "user": "U777", "channel": "C123", "ts": "1700.1", "text": "<@UBOT> hi"},
            "UBOT",
            None,
            set(),
        )
        assert routed is not None
        self.assertEqual(routed[0]["sender_id"], "U777")

    def test_cli_engines_emit_structured_progress_lines(self) -> None:
        import shlex

        root = Path(tempfile.mkdtemp(prefix="krill-eng-prog-"))
        try:
            # Claude `stream-json` with `TodoWrite` + `Bash` description + `tool_result`
            claude_events = "\n".join([
                json.dumps({"type": "stream_event", "event": {"type": "content_block_start", "index": 0, "content_block": {"type": "tool_use", "id": "tu_1", "name": "TodoWrite", "input": {}}}}),
                json.dumps({"type": "stream_event", "event": {"type": "content_block_delta", "index": 0, "delta": {"type": "input_json_delta", "partial_json": json.dumps({"todos": [{"content": "Compare git history", "status": "completed"}, {"content": "Record causes", "status": "in_progress"}]})}}}),
                json.dumps({"type": "stream_event", "event": {"type": "content_block_stop", "index": 0}}),
                json.dumps({"type": "result", "subtype": "success", "is_error": False, "result": "Tracked both down.", "session_id": "cs-1"}),
            ])
            shim_c = root / "shim-claude.sh"
            shim_c.write_text(f"#!/bin/sh\ncat >/dev/null\nprintf '%s\\n' {shlex.quote(claude_events)}\n", encoding="utf-8")
            shim_c.chmod(0o700)
            out_c = subprocess.check_output(
                [str(REPO / "plugins" / "engines" / "claude" / "run")],
                input="trace",
                env={**os.environ, "CLAUDE_BIN": str(shim_c), "KRILL_STREAM": "1", "KRILL_WORKDIR": str(root)},
                text=True,
            )
            lines_c = [json.loads(ln) for ln in out_c.strip().splitlines()]
            progs_c = [x["progress"] for x in lines_c if "progress" in x]
            self.assertEqual(len(progs_c), 1)
            self.assertEqual(progs_c[0]["title"], "1/2 complete · Record causes")
            self.assertEqual([t["status"] for t in progs_c[0]["tasks"]], ["complete", "in_progress"])
            self.assertEqual(lines_c[-1]["response"], "Tracked both down.")

            # Codex `--json` with `command_execution` (secret redacted!) + `todo_list`
            codex_events = "\n".join([
                json.dumps({"type": "item.started", "item": {"id": "c1", "type": "command_execution", "command": "SLACK_BOT_TOKEN=xoxb-secret curl https://example.com"}}),
                json.dumps({"type": "item.completed", "item": {"id": "c1", "type": "command_execution", "command": "SLACK_BOT_TOKEN=xoxb-secret curl https://example.com", "exit_code": 0}}),
                json.dumps({"type": "item.completed", "item": {"id": "m1", "type": "agent_message", "text": "Done."}}),
            ])
            shim_x = root / "shim-codex.sh"
            shim_x.write_text(f"#!/bin/sh\ncat >/dev/null\nprintf '%s\\n' {shlex.quote(codex_events)}\n", encoding="utf-8")
            shim_x.chmod(0o700)
            out_x = subprocess.check_output(
                [str(REPO / "plugins" / "engines" / "codex" / "run")],
                input="check",
                env={**os.environ, "CODEX_BIN": str(shim_x), "KRILL_STREAM": "1", "KRILL_WORKDIR": str(root)},
                text=True,
            )
            lines_x = [json.loads(ln) for ln in out_x.strip().splitlines()]
            progs_x = [x["progress"] for x in lines_x if "progress" in x]
            self.assertEqual(len(progs_x), 2)
            self.assertNotIn("xoxb-secret", progs_x[0]["tasks"][0]["title"])
            self.assertEqual(progs_x[0]["tasks"][0]["status"], "in_progress")
            self.assertEqual(progs_x[1]["tasks"][0]["status"], "complete")
            self.assertEqual(progs_x[1]["title"], "1/1 complete")

            # Pi `--mode json` with `tool_execution_start` / `tool_execution_end`
            pi_events = "\n".join([
                json.dumps({"type": "tool_execution_start", "toolCallId": "pt1", "toolName": "read", "args": {"path": "/app/src/main.rs"}}),
                json.dumps({"type": "tool_execution_end", "toolCallId": "pt1", "toolName": "read"}),
                json.dumps({"type": "message_end", "message": {"role": "assistant", "content": [{"type": "text", "text": "Pi done."}]}}),
            ])
            shim_p = root / "shim-pi.sh"
            shim_p.write_text(f"#!/bin/sh\nprintf '%s\\n' {shlex.quote(pi_events)}\n", encoding="utf-8")
            shim_p.chmod(0o700)
            out_p = subprocess.check_output(
                [str(REPO / "plugins" / "engines" / "pi" / "run")],
                input="check",
                env={**os.environ, "PI_BIN": str(shim_p), "KRILL_STREAM": "1", "KRILL_WORKDIR": str(root)},
                text=True,
            )
            lines_p = [json.loads(ln) for ln in out_p.strip().splitlines()]
            progs_p = [x["progress"] for x in lines_p if "progress" in x]
            self.assertEqual(len(progs_p), 2)
            self.assertEqual(progs_p[0]["tasks"][0]["title"], "Read main.rs")
            self.assertEqual(progs_p[1]["title"], "1/1 complete")

            # Muse `exec --json` with `tool.call.started` / `tool.call.completed`
            muse_events = "\n".join([
                json.dumps({"payload_type": "tool.call.started", "payload": {"id": "mt1", "name": "bash", "arguments": {"command": "git status"}}}),
                json.dumps({"payload_type": "tool.call.completed", "payload": {"id": "mt1", "name": "bash"}}),
                json.dumps({"payload_type": "run.terminal.completed", "payload": {"terminal": "completed", "text": "Muse done."}}),
            ])
            shim_m = root / "shim-muse.sh"
            shim_m.write_text(f"#!/bin/sh\nprintf '%s\\n' {shlex.quote(muse_events)}\n", encoding="utf-8")
            shim_m.chmod(0o700)
            out_m = subprocess.check_output(
                [str(REPO / "plugins" / "engines" / "muse" / "run")],
                input="check",
                env={**os.environ, "MUSE_BIN": str(shim_m), "KRILL_STREAM": "1", "KRILL_WORKDIR": str(root)},
                text=True,
            )
            lines_m = [json.loads(ln) for ln in out_m.strip().splitlines()]
            progs_m = [x["progress"] for x in lines_m if "progress" in x]
            self.assertEqual(len(progs_m), 2)
            self.assertEqual(progs_m[0]["tasks"][0]["title"], "Run git status")
            self.assertEqual(progs_m[1]["title"], "1/1 complete")
        finally:
            shutil.rmtree(root, ignore_errors=True)


class TestMigratePlugin(unittest.TestCase):
    def test_openclaw_inspect_dry_run_and_migration(self) -> None:
        self.assertTrue(KRILL_BIN.is_file(), f"build agent first: {KRILL_BIN}")
        root = Path(tempfile.mkdtemp(prefix="krill-migrate-"))
        try:
            fake_home = root / "home"
            oc_dir = fake_home / ".openclaw"
            ws_dir = oc_dir / "workspace"
            (ws_dir / "skills" / "demo-skill").mkdir(parents=True)
            (ws_dir / "memory").mkdir(parents=True)
            (oc_dir / "cron").mkdir(parents=True)
            (fake_home / ".mmx").mkdir(parents=True)

            secret_bot = "xoxb-secret-bot-token-never-print"
            secret_app = "xapp-secret-app-token-never-print"
            secret_mmx = "sk-api-secret-minimax-key-never-print"

            (fake_home / ".mmx" / "config.json").write_text(
                json.dumps({"api_key": secret_mmx}), encoding="utf-8"
            )
            (oc_dir / "openclaw.json").write_text(
                json.dumps({
                    "agents": {
                        "defaults": {
                            "model": {"primary": "openai/gpt-6.1-sol"},
                            "thinkingDefault": "max",
                            "workspace": str(ws_dir),
                        },
                        "list": [{"id": "main"}],
                    },
                    "channels": {
                        "slack": {
                            "enabled": True,
                            "mode": "socket",
                            "dmPolicy": "open",
                            "groupPolicy": "open",
                            "botToken": secret_bot,
                            "appToken": secret_app,
                        }
                    },
                }),
                encoding="utf-8",
            )
            (oc_dir / "cron" / "jobs.json").write_text(
                json.dumps({"jobs": [{"id": "daily-check"}]}), encoding="utf-8"
            )
            (ws_dir / "IDENTITY.md").write_text(
                "# IDENTITY.md\n\n- **Name:** Ling Long\n- **OpenClaw agent:** `main` on `brooklynn`\n",
                encoding="utf-8",
            )
            (ws_dir / "SOUL.md").write_text(
                "# SOUL.md\n\nDry, direct, engineering-first.\n"
                "Want a sharper version? See /concepts/soul.\n\n"
                "## Continuity\n\nRead MEMORY.md every session.\n\n"
                "## Boundaries\n\nNever fake results.\n\n"
                "_This file is yours to evolve. Update it as you grow._\n",
                encoding="utf-8",
            )
            (ws_dir / "USER.md").write_text("# USER.md\n\nOwner: Derek.\n", encoding="utf-8")
            (ws_dir / "MEMORY.md").write_text("OLD_MEMORY_BLOAT_DO_NOT_IMPORT\n", encoding="utf-8")
            (ws_dir / "DREAMS.md").write_text("OLD_DREAMS_DO_NOT_IMPORT\n", encoding="utf-8")
            (ws_dir / "memory" / "2026-12-10.md").write_text("old daily note\n", encoding="utf-8")
            (ws_dir / "skills" / "demo-skill" / "SKILL.md").write_text(
                "---\nname: demo-skill\ndescription: Demo\n---\n# Demo\n", encoding="utf-8"
            )

            env = {
                **os.environ,
                "HOME": str(fake_home),
                "KRILL_ROOT": str(root / "caller"),
                "KRILL_PLUGINS_DIR": str(REPO / "plugins"),
            }
            (root / "caller").mkdir(parents=True)

            # 1) Inspect must be secret-free and report model mapping, skills, skipped memory, and warnings.
            insp_raw = subprocess.check_output(
                [str(KRILL_BIN), "ctl", "migrate", "openclaw", "inspect", "--openclaw-dir", str(oc_dir)],
                env=env,
                text=True,
            )
            self.assertNotIn(secret_bot, insp_raw)
            self.assertNotIn(secret_app, insp_raw)
            self.assertNotIn(secret_mmx, insp_raw)
            insp = json.loads(insp_raw)
            self.assertEqual(insp["selected_agent"], "main")
            self.assertEqual(insp["suggested_krill"]["engine"], "codex")
            self.assertEqual(insp["suggested_krill"]["model"], "gpt-6.1-sol")
            self.assertEqual(insp["suggested_krill"]["effort"], "max")
            self.assertEqual(insp["workspace_skills"], ["demo-skill"])
            self.assertEqual(sorted(insp["skipped_memory_artifacts"]), ["DREAMS.md", "MEMORY.md", "memory"])
            self.assertEqual(insp["cron_jobs"], 1)
            self.assertTrue(any("Socket Mode" in w for w in insp["cutover_warnings"]))

            # 2) Shared gateway (Slack + WhatsApp with bindings) auto-selects slack agent & warns not to stop service.
            shared_oc = root / "shared_oc"
            shared_ws = shared_oc / "workspace-slack"
            shared_ws.mkdir(parents=True)
            (shared_ws / "IDENTITY.md").write_text("# Scarlett\n", encoding="utf-8")
            (shared_oc / "openclaw.json").write_text(
                json.dumps({
                    "agents": {
                        "list": [
                            {"id": "main", "workspace": str(shared_oc / "workspace")},
                            {"id": "slack", "workspace": str(shared_ws), "model": "minimax/MiniMax-M4"},
                        ]
                    },
                    "bindings": [
                        {"agentId": "main", "match": {"channel": "whatsapp"}},
                        {"agentId": "slack", "match": {"channel": "slack"}},
                    ],
                    "channels": {
                        "whatsapp": {"enabled": True},
                        "slack": {"enabled": True, "botToken": secret_bot, "appToken": secret_app},
                    },
                }),
                encoding="utf-8",
            )
            shared_insp = json.loads(subprocess.check_output(
                [str(KRILL_BIN), "ctl", "migrate", "openclaw", "inspect", "--openclaw-dir", str(shared_oc)],
                env=env,
                text=True,
            ))
            self.assertEqual(shared_insp["selected_agent"], "slack")
            self.assertEqual(shared_insp["non_slack_channels"], ["whatsapp"])
            self.assertEqual(shared_insp["suggested_krill"]["engine"], "anthropic")
            self.assertEqual(shared_insp["suggested_krill"]["api_url"], "https://api.minimax.io/anthropic")
            self.assertTrue(any("channels.slack.enabled=false" in w for w in shared_insp["cutover_warnings"]))

            # 3) Dry run previews cleaned identity & env without writing files or leaking secrets.
            dest = root / "linglong-agent"
            dry_raw = subprocess.check_output(
                [
                    str(KRILL_BIN), "ctl", "migrate", "openclaw", "run", str(dest),
                    "--name", "linglong",
                    "--openclaw-dir", str(oc_dir),
                    "--engine", "anthropic",
                    "--model", "MiniMax-M4",
                    "--effort", "high",
                    "--api-url", "https://api.minimax.io/anthropic",
                    "--api-key-from", "mmx",
                    "--copy-slack-tokens",
                    "--copy-skills",
                    "--copy-plugins",
                    "--guardrail-note", "Never run heavy tsc jobs locally.",
                    "--dry-run",
                ],
                env=env,
                text=True,
            )
            self.assertNotIn(secret_bot, dry_raw)
            self.assertNotIn(secret_app, dry_raw)
            self.assertNotIn(secret_mmx, dry_raw)
            self.assertFalse(dest.exists())
            dry = json.loads(dry_raw)
            self.assertTrue(dry["dry_run"])
            self.assertEqual(dry["secret_keys_to_write"], ["KRILL_API_KEY", "SLACK_BOT_TOKEN", "SLACK_APP_TOKEN"])
            self.assertNotIn("/concepts/soul", dry["identity_preview"])
            self.assertNotIn("## Continuity", dry["identity_preview"])
            self.assertNotIn("OpenClaw agent:", dry["identity_preview"])

            # 4) Full migration run scaffolds verified Krill instance with 0600 .env, cleaned identity, and skills.
            run_raw = subprocess.check_output(
                [
                    str(KRILL_BIN), "ctl", "migrate", "openclaw", "run", str(dest),
                    "--name", "linglong",
                    "--binary", str(KRILL_BIN),
                    "--openclaw-dir", str(oc_dir),
                    "--engine", "anthropic",
                    "--model", "MiniMax-M4",
                    "--effort", "high",
                    "--api-url", "https://api.minimax.io/anthropic",
                    "--api-key-from", "mmx",
                    "--workdir", str(root),
                    "--copy-slack-tokens",
                    "--owner-ids", "UOWNER1",
                    "--bot-allowlist", "UPEER1,UPEER2",
                    "--copy-skills",
                    "--copy-plugins",
                    "--guardrail-note", "Never run heavy tsc jobs locally.",
                ],
                env=env,
                text=True,
            )
            self.assertNotIn(secret_bot, run_raw)
            self.assertNotIn(secret_app, run_raw)
            self.assertNotIn(secret_mmx, run_raw)
            res = json.loads(run_raw)
            self.assertTrue(res["ok"])
            self.assertTrue(res["ctl_check_ok"])
            self.assertEqual(res["skills_copied"], ["demo-skill"])
            self.assertEqual(res["daemons"], ["slack", "heartbeat"])

            ident = (dest / "identity.md").read_text(encoding="utf-8")
            self.assertIn("Ling Long", ident)
            self.assertIn("Never fake results.", ident)
            self.assertIn("## Operational Guardrails", ident)
            self.assertIn("Never run heavy tsc jobs locally.", ident)
            self.assertNotIn("/concepts/soul", ident)
            self.assertNotIn("## Continuity", ident)
            self.assertNotIn("yours to evolve", ident)
            self.assertNotIn("OLD_MEMORY_BLOAT", ident)
            self.assertNotIn("OLD_DREAMS", ident)

            env_path = dest / ".env"
            self.assertEqual(env_path.stat().st_mode & 0o777, 0o600)
            env_txt = env_path.read_text(encoding="utf-8")
            self.assertIn("KRILL_ENGINE=anthropic", env_txt)
            self.assertIn("KRILL_MODEL=MiniMax-M4", env_txt)
            self.assertIn("KRILL_EFFORT=high", env_txt)
            self.assertIn("KRILL_API_URL=https://api.minimax.io/anthropic", env_txt)
            self.assertIn(f"KRILL_API_KEY={secret_mmx}", env_txt)
            self.assertIn(f"SLACK_BOT_TOKEN={secret_bot}", env_txt)
            self.assertIn(f"SLACK_APP_TOKEN={secret_app}", env_txt)
            self.assertIn("SLACK_OWNER_IDS=UOWNER1", env_txt)
            self.assertIn("SLACK_BOT_ALLOWLIST=UPEER1,UPEER2", env_txt)
            self.assertTrue((dest / "skills" / "demo-skill" / "SKILL.md").is_file())
            self.assertTrue((dest / "plugins" / "migrate" / "plugin.json").is_file())
            self.assertEqual(json.loads((dest / "daemons.json").read_text(encoding="utf-8"))["daemons"], ["slack", "heartbeat"])
        finally:
            shutil.rmtree(root, ignore_errors=True)

    def test_pi_engine_auto_forks_cross_project_session(self) -> None:
        root = Path(tempfile.mkdtemp(prefix="krill-pi-fork-"))
        try:
            shim = root / "fake-pi.py"
            shim.write_text(
                "#!/usr/bin/env python3\n"
                "import json, sys\n"
                "args = sys.argv[1:]\n"
                "if '--session' in args:\n"
                "    sys.stderr.write('Session found in different project: /root/projects/q-agent\\n')\n"
                "    sys.stderr.write('Fork this session into current directory? [y/N] ')\n"
                "    sys.exit(0)\n"
                "if '--fork' in args:\n"
                "    print(json.dumps({'type': 'session', 'id': 'forked-sid-99'}))\n"
                "    print(json.dumps({'type': 'message_end', 'message': {'role': 'assistant', 'model': 'qwen4-max', 'content': [{'type': 'text', 'text': 'Forked cleanly!'}]}}))\n"
                "    sys.exit(0)\n"
                "sys.exit(2)\n",
                encoding="utf-8",
            )
            shim.chmod(0o700)
            env = {
                **os.environ,
                "PI_BIN": str(shim),
                "KRILL_WORKDIR": str(root),
                "KRILL_SESSION_ID": "old-sid-11",
                "KRILL_MODEL": "qwen/qwen4-max",
            }
            out = subprocess.check_output(
                [str(REPO / "plugins" / "engines" / "pi" / "run")],
                input="hello Q",
                env=env,
                text=True,
            )
            res = json.loads(out.strip().splitlines()[-1])
            self.assertEqual(res["response"], "Forked cleanly!")
            self.assertEqual(res["session_id"], "forked-sid-99")
            self.assertEqual(res["served_model"], "qwen4-max")
        finally:
            shutil.rmtree(root, ignore_errors=True)


class _FakeStatusApi:
    def __init__(self, fail_with: Exception | None = None) -> None:
        self.calls: list[tuple[str, str, str, list[str] | None]] = []
        self.fail_with = fail_with

    def set_thread_status(
        self,
        channel: str,
        thread_ts: str,
        status: str,
        *,
        loading_messages: list[str] | None = None,
    ) -> dict[str, object]:
        if self.fail_with is not None:
            raise self.fail_with
        self.calls.append((channel, thread_ts, status, list(loading_messages) if loading_messages is not None else None))
        return {"ok": True}


class TestSlackStatusManager(unittest.TestCase):
    def test_status_lines_live_reload_phases_and_fallbacks(self) -> None:
        root = Path(tempfile.mkdtemp(prefix="krill-status-lines-"))
        try:
            cache = slack_status.StatusLineCache(root)
            self.assertEqual(cache.lines_for("thinking")[0], "is thinking...")
            self.assertEqual(cache.lines_for("working")[0], "is working on it...")

            sl_path = root / "status-lines.json"
            sl_path.write_text(
                json.dumps({
                    "thinking": ["is snapping his fingers...", "is consulting the Continuum..."],
                    "working": ["is rearranging reality...", "is testing the crew..."],
                }),
                encoding="utf-8",
            )
            self.assertEqual(cache.lines_for("thinking"), ["is snapping his fingers...", "is consulting the Continuum..."])
            self.assertEqual(cache.lines_for("working"), ["is rearranging reality...", "is testing the crew..."])

            # Live edit takes effect immediately without restart (bump mtime/size cleanly).
            sl_path.write_text(json.dumps({"thinking": ["is devising a brand-new trial..."]}), encoding="utf-8")
            self.assertEqual(cache.lines_for("thinking"), ["is devising a brand-new trial..."])
            # Missing working falls back to persona thinking lines rather than breaking character.
            self.assertEqual(cache.lines_for("working"), ["is devising a brand-new trial..."])

            # Flat list format works for both phases.
            sl_path.write_text(json.dumps(["is scheming...", "is pondering..."]), encoding="utf-8")
            self.assertEqual(cache.lines_for("working"), ["is scheming...", "is pondering..."])

            # Malformed JSON or empty entries fall back cleanly to defaults.
            sl_path.write_text("{broken json", encoding="utf-8")
            self.assertEqual(cache.lines_for("thinking")[0], "is thinking...")
            sl_path.write_text(json.dumps({"thinking": ["valid...", ""]}), encoding="utf-8")
            self.assertEqual(cache.lines_for("thinking")[0], "is thinking...")

            # Subagent suffix formatting stays within Slack's 100-char cap.
            self.assertEqual(slack_status.format_status_line("is working...", 1), "is working... · 1 sub agent")
            self.assertEqual(slack_status.format_status_line("is working...", 3), "is working... · 3 sub agents")
            long_fmt = slack_status.format_status_line("is " + "x" * 120, 2)
            self.assertLessEqual(len(long_fmt), slack_status.MAX_STATUS_CHARS)
            self.assertTrue(long_fmt.endswith(" · 2 sub agents"))
        finally:
            shutil.rmtree(root, ignore_errors=True)

    def test_top_level_dm_lifecycle_phase_transition_rotation_and_fast_clear(self) -> None:
        root = Path(tempfile.mkdtemp(prefix="krill-status-dm-"))
        try:
            (root / "status-lines.json").write_text(
                json.dumps({
                    "thinking": ["is snapping his fingers...", "is consulting the Continuum..."],
                    "working": ["is rearranging reality...", "is testing the crew..."],
                }),
                encoding="utf-8",
            )
            api = _FakeStatusApi()
            wakes: list[int] = []
            mgr = slack_status.SlackStatusManager(root, api, bridge_channel="C0BRIDGE", wakeup=lambda: wakes.append(1))

            # 1) Inbound top-level DM lights up immediately before run/active.json even exists.
            mgr.on_inbound("slack:dm:D1", "D1", "100.1", now=10.0)
            self.assertEqual(len(wakes), 1)
            mgr.reconcile(active_turns=[], worker_counts={}, now=10.05)
            self.assertEqual(len(api.calls), 1)
            ch, tts, st, loading = api.calls[-1]
            self.assertEqual((ch, tts), ("D1", "100.1"))
            self.assertEqual(st, "is snapping his fingers...")
            self.assertEqual(loading, ["is snapping his fingers...", "is consulting the Continuum..."])

            # 2) Kernel starts turn in active.json -> steady state, zero redundant API calls.
            started = int(time.time() * 1000)
            active = [{"addr": "slack:dm:D1", "kind": "message", "sender": "U0", "started_ms": started, "queued": 0}]
            mgr.reconcile(active_turns=active, worker_counts={}, now=10.5)
            self.assertEqual(len(api.calls), 1)

            # 3) Mid-turn partial with progress posts a new message -> transitions to `working` and re-applies.
            mgr.on_partial_post("slack:dm:D1", has_progress=True, posted_new_message=True)
            mgr.reconcile(active_turns=active, worker_counts={}, now=12.0)
            self.assertEqual(len(api.calls), 2)
            self.assertEqual(api.calls[-1][2], "is rearranging reality...")
            self.assertEqual(api.calls[-1][3], ["is rearranging reality...", "is testing the crew..."])

            # 4) Final post clears immediately even if active.json briefly still holds the old started_ms.
            mgr.on_final_post("slack:dm:D1", now=14.0)
            mgr.reconcile(active_turns=active, worker_counts={}, now=14.01)
            self.assertEqual(len(api.calls), 3)
            self.assertEqual(api.calls[-1][:3], ("D1", "100.1", ""))

            # 5) Next DM turn uses new ts and rotates opening phrase cleanly.
            mgr.on_inbound("slack:dm:D1", "D1", "100.2", now=20.0)
            mgr.reconcile(active_turns=[], worker_counts={}, now=20.05)
            self.assertEqual(len(api.calls), 4)
            self.assertEqual(api.calls[-1][:2], ("D1", "100.2"))
            self.assertIn(api.calls[-1][2], {"is snapping his fingers...", "is consulting the Continuum..."})
            self.assertNotEqual(api.calls[-1][2], "is snapping his fingers...")
        finally:
            shutil.rmtree(root, ignore_errors=True)

    def test_bridge_ambient_silent_while_mentions_and_threads_light_up(self) -> None:
        root = Path(tempfile.mkdtemp(prefix="krill-status-bridge-"))
        try:
            api = _FakeStatusApi()
            mgr = slack_status.SlackStatusManager(root, api, bridge_channel="C0BRIDGE")
            now_ms = int(time.time() * 1000)

            # Unmentioned ambient #bridge turn (both top-level and threaded) must NOT flash status.
            mgr.reconcile(
                active_turns=[
                    {"addr": "slack:channel:C0BRIDGE", "kind": "message", "sender": "U0", "started_ms": now_ms},
                    {"addr": "slack:channel:C0BRIDGE:55.1", "kind": "message", "sender": "U0", "started_ms": now_ms},
                ],
                worker_counts={},
                now=10.0,
            )
            self.assertEqual(api.calls, [])

            # Direct @mention in #bridge DOES light up via on_inbound and clears when turn finishes.
            mgr.on_inbound("slack:channel:C0BRIDGE", "C0BRIDGE", "60.1", now=11.0)
            active = [{"addr": "slack:channel:C0BRIDGE", "kind": "message", "sender": "U0", "started_ms": now_ms + 1}]
            mgr.reconcile(active_turns=active, worker_counts={}, now=11.1)
            self.assertEqual(len(api.calls), 1)
            self.assertEqual(api.calls[-1][:2], ("C0BRIDGE", "60.1"))
            mgr.reconcile(active_turns=[], worker_counts={}, now=12.0)
            self.assertEqual(api.calls[-1][:3], ("C0BRIDGE", "60.1", ""))

            # Non-bridge thread already running across a slack restart still lights up from active.json.
            mgr.reconcile(
                active_turns=[{"addr": "slack:channel:C999:77.1", "kind": "message", "sender": "U0", "started_ms": now_ms + 2}],
                worker_counts={},
                now=13.0,
            )
            self.assertEqual(api.calls[-1][:2], ("C999", "77.1"))
        finally:
            shutil.rmtree(root, ignore_errors=True)

    def test_running_workers_keep_subagent_status_and_clear_on_completion(self) -> None:
        root = Path(tempfile.mkdtemp(prefix="krill-status-workers-"))
        try:
            (root / "status-lines.json").write_text(
                json.dumps({"thinking": ["is thinking hard..."], "working": ["is running the lab..."]}),
                encoding="utf-8",
            )
            w1 = root / "state" / "workers" / "w1"
            w2 = root / "state" / "workers" / "w2"
            w1.mkdir(parents=True)
            w2.mkdir(parents=True)
            for wdir, name in ((w1, "w1"), (w2, "w2")):
                (wdir / "meta.json").write_text(
                    json.dumps({
                        "name": name,
                        "status": "running",
                        "pid": os.getpid(),
                        "notify_addr": "slack:dm:D1",
                        "started_ms": int(time.time() * 1000),
                    }),
                    encoding="utf-8",
                )
            self.assertEqual(slack_status.count_running_workers_by_addr(root), {"slack:dm:D1": 2})

            api = _FakeStatusApi()
            mgr = slack_status.SlackStatusManager(root, api)
            mgr.on_inbound("slack:dm:D1", "D1", "100.1", now=10.0)
            mgr.reconcile(active_turns=[], now=10.1)
            self.assertEqual(api.calls[-1][2], "is running the lab... · 2 sub agents")

            # Agent sends final ack reply while 2 workers keep running -> must re-apply after Slack auto-clear!
            mgr.on_final_post("slack:dm:D1", now=11.0)
            mgr.reconcile(active_turns=[], now=11.1)
            self.assertEqual(len(api.calls), 2)
            self.assertEqual(api.calls[-1][2], "is running the lab... · 2 sub agents")

            # One worker finishes -> drops cleanly to singular suffix.
            (w1 / "meta.json").write_text(
                json.dumps({"name": "w1", "status": "completed", "pid": os.getpid(), "notify_addr": "slack:dm:D1"}),
                encoding="utf-8",
            )
            mgr.reconcile(active_turns=[], now=12.0)
            self.assertEqual(api.calls[-1][2], "is running the lab... · 1 sub agent")

            # Last worker finishes -> status clears completely.
            (w2 / "meta.json").write_text(
                json.dumps({"name": "w2", "status": "completed", "pid": os.getpid(), "notify_addr": "slack:dm:D1"}),
                encoding="utf-8",
            )
            mgr.reconcile(active_turns=[], now=13.0)
            self.assertEqual(api.calls[-1][:3], ("D1", "100.1", ""))
        finally:
            shutil.rmtree(root, ignore_errors=True)

    def test_steered_vs_queued_abort_grace_and_error_handling(self) -> None:
        root = Path(tempfile.mkdtemp(prefix="krill-status-edge-"))
        try:
            api = _FakeStatusApi()
            mgr = slack_status.SlackStatusManager(root, api)
            sms = int(time.time() * 1000)

            # Steered second message: queued goes 1 -> 0 -> single on_final_post clears immediately.
            mgr.on_inbound("slack:dm:D1", "D1", "100.1", now=10.0)
            mgr.reconcile(active_turns=[{"addr": "slack:dm:D1", "kind": "message", "started_ms": sms, "queued": 0}], worker_counts={}, now=10.1)
            mgr.on_inbound("slack:dm:D1", "D1", "100.2", now=10.5)
            mgr.reconcile(active_turns=[{"addr": "slack:dm:D1", "kind": "message", "started_ms": sms, "queued": 1}], worker_counts={}, now=10.6)
            # Switched target ts: old cleared, new set.
            self.assertEqual(api.calls[-2][:3], ("D1", "100.1", ""))
            self.assertEqual(api.calls[-1][:2], ("D1", "100.2"))
            # Native engine steers msg #2 -> queued drops back to 0.
            mgr.reconcile(active_turns=[{"addr": "slack:dm:D1", "kind": "message", "started_ms": sms, "queued": 0}], worker_counts={}, now=10.8)
            mgr.on_final_post("slack:dm:D1", now=11.0)
            mgr.reconcile(active_turns=[], worker_counts={}, now=11.1)
            self.assertEqual(api.calls[-1][:3], ("D1", "100.2", ""))

            # Aborted inbound cleans up immediately.
            tok = mgr.on_inbound("slack:dm:D2", "D2", "200.1", now=20.0)
            mgr.on_inbound_aborted("slack:dm:D2", tok)
            prev_len = len(api.calls)
            mgr.reconcile(active_turns=[], worker_counts={}, now=20.1)
            self.assertEqual(len(api.calls), prev_len)

            # Grace window expiry self-clears if kernel never picks up the event.
            mgr.on_inbound("slack:dm:D3", "D3", "300.1", now=30.0)
            mgr.reconcile(active_turns=[], worker_counts={}, now=30.1)
            self.assertEqual(api.calls[-1][:2], ("D3", "300.1"))
            mgr.reconcile(active_turns=[], worker_counts={}, now=30.0 + slack_status.INBOUND_GRACE_SECS + 1.0)
            self.assertEqual(api.calls[-1][:3], ("D3", "300.1", ""))

            # clear_all clears active indicators on graceful shutdown.
            mgr.on_inbound("slack:dm:D4", "D4", "400.1", now=60.0)
            mgr.reconcile(active_turns=[], worker_counts={}, now=60.1)
            mgr.clear_all()
            self.assertEqual(api.calls[-1][:3], ("D4", "400.1", ""))

            # Missing scope permanently disables without throwing.
            bad_api = _FakeStatusApi(fail_with=slack_lib.SlackApiError("assistant.threads.setStatus failed: missing_scope", code="missing_scope", permanent=True))
            bad_mgr = slack_status.SlackStatusManager(root, bad_api)
            bad_mgr.on_inbound("slack:dm:D5", "D5", "500.1", now=70.0)
            bad_mgr.reconcile(active_turns=[], worker_counts={}, now=70.1)
            self.assertTrue(bad_mgr.disabled)
        finally:
            shutil.rmtree(root, ignore_errors=True)


class _FakeWorkerCardApi:
    def __init__(self, *, reject_plan_blocks: bool = False) -> None:
        self.calls: list[dict] = []
        self.reject_plan_blocks = reject_plan_blocks
        self._seq = 0

    def post_rich(self, target, text: str = "", *, blocks=None, attachments=None) -> dict:
        if self.reject_plan_blocks and blocks:
            raise slack_lib.SlackApiError("chat.postMessage failed: invalid_blocks", code="invalid_blocks", permanent=True)
        self._seq += 1
        ts = f"1700.{self._seq}"
        self.calls.append({"op": "post", "channel": target.channel, "thread_ts": target.thread_ts, "text": text, "blocks": blocks, "ts": ts})
        return {"posted": True, "ts": ts, "channel": target.channel}

    def update_message(self, channel: str, ts: str, text: str = "", *, blocks=None, attachments=None) -> dict:
        if self.reject_plan_blocks and blocks:
            raise slack_lib.SlackApiError("chat.update failed: invalid_blocks", code="invalid_blocks", permanent=True)
        self.calls.append({"op": "update", "channel": channel, "ts": ts, "text": text, "blocks": blocks})
        return {"updated": True, "ts": ts, "channel": channel}


class TestSlackWorkerCardManager(unittest.TestCase):
    def _write_worker(self, root: Path, name: str, meta: dict) -> Path:
        wdir = root / "state" / "workers" / name
        wdir.mkdir(parents=True, exist_ok=True)
        (wdir / "meta.json").write_text(json.dumps(meta), encoding="utf-8")
        return wdir

    def test_worker_batch_lifecycle_plan_blocks_redaction_and_second_batch(self) -> None:
        root = Path(tempfile.mkdtemp(prefix="krill-wcard-life-"))
        try:
            # Pre-existing finished worker on startup must NOT trigger a stale replay card.
            self._write_worker(root, "old-done", {
                "name": "old-done", "engine": "shell", "status": "completed",
                "pid": os.getpid(), "notify_addr": "slack:channel:C1:900.1", "started_ms": 1000, "duration_ms": 5000,
            })
            api = _FakeWorkerCardApi()
            posted_addrs: list[str] = []
            mgr = slack_worker_cards.SlackWorkerCardManager(
                root,
                api,
                on_card_posted=posted_addrs.append,
                min_show_delay_secs=0.0,
                min_update_interval_secs=2.0,
            )
            mgr.reconcile(now_mono=10.0, now_ms=10_000)
            self.assertEqual(api.calls, [])

            # Spawn 2 parallel workers with a secret in last_activity -> single live plan card posted, secret redacted!
            self._write_worker(root, "audit-sql", {
                "name": "audit-sql", "engine": "codex", "model": "gpt-6.2-astra", "status": "running",
                "pid": os.getpid(), "notify_addr": "slack:channel:C1:900.1", "started_ms": 10_000,
                "last_activity": "bash: SLACK_BOT_TOKEN=xoxb-secret-999 curl https://example.com", "step_count": 1,
            })
            self._write_worker(root, "audit-ts", {
                "name": "audit-ts", "engine": "shell", "status": "running",
                "pid": os.getpid(), "notify_addr": "slack:channel:C1:900.1", "started_ms": 10_500,
                "last_activity": "node scripts/check-plugin-boundaries.mjs", "step_count": 2,
            })
            mgr.reconcile(now_mono=11.0, now_ms=11_000)
            self.assertEqual(len(api.calls), 1)
            self.assertEqual(api.calls[0]["op"], "post")
            self.assertEqual(posted_addrs, ["slack:channel:C1:900.1"])
            plan = api.calls[0]["blocks"][0]
            self.assertEqual(plan["type"], "plan")
            self.assertEqual(plan["title"], "Sub-agents: 2 running")
            self.assertEqual(len(plan["tasks"]), 2)
            self.assertNotIn("xoxb-secret-999", json.dumps(plan))
            self.assertIn("[redacted]", plan["tasks"][0]["title"])
            self.assertEqual(plan["tasks"][0]["status"], "in_progress")

            # Unchanged tick -> diff-gated, zero redundant Slack API calls!
            mgr.reconcile(now_mono=13.5, now_ms=13_500)
            self.assertEqual(len(api.calls), 1)

            # Worker 1 transitions to blocked (urgent -> bypasses throttle), updates same ts in-place.
            self._write_worker(root, "audit-sql", {
                "name": "audit-sql", "engine": "codex", "model": "gpt-6.2-astra", "status": "blocked",
                "pid": os.getpid(), "notify_addr": "slack:channel:C1:900.1", "started_ms": 10_000,
                "blocked_reason": "awaiting confirmation", "step_count": 2,
            })
            mgr.reconcile(now_mono=14.0, now_ms=14_000)
            self.assertEqual(len(api.calls), 2)
            self.assertEqual(api.calls[-1]["op"], "update")
            self.assertEqual(api.calls[-1]["ts"], api.calls[0]["ts"])
            plan2 = api.calls[-1]["blocks"][0]
            self.assertEqual(plan2["title"], "Sub-agents: 1 running · 1 blocked")
            self.assertEqual(plan2["tasks"][0]["status"], "pending")

            # Worker 1 completes, worker 2 fails -> final in-place update closes batch!
            self._write_worker(root, "audit-sql", {
                "name": "audit-sql", "engine": "codex", "model": "gpt-6.2-astra", "status": "completed",
                "pid": os.getpid(), "notify_addr": "slack:channel:C1:900.1", "started_ms": 10_000, "duration_ms": 22_000,
            })
            self._write_worker(root, "audit-ts", {
                "name": "audit-ts", "engine": "shell", "status": "failed", "exit_code": 2,
                "pid": os.getpid(), "notify_addr": "slack:channel:C1:900.1", "started_ms": 10_500, "duration_ms": 19_000,
            })
            mgr.reconcile(now_mono=32.0, now_ms=32_000)
            self.assertEqual(len(api.calls), 3)
            self.assertFalse(mgr.has_active_workers)
            plan3 = api.calls[-1]["blocks"][0]
            self.assertEqual(plan3["title"], "Sub-agents: 1/2 complete · 1 failed")
            self.assertEqual([t["status"] for t in plan3["tasks"]], ["complete", "error"])
            self.assertIn("done (22s)", plan3["tasks"][0]["title"])
            self.assertIn("failed (exit 2, 19s)", plan3["tasks"][1]["title"])

            # A brand-new worker later opens a fresh card without old finalized workers!
            self._write_worker(root, "fresh-job", {
                "name": "fresh-job", "engine": "grok", "model": "grok-4.7", "status": "running",
                "pid": os.getpid(), "notify_addr": "slack:channel:C1:900.1", "started_ms": 50_000,
                "last_activity": "reviewing diff",
            })
            mgr.reconcile(now_mono=51.0, now_ms=51_000)
            self.assertEqual(len(api.calls), 4)
            self.assertEqual(api.calls[-1]["op"], "post")
            self.assertNotEqual(api.calls[-1]["ts"], api.calls[0]["ts"])
            plan4 = api.calls[-1]["blocks"][0]
            self.assertEqual(len(plan4["tasks"]), 1)
            self.assertEqual(plan4["tasks"][0]["task_id"], "worker_fresh-job")
        finally:
            shutil.rmtree(root, ignore_errors=True)

    def test_worker_cards_mrkdwn_fallback_subsecond_suppression_and_crash_detection(self) -> None:
        root = Path(tempfile.mkdtemp(prefix="krill-wcard-edge-"))
        try:
            # 1) Sub-second worker that finishes before min_show_delay_secs never flashes a card.
            api = _FakeWorkerCardApi()
            mgr = slack_worker_cards.SlackWorkerCardManager(root, api, min_show_delay_secs=1.0)
            self._write_worker(root, "blink", {
                "name": "blink", "engine": "shell", "status": "running",
                "pid": os.getpid(), "notify_addr": "slack:dm:D1", "started_ms": 10_000,
            })
            mgr.reconcile(now_mono=10.0, now_ms=10_000)
            self.assertEqual(api.calls, [])
            self._write_worker(root, "blink", {
                "name": "blink", "engine": "shell", "status": "completed",
                "pid": os.getpid(), "notify_addr": "slack:dm:D1", "started_ms": 10_000, "duration_ms": 200,
            })
            mgr.reconcile(now_mono=10.4, now_ms=10_400)
            self.assertEqual(api.calls, [])
            self.assertFalse(mgr.has_active_workers)

            # 2) Workspace rejecting `plan` blocks degrades cleanly to mrkdwn AND catches dead-PID crash!
            fb_api = _FakeWorkerCardApi(reject_plan_blocks=True)
            fb_mgr = slack_worker_cards.SlackWorkerCardManager(root, fb_api, min_show_delay_secs=0.0)
            self._write_worker(root, "crashes", {
                "name": "crashes", "engine": "shell", "status": "running",
                "pid": os.getpid(), "notify_addr": "slack:dm:D2", "started_ms": 20_000,
                "last_activity": "compiling",
            })
            fb_mgr.reconcile(now_mono=20.0, now_ms=20_000)
            self.assertEqual(len(fb_api.calls), 1)
            self.assertIsNone(fb_api.calls[0]["blocks"])
            self.assertIn("⏳ crashes (shell) · compiling", fb_api.calls[0]["text"])

            # Process dies unexpectedly without finalizing meta.json -> card finalizes as error!
            self._write_worker(root, "crashes", {
                "name": "crashes", "engine": "shell", "status": "running",
                "pid": 99999999, "notify_addr": "slack:dm:D2", "started_ms": 20_000,
            })
            fb_mgr.reconcile(now_mono=25.0, now_ms=25_000)
            self.assertEqual(len(fb_api.calls), 2)
            self.assertEqual(fb_api.calls[-1]["op"], "update")
            self.assertIn("❌ crashes (shell) · exited unexpectedly", fb_api.calls[-1]["text"])
            self.assertFalse(fb_mgr.has_active_workers)
        finally:
            shutil.rmtree(root, ignore_errors=True)

    def test_participated_channel_thread_followups_route_without_retagging(self) -> None:
        root = Path(tempfile.mkdtemp(prefix="krill-thread-follow-"))
        try:
            threads_dir = root / "state" / "threads"
            threads_dir.mkdir(parents=True)
            (threads_dir / "t1.json").write_text(
                json.dumps({
                    "addr": "slack:channel:C0GEN:1700.100",
                    "updated_ms": 2000,
                }),
                encoding="utf-8",
            )
            (threads_dir / "t_dm.json").write_text(
                json.dumps({
                    "addr": "slack:dm:D0DM",
                    "updated_ms": 3000,
                }),
                encoding="utf-8",
            )
            loaded = set(slack_lib.load_participated_threads(root))
            self.assertEqual(loaded, {("C0GEN", "1700.100")})

            # 1) Untagged inline reply in participated channel thread -> routes directly (ambient=False)!
            ev_follow = {
                "type": "message",
                "channel": "C0GEN",
                "channel_type": "channel",
                "user": "U0OWNER",
                "ts": "1700.200",
                "thread_ts": "1700.100",
                "text": "what do you use for workers?",
            }
            routed = slack_lib.route_slack_event(
                ev_follow,
                bot_user_id="U0BOT1",
                bridge_channel_id=None,
                bot_allowlist={"U0BOT2"},
                owner_ids={"U0OWNER"},
                participated_threads=loaded,
            )
            self.assertIsNotNone(routed)
            norm, ch, ts = routed
            self.assertEqual((ch, ts), ("C0GEN", "1700.200"))
            self.assertEqual(norm["addr"], "slack:channel:C0GEN:1700.100")
            self.assertFalse(norm["ambient"])
            self.assertFalse(norm["addressed_to_other"])

            # 2) Top-level untagged message in same channel -> STILL ignored!
            ev_top = {
                "type": "message",
                "channel": "C0GEN",
                "channel_type": "channel",
                "user": "U0OWNER",
                "ts": "1700.300",
                "text": "unrelated channel chatter",
            }
            self.assertIsNone(
                slack_lib.route_slack_event(
                    ev_top, "U0BOT1", None, {"U0BOT2"}, owner_ids={"U0OWNER"}, participated_threads=loaded
                )
            )

            # 3) Untagged reply in a DIFFERENT thread -> STILL ignored!
            ev_other_thread = {
                "type": "message",
                "channel": "C0GEN",
                "channel_type": "channel",
                "user": "U0OWNER",
                "ts": "1700.400",
                "thread_ts": "1700.399",
                "text": "different thread",
            }
            self.assertIsNone(
                slack_lib.route_slack_event(
                    ev_other_thread, "U0BOT1", None, {"U0BOT2"}, owner_ids={"U0OWNER"}, participated_threads=loaded
                )
            )

            # 4) Reply in participated thread explicitly tagging ANOTHER user/bot -> ambient + addressed_to_other!
            ev_other_tag = {
                "type": "message",
                "channel": "C0GEN",
                "channel_type": "channel",
                "user": "U0OWNER",
                "ts": "1700.500",
                "thread_ts": "1700.100",
                "text": "<@U0BOT2> can you also check the SQL?",
            }
            routed_other = slack_lib.route_slack_event(
                ev_other_tag, "U0BOT1", None, {"U0BOT2"}, owner_ids={"U0OWNER"}, participated_threads=loaded
            )
            self.assertIsNotNone(routed_other)
            self.assertTrue(routed_other[0]["ambient"])
            self.assertTrue(routed_other[0]["addressed_to_other"])

            # 5) Another allowlisted bot replying WITHOUT tagging us -> STILL dropped (zero bot loops)!
            ev_bot = {
                "type": "message",
                "channel": "C0GEN",
                "channel_type": "channel",
                "user": "U0BOT2",
                "bot_id": "B0BOT2",
                "ts": "1700.600",
                "thread_ts": "1700.100",
                "text": "SQL looks fine.",
            }
            self.assertIsNone(
                slack_lib.route_slack_event(
                    ev_bot, "U0BOT1", None, {"U0BOT2"}, owner_ids={"U0OWNER"}, participated_threads=loaded
                )
            )
        finally:
            shutil.rmtree(root, ignore_errors=True)


class TestCodexWebSearch(unittest.TestCase):
    def test_codex_engine_enables_live_web_search_by_default_and_honors_opt_out(self) -> None:
        import shlex

        tmp = Path(tempfile.mkdtemp(prefix="krill-codex-search-"))
        try:
            argv_file = tmp / "argv.txt"
            shim = tmp / "fake-codex.sh"
            shim.write_text(
                "#!/bin/sh\n"
                f"printf '%s\\n' \"$*\" > {shlex.quote(str(argv_file))}\n"
                "cat >/dev/null\n"
                "printf '%s\\n' '{\"type\":\"thread.started\",\"thread_id\":\"sid-search-1\"}'\n"
                "printf '%s\\n' '{\"type\":\"item.completed\",\"item\":{\"type\":\"agent_message\",\"text\":\"ok\"}}'\n",
                encoding="utf-8",
            )
            shim.chmod(0o700)
            run_script = REPO / "plugins" / "engines" / "codex" / "run"

            def run_with(extra_env: dict[str, str]) -> str:
                env = os.environ.copy()
                for k in (
                    "KRILL_MODEL",
                    "KRILL_EFFORT",
                    "KRILL_SERVICE_TIER",
                    "KRILL_SESSION_ID",
                    "CODEX_WEB_SEARCH",
                    "KRILL_WEB_SEARCH",
                ):
                    env.pop(k, None)
                env["CODEX_BIN"] = str(shim)
                env["KRILL_WORKDIR"] = str(tmp)
                env.update(extra_env)
                out = subprocess.check_output([str(run_script)], input="hello", env=env, text=True)
                self.assertEqual(json.loads(out)["response"], "ok")
                return argv_file.read_text(encoding="utf-8").strip()

            # 1) Fresh turn: top-level `--search` before `exec` by default
            fresh_argv = run_with({})
            self.assertTrue(fresh_argv.startswith("--search exec "), fresh_argv)

            # 2) Resumed turn: top-level `--search` before `exec resume <sid>`
            resume_argv = run_with({"KRILL_SESSION_ID": "sid-search-1"})
            self.assertTrue(resume_argv.startswith("--search exec resume sid-search-1 "), resume_argv)

            # 3) Opt-out via CODEX_WEB_SEARCH or KRILL_WEB_SEARCH
            optout1 = run_with({"CODEX_WEB_SEARCH": "0"})
            self.assertTrue(optout1.startswith("exec "), optout1)
            self.assertNotIn("--search", optout1)

            optout2 = run_with({"KRILL_WEB_SEARCH": "disabled"})
            self.assertTrue(optout2.startswith("exec "), optout2)
            self.assertNotIn("--search", optout2)
        finally:
            shutil.rmtree(tmp, ignore_errors=True)


class TestSlackSandboxLinks(unittest.TestCase):
    def test_resolve_sandbox_links_uploads_once_preserves_code_and_blocks_secrets(self) -> None:
        sys.path.insert(0, str(REPO / "plugins" / "comms" / "slack"))
        import slack_lib  # type: ignore

        tmp = Path(tempfile.mkdtemp(prefix="krill-sandbox-links-"))
        try:
            img = tmp / "concepts.png"
            img.write_bytes(b"\x89PNG\r\n\x1a\nfake-png-bytes")
            bare_file = tmp / "chart.jpg"
            bare_file.write_bytes(b"\xff\xd8\xff\xe0fake-jpg")
            secret_env = tmp / ".env"
            secret_env.write_text("SLACK_BOT_TOKEN=xoxb-secret\n", encoding="utf-8")
            secret_link = tmp / "innocent.png"
            secret_link.symlink_to(secret_env)
            auth_file = tmp / "auth.json"
            auth_file.write_text('{"token":"secret"}', encoding="utf-8")

            uploads: list[tuple[str, str | None, Path, str | None]] = []

            class FakeApi:
                def upload_file(self, target, source, *, filename=None, title=None, initial_comment=None):
                    uploads.append((target.channel, target.thread_ts, Path(source), title))
                    name = Path(source).name
                    return {
                        "posted": True,
                        "file_id": f"F_{name}",
                        "filename": name,
                        "files": [{"permalink": f"https://team.slack.com/files/UBOT/F_{name}/{name}"}],
                    }

            target = slack_lib.SlackTarget(channel="C0TEST", thread_ts="1700.123")
            api = FakeApi()

            # 1) Markdown image + duplicate download link + bare URL with trailing period + code spans/fences
            raw = (
                f"Here are the mockups:\n"
                f"![UI mockups](sandbox:{img})\n"
                f"[Download full-res](sandbox:{img})\n"
                f"Also see sandbox:{bare_file}.\n"
                f"Keep inline `sandbox:{img}` untouched.\n"
                f"```\nsandbox:{bare_file}\n```\n"
            )
            rewritten = slack_lib.resolve_sandbox_links(api, target, raw)

            # Uploaded concepts.png ONCE (deduped) and chart.jpg ONCE (code fence ignored)
            self.assertEqual(len(uploads), 2, uploads)
            self.assertEqual(uploads[0][:3], ("C0TEST", "1700.123", img))
            self.assertEqual(uploads[0][3], "UI mockups")
            self.assertEqual(uploads[1][:3], ("C0TEST", "1700.123", bare_file))

            self.assertIn(f"[UI mockups](https://team.slack.com/files/UBOT/F_concepts.png/concepts.png)", rewritten)
            self.assertIn(f"[Download full-res](https://team.slack.com/files/UBOT/F_concepts.png/concepts.png)", rewritten)
            self.assertNotIn("![UI mockups]", rewritten)
            self.assertIn("Also see https://team.slack.com/files/UBOT/F_chart.jpg/chart.jpg.", rewritten)
            self.assertIn(f"`sandbox:{img}`", rewritten)
            self.assertIn(f"```\nsandbox:{bare_file}\n```", rewritten)

            # Renders cleanly to Slack mrkdwn links
            mrkdwn = slack_lib.to_slack_mrkdwn(rewritten)
            self.assertIn("<https://team.slack.com/files/UBOT/F_concepts.png/concepts.png|UI mockups>", mrkdwn)

            # 2) Sensitive files (.env, symlink to .env, auth.json) and missing paths are NEVER uploaded
            uploads.clear()
            bad = (
                f"[env](sandbox:{secret_env}) "
                f"![sneaky](sandbox:{secret_link}) "
                f"sandbox:{auth_file} "
                f"![missing](sandbox:{tmp / 'nope.png'})"
            )
            out_bad = slack_lib.resolve_sandbox_links(api, target, bad)
            self.assertEqual(uploads, [])
            self.assertEqual(out_bad, bad)

            # 3) Upload error degrades gracefully without throwing
            class FailingApi:
                def upload_file(self, *args, **kwargs):
                    raise RuntimeError("slack 500")

            fail_txt = f"![pic](sandbox:{img})"
            self.assertEqual(slack_lib.resolve_sandbox_links(FailingApi(), target, fail_txt), fail_txt)

            # 4) Slack plugin prompt_hint explicitly warns against sandbox:/ and directs to upload
            manifest = json.loads((REPO / "plugins" / "comms" / "slack" / "plugin.json").read_text(encoding="utf-8"))
            hint = manifest.get("prompt_hint", "")
            self.assertIn("sandbox:/", hint)
            self.assertIn("upload", hint)
        finally:
            shutil.rmtree(tmp, ignore_errors=True)


if __name__ == "__main__":
    unittest.main()
