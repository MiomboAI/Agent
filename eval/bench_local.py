#!/usr/bin/env python3
"""Deterministic $0 local system & engine micro-benchmark suite for Krill.

Runs against a local HTTP/1.1 chunked SSE mock server (zero network, zero API credits).
Measures:
  A. Cold kernel boot, warm 0-tool ping latency & peak RSS (VmHWM)
  B. Idle CPU usage over 3.0s (proves OS inotify/kqueue DirWatcher = 0.00% idle CPU)
  C. HTTP/1.1 Keep-Alive TCP socket reuse across 5 chunked SSE turns
  D. 10-step sequential bash tool loop (latency, ms/step, peak RSS)
  E. 4-way concurrent 200ms bash batch (parallel tool execution)
  F. 1.5 MB stdout spool + end-needle preservation without memory blowup
  G. 150-turn / ~340 KB history + 5 tool steps (compact checkpoint I/O & RSS)
  H. 10x `krill ctl status` in-process zero-fork fast-path
  I. 16-address concurrent fan-out + SQLite FTS5 memory query latency

Pass `--compare-freehand` (with `BENCH_FREEHAND_SRC` pointing at Freehand's `src/`
directory) to also run matching Freehand rows side-by-side.
"""

from __future__ import annotations

import argparse
import concurrent.futures
import json
import os
import re
import shutil
import signal
import subprocess
import sys
import tempfile
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_KRILL_BIN = Path(
    os.environ.get("BENCH_KRILL_BIN", str(REPO_ROOT / "target" / "release" / "krill"))
)
CLK_TCK = os.sysconf("SC_CLK_TCK") if hasattr(os, "sysconf") else 100


def read_vm_hwm_kb(pid: int) -> int:
    try:
        for line in Path(f"/proc/{pid}/status").read_text(encoding="utf-8").splitlines():
            if line.startswith("VmHWM:"):
                return int(line.split()[1])
    except Exception:
        pass
    return 0


def read_proc_cpu_ticks(pid: int) -> int:
    """Return total user+sys CPU ticks for `pid` from `/proc/<pid>/stat`."""
    try:
        raw = Path(f"/proc/{pid}/stat").read_text(encoding="utf-8")
        # Skip past `(comm)` which may contain spaces/parens.
        after = raw[raw.rfind(")") + 2 :].split()
        utime = int(after[11])
        stime = int(after[12])
        return utime + stime
    except Exception:
        return 0


class ScriptedOpenAIServer:
    """Thread-safe HTTP/1.1 chunked SSE mock server tracking TCP connection reuse."""

    def __init__(self, *, keep_alive: bool = True) -> None:
        self.lock = threading.Lock()
        self.requests: list[dict[str, Any]] = []
        self.client_ports: set[int] = set()
        self.handler_fn: Any = None
        self.keep_alive = keep_alive
        outer = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"
            disable_nagle_algorithm = True

            def log_message(self, _fmt: str, *_args: Any) -> None:
                pass

            def handle_one_request(self) -> None:
                try:
                    super().handle_one_request()
                except (ConnectionResetError, BrokenPipeError):
                    self.close_connection = True

            def do_POST(self) -> None:
                length = int(self.headers.get("Content-Length", "0"))
                raw = self.rfile.read(length)
                body = json.loads(raw.decode("utf-8"))
                with outer.lock:
                    idx = len(outer.requests)
                    outer.requests.append(
                        {
                            "path": self.path,
                            "headers": dict(self.headers),
                            "body": body,
                            "raw_bytes": len(raw),
                        }
                    )
                    outer.client_ports.add(int(self.client_address[1]))
                    fn = outer.handler_fn

                chunks = fn(idx, body)
                if outer.keep_alive:
                    self.send_response(200)
                    self.send_header("Content-Type", "text/event-stream")
                    self.send_header("Cache-Control", "no-cache")
                    self.send_header("Transfer-Encoding", "chunked")
                    self.send_header("Connection", "keep-alive")
                    self.end_headers()
                    for item in chunks:
                        if isinstance(item, tuple):
                            delay_s, payload = item
                            if delay_s > 0:
                                time.sleep(delay_s)
                        else:
                            payload = item
                        data = (
                            b"data: [DONE]\n\n"
                            if payload == "[DONE]"
                            else f"data: {json.dumps(payload)}\n\n".encode("utf-8")
                        )
                        self.wfile.write(f"{len(data):x}\r\n".encode("ascii") + data + b"\r\n")
                        self.wfile.flush()
                    self.wfile.write(b"0\r\n\r\n")
                    self.wfile.flush()
                else:
                    self.close_connection = True
                    self.send_response(200)
                    self.send_header("Content-Type", "text/event-stream")
                    self.send_header("Cache-Control", "no-cache")
                    self.send_header("Connection", "close")
                    self.end_headers()
                    for item in chunks:
                        if isinstance(item, tuple):
                            delay_s, payload = item
                            if delay_s > 0:
                                time.sleep(delay_s)
                        else:
                            payload = item
                        data = (
                            b"data: [DONE]\n\n"
                            if payload == "[DONE]"
                            else f"data: {json.dumps(payload)}\n\n".encode("utf-8")
                        )
                        self.wfile.write(data)
                        self.wfile.flush()

        self.httpd = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.port = self.httpd.server_address[1]
        self.url = f"http://127.0.0.1:{self.port}/v1"
        self.thread = threading.Thread(target=self.httpd.serve_forever, daemon=True)
        self.thread.start()

    def reset(self, handler_fn: Any) -> None:
        with self.lock:
            self.requests = []
            self.client_ports = set()
            self.handler_fn = handler_fn

    def stop(self) -> None:
        self.httpd.shutdown()
        self.httpd.server_close()


def sse_text(text: str, prompt_toks: int = 500, comp_toks: int = 12, cached_toks: int = 0) -> list[Any]:
    return [
        {
            "id": "chatcmpl-1",
            "object": "chat.completion.chunk",
            "model": "mock-model",
            "choices": [{"index": 0, "delta": {"role": "assistant", "content": text}, "finish_reason": None}],
        },
        {
            "id": "chatcmpl-1",
            "object": "chat.completion.chunk",
            "model": "mock-model",
            "choices": [{"index": 0, "delta": {}, "finish_reason": "stop"}],
            "usage": {
                "prompt_tokens": prompt_toks,
                "completion_tokens": comp_toks,
                "prompt_tokens_details": {"cached_tokens": cached_toks},
            },
        },
        "[DONE]",
    ]


def sse_tool_calls(calls: list[tuple[str, str, dict[str, Any]]], delay_between: float = 0.0) -> list[Any]:
    chunks: list[Any] = []
    for idx, (call_id, name, args) in enumerate(calls):
        args_json = json.dumps(args)
        chunks.append(
            (
                delay_between if idx > 0 else 0.0,
                {
                    "id": "chatcmpl-tc",
                    "object": "chat.completion.chunk",
                    "model": "mock-model",
                    "choices": [
                        {
                            "index": 0,
                            "delta": {
                                "role": "assistant" if idx == 0 else None,
                                "tool_calls": [
                                    {
                                        "index": idx,
                                        "id": call_id,
                                        "type": "function",
                                        "function": {"name": name, "arguments": args_json},
                                    }
                                ],
                            },
                            "finish_reason": None,
                        }
                    ],
                },
            )
        )
    chunks.append(
        (
            delay_between if len(calls) > 1 and delay_between > 0 else 0.0,
            {
                "id": "chatcmpl-tc",
                "object": "chat.completion.chunk",
                "model": "mock-model",
                "choices": [{"index": 0, "delta": {}, "finish_reason": "tool_calls"}],
                "usage": {
                    "prompt_tokens": 600,
                    "completion_tokens": 30,
                    "prompt_tokens_details": {"cached_tokens": 400},
                },
            },
        )
    )
    chunks.append("[DONE]")
    return chunks


class KrillBenchRunner:
    def __init__(
        self,
        krill_bin: Path,
        api_url: str,
        preseed_messages: list[dict[str, Any]] | None = None,
    ) -> None:
        self.tmp = Path(tempfile.mkdtemp(prefix="bench_krill_"))
        for sub in ("state/inbox", "state/outbox/cli", "state/threads", "state/sessions", "state/memory", "run"):
            (self.tmp / sub).mkdir(parents=True, exist_ok=True)

        if preseed_messages is not None:
            sid = "api-preseed-1"
            addr = "cli:bench"
            # FNV-1a 64-bit hash matching src/store/spools.rs
            h = 0xCBF29CE484222325
            for b in addr.encode("utf-8"):
                h ^= b
                h = (h * 0x100000001B3) & 0xFFFFFFFFFFFFFFFF
            (self.tmp / "state" / "threads" / f"{h:016x}.json").write_text(
                json.dumps({"addr": addr, "session_id": sid, "last_model": "mock-model", "updated_ms": int(time.time() * 1000)}),
                encoding="utf-8",
            )
            (self.tmp / "state" / "sessions" / f"{sid}.json").write_text(
                json.dumps({"system": "Bench system prompt.", "messages": preseed_messages}),
                encoding="utf-8",
            )

        (self.tmp / ".env").write_text(
            f"KRILL_ENGINE=openai\n"
            f"KRILL_API_URL={api_url}\n"
            f"KRILL_API_KEY=mock-key\n"
            f"KRILL_MODEL=mock-model\n"
            f"KRILL_MAX_HISTORY_CHARS=2000000\n"
            f"KRILL_MAX_TOOL_STEPS=60\n",
            encoding="utf-8",
        )
        env = {**os.environ, "KRILL_ROOT": str(self.tmp), "KRILL_PLUGINS_DIR": str(REPO_ROOT / "plugins")}
        self.t_boot0 = time.perf_counter()
        self.proc = subprocess.Popen(
            [str(krill_bin), "kernel"],
            cwd=str(self.tmp),
            env=env,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.PIPE,
        )
        ready = self.tmp / "run" / "ready"
        deadline = time.perf_counter() + 5.0
        while not ready.exists() and time.perf_counter() < deadline:
            time.sleep(0.002)
        if not ready.exists():
            raise RuntimeError("krill kernel did not become ready within 5s")
        self.boot_ms = (time.perf_counter() - self.t_boot0) * 1000.0
        self._out_lock = threading.Lock()
        self._seen_out: set[Path] = set()

    def submit_turn(self, prompt: str, addr: str = "cli:bench") -> tuple[str, float]:
        ev_id = f"ev-{int(time.time() * 1e6)}-{threading.get_ident()}"
        ev_path = self.tmp / "state" / "inbox" / f"{ev_id}.json"
        tmp_path = self.tmp / "state" / "inbox" / f".{ev_id}.tmp"
        tmp_path.write_text(
            json.dumps(
                {
                    "id": ev_id,
                    "addr": addr,
                    "kind": "message",
                    "sender": "bench",
                    "text": prompt,
                    "ts_ms": int(time.time() * 1000),
                }
            ),
            encoding="utf-8",
        )
        t0 = time.perf_counter()
        tmp_path.rename(ev_path)
        return ev_id, t0

    def run_turn(self, prompt: str, addr: str = "cli:bench") -> tuple[str, float, int]:
        out_dir = self.tmp / "state" / "outbox" / "cli"
        _, t0 = self.submit_turn(prompt, addr=addr)
        deadline = time.perf_counter() + 30.0
        while time.perf_counter() < deadline:
            for p in sorted(out_dir.iterdir()):
                if p.name.startswith("."):
                    continue
                with self._out_lock:
                    if p in self._seen_out:
                        continue
                try:
                    data = json.loads(p.read_text(encoding="utf-8"))
                except Exception:
                    continue
                if data.get("addr") != addr:
                    continue
                with self._out_lock:
                    self._seen_out.add(p)
                if data.get("partial"):
                    continue
                dt_ms = (time.perf_counter() - t0) * 1000.0
                return str(data.get("text") or ""), dt_ms, read_vm_hwm_kb(self.proc.pid)
            time.sleep(0.001)
        raise TimeoutError(f"krill timed out waiting for outbox ({addr})")

    def close(self) -> tuple[int, str]:
        hwm = read_vm_hwm_kb(self.proc.pid)
        if self.proc.poll() is None:
            self.proc.send_signal(signal.SIGTERM)
        _, stderr = self.proc.communicate(timeout=5)
        shutil.rmtree(self.tmp, ignore_errors=True)
        return hwm, stderr.decode("utf-8", errors="replace")


def run_freehand_warm(
    fh_src: Path,
    api_url: str,
    prompt: str,
    workdir: Path,
    preseed_messages: list[dict[str, Any]] | None = None,
) -> tuple[str, float, int]:
    sess = Path(tempfile.mkdtemp(prefix="bench_fhw_"))
    try:
        (sess / "config.json").write_text(
            json.dumps(
                {
                    "provider": "openai-chat",
                    "model": "mock-model",
                    "api_base": api_url,
                    "api_key_env": "OPENAI_API_KEY",
                    "stream": True,
                }
            ),
            encoding="utf-8",
        )
        shutil.copyfile(fh_src / "freehand" / "prompt.md", sess / "prompt.md")
        if preseed_messages is not None:
            (sess / ".state").mkdir(exist_ok=True)
            (sess / "transcript.json").write_text(json.dumps({"items": preseed_messages}), encoding="utf-8")
            (sess / ".state" / "meta.json").write_text(
                json.dumps(
                    {
                        "turn": len(preseed_messages) // 2,
                        "t0": time.time() - 60,
                        "status": "idle",
                        "model_calls": 0,
                        "input_tokens": 0,
                        "cached_tokens": 0,
                        "cache_write_tokens": 0,
                        "output_tokens": 0,
                        "reasoning_tokens": 0,
                        "cost_usd": 0.0,
                        "cost_known": False,
                        "last_context_tokens": 0,
                        "bash_calls": 0,
                        "restarts": 0,
                        "crashes": 0,
                        "transcript_edits": 0,
                        "config_reloads": 0,
                        "prompt_reloads": 0,
                    }
                ),
                encoding="utf-8",
            )
        code = (
            "import json, time\n"
            "from pathlib import Path\n"
            "from freehand.runtime.agent import Agent\n"
            f"ag = Agent(Path({str(sess)!r}))\n"
            "ag.start()\n"
            "t0 = time.perf_counter()\n"
            f"status, summary = ag.submit({prompt!r})\n"
            "dt_ms = (time.perf_counter() - t0) * 1000.0\n"
            "hwm = 0\n"
            "for ln in Path('/proc/self/status').read_text().splitlines():\n"
            "    if ln.startswith('VmHWM:'):\n"
            "        hwm = int(ln.split()[1])\n"
            "print(json.dumps({'status': status, 'summary': summary, 'dt_ms': dt_ms, 'hwm_kb': hwm}))\n"
        )
        env = {**os.environ, "PYTHONPATH": str(fh_src), "FREEHAND_SESSION": str(sess), "OPENAI_API_KEY": "mock-key"}
        proc = subprocess.run(["python3", "-c", code], cwd=str(workdir), env=env, capture_output=True, text=True, timeout=30)
        if proc.returncode != 0:
            raise RuntimeError(f"Freehand warm failed: {proc.stderr[-300:]}")
        out = json.loads(proc.stdout.strip().splitlines()[-1])
        return out["summary"], float(out["dt_ms"]), int(out["hwm_kb"])
    finally:
        shutil.rmtree(sess, ignore_errors=True)


def main() -> None:
    ap = argparse.ArgumentParser(description="Deterministic $0 Krill system & loop micro-benchmark suite")
    ap.add_argument("--krill-bin", type=Path, default=DEFAULT_KRILL_BIN, help="Path to krill binary")
    ap.add_argument("--compare-freehand", action="store_true", help="Also benchmark Freehand when BENCH_FREEHAND_SRC exists")
    ap.add_argument("--freehand-src", type=Path, default=Path(os.environ.get("BENCH_FREEHAND_SRC", "")))
    args = ap.parse_args()

    args.krill_bin = args.krill_bin.resolve()
    if not args.krill_bin.is_file():
        sys.exit(f"krill binary not found at {args.krill_bin} — run `cargo build --release` first")

    fh_src = args.freehand_src if (args.compare_freehand and str(args.freehand_src) and args.freehand_src.is_dir()) else None
    srv = ScriptedOpenAIServer(keep_alive=True)
    work = Path(tempfile.mkdtemp(prefix="bench_work_"))
    results: dict[str, Any] = {
        "binary": str(args.krill_bin),
        "binary_size_mb": round(args.krill_bin.stat().st_size / (1024 * 1024), 2),
    }

    try:
        # A & C. Cold boot, 5x warm ping, and HTTP/1.1 chunked SSE keep-alive TCP socket reuse
        srv.reset(lambda idx, body: sse_text("PONG"))
        kr = KrillBenchRunner(args.krill_bin, srv.url)
        a_times = []
        for i in range(5):
            _, dt, _ = kr.run_turn(f"ping {i}", addr="cli:ping_reuse")
            a_times.append(dt)
        keepalive_sockets = len(srv.client_ports)
        req0 = srv.requests[0]

        # B. Idle CPU over 3.0s (proving OS DirWatcher wakes 0 times while idle)
        time.sleep(0.15)  # let post-turn flush settle
        t_idle0 = time.perf_counter()
        ticks0 = read_proc_cpu_ticks(kr.proc.pid)
        time.sleep(3.0)
        ticks1 = read_proc_cpu_ticks(kr.proc.pid)
        idle_wall = time.perf_counter() - t_idle0
        idle_cpu_pct = round(100.0 * ((ticks1 - ticks0) / CLK_TCK) / idle_wall, 3)
        a_hwm, _ = kr.close()

        results["A_ping_and_boot"] = {
            "krill_boot_ms": round(kr.boot_ms, 2),
            "krill_warm_median_ms": round(sorted(a_times)[len(a_times) // 2], 2),
            "krill_hwm_mb": round(a_hwm / 1024.0, 2),
            "wire_turn1_bytes": req0["raw_bytes"],
            "wire_tools": [t["function"]["name"] for t in req0["body"].get("tools", [])],
            "wire_max_tokens": req0["body"].get("max_tokens") or req0["body"].get("max_completion_tokens"),
        }
        results["B_idle_cpu_3s"] = {
            "cpu_ticks_delta": ticks1 - ticks0,
            "idle_cpu_pct": idle_cpu_pct,
        }
        results["C_keepalive_chunked_sse"] = {
            "turns": 5,
            "unique_tcp_connections": keepalive_sockets,
            "reused_single_socket": keepalive_sockets == 1,
        }
        if fh_src is not None:
            srv.reset(lambda idx, body: sse_text("PONG"))
            fh_times, fh_hwms = [], []
            for i in range(5):
                _, dt, hwm = run_freehand_warm(fh_src, srv.url, f"ping {i}", work)
                fh_times.append(dt)
                fh_hwms.append(hwm)
            results["A_ping_and_boot"]["freehand_warm_median_ms"] = round(sorted(fh_times)[len(fh_times) // 2], 2)
            results["A_ping_and_boot"]["freehand_warm_hwm_mb"] = round(sorted(fh_hwms)[len(fh_hwms) // 2] / 1024.0, 2)

        # D. 10-step sequential bash tool loop
        def ten_step_handler(idx: int, _body: dict[str, Any]) -> list[Any]:
            if idx < 10:
                return sse_tool_calls([(f"call_{idx}", "bash", {"command": f"echo step-{idx}"})])
            return sse_text("ALL_10_DONE")

        srv.reset(ten_step_handler)
        kr = KrillBenchRunner(args.krill_bin, srv.url)
        _, k_10_ms, k_10_hwm = kr.run_turn("run 10 steps")
        kr.close()
        results["D_10step_bash"] = {
            "krill_ms": round(k_10_ms, 1),
            "krill_ms_per_step": round(k_10_ms / 10.0, 2),
            "krill_hwm_mb": round(k_10_hwm / 1024.0, 2),
            "api_calls": len(srv.requests),
        }
        if fh_src is not None:
            srv.reset(ten_step_handler)
            _, fh_10_ms, fh_10_hwm = run_freehand_warm(fh_src, srv.url, "run 10 steps", work)
            results["D_10step_bash"]["freehand_warm_ms"] = round(fh_10_ms, 1)
            results["D_10step_bash"]["freehand_warm_hwm_mb"] = round(fh_10_hwm / 1024.0, 2)

        # E. 4 concurrent 200ms bash calls in ONE response (50ms stream gap)
        def batch4_handler(idx: int, _body: dict[str, Any]) -> list[Any]:
            if idx == 0:
                return sse_tool_calls(
                    [(f"par_{i}", "bash", {"command": f"sleep 0.2 && echo job-{i}"}) for i in range(4)],
                    delay_between=0.05,
                )
            return sse_text("BATCH_DONE")

        srv.reset(batch4_handler)
        kr = KrillBenchRunner(args.krill_bin, srv.url)
        _, k_par_ms, _ = kr.run_turn("run 4 jobs")
        kr.close()
        results["E_4parallel_200ms_stream50ms"] = {"krill_ms": round(k_par_ms, 1)}
        if fh_src is not None:
            srv.reset(batch4_handler)
            _, fh_par_ms, _ = run_freehand_warm(fh_src, srv.url, "run 4 jobs", work)
            results["E_4parallel_200ms_stream50ms"]["freehand_warm_ms"] = round(fh_par_ms, 1)
            results["E_4parallel_200ms_stream50ms"]["speedup"] = round(fh_par_ms / k_par_ms, 2)

        # F. 1.5 MB stdout spool + end-needle preservation
        needle = "NEEDLE_AT_VERY_END_4242"
        big_cmd = f"python3 -c 'print(\"HEAD_MARKER\\n\" + (\"x\"*99 + \"\\n\")*15000 + \"{needle}\")'"

        def big_out_handler(idx: int, _body: dict[str, Any]) -> list[Any]:
            if idx == 0:
                return sse_tool_calls([("big_1", "bash", {"command": big_cmd})])
            return sse_text("CHECKED_BIG")

        srv.reset(big_out_handler)
        kr = KrillBenchRunner(args.krill_bin, srv.url)
        _, k_big_ms, k_big_hwm = kr.run_turn("run big output")
        tool_msg = [m for m in srv.requests[1]["body"]["messages"] if m.get("role") == "tool"][-1]["content"]
        m_path = re.search(r"saved at ([^\s\])]+)", tool_msg)
        saved_has_needle = bool(m_path and Path(m_path.group(1)).is_file() and needle in Path(m_path.group(1)).read_text(errors="replace"))
        kr.close()
        results["F_1_5MB_stdout_spool"] = {
            "krill_ms": round(k_big_ms, 1),
            "krill_hwm_mb": round(k_big_hwm / 1024.0, 2),
            "tool_result_chars": len(tool_msg),
            "model_saw_end_needle": needle in tool_msg,
            "spool_file_has_end_needle": saved_has_needle,
        }

        # G. 150-turn / ~340 KB history + 5 tool steps (compact checkpoint I/O)
        preseed = []
        filler = "A" * 1000
        for i in range(150):
            preseed.append({"role": "user", "content": f"Turn {i}: {filler}"})
            preseed.append({"role": "assistant", "content": f"Reply {i}: {filler}"})

        def five_step_handler(idx: int, _body: dict[str, Any]) -> list[Any]:
            if idx < 5:
                return sse_tool_calls([(f"hist_{idx}", "bash", {"command": f"echo h-{idx}"})])
            return sse_text("HIST_DONE")

        srv.reset(five_step_handler)
        kr = KrillBenchRunner(args.krill_bin, srv.url, preseed_messages=preseed)
        _, k_hist_ms, k_hist_hwm = kr.run_turn("5 steps on big history")
        sess_file = kr.tmp / "state" / "sessions" / "api-preseed-1.json"
        sess_bytes = sess_file.stat().st_size if sess_file.is_file() else 0
        kr.close()
        results["G_150turns_340KB_5steps"] = {
            "preseed_json_kb": round(len(json.dumps(preseed)) / 1024.0, 1),
            "saved_compact_kb": round(sess_bytes / 1024.0, 1),
            "krill_ms": round(k_hist_ms, 1),
            "krill_hwm_mb": round(k_hist_hwm / 1024.0, 2),
        }
        if fh_src is not None:
            srv.reset(five_step_handler)
            _, fh_hist_ms, fh_hist_hwm = run_freehand_warm(fh_src, srv.url, "5 steps on big history", work, preseed_messages=preseed)
            results["G_150turns_340KB_5steps"]["freehand_warm_ms"] = round(fh_hist_ms, 1)
            results["G_150turns_340KB_5steps"]["freehand_warm_hwm_mb"] = round(fh_hist_hwm / 1024.0, 2)

        # H. 10x `krill ctl status` in-process zero-fork fast-path
        def ctl_handler(idx: int, _body: dict[str, Any]) -> list[Any]:
            if idx < 10:
                return sse_tool_calls([(f"ctl_{idx}", "bash", {"command": "krill ctl status"})])
            return sse_text("CTL_DONE")

        srv.reset(ctl_handler)
        kr = KrillBenchRunner(args.krill_bin, srv.url)
        _, k_ctl_ms, _ = kr.run_turn("run ctl 10x")
        kr.close()
        results["H_10x_krill_ctl_status"] = {
            "krill_in_process_ms": round(k_ctl_ms, 1),
            "krill_ms_per_call": round(k_ctl_ms / 10.0, 2),
        }

        # I. 16-address concurrent fan-out + SQLite FTS5 memory query latency
        srv.reset(lambda idx, body: sse_text(f"FANOUT_OK_{idx}"))
        kr = KrillBenchRunner(args.krill_bin, srv.url)
        t_fan0 = time.perf_counter()
        with concurrent.futures.ThreadPoolExecutor(max_workers=16) as pool:
            futs = [pool.submit(kr.run_turn, f"fanout token_{i} payload", f"cli:fan{i}") for i in range(16)]
            fan_outs = [f.result() for f in futs]
        fan_total_ms = (time.perf_counter() - t_fan0) * 1000.0
        fan_hwm = read_vm_hwm_kb(kr.proc.pid)

        # Benchmark L1 SQLite FTS5 search over the kernel's L2 events.jsonl
        mem_ctl = REPO_ROOT / "plugins" / "memory" / "ctl"
        t_mem0 = time.perf_counter()
        mem_out = json.loads(
            subprocess.check_output(
                [str(mem_ctl), "search", "token_7"],
                env={**os.environ, "KRILL_ROOT": str(kr.tmp)},
                text=True,
                timeout=10,
            )
        )
        mem_cold_ms = (time.perf_counter() - t_mem0) * 1000.0
        t_mem1 = time.perf_counter()
        subprocess.check_output(
            [str(mem_ctl), "search", "token_7"],
            env={**os.environ, "KRILL_ROOT": str(kr.tmp)},
            text=True,
            timeout=10,
        )
        mem_warm_ms = (time.perf_counter() - t_mem1) * 1000.0
        kr.close()

        results["I_16addr_fanout_and_memory_fts5"] = {
            "addresses": len(fan_outs),
            "fanout_wall_ms": round(fan_total_ms, 1),
            "fanout_hwm_mb": round(fan_hwm / 1024.0, 2),
            "memory_fts5_matches": mem_out.get("count"),
            "memory_cold_sync_search_ms": round(mem_cold_ms, 1),
            "memory_warm_search_ms": round(mem_warm_ms, 1),
        }

        print(json.dumps(results, indent=2))
    finally:
        srv.stop()
        shutil.rmtree(work, ignore_errors=True)


if __name__ == "__main__":
    main()
