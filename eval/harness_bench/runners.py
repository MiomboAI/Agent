"""Symmetric isolated runners for Krill, Microsoft Freehand, and OpenClaw."""

from __future__ import annotations

import json
import os
import shutil
import signal
import subprocess
import tempfile
import threading
import time
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
DEFAULT_KRILL_BIN = Path(
    os.environ.get("BENCH_KRILL_BIN", str(REPO_ROOT / "target" / "release" / "krill"))
)
DEFAULT_FREEHAND_SRC = Path(
    os.environ.get(
        "BENCH_FREEHAND_SRC",
        str(REPO_ROOT.parent / "freehand" / "src"),
    )
)


def run_krill(
    proxy_url: str,
    model: str,
    ws: Path,
    prompts: list[str],
    *,
    krill_bin: Path = DEFAULT_KRILL_BIN,
    timeout_s: float = 120.0,
    max_steps: int = 40,
    extra_env: dict[str, str] | None = None,
    harness_cfg: dict[str, object] | None = None,
    interrupt_spec: dict[str, object] | None = None,
) -> tuple[list[str], float, str | None]:
    """Run a multi-turn task against Krill (`krill kernel`) inside workspace `ws`."""
    root = Path(tempfile.mkdtemp(prefix="hb_krill_"))
    for sub in ("state/inbox", "state/outbox/cli", "state/threads", "state/sessions", "state/memory", "run"):
        (root / sub).mkdir(parents=True, exist_ok=True)

    if harness_cfg:
        skills = harness_cfg.get("skills")
        if isinstance(skills, dict):
            for sname, body in skills.items():
                sdir = root / "skills" / str(sname)
                sdir.mkdir(parents=True, exist_ok=True)
                (sdir / "SKILL.md").write_text(str(body), encoding="utf-8")
        mcp_servers = harness_cfg.get("mcp_servers")
        if isinstance(mcp_servers, dict) and mcp_servers:
            (root / "mcp.json").write_text(
                json.dumps({"mcpServers": mcp_servers}, indent=2), encoding="utf-8"
            )

    env_lines = [
        "KRILL_ENGINE=openai",
        f"KRILL_API_URL={proxy_url}",
        "KRILL_API_KEY=proxy-key",
        f"KRILL_MODEL={model}",
        f"KRILL_MAX_TOOL_STEPS={max_steps}",
        f"KRILL_TURN_TIMEOUT_SECS={int(timeout_s)}",
    ]
    if extra_env:
        for k, v in extra_env.items():
            env_lines.append(f"{k}={v}")
    (root / ".env").write_text("\n".join(env_lines) + "\n", encoding="utf-8")

    env = {
        **os.environ,
        "KRILL_ROOT": str(root),
        "KRILL_WORKDIR": str(ws),
        "KRILL_WORKERS_NATIVE_ONLY": "1",
    }
    proc = subprocess.Popen(
        [str(krill_bin), "kernel"],
        cwd=str(ws),
        env=env,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.PIPE,
    )
    try:
        ready = root / "run" / "ready"
        t_boot = time.perf_counter()
        while not ready.exists() and time.perf_counter() - t_boot < 5.0:
            if proc.poll() is not None:
                stderr = (proc.stderr.read() if proc.stderr else b"").decode("utf-8", "replace")
                return [], 0.0, f"kernel exited early rc={proc.returncode}: {stderr[:240]}"
            time.sleep(0.005)
        if not ready.exists():
            return [], 0.0, "kernel failed to write run/ready within 5s"

        out_dir = root / "state" / "outbox" / "cli"
        seen = set(out_dir.iterdir())
        replies: list[str] = []
        timings: list[dict[str, float]] = []
        timings_path = ws.parent / f".turn_timings_{ws.name}.json"
        cancel_meta_path = ws.parent / f".cancel_meta_{ws.name}.json"
        worker_meta_path = ws.parent / f".worker_meta_{ws.name}.json"
        cancel_meta: dict[str, object] = {"triggered": False, "cancel_latency_ms": None}
        t0 = time.perf_counter()
        for i, prompt in enumerate(prompts):
            # Drain any unsolicited async/proactive outbox replies (e.g. worker completion signals)
            # emitted prior to submitting turn `i` so they never get confused with turn `i`'s reply.
            for p in sorted(out_dir.iterdir()):
                if p not in seen and not p.name.startswith("."):
                    seen.add(p)
            turn_wall_start = time.time()
            turn_sent_ms = int(turn_wall_start * 1000)
            turn_perf_start = time.perf_counter()
            ev_id = f"ev-{i}-{int(time.time() * 1e6)}"
            tmp = root / "state" / "inbox" / f".{ev_id}.tmp"
            dst = root / "state" / "inbox" / f"{ev_id}.json"
            tmp.write_text(
                json.dumps(
                    {
                        "id": ev_id,
                        "addr": "cli:bench",
                        "kind": "message",
                        "sender": "owner",
                        "trust": "owner",
                        "text": prompt,
                        "ts_ms": turn_sent_ms,
                    }
                ),
                encoding="utf-8",
            )
            tmp.rename(dst)

            watch_this_turn = (
                isinstance(interrupt_spec, dict)
                and int(interrupt_spec.get("turn", -1)) == (i + 1)
            )
            wait_file = ws / str(interrupt_spec.get("wait_file", ".started")) if watch_this_turn else None
            delay_s = float(interrupt_spec.get("delay_s", 1.0)) if watch_this_turn else 0.0
            flag_seen_at: float | None = None
            cancel_sent_at: float | None = None

            deadline = time.perf_counter() + timeout_s + 10.0
            got: str | None = None
            while time.perf_counter() < deadline:
                if watch_this_turn and cancel_sent_at is None and wait_file is not None:
                    if flag_seen_at is None and wait_file.exists():
                        flag_seen_at = time.perf_counter()
                    if flag_seen_at is not None and (time.perf_counter() - flag_seen_at) >= delay_s:
                        cancel_sent_at = time.perf_counter()
                        subprocess.run(
                            [str(krill_bin), "ctl", "cancel", "cli:bench"],
                            env=env,
                            capture_output=True,
                            timeout=10,
                            check=False,
                        )
                        cancel_meta["triggered"] = True

                for p in sorted(out_dir.iterdir()):
                    if p in seen or p.name.startswith(".") or p.name.endswith("-ctl.json"):
                        continue
                    try:
                        d = json.loads(p.read_text(encoding="utf-8"))
                    except Exception:
                        continue
                    seen.add(p)
                    if d.get("partial"):
                        continue
                    if int(d.get("ts_ms") or 0) < turn_sent_ms:
                        continue
                    got = str(d.get("text") or "")
                    break
                if got is not None:
                    break
                if proc.poll() is not None:
                    return replies, (time.perf_counter() - t0) * 1000, f"kernel crashed rc={proc.returncode}"
                time.sleep(0.01)
            if got is None:
                return replies, (time.perf_counter() - t0) * 1000, f"timeout on turn {i + 1}"
            if cancel_sent_at is not None:
                cancel_meta["cancel_latency_ms"] = round((time.perf_counter() - cancel_sent_at) * 1000.0, 1)
            timings.append(
                {
                    "turn": float(i + 1),
                    "start": turn_wall_start,
                    "end": time.time(),
                    "ms": round((time.perf_counter() - turn_perf_start) * 1000.0, 1),
                }
            )
            replies.append(got)
        timings_path.write_text(json.dumps(timings), encoding="utf-8")
        if interrupt_spec is not None:
            cancel_meta_path.write_text(json.dumps(cancel_meta), encoding="utf-8")
        workers_summary: list[dict[str, object]] = []
        wroot = root / "state" / "workers"
        if wroot.is_dir():
            for entry in sorted(wroot.iterdir()):
                mpath = entry / "meta.json"
                if mpath.is_file():
                    try:
                        m = json.loads(mpath.read_text(encoding="utf-8"))
                        workers_summary.append(
                            {
                                "name": m.get("name"),
                                "engine": m.get("engine"),
                                "status": m.get("status"),
                                "duration_ms": m.get("duration_ms"),
                            }
                        )
                    except Exception:
                        pass
        worker_meta_path.write_text(
            json.dumps({"count": len(workers_summary), "workers": workers_summary}),
            encoding="utf-8",
        )
        return replies, (time.perf_counter() - t0) * 1000, None
    finally:
        # Cleanly terminate any detached worker process groups spawned under this isolated root.
        wroot = root / "state" / "workers"
        if wroot.is_dir():
            for entry in wroot.iterdir():
                for fname in ("child.json", "meta.json", "spawn.json"):
                    mpath = entry / fname
                    if not mpath.is_file():
                        continue
                    try:
                        m = json.loads(mpath.read_text(encoding="utf-8"))
                        for key in ("child_pgid", "pgid", "pid"):
                            pgid = m.get(key)
                            if isinstance(pgid, int) and pgid > 1 and pgid != os.getpgrp():
                                try:
                                    os.killpg(pgid, signal.SIGKILL)
                                except ProcessLookupError:
                                    pass
                    except Exception:
                        pass
        if proc.poll() is None:
            proc.send_signal(signal.SIGTERM)
            try:
                proc.wait(timeout=5)
            except Exception:
                proc.kill()
                proc.wait(timeout=2)
        shutil.rmtree(root, ignore_errors=True)


def run_freehand(
    proxy_url: str,
    model: str,
    ws: Path,
    prompts: list[str],
    *,
    freehand_src: Path = DEFAULT_FREEHAND_SRC,
    timeout_s: float = 120.0,
    max_steps: int = 40,
    send_reasoning: object = "auto",
    harness_cfg: dict[str, object] | None = None,
    interrupt_spec: dict[str, object] | None = None,
) -> tuple[list[str], float, str | None]:
    """Run a multi-turn task against Microsoft Freehand (`openai-chat`) inside workspace `ws`."""
    sess = Path(tempfile.mkdtemp(prefix="hb_fh_"))
    fh_home = Path(tempfile.mkdtemp(prefix="hb_fhh_"))
    fh_prompt = freehand_src / "freehand" / "prompt.md"
    use_context_block = False
    try:
        if harness_cfg:
            skills = harness_cfg.get("skills")
            if isinstance(skills, dict) and skills:
                use_context_block = True
                for sname, body in skills.items():
                    sdir = fh_home / "skills" / str(sname)
                    sdir.mkdir(parents=True, exist_ok=True)
                    (sdir / "SKILL.md").write_text(str(body), encoding="utf-8")
            mcp_servers = harness_cfg.get("mcp_servers")
            if isinstance(mcp_servers, dict) and mcp_servers:
                use_context_block = True
                (fh_home / "config.json").write_text(
                    json.dumps({"mcp_servers": mcp_servers}, indent=2), encoding="utf-8"
                )
        (sess / "config.json").write_text(
            json.dumps(
                {
                    "provider": "openai-chat",
                    "model": model,
                    "api_base": proxy_url,
                    "api_key_env": "OPENAI_API_KEY",
                    "stream": True,
                    "reasoning_effort": None,
                    "max_output_tokens": 16384,
                    "send_reasoning": send_reasoning,
                    "workdir": str(ws),
                    "bash_timeout_s": int(timeout_s),
                    "max_turns": max_steps,
                }
            ),
            encoding="utf-8",
        )
        shutil.copyfile(fh_prompt, sess / "prompt.md")
        (sess / "_bench_input.json").write_text(
            json.dumps(
                {
                    "sess": str(sess),
                    "ws": str(ws),
                    "prompts": prompts,
                    "use_context_block": use_context_block,
                    "interrupt_spec": interrupt_spec,
                }
            ),
            encoding="utf-8",
        )
        runner_script = sess / "_bench_runner.py"
        runner_script.write_text(
            """import json, sys, threading, time
from pathlib import Path
from freehand.runtime.agent import Agent, Cancelled
from freehand import session as fh_session

cfg = json.loads(Path(sys.argv[1]).read_text(encoding="utf-8"))
sess_path = Path(cfg["sess"])
ws_path = Path(cfg["ws"])
prompts = list(cfg["prompts"])
interrupt_spec = cfg.get("interrupt_spec")

ag = Agent(sess_path)
ag.start()
if cfg.get("use_context_block") and prompts:
    ctx = fh_session.context_block(ws_path, project=True)
    prompts[0] = ctx + prompts[0]

cancel_meta = {"triggered": False, "cancel_latency_ms": None}
replies = []
timings = []
err = None
t0 = time.perf_counter()
for idx, p in enumerate(prompts):
    ts = time.time()
    tp = time.perf_counter()
    stop_watch = threading.Event()
    cancel_sent = [None]
    watcher = None
    if isinstance(interrupt_spec, dict) and int(interrupt_spec.get("turn", -1)) == (idx + 1):
        wf = ws_path / str(interrupt_spec.get("wait_file", ".started"))
        delay_s = float(interrupt_spec.get("delay_s", 1.0))
        def _watch():
            while not stop_watch.is_set():
                if wf.exists():
                    if stop_watch.wait(delay_s):
                        return
                    cancel_sent[0] = time.perf_counter()
                    cancel_meta["triggered"] = True
                    ag.cancel()
                    return
                stop_watch.wait(0.02)
        watcher = threading.Thread(target=_watch, daemon=True)
        watcher.start()
    try:
        st, summary = ag.submit(p)
        timings.append({"turn": float(idx + 1), "start": ts, "end": time.time(), "ms": round((time.perf_counter() - tp) * 1000.0, 1)})
        replies.append(summary or "")
        if st not in ("replied", "done"):
            err = f"status={st}: {summary}"
            break
    except Cancelled:
        ag.interrupted()
        if cancel_sent[0] is not None:
            cancel_meta["cancel_latency_ms"] = round((time.perf_counter() - cancel_sent[0]) * 1000.0, 1)
        timings.append({"turn": float(idx + 1), "start": ts, "end": time.time(), "ms": round((time.perf_counter() - tp) * 1000.0, 1)})
        replies.append("(turn cancelled)")
    finally:
        stop_watch.set()
        if watcher is not None:
            watcher.join(timeout=1.0)
dt_ms = (time.perf_counter() - t0) * 1000
print(json.dumps({"replies": replies, "timings": timings, "cancel_meta": cancel_meta, "dt_ms": dt_ms, "err": err}))
""",
            encoding="utf-8",
        )
        env = {
            **os.environ,
            "PYTHONPATH": str(freehand_src),
            "FREEHAND_SESSION": str(sess),
            "FREEHAND_HOME": str(fh_home),
            "OPENAI_API_KEY": "proxy-key",
        }
        total_timeout = timeout_s * len(prompts) + 15.0
        proc = subprocess.run(
            ["python3", str(runner_script), str(sess / "_bench_input.json")],
            cwd=str(ws),
            env=env,
            capture_output=True,
            text=True,
            timeout=total_timeout,
        )
        if proc.returncode != 0:
            return [], 0.0, f"rc={proc.returncode}: {proc.stderr[-300:]}"
        lines = [ln for ln in proc.stdout.strip().splitlines() if ln.strip()]
        out = json.loads(lines[-1])
        timings_path = ws.parent / f".turn_timings_{ws.name}.json"
        timings_path.write_text(json.dumps(out.get("timings") or []), encoding="utf-8")
        if interrupt_spec is not None:
            cancel_meta_path = ws.parent / f".cancel_meta_{ws.name}.json"
            cancel_meta_path.write_text(json.dumps(out.get("cancel_meta") or {}), encoding="utf-8")
        return out["replies"], float(out["dt_ms"]), out["err"]
    except subprocess.TimeoutExpired:
        return [], timeout_s * len(prompts) * 1000, "timeout"
    finally:
        shutil.rmtree(sess, ignore_errors=True)
        shutil.rmtree(fh_home, ignore_errors=True)


def _extract_openclaw_reply(stdout: str) -> str:
    """Parse OpenClaw `--local --json` stdout envelope into assistant reply text."""
    text = stdout.strip()
    if not text:
        return ""
    data: dict[str, object] | None = None
    try:
        parsed = json.loads(text)
        if isinstance(parsed, dict):
            data = parsed
    except json.JSONDecodeError:
        idx = text.rfind("\n{")
        if idx != -1:
            try:
                parsed = json.loads(text[idx + 1 :])
                if isinstance(parsed, dict):
                    data = parsed
            except json.JSONDecodeError:
                pass
    if not data:
        return text
    payloads = data.get("payloads")
    if isinstance(payloads, list):
        parts = [
            str(p.get("text"))
            for p in payloads
            if isinstance(p, dict) and p.get("text") and not p.get("isReasoning")
        ]
        if parts:
            return "\n".join(parts)
    if isinstance(data.get("final"), str):
        return str(data["final"])
    return text


def run_openclaw(
    proxy_url: str,
    model: str,
    ws: Path,
    prompts: list[str],
    *,
    openclaw_bin: str = "openclaw",
    timeout_s: float = 120.0,
    harness_cfg: dict[str, object] | None = None,
    interrupt_spec: dict[str, object] | None = None,
) -> tuple[list[str], float, str | None]:
    """Run a multi-turn task against OpenClaw (`openclaw agent --local --json`) in workspace `ws`."""
    state_dir = Path(tempfile.mkdtemp(prefix="hb_oc_"))
    cfg_path = state_dir / "openclaw.json"
    try:
        cfg: dict[str, object] = {
            "agents": {
                "defaults": {
                    "workspace": str(ws),
                    "skipBootstrap": True,
                    "model": {"primary": f"openai/{model}"},
                }
            },
            "gateway": {"mode": "local"},
            "models": {
                "providers": {
                    "openai": {
                        "baseUrl": proxy_url,
                        "apiKey": "proxy-key",
                        "api": "openai-completions",
                        "models": [
                            {
                                "id": model,
                                "name": model,
                                "reasoning": True,
                                "contextWindow": 131072,
                                "maxTokens": 16384,
                            }
                        ],
                    }
                }
            },
            "tools": {"deny": ["message"]},
        }
        if harness_cfg:
            skills = harness_cfg.get("skills")
            if isinstance(skills, dict) and skills:
                for sname, body in skills.items():
                    sdir = state_dir / "skills" / str(sname)
                    sdir.mkdir(parents=True, exist_ok=True)
                    (sdir / "SKILL.md").write_text(str(body), encoding="utf-8")
            mcp_servers = harness_cfg.get("mcp_servers")
            if isinstance(mcp_servers, dict) and mcp_servers:
                cfg["mcp"] = {"servers": mcp_servers}

        cfg_path.write_text(json.dumps(cfg, indent=2), encoding="utf-8")
        env = {
            **os.environ,
            "OPENAI_API_KEY": "proxy-key",
            "OPENAI_BASE_URL": proxy_url,
            "OPENCLAW_STATE_DIR": str(state_dir),
            "OPENCLAW_CONFIG_PATH": str(cfg_path),
        }

        replies: list[str] = []
        timings: list[dict[str, float]] = []
        cancel_meta: dict[str, object] = {"triggered": False, "cancel_latency_ms": None}
        t0 = time.perf_counter()
        err: str | None = None

        for idx, p in enumerate(prompts):
            ts = time.time()
            tp = time.perf_counter()
            proc = subprocess.Popen(
                [
                    openclaw_bin,
                    "agent",
                    "--local",
                    "--json",
                    "--session-id",
                    "bench-session",
                    "--timeout",
                    str(max(10, int(timeout_s))),
                    "-m",
                    p,
                ],
                cwd=str(ws),
                env=env,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
                start_new_session=True,
            )
            stop_watch = threading.Event()
            cancel_sent: list[float | None] = [None]
            watcher: threading.Thread | None = None
            if isinstance(interrupt_spec, dict) and int(interrupt_spec.get("turn", -1)) == (idx + 1):
                wf = ws / str(interrupt_spec.get("wait_file", ".started"))
                delay_s = float(interrupt_spec.get("delay_s", 1.0))

                def _watch(p_ref: subprocess.Popen[str] = proc, wf_ref: Path = wf, d_ref: float = delay_s) -> None:
                    while not stop_watch.is_set() and p_ref.poll() is None:
                        if wf_ref.exists():
                            if stop_watch.wait(d_ref):
                                return
                            cancel_sent[0] = time.perf_counter()
                            cancel_meta["triggered"] = True
                            try:
                                os.killpg(os.getpgid(p_ref.pid), signal.SIGTERM)
                            except Exception:
                                p_ref.terminate()
                            return
                        stop_watch.wait(0.02)

                watcher = threading.Thread(target=_watch, daemon=True)
                watcher.start()

            try:
                stdout, stderr = proc.communicate(timeout=timeout_s + 15.0)
            except subprocess.TimeoutExpired:
                try:
                    os.killpg(os.getpgid(proc.pid), signal.SIGKILL)
                except Exception:
                    proc.kill()
                proc.communicate()
                err = "timeout"
                break
            finally:
                stop_watch.set()
                if watcher is not None:
                    watcher.join(timeout=1.0)

            dt_turn_ms = round((time.perf_counter() - tp) * 1000.0, 1)
            timings.append({"turn": float(idx + 1), "start": ts, "end": time.time(), "ms": dt_turn_ms})
            if cancel_sent[0] is not None:
                cancel_meta["cancel_latency_ms"] = round((time.perf_counter() - cancel_sent[0]) * 1000.0, 1)
                replies.append("(turn cancelled)")
                continue
            if proc.returncode != 0:
                err = f"rc={proc.returncode}: {(stderr or stdout)[-300:]}"
                break
            replies.append(_extract_openclaw_reply(stdout))

        dt_ms = (time.perf_counter() - t0) * 1000
        timings_path = ws.parent / f".turn_timings_{ws.name}.json"
        timings_path.write_text(json.dumps(timings), encoding="utf-8")
        if interrupt_spec is not None:
            cancel_meta_path = ws.parent / f".cancel_meta_{ws.name}.json"
            cancel_meta_path.write_text(json.dumps(cancel_meta), encoding="utf-8")
        return replies, dt_ms, err
    finally:
        shutil.rmtree(state_dir, ignore_errors=True)
