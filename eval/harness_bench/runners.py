"""Symmetric isolated runners for Agent v3 and Microsoft Freehand."""

from __future__ import annotations

import json
import os
import shutil
import signal
import subprocess
import tempfile
import time
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
DEFAULT_AGENT_BIN = Path(
    os.environ.get("BENCH_AGENT_BIN", str(REPO_ROOT / "target" / "release" / "agent"))
)
DEFAULT_FREEHAND_SRC = Path(
    os.environ.get(
        "BENCH_FREEHAND_SRC",
        "/root/.gemini/antigravity-cli/brain/15260865-92c4-4c61-b4c1-5cbd2edfbea9/scratch/freehand-src/src",
    )
)


def run_agent_v3(
    proxy_url: str,
    model: str,
    ws: Path,
    prompts: list[str],
    *,
    agent_bin: Path = DEFAULT_AGENT_BIN,
    timeout_s: float = 120.0,
    max_steps: int = 40,
    extra_env: dict[str, str] | None = None,
    harness_cfg: dict[str, object] | None = None,
) -> tuple[list[str], float, str | None]:
    """Run a multi-turn task against Agent v3 (`agent kernel`) inside workspace `ws`."""
    root = Path(tempfile.mkdtemp(prefix="hb_av3_"))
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
        "AGENT_ENGINE=openai",
        f"AGENT_API_URL={proxy_url}",
        "AGENT_API_KEY=proxy-key",
        f"AGENT_MODEL={model}",
        "AGENT_MAX_TOKENS=16384",
        f"AGENT_MAX_TOOL_STEPS={max_steps}",
        f"AGENT_TURN_TIMEOUT_SECS={int(timeout_s)}",
    ]
    if extra_env:
        for k, v in extra_env.items():
            env_lines.append(f"{k}={v}")
    (root / ".env").write_text("\n".join(env_lines) + "\n", encoding="utf-8")

    env = {**os.environ, "AGENT_ROOT": str(root), "AGENT_WORKDIR": str(ws)}
    proc = subprocess.Popen(
        [str(agent_bin), "kernel"],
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
        t0 = time.perf_counter()
        for i, prompt in enumerate(prompts):
            turn_wall_start = time.time()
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
                        "ts_ms": int(time.time() * 1000),
                    }
                ),
                encoding="utf-8",
            )
            tmp.rename(dst)

            deadline = time.perf_counter() + timeout_s + 10.0
            got: str | None = None
            while time.perf_counter() < deadline:
                for p in sorted(out_dir.iterdir()):
                    if p in seen or p.name.startswith("."):
                        continue
                    try:
                        d = json.loads(p.read_text(encoding="utf-8"))
                    except Exception:
                        continue
                    seen.add(p)
                    if d.get("partial"):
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
        return replies, (time.perf_counter() - t0) * 1000, None
    finally:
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
        code = f"""
import json, time
from pathlib import Path
from freehand.runtime.agent import Agent
from freehand import session as fh_session
ag = Agent(Path({str(sess)!r}))
ag.start()
prompts = {json.dumps(prompts)}
if {use_context_block!r} and prompts:
    ctx = fh_session.context_block(Path({str(ws)!r}), project=True)
    prompts[0] = ctx + prompts[0]
replies = []
timings = []
err = None
t0 = time.perf_counter()
for idx, p in enumerate(prompts):
    ts = time.time()
    tp = time.perf_counter()
    st, summary = ag.submit(p)
    timings.append({{"turn": float(idx + 1), "start": ts, "end": time.time(), "ms": round((time.perf_counter() - tp) * 1000.0, 1)}})
    replies.append(summary or "")
    if st not in ("replied", "done"):
        err = f"status={{st}}: {{summary}}"
        break
dt_ms = (time.perf_counter() - t0) * 1000
print(json.dumps({{"replies": replies, "timings": timings, "dt_ms": dt_ms, "err": err}}))
"""
        env = {
            **os.environ,
            "PYTHONPATH": str(freehand_src),
            "FREEHAND_SESSION": str(sess),
            "FREEHAND_HOME": str(fh_home),
            "OPENAI_API_KEY": "proxy-key",
        }
        total_timeout = timeout_s * len(prompts) + 15.0
        proc = subprocess.run(
            ["python3", "-c", code],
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
        return out["replies"], float(out["dt_ms"]), out["err"]
    except subprocess.TimeoutExpired:
        return [], timeout_s * len(prompts) * 1000, "timeout"
    finally:
        shutil.rmtree(sess, ignore_errors=True)
        shutil.rmtree(fh_home, ignore_errors=True)
