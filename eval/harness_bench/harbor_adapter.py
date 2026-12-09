"""Harbor adapter for Agent v3 native Rust engine (Terminal-Bench 2.0 / Harbor benchmarks).

Uploads a single static musl `agent` binary into the task container (zero Python or glibc
dependencies inside the container) and runs `agent turn openai` directly in the container's
workdir with symmetric parameters matching Microsoft Freehand's Harbor adapter.

Usage:
    PYTHONPATH=/root/projects/agent/eval harbor run \
        -p /root/.cache/harbor-tb2/terminal-bench \
        -a harness_bench.harbor_adapter:AgentV3HarborAgent \
        -m fireworks/accounts/fireworks/routers/deepseek-v4p1-flash-1017-ultrafast \
        --ak api_base=https://api.fireworks.ai/inference/v1 \
        --ak max_turns=100 \
        --ae OPENAI_API_KEY="$FIREWORKS_API_KEY"
"""

from __future__ import annotations

import json
import logging
import os
import shlex
import shutil
import tempfile
import time
import tomllib
from pathlib import Path
from typing import Any

try:
    from harbor.agents.base import BaseAgent
    from harbor.environments.base import BaseEnvironment
    from harbor.models.agent.context import AgentContext
except ImportError as exc:  # optional: only needed when running Harbor benchmarks
    raise ImportError(
        "the Harbor adapter requires `harbor` (install in an isolated venv, e.g. `uv pip install harbor`)"
    ) from exc

log = logging.getLogger("agent_v3.harbor")

REPO_ROOT = Path(__file__).resolve().parents[2]
DEFAULT_MUSL_BIN = Path(
    os.environ.get(
        "BENCH_AGENT_MUSL_BIN",
        str(REPO_ROOT / "target" / "x86_64-unknown-linux-musl" / "release" / "agent"),
    )
)

CONTAINER_SYSTEM_PROMPT = """\
You are a coding and systems agent running inside a Linux task container (cwd: {workdir}, user: {user}).
- Tools (`bash`, `view_image`): chain inspect/edit/verify steps into compound commands; batch independent commands in parallel calls; pass explicit `timeout_secs` for builds, downloads, or long tests; use `view_image` to inspect image files directly.
- Complete the task accurately and efficiently: verify the requirements directly, then conclude concisely without redundant checks."""


class AgentV3HarborAgent(BaseAgent):
    """Run Agent v3's native Rust direct-API engine (`agent turn`) inside a Harbor container."""

    _ROOT_CANDIDATES = ("/tmp/.agent_v3", "$HOME/.agent_v3", "/var/tmp/.agent_v3")

    def __init__(
        self,
        logs_dir: Path,
        model_name: str | None = None,
        logger: logging.Logger | None = None,
        mcp_servers: Any = None,
        skills_dir: str | None = None,
        *args: Any,
        extra_env: dict[str, str] | None = None,
        load_trajectory: Any = None,
        environment_logs_dir: Any = None,
        **kwargs: Any,
    ) -> None:
        super().__init__(
            logs_dir,
            model_name,
            logger,
            mcp_servers,
            skills_dir,
            *args,
            extra_env=extra_env,
            load_trajectory=load_trajectory,
            environment_logs_dir=environment_logs_dir,
        )
        self.overrides: dict[str, Any] = dict(kwargs)
        self.root = str(self.overrides.pop("session_root", "/tmp/.agent_v3"))
        self.agent_bin = Path(str(self.overrides.pop("agent_bin", DEFAULT_MUSL_BIN)))
        self.protocol = str(self.overrides.pop("protocol", "openai")).strip().lower()
        self.api_base = str(self.overrides.pop("api_base", "https://api.fireworks.ai/inference/v1"))
        self.max_turns = int(self.overrides.pop("max_turns", 250))
        raw_max_tok = self.overrides.pop("max_output_tokens", None)
        self.max_output_tokens: int | None = (
            int(raw_max_tok)
            if raw_max_tok not in (None, "", "auto", "none", 0, "0")
            else None
        )
        raw_timeout = self.overrides.pop("turn_timeout_s", None)
        self.turn_timeout_s: int | None = (
            int(raw_timeout)
            if raw_timeout not in (None, "", "auto", 0, "0")
            else None
        )
        self.http_timeout_ms = int(self.overrides.pop("http_timeout_ms", 180_000))
        self.max_history_chars = int(self.overrides.pop("max_history_chars", 400_000))
        self._user = "root"
        self._workdir = "/app"
        self._t0 = 0.0

    @staticmethod
    def name() -> str:
        return "agent-v3"

    def version(self) -> str | None:
        return "0.3.0"

    def _resolved_model(self) -> str:
        if self.model_name:
            return self.model_name.split("/", 1)[-1]
        return str(self.overrides.get("model") or "")

    async def _pick_root(self, environment: BaseEnvironment) -> None:
        cands = [self.root, *(c for c in self._ROOT_CANDIDATES if c != self.root)]
        probe = "; ".join(
            f'r="{c}"; mkdir -p "$r/state/sessions" 2>/dev/null && '
            'touch "$r/.w" 2>/dev/null && { rm -f "$r/.w"; echo "$r"; exit 0; }'
            for c in cands
        )
        r = await environment.exec(f"sh -c {shlex.quote(probe)}")
        picked = (r.stdout or "").strip().splitlines()[-1].strip() if (r.stdout or "").strip() else ""
        if not picked:
            raise RuntimeError(
                f"agent-v3 setup failed: no writable root among {cands} (user={self._user}): {(r.stderr or '')[-400:]}"
            )
        self.root = picked

    def _resolve_turn_timeout_s(self, environment: BaseEnvironment) -> int:
        """Use explicit override or read the task's real `[agent].timeout_sec` from `task.toml`."""
        if self.turn_timeout_s is not None:
            return self.turn_timeout_s
        env_dir = getattr(environment, "environment_dir", None)
        if env_dir is not None:
            task_toml = Path(env_dir).parent / "task.toml"
            if task_toml.is_file():
                try:
                    data = tomllib.loads(task_toml.read_text(encoding="utf-8"))
                    t = (data.get("agent") or {}).get("timeout_sec")
                    if t is not None and float(t) > 0:
                        return max(60, int(float(t)) - 30)
                except Exception:
                    log.warning("agent-v3: failed reading timeout_sec from %s", task_toml, exc_info=True)
        return 870

    async def setup(self, environment: BaseEnvironment) -> None:
        if not self.agent_bin.is_file():
            raise FileNotFoundError(
                f"agent-v3 static binary not found at {self.agent_bin}; build target x86_64-unknown-linux-musl first"
            )
        u = await environment.exec("id -un 2>/dev/null || id -u")
        self._user = (u.stdout or "").strip() or "root"
        p = await environment.exec("pwd")
        self._workdir = (p.stdout or "").strip() or "/app"
        await self._pick_root(environment)
        log.info("agent-v3 setup: user=%s workdir=%s root=%s", self._user, self._workdir, self.root)

    async def run(
        self,
        instruction: str,
        environment: BaseEnvironment,
        context: AgentContext,
    ) -> None:
        self._t0 = time.time()
        model = self._resolved_model()
        stage = f"{self.root}.stage"
        q_root = shlex.quote(self.root)
        q_stage = shlex.quote(stage)

        with tempfile.TemporaryDirectory() as td:
            tmp = Path(td)
            bin_copy = tmp / "agent"
            shutil.copy2(self.agent_bin, bin_copy)
            bin_copy.chmod(0o755)
            task_md = tmp / "task.md"
            task_md.write_text(instruction.strip() + "\n", encoding="utf-8")
            task_md.chmod(0o644)

            await environment.exec(f"rm -rf {q_stage} && mkdir -p {q_stage}")
            await environment.upload_file(bin_copy, f"{stage}/agent")
            await environment.upload_file(task_md, f"{stage}/task.md")

        install_cmd = (
            f"set -e; mkdir -p {q_root}/state/sessions; "
            f"cp {q_stage}/agent {q_root}/agent; cp {q_stage}/task.md {q_root}/task.md; "
            f"chmod 755 {q_root}/agent; chmod 644 {q_root}/task.md; "
            f"rm -rf {q_stage} 2>/dev/null || true"
        )
        r_inst = await environment.exec(f"sh -c {shlex.quote(install_cmd)} 2>&1")
        if r_inst.return_code != 0:
            raise RuntimeError(
                f"agent-v3 install failed (rc={r_inst.return_code}): {(r_inst.stdout or '')[-500:]}"
            )

        sys_prompt = CONTAINER_SYSTEM_PROMPT.format(workdir=self._workdir, user=self._user)
        api_key = os.environ.get("OPENAI_API_KEY") or os.environ.get("FIREWORKS_API_KEY") or ""
        turn_timeout_s = self._resolve_turn_timeout_s(environment)
        run_env = {
            "AGENT_ROOT": self.root,
            "AGENT_WORKDIR": self._workdir,
            "AGENT_ENGINE": self.protocol,
            "AGENT_API_URL": self.api_base,
            "AGENT_MODEL": model,
            "AGENT_MAX_TOOL_STEPS": str(self.max_turns),
            "AGENT_TURN_TIMEOUT_SECS": str(turn_timeout_s),
            "AGENT_HTTP_TIMEOUT_MS": str(self.http_timeout_ms),
            "AGENT_MAX_HISTORY_CHARS": str(self.max_history_chars),
            "AGENT_SYSTEM_PROMPT": sys_prompt,
        }
        if self.max_output_tokens is not None:
            run_env["AGENT_MAX_TOKENS"] = str(self.max_output_tokens)
        if api_key:
            run_env["OPENAI_API_KEY"] = api_key
        cmd = f"{q_root}/agent turn {shlex.quote(self.protocol)} < {q_root}/task.md > {q_root}/result.json 2> {q_root}/stderr.log"
        log.info(
            "agent-v3 run: model=%s api=%s max_steps=%s max_tok=%s timeout=%ss",
            model,
            self.api_base,
            self.max_turns,
            self.max_output_tokens or "auto",
            turn_timeout_s,
        )
        try:
            r = await environment.exec(f"sh -c {shlex.quote(cmd)}", cwd=self._workdir, env=run_env)
            log.info("agent-v3 exited rc=%s elapsed=%.1fs", r.return_code, time.time() - self._t0)
        finally:
            await self._collect(environment, context)

    async def _collect(self, environment: BaseEnvironment, context: AgentContext) -> None:
        q_root = shlex.quote(self.root)
        elapsed_s = round(time.time() - self._t0, 1)
        result_data: dict[str, Any] = {}
        try:
            r_res = await environment.exec(f"cat {q_root}/result.json 2>/dev/null")
            raw = (r_res.stdout or "").strip()
            if raw:
                (self.logs_dir / "result.json").write_text(raw + "\n", encoding="utf-8")
                for line in reversed(raw.splitlines()):
                    line = line.strip()
                    if line.startswith("{"):
                        result_data = json.loads(line)
                        break
        except Exception:
            log.warning("agent-v3: failed parsing result.json", exc_info=True)

        try:
            r_err = await environment.exec(f"cat {q_root}/stderr.log 2>/dev/null")
            if r_err.stdout:
                (self.logs_dir / "stderr.log").write_text(r_err.stdout, encoding="utf-8")
        except Exception:
            pass

        try:
            await environment.download_dir(f"{self.root}/state/sessions", self.logs_dir / "sessions")
        except Exception:
            pass

        usage = result_data.get("usage") if isinstance(result_data.get("usage"), dict) else {}
        in_tok = int(usage.get("input_tokens") or 0)
        cache_tok = int(usage.get("cache_read_tokens") or 0)
        out_tok = int(usage.get("output_tokens") or 0)
        context.n_input_tokens = in_tok
        context.n_cache_tokens = cache_tok
        context.n_output_tokens = out_tok
        context.metadata = {
            "harness": "agent-v3",
            "version": self.version(),
            "served_model": result_data.get("served_model"),
            "session_id": result_data.get("session_id"),
            "api_calls": usage.get("api_calls"),
            "reasoning_tokens": usage.get("reasoning_tokens"),
            "last_context_tokens": usage.get("last_context_tokens"),
            "run_elapsed_s": elapsed_s,
            "response_preview": str(result_data.get("response") or "")[:500],
        }
