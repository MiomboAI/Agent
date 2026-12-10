"""Harness-agnostic coding & agentic evaluation suite (`eval/harness_bench/`).

Runs identical coding, debugging, git, forensics, multi-turn, safety, skills, MCP,
multi-step, resilience, and concurrent long-running tasks across Krill, Microsoft Freehand,
and OpenClaw through a shared transparent logging proxy for apples-to-apples scoring.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable

VerifierResult = tuple[bool, dict[str, bool], str]
SetupFn = Callable[[Path], tuple[list[str], Callable[[Path, list[str]], VerifierResult]]]
HarnessEnvFn = Callable[[Path], dict[str, Any]]


@dataclass(frozen=True)
class BenchTask:
    """Declarative specification for one isolated evaluation task."""

    id: str
    category: str
    description: str
    setup: SetupFn
    timeout_s: float = 120.0
    max_steps: int = 40
    tags: tuple[str, ...] = field(default_factory=tuple)
    # "dev" (used for trace diagnosis & hill-climbing) vs "holdout" (untouched final validation).
    split: str = "dev"
    # Optional hook returning {"skills": {name: skill_md}, "mcp_servers": {name: spec}}
    # installed strictly into each harness's native config dir (never inside ws).
    harness_env: HarnessEnvFn | None = None
    # Optional mid-turn interrupt spec: {"turn": 1, "wait_file": ".started", "delay_s": 1.0}
    # When set, the runner watches for `ws / wait_file` during `turn`, waits `delay_s`,
    # fires the harness's native cancel signal, records cancel latency outside `ws`, and
    # proceeds to the remaining turns.
    interrupt_spec: dict[str, Any] | None = None
