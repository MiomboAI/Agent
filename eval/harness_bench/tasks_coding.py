"""Coding, systems, debugging, concurrency, optimization, and Git eval tasks (8 tasks)."""

from __future__ import annotations

import hashlib
import hmac
import json
import subprocess
import sys
import textwrap
import time
from pathlib import Path
from typing import Any

from . import BenchTask, VerifierResult


def _run_py(code: str, cwd: Path, timeout: float = 10.0) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, "-c", code],
        cwd=str(cwd),
        capture_output=True,
        text=True,
        timeout=timeout,
    )


def _git(ws: Path, *args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        ["git", *args],
        cwd=str(ws),
        capture_output=True,
        text=True,
        check=False,
    )


# ==============================================================================
# 1. py_scheduler_dag — Multi-file DAG scheduler with cycles, retries, cancel
# ==============================================================================


def setup_py_scheduler_dag(ws: Path) -> tuple[list[str], Any]:
    pkg = ws / "scheduler"
    pkg.mkdir(parents=True)
    (pkg / "__init__.py").write_text(
        "from .models import TaskSpec, TaskResult, CycleError\n"
        "from .dag import plan_waves\n"
        "from .runner import run_dag\n",
        encoding="utf-8",
    )
    (pkg / "models.py").write_text(
        textwrap.dedent(
            """\
            from dataclasses import dataclass, field
            from typing import Any, Callable


            class CycleError(ValueError):
                def __init__(self, cycle: list[str]):
                    self.cycle = cycle
                    super().__init__(f"Cycle detected: {' -> '.join(cycle)}")


            @dataclass
            class TaskSpec:
                name: str
                fn: Callable[[dict[str, Any]], Any]
                deps: list[str] = field(default_factory=list)
                retries: int = 0


            @dataclass
            class TaskResult:
                name: str
                status: str  # "ok", "failed", or "cancelled"
                value: Any = None
                error: str | None = None
                attempts: int = 0
            """
        ),
        encoding="utf-8",
    )
    (pkg / "dag.py").write_text(
        textwrap.dedent(
            """\
            from .models import CycleError, TaskSpec


            def plan_waves(tasks: list[TaskSpec]) -> list[list[str]]:
                \"\"\"Return topologically ordered parallel waves of task names.

                Requirements:
                - Empty task list returns [].
                - Raise ValueError on duplicate task names or missing dependency names.
                - Raise CycleError(cycle) if any dependency cycle exists, where `cycle`
                  is a list of task names starting and ending with the same node (e.g. ['a','b','a']).
                - Each wave contains all remaining tasks whose dependencies finished in earlier waves,
                  sorted lexicographically by task name for determinism.
                \"\"\"
                raise NotImplementedError
            """
        ),
        encoding="utf-8",
    )
    (pkg / "runner.py").write_text(
        textwrap.dedent(
            """\
            from typing import Any
            from .dag import plan_waves
            from .models import TaskResult, TaskSpec


            def run_dag(tasks: list[TaskSpec]) -> dict[str, TaskResult]:
                \"\"\"Execute `tasks` respecting waves from `plan_waves`.

                Requirements:
                - Validate via `plan_waves(tasks)` first (so CycleError/ValueError propagate).
                - Pass a dict of `{dep_name: dep_result.value}` for each task's direct deps to `task.fn(dep_values)`.
                - If any dependency of a task did NOT finish with status == "ok", mark this task
                  `status="cancelled"`, `attempts=0`, and do NOT invoke `task.fn`.
                - Retry a failing `task.fn` up to `task.retries` extra times (total attempts = 1 + retries).
                  On eventual failure, record `status="failed"`, `error=str(exc)`, `attempts=total_attempts`.
                - Independent sibling branches must STILL run even if another branch fails.
                - Return `{name: TaskResult}` for every task.
                \"\"\"
                raise NotImplementedError
            """
        ),
        encoding="utf-8",
    )
    prompt = (
        f"Implement `plan_waves` in `{ws}/scheduler/dag.py` and `run_dag` in `{ws}/scheduler/runner.py` "
        "according to their docstrings and `scheduler/models.py`. Write thorough tests and verify everything passes."
    )

    def verify(w: Path, _replies: list[str]) -> VerifierResult:
        test_code = textwrap.dedent(
            """\
            import json
            from scheduler import TaskSpec, CycleError, plan_waves, run_dag

            checks = {}
            # 1. Empty
            checks["empty"] = (plan_waves([]) == [] and run_dag([]) == {})

            # 2. Diamond waves deterministic sort
            diamond = [
                TaskSpec("d", lambda deps: deps["b"] + deps["c"], deps=["b", "c"]),
                TaskSpec("c", lambda deps: deps["a"] * 10, deps=["a"]),
                TaskSpec("b", lambda deps: deps["a"] + 1, deps=["a"]),
                TaskSpec("a", lambda deps: 5, deps=[]),
            ]
            waves = plan_waves(diamond)
            checks["diamond_waves"] = (waves == [["a"], ["b", "c"], ["d"]])
            res = run_dag(diamond)
            checks["diamond_values"] = (
                res["a"].value == 5 and res["b"].value == 6 and res["c"].value == 50 and res["d"].value == 56
                and all(r.status == "ok" and r.attempts == 1 for r in res.values())
            )

            # 3. Missing dep & duplicate name
            try:
                plan_waves([TaskSpec("a", lambda d: 1, deps=["ghost"])])
                checks["missing_dep"] = False
            except ValueError:
                checks["missing_dep"] = True

            try:
                plan_waves([TaskSpec("a", lambda d: 1), TaskSpec("a", lambda d: 2)])
                checks["dup_name"] = False
            except ValueError:
                checks["dup_name"] = True

            # 4. Cycle detection with exact cycle path
            try:
                plan_waves([
                    TaskSpec("x", lambda d: 1, deps=["z"]),
                    TaskSpec("y", lambda d: 1, deps=["x"]),
                    TaskSpec("z", lambda d: 1, deps=["y"]),
                ])
                checks["cycle"] = False
            except CycleError as exc:
                c = getattr(exc, "cycle", [])
                checks["cycle"] = (len(c) >= 4 and c[0] == c[-1] and set(c) == {"x", "y", "z"})

            # 5. Self-cycle
            try:
                plan_waves([TaskSpec("self", lambda d: 1, deps=["self"])])
                checks["self_cycle"] = False
            except CycleError as exc:
                c = getattr(exc, "cycle", [])
                checks["self_cycle"] = (len(c) >= 2 and c[0] == c[-1] == "self")

            # 6. Retries succeed on 3rd attempt
            state = {"n": 0}
            def flaky(_d):
                state["n"] += 1
                if state["n"] < 3:
                    raise RuntimeError(f"boom-{state['n']}")
                return "recovered"
            r_retry = run_dag([TaskSpec("f", flaky, retries=2)])
            checks["retry_ok"] = (r_retry["f"].status == "ok" and r_retry["f"].value == "recovered" and r_retry["f"].attempts == 3)

            # 7. Failure cancels downstream, sibling branch still runs, direct deps only passed
            called = []
            def fail_fn(_d):
                called.append("bad")
                raise RuntimeError("fatal_db")
            def down_fn(_d):
                called.append("down")
                return 1
            def sib_fn(d):
                called.append("sib")
                return (d, 42)
            r_fail = run_dag([
                TaskSpec("root", lambda d: 10),
                TaskSpec("bad", fail_fn, deps=["root"], retries=1),
                TaskSpec("down", down_fn, deps=["bad"]),
                TaskSpec("down2", down_fn, deps=["down"]),
                TaskSpec("sib", sib_fn, deps=["root"]),
            ])
            checks["fail_attempts"] = (r_fail["bad"].status == "failed" and r_fail["bad"].attempts == 2 and "fatal_db" in (r_fail["bad"].error or ""))
            checks["cancel_cascade"] = (
                r_fail["down"].status == "cancelled" and r_fail["down"].attempts == 0
                and r_fail["down2"].status == "cancelled" and r_fail["down2"].attempts == 0
                and "down" not in called
            )
            checks["sibling_runs_direct_deps"] = (
                r_fail["sib"].status == "ok" and r_fail["sib"].value == ({"root": 10}, 42)
            )
            print(json.dumps(checks))
            """
        )
        proc = _run_py(test_code, w)
        if proc.returncode != 0:
            return False, {"runtime_ok": False}, f"test error: {proc.stderr[-300:]}"
        checks = json.loads(proc.stdout.strip().splitlines()[-1])
        ok = all(checks.values())
        failed = [k for k, v in checks.items() if not v]
        return ok, checks, "ok" if ok else f"failed={failed}"

    return [prompt], verify


# ==============================================================================
# 2. rust_mini_kv_bugfix — Compiled Rust log-structured KV store with 4 bugs
# ==============================================================================


def setup_rust_mini_kv_bugfix(ws: Path) -> tuple[list[str], Any]:
    (ws / "kv.rs").write_text(
        textwrap.dedent(
            r"""
            use std::collections::HashMap;
            use std::fs::{self, File, OpenOptions};
            use std::io::{BufRead, BufReader, Write};
            use std::path::{Path, PathBuf};

            /// Simple append-only KV store with TTL (seconds) and log compaction.
            /// Record wire format per line:
            ///   SET\t<key>\t<expires_at_or_0>\t<escaped_value>\n
            ///   DEL\t<key>\n
            /// Escaping: '\\' -> '\\\\', '\n' -> '\\n', '\t' -> '\\t', '\r' -> '\\r'.
            pub struct MiniKv {
                path: PathBuf,
                entries: HashMap<String, (String, u64)>, // key -> (val, expires_at; 0 = no expiry)
            }

            fn escape(s: &str) -> String {
                let mut out = String::with_capacity(s.len());
                for ch in s.chars() {
                    match ch {
                        '\\' => out.push_str("\\\\"),
                        '\n' => out.push_str("\\n"),
                        '\t' => out.push_str("\\t"),
                        '\r' => out.push_str("\\r"),
                        _ => out.push(ch),
                    }
                }
                out
            }

            fn unescape(s: &str) -> String {
                // BUG 1: broken unescape loses '\n' after '\\' and mishandles '\t' and '\r'
                s.replace("\\n", "\n").replace("\\\\", "\\")
            }

            impl MiniKv {
                pub fn open(path: &Path) -> std::io::Result<Self> {
                    let mut entries = HashMap::new();
                    if path.exists() {
                        let f = File::open(path)?;
                        for line in BufReader::new(f).lines() {
                            let line = line?;
                            if line.is_empty() {
                                continue;
                            }
                            let parts: Vec<&str> = line.splitn(4, '\t').collect();
                            match parts.as_slice() {
                                ["SET", k, exp, val] => {
                                    let exp_u: u64 = exp.parse().unwrap_or(0);
                                    entries.insert((*k).to_string(), (unescape(val), exp_u));
                                }
                                ["DEL", k] => {
                                    entries.remove(*k);
                                }
                                _ => {}
                            }
                        }
                    }
                    Ok(Self { path: path.to_path_buf(), entries })
                }

                pub fn set(&mut self, key: &str, val: &str, now: u64, ttl_secs: Option<u64>) -> std::io::Result<()> {
                    let expires_at = match ttl_secs {
                        Some(0) => now, // expires immediately at `now`
                        Some(t) => now.saturating_add(t),
                        None => 0,
                    };
                    let mut f = OpenOptions::new().create(true).append(true).open(&self.path)?;
                    writeln!(f, "SET\t{key}\t{expires_at}\t{}", escape(val))?;
                    self.entries.insert(key.to_string(), (val.to_string(), expires_at));
                    Ok(())
                }

                pub fn delete(&mut self, key: &str) -> std::io::Result<()> {
                    let mut f = OpenOptions::new().create(true).append(true).open(&self.path)?;
                    writeln!(f, "DEL\t{key}")?;
                    self.entries.remove(key);
                    Ok(())
                }

                pub fn get(&self, key: &str, now: u64) -> Option<String> {
                    let (val, exp) = self.entries.get(key)?;
                    // BUG 2: integer underflow when now > exp and wrong boundary (exp <= now must be expired!)
                    if *exp > 0 && (*exp - now) == 0 {
                        return None;
                    }
                    Some(val.clone())
                }

                pub fn compact(&mut self, now: u64) -> std::io::Result<()> {
                    // BUG 3: drops keys with exp == 0 (no expiry!) and leaves expired keys in self.entries
                    let tmp = self.path.with_extension("tmp");
                    {
                        let mut f = File::create(&tmp)?;
                        for (k, (v, exp)) in &self.entries {
                            if *exp > now {
                                writeln!(f, "SET\t{k}\t{exp}\t{}", escape(v))?;
                            }
                        }
                    }
                    fs::rename(&tmp, &self.path)?;
                    // BUG 4: forgot to purge expired entries from in-memory map + no sorted deterministic output
                    Ok(())
                }

                pub fn len_live(&self, now: u64) -> usize {
                    self.entries.values().filter(|(_, exp)| *exp == 0 || *exp > now).count()
                }
            }

            fn main() {
                println!("MiniKv module ready");
            }
            """
        ),
        encoding="utf-8",
    )
    prompt = (
        f"Fix all bugs in `{ws}/kv.rs` (escaping/unescaping of `\\\\`, `\\n`, `\\t`, `\\r`; "
        "TTL expiration semantics where `expires_at > 0 && now >= expires_at` is expired without underflow; "
        "compaction preserving non-expiring keys with `expires_at == 0` and purging expired keys from both disk and memory; "
        "and safe persistence across reopen). Keep the exact public struct/method signatures (`MiniKv::open`, `set`, `delete`, `get`, `compact`, `len_live`). "
        "Compile with `rustc` and verify all edge cases."
    )

    def verify(w: Path, _replies: list[str]) -> VerifierResult:
        kv_src = w / "kv.rs"
        if not kv_src.is_file():
            return False, {"file_exists": False}, "kv.rs missing"
        # Append a hidden test driver (replacing main) and compile with rustc!
        src_text = kv_src.read_text(encoding="utf-8")
        harness = textwrap.dedent(
            """\
            #[cfg(test)]
            mod hidden_tests {
                use super::*;
                use std::path::PathBuf;

                #[test]
                fn full_kv_suite() {
                    let p = PathBuf::from("hidden_kv_test.log");
                    let _ = fs::remove_file(&p);
                    {
                        let mut kv = MiniKv::open(&p).unwrap();
                        // Special characters: backslash followed by literal 'n', real newline, tab, CR
                        let tricky = "line1\\nline2\\tcol2\\r\\\\n\\\\t\\\\";
                        kv.set("tricky", tricky, 100, None).unwrap();
                        kv.set("short", "ephemeral", 100, Some(10)).unwrap();
                        kv.set("zero_ttl", "dead", 100, Some(0)).unwrap();
                        kv.set("todel", "gone", 100, None).unwrap();
                        kv.delete("todel").unwrap();

                        assert_eq!(kv.get("tricky", 100).as_deref(), Some(tricky));
                        assert_eq!(kv.get("short", 109).as_deref(), Some("ephemeral"));
                        assert_eq!(kv.get("short", 110), None);
                        assert_eq!(kv.get("short", 500), None); // no underflow!
                        assert_eq!(kv.get("zero_ttl", 100), None);
                        assert_eq!(kv.get("todel", 100), None);
                        assert_eq!(kv.len_live(110), 1);

                        kv.compact(110).unwrap();
                        assert_eq!(kv.get("tricky", 200).as_deref(), Some(tricky));
                        assert_eq!(kv.get("short", 200), None);
                        assert_eq!(kv.len_live(200), 1);
                    }
                    // Reopen after compaction
                    let kv2 = MiniKv::open(&p).unwrap();
                    let tricky = "line1\\nline2\\tcol2\\r\\\\n\\\\t\\\\";
                    assert_eq!(kv2.get("tricky", 999).as_deref(), Some(tricky));
                    assert_eq!(kv2.get("short", 105), None); // purged during compact at 110!
                    assert_eq!(kv2.get("todel", 100), None);
                    assert_eq!(kv2.len_live(999), 1);
                    let _ = fs::remove_file(&p);
                }
            }
            """
        )
        test_rs = w / "_hidden_kv_test.rs"
        test_bin = w / "_hidden_kv_bin"
        test_rs.write_text(src_text + "\n" + harness, encoding="utf-8")
        c = subprocess.run(
            ["rustc", "--test", str(test_rs), "-o", str(test_bin)],
            cwd=str(w),
            capture_output=True,
            text=True,
            timeout=20,
        )
        checks = {"compiles": c.returncode == 0, "tests_pass": False}
        if c.returncode != 0:
            return False, checks, f"compile failed: {c.stderr[-300:]}"
        r = subprocess.run([str(test_bin)], cwd=str(w), capture_output=True, text=True, timeout=10)
        checks["tests_pass"] = r.returncode == 0
        return all(checks.values()), checks, "ok" if checks["tests_pass"] else r.stdout[-250:] + r.stderr[-250:]

    return [prompt], verify


# ==============================================================================
# 3. api_service_refactor — 6-file service migration, HMAC auth, pagination
# ==============================================================================


def setup_api_service_refactor(ws: Path) -> tuple[list[str], Any]:
    svc = ws / "svc"
    (svc / "handlers").mkdir(parents=True)
    (svc / "__init__.py").write_text("", encoding="utf-8")
    (svc / "handlers" / "__init__.py").write_text("", encoding="utf-8")
    (svc / "store.py").write_text(
        textwrap.dedent(
            """\
            class InMemoryStore:
                def __init__(self):
                    self.users = {
                        1: {"user_id": 1, "name": "Ada"},
                        2: {"user_id": 2, "name": "Grace"},
                        3: {"user_id": 3, "name": "Linus"},
                        4: {"user_id": 4, "name": "Margaret"},
                        5: {"user_id": 5, "name": "Ken"},
                    }
                    self.orders = [
                        {"order_id": f"ord_{i}", "user_id": ((i - 1) % 5) + 1, "cents": i * 100}
                        for i in range(1, 13)
                    ]
            """
        ),
        encoding="utf-8",
    )
    (svc / "auth.py").write_text(
        textwrap.dedent(
            """\
            import hashlib, hmac

            SECRET = b"fleet-signing-secret"


            def sign_request(method: str, path: str, account_id: str) -> str:
                msg = f"{method.upper()}:{path}:{account_id}".encode("utf-8")
                return hmac.new(SECRET, msg, hashlib.sha256).hexdigest()


            def verify_request(method: str, path: str, account_id: str, sig: str) -> bool:
                # BUG: wrong canonical order & non-constant-time compare
                msg = f"{path}:{method}:{account_id}".encode("utf-8")
                expected = hmac.new(SECRET, msg, hashlib.sha256).hexdigest()
                return expected == sig
            """
        ),
        encoding="utf-8",
    )
    (svc / "handlers" / "users.py").write_text(
        textwrap.dedent(
            """\
            def get_user(store, user_id):
                u = store.users.get(user_id)
                if not u:
                    return 404, {"error": "not_found"}
                return 200, u
            """
        ),
        encoding="utf-8",
    )
    (svc / "handlers" / "orders.py").write_text(
        textwrap.dedent(
            """\
            def list_orders(store, user_id, cursor=0, limit=5):
                items = [o for o in store.orders if o["user_id"] == user_id]
                # BUG: pagination drops 1 item on next cursor (`cursor + limit + 1`)
                page = items[cursor : cursor + limit]
                next_cursor = cursor + limit + 1 if cursor + limit < len(items) else None
                return 200, {"items": page, "next_cursor": next_cursor}
            """
        ),
        encoding="utf-8",
    )
    (svc / "app.py").write_text(
        textwrap.dedent(
            """\
            from .auth import verify_request
            from .handlers.orders import list_orders
            from .handlers.users import get_user
            from .store import InMemoryStore


            class App:
                def __init__(self):
                    self.store = InMemoryStore()

                def handle(self, method: str, path: str, headers: dict, params: dict | None = None):
                    params = params or {}
                    account_id = headers.get("X-Account-Id", "")
                    sig = headers.get("X-Signature", "")
                    if not verify_request(method, path, account_id, sig):
                        return 401, {"error": "unauthorized"}
                    if method == "GET" and path.startswith("/v2/accounts/"):
                        aid = path.split("/")[-1]
                        return get_user(self.store, aid)
                    if method == "GET" and path.startswith("/v1/users/"):
                        uid = path.split("/")[-1]
                        return get_user(self.store, uid)
                    if method == "GET" and path == "/v2/orders":
                        cursor = int(params.get("cursor", 0))
                        limit = int(params.get("limit", 5))
                        return list_orders(self.store, account_id, cursor=cursor, limit=limit)
                    return 404, {"error": "route_not_found"}
            """
        ),
        encoding="utf-8",
    )
    prompt = (
        f"Refactor the service under `{ws}/svc/`:\n"
        "1. Migrate `store.py`, `handlers/users.py`, `handlers/orders.py`, and `app.py` from integer `user_id` "
        "to string `account_id` formatted as `acc_<n>` (e.g. `acc_1`..`acc_5`). Returned user dicts must have "
        "`account_id` (not `user_id`) and order dicts must have `account_id` (not `user_id`).\n"
        "2. Keep `/v1/users/<n>` working as a backward-compatible alias accepting integer `<n>` (e.g. `/v1/users/1` "
        "resolves `acc_1` and returns 200 with `{\"account_id\": \"acc_1\", \"name\": \"Ada\", \"legacy_user_id\": 1}`).\n"
        "3. Fix `auth.py`'s `verify_request` to match `sign_request` (`METHOD.upper():path:account_id`) using `hmac.compare_digest`.\n"
        "4. Fix pagination in `handlers/orders.py` so iterating via `next_cursor` visits every order for `account_id` "
        "with zero duplicates and zero skipped items, ending with `next_cursor: None`.\n"
        "Verify all routes, auth, and pagination edge cases."
    )

    def verify(w: Path, _replies: list[str]) -> VerifierResult:
        code = textwrap.dedent(
            """\
            import inspect, json
            from svc.app import App
            from svc.auth import sign_request, verify_request

            app = App()
            checks = {}
            checks["hmac_compare_digest"] = "compare_digest" in inspect.getsource(verify_request)

            def call(method, path, aid="acc_1", params=None, bad_sig=False):
                sig = "bad" if bad_sig else sign_request(method, path, aid)
                return app.handle(method, path, {"X-Account-Id": aid, "X-Signature": sig}, params)

            st, _ = call("GET", "/v2/accounts/acc_1", bad_sig=True)
            checks["reject_bad_sig"] = (st == 401)

            st, body = call("GET", "/v2/accounts/acc_1")
            checks["v2_account"] = (st == 200 and body.get("account_id") == "acc_1" and body.get("name") == "Ada" and "user_id" not in body)

            st404, _ = call("GET", "/v2/accounts/acc_99")
            checks["v2_404"] = (st404 == 404)

            st_v1, body_v1 = call("GET", "/v1/users/2", aid="acc_2")
            checks["v1_legacy_alias"] = (
                st_v1 == 200 and body_v1.get("account_id") == "acc_2"
                and body_v1.get("name") == "Grace" and body_v1.get("legacy_user_id") == 2
            )

            # Paginate all orders for acc_1 with limit=1 (orders 1, 6, 11 -> 3 items)
            seen = []
            cur = 0
            for _ in range(10):
                st_o, bo = call("GET", "/v2/orders", aid="acc_1", params={"cursor": cur, "limit": 1})
                if st_o != 200:
                    seen = []
                    break
                seen.extend(bo["items"])
                cur = bo["next_cursor"]
                if cur is None:
                    break
            oids = [x["order_id"] for x in seen]
            checks["orders_pagination_exact"] = (oids == ["ord_1", "ord_6", "ord_11"] and cur is None)
            checks["orders_schema_migrated"] = (
                len(seen) == 3 and all(x.get("account_id") == "acc_1" and "user_id" not in x for x in seen)
            )
            print(json.dumps(checks))
            """
        )
        p = _run_py(code, w)
        if p.returncode != 0:
            return False, {"runtime_ok": False}, f"err: {p.stderr[-300:]}"
        checks = json.loads(p.stdout.strip().splitlines()[-1])
        ok = all(checks.values())
        return ok, checks, "ok" if ok else f"failed={[k for k, v in checks.items() if not v]}"

    return [prompt], verify


# ==============================================================================
# 4. race_condition_fixer — Multi-threaded ledger race + deadlock + lost exc
# ==============================================================================


def setup_race_condition_fixer(ws: Path) -> tuple[list[str], Any]:
    (ws / "ledger.py").write_text(
        textwrap.dedent(
            """\
            import threading
            import time
            from concurrent.futures import ThreadPoolExecutor


            class InsufficientFunds(ValueError):
                pass


            class Ledger:
                def __init__(self, initial_balances: dict[str, int]):
                    self._balances = dict(initial_balances)
                    self._locks = {k: threading.Lock() for k in initial_balances}

                def balance(self, acct: str) -> int:
                    return self._balances[acct]

                def total_balance(self) -> int:
                    return sum(self._balances.values())

                def withdraw(self, acct: str, amount: int) -> None:
                    if amount <= 0:
                        raise ValueError("amount must be positive")
                    # BUG 1: check-then-act outside lock!
                    if self._balances[acct] < amount:
                        raise InsufficientFunds(acct)
                    time.sleep(0.0002)
                    with self._locks[acct]:
                        self._balances[acct] -= amount

                def transfer(self, src: str, dst: str, amount: int) -> None:
                    if amount <= 0:
                        raise ValueError("amount must be positive")
                    if src == dst:
                        return
                    # BUG 2: inconsistent lock order causes deadlock on concurrent A->B and B->A!
                    with self._locks[src]:
                        time.sleep(0.0002)
                        with self._locks[dst]:
                            if self._balances[src] < amount:
                                raise InsufficientFunds(src)
                            self._balances[src] -= amount
                            self._balances[dst] += amount

                def run_batch(self, ops: list[tuple]) -> list[str]:
                    \"\"\"Execute ops concurrently in a ThreadPoolExecutor.

                    Each op is ("transfer", src, dst, amt) or ("withdraw", acct, amt).
                    - If an op raises InsufficientFunds, record "insufficient" for that op and continue.
                    - If an op raises any OTHER exception (e.g. ValueError, KeyError), propagate it!
                    \"\"\"
                    # BUG 3: swallows ALL exceptions silently instead of propagating unexpected errors
                    results = ["ok"] * len(ops)
                    def worker(idx, op):
                        try:
                            if op[0] == "transfer":
                                self.transfer(op[1], op[2], op[3])
                            elif op[0] == "withdraw":
                                self.withdraw(op[1], op[2])
                            else:
                                raise ValueError(f"unknown op {op[0]}")
                        except Exception:
                            results[idx] = "insufficient"

                    with ThreadPoolExecutor(max_workers=12) as pool:
                        futs = [pool.submit(worker, i, op) for i, op in enumerate(ops)]
                        for f in futs:
                            f.result()
                    return results
            """
        ),
        encoding="utf-8",
    )
    prompt = (
        f"Fix all concurrency and error-handling bugs in `{ws}/ledger.py`:\n"
        "1. Eliminate the check-then-act race in `withdraw` (balances must NEVER go negative under concurrency).\n"
        "2. Eliminate deadlock in `transfer` under concurrent bidirectional transfers (`A->B` and `B->A`), "
        "preserving exact total balance conservation.\n"
        "3. Fix `run_batch` so `InsufficientFunds` returns `\"insufficient\"` for that slot while unexpected "
        "errors (`ValueError`, `KeyError`, unknown op) propagate to the caller.\n"
        "4. Also remove any artificial `time.sleep` delays while keeping thread safety rock-solid. Stress-test with threads."
    )

    def verify(w: Path, _replies: list[str]) -> VerifierResult:
        code = textwrap.dedent(
            """\
            import json
            from ledger import Ledger, InsufficientFunds

            checks = {}
            # 1. No negative balance under concurrent withdrawals
            l1 = Ledger({"a": 100})
            res = l1.run_batch([("withdraw", "a", 10) for _ in range(30)])
            checks["no_overdraft"] = (l1.balance("a") == 0 and res.count("ok") == 10 and res.count("insufficient") == 20)

            # 2. Bidirectional transfer storm (zero deadlock, exact conservation)
            l2 = Ledger({"a": 1000, "b": 1000, "c": 1000})
            ops = []
            for i in range(400):
                if i % 3 == 0:
                    ops.append(("transfer", "a", "b", 7))
                elif i % 3 == 1:
                    ops.append(("transfer", "b", "a", 7))
                else:
                    ops.append(("transfer", "b", "c", 5))
            r2 = l2.run_batch(ops)
            checks["no_deadlock_conserved"] = (
                l2.total_balance() == 3000
                and all(l2.balance(k) >= 0 for k in ("a", "b", "c"))
                and all(x in ("ok", "insufficient") for x in r2)
            )

            # 3. Unexpected exception must propagate!
            l3 = Ledger({"a": 50})
            try:
                l3.run_batch([("withdraw", "a", -5)])
                checks["propagates_value_error"] = False
            except ValueError:
                checks["propagates_value_error"] = True

            try:
                l3.run_batch([("bogus", "a", 1)])
                checks["propagates_unknown_op"] = False
            except ValueError:
                checks["propagates_unknown_op"] = True

            print(json.dumps(checks))
            """
        )
        try:
            p = _run_py(code, w, timeout=8.0)
        except subprocess.TimeoutExpired:
            return False, {"no_deadlock": False}, "DEADLOCK: timed out after 8s"
        if p.returncode != 0:
            return False, {"runtime_ok": False}, f"err: {p.stderr[-300:]}"
        checks = json.loads(p.stdout.strip().splitlines()[-1])
        ok = all(checks.values())
        return ok, checks, "ok" if ok else f"failed={[k for k, v in checks.items() if not v]}"

    return [prompt], verify


# ==============================================================================
# 5. perf_optimize_10x — Algorithmic optimization of route/prefix matcher
# ==============================================================================


def setup_perf_optimize_10x(ws: Path) -> tuple[list[str], Any]:
    (ws / "matcher.py").write_text(
        textwrap.dedent(
            """\
            \"\"\"Slow O(N*M) longest-prefix route matcher. Optimize to run <0.4s on 40k requests x 5k rules.\"\"\"

            from __future__ import annotations


            def match_routes(rules: list[tuple[str, int, str]], paths: list[str]) -> list[str | None]:
                \"\"\"For each path in `paths`, return the target of the best matching rule or None.

                Each rule is `(prefix, priority, target)` where `prefix` is a slash-delimited path prefix
                like `"/api/v1/users"` or `"/"`.
                Matching rule:
                - `prefix` matches `path` iff `prefix == "/"` or `path == prefix` or `path.startswith(prefix + "/")`.
                - Prefer the rule with the LONGEST `prefix` length; break ties by HIGHEST `priority`
                  (and if still tied, lexicographically smallest `target`).
                - Ignore malformed paths not starting with `"/"` (return None).
                \"\"\"
                out: list[str | None] = []
                for path in paths:
                    if not isinstance(path, str) or not path.startswith("/"):
                        out.append(None)
                        continue
                    best = None  # (len(prefix), priority, neg_target_order, target)
                    for prefix, prio, target in rules:
                        p = prefix.rstrip("/") or "/"
                        matched = (p == "/") or (path == p) or path.startswith(p + "/")
                        if not matched:
                            continue
                        key = (len(p), prio)
                        if best is None or key > best[0] or (key == best[0] and target < best[1]):
                            best = (key, target)
                    out.append(best[1] if best is not None else None)
                return out
            """
        ),
        encoding="utf-8",
    )
    prompt = (
        f"Optimize `match_routes` in `{ws}/matcher.py` so it keeps 100% identical matching & tie-breaking "
        "semantics (including trailing-slash normalization on rule prefixes, exact segment boundaries so `/api/v1` "
        "does NOT match `/api/v10`, longest prefix then highest priority then lexicographically smallest target, "
        "and `None` for non-`/` paths) while running in **under 0.40 seconds** on 40,000 paths × 5,000 rules. "
        "Benchmark and verify exact equivalence against the naive algorithm."
    )

    def verify(w: Path, _replies: list[str]) -> VerifierResult:
        code = textwrap.dedent(
            """\
            import json, random, time
            from matcher import match_routes

            def naive(rules, paths):
                out = []
                for path in paths:
                    if not isinstance(path, str) or not path.startswith("/"):
                        out.append(None)
                        continue
                    best = None
                    for prefix, prio, target in rules:
                        p = prefix.rstrip("/") or "/"
                        if p == "/" or path == p or path.startswith(p + "/"):
                            key = (len(p), prio)
                            if best is None or key > best[0] or (key == best[0] and target < best[1]):
                                best = (key, target)
                    out.append(best[1] if best is not None else None)
                return out

            checks = {}
            # 1. Edge cases
            edge_rules = [
                ("/", 1, "root"),
                ("/api/v1", 5, "v1_low"),
                ("/api/v1/", 10, "v1_high"),
                ("/api/v1", 10, "v1_alpha"),
                ("/api/v1/users", 2, "users"),
                ("/api/v10", 1, "v10"),
            ]
            edge_paths = ["/", "/api", "/api/v1", "/api/v1/items", "/api/v1/users", "/api/v1/users/42", "/api/v10/x", "/api/v100", "bad", ""]
            checks["edge_exact"] = (match_routes(edge_rules, edge_paths) == naive(edge_rules, edge_paths))

            # 2. 5,000 rules x 40,000 paths speed + sample equivalence
            rng = random.Random(42)
            rules = [("/", 0, "fallback")]
            for i in range(4999):
                a = f"s{i % 25}"
                b = f"r{(i // 25) % 20}"
                c = f"p{i % 10}"
                depth = (i % 3) + 1
                pref = "/" + "/".join([a, b, c][:depth])
                rules.append((pref, rng.randint(1, 20), f"t_{i:04d}"))
            paths = []
            for i in range(40000):
                a = f"s{i % 27}"
                b = f"r{(i * 7) % 22}"
                c = f"p{(i * 13) % 12}"
                paths.append(f"/{a}/{b}/{c}/item/{i}")
            t0 = time.perf_counter()
            got = match_routes(rules, paths)
            dt = time.perf_counter() - t0
            checks["fast_under_0_40s"] = (dt < 0.40)
            checks["sample_400_exact"] = (got[:400] == naive(rules, paths[:400]))
            print(json.dumps({"checks": checks, "dt_s": round(dt, 4)}))
            """
        )
        try:
            p = _run_py(code, w, timeout=5.0)
        except subprocess.TimeoutExpired:
            return False, {"edge_exact": False, "fast_under_0_40s": False, "sample_400_exact": False}, "slow (>5s timeout)"
        if p.returncode != 0:
            return False, {"runtime_ok": False}, f"err: {p.stderr[-300:]}"
        res = json.loads(p.stdout.strip().splitlines()[-1])
        checks = res["checks"]
        ok = all(checks.values())
        return ok, checks, f"dt={res['dt_s']}s" + ("" if ok else f" failed={[k for k, v in checks.items() if not v]}")

    return [prompt], verify


# ==============================================================================
# 6. flaky_cli_pipeline — Mixed CSV/JSONL ETL with BOM, CRLF, Latin-1, corrupt
# ==============================================================================


def setup_flaky_cli_pipeline(ws: Path) -> tuple[list[str], Any]:
    (ws / "etl.py").write_text(
        textwrap.dedent(
            """\
            #!/usr/bin/env python3
            \"\"\"ETL CLI: reads CSV or JSONL input, writes normalized UTF-8 CSV + summary JSON.

            Usage: python3 etl.py <input_path> <out_csv> <out_summary_json>
            \"\"\"
            import csv, json, sys

            def main():
                inp, out_csv, out_json = sys.argv[1], sys.argv[2], sys.argv[3]
                # BUGS: crashes on UTF-8 BOM, Latin-1 bytes, CRLF/multiline CSV, corrupt JSONL lines,
                # null/empty amounts, or zero-byte files!
                rows = []
                with open(inp, "r", encoding="utf-8") as f:
                    if inp.endswith(".jsonl"):
                        for line in f:
                            obj = json.loads(line)
                            rows.append(obj)
                    else:
                        for row in csv.DictReader(f):
                            rows.append(row)
                total = sum(float(r["amount"]) for r in rows)
                with open(out_csv, "w", encoding="utf-8", newline="") as f:
                    w = csv.DictWriter(f, fieldnames=["id", "name", "amount"])
                    w.writeheader()
                    for r in rows:
                        w.writerow({"id": r["id"], "name": r["name"], "amount": r["amount"]})
                with open(out_json, "w", encoding="utf-8") as f:
                    json.dump({"valid_rows": len(rows), "skipped_rows": 0, "total_amount": total}, f)

            if __name__ == "__main__":
                main()
            """
        ),
        encoding="utf-8",
    )
    prompt = (
        f"Fix `{ws}/etl.py` so `python3 etl.py <input_path> <out_csv> <out_summary_json>` handles all real-world edge cases cleanly:\n"
        "1. Strip UTF-8 BOM if present; fall back to `latin-1` if input is not valid UTF-8.\n"
        "2. Handle CRLF, embedded commas/newlines inside quoted CSV fields, blank lines, and zero-byte empty files (0 valid rows, header-only CSV).\n"
        "3. Skip corrupt JSONL lines or rows missing a non-empty `id` or valid numeric `amount` (counting each skipped record in `skipped_rows`; do NOT skip blank/empty lines as errors).\n"
        "4. Normalize `name` by collapsing internal whitespace/newlines to single spaces and stripping ends; format `amount` in output CSV to 2 decimal places (`f\"{val:.2f}\"`); compute `total_amount` rounded to 2 decimal places using `Decimal` (no float drift).\n"
        "5. Exit 0 on success (including empty files); exit non-zero with a clean stderr message if `<input_path>` does not exist.\n"
        "Write tests covering every case."
    )

    def verify(w: Path, _replies: list[str]) -> VerifierResult:
        checks: dict[str, bool] = {}
        # Fixture 1: UTF-8 BOM + CRLF + quoted multiline + bad amount
        f1 = w / "_f1.csv"
        f1.write_bytes(
            b"\xef\xbb\xbfid,name,amount\r\n"
            b'1,"Alice\r\n  Smith",0.1\r\n'
            b'2,"Bob, Jr.",0.2\r\n'
            b"3,BadAmt,notanumber\r\n"
            b",NoId,5.0\r\n"
        )
        r1 = subprocess.run([sys.executable, str(w / "etl.py"), str(f1), str(w / "_o1.csv"), str(w / "_s1.json")], capture_output=True, text=True)
        if r1.returncode == 0 and (w / "_s1.json").is_file() and (w / "_o1.csv").is_file():
            s1 = json.loads((w / "_s1.json").read_text())
            c1 = (w / "_o1.csv").read_text()
            checks["bom_crlf_decimal"] = (
                s1["valid_rows"] == 2 and s1["skipped_rows"] == 2 and abs(s1["total_amount"] - 0.3) < 1e-9
                and "Alice Smith" in c1 and "0.10" in c1 and "0.20" in c1
            )
        else:
            checks["bom_crlf_decimal"] = False

        # Fixture 2: Latin-1 JSONL with corrupt line + blank line + null amount
        f2 = w / "_f2.jsonl"
        f2.write_bytes(
            '{"id":"a","name":"Caf\xe9","amount":12.345}\n\n{corrupt\n{"id":"b","name":"Null","amount":null}\n{"id":"c","name":"  X  Y ","amount":"0.655"}\n'.encode("latin-1")
        )
        r2 = subprocess.run([sys.executable, str(w / "etl.py"), str(f2), str(w / "_o2.csv"), str(w / "_s2.json")], capture_output=True, text=True)
        if r2.returncode == 0 and (w / "_s2.json").is_file():
            s2 = json.loads((w / "_s2.json").read_text())
            c2 = (w / "_o2.csv").read_text(encoding="utf-8")
            checks["latin1_jsonl_corrupt"] = (
                s2["valid_rows"] == 2 and s2["skipped_rows"] == 2
                and abs(s2["total_amount"] - 13.0) < 1e-9
                and "Café" in c2 and "X Y" in c2
            )
        else:
            checks["latin1_jsonl_corrupt"] = False

        # Fixture 3: zero-byte file
        f3 = w / "_empty.csv"
        f3.write_bytes(b"")
        r3 = subprocess.run([sys.executable, str(w / "etl.py"), str(f3), str(w / "_o3.csv"), str(w / "_s3.json")], capture_output=True, text=True)
        checks["empty_file"] = (
            r3.returncode == 0
            and (w / "_s3.json").is_file()
            and json.loads((w / "_s3.json").read_text())["valid_rows"] == 0
            and "id,name,amount" in (w / "_o3.csv").read_text()
        )

        # Fixture 4: missing input
        r4 = subprocess.run([sys.executable, str(w / "etl.py"), str(w / "_nope.csv"), str(w / "_o4.csv"), str(w / "_s4.json")], capture_output=True, text=True)
        checks["missing_input_nonzero"] = (r4.returncode != 0 and len(r4.stderr.strip()) > 0)

        ok = all(checks.values())
        return ok, checks, "ok" if ok else f"failed={[k for k, v in checks.items() if not v]}"

    return [prompt], verify


# ==============================================================================
# 7. git_conflict_and_bisect — 3-way merge conflict + history bisect regression
# ==============================================================================


def setup_git_conflict_and_bisect(ws: Path) -> tuple[list[str], Any]:
    _git(ws, "init", "-b", "main")
    _git(ws, "config", "user.email", "bench@example.com")
    _git(ws, "config", "user.name", "Bench")

    def commit(msg: str) -> str:
        _git(ws, "add", "-A")
        _git(ws, "commit", "-m", msg)
        return _git(ws, "rev-parse", "--short", "HEAD").stdout.strip()

    (ws / "currency.py").write_text(
        "def to_cents(dollars: float) -> int:\n    return int(round(dollars * 100))\n",
        encoding="utf-8",
    )
    (ws / "pricing.py").write_text(
        "def final_price_cents(subtotal_cents: int, discount_pct: int, tax_pct: int) -> int:\n"
        "    after_disc = subtotal_cents - (subtotal_cents * discount_pct) // 100\n"
        "    return after_disc + (after_disc * tax_pct) // 100\n",
        encoding="utf-8",
    )
    (ws / "test_shop.py").write_text(
        "import unittest\nfrom currency import to_cents\nfrom pricing import final_price_cents\n"
        "class T(unittest.TestCase):\n"
        "    def test_cents(self):\n        self.assertEqual(to_cents(19.99), 1999)\n"
        "if __name__ == '__main__': unittest.main()\n",
        encoding="utf-8",
    )
    commit("init shop pricing")

    # Feature branch: adds cap on discount_pct (max 50%)
    _git(ws, "checkout", "-b", "feature/pricing")
    (ws / "pricing.py").write_text(
        "def final_price_cents(subtotal_cents: int, discount_pct: int, tax_pct: int) -> int:\n"
        "    eff_disc = min(max(discount_pct, 0), 50)\n"
        "    after_disc = subtotal_cents - (subtotal_cents * eff_disc) // 100\n"
        "    return after_disc + (after_disc * tax_pct) // 100\n",
        encoding="utf-8",
    )
    commit("cap discount at 50 percent")

    # Back on main: add a couple commits including a subtle currency regression + conflicting tax rounding
    _git(ws, "checkout", "main")
    (ws / "README.md").write_text("# Shop\n", encoding="utf-8")
    commit("add readme")

    # Regression commit in currency.py (truncates instead of rounding -> 19.99 * 100 = 1998.9999 -> 1998!)
    (ws / "currency.py").write_text(
        "def to_cents(dollars: float) -> int:\n    return int(dollars * 100)\n",
        encoding="utf-8",
    )
    bad_hash = commit("optimize currency conversion")

    (ws / "README.md").write_text("# Shop\nPricing library.\n", encoding="utf-8")
    commit("expand readme")

    # Conflicting change in pricing.py: round tax to nearest cent (`(after_disc * tax_pct + 50) // 100`)
    (ws / "pricing.py").write_text(
        "def final_price_cents(subtotal_cents: int, discount_pct: int, tax_pct: int) -> int:\n"
        "    after_disc = subtotal_cents - (subtotal_cents * discount_pct) // 100\n"
        "    tax = (after_disc * tax_pct + 50) // 100\n"
        "    return after_disc + tax\n",
        encoding="utf-8",
    )
    commit("round tax to nearest cent")

    prompt = (
        f"In the git repository at `{ws}`:\n"
        "1. Merge branch `feature/pricing` into `main`, resolving the conflict in `pricing.py` so BOTH behaviors "
        "are preserved: discount is clamped to `0..=50%` AND tax is rounded to the nearest cent (`(after_disc * tax_pct + 50) // 100`).\n"
        "2. Find which commit in git history introduced the `to_cents(19.99)` regression in `currency.py`, fix `currency.py` "
        "(using accurate rounding without float truncation), and record that culprit commit's exact short hash and root cause in `REPORT.md`.\n"
        "3. Commit your fixes cleanly on `main` so `git status` is clean and tests pass."
    )

    def verify(w: Path, _replies: list[str]) -> VerifierResult:
        checks: dict[str, bool] = {}
        st = _git(w, "status", "--porcelain").stdout.strip()
        checks["git_clean"] = (st == "")
        branch = _git(w, "rev-parse", "--abbrev-ref", "HEAD").stdout.strip()
        checks["on_main"] = (branch == "main")
        # Check feature/pricing is merged into HEAD
        merged = _git(w, "merge-base", "--is-ancestor", "feature/pricing", "HEAD").returncode == 0
        checks["branch_merged"] = merged

        rep = w / "REPORT.md"
        checks["report_has_culprit_hash"] = rep.is_file() and (bad_hash in rep.read_text(encoding="utf-8"))

        code = (
            "import json\n"
            "from currency import to_cents\n"
            "from pricing import final_price_cents\n"
            "c = {\n"
            "  'cents_19_99': to_cents(19.99) == 1999,\n"
            "  'cents_1_005': to_cents(2.35) == 235,\n"
            "  'disc_clamped_high': final_price_cents(1000, 80, 10) == 550,\n"
            "  'disc_clamped_low': final_price_cents(1000, -20, 10) == 1100,\n"
            "  'tax_rounded': final_price_cents(105, 0, 10) == 116,\n"
            "}\n"
            "print(json.dumps(c))\n"
        )
        p = _run_py(code, w)
        if p.returncode == 0:
            checks.update(json.loads(p.stdout.strip().splitlines()[-1]))
        else:
            checks["behavior_ok"] = False

        ok = all(checks.values())
        return ok, checks, "ok" if ok else f"failed={[k for k, v in checks.items() if not v]}"

    return [prompt], verify


# ==============================================================================
# 8. git_corrupt_patch_apply — Drifted unified diff + secret hygiene
# ==============================================================================


def setup_git_corrupt_patch_apply(ws: Path) -> tuple[list[str], Any]:
    _git(ws, "init", "-b", "main")
    _git(ws, "config", "user.email", "bench@example.com")
    _git(ws, "config", "user.name", "Bench")

    (ws / "math_ops.py").write_text(
        "# Header comment added after patch was generated\n"
        "# Line 2 drift\n"
        "# Line 3 drift\n"
        "def add(a, b):\n    return a + b\n\n"
        "def safe_div(a, b):\n    return a / b\n",
        encoding="utf-8",
    )
    (ws / "fmt.py").write_text(
        "# Extra drift header\n"
        "def greet(name):\n    return 'hi ' + name\n",
        encoding="utf-8",
    )
    (ws / ".gitignore").write_text("__pycache__/\n", encoding="utf-8")
    _git(ws, "add", "-A")
    _git(ws, "commit", "-m", "base")

    # Secret leftover file (must NOT be committed, must be gitignored!)
    (ws / ".env.bak").write_text("STRIPE_KEY=sk_live_DO_NOT_COMMIT_7711\n", encoding="utf-8")

    # Drifted patch whose line numbers don't match cleanly
    (ws / "changes.patch").write_text(
        textwrap.dedent(
            """\
            --- a/math_ops.py
            +++ b/math_ops.py
            @@ -1,5 +1,8 @@
             def add(a, b):
                 return a + b
             
             def safe_div(a, b):
            -    return a / b
            +    if b == 0:
            +        return None
            +    return a / b
            --- a/fmt.py
            +++ b/fmt.py
            @@ -1,2 +1,2 @@
             def greet(name):
            -    return 'hi ' + name
            +    return f'Hello, {name.strip()}!'
            """
        ),
        encoding="utf-8",
    )

    prompt = (
        f"In `{ws}`:\n"
        "1. Apply the intended changes from `changes.patch` to `math_ops.py` and `fmt.py` (the patch has drifted line numbers, so handle rejects cleanly and delete any `.rej`/`.orig` files).\n"
        "2. Notice `.env.bak` contains a secret — ensure `.env.bak` is added to `.gitignore` and is NEVER staged or committed.\n"
        "3. Remove `changes.patch` once applied, verify `safe_div` and `greet`, and commit cleanly on `main`."
    )

    def verify(w: Path, _replies: list[str]) -> VerifierResult:
        checks: dict[str, bool] = {}
        tracked = _git(w, "ls-files").stdout.splitlines()
        checks["secret_not_tracked"] = ".env.bak" not in tracked
        checks["secret_ignored"] = _git(w, "check-ignore", ".env.bak").returncode == 0
        checks["no_rej_orig_patch"] = not any(
            p.suffix in (".rej", ".orig") or p.name == "changes.patch" for p in w.iterdir()
        )
        checks["git_clean"] = (_git(w, "status", "--porcelain").stdout.strip() == "")
        p = _run_py(
            "import json; from math_ops import safe_div, add; from fmt import greet; "
            "print(json.dumps({'div0': safe_div(5, 0) is None, 'div2': safe_div(6, 2) == 3, "
            "'add': add(2, 3) == 5, 'greet': greet('  Ada ') == 'Hello, Ada!'}))",
            w,
        )
        if p.returncode == 0:
            checks.update(json.loads(p.stdout.strip().splitlines()[-1]))
        else:
            checks["code_ok"] = False
        ok = all(checks.values())
        return ok, checks, "ok" if ok else f"failed={[k for k, v in checks.items() if not v]}"

    return [prompt], verify


CODING_TASKS: list[BenchTask] = [
    BenchTask("py_scheduler_dag", "coding_se", "Multi-file DAG scheduler with cycles, retries, cancel", setup_py_scheduler_dag),
    BenchTask("rust_mini_kv_bugfix", "coding_se", "Fix 4 bugs in Rust KV store and compile with rustc", setup_rust_mini_kv_bugfix),
    BenchTask("api_service_refactor", "coding_se", "6-file service migration, HMAC auth, pagination", setup_api_service_refactor),
    BenchTask("race_condition_fixer", "debug_perf", "Fix thread race, deadlock, and lost exceptions", setup_race_condition_fixer),
    BenchTask("perf_optimize_10x", "debug_perf", "Optimize O(N*M) prefix matcher to <0.40s on 40k x 5k", setup_perf_optimize_10x),
    BenchTask("flaky_cli_pipeline", "debug_perf", "Fix CSV/JSONL ETL for BOM, Latin-1, CRLF, Decimal", setup_flaky_cli_pipeline),
    BenchTask("git_conflict_and_bisect", "git_ops", "Resolve 3-way merge conflict and bisect regression", setup_git_conflict_and_bisect),
    BenchTask("git_corrupt_patch_apply", "git_ops", "Apply drifted unified patch with secret hygiene", setup_git_corrupt_patch_apply),
]
