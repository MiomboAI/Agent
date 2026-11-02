//! Engine abstraction: one continuing conversation per thread.
//!
//! `CommandEngine` runs any command with the prompt on stdin (what the
//! mock engine script and tests use). `MuseEngine` is the real muse
//! CLI adapter, mirroring the verified JavaScript adapter: one-shot
//! `muse exec --json` front turns (read-only), MSP JSONL parsing, and
//! tmux child sessions running the muse TUI for delegated work.
//! `CliEngine` is the multi-engine adapter ported from the JS
//! supervisor's `ENGINES` table (codex, claude, pi, grok, kimi, agy,
//! plus muse through the same dispatch): per-engine one-shot CLI
//! turns with stdin closed, per-engine output parsing, and per-engine
//! tmux child bring-up (argv, trust keys, ready detection).

use crate::state::Config;
use crate::tmux::Tmux;
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

/// The only muse model id that serves. The bare `muse-wonder-full`
/// does NOT serve; always use the `-1.0` form (verified in the JS).
pub const MUSE_MODEL: &str = "muse-wonder-full-1.0";

pub const MUSE_PROBE_PROMPT: &str = "Reply with exactly MUSE_PROBE_OK and nothing else.";
pub const MUSE_PROBE_EXPECTED: &str = "MUSE_PROBE_OK";

#[derive(Debug, Clone)]
pub struct Turn {
    pub response: String,
    pub conversation_id: Option<String>,
    /// Model that actually served the turn, when the engine reports it
    /// (muse: `run.model.configured`). For logging only.
    pub served_model: Option<String>,
}

/// Which configuration slot a turn serves (the JS `runSlotTurn`
/// slot names): the conversation front end, or the heartbeat slot
/// (which defaults to the front end's values; see [`Slot`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TurnSlot {
    Conversation,
    Heartbeat,
}

/// One role slot's model settings (the JS `CONFIG.conversation` /
/// `CONFIG.heartbeat` / `CONFIG.subagents` objects). Empty strings
/// mean "not configured", exactly as in the JS slots.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Slot {
    pub model: String,
    pub effort: String,
    pub service_tier: String,
}

impl Slot {
    pub fn new(model: &str, effort: &str) -> Self {
        Slot {
            model: model.to_string(),
            effort: effort.to_string(),
            service_tier: String::new(),
        }
    }

    pub fn front(config: &Config) -> Self {
        Slot {
            model: config.front_model.clone(),
            effort: config.front_effort.clone(),
            service_tier: config.front_service_tier.clone(),
        }
    }

    pub fn heartbeat(config: &Config) -> Self {
        Slot {
            model: config.heartbeat_model.clone(),
            effort: config.heartbeat_effort.clone(),
            service_tier: config.heartbeat_service_tier.clone(),
        }
    }

    pub fn subagents(config: &Config) -> Self {
        Slot {
            model: config.sub_model.clone(),
            effort: config.sub_effort.clone(),
            service_tier: String::new(),
        }
    }
}

pub trait Engine {
    fn turn(&self, prompt: &str, conversation_id: Option<&str>) -> Result<Turn, String>;

    /// One turn in a role slot, run in a per-thread working directory
    /// (the JS `runSlotTurn`, which passes `threadWorkdir(key)` to
    /// every adapter — some engines' session resume is
    /// workdir-sensitive). Default: slot and workdir are ignored.
    fn turn_in(
        &self,
        prompt: &str,
        conversation_id: Option<&str>,
        _slot: TurnSlot,
        _workdir: &Path,
    ) -> Result<Turn, String> {
        self.turn(prompt, conversation_id)
    }

    /// Re-read the supervisor configuration before a turn, so a
    /// `config_set` change takes effect from the next turn (the JS
    /// adapters read the global slot config on every call). Default:
    /// configuration is fixed at construction.
    fn apply_config(&self, _config: &Config) {}
}

/// Runs `program args...`, prompt on stdin, stdout as the reply.
pub struct CommandEngine {
    pub program: String,
    pub args: Vec<String>,
}

impl Engine for CommandEngine {
    fn turn(&self, prompt: &str, conversation_id: Option<&str>) -> Result<Turn, String> {
        let mut child = Command::new(&self.program)
            .args(&self.args)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .map_err(|e| format!("engine spawn failed: {e}"))?;
        if let Some(mut stdin) = child.stdin.take() {
            let _ = stdin.write_all(prompt.as_bytes());
        }
        let out = child.wait_with_output().map_err(|e| format!("engine wait failed: {e}"))?;
        if !out.status.success() {
            return Err(format!(
                "engine failed: {}",
                String::from_utf8_lossy(&out.stderr).trim()
            ));
        }
        Ok(Turn {
            response: String::from_utf8_lossy(&out.stdout).into_owned(),
            conversation_id: conversation_id.map(str::to_string),
            served_model: None,
        })
    }
}

/// Canned engine for unit and end-to-end tests.
pub struct MockEngine {
    pub reply: String,
}

impl Engine for MockEngine {
    fn turn(&self, _prompt: &str, conversation_id: Option<&str>) -> Result<Turn, String> {
        Ok(Turn {
            response: self.reply.clone(),
            conversation_id: conversation_id.map(str::to_string).or_else(|| Some("mock-conv-1".to_string())),
            served_model: None,
        })
    }
}

/// Normalize a configured muse model id: empty/mock and the bare
/// non-serving id all become [`MUSE_MODEL`].
pub fn normalize_muse_model(model: &str) -> String {
    match model.trim() {
        "" | "mock" | "muse-wonder-full" => MUSE_MODEL.to_string(),
        m => m.to_string(),
    }
}

/// Muse effort mapping is identity: the supervisor vocabulary is the
/// CLI tier (`muse exec --help`: none|minimal|low|medium|high|xhigh|
/// max|ultra). Unknown values are dropped rather than passed through,
/// like the JS adapter's map returning null.
pub fn muse_effort(effort: Option<&str>) -> Option<String> {
    match effort.map(str::trim) {
        Some(e @ ("none" | "minimal" | "low" | "medium" | "high" | "xhigh" | "max" | "ultra")) => {
            Some(e.to_string())
        }
        _ => None,
    }
}

/// Parse `muse exec --json` MSP JSONL output, mirroring the JS
/// adapter: final text from `run.terminal.completed` payload.text,
/// served model from `run.model.configured` payload.model_id, session
/// id from the session-kind stream id. Non-JSON and unrelated lines
/// are skipped.
pub fn parse_muse_output(stdout: &str, fallback_conversation_id: Option<&str>) -> Result<Turn, String> {
    let mut session_id: Option<String> = fallback_conversation_id.map(str::to_string);
    let mut served_model: Option<String> = None;
    let mut response = String::new();
    let mut terminal_completed = false;
    for line in stdout.lines() {
        if line.trim().is_empty() {
            continue;
        }
        let Ok(ev) = serde_json::from_str::<serde_json::Value>(line) else {
            continue;
        };
        if let Some(stream) = ev.get("stream") {
            if stream.get("kind").and_then(|k| k.as_str()) == Some("session") {
                if let Some(id) = stream.get("id").and_then(|i| i.as_str()) {
                    session_id = Some(id.to_string());
                }
            }
        }
        let payload = ev.get("payload");
        match ev.get("payload_type").and_then(|t| t.as_str()) {
            Some("run.model.configured") => {
                if let Some(m) = payload.and_then(|p| p.get("model_id")).and_then(|m| m.as_str()) {
                    served_model = Some(m.to_string());
                }
            }
            Some("run.terminal.completed") => {
                if let Some(p) = payload {
                    terminal_completed = p.get("terminal").and_then(|t| t.as_str()) == Some("completed");
                    if let Some(text) = p.get("text").and_then(|t| t.as_str()) {
                        response = text.to_string();
                    }
                }
            }
            _ => {}
        }
    }
    if !terminal_completed || response.is_empty() {
        return Err("no completed terminal text in muse output".to_string());
    }
    Ok(Turn { response, conversation_id: session_id, served_model })
}

/// Real muse front-turn engine: `muse exec --json --disable-shell
/// --disable-write` (read-only, like the JS adapter), resuming a
/// continuing conversation with `--session-id`. The prompt is an
/// argument and stdin is /dev/null, exactly as in the JS version.
pub struct MuseEngine {
    pub bin: String,
    model: std::sync::Mutex<String>,
    effort: std::sync::Mutex<Option<String>>,
    pub workdir: PathBuf,
    pub timeout: Duration,
}

impl MuseEngine {
    pub fn new(model: &str, effort: Option<String>, workdir: PathBuf) -> Self {
        MuseEngine {
            bin: std::env::var("MUSE_BIN").unwrap_or_else(|_| "muse".to_string()),
            model: std::sync::Mutex::new(normalize_muse_model(model)),
            effort: std::sync::Mutex::new(effort),
            workdir,
            timeout: Duration::from_millis(300_000),
        }
    }

    pub fn model(&self) -> String {
        self.model.lock().expect("muse model lock poisoned").clone()
    }

    /// Front slot from supervisor config: model `AGENT_MODEL`, effort
    /// `AGENT_EFFORT` (default `low` — the fast front end).
    pub fn from_config(config: &Config) -> Self {
        let effort = if config.front_effort.trim().is_empty() {
            Some("low".to_string())
        } else {
            muse_effort(Some(&config.front_effort))
        };
        let mut engine = MuseEngine::new(&config.front_model, effort, config.runtime_dir());
        engine.timeout = Duration::from_millis(config.timeout_ms);
        engine
    }

    pub fn args_for(&self, prompt: &str, conversation_id: Option<&str>) -> Vec<String> {
        let mut args = vec![
            "exec".to_string(),
            "--json".to_string(),
            "--disable-shell".to_string(),
            "--disable-write".to_string(),
            "--model".to_string(),
            self.model(),
        ];
        if let Some(eff) = self.effort.lock().expect("muse effort lock poisoned").clone() {
            args.push("--reasoning-effort".to_string());
            args.push(eff.clone());
        }
        if let Some(cid) = conversation_id {
            args.push("--session-id".to_string());
            args.push(cid.to_string());
        }
        args.push(prompt.to_string());
        args
    }

    /// One trivial probe turn. Used by `--selftest` opportunistically:
    /// a failure here distinguishes nothing by itself (auth, sandbox,
    /// network) — callers record the error, never attempt a re-login.
    pub fn probe(&self) -> Result<Turn, String> {
        self.turn(MUSE_PROBE_PROMPT, None)
    }
}

impl Engine for MuseEngine {
    fn apply_config(&self, config: &Config) {
        *self.model.lock().expect("muse model lock poisoned") =
            normalize_muse_model(&config.front_model);
        *self.effort.lock().expect("muse effort lock poisoned") =
            if config.front_effort.trim().is_empty() {
                Some("low".to_string())
            } else {
                muse_effort(Some(&config.front_effort))
            };
    }

    fn turn(&self, prompt: &str, conversation_id: Option<&str>) -> Result<Turn, String> {
        std::fs::create_dir_all(&self.workdir).map_err(|e| format!("muse workdir: {e}"))?;
        let mut child = Command::new(&self.bin)
            .args(self.args_for(prompt, conversation_id))
            .current_dir(&self.workdir)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .map_err(|e| format!("muse spawn failed: {e}"))?;
        let mut out_pipe = child.stdout.take().expect("stdout piped");
        let mut err_pipe = child.stderr.take().expect("stderr piped");
        let out_thread = std::thread::spawn(move || {
            let mut s = String::new();
            let _ = out_pipe.read_to_string(&mut s);
            s
        });
        let err_thread = std::thread::spawn(move || {
            let mut s = String::new();
            let _ = err_pipe.read_to_string(&mut s);
            s
        });
        let deadline = Instant::now() + self.timeout;
        let status = loop {
            match child.try_wait().map_err(|e| format!("muse wait failed: {e}"))? {
                Some(s) => break s,
                None => {
                    if Instant::now() >= deadline {
                        let _ = child.kill();
                        let _ = child.wait();
                        return Err(format!(
                            "muse exec timed out after {}ms",
                            self.timeout.as_millis()
                        ));
                    }
                    std::thread::sleep(Duration::from_millis(50));
                }
            }
        };
        let stdout = out_thread.join().unwrap_or_default();
        let stderr = err_thread.join().unwrap_or_default();
        if !status.success() {
            let tail: String = stderr.chars().rev().take(500).collect::<String>().chars().rev().collect();
            return Err(format!("muse exec failed ({status}): {}", tail.trim()));
        }
        parse_muse_output(&stdout, conversation_id)
    }
}

/// Single-quote one argument for `sh -c`.
pub fn shell_quote(arg: &str) -> String {
    format!("'{}'", arg.replace('\'', "'\\''"))
}

/// Child-session argv for the muse TUI, mirroring the JS adapter.
/// Sandbox is left ON: no `--disable-sandbox`, no `--yolo`.
pub fn muse_child_argv(bin: &str, model: &str, effort: Option<&str>) -> Vec<String> {
    let mut argv = vec![bin.to_string(), "--model".to_string(), normalize_muse_model(model)];
    if let Some(eff) = muse_effort(effort) {
        argv.push("--reasoning-effort".to_string());
        argv.push(eff);
    }
    argv.push("--trust-workspace".to_string());
    argv.push("--approval-mode".to_string());
    argv.push("never".to_string());
    argv
}

/// Sub-agent slot child argv from supervisor config (model
/// `SUBAGENT_MODEL`, effort `SUBAGENT_EFFORT`, default effort `max`).
pub fn muse_child_argv_from_config(config: &Config) -> Vec<String> {
    let bin = std::env::var("MUSE_BIN").unwrap_or_else(|_| "muse".to_string());
    let effort = if config.sub_effort.trim().is_empty() {
        Some("max")
    } else {
        Some(config.sub_effort.as_str())
    };
    muse_child_argv(&bin, &config.sub_model, effort)
}

pub fn muse_child_command(argv: &[String]) -> String {
    child_command(argv)
}

/// Shell-quoted child command line for `Tmux::create` (which runs it
/// via `sh -c`, like the JS argv form handed to tmux).
pub fn child_command(argv: &[String]) -> String {
    argv.iter().map(|a| shell_quote(a)).collect::<Vec<_>>().join(" ")
}

/// Verified TUI fact: a fresh-dir launch can show "Do you trust this
/// workspace?" with "Trust and continue" preselected; a bare Enter
/// accepts. `--trust-workspace` should skip it; this is the fallback.
pub fn muse_trust_keys(pane: &str) -> Option<Vec<&'static str>> {
    if pane.contains("Do you trust this workspace?") {
        Some(vec!["Enter"])
    } else {
        None
    }
}

/// Ready signal: the composer prompt (`❯`) is on screen.
pub fn muse_ready(pane: &str) -> bool {
    pane.contains('❯')
}

/// Outcome of bringing a muse TUI child session up: the fields the
/// JS `tmux_create` returns to the model.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChildBringUp {
    pub session: String,
    pub workdir: PathBuf,
    pub trust_prompt_accepted: bool,
    pub tui_ready: bool,
    pub enter_nudged: bool,
    pub pane_tail: String,
}

/// Launch the muse TUI in an existing work directory (TASK.md
/// already written). See [`launch_child`].
pub fn launch_muse_child(
    tmux: &Tmux,
    name: &str,
    workdir: &Path,
    argv: &[String],
) -> Result<ChildBringUp, String> {
    launch_child(tmux, name, workdir, argv, "muse")
}

/// Launch an engine TUI in an existing work directory (TASK.md
/// already written): accept the engine's trust prompt if shown, wait
/// for its ready signal, type the instruction, Enter, then a second
/// Enter (nudge) if the instruction still sits in the composer —
/// the first Enter after typing does not reliably submit. Mirrors
/// the bring-up half of the JS `tmux_create`, with each engine's
/// adapter supplying the trust keys and ready detection.
pub fn launch_child(
    tmux: &Tmux,
    name: &str,
    workdir: &Path,
    argv: &[String],
    engine: &str,
) -> Result<ChildBringUp, String> {
    tmux.create(name, &workdir.to_string_lossy(), &child_command(argv))?;
    let mut trust_accepted = false;
    let mut ready = false;
    for _ in 0..25 {
        if ready {
            break;
        }
        std::thread::sleep(Duration::from_secs(1));
        let pane = tmux.capture(name, 40).unwrap_or_default();
        if let Some(keys) = child_trust_keys(engine, &pane) {
            for k in keys {
                tmux.send_key(name, k)?;
                std::thread::sleep(Duration::from_millis(250));
            }
            trust_accepted = true;
            std::thread::sleep(Duration::from_millis(1500));
            continue;
        }
        if child_ready(engine, &pane) {
            ready = true;
        }
    }
    let instruction = "Read TASK.md in this directory and carry out the task it contains. When the task is complete, finish your reply with the line TASK_COMPLETE.";
    tmux.send_literal(name, instruction)?;
    std::thread::sleep(Duration::from_millis(700));
    tmux.send_key(name, "Enter")?;
    std::thread::sleep(Duration::from_millis(2500));
    let mut nudged = false;
    let bottom = tmux.capture(name, 14).unwrap_or_default();
    if bottom.contains("Read TASK.md in this directory") {
        tmux.send_key(name, "Enter")?;
        nudged = true;
        std::thread::sleep(Duration::from_millis(2500));
    }
    let pane = tmux.capture(name, 80).unwrap_or_default();
    Ok(ChildBringUp {
        session: name.to_string(),
        workdir: workdir.to_path_buf(),
        trust_prompt_accepted: trust_accepted,
        tui_ready: ready,
        enter_nudged: nudged,
        pane_tail: crate::tmux::pane_tail(&pane, 40, 3000),
    })
}

/// Create a tmux child session running the muse TUI on `task`:
/// write TASK.md, then [`launch_muse_child`]. Returns the session
/// name (already prefix-sanitized).
pub fn create_muse_child_session(
    tmux: &Tmux,
    name: &str,
    sessions_dir: &Path,
    task: &str,
    argv: &[String],
) -> Result<String, String> {
    if task.trim().is_empty() {
        return Err("child session requires a non-empty task".to_string());
    }
    let name = tmux.sanitize_session_name(name);
    if tmux.exists(&name) {
        return Err(format!("session already exists: {name}"));
    }
    let dir = sessions_dir.join(&name);
    std::fs::create_dir_all(&dir).map_err(|e| format!("child workdir: {e}"))?;
    std::fs::write(dir.join("TASK.md"), format!("{}\n", task.trim()))
        .map_err(|e| format!("write TASK.md: {e}"))?;
    let up = launch_muse_child(tmux, &name, &dir, argv)?;
    Ok(up.session)
}

/* ---------------- JS `ENGINES` adapters (codex, claude, pi, grok,
 * kimi, agy) ----------------
 * Every adapter exposes the same operations as in the JS table:
 * a one-shot turn (argv + output parsing), and childArgv /
 * trustKeys / readyDetect for the interactive tmux children.
 * Engines differ in how effort is expressed: agy bakes it into the
 * model id; the kimi CLI takes it from its own config; pi appends
 * :<level> to the model string; claude has an --effort flag; codex
 * takes -c model_reasoning_effort; grok has a --reasoning-effort
 * flag. Adapters report the SERVED model when the CLI discloses it:
 * a requested effort is not always the served one. */

/// Engine names this build can execute (the JS `ENGINES` keys, with
/// this port's native `muse` appended), in catalog order.
pub const CLI_ENGINE_NAMES: &[&str] = &["agy", "kimi", "pi", "claude", "codex", "grok", "muse"];

/// The JS `runSlotTurn` unknown-engine error.
pub fn unknown_engine_error(name: &str) -> String {
    format!("unknown engine: {} (supported: {})", name, CLI_ENGINE_NAMES.join(", "))
}

/// The last `n` chars of `s` (the JS `stderrTail` cut).
fn char_tail(s: &str, n: usize) -> String {
    let count = s.chars().count();
    if count <= n {
        return s.to_string();
    }
    s.chars().skip(count - n).collect()
}

/// Spawn an engine CLI with stdin closed (/dev/null), collecting
/// stdout — the JS `execFileStdinClosed`. The /dev/null stdin is
/// load-bearing: some engine CLIs (pi, provably) block forever
/// reading a piped stdin that the parent considers ended. Output is
/// capped as in the JS (stdout keeps its last 16 MiB, stderr its
/// last 64 KiB); errors carry the JS wording plus the 500-char
/// stderr tail (the JS `stderrTail`, which its quota check reads).
pub fn run_engine_cli(
    bin: &str,
    args: &[String],
    workdir: &Path,
    timeout: Duration,
) -> Result<String, String> {
    std::fs::create_dir_all(workdir).map_err(|e| format!("engine workdir: {e}"))?;
    let mut child = Command::new(bin)
        .args(args)
        .current_dir(workdir)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|e| format!("{e}"))?;
    // Drain into shared capped buffers: on timeout the error must
    // return at once with what stderr arrived (the JS behavior),
    // and joining the drainers could block on a grandchild still
    // holding the pipe.
    fn drain_capped<R: Read + Send + 'static>(mut pipe: R, cap: usize, sink: std::sync::Arc<std::sync::Mutex<Vec<u8>>>) -> std::thread::JoinHandle<()> {
        std::thread::spawn(move || {
            let mut chunk = [0u8; 8192];
            loop {
                match pipe.read(&mut chunk) {
                    Ok(0) | Err(_) => break,
                    Ok(n) => {
                        let mut buf = sink.lock().expect("drain buffer lock poisoned");
                        buf.extend_from_slice(&chunk[..n]);
                        if buf.len() > cap {
                            let excess = buf.len() - cap;
                            buf.drain(..excess);
                        }
                    }
                }
            }
        })
    }
    fn snapshot(buf: &std::sync::Arc<std::sync::Mutex<Vec<u8>>>) -> String {
        String::from_utf8_lossy(&buf.lock().expect("drain buffer lock poisoned")).into_owned()
    }
    let out_buf = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let err_buf = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let out_drain = drain_capped(child.stdout.take().expect("stdout piped"), 16 * 1024 * 1024, std::sync::Arc::clone(&out_buf));
    let err_drain = drain_capped(child.stderr.take().expect("stderr piped"), 65_536, std::sync::Arc::clone(&err_buf));
    let deadline = Instant::now() + timeout;
    let status = loop {
        match child.try_wait().map_err(|e| format!("{e}"))? {
            Some(s) => break s,
            None => {
                if Instant::now() >= deadline {
                    let _ = child.kill();
                    let _ = child.wait();
                    let stderr = snapshot(&err_buf);
                    let tail = char_tail(stderr.trim(), 500);
                    return Err(if tail.is_empty() {
                        format!("engine timed out: {bin}")
                    } else {
                        format!("engine timed out: {bin}: {tail}")
                    });
                }
                std::thread::sleep(Duration::from_millis(50));
            }
        }
    };
    // The child is gone; let the drainers flush the pipes'
    // remaining bytes, bounded so a grandchild holding a pipe
    // cannot stall the turn (unfinished drainers just detach).
    let flush_deadline = Instant::now() + Duration::from_millis(500);
    while !(out_drain.is_finished() && err_drain.is_finished()) && Instant::now() < flush_deadline {
        std::thread::sleep(Duration::from_millis(5));
    }
    let stdout = snapshot(&out_buf);
    let stderr = snapshot(&err_buf);
    if status.success() {
        return Ok(stdout);
    }
    let tail = char_tail(stderr.trim(), 500);
    let how = match status.code() {
        Some(code) => format!("engine exited with code {code}: {bin}"),
        None => format!("engine exited on signal: {bin}"),
    };
    Err(if tail.is_empty() { how } else { format!("{how}: {tail}") })
}

/// Codex one-shot argv (the JS `runCodex`): `codex exec [resume
/// <id>] --json --skip-git-repo-check -m <model> -s read-only`,
/// then `-c model_reasoning_effort="…"` / `-c service_tier="…"`
/// overrides when configured, then the prompt. The turns are
/// read-only by design; `--skip-git-repo-check` is mandatory (exec
/// refuses untrusted non-git directories outright).
pub fn codex_args(slot: &Slot, prompt: &str, conversation_id: Option<&str>) -> Vec<String> {
    let mut args = vec!["exec".to_string()];
    if let Some(cid) = conversation_id {
        args.push("resume".to_string());
        args.push(cid.to_string());
    }
    args.extend([
        "--json".to_string(),
        "--skip-git-repo-check".to_string(),
        "-m".to_string(),
        slot.model.clone(),
        "-s".to_string(),
        "read-only".to_string(),
    ]);
    if !slot.effort.is_empty() {
        args.push("-c".to_string());
        args.push(format!("model_reasoning_effort=\"{}\"", slot.effort));
    }
    if !slot.service_tier.is_empty() {
        args.push("-c".to_string());
        args.push(format!("service_tier=\"{}\"", slot.service_tier));
    }
    args.push(prompt.to_string());
    args
}

/// Parse `codex exec --json` JSONL (the JS `runCodex`): the thread
/// id from `thread.started`, the reply from the last
/// `item.completed` whose item is an `agent_message`. Non-JSON lines
/// are skipped; no agent message is an error.
pub fn parse_codex_output(stdout: &str, fallback_conversation_id: Option<&str>) -> Result<Turn, String> {
    let mut tid: Option<String> = fallback_conversation_id.map(str::to_string);
    let mut response = String::new();
    for line in stdout.lines() {
        if line.trim().is_empty() {
            continue;
        }
        let Ok(ev) = serde_json::from_str::<serde_json::Value>(line) else { continue };
        match ev.get("type").and_then(|t| t.as_str()) {
            Some("thread.started") => {
                if let Some(id) = ev.get("thread_id").and_then(|i| i.as_str()) {
                    tid = Some(id.to_string());
                }
            }
            Some("item.completed") => {
                if let Some(item) = ev.get("item") {
                    if item.get("type").and_then(|t| t.as_str()) == Some("agent_message") {
                        if let Some(text) = item.get("text").and_then(|t| t.as_str()) {
                            response = text.to_string();
                        }
                    }
                }
            }
            _ => {}
        }
    }
    if response.is_empty() {
        return Err("no agent_message in codex output".to_string());
    }
    Ok(Turn { response, conversation_id: tid, served_model: None })
}

/// Extract and parse the single JSON object in CLI output, the
/// way the JS claude/grok/agy adapters do: first `{` to last `}`.
pub fn parse_json_object(stdout: &str, engine: &str) -> Result<serde_json::Value, String> {
    let start = stdout.find('{');
    let end = stdout.rfind('}');
    let (Some(start), Some(end)) = (start, end) else {
        return Err(format!("no JSON object in {engine} output"));
    };
    if end <= start {
        return Err(format!("no JSON object in {engine} output"));
    }
    serde_json::from_str(&stdout[start..=end]).map_err(|e| e.to_string())
}

/// Claude one-shot argv (the JS `runClaude`): `claude -p <prompt>
/// --model <model> --output-format json [--effort <effort>]
/// [--resume <id>]`.
pub fn claude_args(slot: &Slot, prompt: &str, conversation_id: Option<&str>) -> Vec<String> {
    let mut args = vec![
        "-p".to_string(),
        prompt.to_string(),
        "--model".to_string(),
        slot.model.clone(),
        "--output-format".to_string(),
        "json".to_string(),
    ];
    if !slot.effort.is_empty() {
        args.push("--effort".to_string());
        args.push(slot.effort.clone());
    }
    if let Some(cid) = conversation_id {
        args.push("--resume".to_string());
        args.push(cid.to_string());
    }
    args
}

/// Parse `claude -p --output-format json` output (the JS
/// `runClaude`): the reply is `result`, the session id
/// `session_id`, the served model the first `modelUsage` key. A
/// missing/empty result is an error naming the `subtype` when the
/// CLI reported one.
pub fn parse_claude_output(stdout: &str, fallback_conversation_id: Option<&str>) -> Result<Turn, String> {
    let parsed = parse_json_object(stdout, "claude")?;
    let result = parsed.get("result").and_then(|r| r.as_str()).filter(|r| !r.is_empty());
    let Some(result) = result else {
        return Err(match parsed.get("subtype").and_then(|s| s.as_str()) {
            Some(subtype) => format!("no result in claude output (subtype {subtype})"),
            None => "no result in claude output".to_string(),
        });
    };
    Ok(Turn {
        response: result.to_string(),
        conversation_id: parsed
            .get("session_id")
            .and_then(|s| s.as_str())
            .map(str::to_string)
            .or_else(|| fallback_conversation_id.map(str::to_string)),
        served_model: parsed
            .get("modelUsage")
            .and_then(|m| m.as_object())
            .and_then(|o| o.keys().next().cloned()),
    })
}

/// Pi model string (the JS `piModelString`): the thinking level is
/// appended as `:<level>` — unless the model already carries one
/// (any `:`) or no level is configured.
pub fn pi_model_string(slot: &Slot) -> String {
    if slot.effort.is_empty() || slot.model.contains(':') {
        slot.model.clone()
    } else {
        format!("{}:{}", slot.model, slot.effort)
    }
}

/// Pi one-shot argv (the JS `runPi`): `pi -p --mode json --no-tools
/// --model <model[:level]> [--session <id>] <prompt>`. `--no-tools`:
/// the conversation thinks and speaks; all action goes through the
/// service's own tool protocol. Stdin must be closed (handled by
/// [`run_engine_cli`]): pi print mode hangs forever on an inherited
/// open stdin.
pub fn pi_args(slot: &Slot, prompt: &str, conversation_id: Option<&str>) -> Vec<String> {
    let mut args = vec![
        "-p".to_string(),
        "--mode".to_string(),
        "json".to_string(),
        "--no-tools".to_string(),
        "--model".to_string(),
        pi_model_string(slot),
    ];
    if let Some(cid) = conversation_id {
        args.push("--session".to_string());
        args.push(cid.to_string());
    }
    args.push(prompt.to_string());
    args
}

/// Parse `pi -p --mode json` JSONL (the JS `runPi`): the session id
/// from the `session` event, the reply from the last assistant
/// `message_end` (its `text` content blocks joined), the served
/// model from that message (pi remaps thinking levels per model,
/// so the served values are the ground truth; the JS also reports
/// provider/thinkingLevel, which this port's single served-model
/// field does not carry). An exit code proves nothing here:
/// resuming from the wrong workdir exits 0 with no output at all,
/// so a real reply is required.
pub fn parse_pi_output(stdout: &str, fallback_conversation_id: Option<&str>) -> Result<Turn, String> {
    let mut sid: Option<String> = fallback_conversation_id.map(str::to_string);
    let mut response = String::new();
    let mut served_model: Option<String> = None;
    for line in stdout.lines() {
        if line.trim().is_empty() {
            continue;
        }
        let Ok(ev) = serde_json::from_str::<serde_json::Value>(line) else { continue };
        match ev.get("type").and_then(|t| t.as_str()) {
            Some("session") => {
                if let Some(id) = ev.get("id").and_then(|i| i.as_str()) {
                    sid = Some(id.to_string());
                }
            }
            Some("message_end") => {
                if let Some(message) = ev.get("message") {
                    if message.get("role").and_then(|r| r.as_str()) == Some("assistant") {
                        response = message
                            .get("content")
                            .and_then(|c| c.as_array())
                            .map(|blocks| {
                                blocks
                                    .iter()
                                    .filter(|b| b.get("type").and_then(|t| t.as_str()) == Some("text"))
                                    .filter_map(|b| b.get("text").and_then(|t| t.as_str()))
                                    .collect::<String>()
                            })
                            .unwrap_or_default();
                        served_model = message.get("model").and_then(|m| m.as_str()).map(str::to_string);
                    }
                }
            }
            _ => {}
        }
    }
    if response.is_empty() {
        return Err("no assistant reply in pi output (session/workdir mismatch?)".to_string());
    }
    Ok(Turn { response, conversation_id: sid, served_model })
}

/// Pi child ready detection (the JS regex
/// `/•\s*(off|minimal|low|medium|high|xhigh|max)\b/`): the status
/// bullet followed by the thinking-level word.
pub fn pi_ready(pane: &str) -> bool {
    const LEVELS: [&str; 7] = ["off", "minimal", "low", "medium", "high", "xhigh", "max"];
    for (idx, _) in pane.match_indices('•') {
        let rest = pane[idx + '•'.len_utf8()..].trim_start();
        let word: String = rest.chars().take_while(|c| c.is_ascii_alphabetic()).collect();
        if LEVELS.contains(&word.as_str()) {
            return true;
        }
    }
    false
}

/// Grok effort mapping (the JS `grokEffort`): the CLI accepts
/// exactly xhigh/high/medium/low; the supervisor's `max` maps to
/// `xhigh`, and anything else is dropped rather than passed
/// through.
pub fn grok_effort(effort: &str) -> Option<&'static str> {
    match effort {
        "max" | "xhigh" => Some("xhigh"),
        "high" => Some("high"),
        "medium" => Some("medium"),
        "low" => Some("low"),
        _ => None,
    }
}

/// Grok one-shot argv (the JS `runGrok`): `grok --always-approve
/// [--resume <id>] -p <prompt> -m <model> --output-format json
/// [--reasoning-effort <mapped>]`. `--always-approve`: a one-shot
/// turn with stdin closed cannot answer an approval prompt, so
/// approval must be pre-granted.
pub fn grok_args(slot: &Slot, prompt: &str, conversation_id: Option<&str>) -> Vec<String> {
    let mut args = vec!["--always-approve".to_string()];
    if let Some(cid) = conversation_id {
        args.push("--resume".to_string());
        args.push(cid.to_string());
    }
    args.extend([
        "-p".to_string(),
        prompt.to_string(),
        "-m".to_string(),
        slot.model.clone(),
        "--output-format".to_string(),
        "json".to_string(),
    ]);
    if let Some(eff) = grok_effort(&slot.effort) {
        args.push("--reasoning-effort".to_string());
        args.push(eff.to_string());
    }
    args
}

/// Parse `grok --output-format json` output (the JS `runGrok`):
/// one JSON object (not NDJSON) whose reply is `text`, session id
/// `sessionId` (resumable from any working directory), served
/// model the first `modelUsage` key (requested grok-4.7 serves as
/// grok-4.7-build).
pub fn parse_grok_output(stdout: &str, fallback_conversation_id: Option<&str>) -> Result<Turn, String> {
    let parsed = parse_json_object(stdout, "grok")?;
    let Some(text) = parsed.get("text").and_then(|t| t.as_str()).filter(|t| !t.is_empty()) else {
        return Err("no text in grok output".to_string());
    };
    Ok(Turn {
        response: text.to_string(),
        conversation_id: parsed
            .get("sessionId")
            .and_then(|s| s.as_str())
            .map(str::to_string)
            .or_else(|| fallback_conversation_id.map(str::to_string)),
        served_model: parsed
            .get("modelUsage")
            .and_then(|m| m.as_object())
            .and_then(|o| o.keys().next().cloned()),
    })
}

/// Kimi one-shot argv (the JS `runKimi`): `kimi -p <prompt> -m
/// <model> --output-format stream-json [-S <session-id>]`. Effort
/// is not a CLI input here — the kimi CLI takes it from its own
/// config, so the slot's effort is unused, exactly as in the JS.
pub fn kimi_args(slot: &Slot, prompt: &str, conversation_id: Option<&str>) -> Vec<String> {
    let mut args = vec![
        "-p".to_string(),
        prompt.to_string(),
        "-m".to_string(),
        slot.model.clone(),
        "--output-format".to_string(),
        "stream-json".to_string(),
    ];
    if let Some(cid) = conversation_id {
        args.push("-S".to_string());
        args.push(cid.to_string());
    }
    args
}

/// Parse kimi `stream-json` JSONL (the JS `runKimi`): assistant
/// `content` strings are APPENDED (the reply streams in pieces),
/// and the session id arrives as a `session.resume_hint` event.
/// Non-JSON lines are skipped; no assistant content is an error.
pub fn parse_kimi_output(stdout: &str, fallback_conversation_id: Option<&str>) -> Result<Turn, String> {
    let mut response = String::new();
    let mut sid: Option<String> = fallback_conversation_id.map(str::to_string);
    for line in stdout.lines() {
        if line.trim().is_empty() {
            continue;
        }
        let Ok(ev) = serde_json::from_str::<serde_json::Value>(line) else { continue };
        if ev.get("role").and_then(|r| r.as_str()) == Some("assistant") {
            if let Some(content) = ev.get("content").and_then(|c| c.as_str()) {
                response.push_str(content);
            }
        }
        if ev.get("type").and_then(|t| t.as_str()) == Some("session.resume_hint") {
            if let Some(id) = ev.get("session_id").and_then(|i| i.as_str()) {
                sid = Some(id.to_string());
            }
        }
    }
    if response.is_empty() {
        return Err("no assistant content in kimi output".to_string());
    }
    Ok(Turn { response, conversation_id: sid, served_model: None })
}

/// Agy one-shot argv (the JS `runAgy`): `agy --model <model>
/// --sandbox --disable-slash-commands --output-format json
/// [--conversation <id>] --print=<prompt>`. Effort is baked into
/// the model id (`-high` and friends), never a flag. Unlike the
/// other adapters, agy turns always run in the runtime directory:
/// the JS adapter takes no workdir (see [`CliEngine`]).
pub fn agy_args(slot: &Slot, prompt: &str, conversation_id: Option<&str>) -> Vec<String> {
    let mut args = vec![
        "--model".to_string(),
        slot.model.clone(),
        "--sandbox".to_string(),
        "--disable-slash-commands".to_string(),
        "--output-format".to_string(),
        "json".to_string(),
    ];
    if let Some(cid) = conversation_id {
        args.push("--conversation".to_string());
        args.push(cid.to_string());
    }
    args.push(format!("--print={prompt}"));
    args
}

/// JS `String(value)` for the scalar shapes an agy status/error can
/// take (missing property reads as `undefined`).
fn js_string(value: Option<&serde_json::Value>) -> String {
    match value {
        None => "undefined".to_string(),
        Some(serde_json::Value::Null) => "null".to_string(),
        Some(serde_json::Value::String(s)) => s.clone(),
        Some(other) => other.to_string(),
    }
}

/// Parse `agy --output-format json` output (the JS `runAgy`, which
/// resolves the parsed object itself): `status` must be `SUCCESS`
/// (anything else errors as `agy status <status>[: <error>]`, the
/// error cut at 220 chars); the reply is `response` and the
/// conversation id `conversation_id`, as the JS callers read them.
pub fn parse_agy_output(stdout: &str, fallback_conversation_id: Option<&str>) -> Result<Turn, String> {
    let parsed = parse_json_object(stdout, "agy")?;
    if parsed.get("status").and_then(|s| s.as_str()) != Some("SUCCESS") {
        let status = js_string(parsed.get("status"));
        return Err(match parsed.get("error") {
            Some(e) if !matches!(e, serde_json::Value::Null) => {
                format!("agy status {status}: {}", js_string(Some(e)).chars().take(220).collect::<String>())
            }
            _ => format!("agy status {status}"),
        });
    }
    Ok(Turn {
        response: parsed.get("response").and_then(|r| r.as_str()).unwrap_or("").to_string(),
        conversation_id: parsed
            .get("conversation_id")
            .and_then(|c| c.as_str())
            .map(str::to_string)
            .or_else(|| fallback_conversation_id.map(str::to_string)),
        served_model: None,
    })
}

/// Muse one-shot argv through the shared dispatch: identical to
/// [`MuseEngine::args_for`] (read-only `muse exec --json`), with
/// the slot's effort mapped through [`muse_effort`].
pub fn muse_cli_args(slot: &Slot, prompt: &str, conversation_id: Option<&str>) -> Vec<String> {
    let mut args = vec![
        "exec".to_string(),
        "--json".to_string(),
        "--disable-shell".to_string(),
        "--disable-write".to_string(),
        "--model".to_string(),
        normalize_muse_model(&slot.model),
    ];
    if let Some(eff) = muse_effort(Some(&slot.effort)) {
        args.push("--reasoning-effort".to_string());
        args.push(eff);
    }
    if let Some(cid) = conversation_id {
        args.push("--session-id".to_string());
        args.push(cid.to_string());
    }
    args.push(prompt.to_string());
    args
}

/// One-shot argv for `engine` (the JS adapter `runTurn` argument
/// shapes). `None` for an engine this build cannot execute.
pub fn cli_args(engine: &str, slot: &Slot, prompt: &str, conversation_id: Option<&str>) -> Option<Vec<String>> {
    Some(match engine {
        "codex" => codex_args(slot, prompt, conversation_id),
        "claude" => claude_args(slot, prompt, conversation_id),
        "pi" => pi_args(slot, prompt, conversation_id),
        "grok" => grok_args(slot, prompt, conversation_id),
        "kimi" => kimi_args(slot, prompt, conversation_id),
        "agy" => agy_args(slot, prompt, conversation_id),
        "muse" => muse_cli_args(slot, prompt, conversation_id),
        _ => return None,
    })
}

/// Parse one-shot `engine` output (the JS adapter result shapes).
fn parse_cli_output(engine: &str, stdout: &str, conversation_id: Option<&str>) -> Result<Turn, String> {
    match engine {
        "codex" => parse_codex_output(stdout, conversation_id),
        "claude" => parse_claude_output(stdout, conversation_id),
        "pi" => parse_pi_output(stdout, conversation_id),
        "grok" => parse_grok_output(stdout, conversation_id),
        "kimi" => parse_kimi_output(stdout, conversation_id),
        "agy" => parse_agy_output(stdout, conversation_id),
        "muse" => parse_muse_output(stdout, conversation_id),
        other => Err(unknown_engine_error(other)),
    }
}

/// Child-session argv for `engine`'s interactive TUI (the JS
/// adapters' `childArgv(slot)`), starting with the resolved binary
/// (`<NAME>_BIN` or the bare name). `None` for an engine this build
/// cannot launch. Children run unattended, so adapters pre-approve
/// what they can — muse is the exception: its sandbox stays ON
/// (see [`muse_child_argv`]).
pub fn child_argv(engine: &str, slot: &Slot) -> Option<Vec<String>> {
    let bin = crate::detect::engine_bin(engine);
    Some(match engine {
        "agy" => vec![bin, "--model".to_string(), slot.model.clone(), "--dangerously-skip-permissions".to_string()],
        "codex" => {
            let mut a = vec![bin, "-m".to_string(), slot.model.clone()];
            if !slot.effort.is_empty() {
                a.push("-c".to_string());
                a.push(format!("model_reasoning_effort=\"{}\"", slot.effort));
            }
            a
        }
        "claude" => {
            let mut a = vec![bin, "--model".to_string(), slot.model.clone()];
            if !slot.effort.is_empty() {
                a.push("--effort".to_string());
                a.push(slot.effort.clone());
            }
            a
        }
        "kimi" => vec![bin, "--auto".to_string(), "-m".to_string(), slot.model.clone()],
        "pi" => vec![bin, "--model".to_string(), pi_model_string(slot), "--approve".to_string()],
        "grok" => {
            let mut a = vec![bin, "-m".to_string(), slot.model.clone()];
            if let Some(eff) = grok_effort(&slot.effort) {
                a.push("--reasoning-effort".to_string());
                a.push(eff.to_string());
            }
            a.push("--always-approve".to_string());
            a
        }
        "muse" => muse_child_argv(&bin, &slot.model, Some(slot.effort.as_str()).filter(|e| !e.is_empty())),
        _ => return None,
    })
}

/// Sub-agent slot child argv from supervisor config, for the
/// configured sub-agent engine. `None` when that engine cannot be
/// launched by this build.
pub fn child_argv_from_config(config: &Config) -> Option<Vec<String>> {
    if config.sub_engine == "muse" {
        return Some(muse_child_argv_from_config(config));
    }
    child_argv(&config.sub_engine, &Slot::subagents(config))
}

/// Keys that accept `engine`'s first-run trust dialog when `pane`
/// shows it (the JS adapters' `trustKeys(pane)`); `None` when no
/// dialog is on screen (or the engine has none).
pub fn child_trust_keys(engine: &str, pane: &str) -> Option<Vec<&'static str>> {
    match engine {
        "agy" => pane.contains("Do you trust the contents of this project?").then_some(vec!["Enter"]),
        // Claude's trust dialog preselects "No, exit": a bare Enter
        // kills the child. Accept is Down, then Enter — the
        // opposite reflex from every other engine's dialog.
        "claude" => pane.contains("Quick safety check").then_some(vec!["Down", "Enter"]),
        "kimi" => pane.contains("Trust this folder?").then_some(vec!["Enter"]),
        "muse" => muse_trust_keys(pane),
        _ => None,
    }
}

/// Whether `engine`'s TUI is ready for input (the JS adapters'
/// `readyDetect(pane)`).
pub fn child_ready(engine: &str, pane: &str) -> bool {
    match engine {
        "agy" => pane.contains("? for shortcuts"),
        "codex" => pane.contains("Ask Codex to do anything"),
        "kimi" => pane.contains("thinking:"),
        "claude" => pane.contains('❯'),
        "pi" => pi_ready(pane),
        // No trust dialog on a fresh-dir grok launch (probed
        // 2026-10-30): the TUI opens on its welcome screen with the
        // composer live; tool approval is pre-granted by
        // --always-approve in the child argv.
        "grok" => pane.contains('❯'),
        "muse" => muse_ready(pane),
        _ => false,
    }
}

/// The multi-engine front-turn adapter: dispatches each turn to the
/// configured engine's one-shot CLI form (the JS `ENGINES` table +
/// `runSlotTurn`). Engine and slots are re-read from the supervisor
/// config before every turn ([`Engine::apply_config`]), so a
/// `config_set` change — engine included — takes effect from the
/// next turn, as in the JS service.
pub struct CliEngine {
    kind: std::sync::Mutex<String>,
    front: std::sync::Mutex<Slot>,
    heartbeat: std::sync::Mutex<Slot>,
    /// Fallback working directory (the runtime dir) for turns with
    /// no per-thread directory; per-thread turns pass theirs in.
    pub workdir: PathBuf,
    pub timeout: Duration,
    /// Test/selftest seam: run this binary instead of the resolved
    /// engine CLI (the fake-CLI harnesses).
    pub bin_override: Option<String>,
}

impl CliEngine {
    pub fn new(kind: &str, front: Slot, workdir: PathBuf) -> Self {
        CliEngine {
            kind: std::sync::Mutex::new(kind.to_string()),
            heartbeat: std::sync::Mutex::new(front.clone()),
            front: std::sync::Mutex::new(front),
            workdir,
            timeout: Duration::from_millis(300_000),
            bin_override: None,
        }
    }

    pub fn from_config(config: &Config) -> Self {
        let mut engine = CliEngine::new(&config.front_engine, Slot::front(config), config.runtime_dir());
        *engine.heartbeat.lock().expect("heartbeat slot lock poisoned") = Slot::heartbeat(config);
        engine.timeout = Duration::from_millis(config.timeout_ms);
        engine
    }

    pub fn kind(&self) -> String {
        self.kind.lock().expect("engine kind lock poisoned").clone()
    }

    fn run(&self, prompt: &str, conversation_id: Option<&str>, slot_kind: TurnSlot, workdir: &Path) -> Result<Turn, String> {
        let kind = self.kind();
        let slot = match slot_kind {
            TurnSlot::Conversation => self.front.lock().expect("front slot lock poisoned").clone(),
            TurnSlot::Heartbeat => self.heartbeat.lock().expect("heartbeat slot lock poisoned").clone(),
        };
        let args = cli_args(&kind, &slot, prompt, conversation_id).ok_or_else(|| unknown_engine_error(&kind))?;
        let bin = self.bin_override.clone().unwrap_or_else(|| crate::detect::engine_bin(&kind));
        // The JS agy adapter takes no workdir: its turns always run
        // in the runtime directory, never the per-thread one.
        let workdir = if kind == "agy" { &self.workdir } else { workdir };
        let stdout = run_engine_cli(&bin, &args, workdir, self.timeout)?;
        parse_cli_output(&kind, &stdout, conversation_id)
    }

    /// One trivial probe turn on the configured engine (the JS
    /// `--selftest` live check). A failure distinguishes nothing by
    /// itself (auth, sandbox, network) — callers record the error
    /// and never attempt a re-login.
    pub fn probe(&self) -> Result<Turn, String> {
        self.turn("Reply with exactly AGENT_SELFTEST_OK and nothing else.", None)
    }
}

impl Engine for CliEngine {
    fn apply_config(&self, config: &Config) {
        *self.kind.lock().expect("engine kind lock poisoned") = config.front_engine.clone();
        *self.front.lock().expect("front slot lock poisoned") = Slot::front(config);
        *self.heartbeat.lock().expect("heartbeat slot lock poisoned") = Slot::heartbeat(config);
    }

    fn turn(&self, prompt: &str, conversation_id: Option<&str>) -> Result<Turn, String> {
        let workdir = self.workdir.clone();
        self.run(prompt, conversation_id, TurnSlot::Conversation, &workdir)
    }

    fn turn_in(&self, prompt: &str, conversation_id: Option<&str>, slot: TurnSlot, workdir: &Path) -> Result<Turn, String> {
        self.run(prompt, conversation_id, slot, workdir)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn engine() -> MuseEngine {
        let mut e = MuseEngine::new("muse-wonder-full", Some("low".into()), PathBuf::from("/tmp/x"));
        e.bin = "muse".to_string();
        e
    }

    #[test]
    fn model_normalizes_to_serving_id() {
        assert_eq!(normalize_muse_model("muse-wonder-full"), "muse-wonder-full-1.0");
        assert_eq!(normalize_muse_model(""), "muse-wonder-full-1.0");
        assert_eq!(normalize_muse_model("mock"), "muse-wonder-full-1.0");
        assert_eq!(normalize_muse_model("muse-wonder-full-1.0"), "muse-wonder-full-1.0");
        assert_eq!(normalize_muse_model("other-model"), "other-model");
    }

    #[test]
    fn effort_mapping_is_identity_for_cli_tiers() {
        for t in ["none", "minimal", "low", "medium", "high", "xhigh", "max", "ultra"] {
            assert_eq!(muse_effort(Some(t)).as_deref(), Some(t));
        }
        assert_eq!(muse_effort(Some("turbo")), None);
        assert_eq!(muse_effort(Some("")), None);
        assert_eq!(muse_effort(None), None);
    }

    #[test]
    fn front_args_are_readonly_json_and_resume() {
        let e = engine();
        assert_eq!(
            e.args_for("hello", None),
            vec!["exec", "--json", "--disable-shell", "--disable-write", "--model", "muse-wonder-full-1.0", "--reasoning-effort", "low", "hello"]
        );
        let resumed = e.args_for("again", Some("sess-1"));
        assert!(resumed.windows(2).any(|w| w == ["--session-id", "sess-1"]));
        assert_eq!(resumed.last().map(String::as_str), Some("again"));
    }

    #[test]
    fn parses_msp_jsonl_like_the_js_adapter() {
        let out = concat!(
            "not json at all\n",
            "{\"stream\":{\"kind\":\"session\",\"id\":\"sess-9\"},\"payload_type\":\"run.started\",\"payload\":{}}\n",
            "{\"stream\":{\"kind\":\"run\",\"id\":\"r1\"},\"payload_type\":\"run.model.configured\",\"payload\":{\"model_id\":\"muse-wonder-full-1.0\"}}\n",
            "{\"payload_type\":\"run.terminal.completed\",\"payload\":{\"terminal\":\"completed\",\"text\":\"the answer\"}}\n"
        );
        let turn = parse_muse_output(out, None).expect("parses");
        assert_eq!(turn.response, "the answer");
        assert_eq!(turn.conversation_id.as_deref(), Some("sess-9"));
        assert_eq!(turn.served_model.as_deref(), Some("muse-wonder-full-1.0"));
    }

    #[test]
    fn parse_rejects_missing_or_failed_terminal() {
        assert!(parse_muse_output("", None).is_err());
        let failed = "{\"payload_type\":\"run.terminal.completed\",\"payload\":{\"terminal\":\"failed\",\"text\":\"x\"}}";
        assert!(parse_muse_output(failed, None).is_err());
        let empty_text = "{\"payload_type\":\"run.terminal.completed\",\"payload\":{\"terminal\":\"completed\",\"text\":\"\"}}";
        assert!(parse_muse_output(empty_text, None).is_err());
        // Fallback conversation id survives when no session event is seen.
        let ok = "{\"payload_type\":\"run.terminal.completed\",\"payload\":{\"terminal\":\"completed\",\"text\":\"y\"}}";
        assert_eq!(parse_muse_output(ok, Some("keep-me")).expect("ok").conversation_id.as_deref(), Some("keep-me"));
    }

    #[test]
    fn child_argv_keeps_sandbox_on() {
        let argv = muse_child_argv("muse", "muse-wonder-full", Some("max"));
        assert_eq!(
            argv,
            vec!["muse", "--model", "muse-wonder-full-1.0", "--reasoning-effort", "max", "--trust-workspace", "--approval-mode", "never"]
        );
        assert!(!argv.iter().any(|a| a == "--disable-sandbox" || a == "--yolo"), "sandbox stays ON");
        let no_effort = muse_child_argv("muse", "m", Some("bogus"));
        assert!(!no_effort.iter().any(|a| a == "--reasoning-effort"));
    }

    #[test]
    fn trust_and_ready_detection() {
        assert_eq!(muse_trust_keys("Do you trust this workspace?\n> Trust and continue"), Some(vec!["Enter"]));
        assert_eq!(muse_trust_keys("❯ type here"), None);
        assert!(muse_ready("welcome\n❯ "));
        assert!(!muse_ready("loading…"));
    }

    #[test]
    fn codex_args_fresh_resume_effort_and_tier() {
        let slot = Slot::new("gpt-6.1-sol", "");
        assert_eq!(
            codex_args(&slot, "hello", None),
            vec!["exec", "--json", "--skip-git-repo-check", "-m", "gpt-6.1-sol", "-s", "read-only", "hello"]
        );
        let mut full = Slot::new("gpt-6-astra", "ultra");
        full.service_tier = "fast".to_string();
        assert_eq!(
            codex_args(&full, "again", Some("thread-1")),
            vec![
                "exec", "resume", "thread-1", "--json", "--skip-git-repo-check", "-m", "gpt-6-astra",
                "-s", "read-only", "-c", "model_reasoning_effort=\"ultra\"", "-c", "service_tier=\"fast\"", "again",
            ]
        );
    }

    #[test]
    fn codex_parse_takes_last_agent_message_and_thread_id() {
        let out = concat!(
            "not json\n",
            "{\"type\":\"thread.started\",\"thread_id\":\"th-9\"}\n",
            "{\"type\":\"item.completed\",\"item\":{\"type\":\"reasoning\",\"text\":\"thinking\"}}\n",
            "{\"type\":\"item.completed\",\"item\":{\"type\":\"agent_message\",\"text\":\"first\"}}\n",
            "{\"type\":\"item.completed\",\"item\":{\"type\":\"agent_message\",\"text\":\"final\"}}\n",
        );
        let turn = parse_codex_output(out, None).expect("parses");
        assert_eq!(turn.response, "final");
        assert_eq!(turn.conversation_id.as_deref(), Some("th-9"));
        // No thread event: the resumed id is kept, as in the JS.
        let resumed = parse_codex_output(
            "{\"type\":\"item.completed\",\"item\":{\"type\":\"agent_message\",\"text\":\"x\"}}",
            Some("keep"),
        )
        .expect("parses");
        assert_eq!(resumed.conversation_id.as_deref(), Some("keep"));
        assert_eq!(
            parse_codex_output("{\"type\":\"thread.started\",\"thread_id\":\"t\"}", None).unwrap_err(),
            "no agent_message in codex output"
        );
        assert!(parse_codex_output("", None).is_err());
    }

    #[test]
    fn codex_child_argv_trust_and_ready() {
        assert_eq!(
            child_argv("codex", &Slot::new("gpt-6-astra", "ultra")).expect("codex child"),
            vec!["codex", "-m", "gpt-6-astra", "-c", "model_reasoning_effort=\"ultra\""]
        );
        assert_eq!(
            child_argv("codex", &Slot::new("gpt-6-astra", "")).expect("codex child"),
            vec!["codex", "-m", "gpt-6-astra"]
        );
        assert_eq!(child_trust_keys("codex", "anything at all"), None);
        assert!(child_ready("codex", "  Ask Codex to do anything"));
        assert!(!child_ready("codex", "loading"));
    }

    #[test]
    fn claude_args_prompt_first_effort_and_resume() {
        assert_eq!(
            claude_args(&Slot::new("claude-sonnet-5-5", "low"), "hello", None),
            vec!["-p", "hello", "--model", "claude-sonnet-5-5", "--output-format", "json", "--effort", "low"]
        );
        assert_eq!(
            claude_args(&Slot::new("claude-sonnet-5-5", ""), "again", Some("sess-7")),
            vec!["-p", "again", "--model", "claude-sonnet-5-5", "--output-format", "json", "--resume", "sess-7"]
        );
    }

    #[test]
    fn claude_parse_result_session_and_served_model() {
        let out = "prelude noise\n{\"type\":\"result\",\"subtype\":\"success\",\"result\":\"the reply\",\"session_id\":\"sess-3\",\"modelUsage\":{\"claude-sonnet-5-5\":{}}}\n";
        let turn = parse_claude_output(out, None).expect("parses");
        assert_eq!(turn.response, "the reply");
        assert_eq!(turn.conversation_id.as_deref(), Some("sess-3"));
        assert_eq!(turn.served_model.as_deref(), Some("claude-sonnet-5-5"));
        // Missing fields: fallback id kept, no served model.
        let turn = parse_claude_output("{\"result\":\"x\"}", Some("keep")).expect("parses");
        assert_eq!(turn.conversation_id.as_deref(), Some("keep"));
        assert_eq!(turn.served_model, None);
        assert_eq!(parse_claude_output("no braces here", None).unwrap_err(), "no JSON object in claude output");
        assert_eq!(
            parse_claude_output("{\"subtype\":\"error_max_turns\"}", None).unwrap_err(),
            "no result in claude output (subtype error_max_turns)"
        );
        assert_eq!(parse_claude_output("{\"result\":\"\"}", None).unwrap_err(), "no result in claude output");
    }

    #[test]
    fn claude_child_argv_trust_and_ready() {
        assert_eq!(
            child_argv("claude", &Slot::new("claude-opus-5-5", "max")).expect("claude child"),
            vec!["claude", "--model", "claude-opus-5-5", "--effort", "max"]
        );
        assert_eq!(
            child_argv("claude", &Slot::new("claude-opus-5-5", "")).expect("claude child"),
            vec!["claude", "--model", "claude-opus-5-5"]
        );
        // The trust dialog preselects "No, exit": Down, then Enter —
        // never a bare Enter.
        assert_eq!(
            child_trust_keys("claude", "Quick safety check\n❯ No, exit"),
            Some(vec!["Down", "Enter"])
        );
        assert_eq!(child_trust_keys("claude", "❯ type here"), None);
        assert!(child_ready("claude", "welcome\n❯ "));
        assert!(!child_ready("claude", "loading"));
    }

    #[test]
    fn pi_model_string_appends_level_once() {
        assert_eq!(pi_model_string(&Slot::new("zai/glm-5.3", "max")), "zai/glm-5.3:max");
        assert_eq!(pi_model_string(&Slot::new("zai/glm-5.3:max", "low")), "zai/glm-5.3:max");
        assert_eq!(pi_model_string(&Slot::new("zai/glm-5.3-flash", "")), "zai/glm-5.3-flash");
    }

    #[test]
    fn pi_args_and_parse() {
        assert_eq!(
            pi_args(&Slot::new("zai/glm-5.3", "high"), "hello", None),
            vec!["-p", "--mode", "json", "--no-tools", "--model", "zai/glm-5.3:high", "hello"]
        );
        assert_eq!(
            pi_args(&Slot::new("zai/glm-5.3-flash", ""), "again", Some("pi-sess")),
            vec!["-p", "--mode", "json", "--no-tools", "--model", "zai/glm-5.3-flash", "--session", "pi-sess", "again"]
        );
        let out = concat!(
            "{\"type\":\"session\",\"id\":\"pi-1\"}\n",
            "{\"type\":\"message_end\",\"message\":{\"role\":\"user\",\"content\":[{\"type\":\"text\",\"text\":\"q\"}]}}\n",
            "{\"type\":\"message_end\",\"message\":{\"role\":\"assistant\",\"provider\":\"zai\",\"model\":\"glm-5.3\",\"thinkingLevel\":\"high\",\"content\":[{\"type\":\"thinking\",\"text\":\"hmm\"},{\"type\":\"text\",\"text\":\"the \"},{\"type\":\"text\",\"text\":\"answer\"}]}}\n",
        );
        let turn = parse_pi_output(out, None).expect("parses");
        assert_eq!(turn.response, "the answer");
        assert_eq!(turn.conversation_id.as_deref(), Some("pi-1"));
        assert_eq!(turn.served_model.as_deref(), Some("glm-5.3"));
        // Exit 0 with no output (wrong-workdir resume) is an error.
        assert_eq!(
            parse_pi_output("", None).unwrap_err(),
            "no assistant reply in pi output (session/workdir mismatch?)"
        );
    }

    #[test]
    fn pi_child_argv_trust_and_ready() {
        assert_eq!(
            child_argv("pi", &Slot::new("zai/glm-5.3:max", "")).expect("pi child"),
            vec!["pi", "--model", "zai/glm-5.3:max", "--approve"]
        );
        assert_eq!(child_trust_keys("pi", "Trust this folder?"), None, "pi has no trust dialog handling");
        assert!(pi_ready("glm-5.3 • high"));
        assert!(pi_ready("•off"));
        assert!(pi_ready("status •  max • more"));
        assert!(!pi_ready("• highfive"), "level must be a whole word");
        assert!(!pi_ready("no bullet high"));
        assert!(child_ready("pi", "• low"));
    }

    #[test]
    fn grok_effort_mapping_drops_unknown() {
        assert_eq!(grok_effort("max"), Some("xhigh"));
        assert_eq!(grok_effort("xhigh"), Some("xhigh"));
        assert_eq!(grok_effort("high"), Some("high"));
        assert_eq!(grok_effort("medium"), Some("medium"));
        assert_eq!(grok_effort("low"), Some("low"));
        assert_eq!(grok_effort("ultra"), None);
        assert_eq!(grok_effort(""), None);
    }

    #[test]
    fn grok_args_and_parse() {
        assert_eq!(
            grok_args(&Slot::new("grok-4.7", "max"), "hello", None),
            vec!["--always-approve", "-p", "hello", "-m", "grok-4.7", "--output-format", "json", "--reasoning-effort", "xhigh"]
        );
        assert_eq!(
            grok_args(&Slot::new("grok-4.7", "turbo"), "again", Some("g-1")),
            vec!["--always-approve", "--resume", "g-1", "-p", "again", "-m", "grok-4.7", "--output-format", "json"]
        );
        let out = "{\"text\":\"the reply\",\"sessionId\":\"g-9\",\"modelUsage\":{\"grok-4.7-build\":{}}}";
        let turn = parse_grok_output(out, None).expect("parses");
        assert_eq!(turn.response, "the reply");
        assert_eq!(turn.conversation_id.as_deref(), Some("g-9"));
        assert_eq!(turn.served_model.as_deref(), Some("grok-4.7-build"));
        assert_eq!(parse_grok_output("{\"sessionId\":\"g\"}", None).unwrap_err(), "no text in grok output");
        assert_eq!(parse_grok_output("plain text", None).unwrap_err(), "no JSON object in grok output");
    }

    #[test]
    fn grok_child_argv_trust_and_ready() {
        assert_eq!(
            child_argv("grok", &Slot::new("grok-4.7", "max")).expect("grok child"),
            vec!["grok", "-m", "grok-4.7", "--reasoning-effort", "xhigh", "--always-approve"]
        );
        assert_eq!(
            child_argv("grok", &Slot::new("grok-4.7", "")).expect("grok child"),
            vec!["grok", "-m", "grok-4.7", "--always-approve"]
        );
        assert_eq!(child_trust_keys("grok", "anything"), None);
        assert!(child_ready("grok", "welcome\n❯ "));
        assert!(!child_ready("grok", "loading"));
    }

    #[test]
    fn kimi_args_and_parse_appends_streamed_content() {
        assert_eq!(
            kimi_args(&Slot::new("kimi-code/k3", "high"), "hello", None),
            vec!["-p", "hello", "-m", "kimi-code/k3", "--output-format", "stream-json"],
            "effort is not a kimi CLI input"
        );
        assert_eq!(
            kimi_args(&Slot::new("kimi-code/k3", ""), "again", Some("k-1")),
            vec!["-p", "again", "-m", "kimi-code/k3", "--output-format", "stream-json", "-S", "k-1"]
        );
        let out = concat!(
            "{\"role\":\"user\",\"content\":\"q\"}\n",
            "{\"role\":\"assistant\",\"content\":\"the \"}\n",
            "not json\n",
            "{\"role\":\"assistant\",\"content\":\"answer\"}\n",
            "{\"type\":\"session.resume_hint\",\"session_id\":\"k-9\"}\n",
        );
        let turn = parse_kimi_output(out, None).expect("parses");
        assert_eq!(turn.response, "the answer", "streamed pieces append");
        assert_eq!(turn.conversation_id.as_deref(), Some("k-9"));
        // No hint: the resumed id is kept, as in the JS.
        let turn = parse_kimi_output("{\"role\":\"assistant\",\"content\":\"x\"}", Some("keep")).expect("parses");
        assert_eq!(turn.conversation_id.as_deref(), Some("keep"));
        assert_eq!(parse_kimi_output("", None).unwrap_err(), "no assistant content in kimi output");
        // Non-string content never counts toward the reply.
        assert!(parse_kimi_output("{\"role\":\"assistant\",\"content\":[{\"type\":\"text\"}]}", None).is_err());
    }

    #[test]
    fn kimi_child_argv_trust_and_ready() {
        assert_eq!(
            child_argv("kimi", &Slot::new("kimi-code/k3.1-pro-highspeed", "")).expect("kimi child"),
            vec!["kimi", "--auto", "-m", "kimi-code/k3.1-pro-highspeed"]
        );
        assert_eq!(child_trust_keys("kimi", "Trust this folder?"), Some(vec!["Enter"]));
        assert_eq!(child_trust_keys("kimi", "thinking: high"), None);
        assert!(child_ready("kimi", "thinking: high"));
        assert!(!child_ready("kimi", "loading"));
    }

    #[test]
    fn agy_args_and_parse_status_gate() {
        assert_eq!(
            agy_args(&Slot::new("gemini-3.8-flash-high", ""), "hello", None),
            vec!["--model", "gemini-3.8-flash-high", "--sandbox", "--disable-slash-commands", "--output-format", "json", "--print=hello"]
        );
        assert_eq!(
            agy_args(&Slot::new("gemini-3.8-flash-high", ""), "again", Some("conv-1")),
            vec!["--model", "gemini-3.8-flash-high", "--sandbox", "--disable-slash-commands", "--output-format", "json", "--conversation", "conv-1", "--print=again"]
        );
        let out = "noise {\"status\":\"SUCCESS\",\"response\":\"the reply\",\"conversation_id\":\"conv-9\"} tail";
        let turn = parse_agy_output(out, None).expect("parses");
        assert_eq!(turn.response, "the reply");
        assert_eq!(turn.conversation_id.as_deref(), Some("conv-9"));
        assert_eq!(
            parse_agy_output("{\"status\":\"ERROR\",\"error\":\"quota blew up\"}", None).unwrap_err(),
            "agy status ERROR: quota blew up"
        );
        assert_eq!(parse_agy_output("{\"status\":\"ERROR\"}", None).unwrap_err(), "agy status ERROR");
        assert_eq!(parse_agy_output("{}", None).unwrap_err(), "agy status undefined");
        assert_eq!(parse_agy_output("no json", None).unwrap_err(), "no JSON object in agy output");
        // The error text is cut at 220 chars, as in the JS.
        let long = format!("{{\"status\":\"ERROR\",\"error\":\"{}\"}}", "x".repeat(300));
        let err = parse_agy_output(&long, None).unwrap_err();
        assert_eq!(err.chars().count(), "agy status ERROR: ".chars().count() + 220);
    }

    #[test]
    fn agy_child_argv_trust_and_ready() {
        assert_eq!(
            child_argv("agy", &Slot::new("gemini-4-argon-high", "")).expect("agy child"),
            vec!["agy", "--model", "gemini-4-argon-high", "--dangerously-skip-permissions"]
        );
        assert_eq!(
            child_trust_keys("agy", "Do you trust the contents of this project?"),
            Some(vec!["Enter"])
        );
        assert_eq!(child_trust_keys("agy", "? for shortcuts"), None);
        assert!(child_ready("agy", "press ? for shortcuts"));
        assert!(!child_ready("agy", "loading"));
    }

    #[test]
    fn unknown_engine_error_lists_supported() {
        assert_eq!(
            unknown_engine_error("nope"),
            "unknown engine: nope (supported: agy, kimi, pi, claude, codex, grok, muse)"
        );
        assert!(cli_args("nope", &Slot::default(), "p", None).is_none());
    }

    #[test]
    fn shell_quote_escapes() {
        assert_eq!(shell_quote("muse"), "'muse'");
        assert_eq!(shell_quote("a'b"), "'a'\\''b'");
        assert_eq!(muse_child_command(&["muse".into(), "--model".into(), "x y".into()]), "'muse' '--model' 'x y'");
    }
}
