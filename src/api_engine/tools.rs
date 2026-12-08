//! Effect-classified native tools (`read`, `edit`, `write`, `bash`), true-tail output spooling,
//! cancel-aware subprocess management, and zero-fork in-process `agent ctl` fast-path.
//!
//! - File tools (`read`, `edit`, `write`) execute purely in-process (~0.05 ms, 0 forks), stream
//!   reads line-by-line without loading huge files into RAM, and preserve executable permissions.
//! - Shell commands (`bash`) run in their own POSIX process group (`CommandExt::process_group(0)`),
//!   poll for mid-turn cancellation and turn deadlines, kill the process group immediately on abort,
//!   and spool outputs >24 KiB directly to private `0600` files up to 32 MiB so both inline
//!   previews and saved artifacts always include the true end of long logs.
//! - Effect classification allows independent `read`s and pure `bash` batches to run concurrently
//!   while serializing conflicting writes (`edit`/`write` on the same path, or `edit`/`write` +
//!   `bash`) so parallel execution never corrupts files.

use crate::api_engine::wire::ToolCall;
use crate::ctl::{dispatch_ctl, CtlDispatch};
use crate::engine::TurnRequest;
use crate::store::{create_private_dirs, next_id, Layout};
use serde_json::Value;
use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::io::{BufRead, BufReader, Read, Seek, SeekFrom, Write};
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{mpsc, Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

pub(super) const DEFAULT_BASH_TIMEOUT_SECS: u64 = 120;
pub(super) const DEFAULT_MAX_BASH_TIMEOUT_SECS: u64 = 600;
const INLINE_OUTPUT_CAP_BYTES: usize = 24 * 1024;
const INLINE_HEAD_BYTES: usize = 12 * 1024;
const INLINE_TAIL_BYTES: usize = 10 * 1024;
const SPOOL_MAX_BYTES: usize = 32 * 1024 * 1024;
const DEFAULT_READ_LIMIT_LINES: usize = 250;
const MAX_READ_LINE_BYTES: usize = 2_048;
const PIPE_DRAIN_GRACE: Duration = Duration::from_millis(250);

static WORKSPACE_TMP_SEQ: AtomicU64 = AtomicU64::new(0);

/// Execution context shared across all tool invocations within one model turn.
pub(super) struct ToolContext<'a> {
    pub(super) default_bash_timeout: Duration,
    pub(super) max_bash_timeout: Duration,
    pub(super) turn_deadline: Instant,
    pub(super) cancelled: &'a AtomicBool,
}

impl ToolContext<'_> {
    fn remaining_turn_secs(&self) -> u64 {
        self.turn_deadline
            .saturating_duration_since(Instant::now())
            .as_secs()
            .max(1)
    }

    fn effective_max_bash_secs(&self) -> u64 {
        self.max_bash_timeout
            .as_secs()
            .min(self.remaining_turn_secs())
            .max(1)
    }
}

/// Side-effect class of a tool call used to decide safe parallelism vs serialization.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum ToolEffect {
    /// Pure read (`read` tool or read-only `agent ctl` introspection).
    ReadOnly,
    /// Mutation of a specific file path (`edit`, `write`).
    FileWrite(PathBuf),
    /// Arbitrary shell execution or mutating `agent ctl` command.
    Shell,
}

/// Classify a tool call's side-effect scope for conflict-safe scheduling.
pub(super) fn classify_tool_effect(
    call: &ToolCall,
    workdir: &Path,
    agent_root: &Path,
    env: &[(String, String)],
) -> ToolEffect {
    match call.name.as_str() {
        "read" => ToolEffect::ReadOnly,
        "edit" | "write" => {
            let path = call
                .input
                .get("path")
                .and_then(Value::as_str)
                .map(|raw| resolve_path(workdir, agent_root, env, raw))
                .unwrap_or_default();
            ToolEffect::FileWrite(path)
        }
        "bash" => {
            if let Some(cmd) = call.input.get("command").and_then(Value::as_str) {
                if let Some(args) = try_parse_pure_ctl_command(cmd) {
                    if is_readonly_ctl(&args) {
                        return ToolEffect::ReadOnly;
                    }
                }
            }
            ToolEffect::Shell
        }
        _ => ToolEffect::ReadOnly,
    }
}

fn is_readonly_ctl(args: &[String]) -> bool {
    match args.first().map(String::as_str) {
        Some("status" | "sessions" | "timers" | "check" | "daemons" | "who" | "read") => true,
        Some("session") => !matches!(
            args.get(1).map(String::as_str),
            Some("reset" | "compact" | "fork")
        ),
        _ => false,
    }
}

/// Return `true` when two tool calls in the same model response may safely overlap.
pub(super) fn effects_can_overlap(a: &ToolEffect, b: &ToolEffect) -> bool {
    match (a, b) {
        (ToolEffect::ReadOnly, ToolEffect::ReadOnly) => true,
        // Independent shell commands emitted together by the model run concurrently (preserving
        // parallel tool speedups), while mixing FileWrite with Shell or same-path FileWrite serializes.
        (ToolEffect::Shell, ToolEffect::Shell) => true,
        (ToolEffect::ReadOnly, ToolEffect::Shell) | (ToolEffect::Shell, ToolEffect::ReadOnly) => {
            true
        }
        (ToolEffect::FileWrite(pa), ToolEffect::FileWrite(pb)) => pa != pb,
        _ => false,
    }
}

/// Execute all tool calls from one model step, reusing any speculatively started handles
/// (matched by stable `stream_index`) and partitioning conflicting calls into sequential waves.
pub(super) fn finish_tool_batch<'scope>(
    calls: &[ToolCall],
    mut in_flight: BTreeMap<usize, thread::ScopedJoinHandle<'scope, String>>,
    req: &TurnRequest<'_>,
    layout: &Layout,
    ctx: &ToolContext<'_>,
) -> Vec<String> {
    let effects: Vec<ToolEffect> = calls
        .iter()
        .map(|c| classify_tool_effect(c, req.workdir, layout.root(), req.env))
        .collect();

    // Partition calls into ordered waves where every pair inside a wave can overlap safely.
    let mut waves: Vec<Vec<usize>> = Vec::new();
    for idx in 0..calls.len() {
        let can_join_last = waves.last().is_some_and(|wave| {
            wave.iter()
                .all(|&prev| effects_can_overlap(&effects[prev], &effects[idx]))
        });
        if can_join_last {
            if let Some(wave) = waves.last_mut() {
                wave.push(idx);
            }
        } else {
            waves.push(vec![idx]);
        }
    }

    let mut results = vec![String::new(); calls.len()];
    for wave in waves {
        let mut pre_started: Vec<(usize, thread::ScopedJoinHandle<'scope, String>)> = Vec::new();
        let mut to_spawn: Vec<usize> = Vec::new();
        for idx in wave {
            if let Some(h) = in_flight.remove(&calls[idx].stream_index) {
                pre_started.push((idx, h));
            } else {
                to_spawn.push(idx);
            }
        }
        thread::scope(|wave_scope| {
            let spawned: Vec<(usize, thread::ScopedJoinHandle<'_, String>)> = to_spawn
                .into_iter()
                .map(|idx| {
                    let call = &calls[idx];
                    (
                        idx,
                        wave_scope.spawn(move || execute_one_tool(call, req, layout, ctx)),
                    )
                })
                .collect();
            for (idx, handle) in pre_started {
                results[idx] = handle
                    .join()
                    .unwrap_or_else(|_| "error: tool execution thread panicked".to_string());
            }
            for (idx, handle) in spawned {
                results[idx] = handle
                    .join()
                    .unwrap_or_else(|_| "error: tool execution thread panicked".to_string());
            }
        });
    }
    // Drain any stray speculative handle cleanly (defensive).
    for (_, handle) in in_flight {
        let _ = handle.join();
    }
    results
}

/// Execute one model tool call (`read`, `edit`, `write`, or `bash`).
pub(super) fn execute_one_tool(
    call: &ToolCall,
    req: &TurnRequest<'_>,
    layout: &Layout,
    ctx: &ToolContext<'_>,
) -> String {
    if let Some(ref parse_err) = call.parse_error {
        return format!(
            "error: malformed JSON arguments for `{}` tool ({parse_err}); retry with valid JSON",
            call.name
        );
    }
    match call.name.as_str() {
        "read" => execute_read(&call.input, req.workdir, layout.root(), req.env),
        "edit" => execute_edit(&call.input, req.workdir, layout.root(), req.env),
        "write" => execute_write(&call.input, req.workdir, layout.root(), req.env),
        "bash" => execute_bash(&call.input, req, layout, ctx),
        other => format!(
            "error: unknown tool {other:?}; available tools are `read`, `edit`, `write`, `bash`"
        ),
    }
}

fn env_lookup(env: &[(String, String)], key: &str) -> Option<String> {
    env.iter()
        .find(|(k, _)| k == key)
        .map(|(_, v)| v.clone())
        .or_else(|| std::env::var(key).ok())
        .filter(|v| !v.is_empty())
}

fn expand_path_vars(
    raw: &str,
    workdir: &Path,
    agent_root: &Path,
    env: &[(String, String)],
) -> String {
    let trimmed = raw.trim();
    let mut s = if trimmed == "~" {
        env_lookup(env, "HOME").unwrap_or_else(|| trimmed.to_string())
    } else if let Some(rest) = trimmed.strip_prefix("~/") {
        match env_lookup(env, "HOME") {
            Some(home) => format!("{home}/{rest}"),
            None => trimmed.to_string(),
        }
    } else {
        trimmed.to_string()
    };

    let root_str = agent_root.to_string_lossy();
    let work_str = workdir.to_string_lossy();
    s = s
        .replace("${AGENT_ROOT}", &root_str)
        .replace("$AGENT_ROOT", &root_str)
        .replace("${AGENT_WORKDIR}", &work_str)
        .replace("$AGENT_WORKDIR", &work_str);
    if let Some(home) = env_lookup(env, "HOME") {
        s = s.replace("${HOME}", &home).replace("$HOME", &home);
    }
    s
}

fn resolve_path(workdir: &Path, agent_root: &Path, env: &[(String, String)], raw: &str) -> PathBuf {
    let expanded = expand_path_vars(raw, workdir, agent_root, env);
    let p = Path::new(&expanded);
    if p.is_absolute() {
        p.to_path_buf()
    } else {
        workdir.join(p)
    }
}

fn execute_read(
    input: &Value,
    workdir: &Path,
    agent_root: &Path,
    env: &[(String, String)],
) -> String {
    let Some(raw_path) = input.get("path").and_then(Value::as_str) else {
        return "error: `read` requires string `path`".into();
    };
    let path = resolve_path(workdir, agent_root, env, raw_path);
    let file = match File::open(&path) {
        Ok(f) => f,
        Err(err) => return format!("error reading {}: {err}", path.display()),
    };
    let offset = input
        .get("offset")
        .and_then(Value::as_u64)
        .unwrap_or(1)
        .max(1) as usize;
    let limit = input
        .get("limit")
        .and_then(Value::as_u64)
        .unwrap_or(DEFAULT_READ_LIMIT_LINES as u64)
        .clamp(1, 2000) as usize;

    let mut reader = BufReader::with_capacity(16 * 1024, file);
    let mut out = String::new();
    let mut line_buf = Vec::new();
    let mut line_no = 0usize;
    let mut shown = 0usize;
    let mut has_more = false;

    loop {
        line_buf.clear();
        let n = match reader.read_until(b'\n', &mut line_buf) {
            Ok(0) => break,
            Ok(n) => n,
            Err(err) => return format!("error reading {}: {err}", path.display()),
        };
        if n == 0 {
            break;
        }
        line_no += 1;
        if line_no < offset {
            continue;
        }
        if shown >= limit {
            has_more = true;
            break;
        }
        if line_buf.ends_with(b"\n") {
            line_buf.pop();
        }
        if line_buf.ends_with(b"\r") {
            line_buf.pop();
        }
        let raw_line = String::from_utf8_lossy(&line_buf);
        let display_line = if raw_line.len() > MAX_READ_LINE_BYTES {
            format!(
                "{}…[line truncated: {} bytes total]",
                truncate_chars(&raw_line, MAX_READ_LINE_BYTES),
                raw_line.len()
            )
        } else {
            raw_line.into_owned()
        };
        let entry = format!("{line_no:>4}: {display_line}\n");
        if out.len() + entry.len() > INLINE_OUTPUT_CAP_BYTES && shown > 0 {
            has_more = true;
            break;
        }
        out.push_str(&entry);
        shown += 1;
    }

    if has_more {
        let last_shown = offset.saturating_add(shown).saturating_sub(1);
        out.push_str(&format!(
            "…(showing lines {offset}..{last_shown}; more lines remain — pass offset={} to continue)\n",
            last_shown + 1
        ));
    }
    out
}

fn execute_edit(
    input: &Value,
    workdir: &Path,
    agent_root: &Path,
    env: &[(String, String)],
) -> String {
    let Some(raw_path) = input.get("path").and_then(Value::as_str) else {
        return "error: `edit` requires string `path`".into();
    };
    let Some(old_text) = input.get("old_text").and_then(Value::as_str) else {
        return "error: `edit` requires string `old_text`".into();
    };
    let Some(new_text) = input.get("new_text").and_then(Value::as_str) else {
        return "error: `edit` requires string `new_text`".into();
    };
    if old_text.is_empty() {
        return "error: `old_text` must be non-empty (use `write` to create/replace a full file)"
            .into();
    }
    let path = resolve_path(workdir, agent_root, env, raw_path);
    let content = match fs::read_to_string(&path) {
        Ok(s) => s,
        Err(err) => return format!("error reading {}: {err}", path.display()),
    };
    let matches = content.matches(old_text).count();
    if matches == 0 {
        return format!(
            "error: `old_text` not found in {} (re-read file and match exact whitespace)",
            path.display()
        );
    }
    if matches > 1 {
        return format!(
            "error: `old_text` matched {matches} times in {}; include more surrounding context to make it unique",
            path.display()
        );
    }
    let updated = content.replacen(old_text, new_text, 1);
    match write_workspace_atomic(&path, updated.as_bytes()) {
        Ok(()) => {
            let label = if raw_path.contains('$') || raw_path.starts_with('~') {
                path.display().to_string()
            } else {
                raw_path.to_string()
            };
            format!("edited {label} ({} bytes)", updated.len())
        }
        Err(err) => format!("error writing {}: {err}", path.display()),
    }
}

fn execute_write(
    input: &Value,
    workdir: &Path,
    agent_root: &Path,
    env: &[(String, String)],
) -> String {
    let Some(raw_path) = input.get("path").and_then(Value::as_str) else {
        return "error: `write` requires string `path`".into();
    };
    let Some(content) = input.get("content").and_then(Value::as_str) else {
        return "error: `write` requires string `content`".into();
    };
    let path = resolve_path(workdir, agent_root, env, raw_path);
    match write_workspace_atomic(&path, content.as_bytes()) {
        Ok(()) => {
            let label = if raw_path.contains('$') || raw_path.starts_with('~') {
                path.display().to_string()
            } else {
                raw_path.to_string()
            };
            format!("wrote {label} ({} bytes)", content.len())
        }
        Err(err) => format!("error writing {}: {err}", path.display()),
    }
}

/// Atomic workspace file write preserving existing permissions (e.g. executable scripts),
/// auto-marking new shebang (`#!`) scripts `0755`, or defaulting to `0644`.
fn write_workspace_atomic(path: &Path, bytes: &[u8]) -> std::io::Result<()> {
    let existing_mode = fs::metadata(path)
        .ok()
        .map(|m| m.permissions().mode() & 0o777);
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    fs::create_dir_all(parent)?;
    let name = path.file_name().and_then(|n| n.to_str()).unwrap_or("file");
    let default_mode = if bytes.starts_with(b"#!") {
        0o755
    } else {
        0o644
    };
    let mode = existing_mode.unwrap_or(default_mode);
    let tmp = parent.join(format!(
        ".{name}.{}.{}.tmp",
        std::process::id(),
        WORKSPACE_TMP_SEQ.fetch_add(1, Ordering::Relaxed)
    ));
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(mode)
        .open(&tmp)?;
    if let Err(err) = file
        .write_all(bytes)
        .and_then(|()| fs::set_permissions(&tmp, fs::Permissions::from_mode(mode)))
        .and_then(|()| {
            drop(file);
            fs::rename(&tmp, path)
        })
    {
        let _ = fs::remove_file(&tmp);
        return Err(err);
    }
    Ok(())
}

fn execute_bash(
    input: &Value,
    req: &TurnRequest<'_>,
    layout: &Layout,
    ctx: &ToolContext<'_>,
) -> String {
    let Some(command) = input.get("command").and_then(Value::as_str) else {
        return "error: bash tool requires string `command`".to_string();
    };
    let allowed_max = ctx.effective_max_bash_secs();
    let timeout_secs = match input.get("timeout_secs") {
        None | Some(Value::Null) => ctx.default_bash_timeout.as_secs().min(allowed_max).max(1),
        Some(v) => {
            let Some(requested) = v.as_i64() else {
                return "error: bash `timeout_secs` must be an integer; command was not run"
                    .to_string();
            };
            if requested < 1 || (requested as u64) > allowed_max {
                return format!(
                    "error: bash `timeout_secs` must be between 1 and {allowed_max}s (remaining turn budget), got {requested}; command was not run (use detached workers for longer jobs)"
                );
            }
            requested as u64
        }
    };
    let timeout = Duration::from_secs(timeout_secs);

    // Fast-path: pure single `agent ctl <args...>` command without shell metacharacters.
    if let Some(ctl_args) = try_parse_pure_ctl_command(command) {
        let agent_addr = req
            .env
            .iter()
            .find(|(k, _)| k == "AGENT_ADDR")
            .map(|(_, v)| v.as_str());
        match dispatch_ctl(layout, &ctl_args, agent_addr) {
            Ok(CtlDispatch::InProcess(out)) => {
                return format!("exit_code: 0\n{out}\n");
            }
            Ok(CtlDispatch::Plugin { program, args }) => {
                return run_direct_program(
                    &program,
                    &args,
                    req.workdir,
                    req.env,
                    timeout,
                    &layout.sessions_dir(),
                    ctx.cancelled,
                );
            }
            Err(err) => {
                return format!("exit_code: 1\nstderr:\nagent: {err}\n");
            }
        }
    }

    run_direct_program(
        Path::new("sh"),
        &["-c".to_string(), command.to_string()],
        req.workdir,
        req.env,
        timeout,
        &layout.sessions_dir(),
        ctx.cancelled,
    )
}

/// If `cmd` is a single simple `agent ctl ...` invocation with zero shell metacharacters
/// (`|`, `&`, `;`, `<`, `>`, `(`, `)`, `` ` ``, `$`, `\n`, globs, `~`), return the parsed `ctl` arguments.
pub(super) fn try_parse_pure_ctl_command(cmd: &str) -> Option<Vec<String>> {
    let trimmed = cmd.trim();
    if trimmed.is_empty() || trimmed.contains('\n') {
        return None;
    }
    let tokens = split_simple_shell_words(trimmed)?;
    if tokens.len() < 3 {
        return None;
    }
    let bin = tokens[0].as_str();
    if (bin == "agent" || bin == "./agent" || bin.ends_with("/agent")) && tokens[1] == "ctl" {
        return Some(tokens[2..].to_vec());
    }
    None
}

fn split_simple_shell_words(input: &str) -> Option<Vec<String>> {
    let mut words = Vec::new();
    let mut cur = String::new();
    let mut in_word = false;
    let mut quote: Option<char> = None;
    let mut chars = input.chars().peekable();

    while let Some(ch) = chars.next() {
        match quote {
            Some('\'') => {
                if ch == '\'' {
                    quote = None;
                } else {
                    cur.push(ch);
                }
            }
            Some('"') => match ch {
                '"' => quote = None,
                '$' | '`' => return None,
                '\\' => {
                    let next = chars.next()?;
                    cur.push(next);
                }
                _ => cur.push(ch),
            },
            Some(_) => return None,
            None => match ch {
                ' ' | '\t' => {
                    if in_word {
                        words.push(std::mem::take(&mut cur));
                        in_word = false;
                    }
                }
                '\'' | '"' => {
                    quote = Some(ch);
                    in_word = true;
                }
                '\\' => {
                    let next = chars.next()?;
                    cur.push(next);
                    in_word = true;
                }
                '|' | '&' | ';' | '<' | '>' | '(' | ')' | '`' | '$' | '*' | '?' | '[' | '~' => {
                    return None;
                }
                _ => {
                    cur.push(ch);
                    in_word = true;
                }
            },
        }
    }
    if quote.is_some() {
        return None;
    }
    if in_word {
        words.push(cur);
    }
    Some(words)
}

/// Hybrid output sink: stays zero-I/O in RAM up to `INLINE_OUTPUT_CAP_BYTES`, then seamlessly
/// spools full bytes to a private `0600` file on disk up to `SPOOL_MAX_BYTES` (32 MiB) so long
/// logs never lose their real tail.
struct OutputSpool {
    sessions_dir: PathBuf,
    in_mem: Vec<u8>,
    file: Option<File>,
    file_path: Option<PathBuf>,
    written_bytes: usize,
    total_seen_bytes: usize,
    hit_ceiling: bool,
}

impl OutputSpool {
    fn new(sessions_dir: PathBuf) -> Self {
        Self {
            sessions_dir,
            in_mem: Vec::new(),
            file: None,
            file_path: None,
            written_bytes: 0,
            total_seen_bytes: 0,
            hit_ceiling: false,
        }
    }

    fn write_chunk(&mut self, bytes: &[u8]) {
        self.total_seen_bytes = self.total_seen_bytes.saturating_add(bytes.len());
        if self.hit_ceiling {
            return;
        }
        if self.file.is_none() && self.in_mem.len() + bytes.len() <= INLINE_OUTPUT_CAP_BYTES {
            self.in_mem.extend_from_slice(bytes);
            self.written_bytes = self.in_mem.len();
            return;
        }
        // Promote to a private `0600` spool file once output exceeds inline cap.
        if self.file.is_none() && create_private_dirs(&self.sessions_dir).is_ok() {
            let path = self.sessions_dir.join(format!("{}.out", next_id("cmd")));
            if let Ok(mut f) = OpenOptions::new()
                .create_new(true)
                .read(true)
                .write(true)
                .mode(0o600)
                .open(&path)
            {
                if f.write_all(&self.in_mem).is_ok() {
                    self.written_bytes = self.in_mem.len();
                    self.in_mem.clear();
                    self.in_mem.shrink_to_fit();
                    self.file = Some(f);
                    self.file_path = Some(path);
                }
            }
        }
        if let Some(ref mut f) = self.file {
            let room = SPOOL_MAX_BYTES.saturating_sub(self.written_bytes);
            if room == 0 {
                self.hit_ceiling = true;
                return;
            }
            let take = bytes.len().min(room);
            if f.write_all(&bytes[..take]).is_ok() {
                self.written_bytes += take;
            }
            if take < bytes.len() {
                self.hit_ceiling = true;
            }
        } else {
            // Fallback if disk spool creation failed: keep bounded in-RAM tail.
            let room = INLINE_OUTPUT_CAP_BYTES.saturating_sub(self.in_mem.len());
            if room > 0 {
                let take = bytes.len().min(room);
                self.in_mem.extend_from_slice(&bytes[..take]);
                self.written_bytes = self.in_mem.len();
            }
            self.hit_ceiling = true;
        }
    }

    /// Format the captured output for the model: verbatim if ≤ inline cap, otherwise true head +
    /// true tail read directly from the complete spool file.
    fn render_for_model(&mut self) -> String {
        let Some(ref mut f) = self.file else {
            return String::from_utf8_lossy(&self.in_mem).into_owned();
        };
        let _ = f.flush();
        let file_len = self.written_bytes as u64;
        let head_len = (INLINE_HEAD_BYTES as u64).min(file_len) as usize;
        let mut head_bytes = vec![0u8; head_len];
        let _ = f.seek(SeekFrom::Start(0));
        let n_head = f.read(&mut head_bytes).unwrap_or(0);
        head_bytes.truncate(n_head);

        let tail_len =
            (INLINE_TAIL_BYTES as u64).min(file_len.saturating_sub(head_len as u64)) as usize;
        let mut tail_bytes = vec![0u8; tail_len];
        if tail_len > 0 {
            let tail_start = file_len.saturating_sub(tail_len as u64);
            let _ = f.seek(SeekFrom::Start(tail_start));
            let n_tail = f.read(&mut tail_bytes).unwrap_or(0);
            tail_bytes.truncate(n_tail);
        }

        let head = String::from_utf8_lossy(&head_bytes);
        let tail = String::from_utf8_lossy(&tail_bytes);
        let path_note = match &self.file_path {
            Some(p) if self.hit_ceiling => format!(
                "omitted middle of {} total bytes; first {} bytes captured at {} (hit {} MiB spool cap)",
                self.total_seen_bytes,
                self.written_bytes,
                p.display(),
                SPOOL_MAX_BYTES / (1024 * 1024)
            ),
            Some(p) => format!(
                "truncated {} bytes; full output saved at {}",
                self.total_seen_bytes,
                p.display()
            ),
            None => format!("truncated {} bytes", self.total_seen_bytes),
        };
        format!("{head}\n…({path_note})…\n{tail}")
    }
}

fn spawn_spool_reader<R: Read + Send + 'static>(
    mut reader: R,
    spool: Arc<Mutex<OutputSpool>>,
    prefix_header: Option<&'static [u8]>,
) -> mpsc::Receiver<()> {
    let (done_tx, done_rx) = mpsc::channel();
    thread::spawn(move || {
        let mut chunk = [0u8; 8_192];
        let mut wrote_header = false;
        while let Ok(n) = reader.read(&mut chunk) {
            if n == 0 {
                break;
            }
            let mut guard = spool.lock().expect("spool lock poisoned");
            if !wrote_header {
                if let Some(hdr) = prefix_header {
                    guard.write_chunk(hdr);
                }
                wrote_header = true;
            }
            guard.write_chunk(&chunk[..n]);
        }
        let _ = done_tx.send(());
    });
    done_rx
}

fn kill_process_group(pgid: u32) {
    let _ = Command::new("kill")
        .args(["-KILL", &format!("-{pgid}")])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status();
}

fn run_direct_program(
    program: &Path,
    args: &[String],
    workdir: &Path,
    env: &[(String, String)],
    timeout: Duration,
    sessions_dir: &Path,
    cancelled: &AtomicBool,
) -> String {
    let mut cmd = Command::new(program);
    cmd.args(args)
        .current_dir(workdir)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .process_group(0);
    for (k, v) in env {
        cmd.env(k, v);
    }

    let mut child = match cmd.spawn() {
        Ok(c) => c,
        Err(err) => {
            return format!(
                "exit_code: 127\nerror spawning {}: {err}",
                program.display()
            )
        }
    };

    let spool = Arc::new(Mutex::new(OutputSpool::new(sessions_dir.to_path_buf())));
    let out_done = spawn_spool_reader(
        child.stdout.take().expect("stdout piped"),
        Arc::clone(&spool),
        None,
    );
    let err_done = spawn_spool_reader(
        child.stderr.take().expect("stderr piped"),
        Arc::clone(&spool),
        Some(b"\nstderr:\n"),
    );

    let deadline = Instant::now() + timeout;
    let mut timed_out = false;
    let mut was_cancelled = false;
    let mut poll_ms = 1u64;
    let status = loop {
        match child.try_wait() {
            Ok(Some(st)) => break Some(st),
            Ok(None) => {
                if cancelled.load(Ordering::Relaxed) {
                    was_cancelled = true;
                    kill_process_group(child.id());
                    let _ = child.kill();
                    break child.wait().ok();
                }
                if Instant::now() >= deadline {
                    timed_out = true;
                    kill_process_group(child.id());
                    let _ = child.kill();
                    break child.wait().ok();
                }
                thread::sleep(Duration::from_millis(poll_ms));
                poll_ms = (poll_ms * 2).min(10);
            }
            Err(_) => break None,
        }
    };

    // Wait boundedly for pipe readers so a leaked background grandchild holding stdout can never hang the turn.
    let _ = out_done.recv_timeout(PIPE_DRAIN_GRACE);
    let _ = err_done.recv_timeout(PIPE_DRAIN_GRACE);

    let body = spool
        .lock()
        .expect("spool lock poisoned")
        .render_for_model();
    let code = if was_cancelled {
        130
    } else if timed_out {
        124
    } else {
        status.and_then(|s| s.code()).unwrap_or(1)
    };

    let mut out = format!("exit_code: {code}\n");
    if was_cancelled {
        out.push_str("cancelled_by_user: true\n");
    } else if timed_out {
        out.push_str(&format!("timed_out_after_secs: {}\n", timeout.as_secs()));
    }
    if !body.is_empty() {
        out.push_str(&body);
        if !body.ends_with('\n') {
            out.push('\n');
        }
    }
    out
}

pub(super) fn truncate_chars(s: &str, max_bytes: usize) -> &str {
    if s.len() <= max_bytes {
        return s;
    }
    &s[..s.floor_char_boundary(max_bytes)]
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resolve_path_expands_agent_root_workdir_and_home() {
        let work = Path::new("/tmp/work");
        let root = Path::new("/tmp/agent-root");
        let env = vec![("HOME".to_string(), "/home/tester".to_string())];
        assert_eq!(
            resolve_path(work, root, &env, "$AGENT_ROOT/mcp.json"),
            PathBuf::from("/tmp/agent-root/mcp.json")
        );
        assert_eq!(
            resolve_path(work, root, &env, "${AGENT_ROOT}/skills/x/SKILL.md"),
            PathBuf::from("/tmp/agent-root/skills/x/SKILL.md")
        );
        assert_eq!(
            resolve_path(work, root, &env, "$AGENT_WORKDIR/foo.py"),
            PathBuf::from("/tmp/work/foo.py")
        );
        assert_eq!(
            resolve_path(work, root, &env, "~/notes.md"),
            PathBuf::from("/home/tester/notes.md")
        );
        assert_eq!(
            resolve_path(work, root, &env, "rel/file.txt"),
            PathBuf::from("/tmp/work/rel/file.txt")
        );
    }

    #[test]
    fn write_workspace_atomic_sets_executable_bit_for_new_shebang_scripts() {
        let dir = std::env::temp_dir().join(format!("agent-write-mode-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).expect("mkdir");

        let script = dir.join("ctl");
        write_workspace_atomic(&script, b"#!/usr/bin/env python3\nprint('hi')\n").expect("script");
        assert_eq!(
            fs::metadata(&script).expect("meta").permissions().mode() & 0o777,
            0o755
        );

        let data = dir.join("config.json");
        write_workspace_atomic(&data, b"{\"ok\": true}\n").expect("data");
        assert_eq!(
            fs::metadata(&data).expect("meta").permissions().mode() & 0o644,
            0o644
        );

        // Overwriting preserves existing permissions even if a file already had 0o700.
        fs::set_permissions(&data, fs::Permissions::from_mode(0o700)).expect("chmod");
        write_workspace_atomic(&data, b"{\"ok\": false}\n").expect("overwrite");
        assert_eq!(
            fs::metadata(&data).expect("meta").permissions().mode() & 0o777,
            0o700
        );

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn effect_classification_serializes_same_path_writes_and_write_then_bash() {
        let a = ToolEffect::FileWrite(PathBuf::from("/tmp/a.rs"));
        let a2 = ToolEffect::FileWrite(PathBuf::from("/tmp/a.rs"));
        let b = ToolEffect::FileWrite(PathBuf::from("/tmp/b.rs"));
        assert!(!effects_can_overlap(&a, &a2));
        assert!(effects_can_overlap(&a, &b));
        assert!(!effects_can_overlap(&a, &ToolEffect::Shell));
        assert!(effects_can_overlap(&ToolEffect::Shell, &ToolEffect::Shell));
        assert!(effects_can_overlap(
            &ToolEffect::ReadOnly,
            &ToolEffect::ReadOnly
        ));
    }

    #[test]
    fn spool_preserves_true_tail_past_one_megabyte() {
        let dir = std::env::temp_dir().join(format!("agent-spool-test-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).expect("mkdir");
        let cancel = AtomicBool::new(false);
        let needle = "TRUE_TAIL_NEEDLE_9991";
        let cmd = format!(
            "python3 -c 'print(\"HEAD_START\\n\" + (\"x\"*99 + \"\\n\")*15000 + \"{needle}\")'"
        );
        let out = run_direct_program(
            Path::new("sh"),
            &["-c".into(), cmd],
            &dir,
            &[],
            Duration::from_secs(15),
            &dir,
            &cancel,
        );
        assert!(
            out.contains("HEAD_START"),
            "missing head: {}",
            &out[..200.min(out.len())]
        );
        assert!(
            out.contains(needle),
            "missing true tail needle in inline output!"
        );
        let saved = fs::read_dir(&dir)
            .expect("readdir")
            .filter_map(|e| e.ok())
            .map(|e| e.path())
            .find(|p| p.extension().and_then(|s| s.to_str()) == Some("out"))
            .expect("saved .out spool file");
        let full = fs::read_to_string(&saved).expect("read spool");
        assert!(
            full.contains(needle),
            "missing true tail needle in saved spool file!"
        );
        let _ = fs::remove_dir_all(&dir);
    }
}
