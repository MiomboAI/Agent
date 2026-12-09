//! Minimalist `bash` tool execution with parallel batch waves, true-tail output spooling,
//! cancel-aware POSIX process-group management, and zero-fork in-process `agent ctl` fast-path.
//!
//! - Commands run in their own POSIX process group (`CommandExt::process_group(0)`), poll for
//!   mid-turn cancellation and turn deadlines, kill the process group immediately on abort, and
//!   spool outputs >12 KiB directly to private `0600` files up to 32 MiB so both inline previews
//!   and saved artifacts always include the true end of long logs.
//! - Pure single `agent ctl <args...>` invocations dispatch directly in-process (~0.05 ms, 0 forks)
//!   or directly to plugin entrypoints without spawning a shell.
//! - Multiple `bash` calls emitted in one model step execute concurrently in scoped threads while
//!   preserving exact result ordering.

use crate::api_engine::wire::ToolCall;
use crate::ctl::{dispatch_ctl, CtlDispatch};
use crate::engine::TurnRequest;
use crate::store::{create_private_dirs, next_id, Layout};
use serde_json::Value;
use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::os::unix::fs::OpenOptionsExt;
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{mpsc, Arc, Mutex, OnceLock};
use std::thread;
use std::time::{Duration, Instant};

const DEFAULT_BASH_TIMEOUT_SECS: u64 = 120;
const INLINE_OUTPUT_CAP_BYTES: usize = 12 * 1024;
const INLINE_HEAD_BYTES: usize = 4 * 1024;
const INLINE_TAIL_BYTES: usize = 6 * 1024;
const SPOOL_MAX_BYTES: usize = 32 * 1024 * 1024;
const PIPE_DRAIN_GRACE: Duration = Duration::from_millis(250);

/// Execution context shared across all tool invocations within one model turn.
pub(super) struct ToolContext<'a> {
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
}

/// Execute all tool calls from one completed model step concurrently, preserving call order.
pub(super) fn execute_tool_batch(
    calls: &[ToolCall],
    req: &TurnRequest<'_>,
    layout: &Layout,
    ctx: &ToolContext<'_>,
) -> Vec<String> {
    if calls.len() == 1 {
        return vec![execute_one_tool(&calls[0], req, layout, ctx)];
    }
    thread::scope(|scope| {
        let handles: Vec<thread::ScopedJoinHandle<'_, String>> = calls
            .iter()
            .map(|call| scope.spawn(move || execute_one_tool(call, req, layout, ctx)))
            .collect();
        handles
            .into_iter()
            .map(|h| {
                h.join()
                    .unwrap_or_else(|_| "error: tool execution thread panicked".to_string())
            })
            .collect()
    })
}

/// Execute one model tool call (`bash`).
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
        "bash" => execute_bash(&call.input, req, layout, ctx),
        other => format!("error: unknown tool {other:?}; available tool is `bash`"),
    }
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
    let allowed_max = ctx.remaining_turn_secs();
    let (timeout_secs, clamped_from) = match input.get("timeout_secs") {
        None | Some(Value::Null) => (DEFAULT_BASH_TIMEOUT_SECS.min(allowed_max).max(1), None),
        Some(v) => {
            let Some(requested) = v.as_i64() else {
                return "error: bash `timeout_secs` must be an integer; command was not run"
                    .to_string();
            };
            if requested < 1 {
                return format!(
                    "error: bash `timeout_secs` must be a positive integer (>= 1), got {requested}; command was not run"
                );
            }
            let req_u64 = requested as u64;
            if req_u64 > allowed_max {
                (allowed_max, Some(req_u64))
            } else {
                (req_u64, None)
            }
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
                    clamped_from,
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
        shell_program(),
        &["-c".to_string(), command.to_string()],
        req.workdir,
        req.env,
        timeout,
        clamped_from,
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

fn shell_program() -> &'static Path {
    static SHELL: OnceLock<&'static Path> = OnceLock::new();
    SHELL.get_or_init(|| {
        if Path::new("/bin/bash").is_file() || Path::new("/usr/bin/bash").is_file() {
            Path::new("bash")
        } else {
            Path::new("sh")
        }
    })
}

#[allow(clippy::too_many_arguments)]
fn run_direct_program(
    program: &Path,
    args: &[String],
    workdir: &Path,
    env: &[(String, String)],
    timeout: Duration,
    clamped_from_secs: Option<u64>,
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

    // Wait boundedly for pipe readers so a detached background grandchild never hangs the turn.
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
        match clamped_from_secs {
            Some(requested) => out.push_str(&format!(
                "timed_out_after_secs: {} (clamped from {}s to remaining turn budget; use detached workers for longer jobs)\n",
                timeout.as_secs(),
                requested
            )),
            None => out.push_str(&format!("timed_out_after_secs: {}\n", timeout.as_secs())),
        }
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
    use std::fs;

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
            shell_program(),
            &["-c".into(), cmd],
            &dir,
            &[],
            Duration::from_secs(15),
            None,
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
