//! Parallel `bash` tool execution and zero-fork in-process `agent ctl` fast-path.

use crate::api_engine::wire::ToolCall;
use crate::ctl::{dispatch_ctl, CtlDispatch};
use crate::engine::TurnRequest;
use crate::store::{create_private_dirs, next_id, write_private_atomic, Layout};
use serde_json::Value;
use std::path::Path;
use std::process::{Command, Stdio};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

const DEFAULT_CMD_TIMEOUT_SECS: u64 = 60;
const MAX_CMD_TIMEOUT_SECS: u64 = 300;
const INLINE_OUTPUT_CAP_BYTES: usize = 16 * 1024;
const PIPE_CAPTURE_CAP_BYTES: usize = 512 * 1024;

/// Execute one model tool call (`bash`), accelerating pure `agent ctl` calls in-process
/// or via direct plugin exec without spawning an intermediate `sh` shell.
pub(super) fn execute_one_tool(call: &ToolCall, req: &TurnRequest<'_>, layout: &Layout) -> String {
    if call.name != "bash" {
        return format!(
            "error: unknown tool {:?}; only `bash` is available",
            call.name
        );
    }
    if let Some(ref parse_err) = call.parse_error {
        return format!(
            "error: malformed JSON arguments for `bash` tool ({parse_err}); retry with valid JSON {{\"command\": \"...\"}}"
        );
    }
    let Some(command) = call.input.get("command").and_then(Value::as_str) else {
        return "error: bash tool requires string `command`".to_string();
    };
    let timeout_secs = call
        .input
        .get("timeout_secs")
        .and_then(Value::as_u64)
        .unwrap_or(DEFAULT_CMD_TIMEOUT_SECS)
        .clamp(1, MAX_CMD_TIMEOUT_SECS);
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

fn run_direct_program(
    program: &Path,
    args: &[String],
    workdir: &Path,
    env: &[(String, String)],
    timeout: Duration,
    sessions_dir: &Path,
) -> String {
    let mut cmd = Command::new(program);
    cmd.args(args)
        .current_dir(workdir)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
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

    let stdout_buf = Arc::new(Mutex::new(Vec::new()));
    let stderr_buf = Arc::new(Mutex::new(Vec::new()));
    let out_reader = spawn_capped_pipe(
        child.stdout.take().expect("stdout piped"),
        Arc::clone(&stdout_buf),
    );
    let err_reader = spawn_capped_pipe(
        child.stderr.take().expect("stderr piped"),
        Arc::clone(&stderr_buf),
    );

    let deadline = Instant::now() + timeout;
    let mut timed_out = false;
    let mut poll_ms = 1u64;
    let status = loop {
        match child.try_wait() {
            Ok(Some(st)) => break Some(st),
            Ok(None) => {
                if Instant::now() >= deadline {
                    timed_out = true;
                    let _ = child.kill();
                    break child.wait().ok();
                }
                thread::sleep(Duration::from_millis(poll_ms));
                poll_ms = (poll_ms * 2).min(10);
            }
            Err(_) => break None,
        }
    };

    let _ = out_reader.join();
    let _ = err_reader.join();

    let stdout =
        String::from_utf8_lossy(&stdout_buf.lock().expect("stdout lock poisoned")).into_owned();
    let stderr =
        String::from_utf8_lossy(&stderr_buf.lock().expect("stderr lock poisoned")).into_owned();
    let code = if timed_out {
        124
    } else {
        status.and_then(|s| s.code()).unwrap_or(1)
    };

    let mut combined = format!("exit_code: {code}\n");
    if timed_out {
        combined.push_str(&format!("timed_out_after_secs: {}\n", timeout.as_secs()));
    }
    if !stdout.is_empty() {
        combined.push_str(&stdout);
        if !stdout.ends_with('\n') {
            combined.push('\n');
        }
    }
    if !stderr.is_empty() {
        combined.push_str("stderr:\n");
        combined.push_str(&stderr);
    }

    if combined.len() <= INLINE_OUTPUT_CAP_BYTES {
        return combined;
    }

    let spill_note = spill_large_output(sessions_dir, &combined);
    let head = truncate_chars(&combined, INLINE_OUTPUT_CAP_BYTES / 2);
    let tail_start = combined.len().saturating_sub(INLINE_OUTPUT_CAP_BYTES / 3);
    let tail = &combined[combined.floor_char_boundary(tail_start)..];
    format!("{head}\n…({spill_note})…\n{tail}")
}

fn spill_large_output(sessions_dir: &Path, full: &str) -> String {
    if create_private_dirs(sessions_dir).is_ok() {
        let path = sessions_dir.join(format!("{}.out", next_id("cmd")));
        if write_private_atomic(&path, full.as_bytes()).is_ok() {
            return format!(
                "truncated {} bytes; full output saved at {}",
                full.len(),
                path.display()
            );
        }
    }
    format!("truncated {} bytes", full.len())
}

fn spawn_capped_pipe<R: std::io::Read + Send + 'static>(
    mut reader: R,
    sink: Arc<Mutex<Vec<u8>>>,
) -> thread::JoinHandle<()> {
    thread::spawn(move || {
        let mut chunk = [0u8; 4096];
        while let Ok(n) = reader.read(&mut chunk) {
            if n == 0 {
                break;
            }
            let mut guard = sink.lock().expect("pipe lock poisoned");
            if guard.len() < PIPE_CAPTURE_CAP_BYTES {
                let take = n.min(PIPE_CAPTURE_CAP_BYTES - guard.len());
                guard.extend_from_slice(&chunk[..take]);
            }
        }
    })
}

pub(super) fn truncate_chars(s: &str, max_bytes: usize) -> &str {
    if s.len() <= max_bytes {
        return s;
    }
    &s[..s.floor_char_boundary(max_bytes)]
}
