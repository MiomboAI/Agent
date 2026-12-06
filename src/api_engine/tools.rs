//! Parallel native tools (`read`, `edit`, `write`, `bash`) and zero-fork in-process `agent ctl` fast-path.
//!
//! File tools (`read`, `edit`, `write`) execute purely in-process (~0.05 ms, 0 forks) and
//! preserve executable permissions on atomic edits. Shell commands (`bash`) run inside their
//! own POSIX process group (`CommandExt::process_group(0)`) so timeouts immediately reap
//! grandchildren instead of hanging on open pipes.

use crate::api_engine::wire::ToolCall;
use crate::ctl::{dispatch_ctl, CtlDispatch};
use crate::engine::TurnRequest;
use crate::store::{create_private_dirs, next_id, write_private_atomic, Layout};
use serde_json::Value;
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

const DEFAULT_CMD_TIMEOUT_SECS: u64 = 60;
const MAX_CMD_TIMEOUT_SECS: u64 = 300;
const INLINE_OUTPUT_CAP_BYTES: usize = 16 * 1024;
const PIPE_CAPTURE_CAP_BYTES: usize = 512 * 1024;
const DEFAULT_READ_LIMIT_LINES: usize = 250;

static WORKSPACE_TMP_SEQ: AtomicU64 = AtomicU64::new(0);

/// Execute one model tool call (`read`, `edit`, `write`, or `bash`).
pub(super) fn execute_one_tool(call: &ToolCall, req: &TurnRequest<'_>, layout: &Layout) -> String {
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
        "bash" => execute_bash(&call.input, req, layout),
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
    let content = match fs::read_to_string(&path) {
        Ok(s) => s,
        Err(err) => return format!("error reading {}: {err}", path.display()),
    };
    let lines: Vec<&str> = content.lines().collect();
    let total = lines.len();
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
    let start_idx = offset.saturating_sub(1).min(total);
    let end_idx = (start_idx + limit).min(total);

    let mut out = String::new();
    let mut shown = 0usize;
    for (idx, line) in lines[start_idx..end_idx].iter().enumerate() {
        let entry = format!("{:>4}: {line}\n", start_idx + idx + 1);
        if out.len() + entry.len() > INLINE_OUTPUT_CAP_BYTES && shown > 0 {
            break;
        }
        out.push_str(&entry);
        shown += 1;
    }
    let last_line = start_idx + shown;
    if last_line < total {
        out.push_str(&format!(
            "…(showing lines {offset}..{last_line} of {total}; pass offset={} to continue)\n",
            last_line + 1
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

fn execute_bash(input: &Value, req: &TurnRequest<'_>, layout: &Layout) -> String {
    let Some(command) = input.get("command").and_then(Value::as_str) else {
        return "error: bash tool requires string `command`".to_string();
    };
    let timeout_secs = input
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
                    let pgid = child.id();
                    let _ = Command::new("kill")
                        .args(["-KILL", &format!("-{pgid}")])
                        .stdin(Stdio::null())
                        .stdout(Stdio::null())
                        .stderr(Stdio::null())
                        .status();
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
            fs::metadata(&data).expect("meta").permissions().mode() & 0o777,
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
}
