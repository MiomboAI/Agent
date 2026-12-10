//! Minimalist `bash` and `view_image` tool execution with bounded parallel waves, separate
//! true-tail UTF-8 output spooling, cancel-aware POSIX process-group management, and zero-fork
//! in-process `krill ctl` fast-path.
//!
//! - Commands run in their own POSIX process group (`CommandExt::process_group(0)`), poll for
//!   mid-turn cancellation and turn deadlines, send `SIGTERM` -> 250 ms grace -> `SIGKILL` to the
//!   process group via `libc::kill` (zero subprocess forks), and spool stdout/stderr separately to
//!   private `0600` files up to 32 MiB so long logs never interleave or lose their real tail.
//! - Pure single `krill ctl <args...>` invocations dispatch directly in-process (~0.05 ms, 0 forks)
//!   with output spooling for large responses, or directly to plugin entrypoints without a shell.
//! - Multiple tool calls emitted in one model step execute concurrently up to `MAX_CONCURRENT_TOOLS`
//!   while preserving exact result ordering.

use crate::api_engine::wire::ToolCall;
use crate::ctl::{dispatch_ctl, CtlDispatch};
use crate::engine::TurnRequest;
use crate::store::{create_private_dirs, next_id, signal_pgid, Layout};
use serde_json::Value;
use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::os::unix::fs::OpenOptionsExt;
use std::os::unix::process::{CommandExt, ExitStatusExt};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{mpsc, Arc, Mutex, OnceLock};
use std::thread;
use std::time::{Duration, Instant};

const DEFAULT_BASH_TIMEOUT_SECS: u64 = 60;
const TURN_TIMEOUT_HEADROOM_SECS: u64 = 15;
const INLINE_OUTPUT_CAP_BYTES: usize = 24 * 1024;
const INLINE_HEAD_BYTES: usize = 10 * 1024;
const INLINE_TAIL_BYTES: usize = 12 * 1024;
const SPOOL_MAX_BYTES: usize = 32 * 1024 * 1024;
const MAX_IMAGE_BYTES: usize = 4 * 1024 * 1024;
const MAX_IMAGE_DIMENSION: u32 = 4_096;
const MAX_DOWNSCALE_SOURCE_BYTES: usize = 50 * 1024 * 1024;
const DOWNSCALE_TIMEOUT: Duration = Duration::from_secs(15);
const PIPE_DRAIN_GRACE: Duration = Duration::from_millis(250);
const SIGTERM_GRACE: Duration = Duration::from_millis(250);
const MAX_CONCURRENT_TOOLS: usize = 8;

/// Decoded image attachment produced by `view_image`.
#[derive(Debug, Clone)]
pub(super) struct ImageAttachment {
    pub(super) label: String,
    pub(super) media_type: &'static str,
    pub(super) data_b64: String,
}

/// Structured output returned by one executed tool call.
#[derive(Debug, Clone)]
pub(super) struct ToolOutput {
    pub(super) text: String,
    pub(super) image: Option<ImageAttachment>,
    pub(super) is_error: bool,
}

impl ToolOutput {
    pub(super) fn text(text: String) -> Self {
        Self {
            text,
            image: None,
            is_error: false,
        }
    }

    pub(super) fn error(text: String) -> Self {
        Self {
            text,
            image: None,
            is_error: true,
        }
    }
}

/// Execution context shared across all tool invocations within one model turn.
pub(super) struct ToolContext<'a> {
    pub(super) turn_deadline: Instant,
    pub(super) cancelled: &'a AtomicBool,
    pub(super) vision_supported: bool,
}

impl ToolContext<'_> {
    fn remaining_turn_secs(&self) -> u64 {
        self.turn_deadline
            .saturating_duration_since(Instant::now())
            .as_secs()
            .max(1)
    }
}

/// Execute all tool calls from one completed model step concurrently (bounded to
/// `MAX_CONCURRENT_TOOLS`), preserving exact call order.
pub(super) fn execute_tool_batch(
    calls: &[ToolCall],
    req: &TurnRequest<'_>,
    layout: &Layout,
    ctx: &ToolContext<'_>,
) -> Vec<ToolOutput> {
    if calls.is_empty() {
        return Vec::new();
    }
    if calls.len() == 1 {
        return vec![execute_one_tool(&calls[0], req, layout, ctx)];
    }
    let worker_count = calls.len().min(MAX_CONCURRENT_TOOLS);
    let next_idx = AtomicUsize::new(0);
    let slots: Vec<Mutex<Option<ToolOutput>>> =
        (0..calls.len()).map(|_| Mutex::new(None)).collect();

    thread::scope(|scope| {
        for _ in 0..worker_count {
            let next_idx = &next_idx;
            let slots = &slots;
            scope.spawn(move || loop {
                let i = next_idx.fetch_add(1, Ordering::Relaxed);
                if i >= calls.len() {
                    break;
                }
                let out = execute_one_tool(&calls[i], req, layout, ctx);
                *slots[i].lock().expect("tool result slot lock poisoned") = Some(out);
            });
        }
    });

    slots
        .into_iter()
        .map(|slot| {
            slot.into_inner().ok().flatten().unwrap_or_else(|| {
                ToolOutput::error("error: tool execution thread panicked".into())
            })
        })
        .collect()
}

/// Execute one model tool call (`bash` or `view_image`).
pub(super) fn execute_one_tool(
    call: &ToolCall,
    req: &TurnRequest<'_>,
    layout: &Layout,
    ctx: &ToolContext<'_>,
) -> ToolOutput {
    if let Some(ref parse_err) = call.parse_error {
        return ToolOutput::error(format!(
            "error: malformed JSON arguments for `{}` tool ({parse_err}); retry with valid JSON",
            call.name
        ));
    }
    match call.name.as_str() {
        "bash" => execute_bash(&call.input, req, layout, ctx),
        "view_image" => execute_view_image(&call.input, req, layout, ctx),
        other => ToolOutput::error(format!(
            "error: unknown tool {other:?}; available tools are `bash`, `view_image`"
        )),
    }
}

fn execute_view_image(
    input: &Value,
    req: &TurnRequest<'_>,
    layout: &Layout,
    ctx: &ToolContext<'_>,
) -> ToolOutput {
    if !ctx.vision_supported {
        return ToolOutput::error(
            "error: the configured model/endpoint does not support vision inputs; inspect image metadata or run OCR via bash instead".into(),
        );
    }
    let raw_path = input
        .get("path")
        .and_then(Value::as_str)
        .map(str::trim)
        .unwrap_or("");
    if raw_path.is_empty() {
        return ToolOutput::error("error: missing `path` argument".into());
    }
    let path = {
        let p = Path::new(raw_path);
        if p.is_absolute() {
            p.to_path_buf()
        } else {
            req.workdir.join(p)
        }
    };
    let meta = match std::fs::metadata(&path) {
        Ok(m) => m,
        Err(err) => {
            return ToolOutput::error(format!(
                "error: cannot stat image {}: {err}",
                path.display()
            ));
        }
    };
    if !meta.is_file() {
        return ToolOutput::error(format!("error: {} is not a regular file", path.display()));
    }
    let len = meta.len() as usize;
    if len == 0 {
        return ToolOutput::error(format!("error: image file {} is empty", path.display()));
    }
    if len > MAX_DOWNSCALE_SOURCE_BYTES {
        return ToolOutput::error(format!(
            "error: image {} is {len} bytes (exceeds {} MiB auto-downscale limit); resize or crop it before viewing",
            path.display(),
            MAX_DOWNSCALE_SOURCE_BYTES / (1024 * 1024)
        ));
    }

    let sessions_dir = layout.sessions_dir();
    let (bytes, media_type, downscale_note) = if len > MAX_IMAGE_BYTES {
        match try_downscale_image(&path, MAX_IMAGE_BYTES, &sessions_dir) {
            Some((scaled, mime)) => (scaled, mime, format!(" (auto-downscaled from {len} bytes)")),
            None => {
                return ToolOutput::error(format!(
                    "error: image {} is {len} bytes (exceeds {} MiB limit and no local resizer succeeded); resize or crop it before viewing",
                    path.display(),
                    MAX_IMAGE_BYTES / (1024 * 1024)
                ));
            }
        }
    } else {
        let raw = match std::fs::read(&path) {
            Ok(b) => b,
            Err(err) => {
                return ToolOutput::error(format!(
                    "error: cannot read image {}: {err}",
                    path.display()
                ));
            }
        };
        if raw.len() > MAX_IMAGE_BYTES {
            return ToolOutput::error(format!(
                "error: image {} exceeds {} MiB limit",
                path.display(),
                MAX_IMAGE_BYTES / (1024 * 1024)
            ));
        }
        let Some(mime) = detect_image_mime(&raw) else {
            return ToolOutput::error(format!(
                "error: unsupported image format for {} (expected PNG, JPEG, WebP, or GIF)",
                path.display()
            ));
        };
        // Auto-downscale extreme pixel dimensions (>4096px) even when byte size is <4 MiB, since
        // vision APIs reject oversized pixel grids with HTTP 400.
        if let Some((w, h)) = parse_image_dimensions(&raw, mime) {
            if w > MAX_IMAGE_DIMENSION || h > MAX_IMAGE_DIMENSION {
                if let Some((scaled, scaled_mime)) =
                    try_downscale_image(&path, MAX_IMAGE_BYTES, &sessions_dir)
                {
                    (
                        scaled,
                        scaled_mime,
                        format!(" (auto-downscaled from {w}x{h}px)"),
                    )
                } else {
                    (raw, mime, String::new())
                }
            } else {
                (raw, mime, String::new())
            }
        } else {
            (raw, mime, String::new())
        }
    };
    let data_b64 = base64_encode(&bytes);
    ToolOutput {
        text: format!(
            "attached image {raw_path} ({media_type}, {} bytes){downscale_note}",
            bytes.len()
        ),
        image: Some(ImageAttachment {
            label: raw_path.to_string(),
            media_type,
            data_b64,
        }),
        is_error: false,
    }
}

struct RemoveOnDrop(PathBuf);
impl Drop for RemoveOnDrop {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

/// Run a helper process in its own process group with a strict wall-clock timeout.
fn run_bounded_helper(bin: &str, args: &[&str], timeout: Duration) -> bool {
    let Ok(mut child) = Command::new(bin)
        .args(args)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .process_group(0)
        .spawn()
    else {
        return false;
    };
    let deadline = Instant::now() + timeout;
    let mut poll_ms = 5u64;
    loop {
        match child.try_wait() {
            Ok(Some(st)) => return st.success(),
            Ok(None) => {
                if Instant::now() >= deadline {
                    let _ = terminate_process_group(&mut child);
                    return false;
                }
                thread::sleep(Duration::from_millis(poll_ms));
                poll_ms = (poll_ms * 2).min(50);
            }
            Err(_) => return false,
        }
    }
}

/// Best-effort local downscaling for oversized images (>4 MiB or >4096px) using available host
/// utilities (`sips` on macOS, `ffmpeg`, ImageMagick `magick`/`convert`) inside private
/// `sessions_dir` with a bounded timeout, leaving the source file untouched.
fn try_downscale_image(
    path: &Path,
    max_bytes: usize,
    sessions_dir: &Path,
) -> Option<(Vec<u8>, &'static str)> {
    // Confirm the source header looks like a supported image before shelling out.
    let mut header = [0u8; 16];
    let n = File::open(path).ok()?.read(&mut header).ok()?;
    detect_image_mime(&header[..n])?;

    let tmp_dir = if create_private_dirs(sessions_dir).is_ok() {
        sessions_dir.to_path_buf()
    } else {
        std::env::temp_dir()
    };
    let tmp_path = tmp_dir.join(format!("krill-img-{}.jpg", next_id("v")));
    let _cleanup = RemoveOnDrop(tmp_path.clone());
    let tmp_str = tmp_path.to_string_lossy().into_owned();
    let src_str = path.to_string_lossy().into_owned();

    for (max_dim, ff_q, im_q) in [(2048u32, "4", "82"), (1280u32, "7", "72")] {
        let max_dim_s = max_dim.to_string();
        let vf = format!(
            "scale='min({max_dim},iw)':'min({max_dim},ih)':force_original_aspect_ratio=decrease"
        );
        let geom = format!("{max_dim}x{max_dim}>");
        let attempts: &[(&str, Vec<&str>)] = &[
            (
                "sips",
                vec![
                    "-Z",
                    &max_dim_s,
                    "-s",
                    "format",
                    "jpeg",
                    "-s",
                    "formatOptions",
                    im_q,
                    &src_str,
                    "--out",
                    &tmp_str,
                ],
            ),
            (
                "ffmpeg",
                vec![
                    "-y",
                    "-v",
                    "error",
                    "-i",
                    &src_str,
                    "-frames:v",
                    "1",
                    "-vf",
                    &vf,
                    "-q:v",
                    ff_q,
                    &tmp_str,
                ],
            ),
            (
                "magick",
                vec![&src_str, "-resize", &geom, "-quality", im_q, &tmp_str],
            ),
            (
                "convert",
                vec![&src_str, "-resize", &geom, "-quality", im_q, &tmp_str],
            ),
        ];
        for (bin, args) in attempts {
            let _ = std::fs::remove_file(&tmp_path);
            let _ = OpenOptions::new()
                .write(true)
                .create_new(true)
                .mode(0o600)
                .open(&tmp_path);
            if !run_bounded_helper(bin, args, DOWNSCALE_TIMEOUT) {
                continue;
            }
            if let Ok(bytes) = std::fs::read(&tmp_path) {
                if !bytes.is_empty() && bytes.len() <= max_bytes {
                    if let Some(mime) = detect_image_mime(&bytes) {
                        return Some((bytes, mime));
                    }
                }
            }
        }
    }
    None
}

fn detect_image_mime(bytes: &[u8]) -> Option<&'static str> {
    if bytes.starts_with(b"\x89PNG\r\n\x1a\n") {
        Some("image/png")
    } else if bytes.len() >= 3 && bytes[0] == 0xFF && bytes[1] == 0xD8 && bytes[2] == 0xFF {
        Some("image/jpeg")
    } else if bytes.starts_with(b"GIF87a") || bytes.starts_with(b"GIF89a") {
        Some("image/gif")
    } else if bytes.len() >= 12 && &bytes[0..4] == b"RIFF" && &bytes[8..12] == b"WEBP" {
        Some("image/webp")
    } else {
        None
    }
}

/// Pure-Rust image dimension header parser (PNG, GIF, JPEG SOF, WebP VP8/VP8L/VP8X).
pub(super) fn parse_image_dimensions(bytes: &[u8], mime: &str) -> Option<(u32, u32)> {
    match mime {
        "image/png" => {
            if bytes.len() >= 24 && &bytes[12..16] == b"IHDR" {
                let w = u32::from_be_bytes([bytes[16], bytes[17], bytes[18], bytes[19]]);
                let h = u32::from_be_bytes([bytes[20], bytes[21], bytes[22], bytes[23]]);
                return Some((w, h));
            }
            None
        }
        "image/gif" => {
            if bytes.len() >= 10 {
                let w = u16::from_le_bytes([bytes[6], bytes[7]]) as u32;
                let h = u16::from_le_bytes([bytes[8], bytes[9]]) as u32;
                return Some((w, h));
            }
            None
        }
        "image/jpeg" => {
            let mut i = 2usize;
            while i + 4 <= bytes.len() {
                if bytes[i] != 0xFF {
                    return None;
                }
                while i < bytes.len() && bytes[i] == 0xFF {
                    i += 1;
                }
                if i >= bytes.len() {
                    return None;
                }
                let marker = bytes[i];
                i += 1;
                // Standalone markers without length
                if matches!(marker, 0xD8 | 0xD9 | 0x01 | 0xD0..=0xD7) {
                    continue;
                }
                if i + 2 > bytes.len() {
                    return None;
                }
                let seg_len = u16::from_be_bytes([bytes[i], bytes[i + 1]]) as usize;
                if seg_len < 2 || i + seg_len > bytes.len() {
                    return None;
                }
                // SOF0..SOF3, SOF5..SOF7, SOF9..SOF11, SOF13..SOF15
                if matches!(
                    marker,
                    0xC0..=0xC3 | 0xC5..=0xC7 | 0xC9..=0xCB | 0xCD..=0xCF
                ) && seg_len >= 7
                {
                    let h = u16::from_be_bytes([bytes[i + 3], bytes[i + 4]]) as u32;
                    let w = u16::from_be_bytes([bytes[i + 5], bytes[i + 6]]) as u32;
                    return Some((w, h));
                }
                i += seg_len;
            }
            None
        }
        "image/webp" => {
            if bytes.len() < 30 {
                return None;
            }
            match &bytes[12..16] {
                b"VP8X" => {
                    let w = 1
                        + (bytes[24] as u32
                            | ((bytes[25] as u32) << 8)
                            | ((bytes[26] as u32) << 16));
                    let h = 1
                        + (bytes[27] as u32
                            | ((bytes[28] as u32) << 8)
                            | ((bytes[29] as u32) << 16));
                    Some((w, h))
                }
                b"VP8 " if bytes[23..26] == [0x9D, 0x01, 0x2A] => {
                    let w = (u16::from_le_bytes([bytes[26], bytes[27]]) & 0x3FFF) as u32;
                    let h = (u16::from_le_bytes([bytes[28], bytes[29]]) & 0x3FFF) as u32;
                    Some((w, h))
                }
                b"VP8L" if bytes.len() >= 25 && bytes[20] == 0x2F => {
                    let bits = u32::from_le_bytes([bytes[21], bytes[22], bytes[23], bytes[24]]);
                    let w = (bits & 0x3FFF) + 1;
                    let h = ((bits >> 14) & 0x3FFF) + 1;
                    Some((w, h))
                }
                _ => None,
            }
        }
        _ => None,
    }
}

fn base64_encode(bytes: &[u8]) -> String {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(bytes.len().div_ceil(3) * 4);
    let (chunks, remainder) = bytes.as_chunks::<3>();
    for chunk in chunks {
        let n = ((chunk[0] as u32) << 16) | ((chunk[1] as u32) << 8) | (chunk[2] as u32);
        out.push(TABLE[((n >> 18) & 63) as usize] as char);
        out.push(TABLE[((n >> 12) & 63) as usize] as char);
        out.push(TABLE[((n >> 6) & 63) as usize] as char);
        out.push(TABLE[(n & 63) as usize] as char);
    }
    match remainder {
        [a] => {
            let n = (*a as u32) << 16;
            out.push(TABLE[((n >> 18) & 63) as usize] as char);
            out.push(TABLE[((n >> 12) & 63) as usize] as char);
            out.push('=');
            out.push('=');
        }
        [a, b] => {
            let n = ((*a as u32) << 16) | ((*b as u32) << 8);
            out.push(TABLE[((n >> 18) & 63) as usize] as char);
            out.push(TABLE[((n >> 12) & 63) as usize] as char);
            out.push(TABLE[((n >> 6) & 63) as usize] as char);
            out.push('=');
        }
        _ => {}
    }
    out
}

fn execute_bash(
    input: &Value,
    req: &TurnRequest<'_>,
    layout: &Layout,
    ctx: &ToolContext<'_>,
) -> ToolOutput {
    let Some(command) = input.get("command").and_then(Value::as_str) else {
        return ToolOutput::error("error: bash tool requires string `command`".to_string());
    };
    let rem_turn = ctx.remaining_turn_secs();
    let allowed_max = if rem_turn > TURN_TIMEOUT_HEADROOM_SECS * 2 {
        rem_turn.saturating_sub(TURN_TIMEOUT_HEADROOM_SECS)
    } else {
        rem_turn
    }
    .max(1);
    let (timeout_secs, clamped_from) = match input.get("timeout_secs") {
        None | Some(Value::Null) => (DEFAULT_BASH_TIMEOUT_SECS.min(allowed_max).max(1), None),
        Some(v) => {
            let Some(requested) = v.as_i64() else {
                return ToolOutput::error(
                    "error: bash `timeout_secs` must be an integer; command was not run"
                        .to_string(),
                );
            };
            if requested < 1 {
                return ToolOutput::error(format!(
                    "error: bash `timeout_secs` must be a positive integer (>= 1), got {requested}; command was not run"
                ));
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

    // Fast-path: pure single `krill ctl <args...>` command without shell metacharacters.
    if let Some(ctl_args) = try_parse_pure_ctl_command(command) {
        let agent_addr = req
            .env
            .iter()
            .find(|(k, _)| k == "KRILL_ADDR")
            .map(|(_, v)| v.as_str());
        match dispatch_ctl(layout, &ctl_args, agent_addr) {
            Ok(CtlDispatch::InProcess(out)) => {
                let body = if out.len() > INLINE_OUTPUT_CAP_BYTES {
                    let mut spool = OutputSpool::new(layout.sessions_dir());
                    spool.write_chunk(out.as_bytes());
                    spool.render_for_model()
                } else {
                    out
                };
                return ToolOutput::text(format!("exit_code: 0\n{body}\n"));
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
                return ToolOutput::error(format!("exit_code: 1\nstderr:\nkrill: {err}\n"));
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

/// If `cmd` is a single simple `krill ctl ...` invocation with zero shell metacharacters
/// (`|`, `&`, `;`, `<`, `>`, `(`, `)`, `{`, `}`, `` ` ``, `$`, `#`, `!`, `\n`, `\r`, globs, `~`),
/// return the parsed `ctl` arguments.
pub(super) fn try_parse_pure_ctl_command(cmd: &str) -> Option<Vec<String>> {
    let trimmed = cmd.trim();
    if trimmed.is_empty() || trimmed.contains('\n') || trimmed.contains('\r') {
        return None;
    }
    let tokens = split_simple_shell_words(trimmed)?;
    if tokens.len() < 3 {
        return None;
    }
    let bin = tokens[0].as_str();
    let is_self_bin = bin == "krill"
        || std::env::current_exe()
            .ok()
            .is_some_and(|exe| Path::new(bin) == exe);
    if is_self_bin && tokens[1] == "ctl" {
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
                '$' | '`' | '!' => return None,
                '\\' => {
                    let next = chars.next()?;
                    // POSIX double-quote rules: backslash only escapes ", \, $, `, newline.
                    if matches!(next, '"' | '\\' | '$' | '`' | '\n') {
                        cur.push(next);
                    } else {
                        cur.push('\\');
                        cur.push(next);
                    }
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
                '|' | '&' | ';' | '<' | '>' | '(' | ')' | '{' | '}' | '`' | '$' | '*' | '?'
                | '[' | '~' | '#' | '!' => {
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

/// Read up to `buf.len()` bytes from `f` starting at `offset`, looping past short reads.
fn read_at_exact_up_to(f: &mut File, offset: u64, buf: &mut [u8]) -> usize {
    if f.seek(SeekFrom::Start(offset)).is_err() {
        return 0;
    }
    let mut total = 0usize;
    while total < buf.len() {
        match f.read(&mut buf[total..]) {
            Ok(0) | Err(_) => break,
            Ok(n) => total += n,
        }
    }
    total
}

/// Trim any incomplete trailing multi-byte UTF-8 sequence so head slices never end in `\u{FFFD}`.
fn snap_utf8_head(bytes: &[u8]) -> &[u8] {
    match std::str::from_utf8(bytes) {
        Ok(_) => bytes,
        Err(err) if err.error_len().is_none() => &bytes[..err.valid_up_to()],
        Err(_) => bytes,
    }
}

/// Skip up to 3 leading UTF-8 continuation bytes (`10xxxxxx`) so tail slices start cleanly.
fn snap_utf8_tail(bytes: &[u8]) -> &[u8] {
    let mut start = 0usize;
    while start < bytes.len() && start < 3 && (bytes[start] & 0xC0) == 0x80 {
        start += 1;
    }
    &bytes[start..]
}

/// Hybrid output sink: stays zero-I/O in RAM up to `INLINE_OUTPUT_CAP_BYTES`, then seamlessly
/// spools full bytes to a private `0600` file on disk up to `SPOOL_MAX_BYTES` (32 MiB) so long
/// logs never lose their real tail. Once `render_for_model` closes the sink, any lingering
/// detached-grandchild reader becomes a safe no-op and the file descriptor is released immediately.
struct OutputSpool {
    sessions_dir: PathBuf,
    in_mem: Vec<u8>,
    file: Option<File>,
    file_path: Option<PathBuf>,
    written_bytes: usize,
    total_seen_bytes: usize,
    hit_ceiling: bool,
    closed: bool,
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
            closed: false,
        }
    }

    fn write_chunk(&mut self, bytes: &[u8]) {
        if self.closed {
            return;
        }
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
            // Fallback if disk spool creation failed: keep bounded in-RAM prefix.
            let room = INLINE_OUTPUT_CAP_BYTES.saturating_sub(self.in_mem.len());
            if room > 0 {
                let take = bytes.len().min(room);
                self.in_mem.extend_from_slice(&bytes[..take]);
                self.written_bytes = self.in_mem.len();
            }
            self.hit_ceiling = true;
        }
    }

    /// Close the sink, release any open spool FD, and format captured output for the model:
    /// verbatim if ≤ inline cap, otherwise UTF-8-aligned true head + true tail from the spool file.
    fn render_for_model(&mut self) -> String {
        self.closed = true;
        let Some(mut f) = self.file.take() else {
            return String::from_utf8_lossy(&self.in_mem).into_owned();
        };
        let _ = f.flush();
        let file_len = self.written_bytes as u64;
        let head_len = (INLINE_HEAD_BYTES as u64).min(file_len) as usize;
        let mut head_bytes = vec![0u8; head_len];
        let n_head = read_at_exact_up_to(&mut f, 0, &mut head_bytes);
        head_bytes.truncate(n_head);

        let tail_len =
            (INLINE_TAIL_BYTES as u64).min(file_len.saturating_sub(head_len as u64)) as usize;
        let mut tail_bytes = vec![0u8; tail_len];
        if tail_len > 0 {
            let tail_start = file_len.saturating_sub(tail_len as u64);
            let n_tail = read_at_exact_up_to(&mut f, tail_start, &mut tail_bytes);
            tail_bytes.truncate(n_tail);
        }
        drop(f);

        let head = String::from_utf8_lossy(snap_utf8_head(&head_bytes));
        let tail = String::from_utf8_lossy(snap_utf8_tail(&tail_bytes));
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
) -> mpsc::Receiver<()> {
    let (done_tx, done_rx) = mpsc::channel();
    thread::spawn(move || {
        let mut chunk = [0u8; 8_192];
        while let Ok(n) = reader.read(&mut chunk) {
            if n == 0 {
                break;
            }
            let mut guard = spool.lock().expect("spool lock poisoned");
            if guard.closed {
                break;
            }
            guard.write_chunk(&chunk[..n]);
        }
        let _ = done_tx.send(());
    });
    done_rx
}

/// Gracefully terminate a child's process group: `SIGTERM` -> up to 250 ms grace -> `SIGKILL`.
fn terminate_process_group(child: &mut Child) -> Option<ExitStatus> {
    let pgid = child.id();
    let _ = signal_pgid(pgid, libc::SIGTERM);
    let grace_until = Instant::now() + SIGTERM_GRACE;
    while Instant::now() < grace_until {
        match child.try_wait() {
            Ok(Some(st)) => {
                // Always SIGKILL the process group so surviving grandchildren are reaped too.
                let _ = signal_pgid(pgid, libc::SIGKILL);
                return Some(st);
            }
            Ok(None) => thread::sleep(Duration::from_millis(10)),
            Err(_) => {
                let _ = signal_pgid(pgid, libc::SIGKILL);
                return None;
            }
        }
    }
    let _ = signal_pgid(pgid, libc::SIGKILL);
    let _ = child.kill();
    child.wait().ok()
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
) -> ToolOutput {
    if !workdir.is_dir() {
        return ToolOutput::error(format!(
            "exit_code: 1\nerror: working directory does not exist: {}\n",
            workdir.display()
        ));
    }

    let mut cmd = Command::new(program);
    cmd.args(args)
        .current_dir(workdir)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .process_group(0);
    if !env.iter().any(|(k, _)| k == "GIT_TERMINAL_PROMPT") {
        cmd.env("GIT_TERMINAL_PROMPT", "0");
    }
    for (k, v) in env {
        cmd.env(k, v);
    }

    let mut child = match cmd.spawn() {
        Ok(c) => c,
        Err(err) => {
            return ToolOutput::error(format!(
                "exit_code: 127\nerror spawning {}: {err}",
                program.display()
            ))
        }
    };

    let stdout_spool = Arc::new(Mutex::new(OutputSpool::new(sessions_dir.to_path_buf())));
    let stderr_spool = Arc::new(Mutex::new(OutputSpool::new(sessions_dir.to_path_buf())));
    let out_done = spawn_spool_reader(
        child.stdout.take().expect("stdout piped"),
        Arc::clone(&stdout_spool),
    );
    let err_done = spawn_spool_reader(
        child.stderr.take().expect("stderr piped"),
        Arc::clone(&stderr_spool),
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
                    break terminate_process_group(&mut child);
                }
                if Instant::now() >= deadline {
                    timed_out = true;
                    break terminate_process_group(&mut child);
                }
                thread::sleep(Duration::from_millis(poll_ms));
                poll_ms = (poll_ms * 2).min(10);
            }
            Err(_) => break None,
        }
    };

    // Wait against one shared deadline for both pipe readers so a detached background grandchild
    // holding stdout/stderr never blocks longer than `PIPE_DRAIN_GRACE` total.
    let drain_deadline = Instant::now() + PIPE_DRAIN_GRACE;
    let _ = out_done.recv_timeout(drain_deadline.saturating_duration_since(Instant::now()));
    let _ = err_done.recv_timeout(drain_deadline.saturating_duration_since(Instant::now()));

    let stdout_body = stdout_spool
        .lock()
        .expect("stdout spool lock poisoned")
        .render_for_model();
    let stderr_body = stderr_spool
        .lock()
        .expect("stderr spool lock poisoned")
        .render_for_model();

    let killed_signal = if !was_cancelled && !timed_out {
        status.and_then(|s| s.signal())
    } else {
        None
    };
    let code = if was_cancelled {
        130
    } else if timed_out {
        124
    } else if let Some(sig) = killed_signal {
        128 + sig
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
    } else if let Some(sig) = killed_signal {
        out.push_str(&format!("killed_by_signal: {sig}\n"));
    }
    if !stdout_body.is_empty() {
        out.push_str(&stdout_body);
        if !stdout_body.ends_with('\n') {
            out.push('\n');
        }
    }
    if !stderr_body.is_empty() {
        out.push_str("stderr:\n");
        out.push_str(&stderr_body);
        if !stderr_body.ends_with('\n') {
            out.push('\n');
        }
    }
    ToolOutput {
        text: out,
        image: None,
        is_error: code != 0,
    }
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
        )
        .text;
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

    #[test]
    fn separate_stdout_stderr_and_utf8_spool_boundaries_never_corrupt() {
        let dir = std::env::temp_dir().join(format!("agent-sep-err-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).expect("mkdir");
        let cancel = AtomicBool::new(false);
        let res = run_direct_program(
            shell_program(),
            &[
                "-c".into(),
                "printf 'OUT_LINE_1\\n'; printf 'ERR_LINE_1\\n' >&2; printf 'OUT_LINE_2\\n'".into(),
            ],
            &dir,
            &[],
            Duration::from_secs(10),
            None,
            &dir,
            &cancel,
        );
        assert!(!res.is_error);
        let out_idx = res.text.find("OUT_LINE_2").expect("stdout");
        let err_idx = res
            .text
            .find("stderr:\nERR_LINE_1")
            .expect("stderr section");
        assert!(
            out_idx < err_idx,
            "stdout and stderr must be cleanly separated: {}",
            res.text
        );

        // Multi-byte UTF-8 boundary snapping in OutputSpool
        let mut spool = OutputSpool::new(dir.clone());
        let unit = "🦀日本語"; // 13 bytes
        let big = unit.repeat(2_500); // > 32 KiB
        spool.write_chunk(big.as_bytes());
        let rendered = spool.render_for_model();
        assert!(
            !rendered.contains('\u{FFFD}'),
            "UTF-8 boundary snapping must prevent replacement chars"
        );
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn base64_and_image_mime_detection_match_rfc4648() {
        assert_eq!(base64_encode(b""), "");
        assert_eq!(base64_encode(b"f"), "Zg==");
        assert_eq!(base64_encode(b"fo"), "Zm8=");
        assert_eq!(base64_encode(b"foo"), "Zm9v");
        assert_eq!(base64_encode(b"foobar"), "Zm9vYmFy");
        assert_eq!(
            detect_image_mime(b"\x89PNG\r\n\x1a\nrest"),
            Some("image/png")
        );
        assert_eq!(detect_image_mime(b"\xff\xd8\xff\xe0"), Some("image/jpeg"));
        assert_eq!(detect_image_mime(b"GIF89a..."), Some("image/gif"));
        assert_eq!(
            detect_image_mime(b"RIFF\x00\x00\x00\x00WEBP"),
            Some("image/webp")
        );
        assert_eq!(detect_image_mime(b"not an image"), None);
    }

    #[test]
    fn split_simple_shell_words_respects_posix_double_quotes_and_rejects_shell_syntax() {
        // Inside double quotes, `\n` is literal backslash + n (not `n`)
        assert_eq!(
            split_simple_shell_words(r#"krill ctl wake 5 "line1\nline2""#),
            Some(vec![
                "krill".into(),
                "ctl".into(),
                "wake".into(),
                "5".into(),
                r"line1\nline2".into(),
            ])
        );
        // Inside double quotes, `\"` and `\\` unescape cleanly
        assert_eq!(
            split_simple_shell_words(r#"krill ctl wake 5 "a\"b\\c""#),
            Some(vec![
                "krill".into(),
                "ctl".into(),
                "wake".into(),
                "5".into(),
                r#"a"b\c"#.into(),
            ])
        );
        // Unquoted shell syntax must be rejected so bash executes it properly
        for bad in [
            "krill ctl status # comment",
            "krill ctl wake {1,2} hi",
            "krill ctl wake 5 !foo",
        ] {
            assert!(
                try_parse_pure_ctl_command(bad).is_none(),
                "must reject {bad:?}"
            );
        }
    }
}
