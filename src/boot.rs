//! Layer 0 immutable watchdog and atomic release promotion with automatic rollback.
//!
//! `agent boot` supervises `bin/current kernel`. If a newly promoted binary crashes
//! before signaling `run/ready` (or within the startup stability window), Layer 0
//! atomically reverts `bin/current` to `bin/previous`, writes the crash report into
//! `state/inbox/`, and respawns the last known-good kernel.

use crate::error::{Error, Result};
use crate::kernel::EXIT_RELOAD;
use crate::protocol::{Address, Event, EventKind};
use crate::store::{
    create_private_dirs, next_id, now_ms, replace_symlink_atomic, write_json_atomic, InboxSpool,
    Layout, PromoteMeta,
};
use serde_json::Value;
use std::fs;
use std::io::{self, Read, Write};
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

const DEFAULT_READY_TIMEOUT_SECS: u64 = 15;
const DEFAULT_MIN_UPTIME_SECS: u64 = 3;
const MAX_BACKOFF_SECS: u64 = 30;
const STDERR_RING_CAP: usize = 8_192;

/// Configuration for [`run_bootloader`].
#[derive(Debug, Clone)]
pub struct BootConfig {
    /// Agent root layout.
    pub layout: Layout,
    /// Maximum time to wait for `run/ready` matching the spawned child PID.
    pub ready_timeout: Duration,
    /// Minimum healthy uptime after `READY`; crashes sooner trigger automatic rollback.
    pub min_uptime: Duration,
    /// Extra arguments passed to `<current> kernel` (e.g. `["--mock"]`).
    pub kernel_args: Vec<String>,
}

impl BootConfig {
    /// Load [`BootConfig`] from `layout` and optional boot timeout environment overrides.
    #[must_use]
    pub fn from_env(layout: Layout, kernel_args: Vec<String>) -> Self {
        let ready_secs = std::env::var("AGENT_BOOT_READY_TIMEOUT_SECS")
            .ok()
            .and_then(|v| v.parse::<u64>().ok())
            .filter(|v| *v > 0)
            .unwrap_or(DEFAULT_READY_TIMEOUT_SECS);
        let min_uptime_secs = std::env::var("AGENT_BOOT_MIN_UPTIME_SECS")
            .ok()
            .and_then(|v| v.parse::<u64>().ok())
            .unwrap_or(DEFAULT_MIN_UPTIME_SECS);
        Self {
            layout,
            ready_timeout: Duration::from_secs(ready_secs),
            min_uptime: Duration::from_secs(min_uptime_secs),
            kernel_args,
        }
    }
}

/// Result of staging and activating a new binary via [`promote_binary`].
#[derive(Debug, Clone)]
pub struct PromoteOutcome {
    /// Immutable path inside `bin/releases/` where the binary was staged.
    pub release_path: PathBuf,
    /// Previous binary target recorded in `bin/previous`, if any.
    pub previous_target: Option<PathBuf>,
}

/// Stage `source_binary` into `bin/releases/`, save the current target as `bin/previous`,
/// atomically flip `bin/current`, and optionally enqueue a post-reload continuation note.
///
/// # Errors
///
/// Returns an error if `source_binary` is missing, not an executable regular file, or
/// if staging/symlink updates fail.
pub fn promote_binary(
    layout: &Layout,
    source_binary: &Path,
    notify_addr: Address,
    continuation_note: Option<&str>,
) -> Result<PromoteOutcome> {
    layout.ensure_dirs()?;
    let meta = fs::metadata(source_binary).map_err(|err| {
        Error::io(
            format!("inspecting candidate binary {}", source_binary.display()),
            err,
        )
    })?;
    if !meta.is_file() {
        return Err(Error::invalid_input(format!(
            "candidate binary must be a regular file: {}",
            source_binary.display()
        )));
    }
    if meta.permissions().mode() & 0o111 == 0 {
        return Err(Error::invalid_input(format!(
            "candidate binary is not executable: {}",
            source_binary.display()
        )));
    }

    let ts = now_ms();
    let release_name = format!("agent-{ts}-{}", std::process::id());
    let release_path = layout.releases_dir().join(&release_name);
    let tmp_path = layout.releases_dir().join(format!(".{release_name}.tmp"));

    create_private_dirs(&layout.releases_dir())?;
    fs::copy(source_binary, &tmp_path).map_err(|err| {
        Error::io(
            format!(
                "copying {} to {}",
                source_binary.display(),
                tmp_path.display()
            ),
            err,
        )
    })?;
    fs::set_permissions(&tmp_path, fs::Permissions::from_mode(0o700))
        .map_err(|err| Error::io("chmod staged binary", err))?;
    if let Ok(file) = fs::File::open(&tmp_path) {
        let _ = file.sync_all();
    }
    fs::rename(&tmp_path, &release_path)
        .map_err(|err| Error::io("installing release binary", err))?;

    let current_link = layout.current_bin();
    let previous_target = resolve_link_or_file(&current_link);
    if let Some(ref prev) = previous_target {
        replace_symlink_atomic(&layout.previous_bin(), prev)?;
    }
    replace_symlink_atomic(&current_link, &release_path)?;

    write_json_atomic(
        &layout.promote_meta_path(),
        &PromoteMeta {
            notify_addr: notify_addr.clone(),
            release_path: release_path.display().to_string(),
            promoted_ms: ts,
        },
    )?;

    if let Some(note) = continuation_note.map(str::trim).filter(|n| !n.is_empty()) {
        let spool = InboxSpool::new(layout.inbox_dir());
        let event = Event {
            id: next_id("promote"),
            addr: notify_addr,
            kind: EventKind::Signal,
            sender: "promote".into(),
            text: format!(
                "Post-reload continuation (release {}):\n{note}",
                release_path.display()
            ),
            ts_ms: now_ms(),
            from_bot: false,
            ambient: false,
            addressed_to_other: false,
        };
        spool.push(&event)?;
    }

    Ok(PromoteOutcome {
        release_path,
        previous_target,
    })
}

/// Supervise `bin/current kernel` with automatic rollback to `bin/previous` on bad boots.
///
/// # Errors
///
/// Returns an error if directories cannot be initialized or no bootable binary exists.
pub fn run_bootloader(config: BootConfig, stop: Arc<AtomicBool>) -> Result<()> {
    config.layout.ensure_dirs()?;
    ensure_initial_current(&config.layout)?;

    let mut backoff_secs: u64 = 1;
    while !stop.load(Ordering::Relaxed) {
        let active_bin = resolve_link_or_file(&config.layout.current_bin())
            .ok_or_else(|| Error::boot("bin/current is missing and could not be resolved"))?;
        let _ = fs::remove_file(config.layout.ready_path());

        let (mut child, stderr_buf) = match spawn_kernel_child(&active_bin, &config) {
            Ok(pair) => pair,
            Err(err) => {
                eprintln!("boot: failed to spawn {}: {err}", active_bin.display());
                if attempt_rollback(
                    &config.layout,
                    &active_bin,
                    &format!("spawn failed: {err}"),
                    "",
                ) {
                    backoff_secs = 1;
                    continue;
                }
                sleep_interruptible(Duration::from_secs(backoff_secs), &stop);
                backoff_secs = (backoff_secs * 2).min(MAX_BACKOFF_SECS);
                continue;
            }
        };

        let child_pid = child.id();
        match wait_for_ready(
            &mut child,
            child_pid,
            &config.layout.ready_path(),
            config.ready_timeout,
            &stop,
        ) {
            ReadyOutcome::Stopped => {
                terminate_child(&mut child);
                break;
            }
            ReadyOutcome::Failed(reason) => {
                terminate_child(&mut child);
                let stderr = snapshot_ring(&stderr_buf);
                eprintln!("boot: {} failed startup ({reason})", active_bin.display());
                if attempt_rollback(&config.layout, &active_bin, &reason, &stderr) {
                    backoff_secs = 1;
                    continue;
                }
                sleep_interruptible(Duration::from_secs(backoff_secs), &stop);
                backoff_secs = (backoff_secs * 2).min(MAX_BACKOFF_SECS);
            }
            ReadyOutcome::Ready(ready_at) => {
                backoff_secs = 1;
                let status = wait_until_exit(&mut child, &stop);
                if stop.load(Ordering::Relaxed) {
                    terminate_child(&mut child);
                    break;
                }
                let Some(status) = status else {
                    break;
                };
                if status.code() == Some(EXIT_RELOAD) {
                    eprintln!("boot: kernel requested graceful reload; respawning bin/current");
                    continue;
                }
                let uptime = ready_at.elapsed();
                let stderr = snapshot_ring(&stderr_buf);
                if !status.success() && uptime < config.min_uptime {
                    let reason = format!(
                        "exited {status} only {}ms after ready (< {}ms)",
                        uptime.as_millis(),
                        config.min_uptime.as_millis()
                    );
                    eprintln!("boot: early crash ({reason})");
                    if attempt_rollback(&config.layout, &active_bin, &reason, &stderr) {
                        continue;
                    }
                } else {
                    eprintln!(
                        "boot: kernel exited with {status} after {}s",
                        uptime.as_secs()
                    );
                }
                sleep_interruptible(Duration::from_secs(backoff_secs), &stop);
                backoff_secs = (backoff_secs * 2).min(MAX_BACKOFF_SECS);
            }
        }
    }
    Ok(())
}

enum ReadyOutcome {
    Ready(Instant),
    Failed(String),
    Stopped,
}

fn ensure_initial_current(layout: &Layout) -> Result<()> {
    if layout.current_bin().exists() || fs::symlink_metadata(layout.current_bin()).is_ok() {
        return Ok(());
    }
    let self_exe = std::env::current_exe()
        .map_err(|err| Error::io("locating current executable for initial boot", err))?;
    replace_symlink_atomic(&layout.current_bin(), &self_exe)
}

fn resolve_link_or_file(path: &Path) -> Option<PathBuf> {
    if let Ok(target) = fs::read_link(path) {
        return Some(if target.is_absolute() {
            target
        } else {
            path.parent().unwrap_or_else(|| Path::new(".")).join(target)
        });
    }
    path.exists().then(|| path.to_path_buf())
}

fn spawn_kernel_child(bin: &Path, config: &BootConfig) -> Result<(Child, Arc<Mutex<Vec<u8>>>)> {
    let mut cmd = Command::new(bin);
    cmd.arg("kernel")
        .args(&config.kernel_args)
        .env("AGENT_ROOT", config.layout.root())
        .stdin(Stdio::null())
        .stderr(Stdio::piped());
    let mut child = cmd
        .spawn()
        .map_err(|err| Error::boot(format!("exec {}: {err}", bin.display())))?;

    let ring = Arc::new(Mutex::new(Vec::new()));
    if let Some(mut stderr) = child.stderr.take() {
        let ring = Arc::clone(&ring);
        thread::spawn(move || {
            let mut buf = [0u8; 4096];
            let mut out = io::stderr();
            loop {
                match stderr.read(&mut buf) {
                    Ok(0) | Err(_) => break,
                    Ok(n) => {
                        let _ = out.write_all(&buf[..n]);
                        let mut guard = ring.lock().expect("stderr ring lock poisoned");
                        guard.extend_from_slice(&buf[..n]);
                        if guard.len() > STDERR_RING_CAP {
                            let excess = guard.len() - STDERR_RING_CAP;
                            guard.drain(..excess);
                        }
                    }
                }
            }
        });
    }
    Ok((child, ring))
}

fn wait_for_ready(
    child: &mut Child,
    pid: u32,
    ready_path: &Path,
    timeout: Duration,
    stop: &AtomicBool,
) -> ReadyOutcome {
    let deadline = Instant::now() + timeout;
    loop {
        if stop.load(Ordering::Relaxed) {
            return ReadyOutcome::Stopped;
        }
        if ready_matches_pid(ready_path, pid) {
            return ReadyOutcome::Ready(Instant::now());
        }
        match child.try_wait() {
            Ok(Some(status)) => {
                return ReadyOutcome::Failed(format!("exited before READY with {status}"));
            }
            Ok(None) => {}
            Err(err) => return ReadyOutcome::Failed(format!("wait error: {err}")),
        }
        if Instant::now() >= deadline {
            return ReadyOutcome::Failed(format!(
                "did not write run/ready within {}s",
                timeout.as_secs()
            ));
        }
        thread::sleep(Duration::from_millis(50));
    }
}

fn ready_matches_pid(ready_path: &Path, expected_pid: u32) -> bool {
    let Ok(raw) = fs::read_to_string(ready_path) else {
        return false;
    };
    let Ok(val) = serde_json::from_str::<Value>(&raw) else {
        return false;
    };
    val.get("pid").and_then(Value::as_u64) == Some(u64::from(expected_pid))
}

fn wait_until_exit(child: &mut Child, stop: &AtomicBool) -> Option<ExitStatus> {
    loop {
        if stop.load(Ordering::Relaxed) {
            return None;
        }
        match child.try_wait() {
            Ok(Some(status)) => return Some(status),
            Ok(None) => thread::sleep(Duration::from_millis(100)),
            Err(_) => return None,
        }
    }
}

fn terminate_child(child: &mut Child) {
    if child.try_wait().ok().flatten().is_some() {
        return;
    }
    let _ = child.kill();
    let _ = child.wait();
}

fn snapshot_ring(ring: &Arc<Mutex<Vec<u8>>>) -> String {
    String::from_utf8_lossy(&ring.lock().expect("stderr ring lock poisoned")).into_owned()
}

fn attempt_rollback(layout: &Layout, failed_bin: &Path, reason: &str, stderr: &str) -> bool {
    let Some(prev_target) = resolve_link_or_file(&layout.previous_bin()) else {
        return false;
    };
    if prev_target == failed_bin || !prev_target.exists() {
        return false;
    }
    if let Err(err) = replace_symlink_atomic(&layout.current_bin(), &prev_target) {
        eprintln!("boot: rollback symlink swap failed: {err}");
        return false;
    }
    let notify_addr = fs::read_to_string(layout.promote_meta_path())
        .ok()
        .and_then(|s| serde_json::from_str::<PromoteMeta>(&s).ok())
        .map(|m| m.notify_addr)
        .unwrap_or_else(|| Address::system("boot"));

    let tail: String = {
        let trimmed = stderr.trim();
        let count = trimmed.chars().count();
        if count <= 3500 {
            trimmed.to_string()
        } else {
            trimmed.chars().skip(count - 3500).collect()
        }
    };
    let report = format!(
        "Layer 0 rollback triggered.\nFailed binary: {}\nRestored binary: {}\nReason: {reason}\nStderr:\n{}",
        failed_bin.display(),
        prev_target.display(),
        if tail.is_empty() { "(no stderr captured)" } else { &tail },
    );
    let event = Event {
        id: next_id("rollback"),
        addr: notify_addr,
        kind: EventKind::Signal,
        sender: "boot".into(),
        text: report,
        ts_ms: now_ms(),
        from_bot: false,
        ambient: false,
        addressed_to_other: false,
    };
    if let Err(err) = InboxSpool::new(layout.inbox_dir()).push(&event) {
        eprintln!("boot: failed to spool rollback crash report: {err}");
    }
    eprintln!(
        "boot: rolled back bin/current from {} to {}",
        failed_bin.display(),
        prev_target.display()
    );
    true
}

fn sleep_interruptible(duration: Duration, stop: &AtomicBool) {
    let deadline = Instant::now() + duration;
    while Instant::now() < deadline && !stop.load(Ordering::Relaxed) {
        let slice =
            Duration::from_millis(100).min(deadline.saturating_duration_since(Instant::now()));
        thread::sleep(slice);
    }
}
