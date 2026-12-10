//! Layer 0 immutable watchdog, daemon supervisor, and atomic release promotion with auto-rollback.
//!
//! `krill boot` supervises BOTH `bin/current kernel` (with automatic rollback to `bin/previous`
//! if a promoted binary crashes or hangs before `run/ready`) AND any configured plugin daemons
//! (`daemons.json` / `KRILL_DAEMONS`, hot-restartable via `krill ctl restart <name|all>`).

mod daemons;

use self::daemons::DaemonSupervisor;
use crate::error::{Error, Result};
use crate::kernel::EXIT_RELOAD;
use crate::store::{
    create_private_dirs, next_id, now_ms, replace_symlink_atomic, write_json_atomic, Address,
    Event, EventKind, InboxSpool, Layout, PromoteMeta,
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
    /// Instance layout.
    pub layout: Layout,
    /// Maximum wait for `run/ready` matching child PID.
    pub ready_timeout: Duration,
    /// Minimum healthy uptime after `READY` before crashes stop triggering rollback.
    pub min_uptime: Duration,
    /// Extra arguments forwarded to `<current> kernel` (e.g. `["--mock"]`).
    pub kernel_args: Vec<String>,
}

impl BootConfig {
    /// Load bootloader settings from environment variables.
    #[must_use]
    pub fn from_env(layout: Layout, kernel_args: Vec<String>) -> Self {
        let ready_secs = std::env::var("KRILL_BOOT_READY_TIMEOUT_SECS")
            .ok()
            .and_then(|v| v.parse::<u64>().ok())
            .filter(|v| *v > 0)
            .unwrap_or(DEFAULT_READY_TIMEOUT_SECS);
        let min_uptime_secs = std::env::var("KRILL_BOOT_MIN_UPTIME_SECS")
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

/// Outcome of staging and activating a new binary via [`promote_binary`].
#[derive(Debug, Clone)]
pub struct PromoteOutcome {
    /// Immutable path inside `bin/releases/`.
    pub release_path: PathBuf,
    /// Previous target saved at `bin/previous`, if any.
    pub previous_target: Option<PathBuf>,
}

/// Stage `source_binary` in `bin/releases/`, save `bin/previous`, atomically flip
/// `bin/current`, and optionally drop a continuation note into `state/inbox/`.
///
/// # Errors
///
/// Returns an error if `source_binary` is missing/non-executable or filesystem ops fail.
pub fn promote_binary(
    layout: &Layout,
    source_binary: &Path,
    notify_addr: Address,
    continuation_note: Option<&str>,
) -> Result<PromoteOutcome> {
    layout.ensure_dirs()?;
    let meta = fs::metadata(source_binary)
        .map_err(|err| Error::io(format!("inspecting {}", source_binary.display()), err))?;
    if !meta.is_file() || (meta.permissions().mode() & 0o111 == 0) {
        return Err(Error::msg(format!(
            "candidate binary must be an executable regular file: {}",
            source_binary.display()
        )));
    }

    let ts = now_ms();
    let release_name = format!("krill-{ts}-{}", std::process::id());
    let release_path = layout.releases_dir().join(&release_name);
    let tmp_path = layout.releases_dir().join(format!(".{release_name}.tmp"));

    create_private_dirs(&layout.releases_dir())?;
    fs::copy(source_binary, &tmp_path)
        .map_err(|err| Error::io(format!("copying candidate to {}", tmp_path.display()), err))?;
    fs::set_permissions(&tmp_path, fs::Permissions::from_mode(0o700))
        .map_err(|err| Error::io("chmod release binary", err))?;
    if let Ok(file) = fs::File::open(&tmp_path) {
        let _ = file.sync_all();
    }
    fs::rename(&tmp_path, &release_path)
        .map_err(|err| Error::io("installing release binary", err))?;

    let previous_target = resolve_link_or_file(&layout.current_bin());
    if let Some(ref prev) = previous_target {
        replace_symlink_atomic(&layout.previous_bin(), prev)?;
    }
    replace_symlink_atomic(&layout.current_bin(), &release_path)?;

    write_json_atomic(
        &layout.promote_meta_path(),
        &PromoteMeta {
            notify_addr: notify_addr.clone(),
            release_path: release_path.display().to_string(),
            promoted_ms: ts,
        },
    )?;

    if let Some(note) = continuation_note.map(str::trim).filter(|n| !n.is_empty()) {
        InboxSpool::new(layout.inbox_dir()).push(&Event {
            id: next_id("promote"),
            addr: notify_addr,
            kind: EventKind::Signal,
            sender: "promote".into(),
            trust: None,
            text: format!(
                "Post-reload continuation (release {}):\n{note}",
                release_path.display()
            ),
            ts_ms: now_ms(),
            from_bot: false,
            ambient: false,
            addressed_to_other: false,
        })?;
    }

    Ok(PromoteOutcome {
        release_path,
        previous_target,
    })
}

/// Supervise `bin/current kernel` (with automatic rollback) alongside any configured daemons.
///
/// # Errors
///
/// Returns an error if directories cannot be initialized or no bootable binary exists.
pub fn run_bootloader(config: BootConfig, stop: Arc<AtomicBool>) -> Result<()> {
    config.layout.ensure_dirs()?;
    if !config.layout.current_bin().exists()
        && fs::symlink_metadata(config.layout.current_bin()).is_err()
    {
        let exe =
            std::env::current_exe().map_err(|err| Error::io("locating current executable", err))?;
        replace_symlink_atomic(&config.layout.current_bin(), &exe)?;
    }

    // Supervise declared plugin daemons across kernel reloads and shut them down cleanly on Drop.
    let _daemons = DaemonSupervisor::spawn(config.layout.clone(), Arc::clone(&stop));

    let mut backoff_secs: u64 = 1;
    while !stop.load(Ordering::Relaxed) {
        let active_bin = resolve_link_or_file(&config.layout.current_bin())
            .ok_or_else(|| Error::msg("bin/current is missing"))?;
        let _ = fs::remove_file(config.layout.ready_path());

        let (mut child, stderr_ring) = match spawn_kernel_child(&active_bin, &config) {
            Ok(pair) => pair,
            Err(err) => {
                eprintln!("boot: spawn failed for {}: {err}", active_bin.display());
                if attempt_rollback(&config.layout, &active_bin, &err.to_string(), "") {
                    backoff_secs = 1;
                    continue;
                }
                sleep_interruptible(Duration::from_secs(backoff_secs), &stop);
                backoff_secs = (backoff_secs * 2).min(MAX_BACKOFF_SECS);
                continue;
            }
        };

        let pid = child.id();
        match wait_for_ready(
            &mut child,
            pid,
            &config.layout.ready_path(),
            config.ready_timeout,
            &stop,
        ) {
            ReadyOutcome::Stopped => {
                terminate_graceful(&mut child);
                break;
            }
            ReadyOutcome::Failed(reason) => {
                terminate_immediate(&mut child);
                let stderr = snapshot_ring(&stderr_ring);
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
                let Some(status) = wait_until_exit(&mut child, &stop) else {
                    terminate_graceful(&mut child);
                    break;
                };
                if status.code() == Some(EXIT_RELOAD) {
                    eprintln!("boot: graceful reload requested; respawning bin/current");
                    continue;
                }
                let uptime = ready_at.elapsed();
                if !status.success() && uptime < config.min_uptime {
                    let stderr = snapshot_ring(&stderr_ring);
                    let reason = format!(
                        "exited {status} {}ms after READY (< {}ms)",
                        uptime.as_millis(),
                        config.min_uptime.as_millis()
                    );
                    eprintln!("boot: early crash ({reason})");
                    if attempt_rollback(&config.layout, &active_bin, &reason, &stderr) {
                        continue;
                    }
                } else {
                    eprintln!("boot: kernel exited {status} after {}s", uptime.as_secs());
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
    let mut child = Command::new(bin)
        .arg("kernel")
        .args(&config.kernel_args)
        .env("KRILL_ROOT", config.layout.root())
        .stdin(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|err| Error::msg(format!("exec {}: {err}", bin.display())))?;

    let ring = Arc::new(Mutex::new(Vec::new()));
    if let Some(mut stderr) = child.stderr.take() {
        let ring = Arc::clone(&ring);
        thread::spawn(move || {
            let mut buf = [0u8; 4_096];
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
                return ReadyOutcome::Failed(format!("exited before READY: {status}"))
            }
            Ok(None) => {}
            Err(err) => return ReadyOutcome::Failed(format!("wait error: {err}")),
        }
        if Instant::now() >= deadline {
            return ReadyOutcome::Failed(format!("missed run/ready within {}s", timeout.as_secs()));
        }
        thread::sleep(Duration::from_millis(40));
    }
}

fn ready_matches_pid(ready_path: &Path, expected_pid: u32) -> bool {
    fs::read_to_string(ready_path)
        .ok()
        .and_then(|s| serde_json::from_str::<Value>(&s).ok())
        .and_then(|v| v.get("pid").and_then(Value::as_u64))
        == Some(u64::from(expected_pid))
}

fn wait_until_exit(child: &mut Child, stop: &AtomicBool) -> Option<ExitStatus> {
    while !stop.load(Ordering::Relaxed) {
        match child.try_wait() {
            Ok(Some(status)) => return Some(status),
            Ok(None) => thread::sleep(Duration::from_millis(80)),
            Err(_) => return None,
        }
    }
    None
}

fn terminate_graceful(child: &mut Child) {
    if child.try_wait().ok().flatten().is_some() {
        return;
    }
    let pid = child.id().to_string();
    let _ = Command::new("kill")
        .args(["-TERM", &pid])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status();
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline {
        if child.try_wait().ok().flatten().is_some() {
            return;
        }
        thread::sleep(Duration::from_millis(50));
    }
    terminate_immediate(child);
}

fn terminate_immediate(child: &mut Child) {
    if child.try_wait().ok().flatten().is_none() {
        let _ = child.kill();
        let _ = child.wait();
    }
}

fn snapshot_ring(ring: &Arc<Mutex<Vec<u8>>>) -> String {
    String::from_utf8_lossy(&ring.lock().expect("stderr ring lock poisoned")).into_owned()
}

fn attempt_rollback(layout: &Layout, failed_bin: &Path, reason: &str, stderr: &str) -> bool {
    let Some(prev) = resolve_link_or_file(&layout.previous_bin()) else {
        return false;
    };
    if prev == failed_bin || !prev.exists() {
        return false;
    }
    if let Err(err) = replace_symlink_atomic(&layout.current_bin(), &prev) {
        eprintln!("boot: rollback swap failed: {err}");
        return false;
    }
    let notify_addr = fs::read_to_string(layout.promote_meta_path())
        .ok()
        .and_then(|s| serde_json::from_str::<PromoteMeta>(&s).ok())
        .map(|m| m.notify_addr)
        .unwrap_or_else(|| Address::system("boot"));

    let tail: String = {
        let trimmed = stderr.trim();
        let n = trimmed.chars().count();
        if n <= 3_500 {
            trimmed.to_string()
        } else {
            trimmed.chars().skip(n - 3_500).collect()
        }
    };
    let report = format!(
        "Layer 0 rollback triggered.\nFailed binary: {}\nRestored binary: {}\nReason: {reason}\nStderr:\n{}",
        failed_bin.display(),
        prev.display(),
        if tail.is_empty() { "(no stderr captured)" } else { &tail },
    );
    if let Err(err) = InboxSpool::new(layout.inbox_dir()).push(&Event {
        id: next_id("rollback"),
        addr: notify_addr,
        kind: EventKind::Signal,
        sender: "boot".into(),
        trust: None,
        text: report,
        ts_ms: now_ms(),
        from_bot: false,
        ambient: false,
        addressed_to_other: false,
    }) {
        eprintln!("boot: failed to spool rollback report: {err}");
    }
    eprintln!(
        "boot: rolled back {} -> {}",
        failed_bin.display(),
        prev.display()
    );
    true
}

fn sleep_interruptible(duration: Duration, stop: &AtomicBool) {
    let deadline = Instant::now() + duration;
    while Instant::now() < deadline && !stop.load(Ordering::Relaxed) {
        thread::sleep(
            Duration::from_millis(80).min(deadline.saturating_duration_since(Instant::now())),
        );
    }
}
