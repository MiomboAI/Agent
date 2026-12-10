//! Layer 0 immutable watchdog, daemon supervisor, and atomic release promotion with auto-rollback.
//!
//! `krill boot` supervises BOTH `bin/current kernel` (with automatic rollback to `bin/previous`
//! if a promoted binary crashes or hangs before `run/ready` or `min_uptime`) AND any configured
//! plugin daemons (`daemons.json` / `KRILL_DAEMONS`, hot-restartable via `krill ctl restart <name|all>`).

mod daemons;

use self::daemons::DaemonSupervisor;
use crate::error::{Error, Result};
use crate::kernel::EXIT_RELOAD;
use crate::store::{
    build_fresh_child_env, create_private_dirs, next_id, next_seq, now_ms, parse_env_file,
    replace_symlink_atomic, signal_pid, write_json_atomic, Address, Event, InboxSpool, Layout,
    PromoteMeta,
};
use serde_json::Value;
use std::collections::BTreeSet;
use std::fs::{self, OpenOptions};
use std::io::{self, Read, Write};
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

const DEFAULT_READY_TIMEOUT_SECS: u64 = 15;
const DEFAULT_MIN_UPTIME_SECS: u64 = 3;
const DEFAULT_SHUTDOWN_GRACE_SECS: u64 = 65;
const MAX_BACKOFF_SECS: u64 = 30;
const STDERR_RING_CAP: usize = 8_192;
const STDERR_JOIN_GRACE: Duration = Duration::from_millis(300);

/// Configuration for [`run_bootloader`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BootConfig {
    /// Instance layout.
    pub layout: Layout,
    /// Maximum wait for `run/ready` matching child PID.
    pub ready_timeout: Duration,
    /// Minimum healthy uptime after `READY` before crashes stop triggering rollback.
    pub min_uptime: Duration,
    /// Extra arguments forwarded to `<current> kernel` (e.g. `["--mock"]`).
    pub kernel_args: Vec<String>,
    /// Keys loaded from `.env` at bootloader startup (stripped from inherited env before
    /// re-applying `.env` on every child spawn so edits & deletions take effect live).
    pub initial_env_keys: BTreeSet<String>,
}

impl BootConfig {
    /// Load bootloader settings from environment variables and `.env` without mutating global env.
    #[must_use]
    pub fn from_env(layout: Layout, kernel_args: Vec<String>) -> Self {
        let dotenv = parse_env_file(&layout.env_path());
        let env_or = |k: &str| {
            std::env::var(k)
                .ok()
                .filter(|v| !v.trim().is_empty())
                .or_else(|| dotenv.get(k).filter(|v| !v.trim().is_empty()).cloned())
        };
        let ready_secs = env_or("KRILL_BOOT_READY_TIMEOUT_SECS")
            .and_then(|v| v.parse::<u64>().ok())
            .filter(|v| *v > 0)
            .unwrap_or(DEFAULT_READY_TIMEOUT_SECS);
        let min_uptime_secs = env_or("KRILL_BOOT_MIN_UPTIME_SECS")
            .and_then(|v| v.parse::<u64>().ok())
            .unwrap_or(DEFAULT_MIN_UPTIME_SECS);
        Self {
            layout,
            ready_timeout: Duration::from_secs(ready_secs),
            min_uptime: Duration::from_secs(min_uptime_secs),
            kernel_args,
            initial_env_keys: dotenv.into_keys().collect(),
        }
    }
}

/// Outcome of staging and activating a new binary via [`promote_binary`].
#[derive(Debug, Clone, PartialEq, Eq)]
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
        return Err(Error::invalid_input(format!(
            "candidate binary must be an executable regular file: {}",
            source_binary.display()
        )));
    }

    let ts = now_ms();
    let release_name = format!("krill-{ts}-{}-{}", std::process::id(), next_seq());
    let release_path = layout.releases_dir().join(&release_name);
    let tmp_path = layout.releases_dir().join(format!(".{release_name}.tmp"));

    create_private_dirs(&layout.releases_dir())?;
    let copy_res = (|| -> io::Result<()> {
        let mut src = fs::File::open(source_binary)?;
        let mut dst = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o700)
            .open(&tmp_path)?;
        io::copy(&mut src, &mut dst)?;
        dst.set_permissions(fs::Permissions::from_mode(0o700))?;
        dst.sync_all()?;
        drop(dst);
        fs::rename(&tmp_path, &release_path)?;
        Ok(())
    })();
    if let Err(err) = copy_res {
        let _ = fs::remove_file(&tmp_path);
        return Err(Error::io(
            format!("staging release binary {}", release_path.display()),
            err,
        ));
    }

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
            pending_verify: true,
        },
    )?;

    if let Some(note) = continuation_note.map(str::trim).filter(|n| !n.is_empty()) {
        InboxSpool::new(layout.inbox_dir()).push(&Event::signal(
            next_id("promote"),
            notify_addr,
            "promote",
            format!(
                "Post-reload continuation (release {}):\n{note}",
                release_path.display()
            ),
            now_ms(),
        ))?;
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

    // Daemons run on a dedicated stop flag and remain alive while the kernel drains on shutdown,
    // shutting down cleanly only after the kernel loop exits and `daemons` is dropped.
    let daemons = DaemonSupervisor::spawn(config.layout.clone(), config.initial_env_keys.clone());
    let dotenv = parse_env_file(&config.layout.env_path());
    let shutdown_grace = std::env::var("KRILL_BOOT_SHUTDOWN_GRACE_SECS")
        .ok()
        .filter(|v| !v.trim().is_empty())
        .or_else(|| dotenv.get("KRILL_BOOT_SHUTDOWN_GRACE_SECS").cloned())
        .and_then(|v| v.parse::<u64>().ok())
        .filter(|&v| v > 0)
        .map(Duration::from_secs)
        .unwrap_or(Duration::from_secs(DEFAULT_SHUTDOWN_GRACE_SECS));

    let mut backoff_secs: u64 = 1;
    while !stop.load(Ordering::Relaxed) {
        let Some(active_bin) = resolve_link_or_file(&config.layout.current_bin()) else {
            if attempt_rollback(
                &config.layout,
                &config.layout.current_bin(),
                "bin/current missing",
                "",
            ) {
                backoff_secs = 1;
                continue;
            }
            return Err(Error::msg("bin/current is missing"));
        };
        let _ = fs::remove_file(config.layout.ready_path());

        let spawned = match spawn_kernel_child(&active_bin, &config) {
            Ok(s) => s,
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
        let mut child = spawned.child;
        let stderr_ring = spawned.stderr_ring;
        let stderr_handle = spawned.stderr_handle;

        let pid = child.id();
        match wait_for_ready(
            &mut child,
            pid,
            &config.layout.ready_path(),
            config.ready_timeout,
            &stop,
        ) {
            ReadyOutcome::Stopped => {
                terminate_graceful(&mut child, shutdown_grace);
                break;
            }
            ReadyOutcome::Failed(reason) => {
                terminate_immediate(&mut child);
                join_stderr_grace(stderr_handle, STDERR_JOIN_GRACE);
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
                let Some(status) = wait_until_exit(
                    &mut child,
                    &stop,
                    ready_at,
                    config.min_uptime,
                    &config.layout,
                    &active_bin,
                ) else {
                    terminate_graceful(&mut child, shutdown_grace);
                    break;
                };
                if status.code() == Some(EXIT_RELOAD) {
                    eprintln!("boot: graceful reload requested; respawning bin/current");
                    continue;
                }
                let uptime = ready_at.elapsed();
                if !status.success() && uptime < config.min_uptime {
                    join_stderr_grace(stderr_handle, STDERR_JOIN_GRACE);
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
    // Kernel is now stopped and drained; stop supervised daemons cleanly.
    drop(daemons);
    Ok(())
}

enum ReadyOutcome {
    Ready(Instant),
    Failed(String),
    Stopped,
}

pub(super) fn resolve_link_or_file(path: &Path) -> Option<PathBuf> {
    if let Ok(target) = fs::read_link(path) {
        let resolved = if target.is_absolute() {
            target
        } else {
            path.parent().unwrap_or_else(|| Path::new(".")).join(target)
        };
        return resolved.exists().then_some(resolved);
    }
    path.exists().then(|| path.to_path_buf())
}

struct SpawnedKernel {
    child: Child,
    stderr_ring: Arc<Mutex<Vec<u8>>>,
    stderr_handle: Option<JoinHandle<()>>,
}

fn spawn_kernel_child(bin: &Path, config: &BootConfig) -> Result<SpawnedKernel> {
    let child_env = build_fresh_child_env(
        config.layout.root(),
        &config.layout.env_path(),
        &config.initial_env_keys,
    );
    let mut child = Command::new(bin)
        .arg("kernel")
        .args(&config.kernel_args)
        .env_clear()
        .envs(child_env)
        .stdin(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|err| Error::msg(format!("exec {}: {err}", bin.display())))?;

    let ring = Arc::new(Mutex::new(Vec::new()));
    let handle = child.stderr.take().map(|mut stderr| {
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
        })
    });
    Ok(SpawnedKernel {
        child,
        stderr_ring: ring,
        stderr_handle: handle,
    })
}

fn join_stderr_grace(handle: Option<JoinHandle<()>>, grace: Duration) {
    let Some(h) = handle else {
        return;
    };
    let deadline = Instant::now() + grace;
    while !h.is_finished() && Instant::now() < deadline {
        thread::sleep(Duration::from_millis(5));
    }
    if h.is_finished() {
        let _ = h.join();
    }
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

fn mark_promotion_verified(layout: &Layout, active_bin: &Path) {
    let path = layout.promote_meta_path();
    let Ok(raw) = fs::read_to_string(&path) else {
        return;
    };
    let Ok(mut meta) = serde_json::from_str::<PromoteMeta>(&raw) else {
        return;
    };
    if meta.pending_verify && Path::new(&meta.release_path) == active_bin {
        meta.pending_verify = false;
        let _ = write_json_atomic(&path, &meta);
    }
}

fn wait_until_exit(
    child: &mut Child,
    stop: &AtomicBool,
    ready_at: Instant,
    min_uptime: Duration,
    layout: &Layout,
    active_bin: &Path,
) -> Option<ExitStatus> {
    let mut verified = false;
    while !stop.load(Ordering::Relaxed) {
        if !verified && ready_at.elapsed() >= min_uptime {
            verified = true;
            mark_promotion_verified(layout, active_bin);
        }
        match child.try_wait() {
            Ok(Some(status)) => return Some(status),
            Ok(None) => thread::sleep(Duration::from_millis(80)),
            Err(_) => return None,
        }
    }
    None
}

fn terminate_graceful(child: &mut Child, grace: Duration) {
    if child.try_wait().ok().flatten().is_some() {
        return;
    }
    let _ = signal_pid(child.id(), libc::SIGTERM);
    let deadline = Instant::now() + grace;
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

fn snapshot_ring(ring: &Mutex<Vec<u8>>) -> String {
    String::from_utf8_lossy(&ring.lock().expect("stderr ring lock poisoned")).into_owned()
}

fn attempt_rollback(layout: &Layout, failed_bin: &Path, reason: &str, stderr: &str) -> bool {
    let promote_meta = fs::read_to_string(layout.promote_meta_path())
        .ok()
        .and_then(|s| serde_json::from_str::<PromoteMeta>(&s).ok());
    // Never silently downgrade an already-verified release back to an obsolete `bin/previous`
    // on a transient startup hiccup after routine reloads.
    if let Some(ref meta) = promote_meta {
        if Path::new(&meta.release_path) == failed_bin && !meta.pending_verify {
            eprintln!(
                "boot: {} already passed health gate; skipping rollback to obsolete previous",
                failed_bin.display()
            );
            return false;
        }
    }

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
    let notify_addr = promote_meta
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
    if let Err(err) = InboxSpool::new(layout.inbox_dir()).push(&Event::signal(
        next_id("rollback"),
        notify_addr,
        "boot",
        report,
        now_ms(),
    )) {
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
