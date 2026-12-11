//! The Mind: ultra-minimal file-spool turn kernel.
//!
//! Watches `state/inbox/`, `state/timers/`, and `run/` using OS-backed directory notifications
//! (`inotify` on Linux, `kqueue` on macOS/BSD — 0.00% idle CPU and <1 ms wakeup), runs turns
//! serially per [`crate::store::Address`] and concurrently across addresses via the configured [`Engine`],
//! and writes replies atomically to `state/outbox/<plugin>/`.

mod prompt;
mod reply;
mod usage;
mod worker;

use self::worker::KernelCore;
use crate::engine::Engine;
use crate::error::Result;
use crate::store::{
    build_path_with_shim, create_private_dirs, host_name, now_ms, replace_symlink_atomic,
    write_json_atomic, DirWatcher, EventLog, InboxSpool, Layout, OutboxSpool, ThreadStore,
    TimerStore,
};
use serde_json::json;
use std::fs;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

/// Exit code returned on graceful reload so Layer 0 (`krill boot`) respawns `bin/current`.
pub const EXIT_RELOAD: i32 = 75;

const DRAIN_TIMEOUT: Duration = Duration::from_secs(60);
const WATCHER_IDLE_TIMEOUT: Duration = Duration::from_millis(500);
const POLL_FALLBACK_ACTIVE: Duration = Duration::from_millis(10);
const POLL_FALLBACK_IDLE: Duration = Duration::from_millis(50);
const TIMER_CHECK_INTERVAL: Duration = Duration::from_millis(250);
const DEFAULT_MAX_CONCURRENT_TURNS: usize = 32;

/// Clean exit reason from [`run_kernel`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KernelExit {
    /// Stopped by SIGINT/SIGTERM or external shutdown flag.
    Shutdown,
    /// Stopped by `run/reload` trigger; Layer 0 should immediately spawn `bin/current`.
    Reload,
}

/// Run the file-spool kernel until `stop` is set or `run/reload` appears.
///
/// # Errors
///
/// Returns an error if directories or `run/ready` cannot be created.
pub fn run_kernel(
    layout: Layout,
    engine: Arc<dyn Engine>,
    stop: Arc<AtomicBool>,
) -> Result<KernelExit> {
    run_kernel_with_fallback(layout, engine, None, stop)
}

/// Run the file-spool kernel with an optional 1-hop quota/auth fallback [`Engine`].
///
/// # Errors
///
/// Returns an error if directories or `run/ready` cannot be created.
pub fn run_kernel_with_fallback(
    layout: Layout,
    engine: Arc<dyn Engine>,
    fallback_engine: Option<Arc<dyn Engine>>,
    stop: Arc<AtomicBool>,
) -> Result<KernelExit> {
    layout.ensure_dirs()?;
    let _ = fs::remove_file(layout.reload_path());
    let started_ms = now_ms();
    let current_exe_path = std::env::current_exe().unwrap_or_else(|_| PathBuf::from("krill"));
    let current_exe = current_exe_path.display().to_string();
    let run_bin = layout.run_bin_dir();
    create_private_dirs(&run_bin)?;
    if current_exe_path.is_absolute() {
        let _ = replace_symlink_atomic(&run_bin.join("krill"), &current_exe_path);
    }
    let path_with_shim = build_path_with_shim(&run_bin);

    let max_concurrent = std::env::var("KRILL_MAX_CONCURRENT_TURNS")
        .ok()
        .and_then(|v| v.parse::<usize>().ok())
        .filter(|&v| v > 0)
        .unwrap_or(DEFAULT_MAX_CONCURRENT_TURNS);

    let timers = TimerStore::new(layout.timers_dir());
    let recovered = timers.recover_abandoned_claims();
    if recovered > 0 {
        eprintln!("kernel: recovered {recovered} abandoned claimed timer(s) on startup");
    }
    let core = KernelCore::new(
        layout.clone(),
        engine,
        fallback_engine,
        InboxSpool::new(layout.inbox_dir()),
        OutboxSpool::new(layout.outbox_root()),
        ThreadStore::new(layout.threads_dir()),
        timers,
        EventLog::open(layout.event_log_path()),
        current_exe,
        path_with_shim,
        max_concurrent,
    );

    let source_dir = std::env::var("KRILL_SOURCE_DIR")
        .ok()
        .filter(|s| !s.trim().is_empty())
        .or_else(|| {
            let compiled = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
            compiled.is_dir().then(|| compiled.display().to_string())
        });

    write_json_atomic(
        &layout.ready_path(),
        &json!({
            "pid": std::process::id(),
            "version": env!("CARGO_PKG_VERSION"),
            "name": layout.resolve_env(&["KRILL_NAME"]),
            "host": {
                "hostname": host_name(),
                "os": std::env::consts::OS,
                "arch": std::env::consts::ARCH,
            },
            "workdir": layout.resolve_workdir(),
            "started_ms": started_ms,
            "binary": core.current_exe(),
            "source_dir": source_dir,
            "runtime": core.engine_info(),
            "fallback": core.fallback_info(),
            "subagents": layout.subagent_config(),
        }),
    )?;

    let mut watcher = DirWatcher::new();
    let watch_ok = watcher.watch(&layout.inbox_dir())
        && watcher.watch(&layout.timers_dir())
        && watcher.watch(&layout.run_dir());
    if !watch_ok {
        eprintln!("kernel: OS directory watcher unavailable; falling back to short polling");
    }

    let mut exit = KernelExit::Shutdown;
    let mut last_timer_check = Instant::now()
        .checked_sub(Duration::from_secs(1))
        .unwrap_or_else(Instant::now);

    while !stop.load(Ordering::Relaxed) {
        if layout.reload_path().exists() {
            let _ = fs::remove_file(layout.reload_path());
            exit = KernelExit::Reload;
            break;
        }
        let mut did_work = false;
        if last_timer_check.elapsed() >= TIMER_CHECK_INTERVAL {
            if core.fire_due_timers() {
                did_work = true;
            }
            last_timer_check = Instant::now();
        }
        if core.enqueue_new_inbox_files() {
            did_work = true;
        }
        if did_work {
            // Immediately drain any burst that landed during this tick before sleeping.
            continue;
        }

        let wait_cap = compute_wait_duration(&core, watch_ok);
        if watch_ok {
            let _ = watcher.wait(wait_cap);
        } else {
            std::thread::sleep(wait_cap);
        }
    }

    let _ = fs::remove_file(layout.ready_path());
    core.wait_for_drain(DRAIN_TIMEOUT);
    let _ = fs::remove_file(layout.active_turns_path());
    Ok(exit)
}

fn compute_wait_duration(core: &KernelCore, watch_ok: bool) -> Duration {
    let base = if watch_ok {
        // Bound wait by next due timer (if any) and a 500 ms stop-flag responsiveness ceiling.
        if let Some(next_ms) = core.next_timer_fire_ms() {
            let delta_ms = next_ms.saturating_sub(now_ms()).max(5);
            Duration::from_millis(delta_ms).min(WATCHER_IDLE_TIMEOUT)
        } else {
            WATCHER_IDLE_TIMEOUT
        }
    } else if core.has_active_turns() {
        POLL_FALLBACK_ACTIVE
    } else {
        POLL_FALLBACK_IDLE
    };
    if core.has_waiting_addresses() {
        // Re-check quickly when concurrency slots are saturated.
        base.min(Duration::from_millis(20))
    } else {
        base
    }
}
