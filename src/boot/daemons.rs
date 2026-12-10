//! Layer 0 supervision for configured long-running plugin daemons (`slack`, `board`, `heartbeat`, ...).
//!
//! Reads `$KRILL_ROOT/daemons.json` and/or `KRILL_DAEMONS`, spawns each daemon via
//! `<bin/current> plugin <name> <args...>` in its own POSIX process group with logs in
//! `run/logs/<name>.log`, writes live status atomically to `run/daemons.json`, auto-restarts
//! crashes with exponential backoff, hot-reloads config changes on mtime change, and honors
//! `krill ctl restart <name|all>` markers (`run/restart.<name>`).

use crate::store::{create_private_dirs, now_ms, write_json_atomic, Layout};
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::fs::{self, OpenOptions};
use std::os::unix::fs::OpenOptionsExt;
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant, SystemTime};

const DAEMON_MAX_BACKOFF_SECS: u64 = 30;
const DAEMON_HEALTHY_RESET_SECS: u64 = 30;
const DAEMON_POLL_MS: u64 = 80;
const DAEMON_TERM_GRACE: Duration = Duration::from_secs(2);

#[derive(Debug, Clone, PartialEq, Eq)]
struct DaemonSpec {
    name: String,
    args: Vec<String>,
}

struct ManagedDaemon {
    spec: DaemonSpec,
    child: Option<Child>,
    pid: Option<u32>,
    started_at: Option<Instant>,
    started_ms: Option<u64>,
    restarts: u64,
    last_exit: Option<String>,
    backoff_secs: u64,
    next_spawn: Option<Instant>,
    log_path: PathBuf,
}

impl ManagedDaemon {
    fn new(spec: DaemonSpec, logs_dir: &Path) -> Self {
        let log_path = logs_dir.join(format!("{}.log", spec.name));
        Self {
            spec,
            child: None,
            pid: None,
            started_at: None,
            started_ms: None,
            restarts: 0,
            last_exit: None,
            backoff_secs: 1,
            next_spawn: Some(Instant::now()),
            log_path,
        }
    }

    fn status_str(&self) -> &'static str {
        if self.child.is_some() {
            "running"
        } else if self.next_spawn.is_some() {
            "backoff"
        } else {
            "stopped"
        }
    }

    fn to_json(&self) -> Value {
        json!({
            "name": self.spec.name,
            "args": self.spec.args,
            "status": self.status_str(),
            "pid": self.pid,
            "started_ms": self.started_ms,
            "restarts": self.restarts,
            "last_exit": self.last_exit,
            "log_path": self.log_path,
        })
    }

    fn spawn_now(&mut self, bin: &Path, layout: &Layout) {
        let _ = create_private_dirs(&layout.logs_dir());
        let log_file = OpenOptions::new()
            .create(true)
            .append(true)
            .mode(0o600)
            .open(&self.log_path);
        let (stdout_cfg, stderr_cfg) = match log_file {
            Ok(f) => {
                let f2 = f.try_clone().ok();
                (
                    Stdio::from(f),
                    f2.map(Stdio::from).unwrap_or_else(Stdio::null),
                )
            }
            Err(_) => (Stdio::null(), Stdio::null()),
        };

        let mut cmd = Command::new(bin);
        cmd.arg("plugin")
            .arg(&self.spec.name)
            .args(&self.spec.args)
            .env("KRILL_ROOT", layout.root())
            .stdin(Stdio::null())
            .stdout(stdout_cfg)
            .stderr(stderr_cfg)
            .process_group(0);

        match cmd.spawn() {
            Ok(child) => {
                let pid = child.id();
                self.child = Some(child);
                self.pid = Some(pid);
                self.started_at = Some(Instant::now());
                self.started_ms = Some(now_ms());
                self.next_spawn = None;
            }
            Err(err) => {
                self.last_exit = Some(format!("spawn failed: {err}"));
                self.restarts += 1;
                self.next_spawn = Some(Instant::now() + Duration::from_secs(self.backoff_secs));
                self.backoff_secs = (self.backoff_secs * 2).min(DAEMON_MAX_BACKOFF_SECS);
            }
        }
    }

    fn stop_child(&mut self) {
        let Some(mut child) = self.child.take() else {
            self.pid = None;
            return;
        };
        let pgid = child.id();
        signal_pgid(pgid, "-TERM");
        let deadline = Instant::now() + DAEMON_TERM_GRACE;
        while Instant::now() < deadline {
            if child.try_wait().ok().flatten().is_some() {
                self.pid = None;
                return;
            }
            thread::sleep(Duration::from_millis(25));
        }
        signal_pgid(pgid, "-KILL");
        let _ = child.kill();
        let _ = child.wait();
        self.pid = None;
    }
}

/// Handle to the background Layer 0 daemon supervisor thread.
pub(super) struct DaemonSupervisor {
    stop: Arc<AtomicBool>,
    handle: Option<JoinHandle<()>>,
}

impl DaemonSupervisor {
    pub(super) fn spawn(layout: Layout, boot_stop: Arc<AtomicBool>) -> Self {
        let local_stop = Arc::new(AtomicBool::new(false));
        let stop_flag = Arc::clone(&local_stop);
        let handle = thread::Builder::new()
            .name("boot-daemons".into())
            .spawn(move || run_daemon_loop(layout, boot_stop, stop_flag))
            .ok();
        Self {
            stop: local_stop,
            handle,
        }
    }
}

impl Drop for DaemonSupervisor {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}

fn run_daemon_loop(layout: Layout, boot_stop: Arc<AtomicBool>, local_stop: Arc<AtomicBool>) {
    let mut managed: BTreeMap<String, ManagedDaemon> = BTreeMap::new();
    let mut last_cfg_mtime: Option<SystemTime> = None;
    let mut first_pass = true;

    while !boot_stop.load(Ordering::Relaxed) && !local_stop.load(Ordering::Relaxed) {
        let mut dirty = first_pass;
        first_pass = false;

        // Reconcile `daemons.json` + `KRILL_DAEMONS` on startup and whenever `daemons.json` changes.
        let cfg_mtime = fs::metadata(layout.daemons_config_path())
            .ok()
            .and_then(|m| m.modified().ok());
        if dirty || cfg_mtime != last_cfg_mtime {
            last_cfg_mtime = cfg_mtime;
            let specs = load_daemon_specs(&layout);
            let desired: BTreeMap<String, DaemonSpec> =
                specs.into_iter().map(|s| (s.name.clone(), s)).collect();

            // Stop removed daemons.
            let removed: Vec<String> = managed
                .keys()
                .filter(|k| !desired.contains_key(*k))
                .cloned()
                .collect();
            for name in removed {
                if let Some(mut d) = managed.remove(&name) {
                    d.stop_child();
                    dirty = true;
                }
            }

            // Add new daemons or update changed args.
            for (name, spec) in desired {
                match managed.get_mut(&name) {
                    Some(existing) if existing.spec != spec => {
                        existing.stop_child();
                        existing.spec = spec;
                        existing.backoff_secs = 1;
                        existing.next_spawn = Some(Instant::now());
                        dirty = true;
                    }
                    Some(_) => {}
                    None => {
                        managed.insert(name, ManagedDaemon::new(spec, &layout.logs_dir()));
                        dirty = true;
                    }
                }
            }
        }

        // Handle `krill ctl restart all` or `krill ctl restart <name>` markers.
        let all_marker = layout.restart_marker_path("all");
        let restart_all = all_marker.exists();
        if restart_all {
            let _ = fs::remove_file(&all_marker);
        }
        let active_bin = resolve_active_bin(&layout);
        for d in managed.values_mut() {
            let one_marker = layout.restart_marker_path(&d.spec.name);
            let restart_one = one_marker.exists();
            if restart_one {
                let _ = fs::remove_file(&one_marker);
            }
            if restart_all || restart_one {
                d.stop_child();
                d.restarts += 1;
                d.backoff_secs = 1;
                d.last_exit = Some("restarted".into());
                d.spawn_now(&active_bin, &layout);
                dirty = true;
                continue;
            }

            if let Some(ref mut child) = d.child {
                match child.try_wait() {
                    Ok(Some(status)) => {
                        let uptime = d.started_at.map(|t| t.elapsed()).unwrap_or_default();
                        d.child = None;
                        d.pid = None;
                        d.last_exit = Some(status.to_string());
                        d.restarts += 1;
                        if uptime >= Duration::from_secs(DAEMON_HEALTHY_RESET_SECS) {
                            d.backoff_secs = 1;
                        }
                        d.next_spawn = Some(Instant::now() + Duration::from_secs(d.backoff_secs));
                        d.backoff_secs = (d.backoff_secs * 2).min(DAEMON_MAX_BACKOFF_SECS);
                        dirty = true;
                    }
                    Ok(None) => {}
                    Err(err) => {
                        d.child = None;
                        d.pid = None;
                        d.last_exit = Some(format!("wait error: {err}"));
                        d.next_spawn = Some(Instant::now() + Duration::from_secs(d.backoff_secs));
                        dirty = true;
                    }
                }
            } else if let Some(when) = d.next_spawn {
                if Instant::now() >= when {
                    d.spawn_now(&active_bin, &layout);
                    dirty = true;
                }
            }
        }

        if dirty {
            write_daemons_snapshot(&layout, &managed);
        }
        thread::sleep(Duration::from_millis(DAEMON_POLL_MS));
    }

    for d in managed.values_mut() {
        d.stop_child();
    }
    let _ = fs::remove_file(layout.daemons_state_path());
}

fn write_daemons_snapshot(layout: &Layout, managed: &BTreeMap<String, ManagedDaemon>) {
    let rows: Vec<Value> = managed.values().map(ManagedDaemon::to_json).collect();
    let _ = write_json_atomic(
        &layout.daemons_state_path(),
        &json!({
            "supervisor_pid": std::process::id(),
            "updated_ms": now_ms(),
            "daemons": rows,
        }),
    );
}

fn resolve_active_bin(layout: &Layout) -> PathBuf {
    if let Ok(target) = fs::read_link(layout.current_bin()) {
        let resolved = if target.is_absolute() {
            target
        } else {
            layout
                .current_bin()
                .parent()
                .unwrap_or_else(|| Path::new("."))
                .join(target)
        };
        if resolved.exists() {
            return resolved;
        }
    }
    std::env::current_exe().unwrap_or_else(|_| layout.current_bin())
}

fn load_daemon_specs(layout: &Layout) -> Vec<DaemonSpec> {
    let mut specs: BTreeMap<String, DaemonSpec> = BTreeMap::new();
    if let Ok(raw_env) = std::env::var("KRILL_DAEMONS") {
        for item in raw_env.split(',') {
            let name = item.trim().to_ascii_lowercase();
            if is_valid_daemon_name(&name) {
                specs.entry(name.clone()).or_insert(DaemonSpec {
                    name,
                    args: Vec::new(),
                });
            }
        }
    }
    if let Ok(raw) = fs::read_to_string(layout.daemons_config_path()) {
        if let Ok(val) = serde_json::from_str::<Value>(&raw) {
            let list = val
                .as_array()
                .or_else(|| val.get("daemons").and_then(Value::as_array));
            if let Some(items) = list {
                for item in items {
                    if let Some(s) = item.as_str() {
                        let name = s.trim().to_ascii_lowercase();
                        if is_valid_daemon_name(&name) {
                            specs.insert(
                                name.clone(),
                                DaemonSpec {
                                    name,
                                    args: Vec::new(),
                                },
                            );
                        }
                    } else if let Some(obj) = item.as_object() {
                        if obj.get("enabled").and_then(Value::as_bool) == Some(false) {
                            if let Some(n) = obj.get("name").and_then(Value::as_str) {
                                specs.remove(&n.trim().to_ascii_lowercase());
                            }
                            continue;
                        }
                        if let Some(raw_name) = obj.get("name").and_then(Value::as_str) {
                            let name = raw_name.trim().to_ascii_lowercase();
                            if is_valid_daemon_name(&name) {
                                let args = obj
                                    .get("args")
                                    .and_then(Value::as_array)
                                    .map(|a| {
                                        a.iter()
                                            .filter_map(Value::as_str)
                                            .map(str::to_string)
                                            .collect()
                                    })
                                    .unwrap_or_default();
                                specs.insert(name.clone(), DaemonSpec { name, args });
                            }
                        }
                    }
                }
            }
        }
    }
    specs.into_values().collect()
}

fn is_valid_daemon_name(name: &str) -> bool {
    !name.is_empty()
        && name != "all"
        && name
            .chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-' || c == '_')
}

fn signal_pgid(pgid: u32, sig: &str) {
    let _ = Command::new("kill")
        .args([sig, &format!("-{pgid}")])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status();
}
