//! Layer 0 supervision for configured long-running plugin daemons (`slack`, `board`, `heartbeat`, ...).
//!
//! Reads `$KRILL_ROOT/daemons.json` and/or `KRILL_DAEMONS`, spawns each daemon via
//! `<bin/current> plugin <name> <args...>` in its own POSIX process group with logs in
//! `run/logs/<name>.log`, writes live status atomically to `run/daemons.json`, auto-restarts
//! crashes with exponential backoff, hot-reloads valid config changes (preserving live daemons on
//! parse errors), and honors `krill ctl restart <name|all>` markers (`run/restart.<name>`).

use super::resolve_link_or_file;
use crate::error::{Error, Result};
use crate::store::{
    build_fresh_child_env, create_private_dirs, is_safe_identifier, now_ms, parse_env_file,
    signal_pgid, write_json_atomic_ephemeral, Layout,
};
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, OpenOptions};
use std::io;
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
const DAEMON_POLL_MS: u64 = 100;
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

    fn spawn_now(
        &mut self,
        bin: &Path,
        layout: &Layout,
        initial_env_keys: &BTreeSet<String>,
        count_failure_as_restart: bool,
    ) {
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

        let child_env = build_fresh_child_env(layout.root(), &layout.env_path(), initial_env_keys);
        let mut cmd = Command::new(bin);
        cmd.arg("plugin")
            .arg(&self.spec.name)
            .args(&self.spec.args)
            .env_clear()
            .envs(child_env)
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
                if count_failure_as_restart {
                    self.restarts += 1;
                }
                self.next_spawn = Some(Instant::now() + Duration::from_secs(self.backoff_secs));
                self.backoff_secs = (self.backoff_secs * 2).min(DAEMON_MAX_BACKOFF_SECS);
            }
        }
    }

    fn stop_child(&mut self) {
        stop_daemons_parallel(std::slice::from_mut(self));
    }
}

/// Stop all running children in `daemons` concurrently under one shared [`DAEMON_TERM_GRACE`] budget.
fn stop_daemons_parallel(daemons: &mut [ManagedDaemon]) {
    let mut stopping: Vec<Child> = Vec::new();
    for d in daemons.iter_mut() {
        if let Some(child) = d.child.take() {
            let _ = signal_pgid(child.id(), libc::SIGTERM);
            stopping.push(child);
        }
        d.pid = None;
    }
    if stopping.is_empty() {
        return;
    }
    let deadline = Instant::now() + DAEMON_TERM_GRACE;
    while !stopping.is_empty() && Instant::now() < deadline {
        stopping.retain_mut(|child| child.try_wait().ok().flatten().is_none());
        if !stopping.is_empty() {
            thread::sleep(Duration::from_millis(25));
        }
    }
    for mut child in stopping {
        let _ = signal_pgid(child.id(), libc::SIGKILL);
        let _ = child.kill();
        let _ = child.wait();
    }
}

/// Handle to the background Layer 0 daemon supervisor thread.
pub(super) struct DaemonSupervisor {
    stop: Arc<AtomicBool>,
    handle: Option<JoinHandle<()>>,
}

impl DaemonSupervisor {
    pub(super) fn spawn(layout: Layout, initial_env_keys: BTreeSet<String>) -> Self {
        let local_stop = Arc::new(AtomicBool::new(false));
        let stop_flag = Arc::clone(&local_stop);
        let handle = thread::Builder::new()
            .name("boot-daemons".into())
            .spawn(move || run_daemon_loop(layout, initial_env_keys, stop_flag))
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

fn config_stamp(path: &Path) -> Option<(SystemTime, u64)> {
    let meta = fs::metadata(path).ok()?;
    Some((meta.modified().ok()?, meta.len()))
}

fn run_daemon_loop(layout: Layout, initial_env_keys: BTreeSet<String>, stop: Arc<AtomicBool>) {
    let mut managed: BTreeMap<String, ManagedDaemon> = BTreeMap::new();
    let mut last_cfg_stamp: Option<(SystemTime, u64)> = None;
    let mut last_env_stamp: Option<(SystemTime, u64)> = None;
    let mut first_pass = true;

    while !stop.load(Ordering::Relaxed) {
        let mut dirty = first_pass;
        first_pass = false;

        // Reconcile `daemons.json` + `KRILL_DAEMONS` on startup and whenever `daemons.json` or `.env` changes.
        let cfg_stamp = config_stamp(&layout.daemons_config_path());
        let env_stamp = config_stamp(&layout.env_path());
        if dirty || cfg_stamp != last_cfg_stamp || env_stamp != last_env_stamp {
            last_cfg_stamp = cfg_stamp;
            last_env_stamp = env_stamp;
            match load_daemon_specs(&layout, &initial_env_keys) {
                Ok(specs) => {
                    let desired: BTreeMap<String, DaemonSpec> =
                        specs.into_iter().map(|s| (s.name.clone(), s)).collect();

                    let removed_names: Vec<String> = managed
                        .keys()
                        .filter(|k| !desired.contains_key(*k))
                        .cloned()
                        .collect();
                    let mut removed_daemons: Vec<ManagedDaemon> = removed_names
                        .into_iter()
                        .filter_map(|n| managed.remove(&n))
                        .collect();
                    if !removed_daemons.is_empty() {
                        stop_daemons_parallel(&mut removed_daemons);
                        dirty = true;
                    }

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
                Err(err) => {
                    // Never wipe live production daemons on a syntax typo or partial write.
                    eprintln!(
                        "boot: ignoring invalid {}: {err} (keeping {} live daemon(s))",
                        layout.daemons_config_path().display(),
                        managed.len()
                    );
                }
            }
        }

        // Handle `krill ctl restart all` or `krill ctl restart <name>` markers.
        let all_marker = layout.restart_marker_path("all");
        let restart_all = all_marker.exists();
        if restart_all {
            let _ = fs::remove_file(&all_marker);
        }

        let mut active_bin_cache: Option<PathBuf> = None;
        let mut get_active_bin = || -> PathBuf {
            active_bin_cache
                .get_or_insert_with(|| resolve_active_bin(&layout))
                .clone()
        };

        if restart_all && !managed.is_empty() {
            let mut list: Vec<ManagedDaemon> = managed
                .values_mut()
                .map(|d| {
                    let one_marker = layout.restart_marker_path(&d.spec.name);
                    let _ = fs::remove_file(&one_marker);
                    ManagedDaemon {
                        spec: d.spec.clone(),
                        child: d.child.take(),
                        pid: d.pid.take(),
                        started_at: d.started_at,
                        started_ms: d.started_ms,
                        restarts: d.restarts,
                        last_exit: None,
                        backoff_secs: 1,
                        next_spawn: None,
                        log_path: d.log_path.clone(),
                    }
                })
                .collect();
            stop_daemons_parallel(&mut list);
            let bin = get_active_bin();
            for d in managed.values_mut() {
                d.restarts += 1;
                d.backoff_secs = 1;
                d.last_exit = Some("restarted".into());
                d.spawn_now(&bin, &layout, &initial_env_keys, false);
            }
            dirty = true;
        } else {
            for d in managed.values_mut() {
                let one_marker = layout.restart_marker_path(&d.spec.name);
                let restart_one = one_marker.exists();
                if restart_one {
                    let _ = fs::remove_file(&one_marker);
                    d.stop_child();
                    d.restarts += 1;
                    d.backoff_secs = 1;
                    d.last_exit = Some("restarted".into());
                    let bin = get_active_bin();
                    d.spawn_now(&bin, &layout, &initial_env_keys, false);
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
                            d.next_spawn =
                                Some(Instant::now() + Duration::from_secs(d.backoff_secs));
                            d.backoff_secs = (d.backoff_secs * 2).min(DAEMON_MAX_BACKOFF_SECS);
                            dirty = true;
                        }
                        Ok(None) => {}
                        Err(err) => {
                            d.stop_child();
                            d.restarts += 1;
                            d.last_exit = Some(format!("wait error: {err}"));
                            d.next_spawn =
                                Some(Instant::now() + Duration::from_secs(d.backoff_secs));
                            d.backoff_secs = (d.backoff_secs * 2).min(DAEMON_MAX_BACKOFF_SECS);
                            dirty = true;
                        }
                    }
                } else if let Some(when) = d.next_spawn {
                    if Instant::now() >= when {
                        let bin = get_active_bin();
                        d.spawn_now(&bin, &layout, &initial_env_keys, true);
                        dirty = true;
                    }
                }
            }
        }

        if dirty {
            write_daemons_snapshot(&layout, &managed);
        }
        thread::sleep(Duration::from_millis(DAEMON_POLL_MS));
    }

    let mut remaining: Vec<ManagedDaemon> = managed.into_values().collect();
    stop_daemons_parallel(&mut remaining);
    let _ = fs::remove_file(layout.daemons_state_path());
}

fn write_daemons_snapshot(layout: &Layout, managed: &BTreeMap<String, ManagedDaemon>) {
    let rows: Vec<Value> = managed.values().map(ManagedDaemon::to_json).collect();
    let _ = write_json_atomic_ephemeral(
        &layout.daemons_state_path(),
        &json!({
            "supervisor_pid": std::process::id(),
            "updated_ms": now_ms(),
            "daemons": rows,
        }),
    );
}

fn resolve_active_bin(layout: &Layout) -> PathBuf {
    resolve_link_or_file(&layout.current_bin())
        .or_else(|| std::env::current_exe().ok())
        .unwrap_or_else(|| layout.current_bin())
}

fn load_daemon_specs(
    layout: &Layout,
    initial_env_keys: &BTreeSet<String>,
) -> Result<Vec<DaemonSpec>> {
    let mut specs: BTreeMap<String, DaemonSpec> = BTreeMap::new();
    let dotenv = parse_env_file(&layout.env_path());
    let raw_env = dotenv.get("KRILL_DAEMONS").cloned().or_else(|| {
        (!initial_env_keys.contains("KRILL_DAEMONS"))
            .then(|| std::env::var("KRILL_DAEMONS").ok())
            .flatten()
    });
    if let Some(raw_env) = raw_env {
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
    let cfg_path = layout.daemons_config_path();
    let raw = match fs::read_to_string(&cfg_path) {
        Ok(s) => s,
        Err(err) if err.kind() == io::ErrorKind::NotFound => {
            return Ok(specs.into_values().collect());
        }
        Err(err) => {
            return Err(Error::io(format!("reading {}", cfg_path.display()), err));
        }
    };
    let val: Value = serde_json::from_str(&raw)
        .map_err(|err| Error::json(format!("parsing {}", cfg_path.display()), err))?;
    let list = val
        .as_array()
        .or_else(|| val.get("daemons").and_then(Value::as_array))
        .ok_or_else(|| {
            Error::invalid_input("daemons.json must be a JSON array or {\"daemons\": [...]}")
        })?;
    for item in list {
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
    Ok(specs.into_values().collect())
}

fn is_valid_daemon_name(name: &str) -> bool {
    name != "all" && is_safe_identifier(name)
}
