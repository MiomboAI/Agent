//! Operational control commands (`check`, `promote`, `wake`, `event`, `cancel`, `restart`, `reload`).

use super::{default_addr, next_flag_value};
use crate::boot::promote_binary;
use crate::error::{Error, Result};
use crate::store::{
    discover_plugins, discover_tool_plugins, is_pid_alive, is_safe_identifier, next_id, now_ms,
    signal_pgid, write_json_atomic, Address, Event, EventKind, InboxSpool, Layout, PluginInfo,
    PluginKind, TimerStore, TrustTier,
};
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::fs;
use std::io::Read;
use std::os::unix::fs::PermissionsExt;
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::thread;
use std::time::{Duration, Instant};

const SELFTEST_TIMEOUT: Duration = Duration::from_secs(15);

pub(super) fn wake_value(
    layout: &Layout,
    args: &[String],
    fallback_addr: Option<&str>,
) -> Result<Value> {
    let mut addr: Option<Address> = None;
    let mut every_secs: Option<u64> = None;
    let mut positional = Vec::new();
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--addr" => {
                let val = next_flag_value(args, &mut i, "--addr")?;
                addr = Some(Address::try_new(val)?);
            }
            "--every" => {
                let val = next_flag_value(args, &mut i, "--every")?;
                let secs = val.parse::<u64>().map_err(|_| {
                    Error::invalid_input("--every must be a positive integer (seconds)")
                })?;
                every_secs = Some(secs);
            }
            "--" => {
                positional.extend(args[i + 1..].iter().cloned());
                break;
            }
            other if other.starts_with("--") => {
                return Err(Error::invalid_input(format!(
                    "unknown wake option: {other}\nusage: krill ctl wake <delay_secs> <prompt...> [--addr <addr>] [--every <secs>]"
                )));
            }
            other => {
                positional.push(other.to_string());
                i += 1;
            }
        }
    }
    if positional.len() < 2 {
        return Err(Error::invalid_input(
            "usage: krill ctl wake <delay_secs> <prompt...> [--addr <addr>] [--every <secs>]",
        ));
    }
    let delay_secs = positional[0]
        .parse::<u64>()
        .map_err(|_| Error::invalid_input("delay_secs must be a positive integer"))?;
    let prompt = positional[1..].join(" ");
    let addr = match addr {
        Some(a) => a,
        None => default_addr("wake", fallback_addr)?,
    };
    let entry = TimerStore::new(layout.timers_dir()).schedule_with_interval(
        addr,
        delay_secs,
        every_secs,
        &prompt,
        now_ms(),
    )?;
    Ok(serde_json::to_value(&entry)?)
}

pub(super) fn event_value(
    layout: &Layout,
    args: &[String],
    fallback_addr: Option<&str>,
) -> Result<Value> {
    let mut addr: Option<Address> = None;
    let mut sender = "hook".to_string();
    let mut trust: Option<TrustTier> = None;
    let mut text = String::new();
    let mut kind = EventKind::Signal;
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--addr" => {
                let val = next_flag_value(args, &mut i, "--addr")?;
                addr = Some(Address::try_new(val)?);
            }
            "--sender" => {
                sender = next_flag_value(args, &mut i, "--sender")?.to_string();
            }
            "--trust" => {
                let val = next_flag_value(args, &mut i, "--trust")?;
                trust = Some(match val {
                    "owner" => TrustTier::Owner,
                    "lead" => TrustTier::Lead,
                    "peer" => TrustTier::Peer,
                    "external" => TrustTier::External,
                    other => {
                        return Err(Error::invalid_input(format!(
                            "invalid --trust {other:?} (expected owner|lead|peer|external)"
                        )))
                    }
                });
            }
            "--text" => {
                text = next_flag_value(args, &mut i, "--text")?.to_string();
            }
            "--kind" => {
                let val = next_flag_value(args, &mut i, "--kind")?;
                kind = match val {
                    "signal" => EventKind::Signal,
                    "message" => EventKind::Message,
                    other => return Err(Error::invalid_input(format!("invalid --kind: {other}"))),
                };
            }
            other if other.starts_with('-') => {
                return Err(Error::invalid_input(format!(
                    "unknown event option: {other}"
                )));
            }
            other => {
                if !text.is_empty() {
                    text.push(' ');
                }
                text.push_str(other);
                i += 1;
            }
        }
    }
    if text.trim().is_empty() {
        return Err(Error::invalid_input(
            "usage: krill ctl event --text <text> [--addr <addr>] [--sender S] [--trust owner|lead|peer|external] [--kind signal|message]",
        ));
    }
    let addr = match addr {
        Some(a) => a,
        None => default_addr("event", fallback_addr)?,
    };
    let path = InboxSpool::new(layout.inbox_dir()).push(&Event {
        id: next_id("evt"),
        addr,
        kind,
        sender,
        sender_id: None,
        trust,
        text,
        ts_ms: now_ms(),
        from_bot: false,
        ambient: false,
        addressed_to_other: false,
    })?;
    Ok(json!({ "queued": true, "path": path }))
}

pub(super) fn cancel_value(
    layout: &Layout,
    args: &[String],
    fallback_addr: Option<&str>,
) -> Result<Value> {
    let addr = match args.first().map(String::as_str) {
        Some(raw) => Address::try_new(raw)?,
        None => default_addr("cancel", fallback_addr)?,
    };
    let marker = layout.cancel_marker_path(&addr);
    write_json_atomic(
        &marker,
        &json!({
            "addr": addr,
            "requested_ms": now_ms(),
        }),
    )?;
    Ok(json!({
        "cancel_requested": true,
        "addr": addr,
        "marker": marker,
    }))
}

pub(super) fn restart_daemon_value(layout: &Layout, args: &[String]) -> Result<Value> {
    let Some(name) = args.first().map(|s| s.trim()).filter(|s| !s.is_empty()) else {
        return Err(Error::invalid_input(
            "usage: krill ctl restart <daemon|all>",
        ));
    };
    if !is_safe_identifier(name) {
        return Err(Error::invalid_input(format!(
            "invalid daemon name: {name:?}"
        )));
    }
    let known_daemons = read_known_daemon_names(layout);
    if name != "all" && !known_daemons.is_empty() && !known_daemons.iter().any(|n| n == name) {
        return Err(Error::invalid_input(format!(
            "unknown daemon {name:?} (configured: {})",
            known_daemons.join(", ")
        )));
    }
    let marker = layout.restart_marker_path(name);
    write_json_atomic(
        &marker,
        &json!({
            "name": name,
            "requested_ms": now_ms(),
        }),
    )?;
    Ok(json!({
        "restart_requested": true,
        "name": name,
        "marker": marker,
    }))
}

fn read_known_daemon_names(layout: &Layout) -> Vec<String> {
    let mut names = Vec::new();
    if let Ok(raw) = std::env::var("KRILL_DAEMONS") {
        for item in raw.split(',') {
            let clean = item.trim().to_ascii_lowercase();
            if is_safe_identifier(&clean) && clean != "all" {
                names.push(clean);
            }
        }
    }
    if let Ok(raw) = fs::read_to_string(layout.daemons_config_path()) {
        if let Ok(val) = serde_json::from_str::<Value>(&raw) {
            if let Some(items) = val
                .as_array()
                .or_else(|| val.get("daemons").and_then(Value::as_array))
            {
                for item in items {
                    let candidate = item
                        .as_str()
                        .or_else(|| item.get("name").and_then(Value::as_str));
                    if let Some(n) = candidate {
                        let clean = n.trim().to_ascii_lowercase();
                        if is_safe_identifier(&clean) && clean != "all" {
                            names.push(clean);
                        }
                    }
                }
            }
        }
    }
    names.sort();
    names.dedup();
    names
}

pub(super) fn promote_value(
    layout: &Layout,
    args: &[String],
    fallback_addr: Option<&str>,
) -> Result<Value> {
    let Some(raw_bin) = args.first() else {
        return Err(Error::invalid_input(
            "usage: krill ctl promote <binary> [--addr <addr>] [--note <text>] [--skip-selftest] [--skip-plugins] [--no-reload]",
        ));
    };
    let bin = PathBuf::from(raw_bin);
    let mut addr: Option<Address> = None;
    let mut note: Option<String> = None;
    let mut skip_selftest = false;
    let mut skip_plugins = false;
    let mut no_reload = false;

    let mut i = 1;
    while i < args.len() {
        match args[i].as_str() {
            "--addr" => {
                let val = next_flag_value(args, &mut i, "--addr")?;
                addr = Some(Address::try_new(val)?);
            }
            "--note" => {
                note = Some(next_flag_value(args, &mut i, "--note")?.to_string());
            }
            "--skip-selftest" => {
                skip_selftest = true;
                i += 1;
            }
            "--skip-plugins" => {
                skip_plugins = true;
                i += 1;
            }
            "--no-reload" => {
                no_reload = true;
                i += 1;
            }
            other if other.starts_with('-') => {
                return Err(Error::invalid_input(format!(
                    "unknown promote option: {other}"
                )));
            }
            other => {
                match &mut note {
                    Some(existing) => {
                        existing.push(' ');
                        existing.push_str(other);
                    }
                    None => note = Some(other.to_string()),
                }
                i += 1;
            }
        }
    }

    if !skip_selftest {
        if let Err(msg) = run_binary_selftest(&bin) {
            return Err(Error::msg(msg));
        }
    }
    if !skip_plugins {
        let (_, plugin_errors, config_errors) = validate_plugins_and_configs(layout);
        if !plugin_errors.is_empty() || !config_errors.is_empty() {
            let report = serde_json::to_string_pretty(&json!({
                "plugin_errors": plugin_errors,
                "config_errors": config_errors,
            }))?;
            return Err(Error::msg(format!("pre-promote check failed:\n{report}")));
        }
    }

    let notify_addr = match addr {
        Some(a) => a,
        None => default_addr("boot", fallback_addr)?,
    };
    let outcome = promote_binary(layout, &bin, notify_addr, note.as_deref())?;
    let live_ready = fs::read_to_string(layout.ready_path())
        .ok()
        .and_then(|s| serde_json::from_str::<Value>(&s).ok())
        .and_then(|v| v.get("pid").and_then(Value::as_u64))
        .and_then(|p| u32::try_from(p).ok())
        .is_some_and(is_pid_alive);
    let reloaded = if !no_reload && live_ready {
        trigger_reload(layout)?;
        true
    } else {
        false
    };
    Ok(json!({
        "ok": true,
        "release": outcome.release_path,
        "previous": outcome.previous_target,
        "reloaded": reloaded,
    }))
}

/// Signal the running kernel to drain in-flight turns and exit with `EXIT_RELOAD`.
///
/// # Errors
///
/// Returns an error if `run/reload` cannot be written.
pub fn trigger_reload(layout: &Layout) -> Result<()> {
    write_json_atomic(&layout.reload_path(), &json!({ "requested_ms": now_ms() }))
}

pub(super) fn check_value(layout: &Layout, args: &[String]) -> Result<String> {
    let mut binary: Option<PathBuf> = None;
    let mut skip_plugins = false;
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--binary" => {
                let val = next_flag_value(args, &mut i, "--binary")?;
                binary = Some(PathBuf::from(val));
            }
            "--skip-plugins" => {
                skip_plugins = true;
                i += 1;
            }
            other => {
                return Err(Error::invalid_input(format!(
                    "unknown check option: {other}\nusage: krill ctl check [--binary <path>] [--skip-plugins]"
                )));
            }
        }
    }

    let bin = match binary {
        Some(p) => p,
        None => std::env::current_exe().unwrap_or_else(|_| layout.current_bin()),
    };

    let (selftest_ok, selftest_error) = match run_binary_selftest(&bin) {
        Ok(()) => (true, None),
        Err(err) => (false, Some(err)),
    };

    let (plugins_checked, plugin_errors, config_errors) = if skip_plugins {
        let all_plugins = discover_all_plugins(layout);
        (
            0,
            Vec::new(),
            validate_workspace_configs(layout, &all_plugins),
        )
    } else {
        validate_plugins_and_configs(layout)
    };

    let ok = selftest_ok && plugin_errors.is_empty() && config_errors.is_empty();
    let report = serde_json::to_string_pretty(&json!({
        "ok": ok,
        "binary": bin,
        "selftest_ok": selftest_ok,
        "selftest_error": selftest_error,
        "plugins_checked": plugins_checked,
        "plugin_errors": plugin_errors,
        "config_errors": config_errors,
    }))?;
    if ok {
        Ok(report)
    } else {
        Err(Error::msg(format!("check failed:\n{report}")))
    }
}

fn run_binary_selftest(bin: &Path) -> std::result::Result<(), String> {
    let mut child = Command::new(bin)
        .arg("selftest")
        .env_remove("KRILL_ROOT")
        .env_remove("KRILL_ENV_FILE")
        .env_remove("KRILL_PLUGINS_DIR")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .process_group(0)
        .spawn()
        .map_err(|err| format!("running candidate selftest {}: {err}", bin.display()))?;

    let mut out_pipe = child.stdout.take();
    let mut err_pipe = child.stderr.take();
    let out_handle = thread::spawn(move || {
        let mut buf = Vec::new();
        if let Some(ref mut p) = out_pipe {
            let _ = p.take(65_536).read_to_end(&mut buf);
        }
        buf
    });
    let err_handle = thread::spawn(move || {
        let mut buf = Vec::new();
        if let Some(ref mut p) = err_pipe {
            let _ = p.take(65_536).read_to_end(&mut buf);
        }
        buf
    });

    let deadline = Instant::now() + SELFTEST_TIMEOUT;
    let status = loop {
        match child.try_wait() {
            Ok(Some(st)) => break st,
            Ok(None) if Instant::now() >= deadline => {
                let _ = signal_pgid(child.id(), libc::SIGKILL);
                let _ = child.kill();
                let _ = child.wait();
                return Err(format!(
                    "candidate selftest timed out after {}s: {}",
                    SELFTEST_TIMEOUT.as_secs(),
                    bin.display()
                ));
            }
            Ok(None) => thread::sleep(Duration::from_millis(20)),
            Err(err) => {
                return Err(format!(
                    "waiting on candidate selftest {}: {err}",
                    bin.display()
                ))
            }
        }
    };

    let stdout_bytes = out_handle.join().unwrap_or_default();
    let stderr_bytes = err_handle.join().unwrap_or_default();
    let stdout = String::from_utf8_lossy(&stdout_bytes);
    if !status.success() || !stdout.contains("SELFTEST_OK") {
        let stderr = String::from_utf8_lossy(&stderr_bytes);
        return Err(format!(
            "candidate selftest failed ({status}): {}",
            stderr.trim()
        ));
    }
    Ok(())
}

fn discover_all_plugins(layout: &Layout) -> Vec<PluginInfo> {
    let mut all = discover_plugins(layout, PluginKind::Engine);
    all.extend(discover_plugins(layout, PluginKind::Comms));
    all.extend(discover_tool_plugins(layout));
    all
}

fn validate_plugins_and_configs(layout: &Layout) -> (usize, Vec<Value>, Vec<Value>) {
    let all_plugins = discover_all_plugins(layout);
    let (py_files, mut config_errors) = collect_plugin_targets(layout, &all_plugins);
    config_errors.extend(validate_workspace_configs(layout, &all_plugins));
    let checked = py_files.len();
    let plugin_errors = compile_python_files(&py_files);
    (checked, plugin_errors, config_errors)
}

fn collect_plugin_targets(
    layout: &Layout,
    all_plugins: &[PluginInfo],
) -> (Vec<PathBuf>, Vec<Value>) {
    let mut py_files: Vec<PathBuf> = Vec::new();
    let mut config_errors: Vec<Value> = Vec::new();

    // Shared `plugins/lib/*.py` (first match wins across search dirs).
    let mut libs: BTreeMap<String, PathBuf> = BTreeMap::new();
    for base in layout.plugin_search_dirs() {
        let lib_dir = base.join("lib");
        let Ok(entries) = fs::read_dir(&lib_dir) else {
            continue;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_file() && path.extension().is_some_and(|e| e == "py") {
                if let Some(name) = path.file_name().and_then(|n| n.to_str()) {
                    libs.entry(name.to_string()).or_insert(path);
                }
            }
        }
    }
    py_files.extend(libs.into_values());

    for plugin in all_plugins {
        let manifest_path = plugin.dir.join("plugin.json");
        if manifest_path.is_file() {
            match fs::read_to_string(&manifest_path)
                .map_err(|e| e.to_string())
                .and_then(|raw| serde_json::from_str::<Value>(&raw).map_err(|e| e.to_string()))
            {
                Ok(val) if val.is_object() => {
                    if let Some(eps) = val.get("entrypoints").and_then(Value::as_object) {
                        for (ep_name, rel_val) in eps {
                            if let Some(rel) =
                                rel_val.as_str().map(str::trim).filter(|s| !s.is_empty())
                            {
                                let ep_path = plugin.dir.join(rel);
                                match fs::metadata(&ep_path) {
                                    Ok(meta) if meta.is_file() => {
                                        if meta.permissions().mode() & 0o111 == 0 {
                                            config_errors.push(json!({
                                                "file": ep_path,
                                                "error": format!("entrypoint `{ep_name}` is not executable (chmod +x)"),
                                            }));
                                        }
                                    }
                                    _ => config_errors.push(json!({
                                        "file": ep_path,
                                        "error": format!("declared entrypoint `{ep_name}` not found"),
                                    })),
                                }
                            }
                        }
                    }
                }
                Ok(_) => config_errors.push(json!({
                    "file": manifest_path,
                    "error": "plugin.json must be a JSON object",
                })),
                Err(err) => config_errors.push(json!({
                    "file": manifest_path,
                    "error": err,
                })),
            }
        }
        let Ok(entries) = fs::read_dir(&plugin.dir) else {
            continue;
        };
        let mut dir_py: Vec<PathBuf> = Vec::new();
        for entry in entries.flatten() {
            let path = entry.path();
            if !path.is_file() {
                continue;
            }
            let is_py_ext = path.extension().is_some_and(|e| e == "py");
            let is_py_entry = matches!(
                path.file_name().and_then(|n| n.to_str()),
                Some("run" | "listen" | "ctl")
            ) && has_python_shebang(&path);
            if is_py_ext || is_py_entry {
                dir_py.push(path);
            }
        }
        dir_py.sort();
        py_files.extend(dir_py);
    }

    (py_files, config_errors)
}

fn has_python_shebang(path: &Path) -> bool {
    let Ok(mut file) = fs::File::open(path) else {
        return false;
    };
    let mut buf = [0u8; 128];
    let n = file.read(&mut buf).unwrap_or(0);
    let head = String::from_utf8_lossy(&buf[..n]);
    head.lines()
        .next()
        .is_some_and(|line| line.starts_with("#!") && line.contains("python"))
}

fn compile_python_files(files: &[PathBuf]) -> Vec<Value> {
    if files.is_empty() {
        return Vec::new();
    }
    const SCRIPT: &str = "\
import json, sys
errs = []
for p in sys.argv[1:]:
    try:
        with open(p, 'rb') as f:
            compile(f.read(), p, 'exec')
    except Exception as e:
        errs.append({'file': p, 'error': f'{type(e).__name__}: {e}'})
print(json.dumps(errs))
";
    match Command::new("python3")
        .arg("-c")
        .arg(SCRIPT)
        .args(files)
        .output()
    {
        Ok(out) if out.status.success() => serde_json::from_slice::<Vec<Value>>(&out.stdout)
            .unwrap_or_else(|err| {
                vec![json!({
                    "file": "python3",
                    "error": format!("failed parsing compile output: {err}"),
                })]
            }),
        Ok(out) => vec![json!({
            "file": "python3",
            "error": format!(
                "python3 compile check exited {}: {}",
                out.status,
                String::from_utf8_lossy(&out.stderr).trim()
            ),
        })],
        Err(err) => vec![json!({
            "file": "python3",
            "error": format!("failed invoking python3: {err}"),
        })],
    }
}

pub(super) fn collect_declared_config_files_from(plugins: &[PluginInfo]) -> Vec<String> {
    let mut files = vec!["daemons.json".to_string()];
    for plugin in plugins {
        for name in plugin.config_files() {
            files.push(name.to_string());
        }
    }
    files.sort();
    files.dedup();
    files
}

fn validate_workspace_configs(layout: &Layout, plugins: &[PluginInfo]) -> Vec<Value> {
    let mut errors = Vec::new();
    for name in collect_declared_config_files_from(plugins) {
        if !name.ends_with(".json") {
            continue;
        }
        let path = layout.root().join(&name);
        if !path.is_file() {
            continue;
        }
        match fs::read_to_string(&path)
            .map_err(|e| e.to_string())
            .and_then(|raw| serde_json::from_str::<Value>(&raw).map_err(|e| e.to_string()))
        {
            Ok(val) => {
                if name == "daemons.json" {
                    if !(val.is_array() || val.is_object()) {
                        errors.push(json!({
                            "file": path,
                            "error": "daemons.json must be a JSON array or object",
                        }));
                    }
                } else if !val.is_object() {
                    errors.push(json!({
                        "file": path,
                        "error": format!("{name} must be a JSON object"),
                    }));
                } else if let Some(servers) = val.get("mcpServers") {
                    if !servers.is_object() {
                        errors.push(json!({
                            "file": path,
                            "error": "`mcpServers` must be a JSON object",
                        }));
                    }
                }
            }
            Err(err) => errors.push(json!({
                "file": path,
                "error": err,
            })),
        }
    }
    errors
}
