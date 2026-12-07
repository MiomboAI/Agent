//! Control CLI (`agent ctl`) operating directly on file spools and comms plugin `ctl` entrypoints.

use crate::boot::promote_binary;
use crate::error::{Error, Result};
use crate::store::{
    discover_plugins, discover_tool_plugins, find_plugin, find_tool_plugin, next_id, now_ms,
    write_json_atomic, Address, Event, EventKind, EventLog, InboxSpool, Layout, PluginKind,
    ThreadStore, TimerStore,
};
use serde_json::{json, Value};
use std::collections::{BTreeMap, VecDeque};
use std::fs;
use std::io::{BufRead, BufReader, Read};
use std::os::unix::fs::PermissionsExt;
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::Command;

/// Result of dispatching one `agent ctl <args...>` invocation.
#[derive(Debug)]
pub enum CtlDispatch {
    /// Executed directly in-process with formatted output (zero subprocess forks).
    InProcess(String),
    /// Resolved to an executable comms or tool plugin entrypoint (`ctl`).
    Plugin {
        /// Plugin executable path.
        program: PathBuf,
        /// Arguments forwarded directly to the plugin.
        args: Vec<String>,
    },
}

/// Dispatch one `agent ctl <args...>` command, running kernel builtins in-process and
/// resolving comms/tool plugins to their direct executable path.
///
/// # Errors
///
/// Returns an error if arguments are invalid, storage operations fail, or the plugin is missing.
pub fn dispatch_ctl(
    layout: &Layout,
    args: &[String],
    default_agent_addr: Option<&str>,
) -> Result<CtlDispatch> {
    let Some((cmd, rest)) = args.split_first() else {
        return Err(Error::msg(ctl_usage(layout)));
    };
    match cmd.as_str() {
        "-h" | "--help" | "help" => Ok(CtlDispatch::InProcess(ctl_usage(layout))),
        "status" => Ok(CtlDispatch::InProcess(serde_json::to_string_pretty(
            &status_value(layout, default_agent_addr),
        )?)),
        "sessions" => Ok(CtlDispatch::InProcess(serde_json::to_string_pretty(
            &sessions_value(layout, rest, default_agent_addr)?,
        )?)),
        "session" => Ok(CtlDispatch::InProcess(serde_json::to_string_pretty(
            &session_detail_value(layout, rest)?,
        )?)),
        "check" => Ok(CtlDispatch::InProcess(check_value(layout, rest)?)),
        "wake" => Ok(CtlDispatch::InProcess(serde_json::to_string_pretty(
            &wake_value(layout, rest, default_agent_addr)?,
        )?)),
        "timers" => {
            let timers = TimerStore::new(layout.timers_dir()).list()?;
            Ok(CtlDispatch::InProcess(serde_json::to_string_pretty(
                &json!({ "timers": timers }),
            )?))
        }
        "cancel-timer" => {
            let id = rest
                .first()
                .filter(|s| !s.trim().is_empty())
                .ok_or_else(|| Error::msg("usage: agent ctl cancel-timer <id>"))?;
            let removed = TimerStore::new(layout.timers_dir()).cancel(id)?;
            Ok(CtlDispatch::InProcess(serde_json::to_string_pretty(
                &json!({ "removed": removed }),
            )?))
        }
        "event" => Ok(CtlDispatch::InProcess(serde_json::to_string_pretty(
            &event_value(layout, rest, default_agent_addr)?,
        )?)),
        "reload" => {
            trigger_reload(layout)?;
            Ok(CtlDispatch::InProcess(serde_json::to_string_pretty(
                &json!({ "reloading": true }),
            )?))
        }
        "promote" => Ok(CtlDispatch::InProcess(serde_json::to_string_pretty(
            &promote_value(layout, rest, default_agent_addr)?,
        )?)),
        "send" => {
            if rest.len() < 2 {
                return Err(Error::msg("usage: agent ctl send <addr> <text...>"));
            }
            let addr = Address::try_new(&rest[0])?;
            let mut plugin_args = vec!["send".to_string(), addr.to_string()];
            plugin_args.extend(rest[1..].iter().cloned());
            resolve_comms_ctl(layout, addr.plugin(), plugin_args)
        }
        "read" => {
            let Some(raw) = rest.first() else {
                return Err(Error::msg(
                    "usage: agent ctl read <addr> [--limit N] [--cursor C]",
                ));
            };
            let addr = Address::try_new(raw)?;
            let mut plugin_args = vec!["read".to_string(), addr.to_string()];
            plugin_args.extend(rest[1..].iter().cloned());
            resolve_comms_ctl(layout, addr.plugin(), plugin_args)
        }
        "who" => {
            let plugin = rest
                .first()
                .filter(|s| !s.trim().is_empty())
                .ok_or_else(|| Error::msg("usage: agent ctl who <plugin>"))?;
            resolve_comms_ctl(layout, plugin, vec!["who".to_string()])
        }
        "comms" => {
            let Some((plugin, plugin_args)) = rest.split_first() else {
                return Err(Error::msg("usage: agent ctl comms <plugin> <args...>"));
            };
            resolve_comms_ctl(layout, plugin, plugin_args.to_vec())
        }
        other => {
            if is_valid_tool_name(other) {
                if let Some(ctl) = find_tool_plugin(layout, other, "ctl") {
                    return Ok(CtlDispatch::Plugin {
                        program: ctl,
                        args: rest.to_vec(),
                    });
                }
                if let Some(non_exec) = find_non_executable_tool_ctl(layout, other) {
                    return Err(Error::msg(format!(
                        "tool plugin {other:?} entrypoint {} is not executable (run: chmod +x {})",
                        non_exec.display(),
                        non_exec.display()
                    )));
                }
            }
            let hint = suggest_tool_plugin_for_subcommand(layout, other)
                .map(|plugin| {
                    format!(
                        "\nhint: `{other}` is a command of tool plugin `{plugin}` — try: `agent ctl {plugin} {other} ...`"
                    )
                })
                .unwrap_or_default();
            Err(Error::msg(format!(
                "unknown ctl subcommand: {other}{hint}\n\n{}",
                ctl_usage(layout)
            )))
        }
    }
}

/// Execute one `agent ctl <args...>` command from the CLI.
///
/// # Errors
///
/// Returns an error if arguments are invalid, storage operations fail, or a plugin `ctl` fails.
pub fn run_ctl(layout: &Layout, args: &[String]) -> Result<()> {
    match dispatch_ctl(layout, args, None)? {
        CtlDispatch::InProcess(output) => {
            println!("{output}");
            Ok(())
        }
        CtlDispatch::Plugin { program, args } => exec_plugin_ctl(layout, &program, &args),
    }
}

fn status_value(layout: &Layout, current_addr: Option<&str>) -> Value {
    let ready: Option<Value> = fs::read_to_string(layout.ready_path())
        .ok()
        .and_then(|s| serde_json::from_str(&s).ok());
    let pid = ready
        .as_ref()
        .and_then(|v| v.get("pid").and_then(Value::as_u64));
    let started_ms = ready
        .as_ref()
        .and_then(|v| v.get("started_ms").and_then(Value::as_u64));
    let uptime_ms = started_ms.map(|s| now_ms().saturating_sub(s));
    let version = ready
        .as_ref()
        .and_then(|v| v.get("version").and_then(Value::as_str))
        .unwrap_or(env!("CARGO_PKG_VERSION"));
    let runtime = ready
        .as_ref()
        .and_then(|v| v.get("runtime").cloned())
        .unwrap_or(Value::Null);
    let binary = ready
        .as_ref()
        .and_then(|v| v.get("binary").and_then(Value::as_str))
        .map(str::to_string)
        .or_else(|| {
            std::env::current_exe()
                .ok()
                .map(|p| p.display().to_string())
        });
    let source_dir = ready
        .as_ref()
        .and_then(|v| v.get("source_dir").and_then(Value::as_str))
        .map(str::to_string)
        .or_else(|| {
            std::env::var("AGENT_SOURCE_DIR")
                .ok()
                .filter(|s| !s.trim().is_empty())
        })
        .or_else(|| {
            let compiled = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
            compiled.is_dir().then(|| compiled.display().to_string())
        });

    let thread_store = ThreadStore::new(layout.threads_dir());
    let current_thread = current_addr
        .and_then(|raw| Address::try_new(raw).ok())
        .and_then(|addr| thread_store.load(&addr).ok().flatten());
    let last_served_model = current_thread
        .as_ref()
        .and_then(|t| t.last_model.clone())
        .or_else(|| latest_thread_model(layout));

    let engines: Vec<String> = discover_plugins(layout, PluginKind::Engine)
        .into_iter()
        .map(|p| p.name)
        .collect();
    let comms: Vec<String> = discover_plugins(layout, PluginKind::Comms)
        .into_iter()
        .map(|p| p.name)
        .collect();
    let tools: Vec<String> = discover_tool_plugins(layout)
        .into_iter()
        .map(|p| p.name)
        .collect();
    let memory_events = EventLog::open(layout.event_log_path()).last_seq();
    let mut candidate_files: Vec<String> = ["identity.md", "system.md", "memory.md", ".env"]
        .into_iter()
        .map(str::to_string)
        .collect();
    candidate_files.extend(collect_declared_config_files(layout));
    candidate_files.sort();
    candidate_files.dedup();
    let workspace_files: Vec<String> = candidate_files
        .into_iter()
        .filter(|name| layout.root().join(name).is_file())
        .collect();
    let env_keys = read_env_key_names(&layout.env_path());
    let workers = summarize_workers(layout);
    let active_turns = read_active_turns(layout, pid);

    json!({
        "running": pid.is_some(),
        "version": version,
        "pid": pid,
        "started_ms": started_ms,
        "uptime_ms": uptime_ms,
        "root": layout.root(),
        "runtime": runtime,
        "last_served_model": last_served_model,
        "current_addr": current_addr,
        "active_turns": active_turns,
        "self_mod": {
            "binary": binary,
            "current_symlink": fs::read_link(layout.current_bin()).ok().map(|p| p.display().to_string()),
            "previous_symlink": fs::read_link(layout.previous_bin()).ok().map(|p| p.display().to_string()),
            "can_rollback": layout.previous_bin().exists(),
            "source_dir": source_dir,
            "check_cmd": "agent ctl check",
            "promote_cmd": "agent ctl promote <new-bin> --addr \"$AGENT_ADDR\" --note \"<summary>\"",
        },
        "workspace": {
            "files": workspace_files,
            "env_keys": env_keys,
        },
        "workers": workers,
        "pending_inbox": InboxSpool::new(layout.inbox_dir()).count(),
        "threads": thread_store.count(),
        "pending_timers": TimerStore::new(layout.timers_dir()).list().map(|t| t.len()).unwrap_or(0),
        "memory_events": memory_events,
        "engine_plugins": engines,
        "comms_plugins": comms,
        "tool_plugins": tools,
    })
}

fn read_active_turns(layout: &Layout, ready_pid: Option<u64>) -> Vec<Value> {
    if ready_pid.is_none() {
        return Vec::new();
    }
    let Ok(raw) = fs::read_to_string(layout.active_turns_path()) else {
        return Vec::new();
    };
    let Ok(val) = serde_json::from_str::<Value>(&raw) else {
        return Vec::new();
    };
    if let (Some(rp), Some(ap)) = (ready_pid, val.get("pid").and_then(Value::as_u64)) {
        if rp != ap {
            return Vec::new();
        }
    }
    val.get("active")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default()
}

fn session_file_for_id(layout: &Layout, session_id: &str) -> PathBuf {
    let safe: String = session_id
        .chars()
        .filter(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_'))
        .take(64)
        .collect();
    layout.sessions_dir().join(format!("{safe}.json"))
}

fn session_file_stats(layout: &Layout, session_id: &str) -> Option<(usize, usize)> {
    let path = session_file_for_id(layout, session_id);
    let raw = fs::read_to_string(path).ok()?;
    let chars = raw.len();
    let val: Value = serde_json::from_str(&raw).ok()?;
    let msgs = val
        .get("messages")
        .and_then(Value::as_array)
        .map_or(0, Vec::len);
    Some((msgs, chars))
}

fn sessions_value(layout: &Layout, args: &[String], current_addr: Option<&str>) -> Result<Value> {
    let mut only_active = false;
    let mut limit: usize = 50;
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--active" => {
                only_active = true;
                i += 1;
            }
            "--limit" if i + 1 < args.len() => {
                limit = args[i + 1]
                    .parse::<usize>()
                    .map_err(|_| Error::msg("--limit must be a positive integer"))?
                    .clamp(1, 500);
                i += 2;
            }
            other => {
                return Err(Error::msg(format!(
                    "unknown sessions option: {other}\nusage: agent ctl sessions [--active] [--limit N]"
                )));
            }
        }
    }

    let ready_pid = fs::read_to_string(layout.ready_path())
        .ok()
        .and_then(|s| serde_json::from_str::<Value>(&s).ok())
        .and_then(|v| v.get("pid").and_then(Value::as_u64));
    let active_turns = read_active_turns(layout, ready_pid);
    let mut active_by_addr: BTreeMap<String, Value> = BTreeMap::new();
    for item in active_turns {
        if let Some(addr) = item.get("addr").and_then(Value::as_str) {
            active_by_addr.insert(addr.to_string(), item);
        }
    }

    let stored = ThreadStore::new(layout.threads_dir()).list()?;
    let mut seen: std::collections::HashSet<String> = std::collections::HashSet::new();
    let mut rows: Vec<(bool, u64, Value)> = Vec::new();

    for rec in stored {
        let addr_str = rec.addr.to_string();
        seen.insert(addr_str.clone());
        let active = active_by_addr.get(&addr_str);
        let in_flight = active.is_some();
        if only_active && !in_flight {
            continue;
        }
        let stats = rec
            .session_id
            .as_deref()
            .and_then(|sid| session_file_stats(layout, sid));
        let sort_ts = active
            .and_then(|a| a.get("started_ms").and_then(Value::as_u64))
            .unwrap_or(rec.updated_ms);
        rows.push((
            in_flight,
            sort_ts,
            json!({
                "addr": addr_str,
                "session_id": rec.session_id,
                "last_model": rec.last_model,
                "updated_ms": rec.updated_ms,
                "in_flight": in_flight,
                "in_flight_since_ms": active.and_then(|a| a.get("started_ms").and_then(Value::as_u64)),
                "in_flight_sender": active.and_then(|a| a.get("sender").and_then(Value::as_str)),
                "in_flight_preview": active.and_then(|a| a.get("prompt_preview").and_then(Value::as_str)),
                "queued": active.and_then(|a| a.get("queued").and_then(Value::as_u64)).unwrap_or(0),
                "message_count": stats.map(|(m, _)| m),
                "history_chars": stats.map(|(_, c)| c),
            }),
        ));
    }

    // Include brand-new addresses whose very first turn is currently in-flight.
    for (addr_str, active) in &active_by_addr {
        if seen.contains(addr_str) {
            continue;
        }
        let started = active
            .get("started_ms")
            .and_then(Value::as_u64)
            .unwrap_or(0);
        rows.push((
            true,
            started,
            json!({
                "addr": addr_str,
                "session_id": Value::Null,
                "last_model": Value::Null,
                "updated_ms": started,
                "in_flight": true,
                "in_flight_since_ms": started,
                "in_flight_sender": active.get("sender").and_then(Value::as_str),
                "in_flight_preview": active.get("prompt_preview").and_then(Value::as_str),
                "queued": active.get("queued").and_then(Value::as_u64).unwrap_or(0),
                "message_count": Value::Null,
                "history_chars": Value::Null,
            }),
        ));
    }

    rows.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| b.1.cmp(&a.1)));
    let total = rows.len();
    let sessions: Vec<Value> = rows.into_iter().take(limit).map(|(_, _, v)| v).collect();

    Ok(json!({
        "current_addr": current_addr,
        "active_count": active_by_addr.len(),
        "total": total,
        "sessions": sessions,
    }))
}

fn session_detail_value(layout: &Layout, args: &[String]) -> Result<Value> {
    let mut target: Option<String> = None;
    let mut tail: usize = 20;
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--tail" if i + 1 < args.len() => {
                tail = args[i + 1]
                    .parse::<usize>()
                    .map_err(|_| Error::msg("--tail must be a positive integer"))?
                    .clamp(1, 200);
                i += 2;
            }
            other if other.starts_with('-') => {
                return Err(Error::msg(format!(
                    "unknown session option: {other}\nusage: agent ctl session <addr|session_id> [--tail N]"
                )));
            }
            other => {
                if target.is_none() {
                    target = Some(other.to_string());
                } else {
                    return Err(Error::msg(
                        "usage: agent ctl session <addr|session_id> [--tail N]",
                    ));
                }
                i += 1;
            }
        }
    }
    let Some(query) = target else {
        return Err(Error::msg(
            "usage: agent ctl session <addr|session_id> [--tail N]",
        ));
    };

    let stored = ThreadStore::new(layout.threads_dir()).list()?;
    let matched_thread = stored
        .into_iter()
        .find(|t| t.addr.as_str() == query || t.session_id.as_deref() == Some(query.as_str()));

    let ready_pid = fs::read_to_string(layout.ready_path())
        .ok()
        .and_then(|s| serde_json::from_str::<Value>(&s).ok())
        .and_then(|v| v.get("pid").and_then(Value::as_u64));
    let active_turns = read_active_turns(layout, ready_pid);

    let resolved_addr = matched_thread
        .as_ref()
        .map(|t| t.addr.to_string())
        .or_else(|| {
            active_turns
                .iter()
                .find(|a| a.get("addr").and_then(Value::as_str) == Some(query.as_str()))
                .and_then(|a| a.get("addr").and_then(Value::as_str).map(str::to_string))
        })
        .or_else(|| Address::try_new(&query).ok().map(|a| a.to_string()));

    let resolved_sid = matched_thread
        .as_ref()
        .and_then(|t| t.session_id.clone())
        .or_else(|| {
            let candidate = session_file_for_id(layout, &query);
            candidate.is_file().then(|| query.clone())
        });

    let active = resolved_addr.as_deref().and_then(|addr| {
        active_turns
            .into_iter()
            .find(|a| a.get("addr").and_then(Value::as_str) == Some(addr))
    });

    let (transcript_total, transcript) = resolved_sid
        .as_deref()
        .and_then(|sid| fs::read_to_string(session_file_for_id(layout, sid)).ok())
        .and_then(|raw| serde_json::from_str::<Value>(&raw).ok())
        .and_then(|v| v.get("messages").and_then(Value::as_array).cloned())
        .map(|msgs| {
            let total = msgs.len();
            let start = total.saturating_sub(tail);
            (total, msgs[start..].to_vec())
        })
        .unwrap_or((0, Vec::new()));

    let recent_events = resolved_addr
        .as_deref()
        .map(|addr| read_recent_events_for_addr(layout, addr, tail))
        .unwrap_or_default();

    if matched_thread.is_none()
        && active.is_none()
        && transcript.is_empty()
        && recent_events.is_empty()
    {
        return Err(Error::msg(format!("session not found: {query:?}")));
    }

    Ok(json!({
        "addr": resolved_addr,
        "session_id": resolved_sid,
        "last_model": matched_thread.as_ref().and_then(|t| t.last_model.clone()),
        "updated_ms": matched_thread.as_ref().map(|t| t.updated_ms),
        "active": active,
        "transcript_total": transcript_total,
        "transcript": transcript,
        "recent_events": recent_events,
    }))
}

fn read_recent_events_for_addr(layout: &Layout, addr: &str, tail: usize) -> Vec<Value> {
    let Ok(file) = fs::File::open(layout.event_log_path()) else {
        return Vec::new();
    };
    let mut ring: VecDeque<Value> = VecDeque::with_capacity(tail);
    let reader = BufReader::new(file);
    for line in reader.lines().map_while(std::result::Result::ok) {
        if !line.contains(addr) {
            continue;
        }
        let Ok(val) = serde_json::from_str::<Value>(&line) else {
            continue;
        };
        if val.get("addr").and_then(Value::as_str) == Some(addr) {
            if ring.len() == tail {
                ring.pop_front();
            }
            ring.push_back(val);
        }
    }
    ring.into_iter().collect()
}

fn latest_thread_model(layout: &Layout) -> Option<String> {
    let entries = fs::read_dir(layout.threads_dir()).ok()?;
    let mut best: Option<(u64, String)> = None;
    for entry in entries.flatten() {
        let Ok(raw) = fs::read_to_string(entry.path()) else {
            continue;
        };
        let Ok(val) = serde_json::from_str::<Value>(&raw) else {
            continue;
        };
        let Some(model) = val.get("last_model").and_then(Value::as_str) else {
            continue;
        };
        let updated = val.get("updated_ms").and_then(Value::as_u64).unwrap_or(0);
        if best.as_ref().is_none_or(|(ts, _)| updated > *ts) {
            best = Some((updated, model.to_string()));
        }
    }
    best.map(|(_, m)| m)
}

/// Extract ONLY key names from `.env` (never values — zero secret leakage).
fn read_env_key_names(path: &std::path::Path) -> Vec<String> {
    let Ok(text) = fs::read_to_string(path) else {
        return Vec::new();
    };
    let mut keys = Vec::new();
    for line in text.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            continue;
        }
        if let Some((key, _)) = trimmed.split_once('=') {
            let k = key.trim();
            if !k.is_empty()
                && k.chars()
                    .all(|c| c.is_ascii_uppercase() || c.is_ascii_digit() || c == '_')
            {
                keys.push(k.to_string());
            }
        }
    }
    keys.sort();
    keys.dedup();
    keys
}

fn summarize_workers(layout: &Layout) -> Value {
    let dir = layout.root().join("state").join("workers");
    let Ok(entries) = fs::read_dir(&dir) else {
        return json!({ "running": 0, "blocked": 0, "total": 0 });
    };
    let (mut running, mut blocked, mut total) = (0usize, 0usize, 0usize);
    for entry in entries.flatten() {
        let meta = entry.path().join("meta.json");
        let Ok(raw) = fs::read_to_string(&meta) else {
            continue;
        };
        let Ok(val) = serde_json::from_str::<Value>(&raw) else {
            continue;
        };
        total += 1;
        match val.get("status").and_then(Value::as_str) {
            Some("running") => running += 1,
            Some("blocked") => blocked += 1,
            _ => {}
        }
    }
    json!({ "running": running, "blocked": blocked, "total": total })
}

fn wake_value(layout: &Layout, args: &[String], fallback_addr: Option<&str>) -> Result<Value> {
    let mut addr: Option<Address> = None;
    let mut every_secs: Option<u64> = None;
    let mut positional = Vec::new();
    let mut i = 0;
    while i < args.len() {
        if args[i] == "--addr" && i + 1 < args.len() {
            addr = Some(Address::try_new(&args[i + 1])?);
            i += 2;
        } else if args[i] == "--every" && i + 1 < args.len() {
            let secs = args[i + 1]
                .parse::<u64>()
                .map_err(|_| Error::msg("--every must be a positive integer (seconds)"))?;
            every_secs = Some(secs);
            i += 2;
        } else {
            positional.push(args[i].clone());
            i += 1;
        }
    }
    if positional.len() < 2 {
        return Err(Error::msg(
            "usage: agent ctl wake <delay_secs> <prompt...> [--addr <addr>] [--every <secs>]",
        ));
    }
    let delay_secs = positional[0]
        .parse::<u64>()
        .map_err(|_| Error::msg("delay_secs must be a positive integer"))?;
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

fn event_value(layout: &Layout, args: &[String], fallback_addr: Option<&str>) -> Result<Value> {
    let mut addr: Option<Address> = None;
    let mut sender = "hook".to_string();
    let mut text = String::new();
    let mut kind = EventKind::Signal;
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--addr" if i + 1 < args.len() => {
                addr = Some(Address::try_new(&args[i + 1])?);
                i += 2;
            }
            "--sender" if i + 1 < args.len() => {
                sender = args[i + 1].clone();
                i += 2;
            }
            "--text" if i + 1 < args.len() => {
                text = args[i + 1].clone();
                i += 2;
            }
            "--kind" if i + 1 < args.len() => {
                kind = match args[i + 1].as_str() {
                    "signal" => EventKind::Signal,
                    "message" => EventKind::Message,
                    other => return Err(Error::msg(format!("invalid --kind: {other}"))),
                };
                i += 2;
            }
            other if other.starts_with('-') => {
                return Err(Error::msg(format!("unknown event option: {other}")));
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
        return Err(Error::msg(
            "usage: agent ctl event --text <text> [--addr <addr>] [--sender S] [--kind signal|message]",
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
        trust: None,
        text,
        ts_ms: now_ms(),
        from_bot: false,
        ambient: false,
        addressed_to_other: false,
    })?;
    Ok(json!({ "queued": true, "path": path }))
}

fn promote_value(layout: &Layout, args: &[String], fallback_addr: Option<&str>) -> Result<Value> {
    let Some(raw_bin) = args.first() else {
        return Err(Error::msg(
            "usage: agent ctl promote <binary> [--addr <addr>] [--note <text>] [--skip-selftest] [--no-reload]",
        ));
    };
    let bin = PathBuf::from(raw_bin);
    let mut addr: Option<Address> = None;
    let mut note: Option<String> = None;
    let mut skip_selftest = false;
    let mut no_reload = false;

    let mut i = 1;
    while i < args.len() {
        match args[i].as_str() {
            "--addr" if i + 1 < args.len() => {
                addr = Some(Address::try_new(&args[i + 1])?);
                i += 2;
            }
            "--note" if i + 1 < args.len() => {
                note = Some(args[i + 1].clone());
                i += 2;
            }
            "--skip-selftest" => {
                skip_selftest = true;
                i += 1;
            }
            "--no-reload" => {
                no_reload = true;
                i += 1;
            }
            other if other.starts_with('-') => {
                return Err(Error::msg(format!("unknown promote option: {other}")));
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
    let reloaded = if !no_reload && layout.ready_path().exists() {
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

fn check_value(layout: &Layout, args: &[String]) -> Result<String> {
    let mut binary: Option<PathBuf> = None;
    let mut skip_plugins = false;
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--binary" if i + 1 < args.len() => {
                binary = Some(PathBuf::from(&args[i + 1]));
                i += 2;
            }
            "--skip-plugins" => {
                skip_plugins = true;
                i += 1;
            }
            other => {
                return Err(Error::msg(format!(
                    "unknown check option: {other}\nusage: agent ctl check [--binary <path>] [--skip-plugins]"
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
        (0, Vec::new(), validate_workspace_configs(layout))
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
    let out = Command::new(bin)
        .arg("selftest")
        .env_remove("AGENT_ROOT")
        .env_remove("AGENT_ENV_FILE")
        .env_remove("AGENT_PLUGINS_DIR")
        .output()
        .map_err(|err| format!("running candidate selftest {}: {err}", bin.display()))?;
    let stdout = String::from_utf8_lossy(&out.stdout);
    if !out.status.success() || !stdout.contains("SELFTEST_OK") {
        let stderr = String::from_utf8_lossy(&out.stderr);
        return Err(format!(
            "candidate selftest failed ({}): {}",
            out.status,
            stderr.trim()
        ));
    }
    Ok(())
}

fn validate_plugins_and_configs(layout: &Layout) -> (usize, Vec<Value>, Vec<Value>) {
    let (py_files, mut config_errors) = collect_plugin_targets(layout);
    config_errors.extend(validate_workspace_configs(layout));
    let checked = py_files.len();
    let plugin_errors = compile_python_files(&py_files);
    (checked, plugin_errors, config_errors)
}

fn collect_plugin_targets(layout: &Layout) -> (Vec<PathBuf>, Vec<Value>) {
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

    // Discovered engine, comms, and tool plugins (already deduplicated first-match-wins).
    let mut all_plugins = discover_plugins(layout, PluginKind::Engine);
    all_plugins.extend(discover_plugins(layout, PluginKind::Comms));
    all_plugins.extend(discover_tool_plugins(layout));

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

fn collect_declared_config_files(layout: &Layout) -> Vec<String> {
    let mut files = Vec::new();
    let mut plugins = discover_tool_plugins(layout);
    plugins.extend(discover_plugins(layout, PluginKind::Comms));
    plugins.extend(discover_plugins(layout, PluginKind::Engine));
    for plugin in plugins {
        if let Some(arr) = plugin
            .manifest
            .get("config_files")
            .and_then(Value::as_array)
        {
            for item in arr {
                if let Some(name) = item.as_str().map(str::trim) {
                    if !name.is_empty() && !name.contains('/') && !name.contains("..") {
                        files.push(name.to_string());
                    }
                }
            }
        }
    }
    files.sort();
    files.dedup();
    files
}

fn validate_workspace_configs(layout: &Layout) -> Vec<Value> {
    let mut errors = Vec::new();
    for name in collect_declared_config_files(layout) {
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
                if !val.is_object() {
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

fn resolve_comms_ctl(layout: &Layout, plugin_name: &str, args: Vec<String>) -> Result<CtlDispatch> {
    let plugin = find_plugin(layout, PluginKind::Comms, plugin_name)?;
    let ctl = plugin.entrypoint("ctl").ok_or_else(|| {
        Error::msg(format!(
            "comms plugin {plugin_name:?} does not provide a `ctl` entrypoint"
        ))
    })?;
    Ok(CtlDispatch::Plugin { program: ctl, args })
}

fn is_valid_tool_name(name: &str) -> bool {
    !name.is_empty()
        && !matches!(name, "engines" | "comms" | "lib")
        && name
            .chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-' || c == '_')
}

fn exec_plugin_ctl(layout: &Layout, ctl: &std::path::Path, args: &[String]) -> Result<()> {
    let mut cmd = Command::new(ctl);
    cmd.args(args).env("AGENT_ROOT", layout.root());
    if std::env::var_os("AGENT_BIN").is_none() {
        if let Ok(exe) = std::env::current_exe() {
            cmd.env("AGENT_BIN", exe);
        }
    }
    let err = cmd.exec();
    Err(Error::msg(format!("executing {}: {err}", ctl.display())))
}

fn default_addr(fallback_scope: &str, explicit_addr: Option<&str>) -> Result<Address> {
    if let Some(raw) = explicit_addr.filter(|v| !v.trim().is_empty()) {
        return Address::try_new(raw);
    }
    if let Some(raw) = std::env::var("AGENT_ADDR")
        .ok()
        .filter(|v| !v.trim().is_empty())
    {
        return Address::try_new(raw);
    }
    Ok(Address::system(fallback_scope))
}

fn find_non_executable_tool_ctl(layout: &Layout, name: &str) -> Option<PathBuf> {
    for base in layout.plugin_search_dirs() {
        let candidate = base.join(name).join("ctl");
        if let Ok(meta) = fs::metadata(&candidate) {
            if meta.is_file() && (meta.permissions().mode() & 0o111 == 0) {
                return Some(candidate);
            }
        }
    }
    None
}

fn suggest_tool_plugin_for_subcommand(layout: &Layout, subcmd: &str) -> Option<String> {
    for plugin in discover_tool_plugins(layout) {
        if let Some(cmds) = plugin.manifest.get("commands").and_then(Value::as_array) {
            if cmds.iter().any(|c| c.as_str() == Some(subcmd)) {
                return Some(plugin.name);
            }
        }
    }
    None
}

fn ctl_usage(layout: &Layout) -> String {
    let mut out = String::from(
        "Usage: agent ctl <command>\n\
         Commands:\n  \
           status                                            Show live self-introspection, active turns & plugins\n  \
           sessions [--active] [--limit N]                   List all active & recent sessions across all threads\n  \
           session <addr|session_id> [--tail N]              Inspect any session's live state, transcript & events\n  \
           check [--binary <path>] [--skip-plugins]          Verify binary selftest, Python plugins & JSON configs\n  \
           send <addr> <text...>                             Send via comms plugin ctl\n  \
           read <addr> [--limit N] [--cursor C]              Read history via comms plugin ctl\n  \
           who <plugin>                                      List contacts/peers via comms plugin ctl\n  \
           comms <plugin> <args...>                          Invoke arbitrary comms plugin ctl\n  \
           <tool> <args...>                                  Invoke any discovered tool plugin (`agent plugins`)\n  \
           wake <delay_secs> <prompt...> [--addr A] [--every S]  Schedule one-shot or recurring wake-up\n  \
           timers                                            List pending wake-ups\n  \
           cancel-timer <id>                                 Cancel a pending wake-up\n  \
           event --text <text> [--addr <addr>] [--sender S]  Drop an event directly into state/inbox/\n  \
           reload                                            Trigger graceful kernel reload\n  \
           promote <bin> [--addr A] [--note N] [--no-reload] Verify, stage binary and reload under Layer 0",
    );
    let tools = discover_tool_plugins(layout);
    if !tools.is_empty() {
        out.push_str("\nTool plugins (`agent ctl <tool> <cmd>`):");
        for plugin in tools {
            let cmds: Vec<&str> = plugin
                .manifest
                .get("commands")
                .and_then(Value::as_array)
                .map(|arr| arr.iter().filter_map(Value::as_str).collect())
                .unwrap_or_default();
            if cmds.is_empty() {
                let desc = plugin
                    .manifest
                    .get("description")
                    .and_then(Value::as_str)
                    .unwrap_or("tool plugin");
                out.push_str(&format!("\n  {:<16} {desc}", plugin.name));
            } else {
                out.push_str(&format!("\n  {:<16} {}", plugin.name, cmds.join(" | ")));
            }
        }
    }
    out
}
