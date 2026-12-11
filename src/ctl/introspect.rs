//! Live self-introspection and working-memory curation (`status`, `daemons`, `sessions`, `session`).

use super::next_flag_value;
use super::ops::collect_declared_config_files_from;
use crate::error::{Error, Result};
use crate::store::{
    create_private_dirs, discover_plugins, discover_tool_plugins, host_name, is_pid_alive, next_id,
    now_ms, parse_env_file, write_json_atomic, Address, EventLog, InboxSpool, Layout, PluginKind,
    ThreadRecord, ThreadStore, TimerStore,
};
use serde_json::{json, Value};
use std::collections::{BTreeMap, HashSet, VecDeque};
use std::fs;
use std::io::{Read, Seek, SeekFrom};
use std::path::PathBuf;

const TAIL_SCAN_CHUNK_BYTES: usize = 64 * 1024;

fn live_ready_snapshot(layout: &Layout) -> Option<(u64, Value)> {
    let val: Value = fs::read_to_string(layout.ready_path())
        .ok()
        .and_then(|s| serde_json::from_str(&s).ok())?;
    let pid = val.get("pid").and_then(Value::as_u64)?;
    let pid32 = u32::try_from(pid).ok()?;
    is_pid_alive(pid32).then_some((pid, val))
}

pub(super) fn status_value(layout: &Layout, current_addr: Option<&str>) -> Value {
    let live_ready = live_ready_snapshot(layout);
    let pid = live_ready.as_ref().map(|(p, _)| *p);
    let ready = live_ready.as_ref().map(|(_, v)| v);
    let started_ms = ready.and_then(|v| v.get("started_ms").and_then(Value::as_u64));
    let uptime_ms = started_ms.map(|s| now_ms().saturating_sub(s));
    let version = ready
        .and_then(|v| v.get("version").and_then(Value::as_str))
        .unwrap_or(env!("CARGO_PKG_VERSION"));
    let runtime = ready
        .and_then(|v| v.get("runtime").cloned())
        .unwrap_or(Value::Null);
    let name = ready
        .and_then(|v| v.get("name").and_then(Value::as_str))
        .map(str::to_string)
        .or_else(|| layout.resolve_env(&["KRILL_NAME"]));
    let host = ready
        .and_then(|v| v.get("host").cloned())
        .unwrap_or_else(|| {
            json!({
                "hostname": host_name(),
                "os": std::env::consts::OS,
                "arch": std::env::consts::ARCH,
            })
        });
    let workdir = ready
        .and_then(|v| v.get("workdir").cloned())
        .unwrap_or_else(|| json!(layout.resolve_workdir()));
    let subagents = ready
        .and_then(|v| v.get("subagents").cloned())
        .unwrap_or_else(|| layout.subagent_config());
    let binary = ready
        .and_then(|v| v.get("binary").and_then(Value::as_str))
        .map(str::to_string)
        .or_else(|| {
            std::env::current_exe()
                .ok()
                .map(|p| p.display().to_string())
        });
    let source_dir = ready
        .and_then(|v| v.get("source_dir").and_then(Value::as_str))
        .map(str::to_string)
        .or_else(|| {
            std::env::var("KRILL_SOURCE_DIR")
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

    let engine_plugins = discover_plugins(layout, PluginKind::Engine);
    let comms_plugins = discover_plugins(layout, PluginKind::Comms);
    let tool_plugins = discover_tool_plugins(layout);
    let engines: Vec<String> = engine_plugins.iter().map(|p| p.name.clone()).collect();
    let comms: Vec<String> = comms_plugins.iter().map(|p| p.name.clone()).collect();
    let tools: Vec<String> = tool_plugins.iter().map(|p| p.name.clone()).collect();

    let mut all_plugins = engine_plugins;
    all_plugins.extend(comms_plugins);
    all_plugins.extend(tool_plugins);

    let memory_events = EventLog::open(layout.event_log_path()).last_seq();
    let mut candidate_files: Vec<String> = [
        "identity.md",
        "system.md",
        "memory.md",
        "daemons.json",
        ".env",
    ]
    .into_iter()
    .map(str::to_string)
    .collect();
    candidate_files.extend(collect_declared_config_files_from(&all_plugins));
    candidate_files.sort();
    candidate_files.dedup();
    let workspace_files: Vec<String> = candidate_files
        .into_iter()
        .filter(|name| layout.root().join(name).is_file())
        .collect();
    let env_keys: Vec<String> = parse_env_file(&layout.env_path()).into_keys().collect();
    let workers = summarize_workers(layout);
    let active_turns = read_active_turns(layout, pid);
    let daemons = read_daemons_snapshot(layout);

    let current_target = fs::read_link(layout.current_bin()).ok();
    let previous_target = fs::read_link(layout.previous_bin()).ok();
    let can_rollback = previous_target.as_ref().is_some_and(|prev| {
        current_target.as_ref() != Some(prev) && layout.previous_bin().exists()
    });

    json!({
        "running": pid.is_some(),
        "version": version,
        "name": name,
        "host": host,
        "pid": pid,
        "started_ms": started_ms,
        "uptime_ms": uptime_ms,
        "root": layout.root(),
        "workdir": workdir,
        "runtime": runtime,
        "subagents": subagents,
        "last_served_model": last_served_model,
        "current_addr": current_addr,
        "active_turns": active_turns,
        "daemons": daemons,
        "self_mod": {
            "binary": binary,
            "current_symlink": current_target.map(|p| p.display().to_string()),
            "previous_symlink": previous_target.map(|p| p.display().to_string()),
            "can_rollback": can_rollback,
            "source_dir": source_dir,
            "check_cmd": "krill ctl check",
            "promote_cmd": "krill ctl promote <new-bin> --addr \"$KRILL_ADDR\" --note \"<summary>\"",
        },
        "workspace": {
            "files": workspace_files,
            "env_keys": env_keys,
        },
        "workers": workers,
        "pending_inbox": InboxSpool::new(layout.inbox_dir()).count(),
        "threads": thread_store.count(),
        "pending_timers": TimerStore::new(layout.timers_dir()).count(),
        "memory_events": memory_events,
        "engine_plugins": engines,
        "comms_plugins": comms,
        "tool_plugins": tools,
    })
}

pub(super) fn daemons_value(layout: &Layout) -> Value {
    let snap = read_daemons_snapshot(layout);
    let daemons = snap
        .get("daemons")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    json!({
        "supervisor_pid": snap.get("supervisor_pid").cloned().unwrap_or(Value::Null),
        "updated_ms": snap.get("updated_ms").cloned().unwrap_or(Value::Null),
        "config_path": layout.daemons_config_path(),
        "logs_dir": layout.logs_dir(),
        "count": daemons.len(),
        "daemons": daemons,
    })
}

fn read_daemons_snapshot(layout: &Layout) -> Value {
    let Some(val) = fs::read_to_string(layout.daemons_state_path())
        .ok()
        .and_then(|s| serde_json::from_str::<Value>(&s).ok())
    else {
        return json!({ "supervisor_pid": Value::Null, "daemons": [] });
    };
    let sup_alive = val
        .get("supervisor_pid")
        .and_then(Value::as_u64)
        .and_then(|p| u32::try_from(p).ok())
        .is_some_and(is_pid_alive);
    if !sup_alive {
        return json!({ "supervisor_pid": Value::Null, "daemons": [] });
    }
    val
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

struct SessionStats {
    msgs: usize,
    chars: usize,
    usage: Option<Value>,
}

fn session_file_stats(layout: &Layout, session_id: &str) -> Option<SessionStats> {
    let path = layout.session_path(session_id);
    let raw = fs::read_to_string(path).ok()?;
    let chars = raw.len();
    let val: Value = serde_json::from_str(&raw).ok()?;
    let msgs = val
        .get("messages")
        .and_then(Value::as_array)
        .map_or(0, Vec::len);
    let usage = val.get("usage").filter(|u| !u.is_null()).cloned();
    Some(SessionStats { msgs, chars, usage })
}

enum SessionCandidate {
    Stored {
        rec: ThreadRecord,
        active: Option<Value>,
    },
    ActiveOnly {
        addr: String,
        active: Value,
    },
}

pub(super) fn sessions_value(
    layout: &Layout,
    args: &[String],
    current_addr: Option<&str>,
) -> Result<Value> {
    let mut only_active = false;
    let mut limit: usize = 50;
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--active" => {
                only_active = true;
                i += 1;
            }
            "--limit" => {
                let val = next_flag_value(args, &mut i, "--limit")?;
                limit = val
                    .parse::<usize>()
                    .map_err(|_| Error::invalid_input("--limit must be a positive integer"))?
                    .clamp(1, 500);
            }
            other => {
                return Err(Error::invalid_input(format!(
                    "unknown sessions option: {other}\nusage: krill ctl sessions [--active] [--limit N]"
                )));
            }
        }
    }

    let ready_pid = live_ready_snapshot(layout).map(|(p, _)| p);
    let active_turns = read_active_turns(layout, ready_pid);
    let mut active_by_addr: BTreeMap<String, Value> = BTreeMap::new();
    for item in active_turns {
        if let Some(addr) = item.get("addr").and_then(Value::as_str) {
            active_by_addr.insert(addr.to_string(), item);
        }
    }

    let stored = ThreadStore::new(layout.threads_dir()).list()?;
    let mut seen: HashSet<String> = HashSet::new();
    let mut candidates: Vec<(bool, u64, SessionCandidate)> = Vec::new();

    for rec in stored {
        let addr_str = rec.addr.to_string();
        seen.insert(addr_str.clone());
        let active = active_by_addr.get(&addr_str).cloned();
        let in_flight = active.is_some();
        if only_active && !in_flight {
            continue;
        }
        let sort_ts = active
            .as_ref()
            .and_then(|a| a.get("started_ms").and_then(Value::as_u64))
            .unwrap_or(rec.updated_ms);
        candidates.push((in_flight, sort_ts, SessionCandidate::Stored { rec, active }));
    }

    for (addr_str, active) in &active_by_addr {
        if seen.contains(addr_str) {
            continue;
        }
        let started = active
            .get("started_ms")
            .and_then(Value::as_u64)
            .unwrap_or(0);
        candidates.push((
            true,
            started,
            SessionCandidate::ActiveOnly {
                addr: addr_str.clone(),
                active: active.clone(),
            },
        ));
    }

    // Sort and apply `--limit` BEFORE reading potentially large session transcript JSONs.
    candidates.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| b.1.cmp(&a.1)));
    let total = candidates.len();
    let sessions: Vec<Value> = candidates
        .into_iter()
        .take(limit)
        .map(|(_, _, item)| match item {
            SessionCandidate::Stored { rec, active } => {
                let in_flight = active.is_some();
                let stats = rec
                    .session_id
                    .as_deref()
                    .and_then(|sid| session_file_stats(layout, sid));
                json!({
                    "addr": rec.addr,
                    "session_id": rec.session_id,
                    "last_model": rec.last_model,
                    "updated_ms": rec.updated_ms,
                    "in_flight": in_flight,
                    "in_flight_since_ms": active.as_ref().and_then(|a| a.get("started_ms").and_then(Value::as_u64)),
                    "in_flight_sender": active.as_ref().and_then(|a| a.get("sender").and_then(Value::as_str)),
                    "in_flight_trust": active.as_ref().and_then(|a| a.get("trust").and_then(Value::as_str)),
                    "in_flight_preview": active.as_ref().and_then(|a| a.get("prompt_preview").and_then(Value::as_str)),
                    "queued": active.as_ref().and_then(|a| a.get("queued").and_then(Value::as_u64)).unwrap_or(0),
                    "message_count": stats.as_ref().map(|s| s.msgs),
                    "history_chars": stats.as_ref().map(|s| s.chars),
                    "usage": stats.and_then(|s| s.usage).or(rec.usage),
                })
            }
            SessionCandidate::ActiveOnly { addr, active } => {
                let started = active
                    .get("started_ms")
                    .and_then(Value::as_u64)
                    .unwrap_or(0);
                json!({
                    "addr": addr,
                    "session_id": Value::Null,
                    "last_model": Value::Null,
                    "updated_ms": started,
                    "in_flight": true,
                    "in_flight_since_ms": started,
                    "in_flight_sender": active.get("sender").and_then(Value::as_str),
                    "in_flight_trust": active.get("trust").and_then(Value::as_str),
                    "in_flight_preview": active.get("prompt_preview").and_then(Value::as_str),
                    "queued": active.get("queued").and_then(Value::as_u64).unwrap_or(0),
                    "message_count": Value::Null,
                    "history_chars": Value::Null,
                    "usage": Value::Null,
                })
            }
        })
        .collect();

    Ok(json!({
        "current_addr": current_addr,
        "active_count": active_by_addr.len(),
        "total": total,
        "sessions": sessions,
    }))
}

/// Dispatch `krill ctl session <reset|compact|fork|addr|id ...>`.
pub(super) fn session_command_value(layout: &Layout, args: &[String]) -> Result<Value> {
    match args.first().map(String::as_str) {
        Some("reset") => session_reset_value(layout, &args[1..]),
        Some("compact") => session_compact_value(layout, &args[1..]),
        Some("fork") => session_fork_value(layout, &args[1..]),
        _ => session_detail_value(layout, args),
    }
}

fn session_reset_value(layout: &Layout, args: &[String]) -> Result<Value> {
    let Some(raw_addr) = args.first() else {
        return Err(Error::invalid_input(
            "usage: krill ctl session reset <addr>",
        ));
    };
    let addr = Address::try_new(raw_addr)?;
    let previous_sid = ThreadStore::new(layout.threads_dir()).reset_session(&addr)?;
    Ok(json!({
        "reset": true,
        "addr": addr,
        "previous_session_id": previous_sid,
    }))
}

fn session_compact_value(layout: &Layout, args: &[String]) -> Result<Value> {
    if args.len() < 2 {
        return Err(Error::invalid_input(
            "usage: krill ctl session compact <addr> <summary...>",
        ));
    }
    let addr = Address::try_new(&args[0])?;
    let summary = args[1..].join(" ");
    if summary.trim().is_empty() {
        return Err(Error::invalid_input("compact summary must be non-empty"));
    }

    let store = ThreadStore::new(layout.threads_dir());
    let prev = store.load(&addr)?;
    let prev_sid = prev.as_ref().and_then(|r| r.session_id.clone());
    if let Some(eng) = prev.as_ref().and_then(|r| r.engine.as_deref()) {
        if !matches!(eng, "openai" | "anthropic") {
            return Err(Error::msg(format!(
                "session compact is only supported for native API sessions (thread {addr} uses {eng:?}); use `krill ctl session reset {addr}` instead"
            )));
        }
    }
    let prev_val: Option<Value> = prev_sid
        .as_deref()
        .and_then(|sid| fs::read_to_string(layout.session_path(sid)).ok())
        .and_then(|raw| serde_json::from_str::<Value>(&raw).ok());
    if prev_sid.is_some() && prev_val.is_none() {
        return Err(Error::msg(format!(
            "session compact requires a native session file in state/sessions/ (none found for {addr}); use `krill ctl session reset {addr}` for CLI sessions"
        )));
    }
    let prev_system = prev_val
        .as_ref()
        .and_then(|v| v.get("system").and_then(Value::as_str))
        .map(str::to_string);
    // Prefer recorded engine kind over message-shape sniffing so empty Anthropic sessions format cleanly.
    let is_anthropic = match prev.as_ref().and_then(|r| r.engine.as_deref()) {
        Some("anthropic") => true,
        Some("openai") => false,
        _ => prev_val
            .as_ref()
            .and_then(|v| v.get("messages").and_then(Value::as_array))
            .and_then(|arr| arr.first())
            .and_then(|m| m.get("content"))
            .is_some_and(Value::is_array),
    };

    let checkpoint_user = "[Context checkpoint curated by agent; full verbatim history remains in L2 state/memory/events.jsonl.]";
    let messages = if is_anthropic {
        vec![
            json!({ "role": "user", "content": [{ "type": "text", "text": checkpoint_user }] }),
            json!({ "role": "assistant", "content": [{ "type": "text", "text": summary }] }),
        ]
    } else {
        vec![
            json!({ "role": "user", "content": checkpoint_user }),
            json!({ "role": "assistant", "content": summary }),
        ]
    };

    let new_sid = next_id("api");
    create_private_dirs(&layout.sessions_dir())?;
    let new_path = layout.session_path(&new_sid);
    write_json_atomic(
        &new_path,
        &json!({
            "system": prev_system,
            "messages": messages,
            "compacted_from": prev_sid,
            "compacted_ms": now_ms(),
        }),
    )?;
    let next_rev = prev.as_ref().map_or(1, |r| r.revision.saturating_add(1));
    store.save(&ThreadRecord {
        addr: addr.clone(),
        session_id: Some(new_sid.clone()),
        last_model: prev.as_ref().and_then(|r| r.last_model.clone()),
        updated_ms: now_ms(),
        usage: prev.as_ref().and_then(|r| r.usage.clone()),
        revision: next_rev,
        engine: prev.as_ref().and_then(|r| r.engine.clone()),
        prompt_hash: prev.and_then(|r| r.prompt_hash),
    })?;
    Ok(json!({
        "compacted": true,
        "addr": addr,
        "previous_session_id": prev_sid,
        "session_id": new_sid,
        "summary_chars": summary.chars().count(),
    }))
}

fn session_fork_value(layout: &Layout, args: &[String]) -> Result<Value> {
    if args.len() != 2 {
        return Err(Error::invalid_input(
            "usage: krill ctl session fork <src-addr> <dst-addr>",
        ));
    }
    let src_addr = Address::try_new(&args[0])?;
    let dst_addr = Address::try_new(&args[1])?;
    let store = ThreadStore::new(layout.threads_dir());
    let src_rec = store
        .load(&src_addr)?
        .ok_or_else(|| Error::msg(format!("source thread not found: {src_addr}")))?;
    let src_sid = src_rec
        .session_id
        .as_deref()
        .ok_or_else(|| Error::msg(format!("source thread {src_addr} has no active session")))?;
    let src_path = layout.session_path(src_sid);
    let raw = fs::read_to_string(&src_path).map_err(|err| {
        Error::io(
            format!("reading source session {}", src_path.display()),
            err,
        )
    })?;
    let mut payload: Value = serde_json::from_str(&raw)
        .map_err(|err| Error::json(format!("parsing {}", src_path.display()), err))?;
    if let Some(obj) = payload.as_object_mut() {
        obj.insert("forked_from".into(), json!(src_sid));
        obj.insert("forked_from_addr".into(), json!(src_addr));
        obj.insert("forked_ms".into(), json!(now_ms()));
        obj.remove("usage");
    }

    let new_sid = next_id("api");
    create_private_dirs(&layout.sessions_dir())?;
    write_json_atomic(&layout.session_path(&new_sid), &payload)?;
    let dst_prev = store.load(&dst_addr)?;
    let next_rev = dst_prev
        .as_ref()
        .map_or(1, |r| r.revision.saturating_add(1));
    store.save(&ThreadRecord {
        addr: dst_addr.clone(),
        session_id: Some(new_sid.clone()),
        last_model: src_rec.last_model,
        updated_ms: now_ms(),
        usage: None,
        revision: next_rev,
        engine: src_rec.engine,
        prompt_hash: src_rec.prompt_hash,
    })?;
    Ok(json!({
        "forked": true,
        "src_addr": src_addr,
        "dst_addr": dst_addr,
        "src_session_id": src_sid,
        "session_id": new_sid,
    }))
}

fn session_detail_value(layout: &Layout, args: &[String]) -> Result<Value> {
    let mut target: Option<String> = None;
    let mut tail: usize = 20;
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--tail" => {
                let val = next_flag_value(args, &mut i, "--tail")?;
                tail = val
                    .parse::<usize>()
                    .map_err(|_| Error::invalid_input("--tail must be a positive integer"))?
                    .clamp(1, 200);
            }
            other if other.starts_with('-') => {
                return Err(Error::invalid_input(format!(
                    "unknown session option: {other}\nusage: krill ctl session <addr|session_id> [--tail N]"
                )));
            }
            other => {
                if target.is_none() {
                    target = Some(other.to_string());
                } else {
                    return Err(Error::invalid_input(
                        "usage: krill ctl session <addr|session_id> [--tail N]",
                    ));
                }
                i += 1;
            }
        }
    }
    let Some(query) = target else {
        return Err(Error::invalid_input(
            "usage: krill ctl session <addr|session_id> [--tail N] | reset <addr> | compact <addr> <summary> | fork <src> <dst>",
        ));
    };

    let thread_store = ThreadStore::new(layout.threads_dir());
    // Direct O(1) lookup when `query` is an address before falling back to scanning all threads by session_id.
    let matched_thread = if let Ok(addr) = Address::try_new(&query) {
        thread_store.load(&addr).ok().flatten()
    } else {
        None
    }
    .or_else(|| {
        thread_store.list().ok().and_then(|all| {
            all.into_iter()
                .find(|t| t.session_id.as_deref() == Some(query.as_str()))
        })
    });

    let ready_pid = live_ready_snapshot(layout).map(|(p, _)| p);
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
            let candidate = layout.session_path(&query);
            candidate.is_file().then(|| query.clone())
        });

    let active = resolved_addr.as_deref().and_then(|addr| {
        active_turns
            .into_iter()
            .find(|a| a.get("addr").and_then(Value::as_str) == Some(addr))
    });

    let session_json: Option<(usize, Value)> = resolved_sid
        .as_deref()
        .and_then(|sid| fs::read_to_string(layout.session_path(sid)).ok())
        .and_then(|raw| {
            let len = raw.len();
            serde_json::from_str::<Value>(&raw).ok().map(|v| (len, v))
        });
    let history_chars = session_json.as_ref().map(|(len, _)| *len);
    let usage = session_json
        .as_ref()
        .and_then(|(_, v)| v.get("usage").filter(|u| !u.is_null()).cloned())
        .or_else(|| matched_thread.as_ref().and_then(|t| t.usage.clone()));
    let (transcript_total, transcript) = session_json
        .as_ref()
        .and_then(|(_, v)| v.get("messages").and_then(Value::as_array))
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
        "history_chars": history_chars,
        "usage": usage,
        "active": active,
        "transcript_total": transcript_total,
        "transcript": transcript,
        "recent_events": recent_events,
    }))
}

/// Read the last `tail` JSONL records matching `addr` by scanning fixed 64 KiB chunks backward
/// from EOF (zero overlapping re-reads, O(chunk) RAM regardless of `events.jsonl` size).
fn read_recent_events_for_addr(layout: &Layout, addr: &str, tail: usize) -> Vec<Value> {
    if tail == 0 {
        return Vec::new();
    }
    let Ok(mut file) = fs::File::open(layout.event_log_path()) else {
        return Vec::new();
    };
    let Ok(meta) = file.metadata() else {
        return Vec::new();
    };
    let mut pos = meta.len();
    if pos == 0 {
        return Vec::new();
    }
    let needle = serde_json::to_string(addr).unwrap_or_else(|_| format!("\"{addr}\""));
    let mut found: VecDeque<Value> = VecDeque::with_capacity(tail);
    let mut carry: Vec<u8> = Vec::new();

    while pos > 0 && found.len() < tail {
        let to_read = usize::try_from(pos.min(TAIL_SCAN_CHUNK_BYTES as u64)).unwrap_or(0);
        pos -= to_read as u64;
        if file.seek(SeekFrom::Start(pos)).is_err() {
            break;
        }
        let mut chunk = vec![0u8; to_read];
        if file.read_exact(&mut chunk).is_err() {
            break;
        }
        if !carry.is_empty() {
            chunk.extend_from_slice(&carry);
            carry.clear();
        }
        let mut slice: &[u8] = &chunk;
        if pos > 0 {
            if let Some(nl) = slice.iter().position(|&b| b == b'\n') {
                carry.extend_from_slice(&slice[..nl]);
                slice = &slice[nl + 1..];
            } else {
                carry = chunk;
                continue;
            }
        }
        for raw_line in slice.rsplit(|&b| b == b'\n') {
            if raw_line.is_empty() {
                continue;
            }
            let Ok(line) = std::str::from_utf8(raw_line) else {
                continue;
            };
            if !line.contains(&needle) {
                continue;
            }
            if let Ok(val) = serde_json::from_str::<Value>(line) {
                if val.get("addr").and_then(Value::as_str) == Some(addr) {
                    found.push_front(val);
                    if found.len() >= tail {
                        break;
                    }
                }
            }
        }
    }
    if found.len() < tail && !carry.is_empty() {
        if let Ok(line) = std::str::from_utf8(&carry) {
            if line.contains(&needle) {
                if let Ok(val) = serde_json::from_str::<Value>(line) {
                    if val.get("addr").and_then(Value::as_str) == Some(addr) {
                        found.push_front(val);
                    }
                }
            }
        }
    }
    found.into_iter().collect()
}

fn latest_thread_model(layout: &Layout) -> Option<String> {
    let entries = fs::read_dir(layout.threads_dir()).ok()?;
    let mut best: Option<(u64, String)> = None;
    for entry in entries.flatten() {
        let path = entry.path();
        if path.extension().and_then(|e| e.to_str()) != Some("json") {
            continue;
        }
        let Ok(raw) = fs::read_to_string(&path) else {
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::{EventKind, LogDirection, NewMemoryEntry};

    #[test]
    fn read_recent_events_backward_chunk_scan_returns_exact_chronological_tail() {
        let dir = std::env::temp_dir().join(format!("krill-introspect-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let layout = Layout::new(dir.clone());
        layout.ensure_dirs().expect("dirs");
        let log = EventLog::open(layout.event_log_path());
        let a1 = Address::try_new("cli:a1").expect("a1");
        let a2 = Address::try_new("cli:a2").expect("a2");
        let filler = "z".repeat(4_000);
        for i in 0..40u64 {
            let target = if i % 4 == 0 { &a1 } else { &a2 };
            log.append(NewMemoryEntry {
                addr: target,
                direction: LogDirection::In,
                kind: EventKind::Message,
                sender: "u",
                trust: None,
                session_id: None,
                model: None,
                text: &format!("msg-{i}-{filler}"),
                ts_ms: 1_000 + i,
            })
            .expect("append");
        }
        let tail = read_recent_events_for_addr(&layout, "cli:a1", 3);
        assert_eq!(tail.len(), 3);
        let texts: Vec<&str> = tail
            .iter()
            .filter_map(|v| v.get("text").and_then(Value::as_str))
            .collect();
        assert!(texts[0].starts_with("msg-28-"));
        assert!(texts[1].starts_with("msg-32-"));
        assert!(texts[2].starts_with("msg-36-"));
        let _ = fs::remove_dir_all(&dir);
    }
}
