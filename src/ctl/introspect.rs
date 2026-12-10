//! Live self-introspection and working-memory curation (`status`, `daemons`, `sessions`, `session`).

use super::ops::collect_declared_config_files;
use crate::error::{Error, Result};
use crate::store::{
    create_private_dirs, discover_plugins, discover_tool_plugins, next_id, now_ms,
    write_json_atomic, Address, EventLog, InboxSpool, Layout, PluginKind, ThreadRecord,
    ThreadStore, TimerStore,
};
use serde_json::{json, Value};
use std::collections::{BTreeMap, HashSet, VecDeque};
use std::fs;
use std::path::{Path, PathBuf};

pub(super) fn status_value(layout: &Layout, current_addr: Option<&str>) -> Value {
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
    let daemons = read_daemons_snapshot(layout);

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
        "daemons": daemons,
        "self_mod": {
            "binary": binary,
            "current_symlink": fs::read_link(layout.current_bin()).ok().map(|p| p.display().to_string()),
            "previous_symlink": fs::read_link(layout.previous_bin()).ok().map(|p| p.display().to_string()),
            "can_rollback": layout.previous_bin().exists(),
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
        "pending_timers": TimerStore::new(layout.timers_dir()).list().map(|t| t.len()).unwrap_or(0),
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
    fs::read_to_string(layout.daemons_state_path())
        .ok()
        .and_then(|s| serde_json::from_str::<Value>(&s).ok())
        .unwrap_or_else(|| json!({ "supervisor_pid": Value::Null, "daemons": [] }))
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

struct SessionStats {
    msgs: usize,
    chars: usize,
    usage: Option<Value>,
}

fn session_file_stats(layout: &Layout, session_id: &str) -> Option<SessionStats> {
    let path = session_file_for_id(layout, session_id);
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
            "--limit" if i + 1 < args.len() => {
                limit = args[i + 1]
                    .parse::<usize>()
                    .map_err(|_| Error::msg("--limit must be a positive integer"))?
                    .clamp(1, 500);
                i += 2;
            }
            other => {
                return Err(Error::msg(format!(
                    "unknown sessions option: {other}\nusage: krill ctl sessions [--active] [--limit N]"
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
    let mut seen: HashSet<String> = HashSet::new();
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
                "in_flight_trust": active.and_then(|a| a.get("trust").and_then(Value::as_str)),
                "in_flight_preview": active.and_then(|a| a.get("prompt_preview").and_then(Value::as_str)),
                "queued": active.and_then(|a| a.get("queued").and_then(Value::as_u64)).unwrap_or(0),
                "message_count": stats.as_ref().map(|s| s.msgs),
                "history_chars": stats.as_ref().map(|s| s.chars),
                "usage": stats.and_then(|s| s.usage).or_else(|| rec.usage.clone()),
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
                "in_flight_trust": active.get("trust").and_then(Value::as_str),
                "in_flight_preview": active.get("prompt_preview").and_then(Value::as_str),
                "queued": active.get("queued").and_then(Value::as_u64).unwrap_or(0),
                "message_count": Value::Null,
                "history_chars": Value::Null,
                "usage": Value::Null,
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
        return Err(Error::msg("usage: krill ctl session reset <addr>"));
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
        return Err(Error::msg(
            "usage: krill ctl session compact <addr> <summary...>",
        ));
    }
    let addr = Address::try_new(&args[0])?;
    let summary = args[1..].join(" ");
    if summary.trim().is_empty() {
        return Err(Error::msg("compact summary must be non-empty"));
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
        .and_then(|sid| fs::read_to_string(session_file_for_id(layout, sid)).ok())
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
    // Preserve wire format (Anthropic array content vs OpenAI string content) if detectable.
    let is_anthropic = prev_val
        .as_ref()
        .and_then(|v| v.get("messages").and_then(Value::as_array))
        .and_then(|arr| arr.first())
        .and_then(|m| m.get("content"))
        .is_some_and(Value::is_array);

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

    // Always mint a fresh session_id so any running kernel picks up the compacted context cleanly
    // without stale RAM cache collisions, while preserving the old session file for forensics.
    let new_sid = next_id("api");
    create_private_dirs(&layout.sessions_dir())?;
    let new_path = session_file_for_id(layout, &new_sid);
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
        engine: prev.and_then(|r| r.engine),
    })?;
    Ok(json!({
        "compacted": true,
        "addr": addr,
        "previous_session_id": prev_sid,
        "session_id": new_sid,
        "summary_chars": summary.len(),
    }))
}

fn session_fork_value(layout: &Layout, args: &[String]) -> Result<Value> {
    if args.len() != 2 {
        return Err(Error::msg(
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
    let src_path = session_file_for_id(layout, src_sid);
    let raw = fs::read_to_string(&src_path).map_err(|err| {
        Error::io(
            format!("reading source session {}", src_path.display()),
            err,
        )
    })?;
    let mut payload: Value = serde_json::from_str(&raw)?;
    if let Some(obj) = payload.as_object_mut() {
        obj.insert("forked_from".into(), json!(src_sid));
        obj.insert("forked_from_addr".into(), json!(src_addr));
        obj.insert("forked_ms".into(), json!(now_ms()));
        // Reset cumulative usage on the fork so summing thread usage never double-counts parent spend.
        obj.remove("usage");
    }

    let new_sid = next_id("api");
    create_private_dirs(&layout.sessions_dir())?;
    write_json_atomic(&session_file_for_id(layout, &new_sid), &payload)?;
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
            "--tail" if i + 1 < args.len() => {
                tail = args[i + 1]
                    .parse::<usize>()
                    .map_err(|_| Error::msg("--tail must be a positive integer"))?
                    .clamp(1, 200);
                i += 2;
            }
            other if other.starts_with('-') => {
                return Err(Error::msg(format!(
                    "unknown session option: {other}\nusage: krill ctl session <addr|session_id> [--tail N]"
                )));
            }
            other => {
                if target.is_none() {
                    target = Some(other.to_string());
                } else {
                    return Err(Error::msg(
                        "usage: krill ctl session <addr|session_id> [--tail N]",
                    ));
                }
                i += 1;
            }
        }
    }
    let Some(query) = target else {
        return Err(Error::msg(
            "usage: krill ctl session <addr|session_id> [--tail N] | reset <addr> | compact <addr> <summary> | fork <src> <dst>",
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

    let session_json: Option<(usize, Value)> = resolved_sid
        .as_deref()
        .and_then(|sid| fs::read_to_string(session_file_for_id(layout, sid)).ok())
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
        .and_then(|(_, v)| v.get("messages").and_then(Value::as_array).cloned())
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

fn read_recent_events_for_addr(layout: &Layout, addr: &str, tail: usize) -> Vec<Value> {
    use std::io::{Read, Seek, SeekFrom};

    if tail == 0 {
        return Vec::new();
    }
    let Ok(mut file) = fs::File::open(layout.event_log_path()) else {
        return Vec::new();
    };
    let Ok(meta) = file.metadata() else {
        return Vec::new();
    };
    let len = meta.len();
    if len == 0 {
        return Vec::new();
    }
    // Seek backward in doubling windows from EOF so multi-day L2 logs stay O(tail) instead of O(total).
    let mut window: u64 = 256 * 1024;
    loop {
        let start = len.saturating_sub(window);
        if file.seek(SeekFrom::Start(start)).is_err() {
            return Vec::new();
        }
        let mut buf = Vec::new();
        if file.read_to_end(&mut buf).is_err() {
            return Vec::new();
        }
        let text = String::from_utf8_lossy(&buf);
        let slice = if start > 0 {
            match text.find('\n') {
                Some(idx) => &text[idx + 1..],
                None => "",
            }
        } else {
            text.as_ref()
        };
        let mut ring: VecDeque<Value> = VecDeque::with_capacity(tail);
        for line in slice.lines() {
            if !line.contains(addr) {
                continue;
            }
            let Ok(val) = serde_json::from_str::<Value>(line) else {
                continue;
            };
            if val.get("addr").and_then(Value::as_str) == Some(addr) {
                if ring.len() == tail {
                    ring.pop_front();
                }
                ring.push_back(val);
            }
        }
        if ring.len() >= tail || start == 0 {
            return ring.into_iter().collect();
        }
        window = window.saturating_mul(4).min(len);
    }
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
fn read_env_key_names(path: &Path) -> Vec<String> {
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
