//! Integration tests for the file-spool kernel, 3-tier Bitter-Lesson memory, timers, and plugins.

use krill::engine::{Engine, InterruptMask, MockEngine, PluginEngine, TurnRequest, TurnResult};
use krill::kernel::{run_kernel, run_kernel_with_fallback, KernelExit};
use krill::store::{
    create_private_dirs, next_id, now_ms, Address, Event, EventKind, InboxSpool, Layout, Outbound,
    TimerStore, TrustTier,
};
use serde_json::Value;
use std::fs;
use std::path::PathBuf;
use std::process::Command;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

fn agent_bin() -> PathBuf {
    PathBuf::from(env!("CARGO_BIN_EXE_krill"))
}

fn repo_plugins_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("plugins")
}

fn temp_layout(tag: &str) -> Layout {
    let dir = std::env::temp_dir().join(format!(
        "agent-v3-it-{tag}-{}-{}",
        std::process::id(),
        now_ms()
    ));
    let _ = fs::remove_dir_all(&dir);
    create_private_dirs(&dir).expect("temp dir");
    Layout::new(dir)
}

fn wait_ready(layout: &Layout) {
    let deadline = Instant::now() + Duration::from_secs(5);
    while !layout.ready_path().exists() && Instant::now() < deadline {
        thread::sleep(Duration::from_millis(20));
    }
    assert!(layout.ready_path().exists(), "kernel did not reach READY");
}

fn wait_outbox(layout: &Layout, plugin: &str, count: usize, timeout: Duration) -> Vec<Outbound> {
    let dir = layout.outbox_dir(plugin);
    let deadline = Instant::now() + timeout;
    loop {
        let mut msgs = Vec::new();
        if let Ok(entries) = fs::read_dir(&dir) {
            let mut paths: Vec<PathBuf> = entries
                .flatten()
                .map(|e| e.path())
                .filter(|p| p.extension().is_some_and(|e| e == "json"))
                .collect();
            paths.sort();
            for p in paths {
                if let Ok(raw) = fs::read_to_string(&p) {
                    if let Ok(msg) = serde_json::from_str::<Outbound>(&raw) {
                        msgs.push(msg);
                    }
                }
            }
        }
        if msgs.len() >= count || Instant::now() >= deadline {
            return msgs;
        }
        thread::sleep(Duration::from_millis(25));
    }
}

#[test]
fn kernel_bootstraps_identity_l0_memory_logs_l2_and_queries_l1_fts5() {
    let layout = temp_layout("memory-tiers");
    fs::write(layout.identity_path(), "You are Data.").expect("identity");
    fs::write(layout.system_path(), "Custom rules.").expect("system");
    fs::write(
        layout.memory_cache_path(),
        "- User lives in Lisbon (ref seq 1)",
    )
    .expect("l0 cache");

    type PromptLog = Arc<Mutex<Vec<(Option<String>, Option<String>, String)>>>;
    let prompts: PromptLog = Arc::new(Mutex::new(Vec::new()));
    let turn_num = Arc::new(AtomicUsize::new(0));
    let engine = {
        let prompts = Arc::clone(&prompts);
        let turn_num = Arc::clone(&turn_num);
        Arc::new(MockEngine::from_fn(move |req| {
            let n = turn_num.fetch_add(1, Ordering::SeqCst);
            prompts.lock().expect("prompts").push((
                req.session_id.map(str::to_string),
                req.system.map(str::to_string),
                req.prompt.to_string(),
            ));
            match n {
                // First turn empty -> retries once.
                0 => Ok(TurnResult {
                    response: "  ".into(),
                    session_id: None,
                    served_model: None,
                    usage: None,
                }),
                1 => Ok(TurnResult {
                    response: "Noted: Blue Bottle latte preference.".into(),
                    session_id: Some("sess-42".into()),
                    served_model: Some("neon".into()),
                    usage: None,
                }),
                2 => Ok(TurnResult {
                    response: "SILENCE".into(),
                    session_id: Some("sess-42".into()),
                    served_model: None,
                    usage: None,
                }),
                _ => Ok(TurnResult {
                    response: "Second visible reply.".into(),
                    session_id: Some("sess-42".into()),
                    served_model: None,
                    usage: None,
                }),
            }
        }))
    };

    let stop = Arc::new(AtomicBool::new(false));
    let k = {
        let layout = layout.clone();
        let stop = Arc::clone(&stop);
        thread::spawn(move || run_kernel(layout, engine, stop))
    };
    wait_ready(&layout);

    let spool = InboxSpool::new(layout.inbox_dir());
    let addr = Address::try_new("cli:coffee").expect("addr");
    for (i, text) in [
        "Still doing Blue Bottle if I'm out early enough.",
        "Ambient chatter",
        "Follow-up question",
    ]
    .into_iter()
    .enumerate()
    {
        spool
            .push(&Event {
                id: format!("m-{i}"),
                addr: addr.clone(),
                kind: EventKind::Message,
                sender: "derek".into(),
                sender_id: None,
                trust: Some(TrustTier::Owner),
                text: text.into(),
                ts_ms: now_ms() + i as u64,
                from_bot: false,
                ambient: false,
                addressed_to_other: false,
            })
            .expect("push");
    }

    let replies = wait_outbox(&layout, "cli", 2, Duration::from_secs(5));
    assert_eq!(replies.len(), 2);
    assert_eq!(replies[0].text, "Noted: Blue Bottle latte preference.");
    assert_eq!(replies[1].text, "Second visible reply.");

    // Verify first turn saw identity.md, system.md, AND L0 memory.md in `system`, while resumed turn did not.
    let seen = prompts.lock().expect("prompts");
    assert_eq!(seen.len(), 4);
    let sys0 = seen[0].1.as_deref().expect("turn 1 system prompt");
    assert!(sys0.contains("You are Data."));
    assert!(sys0.contains("Custom rules."));
    assert!(sys0.contains("User lives in Lisbon"));
    assert_eq!(seen[2].0.as_deref(), Some("sess-42"));
    assert!(
        seen[2].1.is_none(),
        "resumed turn must not re-send system bootstrap"
    );
    assert!(!seen[2].2.contains("User lives in Lisbon"));
    drop(seen);

    // Exercise L1 SQLite FTS5 + SQL memory plugin via `krill ctl memory ...`.
    let run_mem = |args: &[&str]| -> Value {
        let out = Command::new(agent_bin())
            .arg("ctl")
            .arg("memory")
            .args(args)
            .env("KRILL_ROOT", layout.root())
            .env("KRILL_PLUGINS_DIR", repo_plugins_dir())
            .output()
            .expect("run memory ctl");
        assert!(
            out.status.success(),
            "memory {:?} failed: {}",
            args,
            String::from_utf8_lossy(&out.stderr)
        );
        serde_json::from_slice(&out.stdout).expect("valid json")
    };

    let search = run_mem(&["search", "Blue Bottle"]);
    assert!(search["count"].as_u64().unwrap_or(0) >= 2);

    let read = run_mem(&["read", "--from", "1", "--to", "10"]);
    assert_eq!(
        read["count"].as_u64(),
        Some(6),
        "3 inbound + 3 outbound verbatim events"
    );

    let sessions = run_mem(&["sessions"]);
    assert_eq!(sessions["sessions"][0]["addr"], "cli:coffee");

    let sql = run_mem(&[
        "sql",
        "SELECT COUNT(*) AS n FROM events WHERE direction = 'out'",
    ]);
    assert_eq!(sql["rows"][0]["n"], 3);

    // Read-only SQL must reject mutations!
    let mut_out = Command::new(agent_bin())
        .args(["ctl", "memory", "sql", "DELETE FROM events"])
        .env("KRILL_ROOT", layout.root())
        .env("KRILL_PLUGINS_DIR", repo_plugins_dir())
        .output()
        .expect("run read-only check");
    assert!(!mut_out.status.success(), "read-only SQL must block DELETE");

    let desc = run_mem(&["describe"]);
    assert_eq!(desc["total_events"], 6);
    assert_eq!(desc["hot_cache_exists"], true);
    assert_eq!(desc["schema_version"], "2");

    // Verify Porter stemming (`preferences` -> `preference`), BM25 OR-fallback, --context, and read --tail!
    let stem = run_mem(&["search", "preferences", "--context", "1"]);
    assert!(stem["count"].as_u64().unwrap_or(0) >= 1);
    assert!(stem["matches"][0]["context"]
        .as_array()
        .is_some_and(|c| !c.is_empty()));

    let or_hit = run_mem(&["search", "what nonmatchingword latte did we mention"]);
    assert!(or_hit["count"].as_u64().unwrap_or(0) >= 1);
    assert_eq!(or_hit["match_mode"], "bm25_or");

    let tail = run_mem(&["read", "--tail", "2"]);
    assert_eq!(tail["count"].as_u64(), Some(2));

    // Verify rich self-introspection via `krill ctl status` (never leaks .env secret values!).
    fs::write(
        layout.root().join(".env"),
        "KRILL_SECRET_TEST_KEY=super-secret-value-999\n",
    )
    .expect("write .env");
    let status_out = Command::new(agent_bin())
        .args(["ctl", "status"])
        .env("KRILL_ROOT", layout.root())
        .env("KRILL_PLUGINS_DIR", repo_plugins_dir())
        .output()
        .expect("run ctl status");
    assert!(status_out.status.success());
    let status_raw = String::from_utf8_lossy(&status_out.stdout);
    assert!(!status_raw.contains("super-secret-value-999"));
    let status_json: serde_json::Value = serde_json::from_str(&status_raw).expect("status json");
    assert_eq!(status_json["runtime"]["kind"], "mock");
    assert!(status_json["host"]["hostname"]
        .as_str()
        .is_some_and(|h| !h.is_empty()));
    assert_eq!(status_json["host"]["os"], std::env::consts::OS);
    assert_eq!(status_json["host"]["arch"], std::env::consts::ARCH);
    assert_eq!(
        status_json["workdir"].as_str(),
        Some(layout.workspace_dir().to_string_lossy().as_ref())
    );
    assert!(layout.workspace_dir().is_dir());
    assert!(status_json["subagents"].is_object());
    assert!(status_json["self_mod"]["binary"].as_str().is_some());
    assert!(status_json["self_mod"]["source_dir"].as_str().is_some());
    assert!(status_json["workspace"]["env_keys"]
        .as_array()
        .is_some_and(|a| a.iter().any(|k| k == "KRILL_SECRET_TEST_KEY")));

    stop.store(true, Ordering::Relaxed);
    assert_eq!(k.join().expect("join").expect("ok"), KernelExit::Shutdown);
    let _ = fs::remove_dir_all(layout.root());
}

#[test]
fn kernel_runs_parallel_addresses_fires_timers_and_executes_plugin_engine() {
    let layout = temp_layout("parallel-timer-plugin");
    let script = r#"
body=$(cat)
printf '{"response":"addr=%s last=%s","session_id":"plg-1"}\n' "$KRILL_ADDR" "$(printf '%s' "$body" | tail -n 1)"
"#;
    let engine: Arc<dyn Engine> = Arc::new(PluginEngine::new(
        "sh",
        vec!["-c".into(), script.into()],
        Duration::from_secs(5),
    ));

    let stop = Arc::new(AtomicBool::new(false));
    let k = {
        let layout = layout.clone();
        let stop = Arc::clone(&stop);
        thread::spawn(move || run_kernel(layout, engine, stop))
    };
    wait_ready(&layout);

    // Schedule a 1-second timer directly into the lock-free state/timers/ directory.
    let addr = Address::try_new("cli:wake").expect("addr");
    TimerStore::new(layout.timers_dir())
        .schedule(addr.clone(), 1, "check build", now_ms())
        .expect("schedule");

    // Also push two different addresses simultaneously.
    let spool = InboxSpool::new(layout.inbox_dir());
    for room in ["cli:a", "cli:b"] {
        spool
            .push(&Event {
                id: next_id("par"),
                addr: Address::try_new(room).expect("addr"),
                kind: EventKind::Message,
                sender: "derek".into(),
                sender_id: None,
                trust: Some(TrustTier::Owner),
                text: format!("ping-{room}"),
                ts_ms: now_ms(),
                from_bot: false,
                ambient: false,
                addressed_to_other: false,
            })
            .expect("push");
    }

    let replies = wait_outbox(&layout, "cli", 3, Duration::from_secs(5));
    assert_eq!(replies.len(), 3);
    assert!(replies.iter().any(|m| m.addr == addr
        && m.text.contains("addr=cli:wake")
        && m.text.contains("Wake-up: check build")));

    // Trigger reload via file marker (`krill ctl reload`).
    krill::ctl::trigger_reload(&layout).expect("reload");
    assert_eq!(k.join().expect("join").expect("ok"), KernelExit::Reload);
    let _ = fs::remove_dir_all(layout.root());
}

#[test]
fn cross_session_introspection_lists_live_active_turns_and_reads_other_transcripts() {
    let layout = temp_layout("cross-session");
    let hold_b = Arc::new(AtomicBool::new(true));
    let entered_b = Arc::new(AtomicBool::new(false));

    let engine = {
        let hold_b = Arc::clone(&hold_b);
        let entered_b = Arc::clone(&entered_b);
        let sessions_dir = layout.sessions_dir();
        Arc::new(MockEngine::from_fn(move |req| {
            if req.prompt.contains("LONG_RUNNING_THREAD_B") {
                entered_b.store(true, Ordering::SeqCst);
                while hold_b.load(Ordering::SeqCst) {
                    thread::sleep(Duration::from_millis(15));
                }
                return Ok(TurnResult {
                    response: "Thread B finished.".into(),
                    session_id: Some("sess-beta".into()),
                    served_model: Some("test-model".into()),
                    usage: None,
                });
            }
            // Write a realistic ApiEngine session transcript for Thread A (including a tool call!)
            krill::store::write_json_atomic(
                &sessions_dir.join("sess-alpha.json"),
                &serde_json::json!({
                    "system": "sys",
                    "messages": [
                        { "role": "user", "content": "Inspect prod-db-2" },
                        { "role": "tool", "tool_call_id": "c1", "content": "QUOTA_CODE=DISK-4091" },
                        { "role": "assistant", "content": "Checked prod-db-2 cleanly." }
                    ]
                }),
            )
            .expect("write session");
            Ok(TurnResult {
                response: "Checked prod-db-2 cleanly.".into(),
                session_id: Some("sess-alpha".into()),
                served_model: Some("test-model".into()),
                usage: None,
            })
        }))
    };

    let stop = Arc::new(AtomicBool::new(false));
    let k = {
        let layout = layout.clone();
        let stop = Arc::clone(&stop);
        thread::spawn(move || run_kernel(layout, engine, stop))
    };
    wait_ready(&layout);

    let spool = InboxSpool::new(layout.inbox_dir());
    let addr_a = Address::try_new("slack:channel:C1:100").expect("addr a");
    let addr_b = Address::try_new("slack:channel:C2:200").expect("addr b");

    spool
        .push(&Event {
            id: "a1".into(),
            addr: addr_a.clone(),
            kind: EventKind::Message,
            sender: "derek".into(),
            sender_id: None,
            trust: Some(TrustTier::Owner),
            text: "Inspect prod-db-2".into(),
            ts_ms: now_ms(),
            from_bot: false,
            ambient: false,
            addressed_to_other: false,
        })
        .expect("push a");
    assert_eq!(
        wait_outbox(&layout, "slack", 1, Duration::from_secs(5)).len(),
        1
    );

    // Start long in-flight turn on Thread B.
    spool
        .push(&Event {
            id: "b1".into(),
            addr: addr_b.clone(),
            kind: EventKind::Message,
            sender: "alice".into(),
            sender_id: None,
            trust: Some(TrustTier::Peer),
            text: "LONG_RUNNING_THREAD_B work in progress".into(),
            ts_ms: now_ms(),
            from_bot: false,
            ambient: false,
            addressed_to_other: false,
        })
        .expect("push b");

    let deadline = Instant::now() + Duration::from_secs(5);
    while !entered_b.load(Ordering::SeqCst) && Instant::now() < deadline {
        thread::sleep(Duration::from_millis(10));
    }
    assert!(entered_b.load(Ordering::SeqCst));

    // From an unrelated third thread (`slack:dm:D9`), inspect ALL sessions (live + completed)!
    let list_out = Command::new(agent_bin())
        .args(["ctl", "sessions"])
        .env("KRILL_ROOT", layout.root())
        .env("KRILL_ADDR", "slack:dm:D9")
        .output()
        .expect("ctl sessions");
    assert!(list_out.status.success());
    let list_json: Value = serde_json::from_slice(&list_out.stdout).expect("sessions json");
    assert_eq!(list_json["active_count"], 1);
    assert_eq!(list_json["total"], 2);
    let sess_arr = list_json["sessions"].as_array().expect("sessions array");
    // Active turn sorts first!
    assert_eq!(sess_arr[0]["addr"], "slack:channel:C2:200");
    assert_eq!(sess_arr[0]["in_flight"], true);
    assert_eq!(sess_arr[0]["in_flight_sender"], "alice");
    assert!(sess_arr[0]["in_flight_preview"]
        .as_str()
        .unwrap_or("")
        .contains("LONG_RUNNING_THREAD_B"));

    // Inspect Thread A's full transcript (including tool output) by addr AND by session_id!
    for target in ["slack:channel:C1:100", "sess-alpha"] {
        let det_out = Command::new(agent_bin())
            .args(["ctl", "session", target, "--tail", "10"])
            .env("KRILL_ROOT", layout.root())
            .output()
            .expect("ctl session");
        assert!(
            det_out.status.success(),
            "session {target} failed: {}",
            String::from_utf8_lossy(&det_out.stderr)
        );
        let det: Value = serde_json::from_slice(&det_out.stdout).expect("session json");
        assert_eq!(det["addr"], "slack:channel:C1:100");
        assert_eq!(det["session_id"], "sess-alpha");
        assert_eq!(det["transcript_total"], 3);
        assert!(det["transcript"].to_string().contains("DISK-4091"));
        assert_eq!(det["recent_events"].as_array().map_or(0, Vec::len), 2);
    }

    // Release Thread B and verify `active_count` returns to 0 once the worker clears `run/active.json`.
    hold_b.store(false, Ordering::SeqCst);
    assert_eq!(
        wait_outbox(&layout, "slack", 2, Duration::from_secs(5)).len(),
        2
    );
    let drain_deadline = Instant::now() + Duration::from_secs(3);
    let mut after_json = serde_json::json!({});
    while Instant::now() < drain_deadline {
        let active_after = Command::new(agent_bin())
            .args(["ctl", "sessions", "--active"])
            .env("KRILL_ROOT", layout.root())
            .output()
            .expect("ctl sessions --active");
        after_json = serde_json::from_slice(&active_after.stdout).expect("json");
        if after_json["active_count"] == 0 {
            break;
        }
        thread::sleep(Duration::from_millis(20));
    }
    assert_eq!(after_json["active_count"], 0);

    stop.store(true, Ordering::Relaxed);
    assert_eq!(k.join().expect("join").expect("ok"), KernelExit::Shutdown);
    let _ = fs::remove_dir_all(layout.root());
}

#[test]
fn kernel_composes_default_system_prompt_dynamically_from_plugin_prompt_hints() {
    let layout = temp_layout("plugin-hints");
    let custom_dir = layout.root().join("plugins").join("customtool");
    create_private_dirs(&custom_dir).expect("mkdir");
    fs::write(
        custom_dir.join("plugin.json"),
        r#"{"name":"customtool","kind":"tool","prompt_hint":"Custom widget (`krill ctl customtool ping`): dynamic test hint."}"#,
    )
    .expect("manifest");
    // Unconfigured opt-in comms plugin must NOT leak its prompt_hint until its config file exists!
    let optin_comms = layout.root().join("plugins").join("comms").join("optin");
    create_private_dirs(&optin_comms).expect("mkdir optin");
    fs::write(
        optin_comms.join("plugin.json"),
        r#"{"name":"optin","kind":"comms","config_files":["optin.json"],"prompt_hint":"Opt-in comms hint (`optin`)."}"#,
    )
    .expect("optin manifest");

    let seen_sys = Arc::new(Mutex::new(String::new()));
    let seen_prompt = Arc::new(Mutex::new(String::new()));
    let engine = {
        let seen_sys = Arc::clone(&seen_sys);
        let seen_prompt = Arc::clone(&seen_prompt);
        Arc::new(MockEngine::from_fn(move |req| {
            if let Some(sys) = req.system {
                *seen_sys.lock().expect("sys") = sys.to_string();
            }
            *seen_prompt.lock().expect("prompt") = req.prompt.to_string();
            Ok(TurnResult {
                response: "ok".into(),
                session_id: Some("s1".into()),
                served_model: None,
                usage: None,
            })
        }))
    };

    let stop = Arc::new(AtomicBool::new(false));
    let k = {
        let layout = layout.clone();
        let stop = Arc::clone(&stop);
        thread::spawn(move || run_kernel(layout, engine, stop))
    };
    wait_ready(&layout);

    InboxSpool::new(layout.inbox_dir())
        .push(&Event {
            id: "h1".into(),
            addr: Address::try_new("cli:hints").expect("addr"),
            kind: EventKind::Message,
            sender: "derek".into(),
            sender_id: None,
            trust: Some(TrustTier::Owner),
            text: "hi".into(),
            ts_ms: now_ms(),
            from_bot: false,
            ambient: false,
            addressed_to_other: false,
        })
        .expect("push");
    assert_eq!(
        wait_outbox(&layout, "cli", 1, Duration::from_secs(5)).len(),
        1
    );

    let sys = seen_sys.lock().expect("sys").clone();
    assert!(
        sys.contains("[Discovered Plugins]") && sys.contains("krill ctl customtool ping"),
        "expected dynamic plugin prompt_hint in default system prompt, got:\n{sys}"
    );
    assert!(
        !sys.contains("Opt-in comms hint"),
        "unconfigured comms plugin must stay omitted from default system prompt, got:\n{sys}"
    );
    let p1 = seen_prompt.lock().expect("prompt").clone();
    assert!(
        p1.contains("[message from derek (owner) on cli:hints "),
        "expected unified TrustTier stamp in prompt header, got:\n{p1}"
    );

    // Once `optin.json` exists in $KRILL_ROOT, a new thread automatically sees its prompt_hint!
    fs::write(layout.root().join("optin.json"), "{}\n").expect("optin.json");
    InboxSpool::new(layout.inbox_dir())
        .push(&Event {
            id: "h2".into(),
            addr: Address::try_new("cli:hints2").expect("addr"),
            kind: EventKind::Message,
            sender: "derek".into(),
            sender_id: None,
            trust: Some(TrustTier::Owner),
            text: "hi again".into(),
            ts_ms: now_ms(),
            from_bot: false,
            ambient: false,
            addressed_to_other: false,
        })
        .expect("push h2");
    assert_eq!(
        wait_outbox(&layout, "cli", 2, Duration::from_secs(5)).len(),
        2
    );
    let sys2 = seen_sys.lock().expect("sys2").clone();
    assert!(
        sys2.contains("Opt-in comms hint"),
        "configured comms plugin must appear in default system prompt, got:\n{sys2}"
    );

    stop.store(true, Ordering::Relaxed);
    assert_eq!(k.join().expect("join").expect("ok"), KernelExit::Shutdown);
    let _ = fs::remove_dir_all(layout.root());
}

#[test]
fn plugin_engine_accumulates_usage_telemetry_and_honors_mid_turn_cancel() {
    use krill::ctl::{dispatch_ctl, CtlDispatch};
    use std::os::unix::fs::PermissionsExt;

    let layout = temp_layout("plugin_usage_cancel");
    layout.ensure_dirs().expect("dirs");

    let eng_script = layout.root().join("fake_usage_engine.py");
    fs::write(
        &eng_script,
        r#"#!/usr/bin/env python3
import json, sys, time
prompt = sys.stdin.read()
if "SLEEP_FOR_CANCEL" in prompt:
    time.sleep(15)
    print(json.dumps({"response": "should have been cancelled"}))
else:
    print(json.dumps({
        "response": "telemetry-ok",
        "session_id": "cli-sess-1",
        "served_model": "fake-cli-model",
        "usage": {"input_tokens": 1000, "output_tokens": 250, "cache_read_tokens": 500, "cost_usd": 0.0025},
    }))
"#,
    )
    .expect("write fake engine");
    fs::set_permissions(&eng_script, fs::Permissions::from_mode(0o755)).expect("chmod");

    let engine: Arc<dyn Engine> = Arc::new(PluginEngine::new(
        &eng_script,
        Vec::new(),
        Duration::from_secs(20),
    ));
    let stop = Arc::new(AtomicBool::new(false));
    let k = {
        let layout = layout.clone();
        let stop = Arc::clone(&stop);
        thread::spawn(move || run_kernel(layout, engine, stop))
    };

    let inbox = InboxSpool::new(layout.inbox_dir());
    let addr = Address::try_new("cli:usage").expect("addr");
    for n in 1..=2 {
        inbox
            .push(&Event {
                id: format!("u-{n}"),
                addr: addr.clone(),
                kind: EventKind::Message,
                sender: "derek".into(),
                sender_id: None,
                trust: Some(TrustTier::Owner),
                text: format!("ping {n}"),
                ts_ms: now_ms(),
                from_bot: false,
                ambient: false,
                addressed_to_other: false,
            })
            .expect("push");
    }

    let deadline = Instant::now() + Duration::from_secs(8);
    let mut usage_ok = false;
    while Instant::now() < deadline {
        if let Ok(CtlDispatch::InProcess(raw)) =
            dispatch_ctl(&layout, &["session".into(), "cli:usage".into()], None)
        {
            if let Ok(val) = serde_json::from_str::<Value>(&raw) {
                if val["usage"]["turns"].as_u64() == Some(2) {
                    assert_eq!(val["usage"]["input_tokens"].as_u64(), Some(2000));
                    assert_eq!(val["usage"]["output_tokens"].as_u64(), Some(500));
                    assert_eq!(val["usage"]["cache_read_tokens"].as_u64(), Some(1000));
                    assert!(val["usage"]["cache_hit_pct"].as_f64().unwrap_or(0.0) > 30.0);
                    assert!(
                        (val["usage"]["cost_usd"].as_f64().unwrap_or(0.0) - 0.005).abs() < 1e-6
                    );
                    usage_ok = true;
                    break;
                }
            }
        }
        thread::sleep(Duration::from_millis(30));
    }
    assert!(
        usage_ok,
        "expected accumulated CLI usage telemetry across 2 turns"
    );

    // Push slow turn and cancel mid-flight via `krill ctl cancel` -> must abort subprocess group swiftly!
    let cancel_addr = Address::try_new("cli:slow").expect("addr");
    inbox
        .push(&Event {
            id: "slow-1".into(),
            addr: cancel_addr,
            kind: EventKind::Message,
            sender: "derek".into(),
            sender_id: None,
            trust: Some(TrustTier::Owner),
            text: "SLEEP_FOR_CANCEL".into(),
            ts_ms: now_ms(),
            from_bot: false,
            ambient: false,
            addressed_to_other: false,
        })
        .expect("push slow");

    let active_deadline = Instant::now() + Duration::from_secs(4);
    while Instant::now() < active_deadline {
        if let Ok(raw) = fs::read_to_string(layout.active_turns_path()) {
            if raw.contains("cli:slow") {
                break;
            }
        }
        thread::sleep(Duration::from_millis(20));
    }
    let cancel_t0 = Instant::now();
    let _ = dispatch_ctl(&layout, &["cancel".into(), "cli:slow".into()], None).expect("cancel");

    let mut got_cancel_reply = false;
    while Instant::now() < cancel_t0 + Duration::from_secs(5) {
        if let Ok(entries) = fs::read_dir(layout.outbox_dir("cli")) {
            for ent in entries.flatten() {
                if let Ok(raw) = fs::read_to_string(ent.path()) {
                    if raw.contains("cli:slow") && raw.contains("cancelled") {
                        got_cancel_reply = true;
                        break;
                    }
                }
            }
        }
        if got_cancel_reply {
            break;
        }
        thread::sleep(Duration::from_millis(25));
    }
    assert!(
        got_cancel_reply && cancel_t0.elapsed() < Duration::from_secs(4),
        "expected CLI plugin subprocess to abort swiftly on ctl cancel"
    );

    stop.store(true, Ordering::Relaxed);
    assert_eq!(k.join().expect("join").expect("ok"), KernelExit::Shutdown);
    let _ = fs::remove_dir_all(layout.root());
}

#[test]
fn reset_command_drops_session_without_engine_call_and_failed_turns_are_logged() {
    let layout = temp_layout("reset_cmd");
    layout.ensure_dirs().expect("dirs");
    let calls = Arc::new(Mutex::new(Vec::<(Option<String>, bool, String)>::new()));
    let engine = {
        let calls = Arc::clone(&calls);
        Arc::new(MockEngine::from_fn(move |req| {
            calls.lock().expect("calls").push((
                req.session_id.map(str::to_string),
                req.system.is_some(),
                req.prompt.to_string(),
            ));
            if req.prompt.contains("BOOM") {
                return Err(krill::error::Error::msg("upstream quota exhausted"));
            }
            Ok(TurnResult {
                response: "ok".into(),
                session_id: Some("sess-1".into()),
                served_model: Some("mock".into()),
                usage: None,
            })
        }))
    };
    let stop = Arc::new(AtomicBool::new(false));
    let k = {
        let layout = layout.clone();
        let stop = Arc::clone(&stop);
        thread::spawn(move || run_kernel(layout, engine, stop))
    };
    let inbox = InboxSpool::new(layout.inbox_dir());
    let addr = Address::try_new("cli:reset").expect("addr");
    let push = |id: &str, text: &str, trust: TrustTier| {
        inbox
            .push(&Event {
                id: id.into(),
                addr: addr.clone(),
                kind: EventKind::Message,
                sender: "derek".into(),
                sender_id: None,
                trust: Some(trust),
                text: text.into(),
                ts_ms: now_ms(),
                from_bot: false,
                ambient: false,
                addressed_to_other: false,
            })
            .expect("push");
    };
    let threads = krill::store::ThreadStore::new(layout.threads_dir());
    let sid = || {
        threads
            .load(&addr)
            .expect("load")
            .and_then(|r| r.session_id)
    };

    push("m1", "hello", TrustTier::Owner);
    wait_outbox(&layout, "cli", 1, Duration::from_secs(5));
    assert_eq!(sid().as_deref(), Some("sess-1"));

    // Owner `/reset` (case/whitespace-insensitive) drops the session WITHOUT an engine call.
    push("m2", "  /RESET ", TrustTier::Owner);
    let outs = wait_outbox(&layout, "cli", 2, Duration::from_secs(5));
    assert!(
        outs[1].text.contains("Session reset"),
        "got {:?}",
        outs[1].text
    );
    assert_eq!(sid(), None);
    assert_eq!(
        calls.lock().expect("calls").len(),
        1,
        "reset must not call the engine"
    );

    // Next message starts fresh: no session id, full system prompt resent.
    push("m3", "hello again", TrustTier::Owner);
    wait_outbox(&layout, "cli", 3, Duration::from_secs(5));
    {
        let c = calls.lock().expect("calls");
        assert_eq!(c[1].0, None);
        assert!(c[1].1, "fresh session must resend system prompt");
    }

    // External senders cannot reset.
    push("m4", "/reset", TrustTier::External);
    let outs = wait_outbox(&layout, "cli", 4, Duration::from_secs(5));
    assert!(
        outs[3].text.contains("Only an owner or lead"),
        "got {:?}",
        outs[3].text
    );
    assert_eq!(sid().as_deref(), Some("sess-1"));

    // Failed turns are recorded in L2 memory, not just stderr.
    push("m5", "BOOM please", TrustTier::Owner);
    let outs = wait_outbox(&layout, "cli", 5, Duration::from_secs(5));
    assert!(outs[4].text.starts_with("(turn failed:"));
    let log = fs::read_to_string(layout.root().join("state/memory/events.jsonl")).expect("events");
    assert!(
        log.contains("(turn failed: upstream quota exhausted)"),
        "failure must be logged"
    );
    assert!(log.contains("Session reset."), "reset ack must be logged");

    stop.store(true, Ordering::Relaxed);
    assert_eq!(k.join().expect("join").expect("ok"), KernelExit::Shutdown);
    let _ = fs::remove_dir_all(layout.root());
}

#[test]
fn plugin_engine_streams_partials_to_outbox_then_finalizes_same_message() {
    use std::os::unix::fs::PermissionsExt;

    let layout = temp_layout("plugin_stream");
    layout.ensure_dirs().expect("dirs");
    let script = layout.root().join("fake_stream_engine.py");
    fs::write(
        &script,
        r#"#!/usr/bin/env python3
import json, os, sys, time
sys.stdin.read()
words = ["Streaming ", "replies ", "arrive ", "word ", "by ", "word ", "so ", "Slack ", "feels ", "live ", "and ", "fast."]
text = ""
if os.environ.get("KRILL_STREAM") == "1":
    for w in words:
        text += w
        print(json.dumps({"partial": text}), flush=True)
        time.sleep(0.12)
print(json.dumps({"response": "".join(words), "session_id": "st-1"}), flush=True)
"#,
    )
    .expect("write script");
    fs::set_permissions(&script, fs::Permissions::from_mode(0o755)).expect("chmod");

    let engine: Arc<dyn Engine> = Arc::new(PluginEngine::new(
        &script,
        Vec::new(),
        Duration::from_secs(20),
    ));
    let stop = Arc::new(AtomicBool::new(false));
    let k = {
        let layout = layout.clone();
        let stop = Arc::clone(&stop);
        thread::spawn(move || run_kernel(layout, engine, stop))
    };
    InboxSpool::new(layout.inbox_dir())
        .push(&Event {
            id: "s1".into(),
            addr: Address::try_new("cli:stream").expect("addr"),
            kind: EventKind::Message,
            sender: "derek".into(),
            sender_id: None,
            trust: Some(TrustTier::Owner),
            text: "stream please".into(),
            ts_ms: now_ms(),
            from_bot: false,
            ambient: false,
            addressed_to_other: false,
        })
        .expect("push");

    // Partials are written then consumed by comms plugins; here nothing consumes them, so all remain.
    let deadline = Instant::now() + Duration::from_secs(10);
    let mut outs = Vec::new();
    while Instant::now() < deadline {
        outs = wait_outbox(&layout, "cli", 1, Duration::from_millis(200));
        if outs.iter().any(|o| !o.partial) {
            break;
        }
    }
    let partials: Vec<_> = outs.iter().filter(|o| o.partial).collect();
    let finals: Vec<_> = outs.iter().filter(|o| !o.partial).collect();
    assert!(
        !partials.is_empty(),
        "expected live partial outbox messages, got {outs:?}"
    );
    assert_eq!(finals.len(), 1, "exactly one final message");
    assert_eq!(
        finals[0].text,
        "Streaming replies arrive word by word so Slack feels live and fast."
    );
    let sid = partials[0].stream_id.clone().expect("stream id");
    assert!(partials
        .iter()
        .all(|p| p.stream_id.as_deref() == Some(sid.as_str())));
    assert_eq!(
        finals[0].stream_id.as_deref(),
        Some(sid.as_str()),
        "final edits the streamed message in place"
    );

    stop.store(true, Ordering::Relaxed);
    assert_eq!(k.join().expect("join").expect("ok"), KernelExit::Shutdown);
    let _ = fs::remove_dir_all(layout.root());
}

#[test]
fn self_compaction_survives_turn_end_torn_log_recovers_seq_and_skills_reload_live() {
    use krill::ctl::dispatch_ctl;
    use krill::store::{EventLog, LogDirection, NewMemoryEntry, ThreadRecord, ThreadStore};

    let layout = temp_layout("rev-torn-skills");
    layout.ensure_dirs().expect("dirs");
    fs::write(layout.identity_path(), "You are Data v1.").expect("id1");
    let skill_dir = layout.root().join("skills").join("fated-work");
    fs::create_dir_all(&skill_dir).expect("skill dir");
    fs::write(
        skill_dir.join("SKILL.md"),
        "---\nname: fated-work\ndescription: Manage Fated task worktrees safely.\n---\n# Guide\n",
    )
    .expect("skill");

    // 1) Torn trailing line in events.jsonl must NOT reset seq back to 1!
    let log_path = layout.event_log_path();
    let log1 = EventLog::open(log_path.clone());
    let addr = Address::try_new("cli:selfcmp").expect("addr");
    for i in 1..=5 {
        let seq = log1
            .append(NewMemoryEntry {
                addr: &addr,
                direction: LogDirection::In,
                kind: EventKind::Message,
                sender: "owner",
                trust: Some(TrustTier::Owner),
                session_id: None,
                model: None,
                text: &format!("msg {i}"),
                ts_ms: now_ms(),
            })
            .expect("append");
        assert_eq!(seq, i);
    }
    {
        use std::io::Write;
        let mut f = fs::OpenOptions::new()
            .append(true)
            .open(&log_path)
            .expect("open log");
        writeln!(f, "{{\"seq\": 99, \"text\": \"torn-crash").expect("write torn");
    }
    let log2 = EventLog::open(log_path);
    assert_eq!(log2.last_seq(), 5, "must skip torn line and keep seq 5");
    let next = log2
        .append(NewMemoryEntry {
            addr: &addr,
            direction: LogDirection::Out,
            kind: EventKind::Message,
            sender: "agent",
            trust: None,
            session_id: None,
            model: None,
            text: "recovered",
            ts_ms: now_ms(),
        })
        .expect("append after torn");
    assert_eq!(next, 6);

    // 2) CLI thread without a native session file rejects `ctl session compact`.
    let threads = ThreadStore::new(layout.threads_dir());
    threads
        .save(&ThreadRecord {
            addr: Address::try_new("cli:nonnative").expect("addr"),
            session_id: Some("claude-opaque-99".into()),
            last_model: Some("claude-opus".into()),
            updated_ms: now_ms(),
            usage: None,
            revision: 0,
            engine: Some("claude".into()),
            prompt_hash: None,
        })
        .expect("save cli thread");
    let err = dispatch_ctl(
        &layout,
        &[
            "session".into(),
            "compact".into(),
            "cli:nonnative".into(),
            "summary".into(),
        ],
        None,
    )
    .expect_err("compact must reject non-native CLI thread");
    assert!(err.to_string().contains("native API sessions"), "got {err}");

    // 3) Live kernel test: skills index appears on turn 1; self-compaction mid-turn is NOT
    // overwritten by stale pre-turn session_id; live identity.md edit reloads automatically!
    let seen_sys = Arc::new(Mutex::new(Vec::<Option<String>>::new()));
    let seen_sys_bg = Arc::clone(&seen_sys);
    let layout_eng = layout.clone();
    let turn_n = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let turn_n_bg = Arc::clone(&turn_n);
    struct NativeMock<F>(F);
    impl<
            F: Fn(&krill::engine::TurnRequest<'_>) -> krill::error::Result<TurnResult> + Send + Sync,
        > Engine for NativeMock<F>
    {
        fn run_turn(
            &self,
            req: &krill::engine::TurnRequest<'_>,
        ) -> krill::error::Result<TurnResult> {
            (self.0)(req)
        }
        fn info(&self) -> serde_json::Value {
            serde_json::json!({ "kind": "api", "engine": "openai" })
        }
        fn supports_session_surgery(&self) -> bool {
            true
        }
    }

    let engine: Arc<dyn Engine> =
        Arc::new(NativeMock(move |req: &krill::engine::TurnRequest<'_>| {
            seen_sys_bg
                .lock()
                .expect("seen")
                .push(req.system.map(str::to_string));
            let n = turn_n_bg.fetch_add(1, Ordering::SeqCst);
            if n == 0 {
                fs::create_dir_all(layout_eng.sessions_dir()).expect("sessions dir");
                fs::write(
                    layout_eng.sessions_dir().join("api-initial-1.json"),
                    r#"{"system":"You are Data v1.","messages":[{"role":"user","content":"hi"}]}"#,
                )
                .expect("write native session");
                return Ok(TurnResult {
                    response: "turn-1-ok".into(),
                    session_id: Some("api-initial-1".into()),
                    served_model: Some("mock-api".into()),
                    usage: None,
                });
            }
            if n == 1 {
                let _ = dispatch_ctl(
                    &layout_eng,
                    &[
                        "session".into(),
                        "compact".into(),
                        "cli:selfcmp".into(),
                        "Compacted mid-turn".into(),
                    ],
                    None,
                )
                .expect("self compact");
                return Ok(TurnResult {
                    response: "compacted-myself".into(),
                    session_id: Some("api-initial-1".into()),
                    served_model: Some("mock-api".into()),
                    usage: None,
                });
            }
            Ok(TurnResult {
                response: "turn-3-ok".into(),
                session_id: req.session_id.map(str::to_string),
                served_model: Some("mock-api".into()),
                usage: None,
            })
        }));

    let stop = Arc::new(AtomicBool::new(false));
    let stop_bg = Arc::clone(&stop);
    let layout_bg = layout.clone();
    let k = thread::spawn(move || run_kernel(layout_bg, engine, stop_bg));
    wait_ready(&layout);

    let spool = InboxSpool::new(layout.inbox_dir());
    let push_msg = |id: &str, text: &str| {
        spool
            .push(&Event {
                id: id.into(),
                addr: addr.clone(),
                kind: EventKind::Message,
                sender: "derek".into(),
                sender_id: None,
                trust: Some(TrustTier::Owner),
                text: text.into(),
                ts_ms: now_ms(),
                from_bot: false,
                ambient: false,
                addressed_to_other: false,
            })
            .expect("push");
    };

    push_msg("s1", "hello");
    let _ = wait_outbox(&layout, "cli", 1, Duration::from_secs(5));

    push_msg("s2", "compact yourself");
    let _ = wait_outbox(&layout, "cli", 2, Duration::from_secs(5));
    let after_self_cmp = threads.load(&addr).expect("load").expect("thread");
    let compacted_sid = after_self_cmp.session_id.clone().expect("compacted sid");
    assert_ne!(
        compacted_sid, "api-initial-1",
        "kernel overwrote mid-turn self-compaction with stale session_id!"
    );
    assert!(after_self_cmp.revision >= 1);

    fs::write(layout.identity_path(), "You are Data v2 (upgraded live).").expect("id2");
    push_msg("s3", "check identity");
    let _ = wait_outbox(&layout, "cli", 3, Duration::from_secs(5));

    stop.store(true, Ordering::Relaxed);
    assert_eq!(k.join().expect("join").expect("ok"), KernelExit::Shutdown);

    let sys_log = seen_sys.lock().expect("seen");
    let sys0 = sys_log[0].as_deref().expect("turn 1 system");
    assert!(sys0.contains("You are Data v1."));
    assert!(sys0.contains("[Available Skills"));
    assert!(sys0.contains("fated-work: Manage Fated task worktrees safely."));
    assert!(
        sys_log[1].is_none(),
        "unchanged turn 2 should not re-send system"
    );
    let sys2 = sys_log[2]
        .as_deref()
        .expect("turn 3 must re-send updated system prompt after live identity edit");
    assert!(sys2.contains("You are Data v2 (upgraded live)."));

    let _ = fs::remove_dir_all(layout.root());
}

#[test]
fn kernel_suppresses_ambient_quota_dedups_repeated_failures_and_normalizes_silence() {
    let layout = temp_layout("quota-silence-hygiene");
    let turn_num = Arc::new(AtomicUsize::new(0));
    let engine = {
        let turn_num = Arc::clone(&turn_num);
        Arc::new(MockEngine::from_fn(move |_req| {
            let n = turn_num.fetch_add(1, Ordering::SeqCst);
            match n {
                // 0: Ambient turn returning canned CLI quota banner -> MUST be suppressed!
                0 => Ok(TurnResult {
                    response: "I have reached the usage limit for my Codex subscription.".into(),
                    session_id: None,
                    served_model: None,
                    usage: None,
                }),
                // 1: First direct quota banner -> delivered ONCE so user sees the blocker.
                1 => Ok(TurnResult {
                    response: "I have reached the usage limit for my Codex subscription.".into(),
                    session_id: None,
                    served_model: None,
                    usage: None,
                }),
                // 2: Repeat direct quota banner within cooldown -> MUST be suppressed!
                2 => Ok(TurnResult {
                    response: "You've reached your subscription usage limit until reset.".into(),
                    session_id: None,
                    served_model: None,
                    usage: None,
                }),
                // 3: Distinct non-retryable error signature (auth) -> delivered ONCE.
                3 => Err(krill::error::Error::msg("HTTP 401 unauthorized")),
                // 4: Repeat auth error within cooldown -> MUST be suppressed!
                4 => Err(krill::error::Error::msg("HTTP 403 invalid api key")),
                // 5 & 6: Alternate silence sentinels -> MUST be suppressed!
                5 => Ok(TurnResult {
                    response: "**SILENT.**".into(),
                    session_id: None,
                    served_model: None,
                    usage: None,
                }),
                6 => Ok(TurnResult {
                    response: "`NO_REPLY`".into(),
                    session_id: None,
                    served_model: None,
                    usage: None,
                }),
                // 7: Healthy recovery reply -> delivered AND clears failure cooldown!
                7 => Ok(TurnResult {
                    response: "Back online and fixed.".into(),
                    session_id: None,
                    served_model: None,
                    usage: None,
                }),
                // 8: New quota banner AFTER healthy recovery -> delivered again!
                _ => Ok(TurnResult {
                    response: "Quota exceeded after recovery.".into(),
                    session_id: None,
                    served_model: None,
                    usage: None,
                }),
            }
        }))
    };

    let stop = Arc::new(AtomicBool::new(false));
    let k = {
        let layout = layout.clone();
        let stop = Arc::clone(&stop);
        thread::spawn(move || run_kernel(layout, engine, stop))
    };
    wait_ready(&layout);

    let spool = InboxSpool::new(layout.inbox_dir());
    let addr = Address::try_new("cli:authorship").expect("addr");
    let push_ev = |id: &str, text: &str, ambient: bool| {
        spool
            .push(&Event {
                id: id.into(),
                addr: addr.clone(),
                kind: EventKind::Message,
                sender: "derek".into(),
                sender_id: None,
                trust: Some(TrustTier::Owner),
                text: text.into(),
                ts_ms: now_ms(),
                from_bot: false,
                ambient,
                addressed_to_other: false,
            })
            .expect("push");
    };

    // Push sequentially after waiting for each turn_num to advance so ordering is 100% deterministic.
    let wait_turn = |want: usize| {
        let deadline = Instant::now() + Duration::from_secs(5);
        while turn_num.load(Ordering::SeqCst) < want && Instant::now() < deadline {
            thread::sleep(Duration::from_millis(10));
        }
        assert_eq!(
            turn_num.load(Ordering::SeqCst),
            want,
            "timed out waiting for turn {want}"
        );
    };

    push_ev("q0", "ambient chatter in channel", true);
    wait_turn(1);
    push_ev("q1", "direct ping 1", false);
    wait_turn(2);
    push_ev("q2", "dont talk in this thread anymore", false);
    wait_turn(3);
    push_ev("q3", "direct ping 3", false);
    wait_turn(4);
    push_ev("q4", "direct ping 4", false);
    wait_turn(5);
    push_ev("q5", "silence variant 1", false);
    wait_turn(6);
    push_ev("q6", "silence variant 2", false);
    wait_turn(7);
    push_ev("q7", "are you back?", false);
    wait_turn(8);
    push_ev("q8", "post recovery check", false);
    wait_turn(9);

    let replies = wait_outbox(&layout, "cli", 4, Duration::from_secs(5));
    // Give the spool a short beat to confirm no extra (5th) reply was emitted.
    thread::sleep(Duration::from_millis(100));
    let final_replies = wait_outbox(&layout, "cli", 5, Duration::from_millis(100));

    stop.store(true, Ordering::Relaxed);
    assert_eq!(k.join().expect("join").expect("ok"), KernelExit::Shutdown);

    assert_eq!(
        replies.len(),
        4,
        "expected exactly 4 replies, got: {:?}",
        replies.iter().map(|r| &r.text).collect::<Vec<_>>()
    );
    assert_eq!(
        final_replies.len(),
        4,
        "unexpected duplicate/leaked reply: {:?}",
        final_replies.iter().map(|r| &r.text).collect::<Vec<_>>()
    );
    assert!(final_replies[0].text.contains("usage limit"));
    assert!(final_replies[1].text.contains("401 unauthorized"));
    assert_eq!(final_replies[2].text, "Back online and fixed.");
    assert_eq!(final_replies[3].text, "Quota exceeded after recovery.");

    let _ = fs::remove_dir_all(layout.root());
}

/// Regression test: an owner `EventKind::Message` arriving while a background `EventKind::Signal`
/// turn (returning `NO_UPDATE`) is in-flight must NEVER be steered/swallowed into the signal turn.
#[test]
fn signal_turn_returning_no_update_never_swallows_queued_owner_message() {
    struct SteerCapableSignalEngine {
        signal_started: Arc<AtomicBool>,
        owner_queued: Arc<AtomicBool>,
        prompts_seen: Arc<Mutex<Vec<String>>>,
        steers_during_signal: Arc<AtomicUsize>,
    }

    impl Engine for SteerCapableSignalEngine {
        fn supports_steer(&self) -> bool {
            true
        }

        fn run_turn(&self, req: &TurnRequest<'_>) -> krill::error::Result<TurnResult> {
            self.prompts_seen
                .lock()
                .expect("prompts")
                .push(req.prompt.to_string());
            if req.prompt.contains("[signal from") {
                self.signal_started.store(true, Ordering::SeqCst);
                let deadline = Instant::now() + Duration::from_secs(3);
                while !self.owner_queued.load(Ordering::SeqCst) && Instant::now() < deadline {
                    thread::sleep(Duration::from_millis(10));
                }
                // Even if the engine aggressively asks for CancelOrSteer during a Signal turn,
                // the kernel MUST enforce CancelOnly and keep the owner's Message queued!
                if let Some(poll) = req.poll_interrupt {
                    if poll(InterruptMask::CancelOrSteer).is_some() {
                        self.steers_during_signal.fetch_add(1, Ordering::SeqCst);
                    }
                }
                Ok(TurnResult {
                    response: "NO_UPDATE".into(),
                    session_id: Some("sess-sig".into()),
                    served_model: Some("mock".into()),
                    usage: None,
                })
            } else {
                Ok(TurnResult {
                    response: "OWNER_MESSAGE_ANSWERED".into(),
                    session_id: Some("sess-sig".into()),
                    served_model: Some("mock".into()),
                    usage: None,
                })
            }
        }
    }

    let layout = temp_layout("signal-no-swallow");
    let signal_started = Arc::new(AtomicBool::new(false));
    let owner_queued = Arc::new(AtomicBool::new(false));
    let prompts_seen = Arc::new(Mutex::new(Vec::new()));
    let steers_during_signal = Arc::new(AtomicUsize::new(0));
    let engine = Arc::new(SteerCapableSignalEngine {
        signal_started: Arc::clone(&signal_started),
        owner_queued: Arc::clone(&owner_queued),
        prompts_seen: Arc::clone(&prompts_seen),
        steers_during_signal: Arc::clone(&steers_during_signal),
    });

    let stop = Arc::new(AtomicBool::new(false));
    let k = {
        let layout = layout.clone();
        let stop = Arc::clone(&stop);
        thread::spawn(move || run_kernel(layout, engine, stop))
    };
    wait_ready(&layout);

    let spool = InboxSpool::new(layout.inbox_dir());
    let addr = Address::try_new("cli:sigtest").expect("addr");
    spool
        .push(&Event {
            id: "sig-1".into(),
            addr: addr.clone(),
            kind: EventKind::Signal,
            sender: "timer".into(),
            sender_id: None,
            trust: Some(TrustTier::Owner),
            text: "scheduled check".into(),
            ts_ms: now_ms(),
            from_bot: false,
            ambient: false,
            addressed_to_other: false,
        })
        .expect("push signal");

    let deadline = Instant::now() + Duration::from_secs(3);
    while !signal_started.load(Ordering::SeqCst) && Instant::now() < deadline {
        thread::sleep(Duration::from_millis(10));
    }
    assert!(
        signal_started.load(Ordering::SeqCst),
        "signal turn never started"
    );

    // Push real owner Message while Signal turn is actively running!
    spool
        .push(&Event {
            id: "msg-owner-1".into(),
            addr: addr.clone(),
            kind: EventKind::Message,
            sender: "derek".into(),
            sender_id: None,
            trust: Some(TrustTier::Owner),
            text: "Are we clear to close books?".into(),
            ts_ms: now_ms() + 1,
            from_bot: false,
            ambient: false,
            addressed_to_other: false,
        })
        .expect("push owner message");
    owner_queued.store(true, Ordering::SeqCst);

    let replies = wait_outbox(&layout, "cli", 1, Duration::from_secs(5));
    stop.store(true, Ordering::Relaxed);
    assert_eq!(k.join().expect("join").expect("ok"), KernelExit::Shutdown);

    assert_eq!(
        steers_during_signal.load(Ordering::SeqCst),
        0,
        "kernel must never steer an owner Message into a background Signal turn"
    );
    assert_eq!(replies.len(), 1);
    assert_eq!(replies[0].text, "OWNER_MESSAGE_ANSWERED");
    assert_eq!(prompts_seen.lock().expect("prompts").len(), 2);

    let _ = fs::remove_dir_all(layout.root());
}

#[test]
fn kernel_recovers_abandoned_timers_repairs_event_log_and_quarantines_panicking_poison_event() {
    let layout = temp_layout("durability-poison");
    layout.ensure_dirs().expect("dirs");

    // 1) Abandoned `.claiming-*` timer file is recovered on kernel startup and fires cleanly.
    let timers = TimerStore::new(layout.timers_dir());
    let due_addr = Address::try_new("cli:timer").expect("addr");
    let t = timers
        .schedule(
            due_addr.clone(),
            1,
            "recovered wake",
            now_ms().saturating_sub(2_000),
        )
        .expect("schedule");
    let raw_files: Vec<_> = fs::read_dir(layout.timers_dir())
        .expect("readdir")
        .filter_map(|e| e.ok().map(|x| x.path()))
        .collect();
    assert_eq!(raw_files.len(), 1);
    let claimed = timers
        .claim(&raw_files[0])
        .expect("claim")
        .expect("claimed");
    assert!(claimed
        .file_name()
        .unwrap()
        .to_str()
        .unwrap()
        .starts_with(".claiming-"));
    assert_eq!(t.prompt, "recovered wake");

    // 2) Torn trailing line without `\n` in `events.jsonl` is repaired before appending new records.
    fs::write(layout.event_log_path(), "{\"seq\":1,\"torn\":true").expect("write torn");

    let panic_attempts = Arc::new(AtomicUsize::new(0));
    let seen_retry_note = Arc::new(AtomicBool::new(false));
    let engine: Arc<dyn Engine> = Arc::new(MockEngine::from_fn({
        let panic_attempts = Arc::clone(&panic_attempts);
        let seen_retry_note = Arc::clone(&seen_retry_note);
        move |req| {
            if req.prompt.contains("POISON_PANIC") {
                if req.prompt.contains("retry attempt #") {
                    seen_retry_note.store(true, Ordering::SeqCst);
                }
                panic_attempts.fetch_add(1, Ordering::SeqCst);
                panic!("simulated worker panic");
            }
            Ok(TurnResult {
                response: format!("ok: {}", req.prompt.lines().last().unwrap_or("")),
                session_id: Some("s-dur".into()),
                served_model: Some("mock".into()),
                usage: None,
            })
        }
    }));

    let stop = Arc::new(AtomicBool::new(false));
    let k = {
        let layout = layout.clone();
        let stop = Arc::clone(&stop);
        thread::spawn(move || run_kernel(layout, engine, stop))
    };
    wait_ready(&layout);

    // Push poison event that panics on every attempt -> caught, retried up to 3, then quarantined!
    InboxSpool::new(layout.inbox_dir())
        .push(&Event {
            id: "poison-1".into(),
            addr: Address::try_new("cli:poison").expect("addr"),
            kind: EventKind::Message,
            sender: "derek".into(),
            sender_id: None,
            trust: Some(TrustTier::Owner),
            text: "POISON_PANIC".into(),
            ts_ms: now_ms(),
            from_bot: false,
            ambient: false,
            addressed_to_other: false,
        })
        .expect("push poison");

    let replies = wait_outbox(&layout, "cli", 2, Duration::from_secs(6));
    stop.store(true, Ordering::Relaxed);
    assert_eq!(k.join().expect("join").expect("ok"), KernelExit::Shutdown);

    assert_eq!(panic_attempts.load(Ordering::SeqCst), 3);
    assert!(seen_retry_note.load(Ordering::SeqCst));
    assert!(
        replies.iter().any(|r| r.text.contains("recovered wake")),
        "expected abandoned timer to fire: {replies:?}"
    );
    assert!(
        replies.iter().any(|r| r.text.contains("quarantined")),
        "expected quarantine notice: {replies:?}"
    );
    assert_eq!(
        fs::read_dir(layout.inbox_dir().join(".poison"))
            .expect("poison dir")
            .count(),
        1
    );
    // Every appended line after the torn prefix must parse cleanly as valid JSON.
    let raw_log = fs::read_to_string(layout.event_log_path()).expect("read log");
    let valid_lines = raw_log
        .lines()
        .skip(1)
        .filter(|l| serde_json::from_str::<serde_json::Value>(l).is_ok())
        .count();
    assert!(
        valid_lines >= 2,
        "expected clean JSONL lines after torn line: {raw_log}"
    );

    let _ = fs::remove_dir_all(layout.root());
}

#[test]
fn plugin_progress_lines_and_sender_id_flow_to_outbox() {
    use krill::store::TaskStatus;
    use std::os::unix::fs::PermissionsExt;

    let layout = temp_layout("progress-outbox");
    let script = layout.root().join("fake-engine.sh");
    fs::write(
        &script,
        r#"#!/bin/sh
cat >/dev/null
printf '{"progress":{"title":"Inspecting git log","tasks":[{"id":"p1","title":"Compare git history","status":"in_progress"},{"id":"p2","title":"Record causes","status":"pending"}]}}\n'
sleep 0.05
printf '{"progress":{"title":"2/2 complete","tasks":[{"id":"p1","title":"Compare git history","status":"complete"},{"id":"p2","title":"Record causes","status":"complete"}]}}\n'
printf '{"response":"Tracked both down.","session_id":"s-prog"}\n'
"#,
    )
    .expect("write script");
    fs::set_permissions(&script, fs::Permissions::from_mode(0o700)).expect("chmod");

    let engine: Arc<dyn Engine> = Arc::new(PluginEngine::new(
        script,
        Vec::new(),
        Duration::from_secs(10),
    ));
    let stop = Arc::new(AtomicBool::new(false));
    let k = {
        let layout = layout.clone();
        let stop = Arc::clone(&stop);
        thread::spawn(move || run_kernel(layout, engine, stop))
    };
    wait_ready(&layout);

    InboxSpool::new(layout.inbox_dir())
        .push(&Event {
            id: "slack-prog-1".into(),
            addr: Address::try_new("slack:channel:C123:1700.1").expect("addr"),
            kind: EventKind::Message,
            sender: "Shay (U999)".into(),
            sender_id: Some("U999".into()),
            trust: Some(TrustTier::Owner),
            text: "trace both bugs".into(),
            ts_ms: now_ms(),
            from_bot: false,
            ambient: false,
            addressed_to_other: false,
        })
        .expect("push");

    let msgs = wait_outbox(&layout, "slack", 2, Duration::from_secs(5));
    stop.store(true, Ordering::Relaxed);
    assert_eq!(k.join().expect("join").expect("ok"), KernelExit::Shutdown);

    assert!(
        msgs.iter().any(|m| m.partial && m.progress.is_some()),
        "expected streamed progress partial: {msgs:?}"
    );
    let final_msg = msgs
        .into_iter()
        .find(|m| !m.partial)
        .expect("expected final outbox reply");
    assert_eq!(final_msg.text, "Tracked both down.");
    assert_eq!(final_msg.recipient_id.as_deref(), Some("U999"));
    let prog = final_msg.progress.expect("expected finalized progress");
    assert_eq!(prog.title.as_deref(), Some("2/2 complete"));
    assert_eq!(prog.tasks.len(), 2);
    assert!(prog.tasks.iter().all(|t| t.status == TaskStatus::Complete));

    let _ = fs::remove_dir_all(layout.root());
}

#[test]
fn kernel_auto_recovers_stale_cli_session_with_fresh_session_and_system_prompt() {
    use std::os::unix::fs::PermissionsExt;

    let layout = temp_layout("stale-session-recover");
    layout.ensure_dirs().expect("dirs");
    let addr = Address::try_new("cli:stale-dm").expect("addr");
    krill::store::ThreadStore::new(layout.threads_dir())
        .save(&krill::store::ThreadRecord {
            addr: addr.clone(),
            session_id: Some("stale-sid-old".into()),
            engine: None,
            last_model: None,
            updated_ms: now_ms(),
            prompt_hash: Some(12345),
            usage: None,
            revision: 1,
        })
        .expect("seed thread");

    let script = layout.root().join("fake-cli.sh");
    fs::write(
        &script,
        r#"#!/bin/sh
body=$(cat)
if [ "$KRILL_SESSION_ID" = "stale-sid-old" ]; then
  echo "No conversation found with session ID: stale-sid-old" >&2
  exit 1
fi
case "$body" in
  *"[Runtime]"*"previous CLI session was unavailable"*"hello after workdir change"*)
    printf '{"response":"Recovered cleanly on fresh session.","session_id":"fresh-sid-new"}\n'
    ;;
  *)
    echo "missing system prompt or recovery notice in stdin" >&2
    exit 1
    ;;
esac
"#,
    )
    .expect("write script");
    fs::set_permissions(&script, fs::Permissions::from_mode(0o700)).expect("chmod");

    let engine: Arc<dyn Engine> = Arc::new(PluginEngine::new(
        script,
        Vec::new(),
        Duration::from_secs(10),
    ));
    let stop = Arc::new(AtomicBool::new(false));
    let k = {
        let layout = layout.clone();
        let stop = Arc::clone(&stop);
        thread::spawn(move || run_kernel(layout, engine, stop))
    };
    wait_ready(&layout);

    InboxSpool::new(layout.inbox_dir())
        .push(&Event {
            id: "stale-evt-1".into(),
            addr: addr.clone(),
            kind: EventKind::Message,
            sender: "Derek".into(),
            sender_id: None,
            trust: Some(TrustTier::Owner),
            text: "hello after workdir change".into(),
            ts_ms: now_ms(),
            from_bot: false,
            ambient: false,
            addressed_to_other: false,
        })
        .expect("push");

    let msgs = wait_outbox(&layout, "cli", 1, Duration::from_secs(5));
    stop.store(true, Ordering::Relaxed);
    assert_eq!(k.join().expect("join").expect("ok"), KernelExit::Shutdown);

    assert_eq!(msgs[0].text, "Recovered cleanly on fresh session.");
    let updated = krill::store::ThreadStore::new(layout.threads_dir())
        .load(&addr)
        .expect("load thread")
        .expect("thread exists");
    assert_eq!(updated.session_id.as_deref(), Some("fresh-sid-new"));
    let _ = fs::remove_dir_all(layout.root());
}

#[test]
fn stateless_heartbeat_preserves_thread_session_and_applies_low_effort() {
    use krill::error::Result;
    use serde_json::json;

    struct SeenTurn {
        session_id: Option<String>,
        effort: Option<String>,
        ephemeral: Option<String>,
        has_system: bool,
    }
    struct EffortEngine {
        seen: Arc<Mutex<Vec<SeenTurn>>>,
    }
    impl Engine for EffortEngine {
        fn run_turn(&self, req: &TurnRequest<'_>) -> Result<TurnResult> {
            let effort = req
                .env
                .iter()
                .rev()
                .find(|(k, _)| k == "KRILL_EFFORT")
                .map(|(_, v)| v.clone());
            let ephemeral = req
                .env
                .iter()
                .rev()
                .find(|(k, _)| k == "KRILL_EPHEMERAL_SESSION")
                .map(|(_, v)| v.clone());
            self.seen.lock().expect("lock").push(SeenTurn {
                session_id: req.session_id.map(str::to_string),
                effort,
                ephemeral,
                has_system: req.system.is_some(),
            });
            Ok(TurnResult {
                response: if req.prompt.contains("ALERT_NOW") {
                    "Disk hit 95%.".into()
                } else {
                    "NO_UPDATE".into()
                },
                session_id: Some("ephemeral-hb-sid".into()),
                served_model: Some("lean-hb".into()),
                usage: None,
            })
        }

        fn info(&self) -> Value {
            json!({ "kind": "mock", "engine": "mock-effort", "model": "big", "effort": "max" })
        }
    }

    let layout = temp_layout("stateless-hb");
    layout.ensure_dirs().expect("dirs");
    let addr = Address::try_new("cli:owner-dm").expect("addr");
    krill::store::ThreadStore::new(layout.threads_dir())
        .save(&krill::store::ThreadRecord {
            addr: addr.clone(),
            session_id: Some("dm-long-session-42".into()),
            engine: Some("mock-effort".into()),
            last_model: Some("big".into()),
            updated_ms: 1_000,
            prompt_hash: Some(999),
            usage: None,
            revision: 3,
        })
        .expect("seed dm thread");

    let seen = Arc::new(Mutex::new(Vec::new()));
    let engine: Arc<dyn Engine> = Arc::new(EffortEngine {
        seen: Arc::clone(&seen),
    });
    let stop = Arc::new(AtomicBool::new(false));
    let k = {
        let layout = layout.clone();
        let stop = Arc::clone(&stop);
        thread::spawn(move || run_kernel(layout, engine, stop))
    };
    wait_ready(&layout);

    InboxSpool::new(layout.inbox_dir())
        .push(&Event {
            id: "hb-sig-1".into(),
            addr: addr.clone(),
            kind: EventKind::Signal,
            sender: "heartbeat".into(),
            sender_id: None,
            trust: None,
            text: "ALERT_NOW".into(),
            ts_ms: now_ms(),
            from_bot: false,
            ambient: false,
            addressed_to_other: false,
        })
        .expect("push hb signal");

    let msgs = wait_outbox(&layout, "cli", 1, Duration::from_secs(5));
    stop.store(true, Ordering::Relaxed);
    assert_eq!(k.join().expect("join").expect("ok"), KernelExit::Shutdown);

    assert_eq!(msgs[0].text, "Disk hit 95%.");
    let calls = seen.lock().expect("lock");
    assert_eq!(calls.len(), 1);
    assert_eq!(
        calls[0].session_id, None,
        "heartbeat must run statelessly without DM session_id"
    );
    assert_eq!(
        calls[0].effort.as_deref(),
        Some("low"),
        "heartbeat must downgrade max effort to low"
    );
    assert_eq!(
        calls[0].ephemeral.as_deref(),
        Some("1"),
        "heartbeat must mark KRILL_EPHEMERAL_SESSION=1"
    );
    assert!(
        calls[0].has_system,
        "stateless heartbeat must send full cacheable system prompt"
    );

    let thread_after = krill::store::ThreadStore::new(layout.threads_dir())
        .load(&addr)
        .expect("load thread")
        .expect("thread still exists");
    assert_eq!(
        thread_after.session_id.as_deref(),
        Some("dm-long-session-42"),
        "stateless heartbeat must never overwrite user's DM session_id"
    );
    assert_eq!(thread_after.updated_ms, 1_000);
    let _ = fs::remove_dir_all(layout.root());
}

#[test]
fn one_hop_fallback_triggers_on_quota_without_clobbering_primary_session() {
    use krill::error::Error;
    use serde_json::json;

    let layout = temp_layout("one-hop-fallback");
    layout.ensure_dirs().expect("dirs");
    let addr = Address::try_new("cli:quota-dm").expect("addr");
    krill::store::ThreadStore::new(layout.threads_dir())
        .save(&krill::store::ThreadRecord {
            addr: addr.clone(),
            session_id: Some("primary-sid-77".into()),
            engine: Some("mock".into()),
            last_model: Some("primary-model".into()),
            updated_ms: 1_000,
            prompt_hash: Some(555),
            usage: None,
            revision: 2,
        })
        .expect("seed primary thread");

    let primary_calls = Arc::new(AtomicUsize::new(0));
    let primary: Arc<dyn Engine> = Arc::new(MockEngine::from_fn({
        let primary_calls = Arc::clone(&primary_calls);
        move |_req| {
            primary_calls.fetch_add(1, Ordering::SeqCst);
            Err(Error::msg("API HTTP 429: weekly usage limit reached"))
        }
    }));

    struct FallbackCall {
        session_id: Option<String>,
        has_system: bool,
        prompt: String,
    }
    struct FallbackMock {
        seen: Arc<Mutex<Vec<FallbackCall>>>,
    }
    impl Engine for FallbackMock {
        fn run_turn(&self, req: &TurnRequest<'_>) -> krill::error::Result<TurnResult> {
            self.seen.lock().expect("lock").push(FallbackCall {
                session_id: req.session_id.map(str::to_string),
                has_system: req.system.is_some(),
                prompt: req.prompt.to_string(),
            });
            Ok(TurnResult {
                response: "Answered by fallback.".into(),
                session_id: Some("fallback-ephemeral-sid".into()),
                served_model: Some("fallback-model".into()),
                usage: None,
            })
        }

        fn info(&self) -> Value {
            json!({ "kind": "mock", "engine": "fallback-mock", "model": "fallback-model" })
        }
    }

    let fb_seen = Arc::new(Mutex::new(Vec::new()));
    let fallback: Arc<dyn Engine> = Arc::new(FallbackMock {
        seen: Arc::clone(&fb_seen),
    });

    let stop = Arc::new(AtomicBool::new(false));
    let k = {
        let layout = layout.clone();
        let stop = Arc::clone(&stop);
        thread::spawn(move || run_kernel_with_fallback(layout, primary, Some(fallback), stop))
    };
    wait_ready(&layout);

    // Verify `run/ready` exposes fallback introspection cleanly.
    let ready: Value =
        serde_json::from_str(&fs::read_to_string(layout.ready_path()).expect("ready"))
            .expect("parse ready");
    assert_eq!(
        ready
            .get("fallback")
            .and_then(|v| v.get("engine"))
            .and_then(Value::as_str),
        Some("fallback-mock")
    );

    InboxSpool::new(layout.inbox_dir())
        .push(&Event {
            id: "quota-evt-1".into(),
            addr: addr.clone(),
            kind: EventKind::Message,
            sender: "Derek".into(),
            sender_id: None,
            trust: Some(TrustTier::Owner),
            text: "check status".into(),
            ts_ms: now_ms(),
            from_bot: false,
            ambient: false,
            addressed_to_other: false,
        })
        .expect("push");

    let msgs = wait_outbox(&layout, "cli", 1, Duration::from_secs(5));
    stop.store(true, Ordering::Relaxed);
    assert_eq!(k.join().expect("join").expect("ok"), KernelExit::Shutdown);

    assert_eq!(msgs[0].text, "Answered by fallback.");
    assert!(primary_calls.load(Ordering::SeqCst) >= 1);
    let fb_calls = fb_seen.lock().expect("lock");
    assert_eq!(fb_calls.len(), 1);
    assert_eq!(
        fb_calls[0].session_id, None,
        "fallback must run with session_id=None"
    );
    assert!(
        fb_calls[0].has_system,
        "fallback must receive fresh system prompt"
    );
    assert!(fb_calls[0].prompt.contains("running 1-hop fallback"));

    let thread_after = krill::store::ThreadStore::new(layout.threads_dir())
        .load(&addr)
        .expect("load thread")
        .expect("thread exists");
    assert_eq!(
        thread_after.session_id.as_deref(),
        Some("primary-sid-77"),
        "1-hop fallback must preserve primary session_id for seamless recovery"
    );
    assert_eq!(thread_after.engine.as_deref(), Some("mock"));
    let _ = fs::remove_dir_all(layout.root());
}
