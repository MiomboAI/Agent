//! Parity-lane tests: JS-supervisor behaviors ported slice by slice,
//! all against local fakes (fake Slack HTTP server, mock transports,
//! scripted engines). No real Slack, no real tokens.

use rust_supervisor_prototype::app::App;
use rust_supervisor_prototype::detect::DetectedEngine;
use rust_supervisor_prototype::engine::{Engine, MockEngine, Turn};
use rust_supervisor_prototype::heartbeat::Decision;
use rust_supervisor_prototype::tmux::Tmux;
use rust_supervisor_prototype::tools::ToolCall;
use rust_supervisor_prototype::transport::Outgoing;
use std::collections::VecDeque;
use rust_supervisor_prototype::state::Config;
use rust_supervisor_prototype::status::{status_lines, status_with_suffix};
use rust_supervisor_prototype::transport::{
    set_status_body, InboundMessage, MockTransport, SlackApi,
};
use std::net::TcpListener;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

#[path = "support/http.rs"]
mod http;
use http::fake_http;

fn temp_root(tag: &str) -> std::path::PathBuf {
    static SEQ: AtomicUsize = AtomicUsize::new(0);
    let dir = std::env::temp_dir().join(format!(
        "rs-parity-{tag}-{}-{}",
        std::process::id(),
        SEQ.fetch_add(1, Ordering::Relaxed)
    ));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

fn inbound_dm(text: &str) -> InboundMessage {
    InboundMessage {
        key: "dm:D1".to_string(),
        channel: "D1".to_string(),
        reply_thread_ts: None,
        thread_root: "111.222".to_string(),
        message_ts: None,
        user: "U1".to_string(),
        user_name: Some("Derek".to_string()),
        text: text.to_string(),
        is_mention: false,
        is_bridge: false,
        is_dm: true,
        is_addressed_to_other: false,
    }
}

/* ---------------- slice 1: thread status indicators ---------------- */

#[test]
fn set_status_body_shape_and_clear_omits_loading() {
    let body = set_status_body("C1", "9.9", "is thinking...", &["is thinking...".to_string()]);
    assert_eq!(body["channel_id"], "C1");
    assert_eq!(body["thread_ts"], "9.9");
    assert_eq!(body["status"], "is thinking...");
    assert_eq!(body["loading_messages"][0], "is thinking...");
    let cleared = set_status_body("C1", "9.9", "", &[]);
    assert_eq!(cleared["status"], "");
    assert!(cleared.get("loading_messages").is_none(), "clear form has no loading_messages");
}

#[test]
fn set_status_round_trip_against_fake_server() {
    let (base, captured) =
        fake_http::<8192>(vec![(200, String::new(), r#"{"ok":true}"#.to_string())]);
    let api = SlackApi::with_base_url("test-bot-token".to_string(), base);
    let loading = vec!["is working on it...".to_string(), "is verifying the details...".to_string()];
    api.set_thread_status("C77", "33.3", "is working on it... · 2 sub agents", &loading)
        .expect("setStatus against fake server");
    let caps = captured.lock().expect("captured lock");
    assert_eq!(caps.len(), 1);
    assert!(
        caps[0].request_line.starts_with("POST /assistant.threads.setStatus"),
        "got: {}",
        caps[0].request_line
    );
    assert!(caps[0].headers.to_lowercase().contains("authorization: bearer "));
    let body: serde_json::Value = serde_json::from_str(&caps[0].body).expect("json body");
    assert_eq!(body["channel_id"], "C77");
    assert_eq!(body["thread_ts"], "33.3");
    assert_eq!(body["status"], "is working on it... · 2 sub agents");
    assert_eq!(body["loading_messages"][1], "is verifying the details...");
}

#[test]
fn turn_sets_thinking_then_clears_status() {
    let dir = temp_root("status-turn");
    let transport = MockTransport::default();
    let app = App::new(
        Config::from_env(dir.clone()),
        MockEngine { reply: "hello back".to_string() },
        transport.clone(),
    )
    .expect("app");
    app.handle_inbound(&inbound_dm("hi")).expect("turn");
    let calls = transport.status_calls();
    assert_eq!(calls.len(), 2, "thinking at turn start, clear after the reply: {calls:?}");
    assert_eq!(calls[0].status, "is thinking...");
    assert_eq!(calls[0].channel, "D1");
    // Status targets the thread root (the DM message ts), like the JS.
    assert_eq!(calls[0].thread_ts, "111.222");
    assert_eq!(calls[0].loading_messages.len(), 4);
    assert_eq!(calls[1].status, "", "cleared after the reply with no sessions running");
    assert!(calls[1].loading_messages.is_empty());
    assert_eq!(transport.posted().len(), 1, "status calls are not messages");
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn thread_status_suffix_apply_and_clear() {
    let dir = temp_root("status-suffix");
    let transport = MockTransport::default();
    let app = App::new(
        Config::from_env(dir.clone()),
        MockEngine { reply: "ok".to_string() },
        transport.clone(),
    )
    .expect("app");
    app.set_thread_status("k", "C9", Some("5.5"), "working", Some(2));
    app.set_thread_status("k", "C9", Some("5.5"), "working", Some(1));
    // Count omitted: the previous count is kept (JS setThreadStatus).
    app.set_thread_status("k", "C9", Some("5.5"), "thinking", None);
    app.apply_thread_status("k");
    app.clear_thread_status("k");
    app.clear_thread_status("k"); // second clear is a no-op
    let calls = transport.status_calls();
    let statuses: Vec<&str> = calls.iter().map(|c| c.status.as_str()).collect();
    assert_eq!(
        statuses,
        vec![
            "is working on it... · 2 sub agents",
            "is working on it... · 1 sub agent",
            "is thinking... · 1 sub agent",
            "is thinking... · 1 sub agent", // apply re-sends the tracked status
            "",
        ]
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn status_lines_custom_file_used_by_turns() {
    let dir = temp_root("status-custom");
    std::fs::create_dir_all(&dir).expect("root");
    std::fs::write(
        dir.join("status-lines.json"),
        r#"{"thinking":["is turning it over..."],"working":["is on the case..."]}"#,
    )
    .expect("write status-lines.json");
    assert_eq!(status_lines(&dir, "working"), vec!["is on the case...".to_string()]);
    assert_eq!(status_with_suffix("is on the case...", 2), "is on the case... · 2 sub agents");
    let transport = MockTransport::default();
    let app = App::new(
        Config::from_env(dir.clone()),
        MockEngine { reply: "done".to_string() },
        transport.clone(),
    )
    .expect("app");
    app.handle_inbound(&inbound_dm("one")).expect("first turn");
    // Read fresh at each use: edit the file, the next turn differs.
    std::fs::write(dir.join("status-lines.json"), r#"{"thinking":["is mulling..."]}"#)
        .expect("rewrite status-lines.json");
    app.handle_inbound(&inbound_dm("two")).expect("second turn");
    let calls = transport.status_calls();
    assert_eq!(calls[0].status, "is turning it over...");
    assert_eq!(calls[2].status, "is mulling...");
    let _ = std::fs::remove_dir_all(&dir);
}

/* ---------------- slice 2: AGENT_TOOL_CALL tool loop ---------------- */

/// Engine that plays back scripted replies and records every prompt.
/// When the script runs out it repeats the fallback reply.
struct ScriptedEngine {
    prompts: Arc<Mutex<Vec<String>>>,
    replies: Mutex<VecDeque<String>>,
    fallback: String,
}

impl ScriptedEngine {
    fn new(replies: &[&str]) -> (Self, Arc<Mutex<Vec<String>>>) {
        let prompts = Arc::new(Mutex::new(Vec::new()));
        (
            ScriptedEngine {
                prompts: Arc::clone(&prompts),
                replies: Mutex::new(replies.iter().map(|s| s.to_string()).collect()),
                fallback: "script exhausted".to_string(),
            },
            prompts,
        )
    }
}

impl Engine for ScriptedEngine {
    fn turn(&self, prompt: &str, conversation_id: Option<&str>) -> Result<Turn, String> {
        self.prompts.lock().expect("prompts lock").push(prompt.to_string());
        let response = self
            .replies
            .lock()
            .expect("replies lock")
            .pop_front()
            .unwrap_or_else(|| self.fallback.clone());
        Ok(Turn {
            response,
            conversation_id: conversation_id
                .map(str::to_string)
                .or_else(|| Some("scripted-conv".to_string())),
            served_model: None,
        })
    }
}

/* Fake tmux: a shell script standing in for the tmux binary, with
 * per-session state files next to the script. `Tmux::with_bin`
 * points the app at it, so real tmux (sandbox-blocked here) is
 * never needed. Session files: <name>.session marks existence,
 * <name>.pane is the screen, <name>.sent logs send-keys input. */
const FAKE_TMUX: &str = r#"#!/bin/sh
d="$(dirname "$0")/fake-tmux-state"
mkdir -p "$d"
case "$1" in
  -V) echo "tmux 3.4 (fake)" ;;
  has-session) [ -f "$d/$3.session" ] ;;
  new-session)
    name="$4"
    : > "$d/$name.session"
    if [ ! -f "$d/$name.pane" ]; then printf 'fake tui ready\n❯ ' > "$d/$name.pane"; fi
    if [ "$#" -gt 9 ]; then
      shift 9
      [ "$#" = 6 ] && [ "$1" = ";" ] && [ "$2" = "set-option" ] &&
        [ "$3" = "-t" ] && [ "$5" = "@fh-job" ] || exit 1
      target="${4#=}"
      target="${target%:}"
      printf '%s\n' "$6" > "$d/$target.fh-job"
    fi
    ;;
  capture-pane)
    if [ -f "$d/$3.pane" ]; then cat "$d/$3.pane"; else echo "no such session" >&2; exit 1; fi
    ;;
  send-keys)
    name="$3"
    if [ "$4" = "-l" ]; then
      printf 'TEXT:%s\n' "$6" >> "$d/$name.sent"
      printf '%s' "$6" >> "$d/$name.pane"
    else
      printf 'KEY:%s\n' "$4" >> "$d/$name.sent"
    fi
    ;;
  list-sessions)
    found=0
    for f in "$d"/*.session; do
      [ -e "$f" ] || continue
      found=1
      n=$(basename "$f" .session)
      printf '%s|fake-created|1\n' "$n"
    done
    [ "$found" = "1" ] || { echo "no server running" >&2; exit 1; }
    ;;
  kill-session) rm -f "$d/$3.session" "$d/$3.pane" "$d/$3.sent" ;;
  *) echo "fake tmux: unknown command $1" >&2; exit 1 ;;
esac
"#;

fn install_fake_tmux(dir: &std::path::Path) -> Tmux {
    std::fs::create_dir_all(dir).expect("fake tmux dir");
    let script = dir.join("fake-tmux");
    std::fs::write(&script, FAKE_TMUX).expect("write fake tmux");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755))
            .expect("chmod fake tmux");
    }
    Tmux::with_bin("agent", &script.to_string_lossy())
}

fn fake_state(dir: &std::path::Path) -> std::path::PathBuf {
    dir.join("fake-tmux-state")
}

fn fake_session(dir: &std::path::Path, name: &str, pane: &str) {
    let state = fake_state(dir);
    std::fs::create_dir_all(&state).expect("fake state dir");
    std::fs::write(state.join(format!("{name}.session")), "").expect("session marker");
    std::fs::write(state.join(format!("{name}.pane")), pane).expect("pane content");
}

fn posted_texts(transport: &MockTransport) -> Vec<String> {
    transport
        .posted()
        .iter()
        .map(|o| match o {
            Outgoing::Message { text, .. } | Outgoing::Blocks { text, .. } => text.clone(),
            Outgoing::FileUpload { initial_comment, .. } => initial_comment.clone(),
        })
        .collect()
}

type ScriptedApp = (
    App<ScriptedEngine, MockTransport>,
    Arc<Mutex<Vec<String>>>,
    MockTransport,
    std::path::PathBuf,
);

fn scripted_app(tag: &str, replies: &[&str]) -> ScriptedApp {
    let dir = temp_root(tag);
    let (engine, prompts) = ScriptedEngine::new(replies);
    let transport = MockTransport::default();
    let mut app = App::new(Config::from_env(dir.clone()), engine, transport.clone()).expect("app");
    app.engine_retry_delay = Duration::from_millis(1);
    (app, prompts, transport, dir)
}

#[test]
fn tool_loop_executes_and_feeds_result_back() {
    let (mut app, prompts, transport, dir) = scripted_app(
        "loop-list",
        &[
            "On it.\nAGENT_TOOL_CALL {\"tool\":\"tmux_list\",\"args\":{}}",
            "All quiet — nothing is running right now.",
        ],
    );
    app.tmux = install_fake_tmux(&dir);
    app.handle_inbound(&inbound_dm("what is running?")).expect("turn");
    let prompts = prompts.lock().expect("prompts lock");
    assert_eq!(prompts.len(), 2, "initial turn plus one tool-result follow-up");
    assert!(prompts[1].starts_with("[Tool result: tmux_list]\n"), "got: {}", prompts[1]);
    assert!(prompts[1].contains("\"sessions\":[]"), "fake tmux lists nothing: {}", prompts[1]);
    assert!(prompts[1].contains("Otherwise, reply with your final answer to the user."));
    assert_eq!(
        posted_texts(&transport),
        vec!["On it.".to_string(), "All quiet — nothing is running right now.".to_string()],
        "the postable ack posts immediately, then the final answer"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn tool_loop_corrects_malformed_and_unknown_directives() {
    let (app, prompts, transport, dir) = scripted_app(
        "loop-malformed",
        &["AGENT_TOOL_CALL {\"tool\":\"tmux_list\",\"args\":", "Recovered, here is the answer."],
    );
    app.handle_inbound(&inbound_dm("hi")).expect("turn");
    let prompts = prompts.lock().expect("prompts lock");
    assert!(prompts[1].contains("malformed AGENT_TOOL_CALL directive"), "correction prompt: {}", prompts[1]);
    assert_eq!(posted_texts(&transport), vec!["Recovered, here is the answer.".to_string()]);
    assert!(!posted_texts(&transport).join(" ").contains("\"tool\""), "directive never posted raw");
    let _ = std::fs::remove_dir_all(&dir);

    // Unknown tool name with the marker: same protocol-error path.
    let (app, prompts, transport, dir) = scripted_app(
        "loop-unknown",
        &["AGENT_TOOL_CALL {\"tool\":\"teleport\",\"args\":{}}", "Plain answer this time."],
    );
    app.handle_inbound(&inbound_dm("hi")).expect("turn");
    let prompts = prompts.lock().expect("prompts lock");
    assert!(prompts[1].contains("malformed AGENT_TOOL_CALL directive"));
    assert_eq!(posted_texts(&transport), vec!["Plain answer this time.".to_string()]);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn tool_loop_withholds_scratchpad_ack_and_handles_trailing_prose() {
    let (mut app, prompts, transport, dir) = scripted_app(
        "loop-ack-withheld",
        &[
            "Let me check both sessions and see where \nAGENT_TOOL_CALL {\"tool\":\"tmux_list\",\"args\":{}}",
            "Final word.",
        ],
    );
    app.tmux = install_fake_tmux(&dir);
    app.handle_inbound(&inbound_dm("check")).expect("turn");
    assert_eq!(posted_texts(&transport), vec!["Final word.".to_string()], "dangling fragment withheld");
    let prompts = prompts.lock().expect("prompts lock");
    assert!(prompts[1].contains("was not shown to the user"), "corrected in-band: {}", prompts[1]);
    let _ = std::fs::remove_dir_all(&dir);

    let (mut app, prompts, transport, dir) = scripted_app(
        "loop-trailing",
        &[
            "AGENT_TOOL_CALL {\"tool\":\"tmux_list\",\"args\":{}}\nA quick word while I check.",
            "Final word.",
        ],
    );
    app.tmux = install_fake_tmux(&dir);
    app.handle_inbound(&inbound_dm("check")).expect("turn");
    assert_eq!(
        posted_texts(&transport),
        vec!["A quick word while I check.".to_string(), "Final word.".to_string()],
        "combined message posts separately from the call"
    );
    let prompts = prompts.lock().expect("prompts lock");
    assert!(prompts[1].contains("combined a tool call with a message"));
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn tool_loop_call_cap_ends_with_placeholder() {
    let (mut app, prompts, transport, dir) = scripted_app("loop-cap", &[]);
    app.tmux = install_fake_tmux(&dir);
    // Every reply is another tool call: the loop must stop at
    // MAX_TOOL_CALLS_PER_TURN follow-ups.
    app.engine.fallback = "AGENT_TOOL_CALL {\"tool\":\"tmux_list\",\"args\":{}}".to_string();
    app.handle_inbound(&inbound_dm("loop forever")).expect("turn");
    let prompts = prompts.lock().expect("prompts lock");
    assert_eq!(prompts.len(), 26, "initial turn + 25 tool-result follow-ups");
    assert_eq!(
        posted_texts(&transport),
        vec!["Acknowledged. I will attend to it.".to_string()],
        "a capped reply strips to nothing, so the JS placeholder posts"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn tmux_create_registers_supervision_and_status_count() {
    let dir = temp_root("create");
    let (engine, prompts) = ScriptedEngine::new(&[
        "On it — starting that work now.\nAGENT_TOOL_CALL {\"tool\":\"tmux_create\",\"args\":{\"name\":\"research\",\"task\":\"Investigate the thing\"}}",
        "The work is under way; I will report when it lands.",
    ]);
    let transport = MockTransport::default();
    let mut cfg = Config::from_env(dir.clone());
    cfg.sub_engine = "muse".to_string();
    cfg.sub_model = "muse-wonder-full-1.0".to_string();
    cfg.sub_effort = "high".to_string();
    let mut app = App::new(cfg, engine, transport.clone()).expect("app");
    app.engine_retry_delay = Duration::from_millis(1);
    app.tmux = install_fake_tmux(&dir);
    app.handle_inbound(&inbound_dm("please investigate the thing")).expect("turn");
    let prompts = prompts.lock().expect("prompts lock");
    assert!(prompts[1].contains("[Tool result: tmux_create]"), "got: {}", prompts[1]);
    assert!(prompts[1].contains("\"session\":\"agent-research\""));
    assert!(prompts[1].contains("\"status\":\"task sent to the session\""));
    assert!(prompts[1].contains("\"tui_ready\":true"), "fake composer reads ready: {}", prompts[1]);
    let task_file = dir.join("runtime/sessions/agent-research/TASK.md");
    assert_eq!(std::fs::read_to_string(&task_file).expect("TASK.md"), "Investigate the thing\n");
    let meta = std::fs::read_to_string(dir.join("state/tmux-sessions.json")).expect("tmux meta");
    assert!(meta.contains("Investigate the thing"), "birth provenance: {meta}");
    assert!(meta.contains("\"engine\": \"muse\"") || meta.contains("\"engine\":\"muse\""));
    let entry = app.supervision().get("dm:D1").cloned().expect("supervision registered");
    assert_eq!(entry.sessions, vec!["agent-research".to_string()]);
    let statuses: Vec<String> = transport.status_calls().iter().map(|c| c.status.clone()).collect();
    assert!(
        statuses.iter().any(|s| s.ends_with("· 1 sub agent")),
        "sub-agent count suffix while the session runs: {statuses:?}"
    );
    let sent = std::fs::read_to_string(fake_state(&dir).join("agent-research.sent")).expect("sent log");
    assert!(sent.contains("Read TASK.md in this directory"), "instruction sent to the child: {sent}");
    let job = std::fs::read_to_string(fake_state(&dir).join("agent-research.fh-job")).expect("job option");
    assert_eq!(job.trim(), entry.sessions[0], "job id joins to the supervised session");
    let changed = app.execute_tool(&ToolCall {
        tool: "config_set".to_string(),
        args: serde_json::json!({
            "slot": "subagents", "engine": "codex", "model": "later-model", "effort": "low"
        }),
        prose: String::new(),
        trailing_prose: String::new(),
    }, None, None);
    assert_eq!(changed["changed"], "subagents", "config switch: {changed}");
    let listed = app.execute_tool(&ToolCall {
        tool: "tmux_list".to_string(),
        args: serde_json::json!({}),
        prose: String::new(),
        trailing_prose: String::new(),
    }, None, None);
    assert_eq!(listed["sessions"].as_array().expect("sessions").len(), 1);
    let session = &listed["sessions"][0];
    assert_eq!(session["name"], "agent-research");
    assert_eq!(session["engine"], "muse", "birth engine survives the switch: {listed}");
    assert_eq!(session["model"], "muse-wonder-full-1.0", "birth model: {listed}");
    assert_eq!(session["effort"], "high", "birth effort: {listed}");
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn tmux_list_handles_legacy_birth_metadata_and_filters_foreign_sessions() {
    let (mut app, _prompts, _transport, dir) = scripted_app("list-legacy-birth", &[]);
    app.tmux = install_fake_tmux(&dir);
    for name in ["agent-legacy", "agent-missing", "agent-partial", "other-task", "agentish-task"] {
        fake_session(&dir, name, "ready");
    }
    std::fs::write(dir.join("state/tmux-sessions.json"), serde_json::json!({
        "agent-legacy": {"task": "legacy task", "createdBy": "U7"},
        "agent-partial": {"engine": "muse", "model": "old-model"},
        "other-task": {"engine": "codex", "model": "foreign-model", "effort": "high"}
    }).to_string()).expect("legacy tmux metadata");
    let listed = app.execute_tool(&ToolCall {
        tool: "tmux_list".to_string(),
        args: serde_json::json!({}),
        prose: String::new(),
        trailing_prose: String::new(),
    }, None, None);
    let sessions = listed["sessions"].as_array().expect("sessions");
    let names: Vec<_> = sessions.iter().map(|s| s["name"].as_str().expect("name")).collect();
    assert_eq!(names, ["agent-legacy", "agent-missing", "agent-partial"]);
    for session in &sessions[..2] {
        for field in ["engine", "model", "effort"] {
            assert_eq!(session.get(field), Some(&serde_json::Value::Null), "legacy {field}: {session}");
        }
    }
    assert_eq!(sessions[0]["task"], "legacy task");
    assert_eq!(sessions[0]["createdBy"], "U7");
    assert_eq!(sessions[2]["engine"], "muse");
    assert_eq!(sessions[2]["model"], "old-model");
    assert_eq!(sessions[2].get("effort"), Some(&serde_json::Value::Null));
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn heartbeat_birth_engine_annotation_uses_current_subagent_and_preserves_skip() {
    use serde_json::json;
    for (tag, metadata, description, mismatch) in [
        ("foreign", json!({"engine": "muse", "model": "birth-model", "effort": "high"}),
            "agent-birth (created on muse / birth-model)", true),
        ("foreign-no-model", json!({"engine": "muse"}), "agent-birth (created on muse)", true),
        ("matching", json!({"engine": "codex", "model": "earlier-codex-model"}),
            "agent-birth (created on codex / earlier-codex-model)", false),
        ("empty", json!({"engine": "", "model": "unknown-model"}), "agent-birth", false),
        ("legacy", json!({"task": "legacy task"}), "agent-birth", false),
        ("missing", json!(null), "agent-birth", false),
    ] {
        let (mut app, prompts, transport, dir) = scripted_app(tag, &["NO_UPDATE"]);
        app.tmux = install_fake_tmux(&dir);
        {
            let mut cfg = app.config();
            // The front engine matches the foreign birth engine: comparison
            // must use the current sub-agent slot, never the front slot.
            cfg.front_engine = "muse".to_string();
            cfg.sub_engine = "codex".to_string();
            cfg.sub_model = "current-model".to_string();
        }
        if !metadata.is_null() {
            std::fs::write(dir.join("state/tmux-sessions.json"),
                json!({"agent-birth": metadata}).to_string()).expect("birth metadata");
        }
        fake_session(&dir, "agent-birth", "working\nstep 1\nclock\ncounter\nfooter");
        app.supervise("dm:D1", "D1", vec!["agent-birth".to_string()], "watch birth provenance");
        assert_eq!(app.heartbeat_cycle(20_000_000), vec![("dm:D1".to_string(), Decision::Skip)],
            "{tag}: engine metadata alone must not force a heartbeat turn");
        assert!(prompts.lock().expect("prompts lock").is_empty(), "{tag}: unchanged pane spends no turn");
        std::fs::write(fake_state(&dir).join("agent-birth.pane"),
            "new progress\nstep 2\nclock\ncounter\nfooter").expect("changed pane");
        assert_eq!(app.heartbeat_cycle(20_300_000), vec![("dm:D1".to_string(), Decision::Turn)],
            "{tag}: changed pane earns a turn");
        let prompts = prompts.lock().expect("prompts lock");
        assert_eq!(prompts.len(), 1, "{tag}: one heartbeat prompt");
        let heartbeat = prompts[0].split_once("[Heartbeat]\n").expect("heartbeat prompt").1;
        assert!(heartbeat.starts_with(&format!("Sessions still running for this task: {description}.")),
            "{tag}: birth description: {heartbeat}");
        assert_eq!(heartbeat.contains("your current sub-agent engine is codex"), mismatch,
            "{tag}: mismatch annotation: {heartbeat}");
        assert_eq!(heartbeat.contains("sessions keep the engine they were created with"), mismatch,
            "{tag}: only known mismatches receive the warning: {heartbeat}");
        if mismatch {
            assert!(heartbeat.contains(&format!("Note: {description} —")),
                "{tag}: warning identifies the foreign session: {heartbeat}");
            assert!(heartbeat.contains("its own engine's limit"), "{tag}: limit attribution: {heartbeat}");
        }
        assert!(transport.posted().is_empty(), "{tag}: NO_UPDATE stays silent");
        let _ = std::fs::remove_dir_all(&dir);
    }
}

#[test]
fn heartbeat_steers_waiting_session_via_tools() {
    let dir = temp_root("hb-steer");
    let (engine, prompts) = ScriptedEngine::new(&[
        "AGENT_TOOL_CALL {\"tool\":\"tmux_read\",\"args\":{\"session\":\"agent-waiter\"}}",
        "AGENT_TOOL_CALL {\"tool\":\"tmux_send\",\"args\":{\"session\":\"agent-waiter\",\"text\":\"yes, proceed\"}}",
        "NO_UPDATE",
    ]);
    let transport = MockTransport::default();
    let mut cfg = Config::from_env(dir.clone());
    cfg.sub_engine = "muse".to_string();
    let mut app = App::new(cfg, engine, transport.clone()).expect("app");
    app.engine_retry_delay = Duration::from_millis(1);
    app.tmux = install_fake_tmux(&dir);
    fake_session(&dir, "agent-waiter", "working on the plan\nstep 1\n12:00\nc\nf");
    app.supervise("dm:D1", "D1", vec!["agent-waiter".to_string()], "watch the waiter");
    // The session becomes waiting AFTER registration: hashes were
    // seeded with the working screen, so this change earns the turn.
    std::fs::write(
        fake_state(&dir).join("agent-waiter.pane"),
        "Question: proceed with the plan? (yes/no)\nstep 1\n12:00\nc\nf",
    )
    .expect("pane becomes a question");
    let decisions = app.heartbeat_cycle(20_000_000);
    assert_eq!(decisions, vec![("dm:D1".to_string(), Decision::Turn)]);
    let sent = std::fs::read_to_string(fake_state(&dir).join("agent-waiter.sent")).expect("sent log");
    assert!(sent.contains("TEXT:yes, proceed"), "heartbeat answered the waiting session: {sent}");
    assert!(transport.posted().is_empty(), "NO_UPDATE posts nothing");
    assert!(app.supervision().contains_key("dm:D1"), "still-live work stays supervised");
    let prompts = prompts.lock().expect("prompts lock");
    assert!(prompts[0].contains("[Heartbeat]"), "heartbeat prompt: {}", prompts[0]);
    assert!(prompts[0].contains("read each running session, steer any that are stuck"));
    assert!(prompts[1].contains("[Tool result: tmux_read]"), "read result fed back: {}", prompts[1]);
    assert!(prompts[1].contains("proceed with the plan"), "pane text traveled via the tool, not the prompt");
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn config_get_and_set_round_trip_and_validation() {
    let (app, _prompts, _transport, dir) = scripted_app("config", &[]);
    app.set_detected_override(Some(vec![
        DetectedEngine::synthetic("muse", true),
        DetectedEngine::synthetic("agy", false),
    ]));
    let call = |tool: &str, args: serde_json::Value| ToolCall {
        tool: tool.to_string(),
        args,
        prose: String::new(),
        trailing_prose: String::new(),
    };
    let got = app.execute_tool(&call("config_get", serde_json::json!({})), Some("U1"), Some("D1"));
    assert_eq!(got["availableEngines"][0]["name"], "muse");
    assert_eq!(got["availableEngines"][0]["installed"], true);
    assert_eq!(got["heartbeat"]["inheritsFrontEnd"], true);
    assert_eq!(got["frontEnd"]["serves"], "conversation + heartbeat");

    let changed = app.execute_tool(
        &call("config_set", serde_json::json!({"slot":"front","model":"new-model-1","effort":"high"})),
        Some("U1"),
        Some("D1"),
    );
    assert_eq!(changed["changed"], "front");
    assert!(changed["configuration"].as_str().expect("summary").contains("new-model-1 @ high"));
    let env_text = std::fs::read_to_string(dir.join(".env")).expect(".env persisted");
    assert!(env_text.contains("AGENT_MODEL=new-model-1"), ".env: {env_text}");
    assert!(env_text.contains("AGENT_EFFORT=high"));
    assert_eq!(app.config().front_model, "new-model-1", "takes effect from the next turn");

    let bad_model = app.execute_tool(
        &call("config_set", serde_json::json!({"slot":"front","model":"bad model!"})),
        None,
        None,
    );
    assert!(bad_model["error"].as_str().expect("error").contains("implausible model id"), "{bad_model}");
    let bad_slot = app.execute_tool(&call("config_set", serde_json::json!({"slot":"middle"})), None, None);
    assert!(bad_slot["error"].as_str().expect("error").contains("slot must be front, subagents or heartbeat"));
    let nothing = app.execute_tool(&call("config_set", serde_json::json!({"slot":"subagents"})), None, None);
    assert_eq!(nothing["error"], "config_set: nothing to change");
    let hb_engine = app.execute_tool(
        &call("config_set", serde_json::json!({"slot":"heartbeat","engine":"muse","model":"x-1"})),
        None,
        None,
    );
    assert!(hb_engine["error"].as_str().expect("error").contains("shares the front-end engine"));
    let unknown_engine = app.execute_tool(
        &call("config_set", serde_json::json!({"slot":"front","engine":"warp"})),
        None,
        None,
    );
    assert!(unknown_engine["error"].as_str().expect("error").contains("unknown engine warp (supported:"));
    let unknown_tool = app.execute_tool(&call("teleport", serde_json::json!({})), None, None);
    assert_eq!(unknown_tool["error"], "unknown tool: teleport");
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn config_slots_clear_effort_and_validate_before_persisting() {
    use serde_json::json;
    let (app, _prompts, _transport, dir) = scripted_app("config-slots", &[]);
    let set = |args| app.execute_tool(&ToolCall {
        tool: "config_set".into(), args, prose: String::new(), trailing_prose: String::new(),
    }, None, None);
    for (slot, prefix) in [("front", "AGENT"), ("subagents", "SUBAGENT"), ("heartbeat", "HEARTBEAT")] {
        for cleared in [json!(""), json!(null)] {
            let changed = set(json!({"slot":slot,"model":"new-model","effort":"high"}));
            assert_eq!(changed["changed"], slot);
            let env = std::fs::read_to_string(dir.join(".env")).expect("saved env");
            assert!(env.contains(&format!("{prefix}_MODEL=new-model")), "{env}");
            assert!(env.contains(&format!("{prefix}_EFFORT=high")), "{env}");
            {
                let cfg = app.config();
                let (model, effort) = match slot {
                    "front" => (&cfg.front_model, &cfg.front_effort),
                    "subagents" => (&cfg.sub_model, &cfg.sub_effort),
                    _ => (&cfg.heartbeat_model, &cfg.heartbeat_effort),
                };
                assert_eq!((model.as_str(), effort.as_str()), ("new-model", "high"));
            }
            assert_eq!(set(json!({"slot":slot,"effort":cleared}))["changed"], slot);
            let env = std::fs::read_to_string(dir.join(".env")).expect("saved env");
            assert!(!env.contains(&format!("{prefix}_EFFORT=")), "{env}");
            let cfg = app.config();
            let effort = match slot {
                "front" => &cfg.front_effort,
                "subagents" => &cfg.sub_effort,
                _ => &cfg.heartbeat_effort,
            };
            assert!(effort.is_empty(), "{slot}: {effort}");
        }
    }
    let env_before = std::fs::read_to_string(dir.join(".env")).expect("saved env");
    let config_before = format!("{:?}", *app.config());
    for slot in ["front", "subagents", "heartbeat"] {
        for (extra, expected) in [
            (json!({"engine":"warp","model":"bad model!","effort":"bad effort!"}),
                if slot == "heartbeat" { "shares the front-end engine" } else { "unknown engine warp" }),
            (json!({"model":"bad model!","effort":"bad effort!"}), "implausible model id: bad model!"),
            (json!({"model":"would-change","effort":"bad effort!"}), "implausible effort: bad effort!"),
        ] {
            let mut args = extra;
            args["slot"] = json!(slot);
            let result = set(args);
            assert!(result["error"].as_str().expect("validation error").contains(expected), "{result}");
            assert_eq!(std::fs::read_to_string(dir.join(".env")).unwrap(), env_before);
            assert_eq!(format!("{:?}", *app.config()), config_before);
        }
    }
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn tmux_tool_errors_and_long_send_via_file() {
    let (mut app, _prompts, _transport, dir) = scripted_app("tmux-tools", &[]);
    app.tmux = install_fake_tmux(&dir);
    let call = |tool: &str, args: serde_json::Value| ToolCall {
        tool: tool.to_string(),
        args,
        prose: String::new(),
        trailing_prose: String::new(),
    };
    // Foreign sessions are refused before anything runs.
    let foreign = app.execute_tool(
        &call("tmux_read", serde_json::json!({"session":"someone-elses"})),
        None,
        None,
    );
    assert!(foreign["error"].as_str().expect("error").contains("must be one of your own agent-* sessions"), "{foreign}");
    let missing = app.execute_tool(
        &call("tmux_send", serde_json::json!({"session":"agent-ghost","text":"boo"})),
        None,
        None,
    );
    assert_eq!(missing["error"], "no such session: agent-ghost");
    let no_task = app.execute_tool(
        &call("tmux_create", serde_json::json!({"name":"x","task":"  "})),
        None,
        None,
    );
    assert_eq!(no_task["error"], "tmux_create requires a non-empty task");

    // Long text (>1800 chars) travels as an INPUT file.
    fake_session(&dir, "agent-long", "ready\n❯ ");
    let long = "y".repeat(1900);
    let sent = app.execute_tool(
        &call("tmux_send", serde_json::json!({"session":"agent-long","text":long})),
        None,
        None,
    );
    assert_eq!(sent["sent"], true, "{sent}");
    let sent_log = std::fs::read_to_string(fake_state(&dir).join("agent-long.sent")).expect("sent log");
    assert!(sent_log.contains("Read INPUT-"), "long text replaced by a file pointer: {sent_log}");
    let session_dir = dir.join("runtime/sessions/agent-long");
    let input = std::fs::read_dir(&session_dir)
        .expect("session dir")
        .filter_map(|e| e.ok())
        .find(|e| e.file_name().to_string_lossy().starts_with("INPUT-"))
        .expect("INPUT file written");
    assert_eq!(std::fs::read_to_string(input.path()).expect("input body").trim().len(), 1900);
    let _ = std::fs::remove_dir_all(&dir);
}

/* ---------------- slice 3: present_choices ---------------- */

fn choice_record_ts(dir: &std::path::Path) -> String {
    let text = std::fs::read_to_string(dir.join("state/choices.json")).expect("choices store");
    let store: serde_json::Value = serde_json::from_str(&text).expect("choices json");
    store
        .as_object()
        .and_then(|o| o.keys().next().cloned())
        .expect("one pending choice record")
}

fn posted_blocks(transport: &MockTransport) -> (String, serde_json::Value) {
    transport
        .posted()
        .iter()
        .find_map(|o| match o {
            Outgoing::Blocks { text, blocks, .. } => Some((text.clone(), blocks.clone())),
            _ => None,
        })
        .expect("a Blocks post")
}

#[test]
fn present_choices_posts_buttons_and_click_round_trips() {
    let (app, prompts, transport, dir) = scripted_app(
        "choices",
        &[
            "AGENT_TOOL_CALL {\"tool\":\"present_choices\",\"args\":{\"question\":\"Proceed with the plan?\",\"options\":[\"Yes\",\"No\",\"Yes\"]}}",
            "Awaiting your call.",
            "Proceeding, then — on it now.",
        ],
    );
    app.handle_inbound(&inbound_dm("should we proceed?")).expect("choices turn");
    // The question went out as section + actions blocks, deduped.
    let (text, blocks) = posted_blocks(&transport);
    assert_eq!(text, "Proceed with the plan?");
    let elements = blocks[1]["elements"].as_array().expect("buttons");
    assert_eq!(elements.len(), 2, "duplicate Yes collapsed");
    assert_eq!(elements[0]["text"]["text"], "Yes");
    // The tool result told the agent to end its turn briefly.
    let p = prompts.lock().expect("prompts lock");
    assert!(p[1].contains("\"presented\":true"), "tool result: {}", p[1]);
    assert!(p[1].contains("End your turn with one brief line"));
    drop(p);
    assert_eq!(posted_texts(&transport).last().map(String::as_str), Some("Awaiting your call."));
    // The pending record is persisted under the posted message ts.
    let msg_ts = choice_record_ts(&dir);
    let store_text = std::fs::read_to_string(dir.join("state/choices.json")).expect("store");
    assert!(store_text.contains("\"key\": \"dm:D1\""), "record: {store_text}");

    // The click, shaped as Slack delivers it.
    let payload = serde_json::json!({
        "user": { "id": "U1" },
        "channel": { "id": "D1" },
        "message": { "ts": msg_ts, "text": text, "blocks": blocks },
        "actions": [{ "action_id": "agent_choice", "value": elements[0]["value"] }],
    });
    let statuses_before = transport.status_calls().len();
    let outcome = app
        .handle_block_action(&payload, "UBOT", Some("Derek"))
        .expect("block action")
        .expect("actionable");
    assert_eq!(outcome, rust_supervisor_prototype::app::HandleOutcome::Posted);
    // Message updated: buttons replaced by the verdict.
    let updates = transport.updates();
    assert_eq!(updates.len(), 1);
    assert_eq!(updates[0].ts, msg_ts);
    let updated = updates[0].blocks.as_array().expect("updated blocks");
    assert!(updated.iter().all(|b| b["type"] != "actions"), "buttons removed");
    let verdict = updated.last().expect("verdict block");
    assert_eq!(verdict["elements"][0]["text"], "✓ *Derek* chose: *Yes*");
    // Record consumed; choice delivered as the next user message.
    let store_text = std::fs::read_to_string(dir.join("state/choices.json")).expect("store after");
    assert!(!store_text.contains(&msg_ts), "record deleted after the click");
    let p = prompts.lock().expect("prompts lock");
    assert_eq!(p.last().map(String::as_str), Some("[Derek]\nYes"), "choice arrives as a typed message");
    assert_eq!(posted_texts(&transport).last().map(String::as_str), Some("Proceeding, then — on it now."));
    // A choice turn counts as typing: the indicator went up again.
    let calls = transport.status_calls();
    assert!(
        calls[statuses_before..].iter().any(|c| c.status == "is thinking..."),
        "choice turn sets the typing status: {:?}",
        &calls[statuses_before..]
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn present_choices_validation_and_typed_answer() {
    let (app, _prompts, transport, dir) = scripted_app(
        "choices-validate",
        &[
            "AGENT_TOOL_CALL {\"tool\":\"present_choices\",\"args\":{\"question\":\"Pick\",\"options\":[\"A\",\"B\",\"C\",\"D\",\"E\",\"F\",\"G\"]}}",
            "Your call.",
            "Typed answers count too — noted.",
        ],
    );
    // Validation errors, direct.
    assert_eq!(
        app.present_choices(&serde_json::json!({"options":["A","B"]}), "dm:D1", "D1", None, None)
            .expect_err("no question"),
        "present_choices requires a question"
    );
    assert_eq!(
        app.present_choices(
            &serde_json::json!({"question":"Q?","options":["only","only"]}),
            "dm:D1",
            "D1",
            None,
            None
        )
        .expect_err("one distinct option"),
        "present_choices requires at least two distinct options"
    );
    // Seven options are capped at five buttons.
    app.handle_inbound(&inbound_dm("pick something")).expect("turn");
    let (_text, blocks) = posted_blocks(&transport);
    assert_eq!(blocks[1]["elements"].as_array().expect("buttons").len(), 5);
    // A typed answer is an ordinary turn; the pending record stays.
    let ts = choice_record_ts(&dir);
    app.handle_inbound(&inbound_dm("B")).expect("typed answer turn");
    assert_eq!(posted_texts(&transport).last().map(String::as_str), Some("Typed answers count too — noted."));
    assert_eq!(choice_record_ts(&dir), ts, "typing does not consume the record (a later tap still routes)");
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn block_action_guards_ignore_non_choices() {
    let (app, _prompts, transport, dir) = scripted_app("choices-guards", &[]);
    let base = |action_id: &str, value: serde_json::Value, user: &str| {
        serde_json::json!({
            "user": { "id": user },
            "channel": { "id": "D1" },
            "message": { "ts": "9.9", "text": "q", "blocks": [] },
            "actions": [{ "action_id": action_id, "value": value }],
        })
    };
    for payload in [
        base("other_action", serde_json::json!("{\"k\":\"dm:D1\",\"o\":\"Yes\"}"), "U1"),
        base("agent_choice", serde_json::json!("not json"), "U1"),
        base("agent_choice", serde_json::json!("{\"k\":\"dm:D1\",\"o\":\"\"}"), "U1"),
        base("agent_choice", serde_json::json!("{\"k\":\"dm:D1\",\"o\":\"Yes\"}"), "UBOT"),
    ] {
        let out = app.handle_block_action(&payload, "UBOT", None).expect("handled");
        assert_eq!(out, None, "ignored: {payload}");
    }
    assert!(transport.updates().is_empty());
    assert!(transport.posted().is_empty());
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn block_actions_envelope_over_fake_ws() {
    use rust_supervisor_prototype::transport::SocketModeClient;
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind fake ws");
    let addr = listener.local_addr().expect("fake ws addr");
    let acks = Arc::new(Mutex::new(Vec::new()));
    let ack_cap = Arc::clone(&acks);
    let server = std::thread::spawn(move || {
        let (stream, _) = listener.accept().expect("ws accept");
        stream.set_read_timeout(Some(Duration::from_secs(10))).ok();
        let mut ws = tungstenite::accept(stream).expect("ws handshake");
        let frame = r#"{"envelope_id":"env-act","type":"block_actions","payload":{"user":{"id":"U1"},"channel":{"id":"D1"},"message":{"ts":"5.5","text":"Proceed?","blocks":[]},"actions":[{"action_id":"agent_choice","value":"{\"k\":\"dm:D1\",\"o\":\"Yes\"}"}]}}"#;
        ws.send(tungstenite::Message::Text(frame.into())).expect("send block_actions");
        if let Ok(tungstenite::Message::Text(t)) = ws.read() {
            ack_cap.lock().expect("ack lock").push(t.to_string());
        }
        let _ = ws.send(tungstenite::Message::Text(r#"{"type":"disconnect","reason":"done"}"#.into()));
        let _ = ws.close(None);
    });
    let api = SlackApi::with_base_url("fake".to_string(), "http://127.0.0.1:1".to_string());
    let client = SocketModeClient::new(api, "test-app-token".to_string(), "UBOT".to_string(), None);
    let stop = AtomicBool::new(false);
    let received = Arc::new(Mutex::new(Vec::new()));
    let rec = Arc::clone(&received);
    let mut handler = |_msg: rust_supervisor_prototype::transport::InboundMessage| {};
    let mut action_handler = move |payload: serde_json::Value| {
        rec.lock().expect("received lock").push(payload);
    };
    client
        .serve_ws_url_with_actions(&format!("ws://{addr}/"), &stop, &mut handler, &mut action_handler)
        .expect("serve one fake socket");
    server.join().expect("fake ws thread");
    let received = received.lock().expect("received lock");
    assert_eq!(received.len(), 1);
    assert_eq!(received[0]["actions"][0]["action_id"], "agent_choice");
    let acks = acks.lock().expect("ack lock");
    assert_eq!(acks.len(), 1, "block-action envelope acked first");
    assert!(acks[0].contains("env-act"));
}

#[test]
fn block_action_fake_http_update_round_trip() {
    // chat.update + postMessage-with-blocks against the fake API.
    let (base, captured) = fake_http::<8192>(vec![
        (200, String::new(), r#"{"ok":true,"ts":"777.1"}"#.to_string()),
        (200, String::new(), r#"{"ok":true}"#.to_string()),
    ]);
    let transport = rust_supervisor_prototype::transport::RealSlackTransport::with_base_url(
        "test-bot-token".to_string(),
        base,
    );
    use rust_supervisor_prototype::transport::Transport;
    let ts = transport
        .post_returning_ts(Outgoing::Blocks {
            channel: "D1".to_string(),
            thread_ts: None,
            text: "Proceed?".to_string(),
            blocks: rust_supervisor_prototype::tools::choices_blocks(
                "Proceed?",
                &["Yes".to_string(), "No".to_string()],
                "dm:D1",
            ),
        })
        .expect("post blocks");
    assert_eq!(ts.as_deref(), Some("777.1"), "ts returned for the pending record");
    transport
        .update_message("D1", "777.1", "Proceed?", &serde_json::json!([]))
        .expect("chat.update");
    let caps = captured.lock().expect("captured lock");
    assert!(caps[0].request_line.starts_with("POST /chat.postMessage"));
    let body: serde_json::Value = serde_json::from_str(&caps[0].body).expect("post body");
    assert_eq!(body["blocks"][1]["type"], "actions");
    assert!(caps[1].request_line.starts_with("POST /chat.update"), "got: {}", caps[1].request_line);
    let body: serde_json::Value = serde_json::from_str(&caps[1].body).expect("update body");
    assert_eq!(body["ts"], "777.1");
}

/* ---------------- slice 4: file attach for 3+ chunks ---------------- */

fn long_reply() -> String {
    // ~120 lines of ~100 chars: well past three 3900-char chunks.
    (0..120)
        .map(|i| format!("Finding {i}: {}", "detail ".repeat(12)))
        .collect::<Vec<_>>()
        .join("\n")
}

#[test]
fn long_reply_attaches_as_file_with_lead_comment() {
    let dir = temp_root("attach");
    let transport = MockTransport::default();
    let app = App::new(
        Config::from_env(dir.clone()),
        MockEngine { reply: long_reply() },
        transport.clone(),
    )
    .expect("app");
    app.handle_inbound(&inbound_dm("the full report please")).expect("turn");
    let posted = transport.posted();
    assert_eq!(posted.len(), 1, "one upload instead of a wall of chunks");
    match &posted[0] {
        Outgoing::FileUpload { channel, filename, content, initial_comment, .. } => {
            assert_eq!(channel, "D1");
            assert!(filename.starts_with("reply-"), "{filename}");
            assert!(filename.ends_with(".md"), "{filename}");
            assert!(content.contains("Finding 119:"), "full reply in the file");
            assert!(content.chars().count() > 10_000, "file carries everything");
            assert!(initial_comment.starts_with("Finding 0:"), "opening is the message");
            assert!(
                initial_comment.ends_with("_(The full reply is attached as a file.)_"),
                "JS suffix: {initial_comment}"
            );
        }
        other => panic!("expected FileUpload, got {other:?}"),
    }
    // Filename format, pinned against a known timestamp.
    assert_eq!(
        rust_supervisor_prototype::transport::upload_filename(1_793_450_096_789),
        "reply-2026-10-31-12-34-56.md"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// Transport whose uploads always fail (a workspace without the
/// files:write scope), recording plain messages.
#[derive(Debug, Clone, Default)]
struct UploadFailsTransport {
    messages: Arc<Mutex<Vec<String>>>,
}

impl rust_supervisor_prototype::transport::Transport for UploadFailsTransport {
    fn post(&self, msg: Outgoing) -> Result<(), String> {
        match msg {
            Outgoing::FileUpload { .. } => {
                Err("files.uploadV2 failed: missing_scope".to_string())
            }
            Outgoing::Message { text, .. } | Outgoing::Blocks { text, .. } => {
                self.messages.lock().expect("messages lock").push(text);
                Ok(())
            }
        }
    }
}

#[test]
fn failed_upload_falls_back_to_chunks() {
    let dir = temp_root("attach-fallback");
    let transport = UploadFailsTransport::default();
    let app = App::new(
        Config::from_env(dir.clone()),
        MockEngine { reply: long_reply() },
        transport.clone(),
    )
    .expect("app");
    app.handle_inbound(&inbound_dm("report")).expect("turn still succeeds");
    let messages = transport.messages.lock().expect("messages lock");
    assert!(messages.len() >= 3, "chunks carry the reply when upload fails: {}", messages.len());
    assert!(messages[0].starts_with("Finding 0:"));
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn upload_multipart_round_trip_against_fake_server() {
    let (base, captured) =
        fake_http::<8192>(vec![(200, String::new(), r#"{"ok":true}"#.to_string())]);
    let api = SlackApi::with_base_url("test-bot-token".to_string(), base);
    api.upload_text_file(
        "C9",
        Some("44.4"),
        "reply-2026-10-31-12-34-56.md",
        "the full reply body",
        "Finding 0: first\n\n_(The full reply is attached as a file.)_",
    )
    .expect("upload against fake server");
    let caps = captured.lock().expect("captured lock");
    assert_eq!(caps.len(), 1);
    assert!(caps[0].request_line.starts_with("POST /files.uploadV2"), "got: {}", caps[0].request_line);
    assert!(
        caps[0].headers.to_lowercase().contains("content-type: multipart/form-data; boundary="),
        "multipart: {}",
        caps[0].headers
    );
    let body = &caps[0].body;
    assert!(body.contains("name=\"file\"; filename=\"reply-2026-10-31-12-34-56.md\""), "{body}");
    assert!(body.contains("Content-Type: text/markdown"));
    assert!(body.contains("the full reply body"));
    assert!(body.contains("name=\"channels\"") && body.contains("C9"));
    assert!(body.contains("name=\"thread_ts\"") && body.contains("44.4"));
    assert!(body.contains("name=\"initial_comment\""));
    assert!(body.contains("_(The full reply is attached as a file.)_"));
    // A Slack-side refusal names the method the JS way.
    let (base, _cap) = fake_http::<8192>(vec![(
        200,
        String::new(),
        r#"{"ok":false,"error":"missing_scope"}"#.to_string(),
    )]);
    let api = SlackApi::with_base_url("fake".to_string(), base);
    let err = api
        .upload_text_file("C9", None, "r.md", "x", "x")
        .expect_err("missing scope must error");
    assert_eq!(err, "files.uploadV2 failed: missing_scope");
}

/* ---------------- slice 5: first-boot setup conversation ---------------- */

fn setup_app(
    tag: &str,
    replies: &[&str],
    engines: Vec<DetectedEngine>,
) -> ScriptedApp {
    let dir = temp_root(tag);
    let (engine, prompts) = ScriptedEngine::new(replies);
    let transport = MockTransport::default();
    let mut cfg = Config::from_env(dir.clone());
    cfg.front_engine = "muse".to_string();
    cfg.sub_engine = "muse".to_string();
    let mut app = App::new(cfg, engine, transport.clone()).expect("app");
    app.engine_retry_delay = Duration::from_millis(1);
    app.set_detected_override(Some(engines));
    (app, prompts, transport, dir)
}

fn say(app: &mut App<ScriptedEngine, MockTransport>, text: &str) -> rust_supervisor_prototype::app::HandleOutcome {
    app.handle_inbound(&inbound_dm(text)).expect("inbound turn")
}

#[test]
fn setup_conversation_full_flow_then_normal_turn() {
    use rust_supervisor_prototype::app::HandleOutcome;
    let (mut app, prompts, transport, dir) = setup_app(
        "setup-flow",
        &["Hello — Nova here, at your service."],
        vec![
            DetectedEngine::synthetic("muse", true),
            DetectedEngine::synthetic("agy", true),
        ],
    );
    // Step 1: a plain greeting is not a pick, so the welcome list posts.
    assert_eq!(say(&mut app, "hello"), HandleOutcome::Setup);
    let texts = posted_texts(&transport);
    assert!(texts[0].contains("three short steps"), "{}", texts[0]);
    assert!(texts[0].contains("1. muse (Muse)"), "{}", texts[0]);
    assert!(texts[0].ends_with("Reply with a number."));
    assert!(prompts.lock().expect("prompts").is_empty(), "no model turn during setup");
    // Step 1 -> 2: pick by number.
    assert_eq!(say(&mut app, "1"), HandleOutcome::Setup);
    let texts = posted_texts(&transport);
    assert!(texts[1].contains("Second, the models."), "{}", texts[1]);
    assert!(texts[1].contains("Front end (conversation + heartbeat): muse-wonder-full-1.0"));
    // Step 2 -> 3: accept defaults.
    assert_eq!(say(&mut app, "ok"), HandleOutcome::Setup);
    let texts = posted_texts(&transport);
    assert!(texts[2].contains("Last step: in a sentence or two, who should I be?"), "{}", texts[2]);
    assert!(texts[2].contains("Sub agents: muse-wonder-full-1.0 @ max."), "{}", texts[2]);
    // Too-short persona re-asks.
    assert_eq!(say(&mut app, "hi"), HandleOutcome::Setup);
    assert!(posted_texts(&transport)[3].contains("at least a short brief"));
    // Step 3: the persona brief completes setup.
    assert_eq!(
        say(&mut app, "You are Nova, a calm research aide with a dry wit."),
        HandleOutcome::Setup
    );
    let texts = posted_texts(&transport);
    assert!(texts[4].starts_with("Setup complete - I'm yours."), "{}", texts[4]);
    let identity = std::fs::read_to_string(dir.join("identity.md")).expect("identity written");
    assert_eq!(identity, "# Identity\n\nYou are Nova, a calm research aide with a dry wit.\n");
    let env_text = std::fs::read_to_string(dir.join(".env")).expect(".env persisted");
    assert!(env_text.contains("AGENT_ENGINE=muse"), "{env_text}");
    assert!(!env_text.contains("AGENT_MODEL="), "default models are not pinned: {env_text}");
    let setup_json = std::fs::read_to_string(dir.join("state/setup.json")).expect("setup state");
    assert!(setup_json.contains("\"done\": true"), "{setup_json}");
    // The next message bootstraps a normal conversation with the
    // new identity ahead of the rules.
    assert_eq!(say(&mut app, "hello Nova"), HandleOutcome::Posted);
    let prompts = prompts.lock().expect("prompts lock");
    assert_eq!(prompts.len(), 1, "first real model turn happens after setup");
    assert!(prompts[0].contains("You are Nova, a calm research aide"), "identity in first prompt");
    assert!(prompts[0].ends_with("[Derek]\nhello Nova"));
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn setup_custom_models_and_resume_across_restart() {
    use rust_supervisor_prototype::app::HandleOutcome;
    let engines = || vec![DetectedEngine::synthetic("muse", true)];
    let (mut app, _p, transport, dir) = setup_app("setup-custom", &[], engines());
    assert_eq!(say(&mut app, "1"), HandleOutcome::Setup);
    // A nonsense models reply re-asks without changing state.
    assert_eq!(say(&mut app, "huh?"), HandleOutcome::Setup);
    assert!(posted_texts(&transport).last().expect("post").contains("Reply OK to accept the defaults"));
    drop(app);
    // Restart: the saved step resumes (we are still at models).
    let (engine, _prompts) = ScriptedEngine::new(&[]);
    let mut cfg = Config::from_env(dir.clone());
    cfg.front_engine = "muse".to_string();
    cfg.sub_engine = "muse".to_string();
    let mut app = App::new(cfg, engine, transport.clone()).expect("restarted app");
    app.engine_retry_delay = Duration::from_millis(1);
    app.set_detected_override(Some(engines()));
    assert_eq!(
        say(&mut app, "front custom-front back custom-back"),
        HandleOutcome::Setup
    );
    let last = posted_texts(&transport).last().expect("post").clone();
    assert!(last.contains("Front end: custom-front."), "{last}");
    assert!(last.contains("who should I be?"), "persona step reached: {last}");
    assert_eq!(say(&mut app, "You are Tess, terse and exact."), HandleOutcome::Setup);
    let env_text = std::fs::read_to_string(dir.join(".env")).expect(".env");
    assert!(env_text.contains("AGENT_MODEL=custom-front"), "{env_text}");
    assert!(env_text.contains("SUBAGENT_MODEL=custom-back"), "{env_text}");
    assert_eq!(app.config().front_model, "custom-front", "applied live, no restart needed");
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn setup_channel_pointer_and_no_engines() {
    use rust_supervisor_prototype::app::HandleOutcome;
    // Channel mention during setup gets the pointer, no model turn.
    let (app, prompts, transport, dir) = setup_app(
        "setup-channel",
        &[],
        vec![DetectedEngine::synthetic("muse", true)],
    );
    let mut msg = inbound_dm("hello");
    msg.is_dm = false;
    msg.is_mention = true;
    msg.channel = "C1".to_string();
    msg.key = "C1:111.222".to_string();
    msg.reply_thread_ts = Some("111.222".to_string());
    let outcome = app.handle_inbound(&msg).expect("channel mention");
    assert_eq!(outcome, HandleOutcome::Setup);
    assert_eq!(
        posted_texts(&transport),
        vec!["I am still being set up - send me a direct message and we will finish it there.".to_string()]
    );
    assert!(prompts.lock().expect("prompts").is_empty());
    let _ = std::fs::remove_dir_all(&dir);

    // No engine installed: the install list posts and setup stays.
    let (mut app, _p, transport, dir) = setup_app(
        "setup-none",
        &[],
        vec![
            DetectedEngine::synthetic("muse", false),
            DetectedEngine::synthetic("agy", false),
        ],
    );
    assert_eq!(say(&mut app, "hello"), HandleOutcome::Setup);
    let texts = posted_texts(&transport);
    assert!(texts[0].contains("this machine has none installed yet"), "{}", texts[0]);
    assert!(texts[0].contains("Install one, sign in, and message me again."));
    assert!(app.setup_active(), "still setting up");
    let _ = std::fs::remove_dir_all(&dir);
}

/* ---------------- slice 7a: SHA-1 hashes seeded at registration ---------------- */

#[test]
fn hashes_seeded_at_registration_skip_first_cycle() {
    let (mut app, prompts, _transport, dir) =
        scripted_app("seeded", &["Progress to report."]);
    app.tmux = install_fake_tmux(&dir);
    let pane = "working on it\nstep 3 of 9\n12:00\ncounter\nfooter";
    fake_session(&dir, "agent-seeded", pane);
    // register_supervision seeds the SHA-1 screen hash immediately.
    let live = app.register_supervision(
        "dm:D1",
        "D1",
        None,
        Some("111.222".to_string()),
        vec!["agent-seeded".to_string()],
        "the seeded task",
    );
    assert_eq!(live, vec!["agent-seeded".to_string()]);
    {
        let entry = app.supervision().get("dm:D1").cloned().expect("registered");
        assert_eq!(
            entry.pane_hashes.get("agent-seeded"),
            Some(&Some(rust_supervisor_prototype::tmux::pane_screen_hash(pane))),
            "hash seeded at registration, SHA-1 of the footerless screen"
        );
        assert!(entry.idle_since.is_some(), "idle clock starts at registration");
    }
    // First cycle with an unchanged pane: silence, no model turn.
    let now = 20_000_000u64;
    if let Some(e) = app.supervision().get_mut("dm:D1") {
        e.last_check = 0; // undo the wall-clock stamp for the synthetic clock
        e.idle_since = Some(now);
    }
    let decisions = app.heartbeat_cycle(now);
    assert_eq!(decisions, vec![("dm:D1".to_string(), Decision::Skip)]);
    assert!(prompts.lock().expect("prompts").is_empty(), "no turn spent on an unchanged pane");
    // Footer-only churn is still silence...
    std::fs::write(
        fake_state(&dir).join("agent-seeded.pane"),
        "working on it\nstep 3 of 9\n12:07\ncounter 42\nother footer",
    )
    .expect("footer churn");
    let decisions = app.heartbeat_cycle(now + 300_000);
    assert_eq!(decisions, vec![("dm:D1".to_string(), Decision::Skip)]);
    assert!(prompts.lock().expect("prompts").is_empty());
    // ...but a real pane change earns the turn.
    std::fs::write(
        fake_state(&dir).join("agent-seeded.pane"),
        "working on it\nstep 4 of 9\n12:07\ncounter 42\nother footer",
    )
    .expect("body change");
    let decisions = app.heartbeat_cycle(now + 600_000);
    assert_eq!(decisions, vec![("dm:D1".to_string(), Decision::Turn)]);
    assert_eq!(prompts.lock().expect("prompts").len(), 1);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn supervise_thread_also_seeds_hashes() {
    let (mut app, _prompts, _transport, dir) = scripted_app("seeded-legacy", &[]);
    app.tmux = install_fake_tmux(&dir);
    fake_session(&dir, "agent-legacy", "screen body\nsecond line\nf1\nf2\nf3");
    app.supervise("k", "C1", vec!["agent-legacy".to_string()], "summary");
    let entry = app.supervision().get("k").cloned().expect("entry");
    assert_eq!(
        entry.pane_hashes.get("agent-legacy"),
        Some(&Some(rust_supervisor_prototype::tmux::pane_screen_hash(
            "screen body\nsecond line\nf1\nf2\nf3"
        )))
    );
    // The persisted JSON carries the 40-char SHA-1 hex, JS-shaped.
    let text = std::fs::read_to_string(dir.join("state/supervision.json")).expect("supervision");
    let hash = rust_supervisor_prototype::tmux::pane_screen_hash("screen body\nsecond line\nf1\nf2\nf3");
    assert_eq!(hash.len(), 40);
    assert!(text.contains(&hash), "persisted: {text}");
    let _ = std::fs::remove_dir_all(&dir);
}

/* ---------------- slice 7b: per-conversation turn queues ---------------- */

use rust_supervisor_prototype::daemon::{self, DaemonEvent};
use std::sync::atomic::AtomicBool as QueueAtomicBool;
use std::sync::mpsc;

/// Engine that parks the "slow-key" turn until the "fast-key" turn
/// has run, so cross-conversation parallelism is observable without
/// timing guesses. Tracks turn overlap for the serial check too.
struct RendezvousEngine {
    fast_ran: Arc<(Mutex<bool>, std::sync::Condvar)>,
    in_flight: Arc<std::sync::atomic::AtomicUsize>,
    max_in_flight: Arc<std::sync::atomic::AtomicUsize>,
    prompts: Arc<Mutex<Vec<String>>>,
}

impl Engine for RendezvousEngine {
    fn turn(&self, prompt: &str, conversation_id: Option<&str>) -> Result<Turn, String> {
        let now = self.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
        self.max_in_flight.fetch_max(now, Ordering::SeqCst);
        self.prompts.lock().expect("prompts lock").push(prompt.to_string());
        let result = |text: &str| Turn {
            response: text.to_string(),
            conversation_id: conversation_id
                .map(str::to_string)
                .or_else(|| Some("rendezvous".to_string())),
            served_model: None,
        };
        let out = if prompt.contains("fast-key") {
            let (lock, cvar) = &*self.fast_ran;
            *lock.lock().expect("fast flag lock") = true;
            cvar.notify_all();
            result("fast reply")
        } else if prompt.contains("slow-key") {
            let (lock, cvar) = &*self.fast_ran;
            let mut ran = lock.lock().expect("fast flag lock");
            let deadline = std::time::Instant::now() + Duration::from_secs(20);
            while !*ran {
                let (guard, _) = cvar
                    .wait_timeout(ran, Duration::from_millis(100))
                    .expect("rendezvous wait");
                ran = guard;
                if std::time::Instant::now() > deadline {
                    break;
                }
            }
            result("slow reply")
        } else if prompt.contains("serial-one") || prompt.contains("serial-two") {
            std::thread::sleep(Duration::from_millis(250));
            if prompt.contains("serial-one") {
                result("reply one")
            } else {
                result("reply two")
            }
        } else {
            result("other reply")
        };
        self.in_flight.fetch_sub(1, Ordering::SeqCst);
        Ok(out)
    }
}

fn queue_inbound(key: &str, channel: &str, text: &str) -> InboundMessage {
    InboundMessage {
        key: key.to_string(),
        channel: channel.to_string(),
        reply_thread_ts: None,
        thread_root: "1.1".to_string(),
        message_ts: None,
        user: "U1".to_string(),
        user_name: Some("Derek".to_string()),
        text: text.to_string(),
        is_mention: false,
        is_bridge: false,
        is_dm: true,
        is_addressed_to_other: false,
    }
}

fn wait_for_post(transport: &MockTransport, needle: &str, secs: u64) -> bool {
    let deadline = std::time::Instant::now() + Duration::from_secs(secs);
    while std::time::Instant::now() < deadline {
        if posted_texts(transport).iter().any(|t| t.contains(needle)) {
            return true;
        }
        std::thread::sleep(Duration::from_millis(25));
    }
    false
}

#[test]
fn different_conversations_run_in_parallel_same_one_serially() {
    let dir = temp_root("queues");
    let engine = RendezvousEngine {
        fast_ran: Arc::new((Mutex::new(false), std::sync::Condvar::new())),
        in_flight: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
        max_in_flight: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
        prompts: Arc::new(Mutex::new(Vec::new())),
    };
    let max_in_flight = Arc::clone(&engine.max_in_flight);
    let prompts = Arc::clone(&engine.prompts);
    let transport = MockTransport::default();
    let app = App::new(Config::from_env(dir.clone()), engine, transport.clone()).expect("app");
    let (tx, rx) = mpsc::channel::<DaemonEvent>();
    let stop = Arc::new(QueueAtomicBool::new(false));
    let stop2 = Arc::clone(&stop);
    let daemon_thread = std::thread::spawn(move || daemon::run(app, rx, stop2));

    // Slow conversation first: its engine turn parks waiting for the
    // fast one. With global serial processing the fast turn could
    // never run and this would time out.
    tx.send(DaemonEvent::Inbound(queue_inbound("dm:SLOW", "DS", "slow-key please")))
        .expect("send slow");
    std::thread::sleep(Duration::from_millis(300));
    tx.send(DaemonEvent::Inbound(queue_inbound("dm:FAST", "DF", "fast-key please")))
        .expect("send fast");
    assert!(wait_for_post(&transport, "fast reply", 10), "fast conversation finished while slow was parked");
    assert!(wait_for_post(&transport, "slow reply", 10), "slow conversation then completed");
    assert!(
        max_in_flight.load(Ordering::SeqCst) >= 2,
        "two engine turns overlapped in time"
    );

    // Same conversation: two turns must not overlap, and they run
    // in message order (the second continues the conversation).
    max_in_flight.store(0, Ordering::SeqCst);
    tx.send(DaemonEvent::Inbound(queue_inbound("dm:SER", "DSR", "serial-one")))
        .expect("send serial one");
    tx.send(DaemonEvent::Inbound(queue_inbound("dm:SER", "DSR", "serial-two")))
        .expect("send serial two");
    assert!(wait_for_post(&transport, "reply two", 10));
    assert_eq!(
        max_in_flight.load(Ordering::SeqCst),
        1,
        "same-conversation turns never overlap"
    );
    let serial_prompts: Vec<String> = prompts
        .lock()
        .expect("prompts lock")
        .iter()
        .filter(|p| p.contains("serial-"))
        .cloned()
        .collect();
    assert_eq!(serial_prompts.len(), 2);
    assert!(serial_prompts[0].contains("serial-one"), "order preserved");
    assert_eq!(
        serial_prompts[1], "[Derek]\nserial-two",
        "second turn continues the same conversation (no persona repeat)"
    );

    stop.store(true, Ordering::Relaxed);
    drop(tx);
    daemon_thread.join().expect("daemon thread").expect("daemon run");
    let _ = std::fs::remove_dir_all(&dir);
}
