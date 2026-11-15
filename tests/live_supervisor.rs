//! Local-harness tests for the live-capable slices. Everything here
//! runs against local fakes only: a hand-rolled HTTP server stands in
//! for the Slack Web API, a local websocket server stands in for
//! Socket Mode. No real Slack, no real tokens.

use rust_supervisor_prototype::transport::{
    RealSlackTransport, SlackApi, SocketModeClient, Transport,
};
use rust_supervisor_prototype::transport::Outgoing;
use std::net::TcpListener;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

#[path = "support/http.rs"]
mod http;
use http::fake_http;

#[test]
fn slack_post_message_round_trip_against_fake_server() {
    let (base, captured) = fake_http::<4096>(vec![(200, String::new(), r#"{"ok":true,"ts":"1.2"}"#.to_string())]);
    let t = RealSlackTransport::with_base_url("test-bot-token".to_string(), base);
    t.post(Outgoing::Message {
        channel: "C123".into(),
        thread_ts: Some("9.9".into()),
        text: "fallback".into(),
        markdown: Some("| a | b |".into()),
    })
    .expect("fake post succeeds");
    let caps = captured.lock().expect("captured lock");
    assert_eq!(caps.len(), 1);
    assert!(caps[0].request_line.starts_with("POST /chat.postMessage"), "got: {}", caps[0].request_line);
    assert!(
        caps[0].headers.to_lowercase().contains("authorization: bearer test-bot-token"),
        "bearer header present"
    );
    let body: serde_json::Value = serde_json::from_str(&caps[0].body).expect("json body");
    assert_eq!(body["channel"], "C123");
    assert_eq!(body["thread_ts"], "9.9");
    assert_eq!(body["blocks"][0]["type"], "markdown");
}

#[test]
fn slack_api_retries_once_on_ratelimited() {
    let (base, captured) = fake_http::<4096>(vec![
        (429, "retry-after: 0\r\n".to_string(), r#"{"ok":false,"error":"ratelimited"}"#.to_string()),
        (200, String::new(), r#"{"ok":true,"user_id":"UBOT"}"#.to_string()),
    ]);
    let api = SlackApi::with_base_url("fake".to_string(), base);
    let v = api.auth_test().expect("retry succeeds");
    assert_eq!(v["user_id"], "UBOT");
    assert_eq!(captured.lock().expect("captured lock").len(), 2);
}

#[test]
fn slack_api_error_names_method_not_token() {
    let (base, _captured) = fake_http::<4096>(vec![(200, String::new(), r#"{"ok":false,"error":"invalid_auth"}"#.to_string())]);
    let api = SlackApi::with_base_url("super-secret-fake".to_string(), base);
    let err = api.auth_test().expect_err("invalid_auth must error");
    assert!(err.contains("auth.test failed: invalid_auth"), "got: {err}");
    assert!(!err.contains("super-secret-fake"), "error must never carry the token");
}

#[test]
fn slack_http_response_semantics_match_for_api_calls_and_uploads() {
    for status in [200, 500] {
        for body in ["not-json", r#"{"ok":true,"result":"accepted"}"#] {
            let (base, captured) = fake_http::<4096>(vec![(status, String::new(), body.into()); 2]);
            let api = SlackApi::with_base_url("secret-fake-token".into(), base);
            let results = [
                ("auth.test", api.auth_test()),
                ("files.uploadV2", api.upload_text_file("C1", None, "reply.md", "reply", "lead")),
            ];
            for (method, result) in results {
                if body == "not-json" {
                    let error = result.expect_err("malformed response must fail");
                    let prefix = if status == 200 {
                        format!("{method}: unreadable response: ")
                    } else {
                        format!("{method}: HTTP {status}, unreadable response: ")
                    };
                    assert!(error.starts_with(&prefix), "{error}");
                    assert!(!error.contains("secret-fake-token"), "{error}");
                } else {
                    assert_eq!(result.expect("Slack ok wins over HTTP status")["result"], "accepted");
                }
            }
            assert_eq!(captured.lock().expect("captured lock").len(), 2);
        }
    }
}

#[test]
fn socket_mode_round_trip_against_fake_ws_server() {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind fake ws");
    let addr = listener.local_addr().expect("fake ws addr");
    let acks = Arc::new(Mutex::new(Vec::new()));
    let ack_cap = Arc::clone(&acks);
    let server = std::thread::spawn(move || {
        let (stream, _) = listener.accept().expect("ws accept");
        stream.set_read_timeout(Some(Duration::from_secs(10))).ok();
        let mut ws = tungstenite::accept(stream).expect("ws handshake");
        ws.send(tungstenite::Message::Text(r#"{"type":"hello","num_connections":1}"#.into()))
            .expect("send hello");
        let event = r#"{"envelope_id":"env-1","type":"events_api","payload":{"event":{"type":"app_mention","user":"U42","channel":"C77","channel_type":"channel","text":"<@UBOT> status please","ts":"33.3"}}}"#;
        ws.send(tungstenite::Message::Text(event.into())).expect("send event");
        // Collect the client's ack, then close.
        if let Ok(tungstenite::Message::Text(t)) = ws.read() {
            ack_cap.lock().expect("ack lock").push(t.to_string());
        }
        let _ = ws.send(tungstenite::Message::Text(r#"{"type":"disconnect","reason":"test_done"}"#.into()));
        let _ = ws.close(None);
    });

    let api = SlackApi::with_base_url("fake".to_string(), "http://127.0.0.1:1".to_string());
    let client = SocketModeClient::new(api, "test-app-token".to_string(), "UBOT".to_string(), None);
    let stop = AtomicBool::new(false);
    let received = Arc::new(Mutex::new(Vec::new()));
    let rec = Arc::clone(&received);
    let count = Arc::new(AtomicUsize::new(0));
    let cnt = Arc::clone(&count);
    let mut handler = move |msg: rust_supervisor_prototype::transport::InboundMessage| {
        cnt.fetch_add(1, Ordering::Relaxed);
        rec.lock().expect("received lock").push(msg);
    };
    client
        .serve_ws_url(&format!("ws://{addr}/"), &stop, &mut handler)
        .expect("serve one fake socket");
    server.join().expect("fake ws server thread");
    assert_eq!(count.load(Ordering::Relaxed), 1);
    let msgs = received.lock().expect("received lock");
    assert_eq!(msgs[0].key, "C77:33.3");
    assert_eq!(msgs[0].text, "status please");
    assert_eq!(msgs[0].user, "U42");
    let acks = acks.lock().expect("ack lock");
    assert_eq!(acks.len(), 1);
    let ack: serde_json::Value = serde_json::from_str(&acks[0]).expect("ack json");
    assert_eq!(ack["envelope_id"], "env-1");
}

fn write_script(dir: &std::path::Path, name: &str, body: &str) -> std::path::PathBuf {
    static SEQ: AtomicUsize = AtomicUsize::new(0);
    std::fs::create_dir_all(dir).expect("script dir");
    let path = dir.join(name);
    // Replace atomically: an earlier test process may still be
    // executing a script at this path, and an in-place write then
    // fails the next spawn with ETXTBSY ("Text file busy").
    let tmp = dir.join(format!(
        "{name}.tmp-{}-{}",
        std::process::id(),
        SEQ.fetch_add(1, Ordering::Relaxed)
    ));
    std::fs::write(&tmp, body).expect("write script");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&tmp, std::fs::Permissions::from_mode(0o755)).expect("chmod script");
    }
    std::fs::rename(&tmp, &path).expect("install script");
    // Settle: this sandbox's /tmp can answer ETXTBSY to an exec
    // issued the instant after the rename, under parallel load.
    std::thread::sleep(Duration::from_millis(25));
    path
}

#[test]
fn muse_engine_against_fake_muse_script() {
    use rust_supervisor_prototype::engine::{Engine, MuseEngine};
    let dir = std::env::temp_dir().join(format!("rs-fake-muse-{}", std::process::id()));
    let argv_log = dir.join("argv.txt");
    // The fake muse: records argv, prints MSP JSONL like the real CLI.
    let script = write_script(
        &dir,
        "fake-muse",
        &format!(
            "#!/bin/sh\nprintf '%s\\n' \"$@\" > '{}'\nprintf '%s\\n' '{{\"stream\":{{\"kind\":\"session\",\"id\":\"fake-sess-1\"}},\"payload_type\":\"run.started\",\"payload\":{{}}}}' '{{\"payload_type\":\"run.model.configured\",\"payload\":{{\"model_id\":\"muse-wonder-full-1.0\"}}}}' '{{\"payload_type\":\"run.terminal.completed\",\"payload\":{{\"terminal\":\"completed\",\"text\":\"fake reply\"}}}}'\n",
            argv_log.display()
        ),
    );
    let mut engine = MuseEngine::new("muse-wonder-full", Some("low".into()), dir.clone());
    engine.bin = script.to_string_lossy().into_owned();
    let turn = engine.turn("hello there", Some("prev-sess")).expect("fake turn");
    assert_eq!(turn.response, "fake reply");
    assert_eq!(turn.conversation_id.as_deref(), Some("fake-sess-1"));
    assert_eq!(turn.served_model.as_deref(), Some("muse-wonder-full-1.0"));
    let argv: Vec<String> = std::fs::read_to_string(&argv_log)
        .expect("argv log")
        .lines()
        .map(str::to_string)
        .collect();
    assert_eq!(
        argv,
        vec!["exec", "--json", "--disable-shell", "--disable-write", "--model", "muse-wonder-full-1.0", "--reasoning-effort", "low", "--session-id", "prev-sess", "hello there"]
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn muse_engine_times_out_and_fails_cleanly() {
    use rust_supervisor_prototype::engine::{Engine, MuseEngine};
    let dir = std::env::temp_dir().join(format!("rs-fake-muse-slow-{}", std::process::id()));
    let script = write_script(&dir, "slow-muse", "#!/bin/sh\nsleep 10\n");
    let mut engine = MuseEngine::new("muse-wonder-full-1.0", None, dir.clone());
    engine.bin = script.to_string_lossy().into_owned();
    engine.timeout = Duration::from_millis(250);
    let err = engine.turn("hi", None).expect_err("slow fake must time out");
    assert!(err.contains("timed out"), "got: {err}");
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn muse_engine_surfaces_stderr_tail_on_failure() {
    use rust_supervisor_prototype::engine::{Engine, MuseEngine};
    let dir = std::env::temp_dir().join(format!("rs-fake-muse-fail-{}", std::process::id()));
    let script = write_script(&dir, "fail-muse", "#!/bin/sh\necho 'auth exploded in fake' 1>&2\nexit 3\n");
    let mut engine = MuseEngine::new("muse-wonder-full-1.0", None, dir.clone());
    engine.bin = script.to_string_lossy().into_owned();
    let err = engine.turn("hi", None).expect_err("failing fake must error");
    assert!(err.contains("auth exploded in fake"), "got: {err}");
    let _ = std::fs::remove_dir_all(&dir);
}

/// Engine that records every prompt it receives.
struct RecordingEngine {
    prompts: Arc<Mutex<Vec<String>>>,
    reply: String,
}

impl rust_supervisor_prototype::engine::Engine for RecordingEngine {
    fn turn(
        &self,
        prompt: &str,
        conversation_id: Option<&str>,
    ) -> Result<rust_supervisor_prototype::engine::Turn, String> {
        self.prompts.lock().expect("prompts lock").push(prompt.to_string());
        Ok(rust_supervisor_prototype::engine::Turn {
            response: self.reply.clone(),
            conversation_id: conversation_id.map(str::to_string),
            served_model: None,
        })
    }
}

fn inbound(text: &str, is_mention: bool, is_bridge: bool) -> rust_supervisor_prototype::transport::InboundMessage {
    rust_supervisor_prototype::transport::InboundMessage {
        key: "CBR:20.1".to_string(),
        channel: "CBR".to_string(),
        reply_thread_ts: None,
        thread_root: "20.1".to_string(),
        message_ts: Some("20.1".to_string()),
        user: "U7".to_string(),
        user_name: Some("Derek".to_string()),
        text: text.to_string(),
        is_mention,
        is_bridge,
        is_dm: false,
        is_addressed_to_other: false,
    }
}

type TestApp = (
    rust_supervisor_prototype::app::App<RecordingEngine, rust_supervisor_prototype::transport::MockTransport>,
    Arc<Mutex<Vec<String>>>,
    rust_supervisor_prototype::transport::MockTransport,
    std::path::PathBuf,
);

fn app_with(reply: &str) -> TestApp {
    static SEQ: AtomicUsize = AtomicUsize::new(0);
    let dir = std::env::temp_dir().join(format!(
        "rs-bridge-{}-{}",
        std::process::id(),
        SEQ.fetch_add(1, Ordering::Relaxed)
    ));
    let _ = std::fs::remove_dir_all(&dir);
    let prompts = Arc::new(Mutex::new(Vec::new()));
    let engine = RecordingEngine { prompts: Arc::clone(&prompts), reply: reply.to_string() };
    let transport = rust_supervisor_prototype::transport::MockTransport::default();
    let cfg = rust_supervisor_prototype::state::Config::from_env(dir.clone());
    let app = rust_supervisor_prototype::app::App::new(cfg, engine, transport.clone()).expect("app");
    (app, prompts, transport, dir)
}

#[test]
fn bridge_silence_is_deliberate_no_post_but_persists_conversation() {
    use rust_supervisor_prototype::app::HandleOutcome;
    let (app, prompts, transport, dir) = app_with("SILENCE");
    let outcome = app.handle_inbound(&inbound("just chatting", false, true)).expect("handle");
    assert_eq!(outcome, HandleOutcome::Silence);
    assert!(transport.posted().is_empty(), "SILENCE must not post anything");
    let prompts = prompts.lock().expect("prompts lock");
    assert!(prompts[0].contains("Otherwise reply with exactly: SILENCE"), "bridge note appended");
    assert!(prompts[0].contains("[Derek]\njust chatting"), "first turn carries the user text");
    assert!(prompts[0].contains("You have hands"), "first turn carries identity/rules before the text");
    let saved = std::fs::read_to_string(dir.join("state/conversations.json")).expect("conversations saved");
    assert!(saved.contains("CBR:20.1"), "silent turn's conversation stays on record");
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn bridge_speaking_reply_posts_and_mention_silence_posts_nothing() {
    use rust_supervisor_prototype::app::HandleOutcome;
    let (app, prompts, transport, dir) = app_with("weighing in");
    let outcome = app.handle_inbound(&inbound("general chatter", false, true)).expect("handle");
    assert_eq!(outcome, HandleOutcome::Posted);
    assert_eq!(transport.posted().len(), 1);
    assert_eq!(prompts.lock().expect("prompts lock").len(), 1, "unaddressed bridge messages keep model discretion");
    drop(app);
    drop(prompts);
    let _ = std::fs::remove_dir_all(&dir);

    let (app, prompts, transport, dir) = app_with("SILENCE");
    let outcome = app.handle_inbound(&inbound("ping", true, true)).expect("mention handle");
    assert_eq!(outcome, HandleOutcome::Silence);
    assert!(transport.posted().is_empty(), "SILENCE is never content in bridge");
    let prompts = prompts.lock().expect("prompts lock");
    assert!(!prompts[0].contains("Otherwise reply with exactly"), "no bridge note on mentions");
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn bridge_message_addressed_to_another_bot_skips_the_model() {
    let (app, prompts, transport, dir) = app_with("I am at my station");
    let event = serde_json::json!({
        "type": "message",
        "user": "U7",
        "channel": "CBR",
        "channel_type": "channel",
        "text": "<@URIKER> what are you doing, why so quiet",
        "ts": "20.1"
    });
    let msg = rust_supervisor_prototype::transport::route_event(&event, "UDATA", Some("CBR"))
        .expect("bridge message routes");
    app.handle_inbound(&msg).expect("other-agent message is ignored cleanly");
    assert!(prompts.lock().expect("prompts lock").is_empty(), "no model call for another agent's question");
    assert!(transport.posted().is_empty(), "no post for another agent's question");
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn bridge_message_mentioning_this_agent_is_handled() {
    use rust_supervisor_prototype::app::HandleOutcome;
    let (app, prompts, transport, dir) = app_with("on it");
    let event = serde_json::json!({
        "type": "app_mention",
        "user": "U7",
        "channel": "CBR",
        "channel_type": "channel",
        "text": "<@UDATA> <@URIKER> status please",
        "ts": "20.1"
    });
    let msg = rust_supervisor_prototype::transport::route_event(&event, "UDATA", Some("CBR"))
        .expect("bridge mention routes");
    let outcome = app.handle_inbound(&msg).expect("own mention handles");
    assert_eq!(outcome, HandleOutcome::Posted);
    assert_eq!(prompts.lock().expect("prompts lock").len(), 1);
    assert_eq!(transport.posted().len(), 1);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn bot_mention_turn_reply_never_tags_crew_bots() {
    use rust_supervisor_prototype::app::HandleOutcome;
    let (app, _prompts, transport, dir) = app_with("<@U0CDAAANRFH|Riker> diagnostics under way");
    let mut msg = inbound("<@UBOT> status please", true, true);
    msg.user = "U0CDAAANRFH".to_string();
    msg.user_name = Some("Riker".to_string());
    let outcome = app.handle_inbound(&msg).expect("crew bot mention handles");
    assert_eq!(outcome, HandleOutcome::Posted);
    let text = match transport.posted().last() {
        Some(rust_supervisor_prototype::transport::Outgoing::Message { text, .. }) => text.clone(),
        other => panic!("expected a posted reply, got {other:?}"),
    };
    assert!(
        !text.contains("U0CD"),
        "one-hop guard strips crew tags from bot-mention replies: {text}"
    );
    assert!(
        text.contains("diagnostics under way"),
        "reply substance survives: {text}"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn human_turn_reply_still_tags_crew_bots() {
    use rust_supervisor_prototype::app::HandleOutcome;
    let (app, _prompts, transport, dir) = app_with("paging <@U0CDAAANRFH|Riker> now");
    let outcome = app.handle_inbound(&inbound("who is on duty?", false, true)).expect("handle");
    assert_eq!(outcome, HandleOutcome::Posted);
    let text = match transport.posted().last() {
        Some(rust_supervisor_prototype::transport::Outgoing::Message { text, .. }) => text.clone(),
        other => panic!("expected a posted reply, got {other:?}"),
    };
    assert!(
        text.contains("<@U0CDAAANRFH|Riker>"),
        "human turns keep real crew mentions: {text}"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn non_bridge_silence_posts_normally() {
    let (app, _prompts, transport, dir) = app_with("SILENCE");
    let mut msg = inbound("ping", false, false);
    msg.key = "dm:D1".to_string();
    msg.channel = "D1".to_string();
    msg.is_dm = true;
    app.handle_inbound(&msg).expect("dm handle");
    assert_eq!(transport.posted().len(), 1, "SILENCE outside bridge is plain text");
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn second_turn_continues_without_identity() {
    let (app, prompts, _transport, dir) = app_with("ok");
    app.handle_inbound(&inbound("one", true, false)).expect("first");
    app.handle_inbound(&inbound("two", true, false)).expect("second");
    let prompts = prompts.lock().expect("prompts lock");
    let (addressed, directory) = prompts[1]
        .split_once("\n\n[Known Slack conversations]\n")
        .expect("continuing turns receive the current conversation directory");
    assert_eq!(addressed, "[Derek]\ntwo", "continuing turn does not repeat identity");
    assert!(directory.contains("- CBR: "), "current channel remains addressable");
    assert!(directory.contains("- CBR:20.1: "), "current thread remains addressable");
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn daemon_loop_processes_inbound_and_stops_cleanly() {
    use rust_supervisor_prototype::daemon::{self, DaemonEvent};
    use rust_supervisor_prototype::engine::MockEngine;
    use std::sync::mpsc;
    let dir = std::env::temp_dir().join(format!("rs-daemon-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let transport = rust_supervisor_prototype::transport::MockTransport::default();
    let cfg = rust_supervisor_prototype::state::Config::from_env(dir.clone());
    let app = rust_supervisor_prototype::app::App::new(
        cfg,
        MockEngine { reply: "daemon says hi".to_string() },
        transport.clone(),
    )
    .expect("app");
    let (tx, rx) = mpsc::channel::<DaemonEvent>();
    let stop = Arc::new(AtomicBool::new(false));
    let handle = {
        let stop = Arc::clone(&stop);
        std::thread::spawn(move || daemon::run(app, rx, stop))
    };
    tx.send(DaemonEvent::Inbound(inbound("hello daemon", true, false))).expect("send inbound");
    tx.send(DaemonEvent::HeartbeatTick).expect("send tick");
    // Wait (bounded) for the reply to be posted by the loop.
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while transport.posted().is_empty() && std::time::Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(20));
    }
    assert_eq!(transport.posted().len(), 1, "daemon loop handled the inbound message");
    stop.store(true, Ordering::Relaxed);
    drop(tx);
    handle.join().expect("daemon thread joins").expect("daemon run ok");
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn daemon_bridge_double_delivery_handles_only_the_mention() {
    use rust_supervisor_prototype::daemon::{self, DaemonEvent};
    use std::sync::mpsc;
    let (app, prompts, transport, dir) = app_with("bridge reply");
    let (tx, rx) = mpsc::channel::<DaemonEvent>();
    let stop = Arc::new(AtomicBool::new(false));
    let handle = {
        let stop = Arc::clone(&stop);
        std::thread::spawn(move || daemon::run(app, rx, stop))
    };
    tx.send(DaemonEvent::Inbound(inbound("status please", false, true)))
        .expect("send message delivery");
    tx.send(DaemonEvent::Inbound(inbound("status please", true, true)))
        .expect("send app_mention delivery");
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while transport.posted().is_empty() && std::time::Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(20));
    }
    std::thread::sleep(Duration::from_millis(2300));
    stop.store(true, Ordering::Relaxed);
    drop(tx);
    handle.join().expect("daemon thread joins").expect("daemon run ok");
    let prompts = prompts.lock().expect("prompts lock");
    assert_eq!(prompts.len(), 1, "one Slack message produces one model turn");
    assert!(!prompts[0].contains("Otherwise reply with exactly"), "the app_mention delivery is preferred");
    assert_eq!(transport.posted().len(), 1, "one Slack message produces one reply");
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn daemon_bridge_unaddressed_message_still_reaches_the_model() {
    use rust_supervisor_prototype::daemon::{self, DaemonEvent};
    use std::sync::mpsc;
    let (app, prompts, transport, dir) = app_with("weighing in");
    let (tx, rx) = mpsc::channel::<DaemonEvent>();
    let stop = Arc::new(AtomicBool::new(false));
    let handle = {
        let stop = Arc::clone(&stop);
        std::thread::spawn(move || daemon::run(app, rx, stop))
    };
    tx.send(DaemonEvent::Inbound(inbound("general chatter", false, true)))
        .expect("send unaddressed bridge message");
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while transport.posted().is_empty() && std::time::Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(20));
    }
    stop.store(true, Ordering::Relaxed);
    drop(tx);
    handle.join().expect("daemon thread joins").expect("daemon run ok");
    let prompts = prompts.lock().expect("prompts lock");
    assert_eq!(prompts.len(), 1, "the pending non-mention delivery reaches the model");
    assert!(prompts[0].contains("Otherwise reply with exactly"), "bridge discretion note is preserved");
    assert_eq!(transport.posted().len(), 1);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn heartbeat_cycle_posts_for_ended_sessions_and_respects_due_gate() {
    use rust_supervisor_prototype::app::App;
    use rust_supervisor_prototype::engine::MockEngine;
    use rust_supervisor_prototype::heartbeat::{Decision, HEARTBEAT_MS};
    let dir = std::env::temp_dir().join(format!("rs-hb-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let transport = rust_supervisor_prototype::transport::MockTransport::default();
    let cfg = rust_supervisor_prototype::state::Config::from_env(dir.clone());
    let app = App::new(cfg, MockEngine { reply: "the work is finished".to_string() }, transport.clone()).expect("app");
    // No such tmux session (and in sandboxes tmux itself is blocked):
    // either way the entry reads as ended and earns a turn.
    app.supervise_thread("task:hb", "C9", Some("1.1".to_string()), vec!["agent-no-such-session".to_string()], "write the report");
    let now = 10_000_000u64;
    let decisions = app.heartbeat_cycle(now);
    assert_eq!(decisions, vec![("task:hb".to_string(), Decision::Turn)]);
    assert_eq!(transport.posted().len(), 1, "ended entry's turn posts its report");
    assert!(!app.supervision().contains_key("task:hb"), "ended entry removed after reporting");

    // Due gate: an entry just checked is not re-evaluated until HEARTBEAT_MS.
    app.supervise("task:fresh", "C9", vec!["agent-no-such-2".to_string()], "later");
    if let Some(e) = app.supervision().get_mut("task:fresh") {
        e.last_check = now;
    }
    let decisions = app.heartbeat_cycle(now + HEARTBEAT_MS - 1);
    assert!(decisions.is_empty(), "not-due entry is skipped entirely: {decisions:?}");
    let decisions = app.heartbeat_cycle(now + HEARTBEAT_MS);
    assert_eq!(decisions.len(), 1, "due again after HEARTBEAT_MS");
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn heartbeat_cycle_no_update_posts_nothing() {
    use rust_supervisor_prototype::app::App;
    use rust_supervisor_prototype::engine::MockEngine;
    let dir = std::env::temp_dir().join(format!("rs-hb-no-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let transport = rust_supervisor_prototype::transport::MockTransport::default();
    let cfg = rust_supervisor_prototype::state::Config::from_env(dir.clone());
    let app = App::new(cfg, MockEngine { reply: "NO_UPDATE".to_string() }, transport.clone()).expect("app");
    app.supervise("task:quiet", "C9", vec!["agent-gone-quietly".to_string()], "watch");
    let decisions = app.heartbeat_cycle(10_000_000);
    assert_eq!(decisions.len(), 1);
    assert!(transport.posted().is_empty(), "NO_UPDATE posts nothing");
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn socket_mode_stop_flag_ends_quiet_connection() {
    // A connection that never sends anything must still end promptly
    // when stop is set (the 1s read-timeout loop).
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind quiet ws");
    let addr = listener.local_addr().expect("quiet ws addr");
    let server = std::thread::spawn(move || {
        if let Ok((stream, _)) = listener.accept() {
            // Complete the handshake, then stay quiet.
            if let Ok(mut ws) = tungstenite::accept(stream) {
                std::thread::sleep(Duration::from_secs(3));
                let _ = ws.close(None);
            }
        }
    });
    let api = SlackApi::with_base_url("fake".to_string(), "http://127.0.0.1:1".to_string());
    let client = SocketModeClient::new(api, "test-app-token".to_string(), "UBOT".to_string(), None);
    let stop = Arc::new(AtomicBool::new(false));
    let stop2 = Arc::clone(&stop);
    std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(300));
        stop2.store(true, Ordering::Relaxed);
    });
    let started = std::time::Instant::now();
    let mut handler = |_msg: rust_supervisor_prototype::transport::InboundMessage| {};
    client
        .serve_ws_url(&format!("ws://{addr}/"), &stop, &mut handler)
        .expect("quiet serve exits cleanly on stop");
    assert!(started.elapsed() < Duration::from_secs(3), "serve must not hang, took {:?}", started.elapsed());
    let _ = server.join();
}
