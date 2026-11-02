//! Thin binary: `--selftest` proves the loop end to end against
//! mocks and local fakes; `--daemon` runs the live service (Slack
//! Socket Mode + heartbeat loop) once tokens are in the environment;
//! `--daemon --mock` runs the same loops offline for smoke tests.

use rust_supervisor_prototype::app::App;
use rust_supervisor_prototype::daemon::{self, DaemonEvent};
use rust_supervisor_prototype::engine::{CliEngine, CommandEngine, Engine, MockEngine, MuseEngine};
use rust_supervisor_prototype::heartbeat::{Decision, HEARTBEAT_TICK_MS};
use rust_supervisor_prototype::render::{plan_post, PostPlan};
use rust_supervisor_prototype::state::Config;
use rust_supervisor_prototype::transport::{
    MockTransport, Outgoing, RealSlackTransport, SocketModeClient, Transport,
};
use std::collections::HashMap;
use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{mpsc, Arc};
use std::time::Duration;

fn check(name: &str, ok: bool) -> Result<(), String> {
    println!("{}: {}", if ok { "PASS" } else { "FAIL" }, name);
    if ok {
        Ok(())
    } else {
        Err(format!("selftest failed: {name}"))
    }
}

fn selftest() -> Result<(), String> {
    // 1. The 2026-10-26 regression, at the loop level: a table reply
    // must arrive as a markdown block, never pre-flattened text.
    let table_reply = "Results:\n\n| a | b |\n| --- | --- |\n| 1 | 2 |";
    check(
        "table reply escalates to a markdown block",
        matches!(plan_post(table_reply), PostPlan::MarkdownBlock { .. }),
    )?;

    // 2. Full mock loop: user message in, table reply out, state saved.
    let dir = std::env::temp_dir().join(format!("rs-proto-selftest-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let cfg = Config::from_env(dir.clone());
    let engine = MockEngine { reply: table_reply.to_string() };
    let transport = MockTransport::default();
    let app = App::new(cfg, engine, transport.clone())?;
    app.handle_user_message("dm:TEST", "C0TEST", None, "show me a table")?;
    let posted = transport.posted();
    check(
        "mock loop posts exactly one markdown-block message",
        posted.len() == 1
            && matches!(&posted[0], Outgoing::Message { markdown: Some(_), .. }),
    )?;
    check(
        "conversation id persisted",
        std::fs::read_to_string(dir.join("state/conversations.json"))
            .unwrap_or_default()
            .contains("dm:TEST"),
    )?;

    // 3. Real local tmux smoke test (skipped, not failed, when tmux
    // cannot actually work here — no binary, or the socket is blocked
    // by a sandbox, which `probe` detects by trying for real).
    let t = rust_supervisor_prototype::tmux::Tmux::new("rsproto");
    if t.probe() {
        let session = t.sanitize_session_name("selftest");
        let _ = t.kill(&session);
        t.create(&session, "/tmp", "sleep 30")?;
        check("tmux session exists after create", t.exists(&session))?;
        check("tmux pane captures", t.capture(&session, 10).is_ok())?;
        t.kill(&session)?;
        check("tmux session gone after kill", !t.exists(&session))?;
    } else {
        println!("SKIP: tmux smoke test (tmux unavailable or socket blocked)");
    }

    // 4. Heartbeat decisions at the loop level: an entry whose sessions
    // all ended is removed and earns a turn.
    app.supervise("task:gone", "C0TEST", vec!["rsproto-no-such-session".to_string()], "gone");
    let decisions = app.heartbeat_tick(0);
    check(
        "ended entry earns a turn and is removed",
        decisions.iter().any(|(k, d)| k == "task:gone" && *d == Decision::Turn)
            && !app.supervision().contains_key("task:gone"),
    )?;

    // 5. Slack round-trip (mock): a Socket Mode envelope is parsed,
    // routed, handled, and its chat.postMessage body shape verified.
    // The HTTP and websocket wire round-trips against local fake
    // servers are covered by `cargo test` (tests/live_supervisor.rs).
    slack_round_trip_checks(&dir)?;
    bridge_checks(&dir)?;
    status_checks(&dir)?;
    tool_loop_checks(&dir)?;
    choices_checks(&dir)?;
    file_attach_checks(&dir)?;
    setup_checks(&dir)?;
    rules_checks()?;
    slice7_checks()?;

    // 6. Muse adapter (mock): MSP parsing, plus a fake `muse`
    // script exercising the real subprocess path. Then one real
    // trivial probe, opportunistically: skipped (not failed) when
    // muse cannot run here — no re-login is ever attempted.
    // Every catalog engine gets the same three mock checks: output
    // parsing, child argv/trust shape, and a turn through the real
    // subprocess adapter against a fake CLI script.
    muse_mock_checks(&dir)?;
    codex_mock_checks(&dir)?;
    claude_mock_checks(&dir)?;
    pi_mock_checks(&dir)?;
    grok_mock_checks(&dir)?;
    kimi_mock_checks(&dir)?;
    agy_mock_checks(&dir)?;
    let probe_cfg = Config::from_env(dir.clone());
    let mut probe_engine = MuseEngine::from_config(&probe_cfg);
    probe_engine.timeout = Duration::from_secs(60);
    match probe_engine.probe() {
        Ok(turn) => check(
            "real muse probe replies MUSE_PROBE_OK",
            turn.response.trim() == rust_supervisor_prototype::engine::MUSE_PROBE_EXPECTED,
        )?,
        Err(e) => {
            let first = e.lines().next().unwrap_or("").chars().take(160).collect::<String>();
            println!("SKIP: real muse probe unavailable: {first}");
        }
    }

    // 7. Daemon start/stop smoke: the real service loop plus the
    // heartbeat thread, offline against mocks.
    daemon_smoke(&dir)?;

    // 8. The JS `--selftest` ends with one live turn on the
    // CONFIGURED engine. Mirror it for every non-muse catalog
    // engine: PASS only on the exact expected reply, SKIP (never
    // FAIL) when the engine cannot run here — sandbox and auth
    // failures are indistinguishable from inside, and no re-login
    // is attempted. This loads the operator .env, so it runs last:
    // the mock checks above must not see operator environment.
    let root = root_dir();
    rust_supervisor_prototype::state::load_env_file(
        &rust_supervisor_prototype::state::env_file_path(&root),
    );
    let live_cfg = Config::from_env(root);
    if live_cfg.front_engine != "muse"
        && rust_supervisor_prototype::detect::ENGINE_NAMES.contains(&live_cfg.front_engine.as_str())
    {
        let mut engine = CliEngine::from_config(&live_cfg);
        engine.timeout = Duration::from_secs(60);
        match engine.probe() {
            Ok(turn) => check(
                &format!("real {} probe replies AGENT_SELFTEST_OK", live_cfg.front_engine),
                turn.response.trim() == "AGENT_SELFTEST_OK",
            )?,
            Err(e) => {
                let first = e.lines().next().unwrap_or("").chars().take(160).collect::<String>();
                println!("SKIP: real {} probe unavailable: {first}", live_cfg.front_engine);
            }
        }
    }

    let _ = std::fs::remove_dir_all(&dir);
    println!("SELFTEST_OK");
    Ok(())
}

fn slack_round_trip_checks(dir: &std::path::Path) -> Result<(), String> {
    use rust_supervisor_prototype::transport::{parse_envelope, post_message_body, Envelope};
    let frame = r#"{"envelope_id":"e9","type":"events_api","payload":{"event":{"type":"app_mention","user":"U1","channel":"C5","channel_type":"channel","text":"<@UBOT> ping","ts":"7.7"}}}"#;
    let routed = match parse_envelope(frame, "UBOT", None) {
        Some(Envelope::Event { envelope_id, routed }) => {
            check("socket envelope parses with ack id", envelope_id.as_deref() == Some("e9"))?;
            routed
        }
        _ => None,
    };
    let Some(msg) = routed else {
        return check("app_mention routes to an inbound message", false);
    };
    check("app_mention routes threaded, mention stripped", msg.text == "ping" && msg.reply_thread_ts.as_deref() == Some("7.7"))?;
    let body = post_message_body(&Outgoing::Message {
        channel: msg.channel.clone(),
        thread_ts: msg.reply_thread_ts.clone(),
        text: "pong".to_string(),
        markdown: None,
    });
    check(
        "chat.postMessage body shape",
        body["channel"] == "C5" && body["thread_ts"] == "7.7" && body["text"] == "pong",
    )?;
    let transport = MockTransport::default();
    let app = App::new(
        Config::from_env(dir.join("slack")),
        MockEngine { reply: "pong".to_string() },
        transport.clone(),
    )?;
    app.handle_inbound(&msg)?;
    check("slack route to app to mock transport round-trip", transport.posted().len() == 1)?;
    Ok(())
}

fn bridge_checks(dir: &std::path::Path) -> Result<(), String> {
    use rust_supervisor_prototype::app::HandleOutcome;
    use rust_supervisor_prototype::transport::{parse_envelope, Envelope};
    let frame = r#"{"envelope_id":"e10","type":"events_api","payload":{"event":{"type":"message","user":"U2","channel":"CBR","channel_type":"channel","text":"general chatter","ts":"8.8"}}}"#;
    let routed = match parse_envelope(frame, "UBOT", Some("CBR")) {
        Some(Envelope::Event { routed, .. }) => routed,
        _ => None,
    };
    let Some(msg) = routed else {
        return check("bridge non-mention message routes", false);
    };
    check("bridge top-level gets a channel reply target", msg.is_bridge && msg.reply_thread_ts.is_none())?;
    let transport = MockTransport::default();
    let app = App::new(
        Config::from_env(dir.join("bridge")),
        MockEngine { reply: "SILENCE".to_string() },
        transport.clone(),
    )?;
    let outcome = app.handle_inbound(&msg)?;
    check(
        "bridge SILENCE is a deliberate no-post",
        outcome == HandleOutcome::Silence && transport.posted().is_empty(),
    )?;
    Ok(())
}

fn status_checks(dir: &std::path::Path) -> Result<(), String> {
    use rust_supervisor_prototype::transport::SlackApi;
    use std::io::{Read, Write};
    // setStatus round-trip against a one-shot local fake API server.
    let listener = std::net::TcpListener::bind("127.0.0.1:0").map_err(|e| e.to_string())?;
    let addr = listener.local_addr().map_err(|e| e.to_string())?;
    let server = std::thread::spawn(move || -> String {
        let Ok((mut stream, _)) = listener.accept() else { return String::new() };
        let _ = stream.set_read_timeout(Some(Duration::from_secs(5)));
        let mut raw = Vec::new();
        let mut buf = [0u8; 4096];
        loop {
            match stream.read(&mut buf) {
                Ok(0) => break,
                Ok(n) => {
                    raw.extend_from_slice(&buf[..n]);
                    let text = String::from_utf8_lossy(&raw);
                    if let Some((head, body)) = text.split_once("\r\n\r\n") {
                        let len: usize = head
                            .lines()
                            .find_map(|l| l.to_lowercase().strip_prefix("content-length:").map(|v| v.trim().parse().unwrap_or(0)))
                            .unwrap_or(0);
                        if body.len() >= len {
                            break;
                        }
                    }
                }
                Err(_) => break,
            }
        }
        let body = "{\"ok\":true}";
        let resp = format!("HTTP/1.1 200 X\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}", body.len());
        let _ = stream.write_all(resp.as_bytes());
        String::from_utf8_lossy(&raw).into_owned()
    });
    let api = SlackApi::with_base_url("selftest-fake".to_string(), format!("http://{addr}"));
    api.set_thread_status("C1", "2.2", "is thinking...", &["is thinking...".to_string()])?;
    let request = server.join().unwrap_or_default();
    check(
        "setStatus round-trip against fake server",
        request.starts_with("POST /assistant.threads.setStatus")
            && request.contains("\"channel_id\":\"C1\"")
            && request.contains("\"status\":\"is thinking...\"")
            && request.contains("\"loading_messages\":[\"is thinking...\"]"),
    )?;
    // App-level: a turn sets thinking, then clears after the reply.
    let transport = MockTransport::default();
    let app = App::new(
        Config::from_env(dir.join("status")),
        MockEngine { reply: "status ok".to_string() },
        transport.clone(),
    )?;
    app.handle_inbound(&rust_supervisor_prototype::transport::InboundMessage {
        key: "dm:D9".to_string(),
        channel: "D9".to_string(),
        reply_thread_ts: None,
        thread_root: "3.3".to_string(),
        user: "U9".to_string(),
        user_name: None,
        text: "hi".to_string(),
        is_mention: false,
        is_bridge: false,
        is_dm: true,
    })?;
    let calls = transport.status_calls();
    check(
        "turn sets thinking status then clears it",
        calls.len() == 2 && calls[0].status == "is thinking..." && calls[0].thread_ts == "3.3" && calls[1].status.is_empty(),
    )?;
    Ok(())
}

/// Scripted-reply engine for the selftest's tool-loop check.
struct QueueEngine(std::sync::Mutex<std::collections::VecDeque<String>>);

impl Engine for QueueEngine {
    fn turn(
        &self,
        _prompt: &str,
        conversation_id: Option<&str>,
    ) -> Result<rust_supervisor_prototype::engine::Turn, String> {
        Ok(rust_supervisor_prototype::engine::Turn {
            response: self
                .0
                .lock()
                .expect("queue lock")
                .pop_front()
                .unwrap_or_else(|| "done".to_string()),
            conversation_id: conversation_id
                .map(str::to_string)
                .or_else(|| Some("selftest-conv".to_string())),
            served_model: None,
        })
    }
}

fn tool_loop_checks(dir: &std::path::Path) -> Result<(), String> {
    // Parser cases (the JS selftest's, at the binary level too).
    use rust_supervisor_prototype::tools::{is_postable_ack, parse_tool_call, ToolParse};
    check(
        "tool parser: bare marker, prose, trailing, truncated (JS cases)",
        matches!(parse_tool_call("AGENT_TOOL_CALL {\"tool\":\"tmux_list\",\"args\":{}}"), ToolParse::Call(_))
            && matches!(parse_tool_call("On it.\nAGENT_TOOL_CALL {\"tool\":\"tmux_list\",\"args\":{}}"), ToolParse::Call(c) if c.prose == "On it.")
            && matches!(parse_tool_call("AGENT_TOOL_CALL {\"tool\":\"tmux_list\",\"args\":{}}\nHere is the report."), ToolParse::Call(c) if c.trailing_prose.contains("report"))
            && parse_tool_call("AGENT_TOOL_CALL {\"tool\":\"tmux_create\",\"args\":") == ToolParse::Error
            && parse_tool_call("Just a normal answer.") == ToolParse::Prose
            && is_postable_ack("On it — checking both sessions now.")
            && !is_postable_ack("Let me check both sessions and see where "),
    )?;
    // Full loop: ack + tmux_list call, then the final answer; no raw
    // directive ever reaches the transport.
    let engine = QueueEngine(std::sync::Mutex::new(
        [
            "On it.\nAGENT_TOOL_CALL {\"tool\":\"tmux_list\",\"args\":{}}".to_string(),
            "Nothing is running right now.".to_string(),
        ]
        .into_iter()
        .collect(),
    ));
    let transport = MockTransport::default();
    let app = App::new(Config::from_env(dir.join("tooloop")), engine, transport.clone())?;
    app.handle_user_message("dm:TL", "D1", None, "what is running?")?;
    let texts: Vec<String> = transport
        .posted()
        .iter()
        .map(|o| match o {
            Outgoing::Message { text, .. } | Outgoing::Blocks { text, .. } => text.clone(),
            Outgoing::FileUpload { initial_comment, .. } => initial_comment.clone(),
        })
        .collect();
    check(
        "tool loop posts ack then final answer, never raw markup",
        texts == vec!["On it.".to_string(), "Nothing is running right now.".to_string()],
    )?;
    Ok(())
}

fn choices_checks(dir: &std::path::Path) -> Result<(), String> {
    use rust_supervisor_prototype::tools::choices_blocks;
    let cb = choices_blocks("Proceed?", &["Yes".to_string(), "No".to_string()], "dm:C1");
    let arr = cb.as_array().cloned().unwrap_or_default();
    let first_value = arr
        .get(1)
        .and_then(|b| b.get("elements"))
        .and_then(|e| e.as_array())
        .and_then(|els| els.first())
        .and_then(|el| el.get("value"))
        .and_then(|v| v.as_str())
        .and_then(|s| serde_json::from_str::<serde_json::Value>(s).ok());
    check(
        "choices blocks encode the options (JS case)",
        arr.len() == 2
            && first_value.as_ref().and_then(|v| v.get("o")).and_then(|o| o.as_str()) == Some("Yes"),
    )?;
    // Full round-trip: buttons posted, then a click updates the
    // message and arrives as the next user turn.
    let engine = QueueEngine(std::sync::Mutex::new(
        [
            "AGENT_TOOL_CALL {\"tool\":\"present_choices\",\"args\":{\"question\":\"Proceed?\",\"options\":[\"Yes\",\"No\"]}}".to_string(),
            "Your call.".to_string(),
            "Proceeding, then.".to_string(),
        ]
        .into_iter()
        .collect(),
    ));
    let root = dir.join("choices");
    let transport = MockTransport::default();
    let app = App::new(Config::from_env(root.clone()), engine, transport.clone())?;
    app.handle_user_message("dm:CH", "D1", None, "should we?")?;
    let store: serde_json::Value = serde_json::from_str(
        &std::fs::read_to_string(root.join("state/choices.json")).unwrap_or_default(),
    )
    .unwrap_or(serde_json::Value::Null);
    let ts = store
        .as_object()
        .and_then(|o| o.keys().next().cloned())
        .ok_or_else(|| "choices store missing its record".to_string())?;
    let blocks = transport
        .posted()
        .iter()
        .find_map(|o| match o {
            Outgoing::Blocks { blocks, .. } => Some(blocks.clone()),
            _ => None,
        })
        .ok_or_else(|| "no blocks post".to_string())?;
    let value = blocks[1]["elements"][0]["value"].clone();
    let payload = serde_json::json!({
        "user": { "id": "U1" },
        "channel": { "id": "D1" },
        "message": { "ts": ts, "text": "Proceed?", "blocks": blocks },
        "actions": [{ "action_id": "agent_choice", "value": value }],
    });
    app.handle_block_action(&payload, "UBOT", Some("Tester"))?;
    let texts: Vec<String> = transport
        .posted()
        .iter()
        .map(|o| match o {
            Outgoing::Message { text, .. } | Outgoing::Blocks { text, .. } => text.clone(),
            Outgoing::FileUpload { initial_comment, .. } => initial_comment.clone(),
        })
        .collect();
    check(
        "choice click updates message and delivers the choice as a turn",
        transport.updates().len() == 1
            && transport.updates()[0].blocks.to_string().contains("chose: *Yes*")
            && texts.last().map(String::as_str) == Some("Proceeding, then."),
    )?;
    Ok(())
}

fn file_attach_checks(dir: &std::path::Path) -> Result<(), String> {
    // The rendering decision: 3+ chunks attach, 2 stay text.
    let two = "b".repeat(3900 * 2);
    let three = "b".repeat(3900 * 2 + 1);
    check(
        "file attach plan at the three-chunk threshold",
        matches!(plan_post(&two), PostPlan::TextChunks(_))
            && matches!(plan_post(&three), PostPlan::FileAttach { .. }),
    )?;
    // And through the app: one FileUpload post, lead as the comment.
    let transport = MockTransport::default();
    let app = App::new(
        Config::from_env(dir.join("attach")),
        MockEngine { reply: three },
        transport.clone(),
    )?;
    app.handle_user_message("dm:AT", "D1", None, "everything, please")?;
    let posted = transport.posted();
    check(
        "long reply attaches as one file with the JS comment suffix",
        posted.len() == 1
            && matches!(&posted[0], Outgoing::FileUpload { filename, initial_comment, .. }
                if filename.starts_with("reply-")
                    && filename.ends_with(".md")
                    && initial_comment.ends_with("_(The full reply is attached as a file.)_")),
    )?;
    Ok(())
}

fn setup_checks(dir: &std::path::Path) -> Result<(), String> {
    use rust_supervisor_prototype::app::HandleOutcome;
    use rust_supervisor_prototype::detect::DetectedEngine;
    use rust_supervisor_prototype::transport::InboundMessage;
    let root = dir.join("setup");
    let mut cfg = Config::from_env(root.clone());
    cfg.front_engine = "muse".to_string();
    cfg.sub_engine = "muse".to_string();
    let transport = MockTransport::default();
    let app = App::new(
        cfg,
        MockEngine { reply: "bootstrapped".to_string() },
        transport.clone(),
    )?;
    app.set_detected_override(Some(vec![DetectedEngine::synthetic("muse", true)]));
    let dm = |text: &str| InboundMessage {
        key: "dm:D7".to_string(),
        channel: "D7".to_string(),
        reply_thread_ts: None,
        thread_root: "7.7".to_string(),
        user: "U7".to_string(),
        user_name: Some("Tester".to_string()),
        text: text.to_string(),
        is_mention: false,
        is_bridge: false,
        is_dm: true,
    };
    app.handle_inbound(&dm("hello"))?;
    app.handle_inbound(&dm("1"))?;
    app.handle_inbound(&dm("ok"))?;
    let done = app.handle_inbound(&dm("You are Testbot, brief and kind."))?;
    let identity = std::fs::read_to_string(root.join("identity.md")).unwrap_or_default();
    let last_text = transport.posted().last().map(|o| match o {
        Outgoing::Message { text, .. } | Outgoing::Blocks { text, .. } => text.clone(),
        Outgoing::FileUpload { .. } => String::new(),
    });
    check(
        "first-boot setup conversation completes and writes identity",
        done == HandleOutcome::Setup
            && identity.contains("You are Testbot, brief and kind.")
            && last_text.as_deref().is_some_and(|t| t.starts_with("Setup complete - I'm yours.")),
    )?;
    let after = app.handle_inbound(&dm("hello again"))?;
    check(
        "post-setup message bootstraps a normal conversation",
        after == HandleOutcome::Posted,
    )?;
    Ok(())
}

fn rules_checks() -> Result<(), String> {
    use rust_supervisor_prototype::rules::OPERATING_RULES;
    check(
        "full operating-rules text (JS length and tool catalogue)",
        OPERATING_RULES.len() == 7985
            && OPERATING_RULES.lines().count() == 25
            && OPERATING_RULES.contains("- present_choices ")
            && OPERATING_RULES.contains("- config_set ")
            && OPERATING_RULES.contains("reply with exactly NO_UPDATE"),
    )?;
    Ok(())
}

fn slice7_checks() -> Result<(), String> {
    use rust_supervisor_prototype::tmux::{pane_hash, pane_screen_hash, sha1_hex};
    check(
        "SHA-1 pane hashes match the JS digests (FIPS vectors)",
        sha1_hex(b"abc") == "a9993e364706816aba3e25717850c26c9cd0d89d"
            && pane_hash("abc") == "a9993e364706816aba3e25717850c26c9cd0d89d"
            && pane_screen_hash("body\nwork\nclock 1\nx\ny")
                == pane_screen_hash("body\nwork\nclock 2\nx\ny")
            && pane_screen_hash("body\nwork\nclock 1\nx\ny")
                != pane_screen_hash("body changed\nwork\nclock 1\nx\ny"),
    )?;
    Ok(())
}

fn muse_mock_checks(dir: &std::path::Path) -> Result<(), String> {
    use rust_supervisor_prototype::engine::{muse_child_argv, parse_muse_output};
    let sample = "{\"stream\":{\"kind\":\"session\",\"id\":\"s1\"},\"payload_type\":\"x\",\"payload\":{}}\n{\"payload_type\":\"run.terminal.completed\",\"payload\":{\"terminal\":\"completed\",\"text\":\"hi\"}}";
    let parsed = parse_muse_output(sample, None).map_err(|e| e.to_string())?;
    check("muse MSP JSONL parsing (mock)", parsed.response == "hi" && parsed.conversation_id.as_deref() == Some("s1"))?;
    let argv = muse_child_argv("muse", "muse-wonder-full", Some("max"));
    check(
        "muse child argv: serving model, sandbox on",
        argv.iter().any(|a| a == "muse-wonder-full-1.0")
            && !argv.iter().any(|a| a == "--disable-sandbox" || a == "--yolo"),
    )?;
    // A fake `muse` script through the real subprocess adapter.
    let fake_dir = dir.join("fake-muse");
    std::fs::create_dir_all(&fake_dir).map_err(|e| e.to_string())?;
    let script = fake_dir.join("muse");
    std::fs::write(
        &script,
        "#!/bin/sh\nprintf '%s\\n' '{\"payload_type\":\"run.terminal.completed\",\"payload\":{\"terminal\":\"completed\",\"text\":\"fake ok\"}}'\n",
    )
    .map_err(|e| e.to_string())?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).map_err(|e| e.to_string())?;
    }
    let mut engine = MuseEngine::new("muse-wonder-full", Some("low".to_string()), fake_dir);
    engine.bin = script.to_string_lossy().into_owned();
    let turn = engine.turn("anything", None)?;
    check("muse adapter against fake muse script (mock)", turn.response == "fake ok")?;
    Ok(())
}

/// Write an executable fake engine CLI script (selftest harness).
fn write_fake_cli(dir: &std::path::Path, name: &str, body: &str) -> Result<std::path::PathBuf, String> {
    std::fs::create_dir_all(dir).map_err(|e| e.to_string())?;
    let script = dir.join(name);
    std::fs::write(&script, body).map_err(|e| e.to_string())?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).map_err(|e| e.to_string())?;
    }
    // Settle: some sandboxed /tmp filesystems answer ETXTBSY to an
    // exec issued the instant after the write.
    std::thread::sleep(Duration::from_millis(25));
    Ok(script)
}

fn codex_mock_checks(dir: &std::path::Path) -> Result<(), String> {
    use rust_supervisor_prototype::engine::{child_argv, parse_codex_output, CliEngine, Slot};
    let parsed = parse_codex_output(
        "{\"type\":\"thread.started\",\"thread_id\":\"th-1\"}\n{\"type\":\"item.completed\",\"item\":{\"type\":\"agent_message\",\"text\":\"hi from codex\"}}",
        None,
    )?;
    check(
        "codex JSONL parsing (mock)",
        parsed.response == "hi from codex" && parsed.conversation_id.as_deref() == Some("th-1"),
    )?;
    let argv = child_argv("codex", &Slot::new("gpt-6-astra", "ultra")).ok_or("no codex child argv")?;
    check(
        "codex child argv: model and effort override",
        argv.windows(2).any(|w| w == ["-m", "gpt-6-astra"])
            && argv.iter().any(|a| a == "model_reasoning_effort=\"ultra\""),
    )?;
    let fake_dir = dir.join("fake-codex");
    let script = write_fake_cli(
        &fake_dir,
        "codex",
        "#!/bin/sh\nprintf '%s\\n' '{\"type\":\"thread.started\",\"thread_id\":\"th-2\"}' '{\"type\":\"item.completed\",\"item\":{\"type\":\"agent_message\",\"text\":\"fake codex ok\"}}'\n",
    )?;
    let mut engine = CliEngine::new("codex", Slot::new("gpt-6.1-sol", ""), fake_dir);
    engine.bin_override = Some(script.to_string_lossy().into_owned());
    let turn = engine.turn("anything", None)?;
    check("codex adapter against fake codex script (mock)", turn.response == "fake codex ok")?;
    Ok(())
}

fn claude_mock_checks(dir: &std::path::Path) -> Result<(), String> {
    use rust_supervisor_prototype::engine::{child_argv, child_trust_keys, parse_claude_output, CliEngine, Slot};
    let parsed = parse_claude_output(
        "{\"result\":\"hi from claude\",\"session_id\":\"s-1\",\"modelUsage\":{\"claude-sonnet-5-5\":{}}}",
        None,
    )?;
    check(
        "claude JSON parsing (mock)",
        parsed.response == "hi from claude"
            && parsed.conversation_id.as_deref() == Some("s-1")
            && parsed.served_model.as_deref() == Some("claude-sonnet-5-5"),
    )?;
    let argv = child_argv("claude", &Slot::new("claude-opus-5-5", "max")).ok_or("no claude child argv")?;
    check(
        "claude child argv and trust keys (Down then Enter, never bare Enter)",
        argv.windows(2).any(|w| w == ["--model", "claude-opus-5-5"])
            && argv.windows(2).any(|w| w == ["--effort", "max"])
            && child_trust_keys("claude", "Quick safety check") == Some(vec!["Down", "Enter"]),
    )?;
    let fake_dir = dir.join("fake-claude");
    let script = write_fake_cli(
        &fake_dir,
        "claude",
        "#!/bin/sh\nprintf '%s\\n' '{\"result\":\"fake claude ok\",\"session_id\":\"s-2\"}'\n",
    )?;
    let mut engine = CliEngine::new("claude", Slot::new("claude-sonnet-5-5", "low"), fake_dir);
    engine.bin_override = Some(script.to_string_lossy().into_owned());
    let turn = engine.turn("anything", None)?;
    check("claude adapter against fake claude script (mock)", turn.response == "fake claude ok")?;
    Ok(())
}

fn pi_mock_checks(dir: &std::path::Path) -> Result<(), String> {
    use rust_supervisor_prototype::engine::{child_argv, parse_pi_output, pi_model_string, CliEngine, Slot};
    let parsed = parse_pi_output(
        "{\"type\":\"session\",\"id\":\"pi-1\"}\n{\"type\":\"message_end\",\"message\":{\"role\":\"assistant\",\"model\":\"glm-5.3\",\"content\":[{\"type\":\"text\",\"text\":\"hi from pi\"}]}}",
        None,
    )?;
    check(
        "pi JSONL parsing (mock)",
        parsed.response == "hi from pi"
            && parsed.conversation_id.as_deref() == Some("pi-1")
            && parsed.served_model.as_deref() == Some("glm-5.3"),
    )?;
    let argv = child_argv("pi", &Slot::new("zai/glm-5.3", "max")).ok_or("no pi child argv")?;
    check(
        "pi child argv and model:level string",
        pi_model_string(&Slot::new("zai/glm-5.3", "max")) == "zai/glm-5.3:max"
            && pi_model_string(&Slot::new("zai/glm-5.3:max", "low")) == "zai/glm-5.3:max"
            && argv.windows(2).any(|w| w == ["--model", "zai/glm-5.3:max"])
            && argv.iter().any(|a| a == "--approve"),
    )?;
    let fake_dir = dir.join("fake-pi");
    let script = write_fake_cli(
        &fake_dir,
        "pi",
        "#!/bin/sh\nprintf '%s\\n' '{\"type\":\"session\",\"id\":\"pi-2\"}' '{\"type\":\"message_end\",\"message\":{\"role\":\"assistant\",\"content\":[{\"type\":\"text\",\"text\":\"fake pi ok\"}]}}'\n",
    )?;
    let mut engine = CliEngine::new("pi", Slot::new("zai/glm-5.3-flash", ""), fake_dir);
    engine.bin_override = Some(script.to_string_lossy().into_owned());
    let turn = engine.turn("anything", None)?;
    check("pi adapter against fake pi script (mock)", turn.response == "fake pi ok")?;
    Ok(())
}

fn grok_mock_checks(dir: &std::path::Path) -> Result<(), String> {
    use rust_supervisor_prototype::engine::{child_argv, grok_effort, parse_grok_output, CliEngine, Slot};
    let parsed = parse_grok_output(
        "{\"text\":\"hi from grok\",\"sessionId\":\"g-1\",\"modelUsage\":{\"grok-4.7-build\":{}}}",
        None,
    )?;
    check(
        "grok JSON parsing (mock)",
        parsed.response == "hi from grok"
            && parsed.conversation_id.as_deref() == Some("g-1")
            && parsed.served_model.as_deref() == Some("grok-4.7-build"),
    )?;
    let argv = child_argv("grok", &Slot::new("grok-4.7", "max")).ok_or("no grok child argv")?;
    check(
        "grok child argv and effort mapping (max serves as xhigh)",
        grok_effort("max") == Some("xhigh") && grok_effort("ultra").is_none()
            && argv.windows(2).any(|w| w == ["--reasoning-effort", "xhigh"])
            && argv.iter().any(|a| a == "--always-approve"),
    )?;
    let fake_dir = dir.join("fake-grok");
    let script = write_fake_cli(
        &fake_dir,
        "grok",
        "#!/bin/sh\nprintf '%s\\n' '{\"text\":\"fake grok ok\",\"sessionId\":\"g-2\"}'\n",
    )?;
    let mut engine = CliEngine::new("grok", Slot::new("grok-4.7", ""), fake_dir);
    engine.bin_override = Some(script.to_string_lossy().into_owned());
    let turn = engine.turn("anything", None)?;
    check("grok adapter against fake grok script (mock)", turn.response == "fake grok ok")?;
    Ok(())
}

fn kimi_mock_checks(dir: &std::path::Path) -> Result<(), String> {
    use rust_supervisor_prototype::engine::{child_argv, child_trust_keys, parse_kimi_output, CliEngine, Slot};
    let parsed = parse_kimi_output(
        "{\"role\":\"assistant\",\"content\":\"hi \"}\n{\"role\":\"assistant\",\"content\":\"from kimi\"}\n{\"type\":\"session.resume_hint\",\"session_id\":\"k-1\"}",
        None,
    )?;
    check(
        "kimi stream-json parsing (mock)",
        parsed.response == "hi from kimi" && parsed.conversation_id.as_deref() == Some("k-1"),
    )?;
    let argv = child_argv("kimi", &Slot::new("kimi-code/k3.1-pro-highspeed", "")).ok_or("no kimi child argv")?;
    check(
        "kimi child argv and trust keys",
        argv.windows(2).any(|w| w == ["--auto", "-m"])
            && argv.iter().any(|a| a == "kimi-code/k3.1-pro-highspeed")
            && child_trust_keys("kimi", "Trust this folder?") == Some(vec!["Enter"]),
    )?;
    let fake_dir = dir.join("fake-kimi");
    let script = write_fake_cli(
        &fake_dir,
        "kimi",
        "#!/bin/sh\nprintf '%s\\n' '{\"role\":\"assistant\",\"content\":\"fake kimi ok\"}' '{\"type\":\"session.resume_hint\",\"session_id\":\"k-2\"}'\n",
    )?;
    let mut engine = CliEngine::new("kimi", Slot::new("kimi-code/k3", ""), fake_dir);
    engine.bin_override = Some(script.to_string_lossy().into_owned());
    let turn = engine.turn("anything", None)?;
    check("kimi adapter against fake kimi script (mock)", turn.response == "fake kimi ok")?;
    Ok(())
}

fn agy_mock_checks(dir: &std::path::Path) -> Result<(), String> {
    use rust_supervisor_prototype::engine::{child_argv, child_trust_keys, parse_agy_output, CliEngine, Slot};
    let parsed = parse_agy_output(
        "{\"status\":\"SUCCESS\",\"response\":\"hi from agy\",\"conversation_id\":\"a-1\"}",
        None,
    )?;
    check(
        "agy JSON parsing and SUCCESS gate (mock)",
        parsed.response == "hi from agy"
            && parsed.conversation_id.as_deref() == Some("a-1")
            && parse_agy_output("{\"status\":\"ERROR\",\"error\":\"boom\"}", None).unwrap_err()
                == "agy status ERROR: boom",
    )?;
    let argv = child_argv("agy", &Slot::new("gemini-4-argon-high", "")).ok_or("no agy child argv")?;
    check(
        "agy child argv and trust keys",
        argv.windows(2).any(|w| w == ["--model", "gemini-4-argon-high"])
            && argv.iter().any(|a| a == "--dangerously-skip-permissions")
            && child_trust_keys("agy", "Do you trust the contents of this project?") == Some(vec!["Enter"]),
    )?;
    let fake_dir = dir.join("fake-agy");
    let script = write_fake_cli(
        &fake_dir,
        "agy",
        "#!/bin/sh\nprintf '%s\\n' '{\"status\":\"SUCCESS\",\"response\":\"fake agy ok\",\"conversation_id\":\"a-2\"}'\n",
    )?;
    let mut engine = CliEngine::new("agy", Slot::new("gemini-3.8-flash-high", ""), fake_dir);
    engine.bin_override = Some(script.to_string_lossy().into_owned());
    let turn = engine.turn("anything", None)?;
    check("agy adapter against fake agy script (mock)", turn.response == "fake agy ok")?;
    Ok(())
}

fn daemon_smoke(dir: &std::path::Path) -> Result<(), String> {
    use rust_supervisor_prototype::transport::InboundMessage;
    let transport = MockTransport::default();
    let app = App::new(
        Config::from_env(dir.join("daemon")),
        MockEngine { reply: "daemon smoke reply".to_string() },
        transport.clone(),
    )?;
    let stop = Arc::new(AtomicBool::new(false));
    let (tx, rx) = mpsc::channel::<DaemonEvent>();
    let heartbeat = daemon::spawn_heartbeat_thread(tx.clone(), Arc::clone(&stop), Duration::from_millis(50));
    let (done_tx, done_rx) = mpsc::channel::<Result<(), String>>();
    let run_stop = Arc::clone(&stop);
    std::thread::spawn(move || {
        let _ = done_tx.send(daemon::run(app, rx, run_stop));
    });
    tx.send(DaemonEvent::Inbound(InboundMessage {
        key: "dm:D5".to_string(),
        channel: "D5".to_string(),
        reply_thread_ts: None,
        thread_root: "1.1".to_string(),
        user: "U5".to_string(),
        user_name: None,
        text: "smoke".to_string(),
        is_mention: false,
        is_bridge: false,
        is_dm: true,
    }))
    .map_err(|e| e.to_string())?;
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while transport.posted().is_empty() && std::time::Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(20));
    }
    let posted = !transport.posted().is_empty();
    stop.store(true, Ordering::Relaxed);
    drop(tx);
    let _ = heartbeat.join();
    let stopped = matches!(done_rx.recv_timeout(Duration::from_secs(5)), Ok(Ok(())));
    check("daemon start/stop smoke (inbound handled, clean stop)", posted && stopped)?;
    Ok(())
}

fn root_dir() -> PathBuf {
    std::env::var("AGENT_ROOT")
        .map(PathBuf::from)
        .unwrap_or_else(|_| std::env::current_dir().unwrap_or_else(|_| PathBuf::from(".")))
}

/// Spawn the heartbeat and (optional) Socket Mode threads, then run
/// the service loop on this thread. The socket handler resolves user
/// names with a per-run cache before enqueueing, like the JS service.
fn run_service<E: Engine + Send + Sync + 'static, T: Transport + Send + Sync + 'static>(
    app: App<E, T>,
    client: Option<SocketModeClient>,
    tx: mpsc::Sender<DaemonEvent>,
    rx: mpsc::Receiver<DaemonEvent>,
    stop: Arc<AtomicBool>,
) -> Result<(), String> {
    let heartbeat = daemon::spawn_heartbeat_thread(
        tx.clone(),
        Arc::clone(&stop),
        Duration::from_millis(HEARTBEAT_TICK_MS),
    );
    let socket = client.map(|client| {
        let stop = Arc::clone(&stop);
        let tx = tx.clone();
        std::thread::spawn(move || {
            let bot_user_id = client.bot_user_id().to_string();
            let mut names: HashMap<String, String> = HashMap::new();
            let mut handler = |mut msg: rust_supervisor_prototype::transport::InboundMessage| {
                let name = names.entry(msg.user.clone()).or_insert_with(|| {
                    client.api().user_name(&msg.user).unwrap_or_else(|e| {
                        eprintln!("users.info failed for {}: {e}", msg.user);
                        msg.user.clone()
                    })
                });
                msg.user_name = Some(name.clone());
                let _ = tx.send(DaemonEvent::Inbound(msg));
            };
            // Actions resolve names through a cache of their own so
            // the two closures stay independent; the lookup result
            // is the same as the message path's.
            let mut action_names: HashMap<String, String> = HashMap::new();
            let action_tx = tx.clone();
            let mut action_handler = |payload: serde_json::Value| {
                let user_id = payload
                    .get("user")
                    .and_then(|u| u.get("id"))
                    .and_then(|i| i.as_str())
                    .map(str::to_string);
                let user_name = user_id.map(|uid| {
                    action_names
                        .entry(uid.clone())
                        .or_insert_with(|| {
                            client.api().user_name(&uid).unwrap_or_else(|e| {
                                eprintln!("users.info failed for {uid}: {e}");
                                uid.clone()
                            })
                        })
                        .clone()
                });
                let _ = action_tx.send(DaemonEvent::BlockAction {
                    payload,
                    bot_user_id: bot_user_id.clone(),
                    user_name,
                });
            };
            client.run_with_actions(&stop, &mut handler, &mut action_handler);
        })
    });
    // Local `tx` clones live in the threads; dropping ours lets the
    // loop notice if both threads ever end.
    drop(tx);
    let result = daemon::run(app, rx, Arc::clone(&stop));
    stop.store(true, Ordering::Relaxed);
    let _ = heartbeat.join();
    if let Some(h) = socket {
        let _ = h.join();
    }
    result
}

fn run_daemon(mock: bool) -> Result<(), String> {
    // The JS service loads .env at boot before reading any setting;
    // real environment variables win (see state::load_env_file).
    let root = root_dir();
    rust_supervisor_prototype::state::load_env_file(
        &rust_supervisor_prototype::state::env_file_path(&root),
    );
    let config = Config::from_env(root);
    let stop = Arc::new(AtomicBool::new(false));
    daemon::install_signal_handlers(&stop)?;
    let (tx, rx) = mpsc::channel::<DaemonEvent>();
    if mock {
        eprintln!("daemon: MOCK mode (no Slack connection; heartbeat + loop only)");
        let reply = std::env::var("AGENT_MOCK_REPLY").unwrap_or_else(|_| "mock daemon reply".to_string());
        let app = App::new(config, MockEngine { reply }, MockTransport::default())?;
        return run_service(app, None, tx, rx, stop);
    }
    let client = SocketModeClient::from_env()
        .map_err(|e| format!("{e} (daemon needs SLACK_BOT_TOKEN and SLACK_APP_TOKEN in the environment, or use --daemon --mock)"))?;
    eprintln!(
        "daemon: authenticated bot_user_id={} engine={} bridge={}",
        client.bot_user_id(),
        config.front_engine,
        config.bridge_channel_id.as_deref().unwrap_or("(unset)")
    );
    let transport = RealSlackTransport::from_env()?;
    match config.front_engine.as_str() {
        // Every catalog engine runs through the shared CLI dispatch
        // (muse included), so a config_set engine change takes
        // effect from the next turn without a restart, as in the JS.
        name if rust_supervisor_prototype::detect::ENGINE_NAMES.contains(&name) => {
            let engine = CliEngine::from_config(&config);
            let app = App::new(config, engine, transport)?;
            run_service(app, Some(client), tx, rx, stop)
        }
        "command" => {
            let cmd = std::env::var("AGENT_COMMAND")
                .map_err(|_| "AGENT_ENGINE=command needs AGENT_COMMAND".to_string())?;
            let mut parts = cmd.split_whitespace();
            let program = parts.next().ok_or_else(|| "AGENT_COMMAND is empty".to_string())?.to_string();
            let engine = CommandEngine { program, args: parts.map(str::to_string).collect() };
            let app = App::new(config, engine, transport)?;
            run_service(app, Some(client), tx, rx, stop)
        }
        other => Err(format!(
            "unknown AGENT_ENGINE '{other}' (supported: {}, command; or --daemon --mock)",
            rust_supervisor_prototype::detect::ENGINE_NAMES.join(", ")
        )),
    }
}

fn run_detect() -> Result<(), String> {
    let root = root_dir();
    rust_supervisor_prototype::state::load_env_file(
        &rust_supervisor_prototype::state::env_file_path(&root),
    );
    let config = Config::from_env(root);
    let engines = rust_supervisor_prototype::detect::detect_engines();
    println!(
        "{}",
        serde_json::to_string_pretty(&serde_json::json!({
            "configuration": rust_supervisor_prototype::state::slot_summary(&config),
            "engines": engines,
        }))
        .map_err(|e| e.to_string())?
    );
    Ok(())
}

/// Command-line setup, mirroring the JS `--setup` flow (detection,
/// engine pick, model defaults, identity brief) — with one
/// deliberate difference: it never prompts for or stores Slack
/// tokens. Tokens belong in the operator's environment, supplied
/// at go-live; this flow only writes engine/model selections.
fn run_setup_cli() -> Result<(), String> {
    use rust_supervisor_prototype::detect::{detect_engines, engine_install_hint};
    use rust_supervisor_prototype::setup::fmt_opt;
    use rust_supervisor_prototype::state::persist_env;
    use std::io::Write;
    let root = root_dir();
    let stdin = std::io::stdin();
    let mut locked = stdin.lock();
    let mut lines = std::io::BufRead::lines(&mut locked);
    // EOF answers any pending question with a blank (the defaults),
    // exactly like the JS line queue.
    let mut ask = |prompt: &str| -> String {
        print!("{prompt}");
        let _ = std::io::stdout().flush();
        lines
            .next()
            .and_then(|l| l.ok())
            .unwrap_or_default()
            .trim()
            .to_string()
    };
    println!("Agent setup\n");
    let detected = detect_engines();
    let usable: Vec<_> = detected.iter().filter(|d| d.installed).collect();
    if usable.is_empty() {
        println!("No supported engine CLI is installed on this machine yet. Any one of these will do - install it, sign in, then run setup again:\n");
        for d in &detected {
            println!("  {}: {}", d.label, engine_install_hint(&d.name));
        }
        println!("\nNothing was written. (You can also start the service and set up by talking to the agent in Slack once an engine exists.)");
        return Ok(());
    }
    println!("Engines found on this machine:");
    for (i, d) in usable.iter().enumerate() {
        println!(
            "  {}. {}{}{}  |  front end: {}  |  sub agents: {}{}",
            i + 1,
            d.label,
            d.version.as_ref().map_or(String::new(), |v| format!(" ({v})")),
            if d.likely_signed_in { " - signed in" } else { " - installed, sign-in not confirmed" },
            fmt_opt(&d.default_front_end),
            fmt_opt(&d.default_back_end),
            d.default_back_end_effort.as_ref().map_or(String::new(), |e| format!(" @ {e}")),
        );
    }
    let default_pick = usable.iter().position(|d| d.likely_signed_in).unwrap_or(0);
    let pick_raw = ask(&format!("\nWhich engine should the agent run on? [{}] ", default_pick + 1));
    let pick_idx = if pick_raw.is_empty() {
        default_pick
    } else {
        pick_raw
            .parse::<i64>()
            .map(|n| n - 1)
            .unwrap_or(default_pick as i64)
            .clamp(0, usable.len() as i64 - 1) as usize
    };
    let engine = usable[pick_idx];
    println!("Engine: {}.", engine.label);
    println!(
        "Default models - front end (conversation + heartbeat): {}; sub agents: {}{}.",
        fmt_opt(&engine.default_front_end),
        fmt_opt(&engine.default_back_end),
        engine.default_back_end_effort.as_ref().map_or(String::new(), |e| format!(" @ {e}")),
    );
    let override_raw = ask("Press Enter to accept, or type changes like  front=zai/glm-5.3:max back=opus  : ");
    let mut updates: Vec<(String, Option<String>)> =
        vec![("AGENT_ENGINE".to_string(), Some(engine.name.clone()))];
    if !override_raw.is_empty() {
        for (key, env_name) in [("front=", "AGENT_MODEL"), ("back=", "SUBAGENT_MODEL")] {
            if let Some(rest) = override_raw
                .split_whitespace()
                .find_map(|w| w.strip_prefix(key))
            {
                if !rest.is_empty() {
                    updates.push((env_name.to_string(), Some(rest.to_string())));
                }
            }
        }
    }
    let identity_path = root.join("identity.md");
    let identity_empty = std::fs::read_to_string(&identity_path)
        .map(|t| t.trim().is_empty())
        .unwrap_or(true);
    if identity_empty {
        let brief = ask("\nIn a sentence or two, who should this agent be? (name, character, voice) ");
        if !brief.is_empty() {
            std::fs::write(&identity_path, format!("# Identity\n\n{brief}\n"))
                .map_err(|e| e.to_string())?;
            println!("identity.md written from your brief. Edit it any time - it is read fresh at each conversation start.");
        } else if root.join("identity.example.md").exists() {
            std::fs::copy(root.join("identity.example.md"), &identity_path)
                .map_err(|e| e.to_string())?;
            println!("identity.md created from the example - edit it to make the agent yours.");
        }
    }
    let env_path = rust_supervisor_prototype::state::env_file_path(&root);
    persist_env(&env_path, &updates).map_err(|e| e.to_string())?;
    println!("\nConfiguration written to {} (engine: {}).", env_path.display(), engine.name);
    println!("Slack tokens are not collected here: set SLACK_BOT_TOKEN and SLACK_APP_TOKEN in the environment yourself before going live.");
    println!("Next:  rust-supervisor-prototype --selftest   (verifies the engine end to end)");
    println!("Then start the service (see the README) and say hello in Slack.");
    Ok(())
}

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().collect();
    match args.get(1).map(String::as_str) {
        Some("--detect") => match run_detect() {
            Ok(()) => ExitCode::SUCCESS,
            Err(e) => {
                eprintln!("detect failed: {e}");
                ExitCode::FAILURE
            }
        },
        Some("--setup") => match run_setup_cli() {
            Ok(()) => ExitCode::SUCCESS,
            Err(e) => {
                eprintln!("setup failed: {e}");
                ExitCode::FAILURE
            }
        },
        Some("--selftest") => match selftest() {
            Ok(()) => ExitCode::SUCCESS,
            Err(e) => {
                eprintln!("{e}");
                ExitCode::FAILURE
            }
        },
        Some("--daemon") => {
            let mock = args.iter().skip(2).any(|a| a == "--mock");
            match run_daemon(mock) {
                Ok(()) => ExitCode::SUCCESS,
                Err(e) => {
                    eprintln!("daemon failed: {e}");
                    ExitCode::FAILURE
                }
            }
        }
        Some("--version") => {
            println!("rust-supervisor-prototype {}", env!("CARGO_PKG_VERSION"));
            ExitCode::SUCCESS
        }
        _ => {
            eprintln!("usage: rust-supervisor-prototype [--selftest | --daemon [--mock] | --detect | --setup | --version]");
            eprintln!("--daemon needs SLACK_BOT_TOKEN and SLACK_APP_TOKEN in the environment (never in the repo).");
            ExitCode::from(2)
        }
    }
}
