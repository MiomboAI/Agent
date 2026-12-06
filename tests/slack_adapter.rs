//! Offline integration tests for the Slack adapter: fake HTTP + Socket Mode WS,
//! history/directory/lease APIs, one-hop bot loop guard, and reconnect buffering across reloads.

use agent::adapters::slack::{run_slack_adapter, Lease, LeaseConfig, SlackApi, SlackConfig};
use agent::bus::send_ctl;
use agent::engine::MockEngine;
use agent::kernel::run_kernel;
use agent::protocol::{Address, CtlOp};
use agent::store::{create_private_dirs, now_ms, Layout};
use serde_json::{json, Value};
use std::collections::BTreeSet;
use std::fs;
use std::io::{Read, Write};
use std::net::TcpListener;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

#[derive(Debug, Clone)]
struct HttpRecord {
    method_path: String,
    body: String,
}

fn spawn_fake_slack_http(
    ws_url: String,
    stop: Arc<AtomicBool>,
) -> (String, Arc<Mutex<Vec<HttpRecord>>>, thread::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind http");
    listener.set_nonblocking(true).expect("nonblocking");
    let port = listener.local_addr().expect("addr").port();
    let records = Arc::new(Mutex::new(Vec::new()));
    let rec_clone = Arc::clone(&records);

    let handle = thread::spawn(move || {
        while !stop.load(Ordering::Relaxed) {
            let Ok((mut stream, _)) = listener.accept() else {
                thread::sleep(Duration::from_millis(15));
                continue;
            };
            let _ = stream.set_read_timeout(Some(Duration::from_secs(2)));
            let mut raw = Vec::new();
            let mut buf = [0u8; 4096];
            let mut header_end = None;
            let mut content_len = 0usize;
            loop {
                match stream.read(&mut buf) {
                    Ok(0) | Err(_) => break,
                    Ok(n) => {
                        raw.extend_from_slice(&buf[..n]);
                        if header_end.is_none() {
                            if let Some(pos) = raw.windows(4).position(|w| w == b"\r\n\r\n") {
                                header_end = Some(pos + 4);
                                let hdr = String::from_utf8_lossy(&raw[..pos]);
                                for line in hdr.lines() {
                                    if let Some((k, v)) = line.split_once(':') {
                                        if k.eq_ignore_ascii_case("content-length") {
                                            content_len = v.trim().parse().unwrap_or(0);
                                        }
                                    }
                                }
                            }
                        }
                        if let Some(end) = header_end {
                            if raw.len() >= end + content_len {
                                break;
                            }
                        }
                    }
                }
            }
            let Some(end) = header_end else { continue };
            let head = String::from_utf8_lossy(&raw[..end]);
            let first_line = head.lines().next().unwrap_or("");
            let path = first_line
                .split_whitespace()
                .nth(1)
                .unwrap_or("")
                .to_string();
            let body = String::from_utf8_lossy(&raw[end..]).into_owned();
            rec_clone.lock().expect("rec").push(HttpRecord {
                method_path: path.clone(),
                body: body.clone(),
            });

            let resp_json: Value = if path.starts_with("/auth.test") {
                json!({"ok": true, "user_id": "UBOTSELF"})
            } else if path.starts_with("/apps.connections.open") {
                json!({"ok": true, "url": ws_url})
            } else if path.starts_with("/chat.postMessage") {
                json!({"ok": true, "ts": "1700000001.000001"})
            } else if path.starts_with("/conversations.history") {
                json!({"ok": true, "messages": [{"user": "UDEREK", "text": "old msg", "ts": "1.0"}]})
            } else if path.starts_with("/users.list") {
                json!({
                    "ok": true,
                    "members": [
                        {"id": "UDEREK", "name": "derek", "profile": {"display_name": "Derek"}, "is_bot": false},
                        {"id": "USLACKBOT", "name": "slackbot", "is_bot": true}
                    ],
                    "response_metadata": {"next_cursor": ""}
                })
            } else if path.starts_with("/chat.scheduledMessages.list") {
                json!({"ok": true, "scheduled_messages": [{"id": "stale-1"}]})
            } else if path.starts_with("/chat.scheduleMessage") {
                json!({"ok": true, "scheduled_message_id": "new-alarm-1"})
            } else if path.starts_with("/chat.deleteScheduledMessage") {
                json!({"ok": true})
            } else {
                json!({"ok": false, "error": format!("unhandled {path}")})
            };
            let payload = resp_json.to_string();
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                payload.len(),
                payload
            );
            let _ = stream.write_all(resp.as_bytes());
        }
    });

    (format!("http://127.0.0.1:{port}"), records, handle)
}

#[test]
fn slack_adapter_buffers_across_kernel_reload_and_serves_ctl_read_and_who() {
    let dir = std::env::temp_dir().join(format!(
        "agent-v2-slack-it-{}-{}",
        std::process::id(),
        now_ms()
    ));
    let _ = fs::remove_dir_all(&dir);
    create_private_dirs(&dir).expect("dir");
    let layout = Layout::new(dir.clone());

    let stop_all = Arc::new(AtomicBool::new(false));
    let ws_listener = TcpListener::bind("127.0.0.1:0").expect("bind ws");
    let ws_port = ws_listener.local_addr().expect("ws addr").port();
    let ws_url = format!("ws://127.0.0.1:{ws_port}/ws");

    let (api_base, http_records, http_handle) =
        spawn_fake_slack_http(ws_url, Arc::clone(&stop_all));

    // Shared control channel so test can push WS frames on demand.
    let ws_outbound: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let ws_acks: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let ws_connected = Arc::new(AtomicBool::new(false));

    let ws_handle = {
        let stop = Arc::clone(&stop_all);
        let ws_outbound = Arc::clone(&ws_outbound);
        let ws_acks = Arc::clone(&ws_acks);
        let ws_connected = Arc::clone(&ws_connected);
        thread::spawn(move || {
            ws_listener.set_nonblocking(true).expect("nb");
            let stream = loop {
                if stop.load(Ordering::Relaxed) {
                    return;
                }
                if let Ok((s, _)) = ws_listener.accept() {
                    break s;
                }
                thread::sleep(Duration::from_millis(15));
            };
            stream.set_nonblocking(false).expect("blocking");
            let mut ws = tungstenite::accept(stream).expect("ws handshake");
            let _ = ws
                .get_mut()
                .set_read_timeout(Some(Duration::from_millis(50)));
            ws.send(tungstenite::Message::Text(
                json!({"type": "hello"}).to_string().into(),
            ))
            .expect("hello");
            ws_connected.store(true, Ordering::Relaxed);

            while !stop.load(Ordering::Relaxed) {
                let to_send: Vec<String> = {
                    let mut guard = ws_outbound.lock().expect("out");
                    std::mem::take(&mut *guard)
                };
                for msg in to_send {
                    let _ = ws.send(tungstenite::Message::Text(msg.into()));
                }
                match ws.read() {
                    Ok(tungstenite::Message::Text(txt)) => {
                        ws_acks.lock().expect("acks").push(txt.to_string());
                    }
                    Ok(tungstenite::Message::Ping(p)) => {
                        let _ = ws.send(tungstenite::Message::Pong(p));
                    }
                    Ok(tungstenite::Message::Close(_)) => break,
                    Err(tungstenite::Error::Io(e))
                        if e.kind() == std::io::ErrorKind::WouldBlock
                            || e.kind() == std::io::ErrorKind::TimedOut => {}
                    Err(_) => break,
                    _ => {}
                }
            }
        })
    };

    // Start Slack adapter FIRST (even before kernel #1 boots -> proves reconnect & buffering!).
    let mut allowlist = BTreeSet::new();
    allowlist.insert("UCREWBOT".into());
    let slack_cfg = SlackConfig {
        bot_token: "xoxb-test".into(),
        app_token: "xapp-test".into(),
        api_base: api_base.clone(),
        bridge_channel_id: Some("CBRIDGE".into()),
        bot_allowlist: allowlist,
        lease: None,
        agent_name: "TestBot".into(),
    };
    let slack_handle = {
        let sock = layout.socket_path();
        let stop = Arc::clone(&stop_all);
        thread::spawn(move || run_slack_adapter(sock, slack_cfg, stop))
    };

    let deadline = Instant::now() + Duration::from_secs(5);
    while !ws_connected.load(Ordering::Relaxed) && Instant::now() < deadline {
        thread::sleep(Duration::from_millis(20));
    }
    assert!(
        ws_connected.load(Ordering::Relaxed),
        "slack ws did not connect"
    );

    // Push a DM from Slack while NO kernel is running yet (simulates kernel reload gap!).
    ws_outbound.lock().expect("out").push(
        json!({
            "envelope_id": "env-buffered-1",
            "type": "events_api",
            "payload": {
                "event": {
                    "type": "message",
                    "channel": "DDM1",
                    "channel_type": "im",
                    "user": "UDEREK",
                    "text": "hello during reload",
                    "ts": "1700000000.1"
                }
            }
        })
        .to_string(),
    );

    // Wait for Slack envelope ack before booting the kernel.
    let deadline = Instant::now() + Duration::from_secs(3);
    while ws_acks.lock().expect("acks").is_empty() && Instant::now() < deadline {
        thread::sleep(Duration::from_millis(20));
    }
    assert!(
        ws_acks
            .lock()
            .expect("acks")
            .iter()
            .any(|a| a.contains("env-buffered-1")),
        "envelope must be acked immediately even while kernel is down"
    );

    // Now boot kernel -> Slack adapter must reconnect and flush the buffered DM!
    let k_stop = Arc::new(AtomicBool::new(false));
    let kernel_handle = {
        let layout = layout.clone();
        let stop = Arc::clone(&k_stop);
        let engine = Arc::new(MockEngine::fixed(
            "Buffered reply with <@UCREWBOT> and <@UDEREK>",
        ));
        thread::spawn(move || run_kernel(layout, engine, stop))
    };

    // Wait for the buffered DM reply to land on fake Slack HTTP.
    let deadline = Instant::now() + Duration::from_secs(6);
    let mut posted_dm = false;
    while Instant::now() < deadline {
        if http_records
            .lock()
            .expect("rec")
            .iter()
            .any(|r| r.method_path == "/chat.postMessage" && r.body.contains("Buffered reply"))
        {
            posted_dm = true;
            break;
        }
        thread::sleep(Duration::from_millis(30));
    }
    assert!(
        posted_dm,
        "buffered DM was not delivered after kernel started"
    );

    // Verify `ctl read` and `ctl who` route cleanly through the Slack adapter.
    let history = send_ctl(
        &layout.socket_path(),
        CtlOp::Read {
            addr: Address::try_new("slack:dm:DDM1").expect("addr"),
            limit: 10,
            cursor: None,
        },
    )
    .expect("ctl read");
    assert!(history.ok);
    assert!(history.data.expect("data")["messages"][0]["text"] == "old msg");

    let who = send_ctl(
        &layout.socket_path(),
        CtlOp::Directory {
            adapter: "slack".into(),
        },
    )
    .expect("ctl who");
    assert!(who.ok);
    let people = who.data.expect("data")["people"]
        .as_array()
        .expect("people")
        .clone();
    assert_eq!(people.len(), 1, "USLACKBOT must be filtered out");
    assert_eq!(people[0]["id"], "UDEREK");

    // Verify allowlisted bot mention triggers one-hop guard stripping <@UCREWBOT> from reply.
    ws_outbound.lock().expect("out").push(
        json!({
            "envelope_id": "env-bot-2",
            "type": "events_api",
            "payload": {
                "event": {
                    "type": "app_mention",
                    "channel": "CBRIDGE",
                    "user": "UCREWBOT",
                    "bot_id": "BCREW",
                    "text": "<@UBOTSELF> ping",
                    "ts": "1700000000.2"
                }
            }
        })
        .to_string(),
    );

    let deadline = Instant::now() + Duration::from_secs(5);
    let mut guarded_seen = false;
    while Instant::now() < deadline {
        let recs = http_records.lock().expect("rec");
        if recs.iter().any(|r| {
            r.method_path == "/chat.postMessage"
                && r.body.contains("CBRIDGE")
                && !r.body.contains("UCREWBOT")
                && r.body.contains("UDEREK")
        }) {
            guarded_seen = true;
            break;
        }
        drop(recs);
        thread::sleep(Duration::from_millis(30));
    }
    assert!(
        guarded_seen,
        "one-hop guard must strip allowlisted bot tag while keeping human tag"
    );

    // Exercise Lease renewal against the fake Slack HTTP server directly.
    let mut lease = Lease::new(
        SlackApi::new("xoxb-test".into(), api_base),
        LeaseConfig::new("CALARM".into(), 15).expect("cfg"),
        "TestBot".into(),
    );
    lease.renew(1_793_450_096).expect("lease renew");
    let recs = http_records.lock().expect("rec");
    let list_pos = recs
        .iter()
        .position(|r| r.method_path == "/chat.scheduledMessages.list")
        .expect("list");
    let sched_pos = recs
        .iter()
        .position(|r| r.method_path == "/chat.scheduleMessage")
        .expect("sched");
    let del_pos = recs
        .iter()
        .position(|r| r.method_path == "/chat.deleteScheduledMessage")
        .expect("del");
    assert!(
        list_pos < sched_pos && sched_pos < del_pos,
        "must schedule before deleting stale alarm"
    );
    drop(recs);

    k_stop.store(true, Ordering::Relaxed);
    stop_all.store(true, Ordering::Relaxed);
    let _ = kernel_handle.join();
    let _ = slack_handle.join();
    let _ = ws_handle.join();
    let _ = http_handle.join();
    let _ = fs::remove_dir_all(&dir);
}
