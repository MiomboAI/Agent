//! End-to-end integration tests for the microkernel, Comms Bus, timer wheel, and CommandEngine.

use agent::bus::send_ctl;
use agent::engine::{CliEngine, CliKind, CommandEngine, Engine, MockEngine, Slot, TurnResult};
use agent::kernel::{run_kernel, KernelExit};
use agent::protocol::{
    decode_frame, encode_frame, AdapterOp, Address, BusFrame, CtlOp, Event, EventKind, RpcResponse,
};
use agent::store::{create_private_dirs, next_id, now_ms, InboxSpool, Layout};
use serde_json::json;
use std::fs;
use std::io::{BufRead, BufReader, Write};
use std::os::unix::net::UnixStream;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

fn temp_layout(name: &str) -> Layout {
    let dir = std::env::temp_dir().join(format!(
        "agent-v2-it-{name}-{}-{}",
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

struct FakeAdapter {
    sent: Arc<Mutex<Vec<(Address, String, bool)>>>,
    stop: Arc<AtomicBool>,
    handle: Option<thread::JoinHandle<()>>,
    tx_writer: Arc<Mutex<UnixStream>>,
}

impl FakeAdapter {
    fn connect(sock: &PathBuf, name: &str) -> Self {
        let stream = UnixStream::connect(sock).expect("connect fake adapter");
        stream
            .set_read_timeout(Some(Duration::from_millis(100)))
            .expect("timeout");
        let writer = Arc::new(Mutex::new(stream.try_clone().expect("clone")));
        {
            let mut w = writer.lock().expect("lock");
            w.write_all(
                encode_frame(&BusFrame::Register {
                    adapter: name.into(),
                })
                .expect("enc")
                .as_bytes(),
            )
            .expect("write");
            w.flush().expect("flush");
        }
        let mut reader = BufReader::new(stream);
        let mut line = String::new();
        reader.read_line(&mut line).expect("registered");
        assert!(matches!(
            decode_frame(&line).expect("dec"),
            BusFrame::Registered { .. }
        ));

        let sent = Arc::new(Mutex::new(Vec::new()));
        let stop = Arc::new(AtomicBool::new(false));
        let handle = {
            let sent = Arc::clone(&sent);
            let stop = Arc::clone(&stop);
            let writer = Arc::clone(&writer);
            thread::spawn(move || {
                let mut buf = String::new();
                while !stop.load(Ordering::Relaxed) {
                    buf.clear();
                    match reader.read_line(&mut buf) {
                        Ok(0) => break,
                        Ok(_) => {
                            if buf.trim().is_empty() {
                                continue;
                            }
                            if let Ok(BusFrame::Req { id, op }) = decode_frame(&buf) {
                                let res = match op {
                                    AdapterOp::Send {
                                        addr,
                                        text,
                                        reply_to_bot,
                                    } => {
                                        sent.lock().expect("sent").push((addr, text, reply_to_bot));
                                        RpcResponse::ok(id, json!({"ok": true}))
                                    }
                                    AdapterOp::Read { .. } => {
                                        RpcResponse::ok(id, json!({"messages": []}))
                                    }
                                    AdapterOp::Directory => {
                                        RpcResponse::ok(id, json!({"people": []}))
                                    }
                                    AdapterOp::Presence { .. } => {
                                        RpcResponse::ok(id, json!({"ok": true}))
                                    }
                                };
                                let mut w = writer.lock().expect("writer");
                                let _ = w.write_all(
                                    encode_frame(&BusFrame::Res(res)).expect("enc").as_bytes(),
                                );
                                let _ = w.flush();
                            }
                        }
                        Err(e)
                            if e.kind() == std::io::ErrorKind::WouldBlock
                                || e.kind() == std::io::ErrorKind::TimedOut =>
                        {
                            continue;
                        }
                        Err(_) => break,
                    }
                }
            })
        };

        Self {
            sent,
            stop,
            handle: Some(handle),
            tx_writer: writer,
        }
    }

    fn send_event(&self, event: Event) {
        let mut w = self.tx_writer.lock().expect("writer");
        w.write_all(
            encode_frame(&BusFrame::Event { event })
                .expect("enc")
                .as_bytes(),
        )
        .expect("send event");
        w.flush().expect("flush");
    }

    fn wait_sent(&self, count: usize, timeout: Duration) -> Vec<(Address, String, bool)> {
        let deadline = Instant::now() + timeout;
        while Instant::now() < deadline {
            let guard = self.sent.lock().expect("sent");
            if guard.len() >= count {
                return guard.clone();
            }
            drop(guard);
            thread::sleep(Duration::from_millis(25));
        }
        self.sent.lock().expect("sent").clone()
    }
}

impl Drop for FakeAdapter {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
    }
}

#[test]
fn kernel_bootstraps_identity_resumes_sessions_and_honors_silence_and_empty_retry() {
    let layout = temp_layout("bootstrap");
    fs::write(layout.identity_path(), "You are Data.").expect("identity");
    fs::write(layout.system_path(), "Custom system rules.").expect("system");

    type PromptLog = Arc<Mutex<Vec<(Option<String>, String)>>>;
    let seen_prompts: PromptLog = Arc::new(Mutex::new(Vec::new()));
    let turn_num = Arc::new(AtomicUsize::new(0));
    let engine = {
        let seen = Arc::clone(&seen_prompts);
        let turn_num = Arc::clone(&turn_num);
        Arc::new(MockEngine::from_fn(move |req| {
            let n = turn_num.fetch_add(1, Ordering::SeqCst);
            seen.lock()
                .expect("seen")
                .push((req.session_id.map(str::to_string), req.prompt.to_string()));
            match n {
                // First turn returns empty once, proving single retry.
                0 => Ok(TurnResult {
                    response: "   ".into(),
                    session_id: None,
                    served_model: None,
                }),
                1 => Ok(TurnResult {
                    response: "Hello back!".into(),
                    session_id: Some("sess-1".into()),
                    served_model: Some("mock-m".into()),
                }),
                // Second message on same address replies SILENCE -> no outbound send.
                2 => Ok(TurnResult {
                    response: "SILENCE".into(),
                    session_id: Some("sess-1".into()),
                    served_model: None,
                }),
                // Third message gets a normal reply carrying resumed session.
                _ => Ok(TurnResult {
                    response: "Still here.".into(),
                    session_id: Some("sess-1".into()),
                    served_model: None,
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

    let adapter = FakeAdapter::connect(&layout.socket_path(), "chat");
    let addr = Address::try_new("chat:room1").expect("addr");
    for (i, text) in ["first", "quiet", "third"].into_iter().enumerate() {
        adapter.send_event(Event {
            id: format!("e-{i}"),
            addr: addr.clone(),
            kind: EventKind::Message,
            sender: "derek".into(),
            text: text.into(),
            ts_ms: now_ms() + i as u64,
            from_bot: false,
            ambient: false,
            addressed_to_other: false,
        });
    }

    let sent = adapter.wait_sent(2, Duration::from_secs(5));
    assert_eq!(sent.len(), 2);
    assert_eq!(sent[0].1, "Hello back!");
    assert_eq!(sent[1].1, "Still here.");

    let prompts = seen_prompts.lock().expect("seen");
    assert_eq!(
        prompts.len(),
        4,
        "expected 1 empty retry + 3 completed turns"
    );
    assert!(prompts[0].0.is_none());
    assert!(prompts[0].1.contains("You are Data."));
    assert!(prompts[0].1.contains("Custom system rules."));
    assert_eq!(prompts[2].0.as_deref(), Some("sess-1"));
    assert!(
        !prompts[2].1.contains("You are Data."),
        "resumed turns do not re-inject identity"
    );

    stop.store(true, Ordering::Relaxed);
    assert_eq!(k.join().expect("join").expect("ok"), KernelExit::Shutdown);
    let _ = fs::remove_dir_all(layout.root());
}

#[test]
fn kernel_runs_different_addresses_in_parallel_and_recovers_spooled_inbox() {
    let layout = temp_layout("parallel-spool");
    layout.ensure_dirs().expect("dirs");

    // Pre-spool an event before kernel boots to prove crash/reload recovery.
    let pre_addr = Address::try_new("chat:recovered").expect("addr");
    InboxSpool::new(layout.inbox_dir())
        .push(&Event {
            id: "pre-1".into(),
            addr: pre_addr.clone(),
            kind: EventKind::Signal,
            sender: "boot".into(),
            text: "recovered after crash".into(),
            ts_ms: now_ms(),
            from_bot: false,
            ambient: false,
            addressed_to_other: false,
        })
        .expect("spool");

    let active_now = Arc::new(AtomicUsize::new(0));
    let max_concurrent = Arc::new(AtomicUsize::new(0));
    let engine = {
        let active_now = Arc::clone(&active_now);
        let max_concurrent = Arc::clone(&max_concurrent);
        Arc::new(MockEngine::from_fn(move |req| {
            let cur = active_now.fetch_add(1, Ordering::SeqCst) + 1;
            max_concurrent.fetch_max(cur, Ordering::SeqCst);
            if req.prompt.contains("slow") {
                thread::sleep(Duration::from_millis(250));
            }
            active_now.fetch_sub(1, Ordering::SeqCst);
            Ok(TurnResult {
                response: format!("done: {}", req.prompt.lines().last().unwrap_or("")),
                session_id: Some("s".into()),
                served_model: None,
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

    let adapter = FakeAdapter::connect(&layout.socket_path(), "chat");
    for room in ["chat:a", "chat:b"] {
        adapter.send_event(Event {
            id: next_id("par"),
            addr: Address::try_new(room).expect("addr"),
            kind: EventKind::Message,
            sender: "derek".into(),
            text: format!("slow-{room}"),
            ts_ms: now_ms(),
            from_bot: false,
            ambient: false,
            addressed_to_other: false,
        });
    }

    let sent = adapter.wait_sent(3, Duration::from_secs(5));
    assert_eq!(sent.len(), 3);
    assert!(sent
        .iter()
        .any(|(a, t, _)| a == &pre_addr && t.contains("recovered after crash")));
    assert!(
        max_concurrent.load(Ordering::SeqCst) >= 2,
        "expected parallel cross-address turns"
    );

    // Verify spool was cleaned up after completion.
    assert!(InboxSpool::new(layout.inbox_dir())
        .load_pending()
        .expect("load")
        .is_empty());

    stop.store(true, Ordering::Relaxed);
    assert_eq!(k.join().expect("join").expect("ok"), KernelExit::Shutdown);
    let _ = fs::remove_dir_all(layout.root());
}

#[test]
fn timer_wheel_fires_scheduled_wakeup_and_command_engine_receives_env() {
    let layout = temp_layout("timers-cmd");
    // Pluggable CommandEngine returning JSON with session_id and reading AGENT_ADDR.
    let script = r#"
body=$(cat)
printf '{"response":"addr=%s body=%s","session_id":"cmd-s1"}\n' "$AGENT_ADDR" "$(printf '%s' "$body" | tail -n 1)"
"#;
    let engine: Arc<dyn Engine> = Arc::new(CommandEngine::new(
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

    let adapter = FakeAdapter::connect(&layout.socket_path(), "chat");
    let addr = Address::try_new("chat:wake-room").expect("addr");
    let res = send_ctl(
        &layout.socket_path(),
        CtlOp::Wake {
            delay_secs: 1,
            addr: addr.clone(),
            prompt: "check build".into(),
        },
    )
    .expect("wake");
    assert!(res.ok);

    let sent = adapter.wait_sent(1, Duration::from_secs(5));
    assert_eq!(sent.len(), 1);
    assert_eq!(sent[0].0, addr);
    assert!(sent[0].1.contains("addr=chat:wake-room"));
    assert!(sent[0].1.contains("Wake-up: check build"));

    // Verify CtlOp::Reload triggers KernelExit::Reload.
    let reload = send_ctl(&layout.socket_path(), CtlOp::Reload).expect("reload");
    assert!(reload.ok);
    assert_eq!(k.join().expect("join").expect("ok"), KernelExit::Reload);
    let _ = fs::remove_dir_all(layout.root());
}

#[test]
fn cli_engine_executes_unrestricted_fake_cli_and_resumes_conversation() {
    use std::os::unix::fs::PermissionsExt;

    let layout = temp_layout("cli-preset");
    let argv_log = layout.root().join("argv.log");
    let fake_cli = layout.root().join("fake-agy.sh");
    fs::write(
        &fake_cli,
        format!(
            "#!/bin/sh\nprintf '%s ' \"$@\" | tr '\\n' ' ' >> {:?}\nprintf '\\n' >> {:?}\nprintf '{{\"status\":\"SUCCESS\",\"response\":\"cli-ok\",\"conversation_id\":\"agy-conv-7\"}}\\n'\n",
            argv_log, argv_log
        ),
    )
    .expect("write fake cli");
    fs::set_permissions(&fake_cli, fs::Permissions::from_mode(0o700)).expect("chmod");

    let engine: Arc<dyn Engine> = Arc::new(CliEngine::new(
        CliKind::Agy,
        fake_cli.display().to_string(),
        Slot {
            model: "gemini-3.8-flash-high".into(),
            effort: String::new(),
            service_tier: String::new(),
        },
        Duration::from_secs(5),
    ));

    let stop = Arc::new(AtomicBool::new(false));
    let k = {
        let layout = layout.clone();
        let stop = Arc::clone(&stop);
        thread::spawn(move || run_kernel(layout, engine, stop))
    };
    wait_ready(&layout);

    let adapter = FakeAdapter::connect(&layout.socket_path(), "chat");
    let addr = Address::try_new("chat:agy-thread").expect("addr");
    for i in 0..2 {
        adapter.send_event(Event {
            id: format!("agy-{i}"),
            addr: addr.clone(),
            kind: EventKind::Message,
            sender: "derek".into(),
            text: format!("turn {i}"),
            ts_ms: now_ms() + i as u64,
            from_bot: false,
            ambient: false,
            addressed_to_other: false,
        });
    }

    let sent = adapter.wait_sent(2, Duration::from_secs(5));
    assert_eq!(sent.len(), 2);
    assert_eq!(sent[0].1, "cli-ok");

    let logged = fs::read_to_string(&argv_log).expect("read argv log");
    let lines: Vec<&str> = logged.lines().collect();
    assert_eq!(lines.len(), 2);
    assert!(lines[0].contains("--dangerously-skip-permissions"));
    assert!(!lines[0].contains("--sandbox"));
    assert!(!lines[0].contains("--conversation"));
    assert!(lines[1].contains("--conversation agy-conv-7"));

    stop.store(true, Ordering::Relaxed);
    assert_eq!(k.join().expect("join").expect("ok"), KernelExit::Shutdown);
    let _ = fs::remove_dir_all(layout.root());
}
