//! Dispatcher checks use mock turns and localhost Slack responses only.

use super::*;
use crate::engine::MockEngine;
use crate::lease::LeaseConfig;
use crate::state::Config;
use crate::transport::{MockTransport, SlackApi, SocketLiveness};
use serde_json::json;
use std::path::PathBuf;
use std::sync::atomic::AtomicUsize;
use std::sync::mpsc;

#[path = "../tests/support/http.rs"]
mod http;

struct Daemon {
    root: PathBuf,
    events: mpsc::Sender<DaemonEvent>,
    stop: Arc<AtomicBool>,
    done: mpsc::Receiver<Result<(), String>>,
    transport: MockTransport,
}

impl Daemon {
    fn start(liveness: Option<Arc<SocketLiveness>>, lease: Option<Lease>) -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let root = std::env::temp_dir().join(format!(
            "rs-daemon-lease-{}-{}", std::process::id(), NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let mut config = Config::from_env(root.clone());
        config.front_engine = "mock".into();
        config.bridge_channel_id = None;
        let transport = MockTransport::default();
        let app = App::new(config, MockEngine { reply: "probe handled".into() }, transport.clone())
            .expect("fixture app");
        let (events, rx) = mpsc::channel();
        let (done_tx, done) = mpsc::channel();
        let stop = Arc::new(AtomicBool::new(false));
        let worker_stop = Arc::clone(&stop);
        std::thread::spawn(move || {
            let result = run_with_lease(app, rx, worker_stop, liveness, lease);
            let _ = done_tx.send(result);
        });
        Self { root, events, stop, done, transport }
    }

    fn ticks(&self, count: usize) {
        for _ in 0..count {
            self.events.send(DaemonEvent::HeartbeatTick).expect("tick");
        }
    }

    // A reply proves that all preceding ticks reached the dispatcher and that
    // lease HTTP has not blocked a conversation worker.
    fn probe(&self) {
        let before = self.transport.posted().len();
        self.events.send(DaemonEvent::Inbound(InboundMessage {
            key: "dm:DLEASETEST".into(),
            channel: "DLEASETEST".into(),
            reply_thread_ts: None,
            thread_root: "1.0".into(),
            message_ts: None,
            user: "UTEST".into(),
            user_name: None,
            text: "probe".into(),
            is_mention: false,
            is_bridge: false,
            is_dm: true,
            is_addressed_to_other: false,
        })).expect("probe event");
        wait_until(|| self.transport.posted().len() > before);
    }
}

impl Drop for Daemon {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        self.done.recv_timeout(Duration::from_secs(5)).expect("daemon stopped").expect("daemon result");
        let _ = std::fs::remove_dir_all(&self.root);
    }
}

fn wait_until(ready: impl Fn() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(5);
    while !ready() && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(5));
    }
    assert!(ready(), "expected daemon result before deadline");
}

fn lease(base: String) -> Lease {
    Lease::new(
        SlackApi::with_base_url("test-token".into(), base),
        LeaseConfig::new("CALARM".into(), 15).expect("lease configuration"),
        "Picard".into(),
    )
}

#[test]
fn lease_arms_at_boot_renews_every_fifth_tick_and_pauses_for_a_stale_socket() {
    let responses = [
        json!({"ok":true,"scheduled_messages":[]}),
        json!({"ok":true,"scheduled_message_id":"first"}),
        json!({"ok":true,"scheduled_message_id":"second"}),
        json!({"ok":true}),
    ].into_iter().map(|body| (200, String::new(), body.to_string())).collect();
    let (base, captured) = http::fake_http::<4096>(responses);
    let liveness = Arc::new(SocketLiveness::new());
    let daemon = Daemon::start(Some(Arc::clone(&liveness)), Some(lease(base)));
    wait_until(|| captured.lock().expect("requests").len() == 2);
    daemon.probe();
    daemon.ticks(4);
    daemon.probe();
    assert_eq!(captured.lock().expect("requests").len(), 2);
    daemon.ticks(1);
    wait_until(|| captured.lock().expect("requests").len() == 4);

    liveness.note_io_at(Instant::now() - SOCKET_WATCHDOG_THRESHOLD - Duration::from_secs(1));
    daemon.ticks(5);
    daemon.probe();
    assert!(liveness.reconnect_requested(), "the watchdog still requests reconnect");
    drop(daemon);
    let requests = captured.lock().expect("requests");
    assert_eq!(requests.len(), 4, "stale sockets and shutdown must leave the alarm armed");
    assert_eq!(requests[0].request_line, "POST /chat.scheduledMessages.list HTTP/1.1");
    assert_eq!(requests[2].request_line, "POST /chat.scheduleMessage HTTP/1.1");
    assert!(requests.iter().all(|request| request.headers.contains("Bearer test-token")));
    assert_eq!(serde_json::from_str::<serde_json::Value>(&requests[3].body).expect("delete body")["scheduled_message_id"], "first");
}

#[test]
fn no_alarm_is_armed_without_socket_liveness_or_when_the_socket_is_already_stale() {
    for liveness in [None, Some(Arc::new(SocketLiveness::new()))] {
        if let Some(liveness) = &liveness {
            liveness.note_io_at(Instant::now() - SOCKET_WATCHDOG_THRESHOLD - Duration::from_secs(1));
        }
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("local listener");
        listener.set_nonblocking(true).expect("nonblocking listener");
        let base = format!("http://{}", listener.local_addr().expect("local address"));
        let daemon = Daemon::start(liveness, Some(lease(base)));
        daemon.ticks(10);
        daemon.probe();
        drop(daemon);
        assert_eq!(listener.accept().expect_err("no Slack requests").kind(), std::io::ErrorKind::WouldBlock);
    }
}

#[test]
fn blocked_lease_http_does_not_block_user_turns_or_start_overlapping_renewals() {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("local listener");
    listener.set_nonblocking(true).expect("nonblocking listener");
    let base = format!("http://{}", listener.local_addr().expect("local address"));
    let daemon = Daemon::start(Some(Arc::new(SocketLiveness::new())), Some(lease(base)));
    let deadline = Instant::now() + Duration::from_secs(5);
    let held = loop {
        match listener.accept() {
            Ok((stream, _)) => break stream,
            Err(error) if error.kind() == std::io::ErrorKind::WouldBlock && Instant::now() < deadline => {
                std::thread::sleep(Duration::from_millis(5));
            }
            Err(error) => panic!("expected boot list request: {error}"),
        }
    };
    // Keep the first HTTP response pending while two renewal cycles pass.
    daemon.ticks(10);
    daemon.probe();
    assert_eq!(listener.accept().expect_err("one active lease request").kind(), std::io::ErrorKind::WouldBlock);
    drop(daemon);
    drop(held);
}
