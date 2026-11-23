//! Self-set wake-ups through the App and daemon, using local fakes only.

use rust_supervisor_prototype::app::{App, HandleOutcome};
use rust_supervisor_prototype::daemon::{self, DaemonEvent};
use rust_supervisor_prototype::engine::{Engine, Turn, TurnSlot};
use rust_supervisor_prototype::state::{now_ms, write_json_atomic, Config};
use rust_supervisor_prototype::timers::Timer;
use rust_supervisor_prototype::tmux::Tmux;
use rust_supervisor_prototype::tools::ToolCall;
use rust_supervisor_prototype::transport::{InboundMessage, MockTransport, Outgoing};
use serde_json::{json, Value};
use std::collections::VecDeque;
use std::fs;
use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{mpsc, Arc, Condvar, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

struct Fixture(PathBuf);

impl Fixture {
    fn new() -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let root = std::env::temp_dir().join(format!(
            "rs-wakeups-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir(&root).expect("unique fixture directory");
        fs::write(root.join("identity.md"), "Wake-up test agent.").expect("fixture identity");
        Self(root)
    }

    fn config(&self) -> Config {
        let mut config = Config::from_env(self.0.clone());
        config.front_engine = "mock".into();
        config.front_model = "front-test".into();
        config.heartbeat_model = "heartbeat-test".into();
        config.session_prefix = "wake-test".into();
        config.bridge_channel_id = Some("CBRIDGE".into());
        config
    }

    fn timers(&self) -> Vec<Timer> {
        serde_json::from_slice(&fs::read(self.0.join("state/timers.json")).expect("timer file"))
            .expect("valid timer file")
    }

    fn seed(&self, timers: &[Timer]) {
        self.config().ensure_dirs().expect("state directories");
        write_json_atomic(&self.0.join("state/timers.json"), &timers).expect("seed timers");
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn timer(id: &str, key: &str, fire_at: u64) -> Timer {
    Timer {
        id: id.into(),
        fire_at_unix_secs: fire_at,
        prompt: format!("check {id}"),
        conversation_key: key.into(),
        created_at_unix_secs: 0,
    }
}

#[derive(Debug)]
struct Call {
    prompt: String,
    conversation_id: Option<String>,
    slot: TurnSlot,
    workdir: PathBuf,
    timers_on_entry: Option<Value>,
}

#[derive(Default)]
struct Control {
    released: Mutex<bool>,
    release: Condvar,
    active: AtomicUsize,
    max_active: AtomicUsize,
}

impl Control {
    fn release(&self) {
        *self.released.lock().expect("release flag") = true;
        self.release.notify_all();
    }
}

struct RecordingEngine {
    root: PathBuf,
    replies: Mutex<VecDeque<String>>,
    calls: mpsc::Sender<Call>,
    control: Arc<Control>,
}

impl Engine for RecordingEngine {
    fn turn(&self, prompt: &str, cid: Option<&str>) -> Result<Turn, String> {
        self.turn_in(prompt, cid, TurnSlot::Conversation, Path::new("unused"))
    }

    fn turn_in(
        &self,
        prompt: &str,
        cid: Option<&str>,
        slot: TurnSlot,
        workdir: &Path,
    ) -> Result<Turn, String> {
        let same_key = workdir.file_name().is_some_and(|name| name == "dm_DTEST");
        if same_key {
            let active = self.control.active.fetch_add(1, Ordering::SeqCst) + 1;
            self.control.max_active.fetch_max(active, Ordering::SeqCst);
        }
        let timers_on_entry = fs::read(self.root.join("state/timers.json"))
            .ok()
            .and_then(|bytes| serde_json::from_slice(&bytes).ok());
        self.calls
            .send(Call {
                prompt: prompt.into(),
                conversation_id: cid.map(str::to_string),
                slot,
                workdir: workdir.to_path_buf(),
                timers_on_entry,
            })
            .map_err(|error| error.to_string())?;
        if prompt.contains("hold-first") {
            let (released, timeout) = self
                .control
                .release
                .wait_timeout_while(
                    self.control.released.lock().expect("release flag"),
                    Duration::from_secs(5),
                    |released| !*released,
                )
                .expect("wait for release");
            if timeout.timed_out() && !*released {
                return Err("test did not release the held turn".into());
            }
        }
        let response = self.replies.lock().expect("scripted replies").pop_front()
            .unwrap_or_else(|| "turn completed".into());
        if same_key {
            self.control.active.fetch_sub(1, Ordering::SeqCst);
        }
        Ok(Turn {
            response,
            conversation_id: Some(cid.unwrap_or("created-conversation").into()),
            served_model: None,
        })
    }
}

type TestApp = (
    App<RecordingEngine, MockTransport>,
    mpsc::Receiver<Call>,
    Arc<Control>,
    MockTransport,
);

fn build_app(root: &Fixture, replies: Vec<String>) -> TestApp {
    let (tx, rx) = mpsc::channel();
    let control = Arc::new(Control::default());
    let engine = RecordingEngine {
        root: root.0.clone(),
        replies: Mutex::new(replies.into()),
        calls: tx,
        control: Arc::clone(&control),
    };
    let transport = MockTransport::default();
    let mut app = App::new(root.config(), engine, transport.clone()).expect("fixture app");
    app.tmux = Tmux::with_bin("wake-test", "/usr/bin/false");
    app.engine_retry_delay = Duration::ZERO;
    (app, rx, control, transport)
}

fn timer_call(args: Value) -> String {
    format!("AGENT_TOOL_CALL {}", json!({"tool":"timer_set","args":args}))
}

fn next_call(calls: &mpsc::Receiver<Call>) -> Call {
    calls.recv_timeout(Duration::from_secs(5)).expect("expected engine call")
}

fn wait_until(ready: impl Fn() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(5);
    while !ready() && Instant::now() < deadline {
        thread::sleep(Duration::from_millis(5));
    }
    assert!(ready(), "expected daemon result before deadline");
}

fn assert_destination(post: &Outgoing, channel: &str, thread_ts: Option<&str>) {
    match post {
        Outgoing::Message { channel: actual_channel, thread_ts: actual_thread, .. } => {
            assert_eq!(actual_channel, channel);
            assert_eq!(actual_thread.as_deref(), thread_ts);
        }
        other => panic!("expected a message, got {other:?}"),
    }
}

fn assert_silent_wake_up(reply: &str) {
    for key in ["dm:DTEST", "CTEST:123.456", "wakeup-local"] {
        let root = Fixture::new();
        let (app, calls, _, transport) = build_app(&root, vec![reply.into()]);
        assert_eq!(
            app.handle_wake_up(key, "Check for anything needing attention."),
            Ok(HandleOutcome::Silence),
            "key={key}, reply={reply:?}",
        );
        assert!(transport.posted().is_empty(), "silent wake-up posted: {reply:?}");
        let call = next_call(&calls);
        assert!(call.prompt.contains("Wake-up: Check for anything needing attention."));
        assert!(calls.try_recv().is_err(), "silent wake-up retried: {reply:?}");
        assert_eq!(app.conversations().get(key).map(String::as_str), Some("created-conversation"));
        let saved: Value = serde_json::from_slice(
            &fs::read(root.0.join("state/conversations.json")).expect("persisted conversations"),
        ).expect("valid conversations");
        assert_eq!(saved[key], "created-conversation");
    }
}

#[test]
fn empty_wake_up_is_silent_without_retry() {
    for reply in ["", " \t\r\n\u{a0}", "<think>Nothing needs attention.</think>"] {
        assert_silent_wake_up(reply);
    }
}

#[test]
fn invisible_wake_up_is_silent_without_retry() {
    for reply in [
        "\u{200b}", "\u{200c}", "\u{200d}", "\u{feff}",
        "\u{ad}", "\u{34f}", "\u{61c}", "\u{2060}", "\u{fe0f}", "\u{115f}", "\u{e0100}",
        "\0\u{7f}\u{9f}",
        " \t\u{200b}\u{200c}\u{200d}\u{feff}\u{200e}\u{202a}\u{2069}\n",
        "<think>Nothing needs attention.</think>\u{200b}",
    ] {
        assert_silent_wake_up(reply);
    }
}

#[test]
fn wake_up_with_visible_message_still_posts() {
    for reply in [
        "The bridge needs your attention.", "Café status: ready ☕", "👩\u{200d}💻",
        "\u{200b}Cafe\u{301} is ready.\u{200b}",
        "\u{600}", "\u{301}",
    ] {
        let root = Fixture::new();
        let (app, calls, _, transport) = build_app(&root, vec![reply.into()]);
        assert_eq!(app.handle_wake_up("dm:DTEST", "Check the bridge."), Ok(HandleOutcome::Posted));
        let posted = transport.posted();
        assert_eq!(posted.len(), 1);
        assert_destination(&posted[0], "DTEST", None);
        assert!(matches!(&posted[0], Outgoing::Message { text, .. } if text == reply));
        next_call(&calls);
        assert!(calls.try_recv().is_err(), "visible wake-up retried: {reply:?}");
    }
}

#[test]
fn empty_human_dm_retries_then_posts_reply_or_filler() {
    for (first, second, expected) in [
        ("", "", "(no response)"),
        (" \t\n", " \t\n", "(no response)"),
        ("", "<think>Still thinking.</think>", "Acknowledged. I will attend to it."),
        ("", "Here is the answer.", "Here is the answer."),
        ("\u{200b}", "Here is the answer.", "Here is the answer."),
        ("\u{200b}", "\u{200b}", "(no response)"),
    ] {
        let root = Fixture::new();
        let (app, calls, _, transport) = build_app(&root, vec![first.into(), second.into()]);
        assert_eq!(
            app.handle_inbound(&inbound("dm:DTEST", "DTEST", "Please answer.")),
            Ok(HandleOutcome::Posted),
        );
        next_call(&calls);
        let retry = next_call(&calls);
        assert!(retry.prompt.starts_with(
            "[System note: your previous reply was empty. Answer the user now, in plain text, with what they asked for.]"));
        assert_eq!(retry.conversation_id.as_deref(), Some("created-conversation"));
        assert!(calls.try_recv().is_err(), "human DM retried more than once");
        let posted = transport.posted();
        assert_eq!(posted.len(), 1);
        assert_destination(&posted[0], "DTEST", None);
        assert!(matches!(&posted[0], Outgoing::Message { text, .. } if text == expected), "{posted:?}");
    }
}

#[test]
fn tool_persists_origin_and_wake_up_resumes_its_conversation() {
    for (key, channel, thread_ts) in [
        ("dm:DTEST", "DTEST", None),
        ("CTEST:123.456", "CTEST", Some("123.456")),
        ("CBRIDGE:456.789", "CBRIDGE", Some("456.789")),
    ] {
        let root = Fixture::new();
        let prompt = "Check the café progress ☕";
        let (app, calls, _, transport) = build_app(&root, vec![
            timer_call(json!({"delay_minutes":1.5,"prompt":prompt})),
            "Timer set.".into(),
            "Wake-up completed.".into(),
        ]);
        let started = now_ms() / 1000;
        app.handle_user_message(key, channel, thread_ts, "Set a wake-up.").expect("user turn");
        let timers = root.timers();
        assert_eq!(timers.len(), 1);
        let timer = &timers[0];
        assert_eq!(timer.conversation_key, key);
        assert_eq!(timer.prompt, prompt);
        assert!(!timer.id.is_empty());
        assert!(timer.created_at_unix_secs >= started);
        assert_eq!(timer.fire_at_unix_secs - timer.created_at_unix_secs, 90);
        assert!(app.take_due_timers(timer.fire_at_unix_secs - 1).expect("not due").is_empty());
        let due = app.take_due_timers(timer.fire_at_unix_secs).expect("due timer");
        assert_eq!(due, timers);
        assert!(root.timers().is_empty(), "removal is durable before delivery");
        assert_eq!(app.handle_wake_up(&due[0].conversation_key, &due[0].prompt).expect("wake-up"), HandleOutcome::Posted);
        let first = next_call(&calls);
        let result = next_call(&calls);
        let wake = next_call(&calls);
        assert!(first.conversation_id.is_none());
        assert!(result.prompt.contains("[Tool result: timer_set]"));
        assert!(result.prompt.contains(&timer.id));
        assert!(wake.prompt.starts_with(&format!("Wake-up: {prompt}")));
        assert_eq!(wake.conversation_id.as_deref(), Some("created-conversation"));
        assert_eq!(wake.slot, TurnSlot::Conversation);
        assert_eq!(first.workdir, wake.workdir);
        assert_eq!(wake.timers_on_entry, Some(json!([])));
        assert_eq!(transport.posted().len(), 2);
        for post in transport.posted() {
            assert_destination(&post, channel, thread_ts);
        }
    }
}

#[test]
fn invalid_tool_arguments_return_errors_to_the_model_without_setting_timers() {
    let root = Fixture::new();
    let bad_args = [
        json!({"delay_minutes":"2","prompt":"check"}),
        json!({"delay_minutes":0,"prompt":"check"}),
        json!({"delay_minutes":10081,"prompt":"check"}),
        json!({"delay_minutes":1,"prompt":"  "}),
        json!({"delay_minutes":1,"prompt":"界".repeat(2001)}),
        json!({"delay_minutes":1,"prompt":false}),
    ];
    let mut replies: Vec<String> = bad_args.into_iter().map(timer_call).collect();
    replies.push("No timers were set.".into());
    let (app, calls, _, transport) = build_app(&root, replies);
    app.handle_user_message("dm:DTEST", "DTEST", None, "Exercise invalid calls.")
        .expect("invalid tools do not crash the turn");
    next_call(&calls);
    for _ in 0..6 {
        let result = next_call(&calls);
        assert!(result.prompt.contains("[Tool result: timer_set]"));
        assert!(result.prompt.contains("\"error\""), "missing model error: {}", result.prompt);
    }
    assert!(!root.0.join("state/timers.json").exists());
    assert_eq!(transport.posted().len(), 1);
    let no_context = app.execute_tool(&ToolCall {
        tool: "timer_set".into(),
        args: json!({"delay_minutes":1,"prompt":"check"}),
        prose: String::new(),
        trailing_prose: String::new(),
    }, None, Some("DTEST"));
    assert!(no_context["error"].as_str().is_some_and(|error| error.contains("conversation")));
}

#[test]
fn wake_up_can_set_its_next_one_shot_timer() {
    let root = Fixture::new();
    root.seed(&[timer("first", "dm:DTEST", 60)]);
    let (app, calls, _, _) = build_app(&root, vec![
        timer_call(json!({"delay_minutes":120,"prompt":"Check again"})),
        "Will check again in two hours.".into(),
    ]);
    app.conversations().insert("dm:DTEST".into(), "existing-conversation".into());
    let due = app.take_due_timers(now_ms() / 1000).expect("first timer due");
    app.handle_wake_up(&due[0].conversation_key, &due[0].prompt).expect("rearm turn");
    let wake = next_call(&calls);
    assert_eq!(wake.timers_on_entry, Some(json!([])));
    let pending = root.timers();
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].conversation_key, "dm:DTEST");
    assert_eq!(pending[0].prompt, "Check again");
    assert_ne!(pending[0].id, "first");
    assert_eq!(pending[0].fire_at_unix_secs - pending[0].created_at_unix_secs, 7200);
    assert!(app.take_due_timers(now_ms() / 1000).expect("not due again").is_empty());
}

#[test]
fn malformed_timer_file_blocks_boot_and_later_dispatch_without_overwriting_it() {
    let root = Fixture::new();
    let (app, calls, _, _) = build_app(&root, Vec::new());
    let path = root.0.join("state/timers.json");
    fs::write(&path, "[broken").expect("malformed timer file");
    assert!(app.take_due_timers(now_ms() / 1000).is_err());
    assert!(calls.try_recv().is_err());
    let config = app.config_snapshot();
    assert!(App::new(config, app.engine, MockTransport::default()).is_err());
    assert_eq!(fs::read_to_string(path).expect("original file"), "[broken");
}

struct RunningDaemon {
    tx: mpsc::Sender<DaemonEvent>,
    stop: Arc<AtomicBool>,
    control: Arc<Control>,
    thread: Option<JoinHandle<Result<(), String>>>,
}

impl RunningDaemon {
    fn start(app: App<RecordingEngine, MockTransport>, control: Arc<Control>) -> Self {
        let (tx, rx) = mpsc::channel();
        let stop = Arc::new(AtomicBool::new(false));
        let run_stop = Arc::clone(&stop);
        let thread = thread::spawn(move || daemon::run(app, rx, run_stop));
        Self { tx, stop, control, thread: Some(thread) }
    }

    fn send(&self, event: DaemonEvent) {
        self.tx.send(event).expect("enqueue daemon event");
    }
}

impl Drop for RunningDaemon {
    fn drop(&mut self) {
        self.control.release();
        self.stop.store(true, Ordering::Relaxed);
        if let Some(thread) = self.thread.take() {
            thread.join().expect("daemon thread").expect("daemon result");
        }
    }
}

fn inbound(key: &str, channel: &str, text: &str) -> InboundMessage {
    InboundMessage {
        key: key.into(),
        channel: channel.into(),
        reply_thread_ts: None,
        thread_root: "1.0".into(),
        message_ts: None,
        user: "UTEST".into(),
        user_name: None,
        text: text.into(),
        is_mention: false,
        is_bridge: false,
        is_dm: true,
        is_addressed_to_other: false,
    }
}

#[test]
fn heartbeat_fires_due_timers_once_and_keeps_future_timers_across_restart() {
    let root = Fixture::new();
    let future = timer("future", "dm:DFUTURE", now_ms() / 1000 + 3600);
    root.seed(&[
        timer("dm", "dm:DTEST", 60),
        timer("thread", "CTEST:123.456", 60),
        future.clone(),
    ]);
    write_json_atomic(&root.0.join("state/conversations.json"), &json!({
        "dm:DTEST":"persisted-dm", "CTEST:123.456":"persisted-thread"
    })).expect("persist prior conversations");
    let (app, calls, control, transport) = build_app(&root, Vec::new());
    let daemon = RunningDaemon::start(app, control);
    daemon.send(DaemonEvent::HeartbeatTick);
    let mut fired = vec![next_call(&calls), next_call(&calls)];
    fired.sort_by(|left, right| left.prompt.cmp(&right.prompt));
    for call in &fired {
        assert!(call.prompt.starts_with("Wake-up: check "));
        assert_eq!(call.slot, TurnSlot::Conversation);
        assert_eq!(call.timers_on_entry, Some(json!([future.clone()])));
    }
    assert_eq!(fired[0].conversation_id.as_deref(), Some("persisted-dm"));
    assert_eq!(fired[1].conversation_id.as_deref(), Some("persisted-thread"));
    wait_until(|| transport.posted().len() == 2);
    assert_eq!(root.timers(), std::slice::from_ref(&future));
    daemon.send(DaemonEvent::HeartbeatTick);
    daemon.send(DaemonEvent::Inbound(inbound("dm:DTEST", "DTEST", "barrier inbound")));
    assert!(next_call(&calls).prompt.contains("barrier inbound"));
    wait_until(|| transport.posted().len() == 3);
    drop(daemon);
    assert!(calls.try_recv().is_err(), "fired timers must not repeat");

    let (app, calls, control, transport) = build_app(&root, Vec::new());
    let daemon = RunningDaemon::start(app, control);
    daemon.send(DaemonEvent::HeartbeatTick);
    daemon.send(DaemonEvent::Inbound(inbound("dm:DTEST", "DTEST", "restart barrier")));
    assert!(next_call(&calls).prompt.contains("restart barrier"));
    wait_until(|| transport.posted().len() == 1);
    drop(daemon);
    assert!(calls.try_recv().is_err(), "restart must not refire removed timers");
    assert_eq!(root.timers(), [future]);
}

#[test]
fn wake_ups_queue_behind_their_conversation_while_other_conversations_proceed() {
    let root = Fixture::new();
    root.seed(&[timer("first", "dm:DTEST", 60), timer("second", "dm:DTEST", 60)]);
    let (app, calls, control, transport) = build_app(&root, Vec::new());
    let daemon = RunningDaemon::start(app, Arc::clone(&control));
    daemon.send(DaemonEvent::Inbound(inbound("dm:DTEST", "DTEST", "hold-first")));
    assert!(next_call(&calls).prompt.contains("hold-first"));
    daemon.send(DaemonEvent::HeartbeatTick);
    daemon.send(DaemonEvent::Inbound(inbound("dm:DOTHER", "DOTHER", "unrelated inbound")));
    let unrelated = next_call(&calls);
    assert!(unrelated.prompt.contains("unrelated inbound"), "queued wake-up bypassed the held turn");
    assert_eq!(control.active.load(Ordering::SeqCst), 1);
    assert_eq!(unrelated.timers_on_entry, Some(json!([])), "queued timers are already durably removed");
    control.release();
    assert!(next_call(&calls).prompt.starts_with("Wake-up: check first"));
    assert!(next_call(&calls).prompt.starts_with("Wake-up: check second"));
    wait_until(|| transport.posted().len() == 4);
    drop(daemon);
    assert_eq!(control.max_active.load(Ordering::SeqCst), 1, "same-key turns overlapped");
    assert!(calls.try_recv().is_err());
}

struct ChildGuard(Child);

impl Drop for ChildGuard {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[test]
fn retired_environment_variables_cannot_arm_a_schedule_in_mock_daemon() {
    let root = Fixture::new();
    let mut child = ChildGuard(Command::new(env!("CARGO_BIN_EXE_rust-supervisor-prototype"))
        .args(["--daemon", "--mock"])
        .env_clear()
        .env("AGENT_ROOT", &root.0)
        .env("AGENT_ENGINE", "mock")
        .env("SECONDARY_CRON_INTERVAL_MINUTES", "0.0001")
        .env("SECONDARY_CRON_PROMPT", "This retired schedule must never run")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn().expect("local mock daemon"));
    let stderr = child.0.stderr.take().expect("daemon log");
    let (tx, rx) = mpsc::channel();
    let reader = thread::spawn(move || {
        for line in BufReader::new(stderr).lines() {
            if tx.send(line.expect("daemon log line")).is_err() { break; }
        }
    });
    let deadline = Instant::now() + Duration::from_secs(5);
    let mut log = Vec::new();
    loop {
        let line = rx.recv_timeout(deadline.saturating_duration_since(Instant::now()))
            .expect("mock daemon starts");
        let running = line.contains("daemon: service loop running");
        log.push(line);
        if running { break; }
    }
    thread::sleep(Duration::from_millis(250));
    drop(child);
    reader.join().expect("log reader");
    log.extend(rx.try_iter());
    assert!(!log.iter().any(|line| line.contains("secondary cron")), "retired schedule armed: {log:?}");
    assert!(!root.0.join("state/conversations.json").exists(), "old env vars started a turn");
    assert!(!root.0.join("state/timers.json").exists(), "old env vars created a timer");
}
