//! Secondary-cron wiring and queue regression tests, using local fakes only.

use rust_supervisor_prototype::app::App;
use rust_supervisor_prototype::daemon::{self, DaemonEvent, SECONDARY_CRON_KEY};
use rust_supervisor_prototype::engine::{Engine, Turn, TurnSlot};
use rust_supervisor_prototype::secondary_cron::SecondaryCronConfig;
use rust_supervisor_prototype::state::Config;
use rust_supervisor_prototype::tmux::Tmux;
use rust_supervisor_prototype::transport::{InboundMessage, MockTransport, Outgoing};
use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{mpsc, Arc, Condvar, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

const PROMPT: &str = "the boot-configured secondary instruction";

fn prompt_without_directory(prompt: &str) -> &str {
    let (instruction, directory) = prompt
        .split_once("\n\n[Known Slack conversations]\n")
        .expect("daemon turns receive the current conversation directory");
    assert!(directory.starts_with("conversation_read args: "));
    assert!(directory.contains("\nconversation_post args: "));
    instruction
}

struct Fixture(PathBuf);

impl Fixture {
    fn new() -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let path = std::env::temp_dir().join(format!(
            "rs-secondary-daemon-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir(&path).expect("unique fixture directory");
        Self(path)
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[derive(Debug)]
struct Call {
    prompt: String,
    conversation_id: Option<String>,
    slot: TurnSlot,
    workdir: PathBuf,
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
        let same_key = workdir
            .file_name()
            .is_some_and(|name| name == SECONDARY_CRON_KEY);
        if same_key {
            let active = self.control.active.fetch_add(1, Ordering::SeqCst) + 1;
            self.control.max_active.fetch_max(active, Ordering::SeqCst);
        }
        self.calls
            .send(Call {
                prompt: prompt.to_string(),
                conversation_id: cid.map(str::to_string),
                slot,
                workdir: workdir.to_path_buf(),
            })
            .map_err(|e| e.to_string())?;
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
                return Err("test did not release the held turn".to_string());
            }
        }
        if same_key {
            self.control.active.fetch_sub(1, Ordering::SeqCst);
        }
        Ok(Turn {
            response: if slot == TurnSlot::Heartbeat {
                "NO_UPDATE"
            } else {
                "turn completed"
            }
            .to_string(),
            conversation_id: Some(cid.unwrap_or("created-conversation").to_string()),
            served_model: None,
        })
    }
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
        Self {
            tx,
            stop,
            control,
            thread: Some(thread),
        }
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
            thread
                .join()
                .expect("daemon thread")
                .expect("daemon result");
        }
    }
}

type TestApp = (
    App<RecordingEngine, MockTransport>,
    mpsc::Receiver<Call>,
    Arc<Control>,
    MockTransport,
);

fn app(root: &Path, enabled: bool, bridge: Option<&str>) -> TestApp {
    let mut config = Config::from_env(root.to_path_buf());
    config.front_engine = "mock".to_string();
    config.front_model = "front-test".to_string();
    config.heartbeat_model = "heartbeat-test".to_string();
    config.session_prefix = "cron-test".to_string();
    config.bridge_channel_id = bridge.map(str::to_string);
    config.secondary_cron = enabled.then(|| SecondaryCronConfig {
        interval: Duration::from_secs(60),
        prompt: PROMPT.to_string(),
    });
    let (tx, rx) = mpsc::channel();
    let control = Arc::new(Control::default());
    let engine = RecordingEngine {
        calls: tx,
        control: Arc::clone(&control),
    };
    let transport = MockTransport::default();
    let mut app = App::new(config, engine, transport.clone()).expect("app");
    app.tmux = Tmux::with_bin("cron-test", "/usr/bin/false");
    app.engine_retry_delay = Duration::ZERO;
    (app, rx, control, transport)
}

fn inbound(key: &str, text: &str) -> InboundMessage {
    InboundMessage {
        key: key.to_string(),
        channel: "DTEST".to_string(),
        reply_thread_ts: None,
        thread_root: "1.0".to_string(),
        message_ts: None,
        user: "UTEST".to_string(),
        user_name: None,
        text: text.to_string(),
        is_mention: false,
        is_bridge: false,
        is_dm: true,
        is_addressed_to_other: false,
    }
}

fn next_call(calls: &mpsc::Receiver<Call>) -> Call {
    calls
        .recv_timeout(Duration::from_secs(5))
        .expect("expected engine call")
}

fn wait_until(ready: impl Fn() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(5);
    while !ready() && Instant::now() < deadline {
        thread::sleep(Duration::from_millis(5));
    }
    assert!(ready(), "expected daemon result before deadline");
}

#[test]
fn disabled_cron_ignores_ticks_without_affecting_inbound() {
    let root = Fixture::new();
    let (app, calls, control, transport) = app(&root.0, false, Some("CBRIDGE"));
    let daemon = RunningDaemon::start(app, control);
    daemon.send(DaemonEvent::SecondaryCronTick);
    daemon.send(DaemonEvent::Inbound(inbound(
        SECONDARY_CRON_KEY,
        "barrier inbound",
    )));
    let call = next_call(&calls);
    assert!(call.prompt.contains("barrier inbound"));
    wait_until(|| transport.posted().len() == 1);
    drop(daemon);
    assert!(calls.try_recv().is_err(), "disabled cron called the model");
}

#[test]
fn one_tick_uses_one_persistent_front_conversation_and_boot_prompt() {
    let root = Fixture::new();
    let (app, calls, control, transport) = app(&root.0, true, Some("CBRIDGE"));
    for key in [SECONDARY_CRON_KEY, "dm:OTHER", "CHANNEL:1.2"] {
        app.conversations()
            .insert(key.to_string(), format!("existing-{key}"));
    }
    let daemon = RunningDaemon::start(app, control);
    for tick in 1..=2 {
        daemon.send(DaemonEvent::SecondaryCronTick);
        let call = next_call(&calls);
        assert_eq!(
            prompt_without_directory(&call.prompt), PROMPT,
            "uses the boot-configured instruction verbatim without repeating identity"
        );
        assert!(call.prompt.contains("- CBRIDGE: \"bridge channel\""));
        assert_eq!(
            call.slot,
            TurnSlot::Conversation,
            "cron uses front, not heartbeat"
        );
        assert_eq!(
            call.conversation_id.as_deref(),
            Some("existing-secondary-cron")
        );
        assert_eq!(call.workdir, root.0.join("runtime/threads/secondary-cron"));
        wait_until(|| transport.posted().len() == tick);
    }
    drop(daemon);
    assert!(
        calls.try_recv().is_err(),
        "a tick must not fan out to stored conversations"
    );
    for post in transport.posted() {
        assert!(
            matches!(post, Outgoing::Message { channel, thread_ts: None, .. } if channel == "CBRIDGE")
        );
    }
    let saved: serde_json::Value = serde_json::from_slice(
        &std::fs::read(root.0.join("state/conversations.json")).expect("conversation state"),
    )
    .expect("valid conversation state");
    assert_eq!(saved[SECONDARY_CRON_KEY], "existing-secondary-cron");
    assert_eq!(saved["dm:OTHER"], "existing-dm:OTHER");
}

#[test]
fn no_bridge_still_runs_the_turn_and_saves_state_without_posting() {
    let root = Fixture::new();
    let (app, calls, control, transport) = app(&root.0, true, None);
    let daemon = RunningDaemon::start(app, control);
    daemon.send(DaemonEvent::SecondaryCronTick);
    let call = next_call(&calls);
    assert!(prompt_without_directory(&call.prompt).ends_with(PROMPT));
    assert!(call.prompt.ends_with("- (none)\n"), "no Slack destinations are known");
    assert_eq!(call.slot, TurnSlot::Conversation);
    wait_until(|| root.0.join("state/secondary-cron.json").exists());
    drop(daemon);
    assert!(
        transport.posted().is_empty(),
        "no channel means no Slack post"
    );
    assert!(root.0.join("state/conversations.json").exists());
}

#[test]
fn cron_queues_with_inbound_and_heartbeat_while_other_conversations_proceed() {
    let root = Fixture::new();
    let (mut app, calls, control, transport) = app(&root.0, true, Some("CBRIDGE"));
    let fake = root.0.join("fake-tmux");
    std::fs::write(
        &fake,
        r#"#!/bin/sh
case "$1" in
  has-session) exit 0 ;;
  capture-pane)
    count_file="$(dirname "$0")/captures"
    n=0
    [ ! -f "$count_file" ] || n=$(cat "$count_file")
    n=$((n + 1))
    printf '%s' "$n" > "$count_file"
    printf 'changed screen %s\nbody\nfooter1\nfooter2\nfooter3\n' "$n"
    ;;
  *) exit 1 ;;
esac
"#,
    )
    .expect("write fake tmux");
    use std::os::unix::fs::PermissionsExt;
    std::fs::set_permissions(&fake, std::fs::Permissions::from_mode(0o700))
        .expect("fake executable");
    app.tmux = Tmux::with_bin("cron-test", fake.to_str().expect("fake path"));
    app.supervise(
        SECONDARY_CRON_KEY,
        "CBRIDGE",
        vec!["cron-test-live".to_string()],
        "watch work",
    );
    let daemon = RunningDaemon::start(app, Arc::clone(&control));
    daemon.send(DaemonEvent::Inbound(inbound(
        SECONDARY_CRON_KEY,
        "hold-first",
    )));
    assert!(next_call(&calls).prompt.contains("hold-first"));
    daemon.send(DaemonEvent::HeartbeatTick);
    daemon.send(DaemonEvent::SecondaryCronTick);
    daemon.send(DaemonEvent::SecondaryCronTick);
    daemon.send(DaemonEvent::Inbound(inbound(
        "dm:unrelated",
        "unrelated inbound",
    )));
    let unrelated = next_call(&calls);
    assert!(
        unrelated.prompt.contains("unrelated inbound"),
        "same-key work bypassed the held turn: {unrelated:?}"
    );
    assert_eq!(
        control.active.load(Ordering::SeqCst),
        1,
        "original turn is still held"
    );
    control.release();
    let heartbeat = next_call(&calls);
    assert_eq!(heartbeat.slot, TurnSlot::Heartbeat);
    assert!(heartbeat.prompt.contains("[Heartbeat]"));
    for _ in 0..2 {
        let cron = next_call(&calls);
        assert_eq!(cron.slot, TurnSlot::Conversation);
        assert_eq!(prompt_without_directory(&cron.prompt), PROMPT);
        assert!(cron.prompt.contains("- CBRIDGE: \"bridge channel\""));
    }
    wait_until(|| transport.posted().len() == 4);
    drop(daemon);
    assert_eq!(
        control.max_active.load(Ordering::SeqCst),
        1,
        "same-key turns overlapped"
    );
    assert!(calls.try_recv().is_err(), "unexpected additional turn");
}

struct ChildGuard(Child);

impl Drop for ChildGuard {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[test]
fn mock_daemon_reads_boot_environment_and_arms_the_secondary_timer() {
    let root = Fixture::new();
    let mut child = ChildGuard(
        Command::new(env!("CARGO_BIN_EXE_rust-supervisor-prototype"))
            .args(["--daemon", "--mock"])
            .env_clear()
            .env("AGENT_ROOT", &root.0)
            .env("AGENT_ENGINE", "mock")
            .env("BRIDGE_CHANNEL_ID", "CBRIDGE")
            .env("SECONDARY_CRON_INTERVAL_MINUTES", "0.0005")
            .env("SECONDARY_CRON_PROMPT", PROMPT)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn local mock daemon"),
    );
    let stderr = child.0.stderr.take().expect("piped daemon log");
    let (tx, rx) = mpsc::channel();
    let reader = thread::spawn(move || {
        for line in BufReader::new(stderr).lines() {
            if tx.send(line.expect("daemon log line")).is_err() {
                break;
            }
        }
    });
    let deadline = Instant::now() + Duration::from_secs(5);
    let mut completed = false;
    while Instant::now() < deadline {
        let remaining = deadline.saturating_duration_since(Instant::now());
        let Ok(line) = rx.recv_timeout(remaining) else {
            break;
        };
        if line.contains("secondary cron key=secondary-cron outcome=") {
            completed = true;
            break;
        }
    }
    drop(child);
    reader.join().expect("log reader");
    assert!(
        completed,
        "boot-configured secondary cron did not complete a mock turn"
    );
    let saved: serde_json::Value = serde_json::from_slice(
        &std::fs::read(root.0.join("state/conversations.json")).expect("saved mock conversation"),
    )
    .expect("conversation JSON");
    assert!(saved.get(SECONDARY_CRON_KEY).is_some());
}
