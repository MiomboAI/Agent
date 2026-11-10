//! Secondary-cron turns use only scripted engines, local tmux fixtures and mock Slack.

use rust_supervisor_prototype::app::{App, HandleOutcome};
use rust_supervisor_prototype::engine::{Engine, Turn, TurnSlot};
use rust_supervisor_prototype::heartbeat::{Decision, HEARTBEAT_MS};
use rust_supervisor_prototype::state::{now_ms, Config};
use rust_supervisor_prototype::tmux::Tmux;
use rust_supervisor_prototype::transport::{MockTransport, Outgoing};
use std::collections::VecDeque;
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

const KEY: &str = "secondary-cron";
const CHANNEL: &str = "CBRIDGE";
const PROMPT: &str = "Check in with the crew and report progress.";

fn prompt_without_directory(prompt: &str) -> &str {
    let (instruction, directory) = prompt
        .split_once("\n\n[Known Slack conversations]\n")
        .expect("cron turns receive the current conversation directory");
    assert!(directory.starts_with("conversation_read args: "));
    assert!(directory.contains("\nconversation_post args: "));
    instruction
}

#[derive(Debug, Clone)]
struct EngineCall {
    prompt: String,
    conversation_id: Option<String>,
    slot: TurnSlot,
    workdir: PathBuf,
}

struct ScriptedEngine {
    replies: Mutex<VecDeque<String>>,
    calls: Arc<Mutex<Vec<EngineCall>>>,
}

impl Engine for ScriptedEngine {
    fn turn(&self, prompt: &str, conversation_id: Option<&str>) -> Result<Turn, String> {
        self.turn_in(
            prompt,
            conversation_id,
            TurnSlot::Conversation,
            Path::new("."),
        )
    }

    fn turn_in(
        &self,
        prompt: &str,
        conversation_id: Option<&str>,
        slot: TurnSlot,
        workdir: &Path,
    ) -> Result<Turn, String> {
        self.calls.lock().expect("calls lock").push(EngineCall {
            prompt: prompt.to_string(),
            conversation_id: conversation_id.map(str::to_string),
            slot,
            workdir: workdir.to_path_buf(),
        });
        let response = self
            .replies
            .lock()
            .expect("replies lock")
            .pop_front()
            .expect("unexpected extra engine turn");
        Ok(Turn {
            response,
            conversation_id: Some(conversation_id.unwrap_or("cron-conversation").to_string()),
            served_model: None,
        })
    }
}

const FAKE_TMUX: &str = r#"#!/bin/sh
d="$(dirname "$0")"
case "$1" in
  has-session) test -f "$d/$3.session" ;;
  capture-pane) cat "$d/$3.pane" ;;
  list-sessions) exit 0 ;;
  *) echo "unexpected fixture tmux call" >&2; exit 1 ;;
esac
"#;

type TestApp = App<ScriptedEngine, MockTransport>;

struct Fixture {
    root: PathBuf,
    app: TestApp,
    calls: Arc<Mutex<Vec<EngineCall>>>,
    transport: MockTransport,
}

impl Fixture {
    fn new(tag: &str, replies: &[&str]) -> Self {
        static SEQUENCE: AtomicUsize = AtomicUsize::new(0);
        let root = std::env::temp_dir().join(format!(
            "secondary-cron-{tag}-{}-{}",
            std::process::id(),
            SEQUENCE.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir(&root).expect("unique fixture root");
        fs::write(root.join("identity.md"), "cron-test-persona").expect("fixture identity");
        let tmux = root.join("fake-tmux");
        fs::write(&tmux, FAKE_TMUX).expect("fixture tmux script");
        fs::set_permissions(&tmux, fs::Permissions::from_mode(0o755)).expect("fixture executable");
        let (app, calls, transport) = Self::open(&root, replies);
        Self {
            root,
            app,
            calls,
            transport,
        }
    }

    fn open(
        root: &Path,
        replies: &[&str],
    ) -> (TestApp, Arc<Mutex<Vec<EngineCall>>>, MockTransport) {
        let calls = Arc::new(Mutex::new(Vec::new()));
        let engine = ScriptedEngine {
            replies: Mutex::new(replies.iter().map(|reply| reply.to_string()).collect()),
            calls: Arc::clone(&calls),
        };
        let transport = MockTransport::default();
        let mut config = Config::from_env(root.to_path_buf());
        config.front_engine = "mock".to_string();
        config.front_model = "front-model".to_string();
        config.heartbeat_model = "different-heartbeat-model".to_string();
        config.session_prefix = "agent".to_string();
        let mut app = App::new(config, engine, transport.clone()).expect("fixture app");
        app.tmux = Tmux::with_bin(
            "agent",
            root.join("fake-tmux").to_str().expect("fixture path"),
        );
        app.set_detected_override(Some(Vec::new()));
        app.engine_retry_delay = Duration::ZERO;
        (app, calls, transport)
    }

    fn session(&self, name: &str) {
        fs::write(self.root.join(format!("{name}.session")), "").expect("session marker");
        fs::write(
            self.root.join(format!("{name}.pane")),
            "work in progress\nunchanged details\nfooter 1\nfooter 2\nfooter 3",
        )
        .expect("session screen");
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.root);
    }
}

#[test]
fn cron_uses_front_slot_and_resumes_its_persisted_conversation() {
    let fixture = Fixture::new("resume", &["First report.", "Second report."]);
    for _ in 0..2 {
        assert_eq!(
            fixture
                .app
                .handle_secondary_cron(KEY, CHANNEL, PROMPT)
                .expect("cron turn"),
            HandleOutcome::Posted
        );
    }
    let calls = fixture.calls.lock().expect("calls lock").clone();
    assert_eq!(calls.len(), 2);
    assert!(calls[0].prompt.contains("cron-test-persona"));
    assert!(calls[0].prompt.contains(PROMPT));
    assert_eq!(calls[0].conversation_id, None);
    assert_eq!(prompt_without_directory(&calls[1].prompt), PROMPT);
    assert_eq!(
        calls[1].conversation_id.as_deref(),
        Some("cron-conversation")
    );
    assert!(calls.iter().all(|call| call.slot == TurnSlot::Conversation));
    assert_eq!(calls[0].workdir, calls[1].workdir);

    let saved: serde_json::Value = serde_json::from_str(
        &fs::read_to_string(fixture.root.join("state/conversations.json"))
            .expect("saved conversations"),
    )
    .expect("conversation JSON");
    assert_eq!(saved[KEY], "cron-conversation");
    let (reopened, resumed_calls, _) = Fixture::open(&fixture.root, &["After restart."]);
    reopened
        .handle_secondary_cron(KEY, CHANNEL, PROMPT)
        .expect("cron after restart");
    let resumed = resumed_calls.lock().expect("calls lock");
    assert_eq!(resumed.len(), 1);
    assert_eq!(prompt_without_directory(&resumed[0].prompt), PROMPT);
    assert_eq!(
        resumed[0].conversation_id.as_deref(),
        Some("cron-conversation")
    );
    assert_eq!(resumed[0].workdir, calls[0].workdir);
    assert_eq!(resumed[0].slot, TurnSlot::Conversation);
}

#[test]
fn cron_executes_directives_and_renders_the_final_reply_normally() {
    let table = "Crew status:\n\n| Officer | Status |\n| --- | --- |\n| Data | Ready |";
    let fixture = Fixture::new(
        "tool-render",
        &[r#"AGENT_TOOL_CALL {"tool":"tmux_list","args":{}}"#, table],
    );
    fixture
        .app
        .handle_secondary_cron(KEY, CHANNEL, PROMPT)
        .expect("cron tool turn");
    let calls = fixture.calls.lock().expect("calls lock");
    assert_eq!(calls.len(), 2);
    assert!(calls[1].prompt.starts_with("[Tool result: tmux_list]\n"));
    assert!(calls[1].prompt.contains(r#""sessions":[]"#));
    assert!(calls.iter().all(|call| call.slot == TurnSlot::Conversation));
    assert_eq!(
        calls[1].conversation_id.as_deref(),
        Some("cron-conversation")
    );
    let posted = fixture.transport.posted();
    assert_eq!(posted.len(), 1, "tool directive never posts to Slack");
    match &posted[0] {
        Outgoing::Message {
            channel,
            thread_ts,
            text,
            markdown,
        } => {
            assert_eq!(channel, CHANNEL);
            assert_eq!(thread_ts, &None);
            assert_eq!(markdown.as_deref(), Some(table));
            assert!(!text.contains("AGENT_TOOL_CALL"));
        }
        other => panic!("expected rendered markdown message, got {other:?}"),
    }
}

#[test]
fn cron_retries_an_empty_reply_once() {
    let fixture = Fixture::new("empty-recovery", &[" \n\t", "The crew is ready."]);
    fixture
        .app
        .handle_secondary_cron(KEY, CHANNEL, PROMPT)
        .expect("retry succeeds");
    let calls = fixture.calls.lock().expect("calls lock");
    assert_eq!(calls.len(), 2);
    assert!(calls[1].prompt.contains("empty"));
    assert!(calls.iter().all(|call| call.slot == TurnSlot::Conversation));
    assert_eq!(
        calls[1].conversation_id.as_deref(),
        Some("cron-conversation")
    );
    let posted = fixture.transport.posted();
    assert_eq!(posted.len(), 1);
    assert!(matches!(&posted[0], Outgoing::Message { text, .. } if text == "The crew is ready."));
}

#[test]
fn cron_fails_after_two_empty_replies_without_posting_a_placeholder() {
    let fixture = Fixture::new("empty-failure", &["", " \n"]);
    let error = fixture
        .app
        .handle_secondary_cron(KEY, CHANNEL, PROMPT)
        .expect_err("second empty reply fails");
    assert!(
        error.contains("empty"),
        "error identifies empty reply: {error}"
    );
    assert_eq!(fixture.calls.lock().expect("calls lock").len(), 2);
    assert!(fixture.transport.posted().is_empty());
}

#[test]
fn cron_without_a_channel_runs_tools_and_saves_its_reply_without_posting() {
    let fixture = Fixture::new(
        "local-tools",
        &[
            "On it.\nAGENT_TOOL_CALL {\"tool\":\"tmux_list\",\"args\":{}}\nThe crew check is under way.",
            "No sessions need attention.",
        ],
    );
    fixture
        .app
        .handle_secondary_cron(KEY, "", PROMPT)
        .expect("local cron tool turn");
    let calls = fixture.calls.lock().expect("calls lock");
    assert_eq!(calls.len(), 2);
    assert!(calls[1].prompt.starts_with("[Tool result: tmux_list]\n"));
    assert!(calls[1].prompt.contains(r#""sessions":[]"#));
    assert!(calls.iter().all(|call| call.slot == TurnSlot::Conversation));
    assert!(
        fixture.transport.posted().is_empty(),
        "neither the eligible acknowledgement, trailing prose nor final reply posts"
    );
    assert!(fixture.transport.status_calls().is_empty());
    let saved: serde_json::Value = serde_json::from_str(
        &fs::read_to_string(fixture.root.join("state/secondary-cron.json"))
            .expect("saved local cron reply"),
    )
    .expect("cron reply JSON");
    assert_eq!(saved["reply"], "No sessions need attention.");
    assert_eq!(saved["conversationId"], "cron-conversation");
    let conversations: serde_json::Value = serde_json::from_str(
        &fs::read_to_string(fixture.root.join("state/conversations.json"))
            .expect("saved conversation"),
    )
    .expect("conversation JSON");
    assert_eq!(conversations[KEY], "cron-conversation");
}

#[test]
fn cron_without_a_channel_reports_choice_tool_error_without_posting_buttons() {
    let fixture = Fixture::new(
        "local-choices",
        &[
            r#"AGENT_TOOL_CALL {"tool":"present_choices","args":{"question":"Which officer?","options":["Data","Riker"]}}"#,
            "A reply channel is required for this question.",
        ],
    );
    fixture
        .app
        .handle_secondary_cron(KEY, "", PROMPT)
        .expect("local cron handles unavailable choice destination");
    let calls = fixture.calls.lock().expect("calls lock");
    assert_eq!(calls.len(), 2);
    assert!(calls[1]
        .prompt
        .starts_with("[Tool result: present_choices]\n"));
    assert!(calls[1].prompt.contains(r#""error":"#));
    assert!(!calls[1].prompt.contains(r#""presented":true"#));
    assert!(fixture.transport.posted().is_empty());
    assert!(!fixture.root.join("state/choices.json").exists());
}

#[test]
fn failed_empty_cron_turn_does_not_overwrite_a_previous_saved_reply() {
    let fixture = Fixture::new("local-failure", &["The crew is ready.", "", " \n"]);
    fixture
        .app
        .handle_secondary_cron(KEY, "", PROMPT)
        .expect("successful local cron turn");
    let path = fixture.root.join("state/secondary-cron.json");
    let previous = fs::read(&path).expect("successful reply saved");
    let error = fixture
        .app
        .handle_secondary_cron(KEY, "", PROMPT)
        .expect_err("second turn remains empty after retry");
    assert!(error.contains("empty"));
    assert_eq!(fixture.calls.lock().expect("calls lock").len(), 3);
    assert_eq!(
        fs::read(&path).expect("last successful reply retained"),
        previous
    );
    assert!(fixture.transport.posted().is_empty());
}

#[test]
fn cron_resets_only_its_own_heartbeat_idle_state_and_saves_it() {
    let fixture = Fixture::new("idle", &["Work is progressing."]);
    fixture.session("agent-cron");
    fixture.session("agent-other");
    fixture
        .app
        .supervise(KEY, CHANNEL, vec!["agent-cron".to_string()], "watch crew");
    fixture.app.supervise(
        "dm:OTHER",
        "DOTHER",
        vec!["agent-other".to_string()],
        "other work",
    );
    {
        let mut entries = fixture.app.supervision();
        for entry in entries.values_mut() {
            entry.idle_since = Some(1);
            entry.idle_escalations = 3;
            entry.last_check = 2;
            entry.skips = 9;
        }
    }
    let unrelated_before =
        serde_json::to_value(fixture.app.supervision().get("dm:OTHER")).expect("other entry");
    let before = now_ms();
    fixture
        .app
        .handle_secondary_cron(KEY, CHANNEL, PROMPT)
        .expect("cron turn");
    let reset = fixture
        .app
        .supervision()
        .get(KEY)
        .expect("retained supervision")
        .clone();
    assert_eq!(reset.sessions, ["agent-cron"]);
    assert_eq!(reset.idle_escalations, 0);
    assert!(reset.idle_since.expect("new idle clock") >= before);
    assert!(reset.last_check >= before);
    assert_eq!(reset.skips, 0);
    assert_eq!(
        serde_json::to_value(fixture.app.supervision().get("dm:OTHER")).expect("other entry"),
        unrelated_before
    );
    let saved: serde_json::Value = serde_json::from_str(
        &fs::read_to_string(fixture.root.join("state/supervision.json"))
            .expect("saved supervision"),
    )
    .expect("supervision JSON");
    assert_eq!(saved[KEY]["idleEscalations"], 0);
    assert_eq!(
        saved[KEY]["idleSince"],
        reset.idle_since.expect("idle clock")
    );
    assert_eq!(saved["dm:OTHER"], unrelated_before);
    assert_eq!(
        fixture
            .app
            .heartbeat_for_key(KEY, reset.last_check + HEARTBEAT_MS),
        Some(Decision::Skip),
        "unchanged screens do not earn a heartbeat turn after cron"
    );
    assert_eq!(fixture.calls.lock().expect("calls lock").len(), 1);
}
