use rust_supervisor_prototype::app::{App, HandleOutcome};
use rust_supervisor_prototype::engine::{Engine, Turn};
use rust_supervisor_prototype::state::Config;
use rust_supervisor_prototype::tmux::Tmux;
use rust_supervisor_prototype::tools::ToolCall;
use rust_supervisor_prototype::transport::{route_event, MockTransport};
use serde_json::{json, Value};
use std::collections::VecDeque;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Mutex;
use std::time::Duration;

const FAKE_TMUX: &str = r#"#!/bin/sh
d="$(dirname "$0")/fake-tmux-state"
mkdir -p "$d"
case "$1" in
  -V) echo "tmux 3.4 (fake)" ;;
  has-session) [ -f "$d/$3.session" ] ;;
  new-session)
    name="$4"
    if [ "$name" = "agent-fail-launch" ]; then echo "forced launch failure" >&2; exit 1; fi
    : > "$d/$name.session"
    printf 'fake tui ready\n❯ ' > "$d/$name.pane"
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
  kill-session) rm -f "$d/$3.session" "$d/$3.pane" "$d/$3.sent" ;;
  *) echo "fake tmux: unknown command $1" >&2; exit 1 ;;
esac
"#;

struct ScriptedEngine {
    replies: Mutex<VecDeque<String>>,
}

impl ScriptedEngine {
    fn new(replies: &[&str]) -> Self {
        Self { replies: Mutex::new(replies.iter().map(|s| s.to_string()).collect()) }
    }
}

impl Engine for ScriptedEngine {
    fn turn(&self, _prompt: &str, conversation_id: Option<&str>) -> Result<Turn, String> {
        let response = self
            .replies
            .lock()
            .expect("scripted replies lock")
            .pop_front()
            .unwrap_or_else(|| "done".to_string());
        Ok(Turn {
            response,
            conversation_id: conversation_id.map(str::to_string).or_else(|| Some("test-conversation".to_string())),
            served_model: None,
        })
    }
}

type TestApp = App<ScriptedEngine, MockTransport>;

fn temp_root(tag: &str) -> PathBuf {
    static SEQUENCE: AtomicUsize = AtomicUsize::new(0);
    let dir = std::env::temp_dir().join(format!(
        "rs-sidecar-{tag}-{}-{}",
        std::process::id(),
        SEQUENCE.fetch_add(1, Ordering::Relaxed)
    ));
    let _ = fs::remove_dir_all(&dir);
    dir
}

fn install_fake_tmux(dir: &Path) -> Tmux {
    fs::create_dir_all(dir).expect("fake tmux directory");
    let script = dir.join("fake-tmux");
    fs::write(&script, FAKE_TMUX).expect("fake tmux script");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&script, fs::Permissions::from_mode(0o755)).expect("fake tmux mode");
    }
    Tmux::with_bin("agent", &script.to_string_lossy())
}

fn test_app(tag: &str, pool: &str, replies: &[&str]) -> (TestApp, PathBuf, PathBuf) {
    let dir = temp_root(tag);
    let registry = dir.join("registry/sidecars");
    let mut cfg = Config::from_env(dir.clone());
    cfg.sub_engine = "muse".to_string();
    cfg.sub_model = "test-sub-model".to_string();
    cfg.sub_effort = "test-effort".to_string();
    cfg.sub_pool = pool.to_string();
    let mut app = App::new(cfg, ScriptedEngine::new(replies), MockTransport::default()).expect("app");
    app.tmux = install_fake_tmux(&dir);
    app.sidecar_dir = Some(registry.clone());
    app.engine_retry_delay = Duration::from_millis(1);
    (app, dir, registry)
}

fn create(app: &TestApp, name: &str, task: &str) -> Value {
    app.execute_tool(
        &ToolCall {
            tool: "tmux_create".to_string(),
            args: json!({"name": name, "task": task}),
            prose: String::new(),
            trailing_prose: String::new(),
        },
        Some("U1"),
        Some("C4242"),
    )
}

fn sidecar(registry: &Path, session: &str) -> Value {
    let text = fs::read_to_string(registry.join(format!("{session}.json"))).expect("sidecar JSON");
    serde_json::from_str(&text).expect("valid sidecar JSON")
}

#[test]
fn successful_delegation_writes_all_fields_from_the_spawning_slack_turn() {
    let (app, dir, registry) = test_app(
        "success",
        "test-pool",
        &[
            "AGENT_TOOL_CALL {\"tool\":\"tmux_create\",\"args\":{\"name\":\"Research/Topic!\",\"task\":\"Investigate the delegated brief\"}}",
            "The work is under way.",
        ],
    );
    let inbound = route_event(
        &json!({
            "type": "app_mention",
            "user": "U1",
            "channel": "C777",
            "channel_type": "channel",
            "text": "<@UBOT> investigate this",
            "ts": "1700000000.000123"
        }),
        "UBOT",
        None,
    )
    .expect("routed Slack mention");
    assert_eq!(inbound.message_ts.as_deref(), Some("1700000000.000123"));
    assert_eq!(app.handle_inbound(&inbound).expect("delegation turn"), HandleOutcome::Posted);

    let path = registry.join("agent-research-topic.json");
    let actual: Value = serde_json::from_str(&fs::read_to_string(&path).expect("sidecar")).expect("sidecar JSON");
    let expected = json!({
        "session": "agent-research-topic",
        "task": "https://slack.com/archives/C777/p1700000000000123",
        "checkpoint": dir.join("runtime/sessions/agent-research-topic/TASK.md").to_string_lossy(),
        "harness": "muse",
        "model": "test-sub-model",
        "pool": "test-pool",
        "effort": "test-effort"
    });
    assert_eq!(actual, expected);
    assert_eq!(actual.as_object().expect("sidecar object").len(), 7);
    assert!(actual.get("harness_session_id").is_none());
    assert_eq!(
        fs::read_to_string(dir.join("runtime/sessions/agent-research-topic/TASK.md")).expect("TASK.md"),
        "Investigate the delegated brief\n"
    );
    let entries: Vec<String> = fs::read_dir(&registry)
        .expect("registry directory")
        .map(|entry| entry.expect("registry entry").file_name().to_string_lossy().into_owned())
        .collect();
    assert_eq!(entries, vec!["agent-research-topic.json"], "no temporary file remains");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(fs::metadata(&path).expect("sidecar metadata").permissions().mode() & 0o777, 0o600);
    }
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn ticket_link_in_the_brief_is_the_fallback_without_a_turn_link() {
    let (app, dir, registry) = test_app("ticket-fallback", "test-pool", &[]);
    let result = create(
        &app,
        "fallback",
        "Finish https://github.com/MiomboAI/Agent/issues/42.",
    );
    assert_eq!(result["session"], "agent-fallback", "{result}");
    assert_eq!(
        sidecar(&registry, "agent-fallback")["task"],
        "https://github.com/MiomboAI/Agent/issues/42"
    );
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn missing_task_link_leaves_a_successful_delegation_observed_only() {
    let (app, dir, registry) = test_app("missing-link", "test-pool", &[]);
    let result = create(&app, "untracked", "Investigate https://example.com/documentation");
    assert_eq!(result["session"], "agent-untracked", "{result}");
    assert!(!registry.exists(), "free text and non-ticket URLs confer no task link");
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn empty_pool_leaves_a_successful_delegation_observed_only() {
    let (app, dir, registry) = test_app("missing-pool", "", &[]);
    let result = create(
        &app,
        "unpooled",
        "Finish https://linear.app/miombo/issue/TST-123/sidecar-work",
    );
    assert_eq!(result["session"], "agent-unpooled", "{result}");
    assert!(!registry.exists(), "pool is mandatory for tracked registration");
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn failed_launch_writes_no_sidecar() {
    let (app, dir, registry) = test_app("launch-failure", "test-pool", &[]);
    let result = create(
        &app,
        "fail-launch",
        "Finish https://github.com/MiomboAI/Agent/issues/43",
    );
    assert!(result["error"].as_str().expect("launch error").contains("forced launch failure"), "{result}");
    assert!(!registry.exists(), "sidecar is written only after a successful launch");
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn sidecar_write_failure_preserves_the_created_session_and_reports_observed_only() {
    let (app, dir, registry) = test_app("write-failure", "test-pool", &[]);
    fs::create_dir_all(registry.parent().expect("registry parent")).expect("registry parent");
    fs::write(&registry, "not a directory").expect("block registry directory");
    let result = create(
        &app,
        "write-failure",
        "Finish https://github.com/MiomboAI/Agent/issues/44",
    );
    let error = result["error"].as_str().expect("registration error");
    assert!(
        error.contains("session agent-write-failure was created but is unregistered (observed-only)"),
        "{error}"
    );
    assert!(app.tmux.exists("agent-write-failure"), "the launched session is not deleted");
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn tmux_probe_sessions_create_no_sidecar() {
    let (app, dir, registry) = test_app("probe", "test-pool", &[]);
    assert!(app.tmux.probe(), "fake tmux probe succeeds");
    assert!(!registry.exists(), "low-level probe creation has no registration path");
    let _ = fs::remove_dir_all(&dir);
}
