//! Offline launch-gate contract tests. Every process is a local fixture.
use rust_supervisor_prototype::app::App;
use rust_supervisor_prototype::engine::MockEngine;
use rust_supervisor_prototype::gate::{request_from_args, GateClient};
use rust_supervisor_prototype::state::Config;
use rust_supervisor_prototype::tmux::Tmux;
use rust_supervisor_prototype::tools::ToolCall;
use rust_supervisor_prototype::transport::MockTransport;
use serde_json::{json, Value};
use std::fs;
use std::os::unix::fs::{symlink, PermissionsExt};
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};

const FAKE_GATE: &str = r#"import argparse,json,os,pathlib,sys
p=argparse.ArgumentParser();p.add_argument('--home');p.add_argument('--socket');p.add_argument('action');p.add_argument('--request');a=p.parse_args()
home=pathlib.Path(a.home)
with (home/'calls').open('a') as f:f.write(a.action+'\n')
if a.action=='census':
    record=json.loads((home/'registration.json').read_text())
    if (home/'stale').exists():record['identity']['server_pid']=999
    print(json.dumps({'complete':True,'sessions':[{'identity':record['identity'],'details_complete':True}]}));sys.exit(0)
request=json.loads(pathlib.Path(a.request).read_text())
if a.action=='validate':
    valid=not (home/'reject').exists()
    print(json.dumps({'valid':valid,'errors':[] if valid else ['invalid canonical job/role']}))
    sys.exit(0)
assert list(pathlib.Path(request['cwd']).joinpath('.agent-briefs').glob('*.md')), 'brief must exist before release'
state=home/'fake-tmux-state';state.mkdir(exist_ok=True)
identity={'machine':'fixture','uid':os.getuid(),'socket_path':str(home/'socket'),'boot_id':'fixture-boot','server_pid':123,'server_start_ticks':'456','session_id':'$1','session_created':'123456'}
record=dict(request,schema='fleet-session-registration/v2',identity=identity,registration={'mode':'launch','gate_id':'fixture','recorded_at':'2026-11-07T00:00:00+00:00'},tier='tracked')
if (home/'forged').exists():record['model']='wrong-model'
registration=home/'registration.json';registration.write_text(json.dumps(record));registration.chmod(0o600)
(state/(request['session']+'.session')).write_text('started after registration')
(state/(request['session']+'.pane')).write_text('fake tui ready\n❯ type here')
(state/(request['session']+'.job')).write_text(request['job_id'])
print(json.dumps({'status':'registered-and-released','identity':identity,'registration':str(registration)}))
"#;

const FAKE_TMUX: &str = r#"#!/bin/sh
root="$(dirname "$0")"
d="$root/fake-tmux-state"
if [ "$1" = "-S" ]; then shift 2; fi
target="$3"
if [ "$target" = '$1' ]; then target=agent-demo-lane; fi
case "$1" in
  has-session) [ -f "$d/$3.session" ] ;;
  new-session) echo forbidden-direct-launch >> "$root/forbidden"; exit 1 ;;
  capture-pane) cat "$d/$target.pane" ;;
  send-keys)
    test -f "$root/registration.json" || exit 1
    printf '%s\n' "$*" >> "$root/sent"
    ;;
  kill-session) echo forbidden-kill >> "$root/forbidden"; exit 1 ;;
  *) echo "unexpected fake tmux command" >&2; exit 1 ;;
esac
"#;

struct Fixture {
    root: PathBuf,
    app: App<MockEngine, MockTransport>,
    args: Value,
}

impl Fixture {
    fn new() -> Self {
        static SEQUENCE: AtomicUsize = AtomicUsize::new(0);
        let root = std::env::temp_dir().join(format!("agent-gate-{}-{}", std::process::id(), SEQUENCE.fetch_add(1, Ordering::Relaxed)));
        fs::create_dir(&root).unwrap();
        let cwd = root.join("projects/demo/tasks/fixture");
        fs::create_dir_all(&cwd).unwrap();
        fs::write(cwd.join("TASK.md"), "existing operator brief").unwrap();
        for name in ["checkpoint.md", "output.md", "job.yaml"] {
            fs::write(cwd.join(name), "honest fixture metadata").unwrap();
        }
        let mut config = Config::from_env(root.join("supervisor"));
        config.session_prefix = "agent".into();
        config.sub_engine = "muse".into();
        config.sub_model = "muse-wonder-full-1.0".into();
        config.sub_effort = "ultra".into();
        config.sub_pool = "muse-code-power".into();
        let mut app = App::new(config, MockEngine { reply: "fixture".into() }, MockTransport::default()).unwrap();
        let gate = root.join("gate.py");
        fs::write(&gate, FAKE_GATE).unwrap();
        app.gate = GateClient { home: root.clone(), python: "/usr/bin/python3".into(), script: gate };
        let tmux = root.join("tmux");
        fs::write(&tmux, FAKE_TMUX).unwrap();
        fs::set_permissions(&tmux, fs::Permissions::from_mode(0o755)).unwrap();
        app.tmux = Tmux::with_bin("agent", tmux.to_str().unwrap());
        let args = json!({"name":"lane", "task":"Do the fixture task", "project":"demo",
            "cwd":cwd, "ticket":"https://github.com/MiomboAI/Agent/issues/42",
            "checkpoint":cwd.join("checkpoint.md"), "output":cwd.join("output.md"),
            "job_id":"real-job", "job_record":cwd.join("job.yaml")});
        Self { root, app, args }
    }

    fn create(&self, args: Value) -> Value {
        self.app.execute_tool(&ToolCall { tool:"tmux_create".into(), args,
            prose:String::new(), trailing_prose:String::new() }, Some("U1"), Some("C1"))
    }

    fn cwd(&self) -> PathBuf {
        PathBuf::from(self.args["cwd"].as_str().unwrap())
    }
}

impl Drop for Fixture {
    fn drop(&mut self) { let _ = fs::remove_dir_all(&self.root); }
}

#[test]
fn closed_request_uses_configured_birth_lane_and_actual_job() {
    let f = Fixture::new();
    let (request, brief) = request_from_args(&f.app.config_snapshot(), &f.args).unwrap();
    let value = serde_json::to_value(request).unwrap();
    assert_eq!(brief, "Do the fixture task");
    assert_eq!(value["session"], "agent-demo-lane");
    assert_eq!(value["owner"], "agent");
    assert_eq!(value["harness"], "muse-cli");
    assert_eq!(value["effort"], "ultra");
    assert_eq!(value["job_id"], "real-job");
    assert_ne!(value["job_id"], value["session"]);
    assert_eq!(value["task_kind"], "ticket");
    assert_eq!(value["supervised"], true);
    assert!(value.get("command").is_none());
}

#[test]
fn missing_metadata_and_command_injection_never_reach_the_gate() {
    let f = Fixture::new();
    for key in ["project", "cwd", "ticket", "checkpoint", "output", "job_id", "job_record"] {
        let mut args = f.args.clone();
        args.as_object_mut().unwrap().remove(key);
        assert!(f.create(args)["error"].is_string(), "missing {key}");
    }
    for key in ["command", "flags", "model", "owner", "role", "supervised"] {
        let mut args = f.args.clone();
        args[key] = json!("injected");
        assert!(f.create(args)["error"].as_str().unwrap().contains("unsupported"), "{key}");
    }
    assert!(!f.root.join("calls").exists());
    assert!(!f.cwd().join(".agent-briefs").exists());
    assert!(!f.root.join("forbidden").exists());
}

#[test]
fn unsupported_engine_and_missing_pool_cannot_fall_back() {
    let f = Fixture::new();
    f.app.config().sub_engine = "grok".into();
    assert!(f.create(f.args.clone())["error"].as_str().unwrap().contains("no verified"));
    f.app.config().sub_engine = "muse".into();
    f.app.config().sub_pool.clear();
    assert!(f.create(f.args.clone())["error"].as_str().unwrap().contains("pool"));
    assert!(!f.root.join("calls").exists());
}

#[test]
fn rejected_job_or_role_stops_before_brief_or_session_creation() {
    let f = Fixture::new();
    fs::write(f.root.join("reject"), "fixture validation failure").unwrap();
    let result = f.create(f.args.clone());
    assert!(result["error"].as_str().unwrap().contains("rejected"), "{result}");
    assert_eq!(fs::read_to_string(f.root.join("calls")).unwrap(), "validate\n");
    assert!(!f.cwd().join(".agent-briefs").exists());
    assert!(!f.root.join("fake-tmux-state").exists());
}

#[test]
fn successful_gate_precedes_brief_delivery_and_preserves_existing_state() {
    let f = Fixture::new();
    let result = f.create(f.args.clone());
    assert_eq!(result["session"], "agent-demo-lane", "{result}");
    assert_eq!(result["task_sent"], true, "{result}");
    let calls = fs::read_to_string(f.root.join("calls")).unwrap();
    assert!(calls.starts_with("validate\nlaunch\ncensus\n"));
    assert!(calls.matches("census\n").count() >= 3, "identity checked before delivery and submission");
    assert_eq!(fs::read_to_string(f.cwd().join("TASK.md")).unwrap(), "existing operator brief");
    assert_eq!(fs::read_to_string(f.root.join("fake-tmux-state/agent-demo-lane.job")).unwrap(), "real-job");
    let sent = fs::read_to_string(f.root.join("sent")).unwrap();
    assert!(sent.contains(".agent-briefs"));
    assert!(!f.root.join("forbidden").exists(), "no direct creation or session termination");
    let meta_path = f.app.config().state_dir().join("tmux-sessions.json");
    let meta_before = fs::read(&meta_path).unwrap();
    f.app.config().sub_engine = "codex".into();
    f.app.config().sub_model = "future-model".into();
    assert_eq!(fs::read(meta_path).unwrap(), meta_before, "existing birth metadata remains immutable");
    let requests = f.app.config().state_dir().join("launch-requests");
    for entry in fs::read_dir(requests).unwrap() {
        assert_eq!(entry.unwrap().metadata().unwrap().permissions().mode() & 0o777, 0o600);
    }
}

#[test]
fn forged_release_does_not_send_task_or_kill_existing_session() {
    let f = Fixture::new();
    fs::write(f.root.join("forged"), "wrong record").unwrap();
    let result = f.create(f.args.clone());
    assert!(result["error"].as_str().unwrap().contains("does not match"), "{result}");
    assert!(f.root.join("fake-tmux-state/agent-demo-lane.session").is_file());
    assert!(!f.root.join("sent").exists());
    assert!(!f.root.join("forbidden").exists());
}

#[test]
fn unavailable_gate_has_no_direct_launch_fallback() {
    let mut f = Fixture::new();
    f.app.gate.script = f.root.join("missing.py");
    let result = f.create(f.args.clone());
    assert!(result["error"].as_str().unwrap().contains("no direct launch fallback"));
    assert!(!f.root.join("forbidden").exists());
    assert!(!f.cwd().join(".agent-briefs").exists());
}

#[test]
fn symlinked_brief_directory_is_rejected_before_launch() {
    let f = Fixture::new();
    let outside = f.root.join("outside");
    fs::create_dir(&outside).unwrap();
    symlink(&outside, f.cwd().join(".agent-briefs")).unwrap();
    let result = f.create(f.args.clone());
    assert!(result["error"].as_str().unwrap().contains("symlink"));
    assert_eq!(fs::read_to_string(f.root.join("calls")).unwrap(), "validate\n");
    assert_eq!(fs::read_dir(outside).unwrap().count(), 0);
}

#[test]
fn reused_session_name_with_different_incarnation_never_receives_the_brief() {
    let f = Fixture::new();
    fs::write(f.root.join("stale"), "different server incarnation").unwrap();
    let result = f.create(f.args.clone());
    assert_eq!(result["session"], "agent-demo-lane", "keep the registered session visible: {result}");
    assert_eq!(result["task_sent"], false, "{result}");
    assert!(result["error"].as_str().unwrap().contains("incarnation"));
    assert!(!f.root.join("sent").exists());
    assert!(!f.root.join("forbidden").exists());
}
