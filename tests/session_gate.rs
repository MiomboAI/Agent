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
    pane=dict(record['target'],cwd=record['cwd'])
    if (home/'respawn').exists():pane['start_ticks']+=1
    if (home/'wrong-cwd').exists():pane['cwd']=str(home)
    panes=[pane]
    if (home/'split').exists():panes.append(dict(pane,pane_id='%99',pid=999,primary=True))
    job='wrong-job' if (home/'wrong-job').exists() else record['job_id']
    print(json.dumps({'complete':True,'sessions':[{'session':record['session'],'identity':record['identity'],'details_complete':True,'job':job,'panes':panes}]}));sys.exit(0)
request=json.loads(pathlib.Path(a.request).read_text())
if a.action=='validate':
    valid=not (home/'reject').exists()
    print(json.dumps({'valid':valid,'errors':[] if valid else ['invalid canonical job/role']}))
    sys.exit(0)
assert list(pathlib.Path(request['cwd']).joinpath('.agent-briefs').glob('*.md')), 'brief must exist before release'
state=home/'fake-tmux-state';state.mkdir(exist_ok=True)
identity={'machine':'fixture','uid':os.getuid(),'socket_path':str(home/'socket'),'boot_id':'fixture-boot','server_pid':123,'server_start_ticks':456,'session_id':'$1','session_created':123456}
target={'pane_id':'%7','pid':456,'start_ticks':789}
record=dict(request,schema='fleet-session-registration/v2',identity=identity,target=target,registration={'mode':'launch','gate_id':'fixture','recorded_at':'2026-11-07T00:00:00+00:00'},tier='tracked')
if (home/'forged').exists():record['model']='wrong-model'
registration=home/'registration.json';registration.write_text(json.dumps(record));registration.chmod(0o600)
(state/(request['session']+'.session')).write_text('started after registration')
(state/(request['session']+'.pane')).write_text('fake tui ready\n'+('? for shortcuts' if request['harness']=='agy' else '❯ type here'))
(state/(request['session']+'.job')).write_text(request['job_id'])
if (home/'block-meta').exists():(home/'supervisor/state/tmux-sessions.json').mkdir()
print(json.dumps({'status':'registered-and-released','identity':identity,'target':target,'registration':str(registration)}))
"#;

const FAKE_TMUX: &str = r#"#!/bin/sh
root="$(dirname "$0")"
printf '%s\n' "$*" >> "$root/tmux-calls"
d="$root/fake-tmux-state"
if [ "$1" = "-S" ]; then shift 2; fi
target="$3"
if [ "$target" = '%7' ] || [ "$target" = '$1' ]; then target=agent-demo-lane; fi
case "$1" in
  -V) echo 'tmux fixture (read-only)' ;;
  has-session) [ -f "$d/$3.session" ] ;;
  list-sessions) exit 0 ;;
  new-session) echo forbidden-direct-launch >> "$root/forbidden"; exit 1 ;;
  capture-pane) cat "$d/$target.pane" ;;
  send-keys)
    test -f "$root/registration.json" || exit 1
    printf '%s\n' "$*" >> "$root/sent"
    if [ "$4" = Enter ] && [ -f "$root/stale-after-enter" ]; then touch "$root/stale"; fi
    ;;
  kill-session) test "$3" = '$1' || exit 1; rm -f "$d/$target.session"; echo "$*" >> "$root/killed" ;;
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
    f.app.config().sub_engine = "unknown-engine".into();
    assert!(f.create(f.args.clone())["error"].as_str().unwrap().contains("no verified"));
    f.app.config().sub_engine = "muse".into();
    f.app.config().sub_pool.clear();
    assert!(f.create(f.args.clone())["error"].as_str().unwrap().contains("pool"));
    assert!(!f.root.join("calls").exists());
}

#[test]
fn grok_and_agy_mapping_preserves_configured_birth_fields_and_requires_a_pool() {
    for (engine, harness) in [("grok", "grok-build"), ("agy", "agy")] {
        let f = Fixture::new();
        let mut config = f.app.config_snapshot();
        config.sub_engine = engine.into();
        config.sub_model = "fixture-model".into();
        config.sub_effort = "fixture-effort".into();
        config.sub_pool = "fixture-pool".into();
        let (request, _) = request_from_args(&config, &f.args).unwrap();
        assert_eq!(request.harness, harness);
        assert_eq!(request.model, config.sub_model);
        assert_eq!(request.effort, config.sub_effort);
        assert_eq!(request.pool, config.sub_pool);
        config.sub_pool.clear();
        assert!(request_from_args(&config, &f.args).unwrap_err().contains("pool"));
        assert!(!f.root.join("calls").exists(), "mapping does not run a gate or provider");
    }
}

#[test]
fn grok_and_agy_delivery_still_requires_gate_release_and_registered_tui() {
    for (engine, harness) in [("grok", "grok-build"), ("agy", "agy")] {
        let f = Fixture::new();
        {
            let mut config = f.app.config();
            config.sub_engine = engine.into();
            // These values exist only in the synthetic gate; no native billing
            // pool, model capability or availability is inferred from this test.
            config.sub_model = "fixture-model".into();
            config.sub_effort = "fixture-effort".into();
            config.sub_pool = "fixture-pool".into();
        }
        fs::write(f.root.join("reject"), "fixture provider/role rejection").unwrap();
        assert!(f.create(f.args.clone())["error"].as_str().unwrap().contains("rejected"));
        assert!(!f.root.join("fake-tmux-state").exists());
        assert!(!f.root.join("sent").exists());
        fs::remove_file(f.root.join("reject")).unwrap();
        let result = f.create(f.args.clone());
        assert_eq!(result["task_sent"], true, "{engine}: {result}");
        assert_eq!(result["tui_ready"], true, "{engine}: {result}");
        let registration: Value = serde_json::from_str(&fs::read_to_string(f.root.join("registration.json")).unwrap()).unwrap();
        assert_eq!(registration["harness"], harness);
        assert_eq!(registration["pool"], "fixture-pool");
        assert!(fs::read_to_string(f.root.join("sent")).unwrap().contains("-t %7"));
        assert!(!f.root.join("forbidden").exists(), "no direct session creation");
    }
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
    assert!(sent.contains("-t %7"), "drive the birth pane, never the active pane: {sent}");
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

#[test]
fn submitted_task_stays_submitted_if_identity_changes_after_enter() {
    let f = Fixture::new();
    fs::write(f.root.join("stale-after-enter"), "fixture").unwrap();
    let result = f.create(f.args.clone());
    assert_eq!(result["task_sent"], true, "do not invite duplicate work: {result}");
    assert_eq!(result["delivery"], "submitted");
    assert!(result["error"].is_string());
}

fn call_tool(f: &Fixture, tool: &str, args: Value) -> Value {
    f.app.execute_tool(&ToolCall { tool:tool.into(),args,prose:String::new(),trailing_prose:String::new() },None,None)
}

#[test]
fn long_followup_uses_registered_project_path_and_private_file() {
    let f = Fixture::new();
    assert_eq!(f.create(f.args.clone())["task_sent"], true);
    let result=call_tool(&f,"tmux_send",json!({"session":"agent-demo-lane","text":"x".repeat(1900)}));
    assert_eq!(result["sent"],true,"{result}");
    let inputs:Vec<_>=fs::read_dir(f.cwd().join(".agent-briefs")).unwrap()
        .map(|p|p.unwrap().path()).filter(|p|p.file_name().unwrap().to_string_lossy().starts_with("INPUT-")).collect();
    assert_eq!(inputs.len(),1);
    assert_eq!(fs::read_to_string(&inputs[0]).unwrap().trim().len(),1900);
    assert_eq!(inputs[0].metadata().unwrap().permissions().mode() & 0o777,0o600);
    let sent=fs::read_to_string(f.root.join("sent")).unwrap();
    assert!(sent.contains(inputs[0].to_str().unwrap()),"absolute pointer matches file: {sent}");
    assert!(!f.app.config().sessions_dir().join("agent-demo-lane").exists());
}

#[test]
fn lifecycle_actions_reject_changed_incarnation_pane_job_and_cwd() {
    let f = Fixture::new();
    assert_eq!(f.create(f.args.clone())["task_sent"], true);
    for marker in ["stale","respawn","wrong-job","wrong-cwd"] {
        fs::write(f.root.join(marker),"fixture").unwrap();
        let before=fs::read(f.root.join("tmux-calls")).unwrap();
        for tool in ["tmux_send","tmux_read","tmux_kill"] {
            let result=call_tool(&f,tool,json!({"session":"agent-demo-lane","text":"do not send"}));
            assert!(result["error"].is_string(),"{marker} {tool}: {result}");
        }
        assert_eq!(fs::read(f.root.join("tmux-calls")).unwrap(),before,"no native action after {marker}");
        f.app.supervise("fixture","C1",vec!["agent-demo-lane".into()],"registered work");
        assert_eq!(fs::read(f.root.join("tmux-calls")).unwrap(),before,"supervision must not capture a replacement");
        fs::remove_file(f.root.join(marker)).unwrap();
    }
}

#[test]
fn active_pane_change_does_not_redirect_input_and_close_retains_birth_binding() {
    let f = Fixture::new();
    assert_eq!(f.create(f.args.clone())["task_sent"], true);
    fs::write(f.root.join("split"),"different active pane").unwrap();
    assert_eq!(call_tool(&f,"tmux_send",json!({"session":"agent-demo-lane","text":"followup"}))["sent"],true);
    assert!(!fs::read_to_string(f.root.join("sent")).unwrap().contains("-t %99"));
    let result=call_tool(&f,"tmux_kill",json!({"session":"agent-demo-lane"}));
    assert_eq!(result["killed"],true,"{result}");
    assert!(fs::read_to_string(f.root.join("killed")).unwrap().contains("-t $1"));
    let result=call_tool(&f,"tmux_send",json!({"session":"agent-demo-lane","text":"never reuse"}));
    assert!(result["error"].as_str().unwrap().contains("closed"));
}

#[test]
fn birth_metadata_failure_blocks_delivery_and_lost_binding_never_falls_back() {
    let f = Fixture::new();
    fs::write(f.root.join("block-meta"),"fixture").unwrap();
    let result=f.create(f.args.clone());
    assert!(result["error"].as_str().unwrap().contains("birth metadata"),"{result}");
    assert!(!f.root.join("sent").exists());
    fs::remove_dir(f.app.config().state_dir().join("tmux-sessions.json")).unwrap();
    let result=call_tool(&f,"tmux_send",json!({"session":"agent-demo-lane","text":"never fallback"}));
    assert!(result["error"].as_str().unwrap().contains("no legacy fallback"),"{result}");
}

#[test]
fn existing_brief_directory_is_tightened_before_use() {
    let f=Fixture::new();
    let dir=f.cwd().join(".agent-briefs");
    fs::create_dir(&dir).unwrap();
    fs::set_permissions(&dir,fs::Permissions::from_mode(0o777)).unwrap();
    assert_eq!(f.create(f.args.clone())["task_sent"],true);
    assert_eq!(dir.metadata().unwrap().permissions().mode() & 0o777,0o700);
}

#[test]
fn restarted_supervisor_restores_the_exact_gate_binding() {
    let f=Fixture::new();
    assert_eq!(f.create(f.args.clone())["task_sent"],true);
    let mut app=App::new(f.app.config_snapshot(),MockEngine{reply:"fixture".into()},MockTransport::default()).unwrap();
    app.gate=f.app.gate.clone();
    app.tmux=f.app.tmux.clone();
    let result=app.execute_tool(&ToolCall{tool:"tmux_read".into(),args:json!({"session":"agent-demo-lane"}),
        prose:String::new(),trailing_prose:String::new()},None,None);
    assert!(result["pane"].as_str().unwrap().contains("fake tui ready"),"{result}");
    assert!(fs::read_to_string(f.root.join("tmux-calls")).unwrap().contains("-S"));
    fs::write(f.app.config().state_dir().join("tmux-sessions.json"),"corrupt").unwrap();
    let result=call_tool(&f,"tmux_send",json!({"session":"agent-demo-lane","text":"must not send"}));
    assert!(result["error"].as_str().unwrap().contains("metadata is invalid"));
}

#[test]
fn missing_birth_binding_retains_supervision_and_marks_listing_incomplete() {
    let f=Fixture::new();
    assert_eq!(f.create(f.args.clone())["task_sent"],true);
    f.app.supervise("task:bound","C1",vec!["agent-demo-lane".into()],"fixture");
    fs::remove_file(f.app.config().state_dir().join("tmux-sessions.json")).unwrap();
    // Default-server lookup is negative while the registered nondefault worker
    // remains in the gate's census. Missing metadata must not declare it ended.
    fs::remove_file(f.root.join("fake-tmux-state/agent-demo-lane.session")).unwrap();
    let before=fs::read(f.root.join("tmux-calls")).unwrap();
    f.app.heartbeat_tick(1);
    assert!(f.app.supervision().contains_key("task:bound"));
    assert_eq!(fs::read(f.root.join("tmux-calls")).unwrap(),before,
        "unknown gated work must not fall back to default-server observation");
    let result=call_tool(&f,"tmux_list",json!({}));
    assert_eq!(result["complete"],false,"{result}");
    assert_eq!(result["sessions"][0]["name"],"agent-demo-lane");
    assert_eq!(result["sessions"][0]["status"],"unknown");
    assert_eq!(result["sessions"][0]["identity_verified"],false);
    let request_dir=f.app.config().state_dir().join("launch-requests");
    let request=fs::read_dir(request_dir).unwrap().next().unwrap().unwrap().path();
    fs::write(request,"invalid").unwrap();
    f.app.heartbeat_tick(2);
    assert!(f.app.supervision().contains_key("task:bound"));
    assert_eq!(call_tool(&f,"tmux_list",json!({}))["complete"],false);
}

#[test]
fn selftest_is_offline_and_does_not_read_or_rewrite_native_config() {
    let f=Fixture::new();
    let path=format!("{}:{}",f.root.display(),std::env::var("PATH").unwrap_or_default());
    let native_config=f.root.join("native.env");
    fs::write(&native_config,"sentinel: selftest must not load or persist this file\n").unwrap();
    let provider=f.root.join("forbidden-provider");
    fs::write(&provider,"#!/bin/sh\nprintf '%s\n' unexpected-provider-call >> \"$(dirname \"$0\")/provider-calls\"\nexit 99\n").unwrap();
    fs::set_permissions(&provider,fs::Permissions::from_mode(0o700)).unwrap();
    let mut command=std::process::Command::new(env!("CARGO_BIN_EXE_rust-supervisor-prototype"));
    command.arg("--selftest").current_dir(&f.root).env("PATH",path).env("HOME",&f.root)
        .env("TMPDIR",&f.root).env("AGENT_ENGINE","muse").env("AGENT_ENV_FILE",&native_config);
    for engine in ["MUSE","CODEX","CLAUDE","KIMI","PI","AGY","GROK"] {
        command.env(format!("{engine}_BIN"),&provider);
    }
    let result=command.output().unwrap();
    assert!(result.status.success(),"{}\n{}",String::from_utf8_lossy(&result.stdout),String::from_utf8_lossy(&result.stderr));
    assert!(String::from_utf8_lossy(&result.stdout).contains("SELFTEST_OK"));
    assert_eq!(fs::read_to_string(f.root.join("tmux-calls")).unwrap(),"-V\n");
    assert!(!f.root.join("forbidden").exists());
    assert!(!f.root.join("provider-calls").exists());
    assert_eq!(fs::read_to_string(native_config).unwrap(),"sentinel: selftest must not load or persist this file\n");
}

#[test]
fn secondary_cron_retains_created_sessions_when_empty_retry_succeeds_or_errors() {
    use rust_supervisor_prototype::engine::{Engine, Turn};
    use rust_supervisor_prototype::heartbeat::Decision;

    struct CronEngine {
        calls: AtomicUsize,
        create: String,
        retry_errors: bool,
    }
    impl Engine for CronEngine {
        fn turn(&self, _prompt: &str, conversation_id: Option<&str>) -> Result<Turn, String> {
            let call = self.calls.fetch_add(1, Ordering::Relaxed);
            // The resumed retry path tries the engine twice, then
            // attempts a fresh conversation once. All three must fail here.
            if self.retry_errors && (2..=4).contains(&call) {
                return Err("fixture retry engine failure".into());
            }
            Ok(Turn {
                response: match call {
                    0 => self.create.clone(),
                    1 => String::new(),
                    _ => "The worker is making progress.".into(),
                },
                conversation_id: Some(conversation_id.unwrap_or("cron-gate-conversation").into()),
                served_model: None,
            })
        }
    }

    for retry_errors in [false, true] {
        let f = Fixture::new();
        let engine = CronEngine {
            calls: AtomicUsize::new(0),
            create: format!("AGENT_TOOL_CALL {}", json!({"tool":"tmux_create","args":f.args})),
            retry_errors,
        };
        let transport = MockTransport::default();
        let mut app = App::new(f.app.config_snapshot(), engine, transport.clone()).unwrap();
        app.gate = f.app.gate.clone();
        app.tmux = f.app.tmux.clone();
        app.engine_retry_delay = std::time::Duration::ZERO;
        let result = app.handle_secondary_cron("secondary-cron", "", "Start the fixture task.");
        assert_eq!(result.is_err(), retry_errors, "{result:?}");
        assert_eq!(app.engine.calls.load(Ordering::Relaxed), if retry_errors { 5 } else { 3 });
        let entry = app.supervision().get("secondary-cron").cloned().expect("created session retained");
        assert_eq!(entry.sessions, ["agent-demo-lane"]);
        assert_eq!(entry.channel, "");
        let saved: Value = serde_json::from_str(
            &fs::read_to_string(app.config().state_dir().join("supervision.json")).unwrap(),
        ).unwrap();
        assert_eq!(saved["secondary-cron"]["sessions"], json!(["agent-demo-lane"]));
        assert!(transport.posted().is_empty(), "cron has no Slack destination");

        fs::write(f.root.join("fake-tmux-state/agent-demo-lane.pane"),
            "new progress\ncompleted work\nfooter 1\nfooter 2\nfooter 3").unwrap();
        assert_eq!(app.heartbeat_for_key("secondary-cron", rust_supervisor_prototype::state::now_ms()),
            Some(Decision::Turn), "changed worker screen earns supervision turn");
        assert!(transport.posted().is_empty(), "supervision also has no Slack destination");
        assert!(app.supervision().contains_key("secondary-cron"));
    }
}
