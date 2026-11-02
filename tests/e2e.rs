//! End-to-end smoke tests: mock Slack transport in, mock engine script
//! as the "engine", a real local tmux session as the worker. No live
//! services, no real Slack, no real tokens anywhere.

use rust_supervisor_prototype::app::App;
use rust_supervisor_prototype::engine::{CommandEngine, Engine, MockEngine};
use rust_supervisor_prototype::render::{plan_post, PostPlan};
use rust_supervisor_prototype::state::Config;
use rust_supervisor_prototype::tmux::Tmux;
use rust_supervisor_prototype::transport::{MockTransport, Outgoing};
use std::fs;
use std::io::Write;

fn temp_root(tag: &str) -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(format!("rs-proto-e2e-{tag}-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    dir
}

fn tmux_available() -> bool {
    // The binary existing is not enough: a sandbox can block the tmux
    // socket. Probe with a real create/kill instead.
    Tmux::new("rsproto").probe()
}

#[test]
fn mock_loop_posts_markdown_block_and_persists_conversation() {
    let dir = temp_root("loop");
    let cfg = Config::from_env(dir.clone());
    let engine = MockEngine {
        reply: "Here you go:\n\n| a | b |\n| --- | --- |\n| 1 | 2 |".to_string(),
    };
    let transport = MockTransport::default();
    let app = App::new(cfg, engine, transport.clone()).unwrap();
    app.handle_user_message("dm:E2E", "C0E2E", None, "table please").unwrap();
    let posted = transport.posted();
    assert_eq!(posted.len(), 1);
    match &posted[0] {
        Outgoing::Message { markdown: Some(md), text, .. } => {
            assert!(md.contains("| a | b |"), "markdown block keeps the pipes");
            assert!(!text.contains('|'), "fallback text is the converted form");
        }
        other => panic!("expected a markdown-block message, got {other:?}"),
    }
    let saved = fs::read_to_string(dir.join("state/conversations.json")).unwrap();
    assert!(saved.contains("dm:E2E"), "conversation id persisted");
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn command_engine_script_reply_flows_through_the_boundary() {
    // The engine is a shell script that ignores its stdin prompt and
    // prints a canned reply containing a table — the same shape a real
    // engine CLI's stdout would take, without any real engine.
    let dir = temp_root("engine");
    fs::create_dir_all(&dir).unwrap();
    let script = dir.join("mock-engine.sh");
    {
        let mut f = fs::File::create(&script).unwrap();
        writeln!(f, "#!/bin/sh").unwrap();
        writeln!(f, "cat > /dev/null").unwrap();
        writeln!(f, "printf '%s\\n' 'Audit:' '' '| a | b |' '| --- | --- |' '| 1 | 2 |'").unwrap();
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&script, fs::Permissions::from_mode(0o755)).unwrap();
    }
    let engine = CommandEngine { program: "sh".to_string(), args: vec![script.to_string_lossy().into_owned()] };
    let turn = engine
        .turn("prompt goes to stdin", None)
        .expect("mock engine script runs");
    assert!(matches!(plan_post(turn.response.trim()), PostPlan::MarkdownBlock { .. }));
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn real_tmux_session_as_worker() {
    if !tmux_available() {
        eprintln!("SKIP: no tmux binary on this machine");
        return;
    }
    let t = Tmux::new("rsproto");
    let session = t.sanitize_session_name("e2e-worker");
    let _ = t.kill(&session);
    t.create(&session, "/tmp", "sleep 30").unwrap();
    assert!(t.exists(&session), "worker session exists");
    assert!(t.capture(&session, 10).is_ok(), "worker pane captures");
    t.send(&session, "echo hi").unwrap();
    t.kill(&session).unwrap();
    assert!(!t.exists(&session), "worker session killed");
}
