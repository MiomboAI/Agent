//! Per-engine adapter tests against fake engine CLIs: shell scripts
//! that record their argv and print canned output in the real CLI's
//! shape, driven through the real subprocess path (`CliEngine` with
//! a binary override) — the same harness shape as the fake-`muse`
//! tests in `live_supervisor.rs`. No real engine, token, or network
//! is involved.

use rust_supervisor_prototype::engine::{CliEngine, Engine, Slot};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

fn write_script(dir: &Path, name: &str, body: &str) -> PathBuf {
    static SEQ: AtomicUsize = AtomicUsize::new(0);
    std::fs::create_dir_all(dir).expect("script dir");
    // Unique install path per call (pid + sequence): a recycled pid
    // from an earlier test run can otherwise leave a same-named
    // script executing or open, and spawning it fails ETXTBSY.
    let unique = format!("{name}-{}-{}", std::process::id(), SEQ.fetch_add(1, Ordering::Relaxed));
    let path = dir.join(&unique);
    let tmp = dir.join(format!("{unique}.tmp"));
    std::fs::write(&tmp, body).expect("write script");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&tmp, std::fs::Permissions::from_mode(0o755)).expect("chmod script");
    }
    std::fs::rename(&tmp, &path).expect("install script");
    // Settle: this sandbox's /tmp can answer ETXTBSY to an exec
    // issued the instant after the rename, under parallel load.
    std::thread::sleep(Duration::from_millis(25));
    path
}

/// One engine turn, retrying only the sandbox's transient
/// ETXTBSY-on-exec of a just-installed fake script (observed under
/// parallel test load; the product code correctly surfaces it).
fn run_turn(engine: &CliEngine, prompt: &str, cid: Option<&str>) -> Result<rust_supervisor_prototype::engine::Turn, String> {
    let mut last: Option<String> = None;
    for _ in 0..40 {
        match engine.turn(prompt, cid) {
            Ok(t) => return Ok(t),
            Err(e) if e.contains("Text file busy") => {
                last = Some(e);
                std::thread::sleep(Duration::from_millis(50));
            }
            Err(e) => return Err(e),
        }
    }
    Err(last.unwrap_or_else(|| "unreachable".to_string()))
}

fn test_dir(tag: &str) -> PathBuf {
    std::env::temp_dir().join(format!("rs-engines-{tag}-{}", std::process::id()))
}

fn engine_with(kind: &str, slot: Slot, dir: &Path, script: &Path) -> CliEngine {
    let mut engine = CliEngine::new(kind, slot, dir.to_path_buf());
    engine.bin_override = Some(script.to_string_lossy().into_owned());
    engine
}

fn recorded_argv(path: &Path) -> Vec<String> {
    std::fs::read_to_string(path)
        .expect("argv log")
        .lines()
        .map(str::to_string)
        .collect()
}

/* ---------------- codex ---------------- */

#[test]
fn codex_against_fake_codex_script() {
    let dir = test_dir("codex");
    let argv_log = dir.join("argv.txt");
    let stdin_log = dir.join("stdin.txt");
    // The fake codex: records argv, drains stdin to a file (proving
    // the adapter closed it — a live pipe would block `cat` until
    // the turn timed out), prints codex-shaped JSONL.
    let script = write_script(
        &dir,
        "fake-codex",
        &format!(
            "#!/bin/sh\nprintf '%s\\n' \"$@\" > '{}'\ncat > '{}'\nprintf '%s\\n' '{{\"type\":\"thread.started\",\"thread_id\":\"fake-thread-1\"}}' '{{\"type\":\"item.completed\",\"item\":{{\"type\":\"agent_message\",\"text\":\"codex fake reply\"}}}}'\n",
            argv_log.display(),
            stdin_log.display()
        ),
    );
    let mut slot = Slot::new("gpt-6.1-sol", "");
    slot.service_tier = "fast".to_string();
    let engine = engine_with("codex", slot, &dir, &script);
    let turn = run_turn(&engine, "hello codex", None).expect("fake codex turn");
    assert_eq!(turn.response, "codex fake reply");
    assert_eq!(turn.conversation_id.as_deref(), Some("fake-thread-1"));
    assert_eq!(
        recorded_argv(&argv_log),
        vec!["exec", "--json", "--skip-git-repo-check", "-m", "gpt-6.1-sol", "-s", "read-only", "-c", "service_tier=\"fast\"", "hello codex"]
    );
    assert_eq!(std::fs::read_to_string(&stdin_log).unwrap_or_default(), "", "stdin must be closed (immediate EOF)");
    // Resume: the thread id goes back as `exec resume <id>`.
    let turn2 = run_turn(&engine, "again", Some("fake-thread-1")).expect("resumed turn");
    assert_eq!(turn2.response, "codex fake reply");
    let argv = recorded_argv(&argv_log);
    assert_eq!(&argv[..3], ["exec", "resume", "fake-thread-1"]);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn codex_failure_and_timeout_wording() {
    let dir = test_dir("codex-fail");
    let fail = write_script(&dir, "fail-codex", "#!/bin/sh\necho 'usage limit reached for account' 1>&2\nexit 3\n");
    let engine = engine_with("codex", Slot::new("gpt-6.1-sol", ""), &dir, &fail);
    let err = run_turn(&engine, "hi", None).expect_err("failing fake must error");
    assert!(err.starts_with("engine exited with code 3: "), "JS wording: {err}");
    assert!(err.contains("usage limit reached for account"), "stderr tail carried: {err}");

    // A shell-builtin busy loop: no external binary to fail to
    // start under parallel-test load, and it cannot exit early.
    let slow = write_script(&dir, "slow-codex", "#!/bin/sh\nwhile :; do :; done\n");
    let mut engine = engine_with("codex", Slot::new("gpt-6.1-sol", ""), &dir, &slow);
    engine.timeout = Duration::from_millis(400);
    let err = run_turn(&engine, "hi", None).expect_err("slow fake must time out");
    assert!(err.starts_with("engine timed out: "), "JS wording: {err}");
    let _ = std::fs::remove_dir_all(&dir);
}

/* ---------------- claude ---------------- */

#[test]
fn claude_against_fake_claude_script() {
    let dir = test_dir("claude");
    let argv_log = dir.join("argv.txt");
    let script = write_script(
        &dir,
        "fake-claude",
        &format!(
            "#!/bin/sh\nprintf '%s\\n' \"$@\" > '{}'\nprintf '%s\\n' '{{\"type\":\"result\",\"subtype\":\"success\",\"result\":\"claude fake reply\",\"session_id\":\"fake-sess-9\",\"modelUsage\":{{\"claude-sonnet-5-5\":{{}}}}}}'\n",
            argv_log.display()
        ),
    );
    let engine = engine_with("claude", Slot::new("claude-sonnet-5-5", "low"), &dir, &script);
    let turn = run_turn(&engine, "hello claude", None).expect("fake claude turn");
    assert_eq!(turn.response, "claude fake reply");
    assert_eq!(turn.conversation_id.as_deref(), Some("fake-sess-9"));
    assert_eq!(turn.served_model.as_deref(), Some("claude-sonnet-5-5"));
    assert_eq!(
        recorded_argv(&argv_log),
        vec!["-p", "hello claude", "--model", "claude-sonnet-5-5", "--output-format", "json", "--effort", "low"]
    );
    // Resume: --resume <session_id> after the effort flag.
    run_turn(&engine, "again", Some("fake-sess-9")).expect("resumed turn");
    let argv = recorded_argv(&argv_log);
    assert_eq!(&argv[argv.len() - 2..], ["--resume", "fake-sess-9"]);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn claude_error_shapes_from_fake() {
    let dir = test_dir("claude-fail");
    let no_result = write_script(&dir, "nr-claude", "#!/bin/sh\nprintf '%s\\n' '{\"type\":\"result\",\"subtype\":\"error_during_execution\"}'\n");
    let engine = engine_with("claude", Slot::new("claude-sonnet-5-5", ""), &dir, &no_result);
    let err = run_turn(&engine, "hi", None).expect_err("missing result must error");
    assert_eq!(err, "no result in claude output (subtype error_during_execution)");
    let garbage = write_script(&dir, "bad-claude", "#!/bin/sh\necho 'not json at all'\n");
    let engine = engine_with("claude", Slot::new("claude-sonnet-5-5", ""), &dir, &garbage);
    let err = run_turn(&engine, "hi", None).expect_err("garbage must error");
    assert_eq!(err, "no JSON object in claude output");
    let _ = std::fs::remove_dir_all(&dir);
}

/* ---------------- pi ---------------- */

#[test]
fn pi_against_fake_pi_script() {
    let dir = test_dir("pi");
    let argv_log = dir.join("argv.txt");
    let stdin_log = dir.join("stdin.txt");
    // Like pi, the fake drains stdin first: with anything but a
    // closed stdin this blocks and the turn times out instead of
    // answering (the JS adapter's load-bearing /dev/null stdin).
    let script = write_script(
        &dir,
        "fake-pi",
        &format!(
            "#!/bin/sh\nprintf '%s\\n' \"$@\" > '{}'\ncat > '{}'\nprintf '%s\\n' '{{\"type\":\"session\",\"id\":\"fake-pi-1\"}}' '{{\"type\":\"message_end\",\"message\":{{\"role\":\"assistant\",\"provider\":\"zai\",\"model\":\"glm-5.3\",\"thinkingLevel\":\"medium\",\"content\":[{{\"type\":\"text\",\"text\":\"pi fake reply\"}}]}}}}'\n",
            argv_log.display(),
            stdin_log.display()
        ),
    );
    let engine = engine_with("pi", Slot::new("zai/glm-5.3", "medium"), &dir, &script);
    let turn = run_turn(&engine, "hello pi", None).expect("fake pi turn");
    assert_eq!(turn.response, "pi fake reply");
    assert_eq!(turn.conversation_id.as_deref(), Some("fake-pi-1"));
    assert_eq!(turn.served_model.as_deref(), Some("glm-5.3"));
    assert_eq!(
        recorded_argv(&argv_log),
        vec!["-p", "--mode", "json", "--no-tools", "--model", "zai/glm-5.3:medium", "hello pi"]
    );
    assert_eq!(std::fs::read_to_string(&stdin_log).unwrap_or_default(), "", "stdin must be closed");
    run_turn(&engine, "again", Some("fake-pi-1")).expect("resumed turn");
    let argv = recorded_argv(&argv_log);
    assert!(argv.windows(2).any(|w| w == ["--session", "fake-pi-1"]), "resume argv: {argv:?}");
    // Exit 0 with no output at all is still an error (workdir note).
    let silent = write_script(&dir, "silent-pi", "#!/bin/sh\nexit 0\n");
    let engine = engine_with("pi", Slot::new("zai/glm-5.3-flash", ""), &dir, &silent);
    let err = run_turn(&engine, "hi", Some("fake-pi-1")).expect_err("silent success must error");
    assert_eq!(err, "no assistant reply in pi output (session/workdir mismatch?)");
    let _ = std::fs::remove_dir_all(&dir);
}

/* ---------------- grok ---------------- */

#[test]
fn grok_against_fake_grok_script() {
    let dir = test_dir("grok");
    let argv_log = dir.join("argv.txt");
    let script = write_script(
        &dir,
        "fake-grok",
        &format!(
            "#!/bin/sh\nprintf '%s\\n' \"$@\" > '{}'\nprintf '%s\\n' '{{\"text\":\"grok fake reply\",\"sessionId\":\"fake-grok-1\",\"modelUsage\":{{\"grok-4.7-build\":{{}}}}}}'\n",
            argv_log.display()
        ),
    );
    let engine = engine_with("grok", Slot::new("grok-4.7", "max"), &dir, &script);
    let turn = run_turn(&engine, "hello grok", None).expect("fake grok turn");
    assert_eq!(turn.response, "grok fake reply");
    assert_eq!(turn.conversation_id.as_deref(), Some("fake-grok-1"));
    assert_eq!(turn.served_model.as_deref(), Some("grok-4.7-build"), "served id, not the requested one");
    assert_eq!(
        recorded_argv(&argv_log),
        vec!["--always-approve", "-p", "hello grok", "-m", "grok-4.7", "--output-format", "json", "--reasoning-effort", "xhigh"]
    );
    run_turn(&engine, "again", Some("fake-grok-1")).expect("resumed turn");
    let argv = recorded_argv(&argv_log);
    assert_eq!(&argv[..3], ["--always-approve", "--resume", "fake-grok-1"]);
    let _ = std::fs::remove_dir_all(&dir);
}

/* ---------------- kimi ---------------- */

#[test]
fn kimi_against_fake_kimi_script() {
    let dir = test_dir("kimi");
    let argv_log = dir.join("argv.txt");
    let script = write_script(
        &dir,
        "fake-kimi",
        &format!(
            "#!/bin/sh\nprintf '%s\\n' \"$@\" > '{}'\nprintf '%s\\n' '{{\"role\":\"assistant\",\"content\":\"kimi fake \"}}' '{{\"role\":\"assistant\",\"content\":\"reply\"}}' '{{\"type\":\"session.resume_hint\",\"session_id\":\"fake-kimi-1\"}}'\n",
            argv_log.display()
        ),
    );
    let engine = engine_with("kimi", Slot::new("kimi-code/k3", ""), &dir, &script);
    let turn = run_turn(&engine, "hello kimi", None).expect("fake kimi turn");
    assert_eq!(turn.response, "kimi fake reply", "streamed content appended");
    assert_eq!(turn.conversation_id.as_deref(), Some("fake-kimi-1"));
    assert_eq!(
        recorded_argv(&argv_log),
        vec!["-p", "hello kimi", "-m", "kimi-code/k3", "--output-format", "stream-json"]
    );
    run_turn(&engine, "again", Some("fake-kimi-1")).expect("resumed turn");
    let argv = recorded_argv(&argv_log);
    assert_eq!(&argv[argv.len() - 2..], ["-S", "fake-kimi-1"]);
    let _ = std::fs::remove_dir_all(&dir);
}

/* ---------------- agy ---------------- */

#[test]
fn agy_against_fake_agy_script() {
    let dir = test_dir("agy");
    let argv_log = dir.join("argv.txt");
    let cwd_log = dir.join("cwd.txt");
    let script = write_script(
        &dir,
        "fake-agy",
        &format!(
            "#!/bin/sh\nprintf '%s\\n' \"$@\" > '{}'\npwd > '{}'\nprintf '%s\\n' '{{\"status\":\"SUCCESS\",\"response\":\"agy fake reply\",\"conversation_id\":\"fake-conv-1\"}}'\n",
            argv_log.display(),
            cwd_log.display()
        ),
    );
    // The engine's home workdir is `dir`; the turn is asked to run
    // in a per-thread dir — agy must ignore it (JS runs agy in the
    // runtime dir always).
    let engine = engine_with("agy", Slot::new("gemini-3.8-flash-high", ""), &dir, &script);
    let thread_dir = dir.join("threads/dm_X");
    let turn = {
        let mut last = None;
        let mut result = None;
        for _ in 0..40 {
            match engine.turn_in("hello agy", None, rust_supervisor_prototype::engine::TurnSlot::Conversation, &thread_dir) {
                Ok(t) => {
                    result = Some(t);
                    break;
                }
                Err(e) if e.contains("Text file busy") => {
                    last = Some(e);
                    std::thread::sleep(Duration::from_millis(50));
                }
                Err(e) => panic!("fake agy turn: {e}"),
            }
        }
        result.unwrap_or_else(|| panic!("fake agy turn: {}", last.unwrap_or_default()))
    };
    assert_eq!(turn.response, "agy fake reply");
    assert_eq!(turn.conversation_id.as_deref(), Some("fake-conv-1"));
    assert_eq!(
        recorded_argv(&argv_log),
        vec!["--model", "gemini-3.8-flash-high", "--dangerously-skip-permissions", "--disable-slash-commands", "--output-format", "json", "--print=hello agy"]
    );
    let cwd = std::fs::read_to_string(&cwd_log).expect("cwd log");
    assert_eq!(
        std::fs::canonicalize(cwd.trim()).expect("canonical cwd"),
        std::fs::canonicalize(&dir).expect("canonical dir"),
        "agy runs in the runtime dir, not the thread dir"
    );
    run_turn(&engine, "again", Some("fake-conv-1")).expect("resumed turn");
    let argv = recorded_argv(&argv_log);
    assert!(argv.iter().any(|arg| arg == "--dangerously-skip-permissions"));
    assert!(!argv.iter().any(|arg| arg == "--sandbox"));
    assert!(argv.windows(2).any(|w| w == ["--conversation", "fake-conv-1"]), "resume argv: {argv:?}");
    assert_eq!(argv.last().map(String::as_str), Some("--print=again"));
    // A non-SUCCESS status is the transient-failure shape the
    // fallback retry exists for; here it must surface verbatim.
    let failing = write_script(&dir, "fail-agy", "#!/bin/sh\nprintf '%s\\n' '{\"status\":\"ERROR\",\"error\":\"backend hiccup\"}'\n");
    let engine = engine_with("agy", Slot::new("gemini-3.8-flash-high", ""), &dir, &failing);
    let err = run_turn(&engine, "hi", None).expect_err("ERROR status must error");
    assert_eq!(err, "agy status ERROR: backend hiccup");
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn unknown_engine_kind_errors_before_spawn() {
    let dir = test_dir("unknown");
    let engine = CliEngine::new("nope", Slot::default(), dir.clone());
    let err = run_turn(&engine, "hi", None).expect_err("unknown engine must error");
    assert_eq!(err, "unknown engine: nope (supported: agy, kimi, pi, claude, codex, grok, muse)");
    let _ = std::fs::remove_dir_all(&dir);
}
