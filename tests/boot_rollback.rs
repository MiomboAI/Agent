//! Real-process integration tests for Layer 0 promotion, graceful reload, and automatic rollback.

use agent::boot::promote_binary;
use agent::bus::send_ctl;
use agent::protocol::{Address, CtlOp};
use agent::store::{create_private_dirs, now_ms, Layout, ThreadStore};
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::thread;
use std::time::{Duration, Instant};

fn agent_bin() -> PathBuf {
    PathBuf::from(env!("CARGO_BIN_EXE_agent"))
}

fn temp_layout(tag: &str) -> Layout {
    let dir = std::env::temp_dir().join(format!(
        "agent-v2-boot-{tag}-{}-{}",
        std::process::id(),
        now_ms()
    ));
    let _ = fs::remove_dir_all(&dir);
    create_private_dirs(&dir).expect("temp dir");
    Layout::new(dir)
}

fn wait_for_pid(layout: &Layout, avoid_pid: Option<u64>, timeout: Duration) -> u64 {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if let Ok(raw) = fs::read_to_string(layout.ready_path()) {
            if let Ok(val) = serde_json::from_str::<serde_json::Value>(&raw) {
                if let Some(pid) = val.get("pid").and_then(serde_json::Value::as_u64) {
                    if Some(pid) != avoid_pid
                        && send_ctl(&layout.socket_path(), CtlOp::Status).is_ok()
                    {
                        return pid;
                    }
                }
            }
        }
        thread::sleep(Duration::from_millis(40));
    }
    panic!("timed out waiting for healthy kernel (avoid_pid={avoid_pid:?})");
}

struct ChildGuard(Child);

impl Drop for ChildGuard {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[test]
fn layer0_promotes_gracefully_and_rolls_back_crashing_binary_with_report() {
    let layout = temp_layout("rollback");
    let bin = agent_bin();

    // Launch Layer 0 watchdog (`agent boot --mock`) with fast timeouts for tests.
    let child = Command::new(&bin)
        .args(["boot", "--mock"])
        .env("AGENT_ROOT", layout.root())
        .env("AGENT_BOOT_READY_TIMEOUT_SECS", "2")
        .env("AGENT_BOOT_MIN_UPTIME_SECS", "1")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn agent boot");
    let _guard = ChildGuard(child);

    let pid1 = wait_for_pid(&layout, None, Duration::from_secs(6));
    let notify = Address::system("boot");

    // 1. Promote a valid binary with a post-reload continuation note and reload.
    promote_binary(&layout, &bin, notify.clone(), Some("upgraded cleanly")).expect("promote valid");
    let reload = send_ctl(&layout.socket_path(), CtlOp::Reload).expect("reload 1");
    assert!(reload.ok);

    let pid2 = wait_for_pid(&layout, Some(pid1), Duration::from_secs(6));
    assert_ne!(pid1, pid2);

    // Confirm the post-reload continuation note was processed by the new kernel.
    let reply_path = ThreadStore::new(layout.threads_dir()).last_reply_path(&notify);
    let deadline = Instant::now() + Duration::from_secs(5);
    let mut continuation_seen = false;
    while Instant::now() < deadline {
        if let Ok(text) = fs::read_to_string(&reply_path) {
            if text.contains("upgraded cleanly") {
                continuation_seen = true;
                break;
            }
        }
        thread::sleep(Duration::from_millis(40));
    }
    assert!(
        continuation_seen,
        "expected new kernel to process continuation note"
    );

    // 2. Promote a broken binary that panics before READY and trigger reload.
    let broken = layout.root().join("broken-agent.sh");
    fs::write(
        &broken,
        "#!/bin/sh\necho 'simulated self-mod boot panic!' >&2\nexit 1\n",
    )
    .expect("write broken");
    fs::set_permissions(&broken, fs::Permissions::from_mode(0o700)).expect("chmod");

    let good_before = fs::read_link(layout.current_bin()).expect("current target before break");
    promote_binary(&layout, &broken, notify.clone(), None).expect("promote broken");
    let _ = fs::remove_file(&reply_path);
    let reload2 = send_ctl(&layout.socket_path(), CtlOp::Reload).expect("reload 2");
    assert!(reload2.ok);

    // Layer 0 should detect the crash, revert bin/current to good_before, restart it,
    // and inject the rollback report containing stderr into state/inbox/.
    let pid3 = wait_for_pid(&layout, Some(pid2), Duration::from_secs(8));
    assert_ne!(pid2, pid3);
    assert_eq!(
        fs::read_link(layout.current_bin()).expect("restored link"),
        good_before,
        "bin/current must revert to last known-good release"
    );

    let deadline = Instant::now() + Duration::from_secs(5);
    let mut rollback_reported = false;
    while Instant::now() < deadline {
        if let Ok(text) = fs::read_to_string(&reply_path) {
            if text.contains("simulated self-mod boot panic!") {
                rollback_reported = true;
                break;
            }
        }
        thread::sleep(Duration::from_millis(40));
    }
    assert!(
        rollback_reported,
        "expected restored kernel to receive rollback stderr report"
    );

    drop(_guard);
    let _ = fs::remove_dir_all(layout.root());
}

#[test]
fn layer0_rolls_back_hung_binary_that_misses_ready_timeout_and_ctl_promote_guards_selftest() {
    let layout = temp_layout("hung-ready");
    let bin = agent_bin();

    // Verify `agent ctl promote` blocks a candidate binary whose `selftest` fails.
    let bad_selftest = layout.root().join("bad-selftest.sh");
    fs::write(
        &bad_selftest,
        "#!/bin/sh\necho 'selftest boom' >&2\nexit 2\n",
    )
    .expect("write");
    fs::set_permissions(&bad_selftest, fs::Permissions::from_mode(0o700)).expect("chmod");
    let out = Command::new(&bin)
        .args(["ctl", "promote"])
        .arg(&bad_selftest)
        .env("AGENT_ROOT", layout.root())
        .output()
        .expect("run ctl promote");
    assert!(
        !out.status.success(),
        "promote without --skip-selftest must reject failing binary"
    );
    assert!(
        String::from_utf8_lossy(&out.stderr).contains("candidate selftest failed"),
        "expected selftest error message"
    );

    // Boot healthy Layer 0 with 1s ready timeout.
    let child = Command::new(&bin)
        .args(["boot", "--mock"])
        .env("AGENT_ROOT", layout.root())
        .env("AGENT_BOOT_READY_TIMEOUT_SECS", "1")
        .env("AGENT_BOOT_MIN_UPTIME_SECS", "1")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn boot");
    let _guard = ChildGuard(child);
    let pid1 = wait_for_pid(&layout, None, Duration::from_secs(5));

    // Promote a binary that hangs without ever writing run/ready.
    let hung = layout.root().join("hung-agent.sh");
    fs::write(&hung, "#!/bin/sh\necho 'hanging forever' >&2\nsleep 30\n").expect("write hung");
    fs::set_permissions(&hung, fs::Permissions::from_mode(0o700)).expect("chmod");
    let good_before = fs::read_link(layout.current_bin()).expect("good link");

    let notify = Address::system("boot");
    promote_binary(&layout, &hung, notify.clone(), None).expect("promote hung");
    assert!(
        send_ctl(&layout.socket_path(), CtlOp::Reload)
            .expect("reload")
            .ok
    );

    // Layer 0 should kill the hung child after 1s, roll back, and report timeout.
    let pid2 = wait_for_pid(&layout, Some(pid1), Duration::from_secs(8));
    assert_ne!(pid1, pid2);
    assert_eq!(
        fs::read_link(layout.current_bin()).expect("restored"),
        good_before
    );

    let reply_path = ThreadStore::new(layout.threads_dir()).last_reply_path(&notify);
    let deadline = Instant::now() + Duration::from_secs(5);
    let mut saw_hang_stderr = false;
    while Instant::now() < deadline {
        if let Ok(text) = fs::read_to_string(&reply_path) {
            if text.contains("hanging forever") {
                saw_hang_stderr = true;
                break;
            }
        }
        thread::sleep(Duration::from_millis(40));
    }
    assert!(
        saw_hang_stderr,
        "expected rollback report after READY timeout"
    );

    drop(_guard);
    let _ = fs::remove_dir_all(layout.root());
}

#[test]
fn selftest_ignores_inherited_agent_sock_and_preserves_live_socket() {
    let layout = temp_layout("selftest-isolation");
    let bin = agent_bin();
    let sentinel = layout.socket_path();
    fs::create_dir_all(sentinel.parent().expect("parent")).expect("dir");
    fs::write(&sentinel, b"live-socket-sentinel").expect("write sentinel");

    let out = Command::new(&bin)
        .arg("selftest")
        .env("AGENT_ROOT", layout.root())
        .env("AGENT_SOCK", &sentinel)
        .output()
        .expect("run selftest");
    assert!(
        out.status.success(),
        "selftest failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(String::from_utf8_lossy(&out.stdout).contains("SELFTEST_OK"));
    assert_eq!(
        fs::read(&sentinel).expect("sentinel must still exist"),
        b"live-socket-sentinel"
    );

    let _ = fs::remove_dir_all(layout.root());
}
