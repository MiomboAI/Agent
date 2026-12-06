//! Real-process integration tests for Layer 0 promotion, graceful reload, and automatic rollback.

use agent::boot::promote_binary;
use agent::ctl::trigger_reload;
use agent::store::{create_private_dirs, now_ms, Address, Layout, ThreadStore};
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
        "agent-v3-boot-{tag}-{}-{}",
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
                    if Some(pid) != avoid_pid {
                        return pid;
                    }
                }
            }
        }
        thread::sleep(Duration::from_millis(30));
    }
    panic!("timed out waiting for READY pid (avoid={avoid_pid:?})");
}

struct ChildGuard(Child);

impl Drop for ChildGuard {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[test]
fn layer0_promotes_and_rolls_back_crashing_binary_with_stderr_report() {
    let layout = temp_layout("crash-rollback");
    let bin = agent_bin();
    let child = Command::new(&bin)
        .args(["boot", "--mock"])
        .env("AGENT_ROOT", layout.root())
        .env("AGENT_BOOT_READY_TIMEOUT_SECS", "2")
        .env("AGENT_BOOT_MIN_UPTIME_SECS", "1")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn boot");
    let _guard = ChildGuard(child);

    let pid1 = wait_for_pid(&layout, None, Duration::from_secs(5));
    let notify = Address::system("boot");

    // 1. Valid promote + continuation note.
    promote_binary(&layout, &bin, notify.clone(), Some("clean upgrade ok")).expect("promote");
    trigger_reload(&layout).expect("reload");
    let pid2 = wait_for_pid(&layout, Some(pid1), Duration::from_secs(5));
    assert_ne!(pid1, pid2);

    let reply_path = ThreadStore::new(layout.threads_dir()).last_reply_path(&notify);
    let deadline = Instant::now() + Duration::from_secs(4);
    let mut saw_note = false;
    while Instant::now() < deadline {
        if fs::read_to_string(&reply_path)
            .map(|s| s.contains("clean upgrade ok"))
            .unwrap_or(false)
        {
            saw_note = true;
            break;
        }
        thread::sleep(Duration::from_millis(30));
    }
    assert!(saw_note, "expected new kernel to process continuation note");

    // 2. Promote broken binary -> automatic rollback + stderr report.
    let broken = layout.root().join("broken.sh");
    fs::write(
        &broken,
        "#!/bin/sh\necho 'simulated boot panic!' >&2\nexit 1\n",
    )
    .expect("write");
    fs::set_permissions(&broken, fs::Permissions::from_mode(0o700)).expect("chmod");
    let good_before = fs::read_link(layout.current_bin()).expect("good link");

    promote_binary(&layout, &broken, notify.clone(), None).expect("promote broken");
    let _ = fs::remove_file(&reply_path);
    trigger_reload(&layout).expect("reload 2");

    let pid3 = wait_for_pid(&layout, Some(pid2), Duration::from_secs(6));
    assert_ne!(pid2, pid3);
    assert_eq!(
        fs::read_link(layout.current_bin()).expect("restored"),
        good_before
    );

    let deadline = Instant::now() + Duration::from_secs(4);
    let mut saw_err = false;
    while Instant::now() < deadline {
        if fs::read_to_string(&reply_path)
            .map(|s| s.contains("simulated boot panic!"))
            .unwrap_or(false)
        {
            saw_err = true;
            break;
        }
        thread::sleep(Duration::from_millis(30));
    }
    assert!(
        saw_err,
        "expected restored kernel to receive rollback stderr"
    );

    drop(_guard);
    let _ = fs::remove_dir_all(layout.root());
}

#[test]
fn layer0_rolls_back_hung_binary_and_ctl_promote_guards_selftest() {
    let layout = temp_layout("hung-selftest");
    let bin = agent_bin();

    // Candidate failing selftest must be rejected by `agent ctl promote`.
    let bad = layout.root().join("bad-self.sh");
    fs::write(&bad, "#!/bin/sh\necho 'bad selftest' >&2\nexit 2\n").expect("write");
    fs::set_permissions(&bad, fs::Permissions::from_mode(0o700)).expect("chmod");
    let out = Command::new(&bin)
        .args(["ctl", "promote"])
        .arg(&bad)
        .env("AGENT_ROOT", layout.root())
        .output()
        .expect("promote");
    assert!(!out.status.success());
    assert!(String::from_utf8_lossy(&out.stderr).contains("candidate selftest failed"));

    let child = Command::new(&bin)
        .args(["boot", "--mock"])
        .env("AGENT_ROOT", layout.root())
        .env("AGENT_BOOT_READY_TIMEOUT_SECS", "1")
        .env("AGENT_BOOT_MIN_UPTIME_SECS", "1")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn");
    let _guard = ChildGuard(child);
    let pid1 = wait_for_pid(&layout, None, Duration::from_secs(5));

    let hung = layout.root().join("hung.sh");
    fs::write(
        &hung,
        "#!/bin/sh\necho 'hanging boot forever' >&2\nsleep 30\n",
    )
    .expect("write");
    fs::set_permissions(&hung, fs::Permissions::from_mode(0o700)).expect("chmod");
    let good = fs::read_link(layout.current_bin()).expect("good");
    let notify = Address::system("boot");
    promote_binary(&layout, &hung, notify.clone(), None).expect("promote hung");
    trigger_reload(&layout).expect("reload");

    let pid2 = wait_for_pid(&layout, Some(pid1), Duration::from_secs(6));
    assert_ne!(pid1, pid2);
    assert_eq!(fs::read_link(layout.current_bin()).expect("restored"), good);

    let reply_path = ThreadStore::new(layout.threads_dir()).last_reply_path(&notify);
    let deadline = Instant::now() + Duration::from_secs(4);
    let mut saw_hang = false;
    while Instant::now() < deadline {
        if fs::read_to_string(&reply_path)
            .map(|s| s.contains("hanging boot forever"))
            .unwrap_or(false)
        {
            saw_hang = true;
            break;
        }
        thread::sleep(Duration::from_millis(30));
    }
    assert!(saw_hang, "expected rollback report after READY timeout");

    drop(_guard);
    let _ = fs::remove_dir_all(layout.root());
}
