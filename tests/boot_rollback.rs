//! Real-process integration tests for Layer 0 promotion, graceful reload, and automatic rollback.

use krill::boot::promote_binary;
use krill::ctl::trigger_reload;
use krill::store::{create_private_dirs, now_ms, Address, Layout, ThreadStore};
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::thread;
use std::time::{Duration, Instant};

fn agent_bin() -> PathBuf {
    PathBuf::from(env!("CARGO_BIN_EXE_krill"))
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
        .env("KRILL_ROOT", layout.root())
        .env("KRILL_BOOT_READY_TIMEOUT_SECS", "2")
        .env("KRILL_BOOT_MIN_UPTIME_SECS", "1")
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

    // Candidate failing selftest must be rejected by `krill ctl promote`.
    let bad = layout.root().join("bad-self.sh");
    fs::write(&bad, "#!/bin/sh\necho 'bad selftest' >&2\nexit 2\n").expect("write");
    fs::set_permissions(&bad, fs::Permissions::from_mode(0o700)).expect("chmod");
    let out = Command::new(&bin)
        .args(["ctl", "promote"])
        .arg(&bad)
        .env("KRILL_ROOT", layout.root())
        .output()
        .expect("promote");
    assert!(!out.status.success());
    assert!(String::from_utf8_lossy(&out.stderr).contains("candidate selftest failed"));

    let child = Command::new(&bin)
        .args(["boot", "--mock"])
        .env("KRILL_ROOT", layout.root())
        .env("KRILL_BOOT_READY_TIMEOUT_SECS", "1")
        .env("KRILL_BOOT_MIN_UPTIME_SECS", "1")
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

#[test]
fn ctl_check_and_promote_catch_broken_python_plugin_and_invalid_mcp_json() {
    let layout = temp_layout("ctl-check");
    let bin = agent_bin();

    // 1. Healthy workspace passes `krill ctl check`.
    let ok_out = Command::new(&bin)
        .args(["ctl", "check"])
        .env("KRILL_ROOT", layout.root())
        .output()
        .expect("ctl check");
    assert!(
        ok_out.status.success(),
        "expected healthy check to pass: stdout={} stderr={}",
        String::from_utf8_lossy(&ok_out.stdout),
        String::from_utf8_lossy(&ok_out.stderr)
    );
    let ok_json: serde_json::Value =
        serde_json::from_slice(&ok_out.stdout).expect("valid check json");
    assert_eq!(ok_json["ok"], true);
    assert_eq!(ok_json["selftest_ok"], true);
    assert!(
        ok_json["plugins_checked"].as_u64().unwrap_or(0) >= 10,
        "expected bundled python plugins checked, got {ok_json}"
    );

    // 2. Syntax-broken instance-local Python plugin + plugin-declared JSON config must fail BOTH `check` and `promote`!
    let bad_plugin_dir = layout.root().join("plugins").join("badtool");
    create_private_dirs(&bad_plugin_dir).expect("mkdir badtool");
    fs::write(
        bad_plugin_dir.join("plugin.json"),
        r#"{"name": "badtool", "kind": "tool", "config_files": ["badtool.json"]}"#,
    )
    .expect("manifest");
    let bad_ctl = bad_plugin_dir.join("ctl");
    fs::write(&bad_ctl, "#!/usr/bin/env python3\ndef oops(:\n    pass\n").expect("bad ctl");
    fs::set_permissions(&bad_ctl, fs::Permissions::from_mode(0o700)).expect("chmod");
    fs::write(layout.root().join("mcp.json"), "{ invalid json").expect("bad mcp.json");
    fs::write(layout.root().join("badtool.json"), "{ broken custom").expect("bad badtool.json");

    let fail_check = Command::new(&bin)
        .args(["ctl", "check"])
        .env("KRILL_ROOT", layout.root())
        .output()
        .expect("failing ctl check");
    assert!(!fail_check.status.success());
    let fail_stderr = String::from_utf8_lossy(&fail_check.stderr);
    assert!(
        fail_stderr.contains("badtool/ctl") && fail_stderr.contains("SyntaxError"),
        "expected badtool SyntaxError, got: {fail_stderr}"
    );
    assert!(
        fail_stderr.contains("mcp.json") && fail_stderr.contains("badtool.json"),
        "expected mcp.json and plugin-declared badtool.json errors, got: {fail_stderr}"
    );

    let fail_promote = Command::new(&bin)
        .args(["ctl", "promote"])
        .arg(&bin)
        .args(["--no-reload"])
        .env("KRILL_ROOT", layout.root())
        .output()
        .expect("blocked promote");
    assert!(!fail_promote.status.success());
    let prom_stderr = String::from_utf8_lossy(&fail_promote.stderr);
    assert!(
        prom_stderr.contains("pre-promote check failed") && prom_stderr.contains("badtool/ctl"),
        "expected promote blocked on broken plugin, got: {prom_stderr}"
    );
    assert!(
        !layout.current_bin().exists(),
        "promote must not swap bin/current when pre-promote check fails"
    );

    // 3. Fix all -> `krill ctl check` passes AND `krill ctl status` lists plugin-declared `badtool.json`!
    fs::write(&bad_ctl, "#!/usr/bin/env python3\nprint('ok')\n").expect("fix ctl");
    fs::write(layout.root().join("mcp.json"), r#"{"mcpServers": {}}"#).expect("fix mcp.json");
    fs::write(layout.root().join("badtool.json"), r#"{"enabled": true}"#)
        .expect("fix badtool.json");
    let fixed_check = Command::new(&bin)
        .args(["ctl", "check"])
        .env("KRILL_ROOT", layout.root())
        .output()
        .expect("fixed ctl check");
    assert!(
        fixed_check.status.success(),
        "expected fixed check to pass: stderr={}",
        String::from_utf8_lossy(&fixed_check.stderr)
    );
    let status_out = Command::new(&bin)
        .args(["ctl", "status"])
        .env("KRILL_ROOT", layout.root())
        .output()
        .expect("ctl status");
    let status_json: serde_json::Value =
        serde_json::from_slice(&status_out.stdout).expect("status json");
    assert!(
        status_json["workspace"]["files"]
            .as_array()
            .is_some_and(|a| a.iter().any(|f| f == "badtool.json")),
        "expected plugin-declared badtool.json in status workspace.files, got {status_json}"
    );

    // 4. Non-executable declared entrypoint must fail `ctl check` and give a chmod hint on `ctl <tool>`,
    //    and omitting a tool plugin prefix must suggest the owning plugin from plugin.json `commands`!
    fs::write(
        bad_plugin_dir.join("plugin.json"),
        r#"{"name": "badtool", "kind": "tool", "entrypoints": {"ctl": "ctl"}, "commands": ["frobnicate"], "config_files": ["badtool.json"]}"#,
    )
    .expect("manifest with entrypoints+commands");
    fs::set_permissions(&bad_ctl, fs::Permissions::from_mode(0o644)).expect("non-exec");

    let non_exec_check = Command::new(&bin)
        .args(["ctl", "check"])
        .env("KRILL_ROOT", layout.root())
        .output()
        .expect("non-exec ctl check");
    assert!(!non_exec_check.status.success());
    assert!(
        String::from_utf8_lossy(&non_exec_check.stderr).contains("not executable"),
        "expected non-executable error from ctl check, got: {}",
        String::from_utf8_lossy(&non_exec_check.stderr)
    );

    let non_exec_call = Command::new(&bin)
        .args(["ctl", "badtool", "frobnicate"])
        .env("KRILL_ROOT", layout.root())
        .output()
        .expect("non-exec call");
    assert!(!non_exec_call.status.success());
    assert!(
        String::from_utf8_lossy(&non_exec_call.stderr).contains("chmod +x"),
        "expected chmod +x hint, got: {}",
        String::from_utf8_lossy(&non_exec_call.stderr)
    );

    let hint_out = Command::new(&bin)
        .args(["ctl", "frobnicate"])
        .env("KRILL_ROOT", layout.root())
        .output()
        .expect("subcmd hint");
    assert!(!hint_out.status.success());
    let hint_err = String::from_utf8_lossy(&hint_out.stderr);
    assert!(
        hint_err.contains("krill ctl badtool frobnicate") && hint_err.contains("Tool plugins"),
        "expected plugin-agnostic subcommand hint + tool listing, got: {hint_err}"
    );

    let _ = fs::remove_dir_all(layout.root());
}

#[test]
fn layer0_supervises_daemons_restarts_on_ctl_and_reconciles_daemons_json() {
    let layout = temp_layout("daemons");
    let bin = agent_bin();
    let ddir = layout.root().join("plugins").join("echod");
    create_private_dirs(&ddir).expect("mkdir echod");
    fs::write(
        ddir.join("plugin.json"),
        r#"{"name":"echod","kind":"tool","entrypoints":{"listen":"listen"}}"#,
    )
    .expect("manifest");
    let listen = ddir.join("listen");
    fs::write(
        &listen,
        "#!/usr/bin/env python3\nimport os, signal, sys, time\nfrom pathlib import Path\n\
         root = Path(os.environ['KRILL_ROOT'])\n\
         (root / 'run' / 'echod.pid').write_text(str(os.getpid()))\n\
         print('echod started', os.getpid(), flush=True)\n\
         stop = False\n\
         def _h(*_a):\n    global stop\n    stop = True\n\
         signal.signal(signal.SIGTERM, _h)\n\
         while not stop:\n    time.sleep(0.05)\n",
    )
    .expect("listen");
    fs::set_permissions(&listen, fs::Permissions::from_mode(0o755)).expect("chmod");
    fs::write(layout.daemons_config_path(), r#"{"daemons": ["echod"]}"#).expect("daemons.json");

    let boot_child = Command::new(&bin)
        .args(["boot", "--mock"])
        .env("KRILL_ROOT", layout.root())
        .env("KRILL_BOOT_READY_TIMEOUT_SECS", "5")
        .env("KRILL_BOOT_MIN_UPTIME_SECS", "1")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn krill boot");
    let _guard = ChildGuard(boot_child);
    let _ = wait_for_pid(&layout, None, Duration::from_secs(5));

    // Wait for `echod` daemon to come up under Layer 0 supervision.
    let deadline = Instant::now() + Duration::from_secs(6);
    let mut first_pid = None;
    while Instant::now() < deadline {
        let out = Command::new(&bin)
            .args(["ctl", "daemons"])
            .env("KRILL_ROOT", layout.root())
            .output()
            .expect("ctl daemons");
        if out.status.success() {
            if let Ok(v) = serde_json::from_slice::<serde_json::Value>(&out.stdout) {
                if let Some(d) = v["daemons"].as_array().and_then(|a| a.first()) {
                    if d["name"] == "echod" && d["status"] == "running" {
                        first_pid = d["pid"].as_u64();
                        if first_pid.is_some() {
                            break;
                        }
                    }
                }
            }
        }
        thread::sleep(Duration::from_millis(50));
    }
    let pid1 = first_pid.expect("expected echod daemon running under Layer 0");
    assert!(layout.logs_dir().join("echod.log").is_file());

    // Hot-restart `echod` via `krill ctl restart echod` -> PID changes and restarts >= 1!
    let restart_out = Command::new(&bin)
        .args(["ctl", "restart", "echod"])
        .env("KRILL_ROOT", layout.root())
        .output()
        .expect("ctl restart");
    assert!(restart_out.status.success());

    let deadline2 = Instant::now() + Duration::from_secs(6);
    let mut restarted = false;
    while Instant::now() < deadline2 {
        let out = Command::new(&bin)
            .args(["ctl", "daemons"])
            .env("KRILL_ROOT", layout.root())
            .output()
            .expect("ctl daemons after restart");
        if let Ok(v) = serde_json::from_slice::<serde_json::Value>(&out.stdout) {
            if let Some(d) = v["daemons"].as_array().and_then(|a| a.first()) {
                if d["status"] == "running"
                    && d["pid"].as_u64().is_some_and(|p| p != pid1)
                    && d["restarts"].as_u64().unwrap_or(0) >= 1
                {
                    restarted = true;
                    break;
                }
            }
        }
        thread::sleep(Duration::from_millis(50));
    }
    assert!(restarted, "expected echod hot-restart to spawn new PID");

    // Hot-reconcile `daemons.json` removal -> Layer 0 stops echod cleanly without rebooting!
    thread::sleep(Duration::from_millis(20));
    fs::write(layout.daemons_config_path(), r#"{"daemons": []}"#).expect("empty daemons.json");
    let deadline3 = Instant::now() + Duration::from_secs(6);
    let mut emptied = false;
    while Instant::now() < deadline3 {
        let out = Command::new(&bin)
            .args(["ctl", "daemons"])
            .env("KRILL_ROOT", layout.root())
            .output()
            .expect("ctl daemons empty");
        if let Ok(v) = serde_json::from_slice::<serde_json::Value>(&out.stdout) {
            if v["count"].as_u64() == Some(0) {
                emptied = true;
                break;
            }
        }
        thread::sleep(Duration::from_millis(50));
    }
    assert!(emptied, "expected daemons.json edit to stop removed daemon");

    drop(_guard);
    let _ = fs::remove_dir_all(layout.root());
}

#[test]
fn layer0_reloads_dotenv_edits_and_deletions_live_on_daemon_restart() {
    let layout = temp_layout("dotenv-reload");
    layout.ensure_dirs().expect("dirs");
    let bin = agent_bin();
    let probe_out = layout.root().join("probe.txt");
    let daemon_dir = layout.root().join("plugins").join("envprobe");
    create_private_dirs(&daemon_dir).expect("plugin dir");
    fs::write(
        daemon_dir.join("plugin.json"),
        r#"{"name":"envprobe","kind":"tool","entrypoints":{"listen":"listen"}}"#,
    )
    .expect("manifest");
    fs::write(
        daemon_dir.join("listen"),
        format!(
            "#!/bin/sh\nprintf 'A=%s;B=%s\\n' \"${{LIVE_A:-<unset>}}\" \"${{LIVE_B:-<unset>}}\" > \"{}\"\ntrap 'exit 0' TERM INT\nwhile true; do sleep 1; done\n",
            probe_out.display()
        ),
    )
    .expect("listen");
    fs::set_permissions(daemon_dir.join("listen"), fs::Permissions::from_mode(0o700))
        .expect("chmod");
    fs::write(layout.daemons_config_path(), r#"{"daemons":["envprobe"]}"#).expect("daemons.json");
    fs::write(layout.env_path(), "LIVE_A=v1\nLIVE_B=keep1\n").expect("initial .env");

    // Pre-populate LIVE_A & LIVE_B on boot's own env (simulating systemd `EnvironmentFile=`).
    let child = Command::new(&bin)
        .args(["boot", "--mock"])
        .env("KRILL_ROOT", layout.root())
        .env("LIVE_A", "v1")
        .env("LIVE_B", "keep1")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn boot");
    let _guard = ChildGuard(child);
    let _ = wait_for_pid(&layout, None, Duration::from_secs(5));

    let wait_probe = |want: &str| {
        let dl = Instant::now() + Duration::from_secs(5);
        while Instant::now() < dl {
            if fs::read_to_string(&probe_out)
                .map(|s| s.trim() == want)
                .unwrap_or(false)
            {
                return;
            }
            thread::sleep(Duration::from_millis(40));
        }
        panic!(
            "expected probe {want:?}, got {:?}",
            fs::read_to_string(&probe_out)
        );
    };
    wait_probe("A=v1;B=keep1");

    // Edit LIVE_A and delete LIVE_B in `.env`, then restart only `envprobe`.
    fs::write(layout.env_path(), "LIVE_A=v2\n").expect("updated .env");
    let restart = Command::new(&bin)
        .args(["ctl", "restart", "envprobe"])
        .env("KRILL_ROOT", layout.root())
        .output()
        .expect("ctl restart");
    assert!(restart.status.success());
    wait_probe("A=v2;B=<unset>");

    drop(_guard);
    let _ = fs::remove_dir_all(layout.root());
}
