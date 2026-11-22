//! The mock binary must stay offline even when lease settings are inherited.

use std::fs;
use std::io::{self, BufRead, BufReader};
use std::net::TcpListener;
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant};

struct Fixture {
    root: PathBuf,
    child: Child,
}

impl Drop for Fixture {
    fn drop(&mut self) {
        // Only terminate the child created by this test, including on assertion failure.
        let _ = self.child.kill();
        let _ = self.child.wait();
        let _ = fs::remove_dir_all(&self.root);
    }
}

#[test]
fn mock_daemon_ignores_lease_settings_and_never_contacts_slack() {
    for minutes in ["invalid-duration", "15"] {
        let listener = TcpListener::bind("127.0.0.1:0").expect("local Slack listener");
        listener.set_nonblocking(true).expect("nonblocking listener");
        let base = format!("http://{}", listener.local_addr().expect("listener address"));
        let root = std::env::temp_dir().join(format!(
            "rs-lease-mock-{}-{minutes}", std::process::id()
        ));
        fs::create_dir(&root).expect("unique fixture directory");
        let child = Command::new(env!("CARGO_BIN_EXE_rust-supervisor-prototype"))
            .args(["--daemon", "--mock"])
            .env_clear()
            .env("AGENT_ROOT", &root)
            .env("AGENT_ENGINE", "mock")
            .env("LIVENESS_CHANNEL_ID", "CALARM")
            .env("LIVENESS_LEASE_MINUTES", minutes)
            .env("SLACK_API_BASE", base)
            .env("SLACK_BOT_TOKEN", "test-bot-token")
            .env("SLACK_APP_TOKEN", "test-app-token")
            .current_dir(&root)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn().expect("local mock daemon");
        let mut fixture = Fixture { root, child };
        let stderr = fixture.child.stderr.take().expect("daemon log");
        let (tx, rx) = mpsc::channel();
        let reader = thread::spawn(move || {
            for line in BufReader::new(stderr).lines() {
                if tx.send(line.expect("daemon log line")).is_err() {
                    break;
                }
            }
        });

        let deadline = Instant::now() + Duration::from_secs(5);
        let mut running_at = None;
        let mut log = Vec::new();
        loop {
            match listener.accept() {
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => {}
                Ok(_) => panic!("mock daemon contacted Slack with duration {minutes}: {log:?}"),
                Err(error) => panic!("local listener failed: {error}"),
            }
            assert!(fixture.child.try_wait().expect("child status").is_none(),
                "mock daemon exited with duration {minutes}: {log:?}");
            for line in rx.try_iter() {
                if line.contains("daemon: service loop running") {
                    running_at = Some(Instant::now());
                }
                log.push(line);
            }
            if running_at.is_some_and(|started| started.elapsed() >= Duration::from_millis(250)) {
                break;
            }
            assert!(Instant::now() < deadline, "mock daemon did not start: {log:?}");
            thread::sleep(Duration::from_millis(10));
        }

        drop(fixture);
        reader.join().expect("daemon log reader");
        assert!(matches!(listener.accept(), Err(error) if error.kind() == io::ErrorKind::WouldBlock),
            "mock daemon contacted Slack before shutdown");
    }
}
