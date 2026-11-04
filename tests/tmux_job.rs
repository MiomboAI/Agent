//! Delegation job tags use the session's existing name on the creation path.

#![cfg(unix)]

use rust_supervisor_prototype::tmux::Tmux;
use std::ffi::OsStr;
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::PathBuf;
use std::process::{Command, Output};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::RwLock;
use std::time::Duration;

// A forked spawn must not inherit another thread's open script writer.
static FAKE_TMUX_IO: RwLock<()> = RwLock::new(());

struct Sandbox {
    dir: PathBuf,
    tmux: Tmux,
}

impl Sandbox {
    fn new(script: &str) -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let dir = std::env::temp_dir().join(format!(
            "rs-tmux-job-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir(&dir).expect("create isolated tmux test directory");
        let bin = dir.join("tmux");
        let tmp = dir.join("tmux.tmp");
        {
            let _guard = FAKE_TMUX_IO.write().expect("lock fake tmux script writes");
            fs::write(&tmp, script).expect("write test tmux wrapper");
            fs::set_permissions(&tmp, fs::Permissions::from_mode(0o755))
                .expect("make tmux wrapper executable");
            fs::rename(&tmp, &bin).expect("install test tmux wrapper");
            std::thread::sleep(Duration::from_millis(25));
        }
        Self { dir, tmux: Tmux::with_bin("agent", &bin.to_string_lossy()) }
    }

    fn create(&self, name: &str, workdir: &str, command: &str) -> Result<(), String> {
        let _guard = FAKE_TMUX_IO.read().expect("lock fake tmux spawns");
        self.tmux.create(name, workdir, command)
    }

    fn output<I, S>(&self, args: I) -> std::io::Result<Output>
    where
        I: IntoIterator<Item = S>,
        S: AsRef<OsStr>,
    {
        let _guard = FAKE_TMUX_IO.read().expect("lock fake tmux spawns");
        Command::new(&self.tmux.bin).args(args).output()
    }

    fn read(&self, name: &str) -> String {
        fs::read_to_string(self.dir.join(name)).expect("read fake tmux state")
    }
}

impl Drop for Sandbox {
    fn drop(&mut self) {
        let socket = self.dir.join("socket");
        if socket.exists() {
            let _ = Command::new("tmux").arg("-S").arg(socket).arg("kill-server").output();
        }
        let _ = fs::remove_dir_all(&self.dir);
    }
}

const FAKE_TMUX: &str = r#"#!/bin/sh
d="$(dirname "$0")"
while [ "$#" -gt 0 ]; do
  case "$1" in
    has-session) [ -f "$d/$3.session" ]; exit $? ;;
    new-session)
      if [ -f "$d/fail-create" ]; then echo 'creation failed' >&2; exit 1; fi
      name="$4"
      : > "$d/$name.session"
      printf '%s\n' "$name" >> "$d/creations"
      printf '%s' "$6" > "$d/$name.workdir"
      printf '%s' "$9" > "$d/$name.command"
      shift 9
      ;;
    ';') shift ;;
    set-option)
      if [ -f "$d/fail-option" ]; then echo 'job option failed' >&2; exit 1; fi
      [ "$2" = '-t' ] && [ "$4" = '@fh-job' ] || exit 2
      target="${3#=}"
      name="${target%:}"
      [ -f "$d/$name.session" ] || exit 3
      printf '%s' "$5" > "$d/$name.fh-job"
      shift 5
      ;;
    *) echo "unexpected tmux command: $1" >&2; exit 4 ;;
  esac
done
"#;

#[test]
fn creation_tags_the_existing_sanitized_session_name() {
    let sandbox = Sandbox::new(FAKE_TMUX);
    let command = "printf '%s' 'task; still one shell command'; sleep 30";
    for (input, name) in [
        ("My Task! 42", "agent-my-task-42"),
        ("agent-already-prefixed", "agent-already-prefixed"),
    ] {
        sandbox.create(input, "/tmp/work directory", command).expect("create tagged session");
        assert_eq!(sandbox.read(&format!("{name}.fh-job")), name, "job id for {input}");
        assert_eq!(sandbox.read(&format!("{name}.workdir")), "/tmp/work directory");
        assert_eq!(sandbox.read(&format!("{name}.command")), command, "launch command is unchanged");
    }
}

#[test]
fn existing_sessions_keep_their_job_tag() {
    let sandbox = Sandbox::new(FAKE_TMUX);
    sandbox.create("existing", "/tmp", "sleep 30").expect("first create");
    fs::write(sandbox.dir.join("agent-existing.fh-job"), "original-job").expect("existing job tag");
    assert_eq!(
        sandbox.create("existing", "/tmp", "sleep 30"),
        Err("session already exists: agent-existing".to_string())
    );
    assert_eq!(sandbox.read("agent-existing.fh-job"), "original-job");
    assert_eq!(sandbox.read("creations"), "agent-existing\n", "duplicate never launches");
}

#[test]
fn creation_and_job_tag_errors_are_reported() {
    for (failure, message) in [
        ("fail-create", "creation failed"),
        ("fail-option", "job option failed"),
    ] {
        let sandbox = Sandbox::new(FAKE_TMUX);
        fs::write(sandbox.dir.join(failure), "").expect("inject tmux failure");
        assert_eq!(
            sandbox.create("broken", "/tmp", "sleep 30"),
            Err(message.to_string()),
            "{failure} must not report a successful launch"
        );
        assert!(!sandbox.dir.join("agent-broken.fh-job").exists());
        assert_eq!(sandbox.dir.join("agent-broken.session").exists(), failure == "fail-option");
    }
}

#[test]
fn real_tmux_job_tags_are_session_local() {
    match Command::new("tmux").arg("-V").output() {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            eprintln!("SKIP: tmux executable is absent; fake creation-path tests still run");
            return;
        }
        result => assert!(result.expect("run tmux version check").status.success()),
    }
    // A private socket and empty config keep live sessions and settings untouched.
    let sandbox = Sandbox::new(
        "#!/bin/sh\nexec tmux -S \"$(dirname \"$0\")/socket\" -f /dev/null \"$@\"\n",
    );
    // Probe socket access independently of Tmux::create: a sandbox may
    // allow the binary but deny servers. Tagging failures must still fail.
    let probe = sandbox
        .output(["new-session", "-d", "-s", "probe", "-c", "/tmp", "sh", "-c", "sleep 60"])
        .expect("probe isolated tmux server creation");
    if !probe.status.success() {
        eprintln!(
            "SKIP: isolated tmux server cannot create a baseline session: {}",
            String::from_utf8_lossy(&probe.stderr).trim()
        );
        return;
    }
    for name in ["agent-first", "agent-second"] {
        sandbox.create(name, "/tmp", "sleep 60").expect("real tagged session");
        let out = sandbox
            .output(["show-options", "-v", "-t", &format!("={name}:"), "@fh-job"])
            .expect("read real session job option");
        assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
        assert_eq!(String::from_utf8_lossy(&out.stdout).trim(), name);
    }
    for flags in [vec!["-g"], vec!["-w", "-t", "=agent-first:"]] {
        let out = sandbox
            .output(
                ["show-options"]
                    .into_iter()
                    .chain(flags)
                    .chain(["@fh-job"]),
            )
            .expect("inspect unrelated option scope");
        assert!(!out.status.success(), "job tag must not be global or window-scoped");
    }
}
