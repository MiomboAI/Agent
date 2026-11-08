//! Offline filesystem regressions; these never load the operator's environment.

use rust_supervisor_prototype::state::{persist_env, write_json_atomic, Config};
use std::fs;
use std::os::unix::fs::{symlink, PermissionsExt};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;

static SEQUENCE: AtomicU64 = AtomicU64::new(0);

struct TestDir(PathBuf);

impl TestDir {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!(
            "agent-private-state-{}-{}",
            std::process::id(),
            SEQUENCE.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir(&path).unwrap();
        Self(path)
    }
}

impl Drop for TestDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn mode(path: &Path) -> u32 {
    fs::metadata(path).unwrap().permissions().mode() & 0o777
}

#[test]
fn env_creation_and_replacement_are_owner_only() {
    let dir = TestDir::new();
    fs::set_permissions(&dir.0, fs::Permissions::from_mode(0o750)).unwrap();
    let path = dir.0.join("native/.env");
    persist_env(&path, &[("AGENT_MODEL".into(), Some("first".into()))]).unwrap();
    assert_eq!(mode(&path), 0o600);
    assert_eq!(mode(path.parent().unwrap()), 0o700);
    assert_eq!(mode(&dir.0), 0o750, "existing directory policy is preserved");

    for old_mode in [0o600, 0o644] {
        fs::write(&path, "# retained\nOTHER=keep\nAGENT_MODEL=old\n").unwrap();
        fs::set_permissions(&path, fs::Permissions::from_mode(old_mode)).unwrap();
        persist_env(&path, &[("AGENT_MODEL".into(), Some("new".into()))]).unwrap();
        assert_eq!(mode(&path), 0o600, "replacement must not inherit {old_mode:o}");
        assert_eq!(fs::read_to_string(&path).unwrap(), "# retained\nOTHER=keep\nAGENT_MODEL=new\n");
    }
}

#[test]
fn invalid_existing_env_is_not_discarded() {
    let dir = TestDir::new();
    let path = dir.0.join(".env");
    let bytes = b"OTHER=\xff\n";
    fs::write(&path, bytes).unwrap();
    assert!(persist_env(&path, &[("AGENT_MODEL".into(), Some("new".into()))]).is_err());
    assert_eq!(fs::read(&path).unwrap(), bytes);
    assert_eq!(fs::read_dir(&dir.0).unwrap().count(), 1);
}

#[test]
fn symlink_destinations_and_legacy_temp_links_are_not_followed() {
    let dir = TestDir::new();
    let victim = dir.0.join("unrelated");
    fs::write(&victim, "keep").unwrap();
    let path = dir.0.join(".env");
    symlink(&victim, &path).unwrap();
    assert!(persist_env(&path, &[("AGENT_MODEL".into(), Some("new".into()))]).is_err());
    assert!(fs::symlink_metadata(&path).unwrap().file_type().is_symlink());
    fs::remove_file(&path).unwrap();
    symlink(&victim, dir.0.join(".env.tmp")).unwrap();
    persist_env(&path, &[("AGENT_MODEL".into(), Some("new".into()))]).unwrap();
    assert_eq!(fs::read_to_string(&victim).unwrap(), "keep");
    assert_eq!(mode(&path), 0o600);
}

#[test]
fn json_replacements_are_private_and_always_complete() {
    let dir = TestDir::new();
    let path = dir.0.join("state.json");
    let value = vec!["fixture"; 4096];
    write_json_atomic(&path, &value).unwrap();
    let done = Arc::new(AtomicBool::new(false));
    let reader_path = path.clone();
    let reader_done = Arc::clone(&done);
    let reader = std::thread::spawn(move || {
        while !reader_done.load(Ordering::Acquire) {
            let bytes = fs::read(&reader_path).unwrap();
            let parsed: Vec<String> = serde_json::from_slice(&bytes).unwrap();
            assert_eq!(parsed.len(), 4096);
            assert_eq!(mode(&reader_path), 0o600);
        }
    });
    for _ in 0..32 {
        write_json_atomic(&path, &value).unwrap();
    }
    done.store(true, Ordering::Release);
    reader.join().unwrap();
    assert_eq!(mode(&path), 0o600);
    assert_eq!(fs::read_dir(&dir.0).unwrap().count(), 1, "no temporary files remain");
}

#[test]
fn failed_replacement_preserves_destination_and_cleans_temporary_files() {
    let dir = TestDir::new();
    let path = dir.0.join("occupied");
    fs::create_dir(&path).unwrap();
    fs::write(path.join("keep"), "unchanged").unwrap();
    assert!(write_json_atomic(&path, &vec!["new"]).is_err());
    assert_eq!(fs::read_to_string(path.join("keep")).unwrap(), "unchanged");
    assert_eq!(fs::read_dir(&dir.0).unwrap().count(), 1);
}

#[test]
fn new_runtime_directories_are_private_and_existing_protections_remain() {
    let dir = TestDir::new();
    fs::set_permissions(&dir.0, fs::Permissions::from_mode(0o700)).unwrap();
    let config = Config::from_env(dir.0.clone());
    config.ensure_dirs().unwrap();
    for path in [dir.0.clone(), config.state_dir(), config.runtime_dir(), config.sessions_dir(), config.runtime_dir().join("threads")] {
        assert_eq!(mode(&path), 0o700, "{}", path.display());
    }
}
