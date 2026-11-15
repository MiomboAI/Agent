//! Timer persistence and validation use local temporary files and explicit clocks.

use rust_supervisor_prototype::state::write_json_atomic;
use rust_supervisor_prototype::timers::{Timer, TimerError, TimerStore, MAX_PENDING_TIMERS};
use std::fs;
use std::os::unix::fs::{symlink, PermissionsExt};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

static SEQUENCE: AtomicU64 = AtomicU64::new(0);

struct Fixture(PathBuf);

impl Fixture {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!(
            "agent-timers-{}-{}",
            std::process::id(),
            SEQUENCE.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir(&path).unwrap();
        Self(path)
    }

    fn path(&self) -> PathBuf { self.0.join("state/timers.json") }

    fn store(&self) -> TimerStore { TimerStore::load(self.path()).unwrap() }

    fn read(&self) -> Vec<Timer> {
        serde_json::from_slice(&fs::read(self.path()).unwrap()).unwrap()
    }
}

impl Drop for Fixture {
    fn drop(&mut self) { let _ = fs::remove_dir_all(&self.0); }
}

#[test]
fn invalid_inputs_do_not_create_or_change_state() {
    let fixture = Fixture::new();
    let mut store = fixture.store();
    for delay in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY, -1.0, 0.0, 0.999, 10080.001] {
        assert!(matches!(store.set(delay, "check progress", "dm:U1", 100), Err(TimerError::InvalidDelay)), "delay {delay}");
    }
    for prompt in ["".to_string(), " \n\t".into(), "🦉".repeat(2001)] {
        assert!(matches!(store.set(1.0, &prompt, "dm:U1", 100), Err(TimerError::InvalidPrompt)), "prompt length {}", prompt.chars().count());
    }
    assert!(matches!(store.set(1.0, "check", " ", 100), Err(TimerError::MissingConversation)));
    assert!(matches!(store.set(1.0, "check", "dm:U1", u64::MAX), Err(TimerError::TimeOverflow)));
    assert!(store.pending().is_empty());
    assert!(!fixture.path().exists(), "invalid calls must not write a store");

    let timer = store.set(1.0, "valid reminder", "dm:U1", 100).unwrap();
    let original = fs::read(fixture.path()).unwrap();
    assert!(store.set(0.0, "invalid reminder", "dm:U1", 100).is_err());
    assert_eq!(fs::read(fixture.path()).unwrap(), original);
    assert_eq!(store.pending(), &[timer]);
}

#[test]
fn round_trip_preserves_records_and_accepts_both_bounds_and_unicode() {
    let fixture = Fixture::new();
    let mut store = fixture.store();
    let first = store.set(1.0, "Check the build", "dm:U1", 100).unwrap();
    let last = store.set(10080.0, &"🦉".repeat(2000), "C1:2.3", 100).unwrap();
    assert_eq!(first.fire_at_unix_secs, 160);
    assert_eq!(last.fire_at_unix_secs, 604900);
    assert_eq!(first.created_at_unix_secs, 100);
    assert_eq!(fixture.read(), vec![first, last]);
    assert_eq!(fixture.store().pending(), store.pending());
    assert_eq!(fs::metadata(fixture.path()).unwrap().permissions().mode() & 0o777, 0o600);
}

#[test]
fn fractional_delay_rounds_up_without_firing_early() {
    let fixture = Fixture::new();
    let mut store = fixture.store();
    let timer = store.set(1.001, "check", "dm:U1", 100).unwrap();
    assert_eq!(timer.fire_at_unix_secs, 161);
    assert!(store.take_due(160).unwrap().is_empty());
    assert_eq!(store.take_due(161).unwrap(), vec![timer]);
}

#[test]
fn eleventh_timer_is_rejected_across_conversations_and_restarts() {
    let fixture = Fixture::new();
    let mut store = fixture.store();
    for i in 0..MAX_PENDING_TIMERS {
        store.set(1.0, "check", &format!("dm:U{i}"), 100).unwrap();
    }
    let original = fs::read(fixture.path()).unwrap();
    let mut restarted = fixture.store();
    let error = restarted.set(1.0, "one too many", "dm:OTHER", 100).unwrap_err();
    assert!(matches!(error, TimerError::Capacity));
    assert!(error.to_string().contains("10 pending timers"));
    assert_eq!(fs::read(fixture.path()).unwrap(), original);
    assert_eq!(restarted.pending().len(), MAX_PENDING_TIMERS);
    assert_eq!(restarted.take_due(160).unwrap().len(), MAX_PENDING_TIMERS);
    restarted.set(1.0, "check again", "dm:OTHER", 160).unwrap();
    assert_eq!(fixture.read().len(), 1, "consumed timers free capacity");
}

#[test]
fn due_timers_are_removed_on_disk_before_return_and_cannot_refire() {
    let fixture = Fixture::new();
    let mut store = fixture.store();
    let future = store.set(5.0, "later", "C1:2.3", 100).unwrap();
    let due = store.set(1.0, "now", "dm:U1", 100).unwrap();
    let overdue = store.set(1.0, "overdue", "C2:3.4", 50).unwrap();
    assert!(store.take_due(109).unwrap().is_empty());
    assert_eq!(store.take_due(160).unwrap(), vec![due, overdue]);
    assert_eq!(fixture.read(), vec![future.clone()]);
    assert_eq!(store.pending(), std::slice::from_ref(&future));

    let mut restarted = fixture.store();
    assert!(restarted.take_due(160).unwrap().is_empty());
    assert_eq!(restarted.take_due(400).unwrap(), vec![future]);
    assert!(fixture.read().is_empty());
    assert!(fixture.store().take_due(1000).unwrap().is_empty());
}

#[test]
fn edits_cancellations_and_additions_through_the_file_are_reloaded() {
    let fixture = Fixture::new();
    let mut store = fixture.store();
    let cancelled = store.set(1.0, "cancel me", "dm:U1", 100).unwrap();
    let mut edited = store.set(2.0, "old prompt", "C1:2.3", 100).unwrap();
    edited.prompt = "edited prompt".into();
    edited.fire_at_unix_secs = 150;
    write_json_atomic(&fixture.path(), &vec![edited.clone()]).unwrap();

    let added = store.set(3.0, "new timer", "dm:U2", 100).unwrap();
    assert_eq!(fixture.read(), vec![edited.clone(), added.clone()]);
    assert!(store.pending().iter().all(|timer| timer.id != cancelled.id));

    let external = Timer { id: "from-editor".into(), prompt: "external reminder".into(), fire_at_unix_secs: 140,
        conversation_key: "dm:U3".into(), created_at_unix_secs: 80 };
    write_json_atomic(&fixture.path(), &vec![edited.clone(), added.clone(), external.clone()]).unwrap();
    assert_eq!(store.take_due(150).unwrap(), vec![edited, external]);
    assert_eq!(fixture.read(), vec![added]);

    fs::remove_file(fixture.path()).unwrap();
    assert!(store.take_due(1000).unwrap().is_empty(), "deleting the file cancels all timers");
    assert!(store.pending().is_empty());
    assert!(!fixture.path().exists());
}

#[test]
fn malformed_file_is_reported_and_never_silently_overwritten() {
    let fixture = Fixture::new();
    let mut store = fixture.store();
    let timer = store.set(1.0, "keep me", "dm:U1", 100).unwrap();
    for broken in ["{", "null", "{}", "[{\"id\":\"partial\"}]"] {
        fs::write(fixture.path(), broken).unwrap();
        assert!(TimerStore::load(fixture.path()).is_err());
        assert!(store.set(1.0, "new", "dm:U1", 100).is_err());
        assert!(store.take_due(160).is_err());
        assert_eq!(fs::read_to_string(fixture.path()).unwrap(), broken);
        assert_eq!(store.pending(), std::slice::from_ref(&timer), "failed operations retain the last good snapshot");
    }
    write_json_atomic(&fixture.path(), &vec![timer.clone()]).unwrap();
    assert_eq!(store.take_due(160).unwrap(), vec![timer]);
}

#[test]
fn invalid_edited_records_are_rejected_without_changes() {
    let fixture = Fixture::new();
    let mut store = fixture.store();
    let timer = store.set(1.0, "keep", "dm:U1", 100).unwrap();
    let mut blank_prompt = timer.clone();
    blank_prompt.prompt.clear();
    let mut missing_conversation = timer.clone();
    missing_conversation.conversation_key.clear();
    let mut missing_id = timer.clone();
    missing_id.id.clear();
    for invalid in [vec![blank_prompt], vec![missing_conversation], vec![missing_id], vec![timer.clone(); 2], vec![timer; 11]] {
        write_json_atomic(&fixture.path(), &invalid).unwrap();
        let original = fs::read(fixture.path()).unwrap();
        assert!(TimerStore::load(fixture.path()).is_err());
        assert!(store.take_due(200).is_err());
        assert_eq!(fs::read(fixture.path()).unwrap(), original);
    }
}

#[test]
fn inaccessible_store_never_releases_due_timers_or_accepts_new_ones() {
    let fixture = Fixture::new();
    let mut store = fixture.store();
    let timer = store.set(1.0, "keep", "dm:U1", 100).unwrap();
    let backup = fixture.0.join("backup.json");
    fs::rename(fixture.path(), &backup).unwrap();
    symlink(&backup, fixture.path()).unwrap();
    assert!(store.take_due(160).is_err());
    assert!(store.set(1.0, "not saved", "dm:U2", 100).is_err());
    assert_eq!(store.pending(), std::slice::from_ref(&timer));
    assert_eq!(serde_json::from_slice::<Vec<Timer>>(&fs::read(&backup).unwrap()).unwrap(), vec![timer.clone()]);
    fs::remove_file(fixture.path()).unwrap();
    fs::rename(backup, fixture.path()).unwrap();
    assert_eq!(store.take_due(160).unwrap(), vec![timer]);
}

#[test]
fn serialized_concurrent_calls_share_the_cap_and_consume_each_timer_once() {
    let fixture = Fixture::new();
    let store = Arc::new(Mutex::new(fixture.store()));
    let setters: Vec<_> = (0..20).map(|i| {
        let store = Arc::clone(&store);
        std::thread::spawn(move || store.lock().unwrap().set(1.0, "check", &format!("dm:U{i}"), 100))
    }).collect();
    let results: Vec<_> = setters.into_iter().map(|worker| worker.join().unwrap()).collect();
    assert_eq!(results.iter().filter(|result| result.is_ok()).count(), MAX_PENDING_TIMERS);
    assert_eq!(results.iter().filter(|result| matches!(result, Err(TimerError::Capacity))).count(), 10);
    let records = fixture.read();
    let unique_ids: std::collections::HashSet<_> = records.iter().map(|timer| &timer.id).collect();
    assert_eq!(unique_ids.len(), MAX_PENDING_TIMERS);

    let takers: Vec<_> = (0..4).map(|_| {
        let store = Arc::clone(&store);
        std::thread::spawn(move || store.lock().unwrap().take_due(160).unwrap())
    }).collect();
    let fired: Vec<_> = takers.into_iter().flat_map(|worker| worker.join().unwrap()).collect();
    assert_eq!(fired, records);
    assert!(fixture.read().is_empty());
}
