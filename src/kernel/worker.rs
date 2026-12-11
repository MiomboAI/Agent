//! Per-address turn workers, live steering, cancel-marker validation, and failure cooldowns.

use super::prompt::{resolve_turn_workdir, PromptCache, SessionSurgerySupport};
use super::reply::{
    failure_notice_signature, is_failover_eligible, is_provider_error_reply, is_reset_command,
    is_silence_reply, is_transient_rate_limit, is_unresumable_session_error, strip_think_blocks,
};
use super::usage::merge_thread_usage;
use crate::engine::{Engine, InterruptMask, ProgressCallback, TurnInterrupt, TurnRequest};
use crate::store::{
    create_private_dirs, iso_utc, next_id, now_ms, write_json_atomic_ephemeral,
    write_private_atomic, Address, Event, EventKind, EventLog, InboxSpool, Layout, LogDirection,
    NewMemoryEntry, Outbound, OutboxSpool, SpooledEvent, TaskStatus, ThreadRecord, ThreadStore,
    TimerStore, TrustTier, TurnProgress,
};
use serde_json::{json, Value};
use std::collections::{HashMap, HashSet, VecDeque};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::thread;
use std::time::{Duration, Instant};

const STREAM_INITIAL_DELAY: Duration = Duration::from_millis(300);
const STREAM_UPDATE_INTERVAL: Duration = Duration::from_millis(600);
const PROGRESS_INITIAL_DELAY: Duration = Duration::from_millis(200);
const PROGRESS_UPDATE_INTERVAL: Duration = Duration::from_millis(700);
const STREAM_MIN_CHARS: usize = 40;
const FAILURE_NOTICE_COOLDOWN: Duration = Duration::from_secs(300);
const MAX_TRACKED_FAILURE_NOTICES: usize = 512;
const MAX_EVENT_ATTEMPTS: u32 = 3;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SteerPolicy {
    Allow,
    CancelOnly,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SystemPromptNeed {
    Required,
    OnlyIfChanged,
}

#[derive(Clone, serde::Serialize)]
struct ActiveTurn {
    addr: Address,
    sender: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    trust: Option<TrustTier>,
    kind: EventKind,
    started_ms: u64,
    queued: usize,
    prompt_preview: String,
}

struct QueueState {
    queues: HashMap<Address, VecDeque<SpooledEvent>>,
    active: HashSet<Address>,
    waiting: VecDeque<Address>,
    running: HashMap<Address, ActiveTurn>,
    in_flight_files: HashSet<PathBuf>,
    accepting: bool,
}

pub(super) struct KernelCore {
    layout: Layout,
    engine: Arc<dyn Engine>,
    fallback_engine: Option<Arc<dyn Engine>>,
    inbox: InboxSpool,
    outbox: OutboxSpool,
    threads: ThreadStore,
    timers: TimerStore,
    event_log: EventLog,
    state: Mutex<QueueState>,
    active_file_lock: Mutex<()>,
    prompt_cache: Mutex<PromptCache>,
    last_failure_notice: Mutex<HashMap<Address, (String, Instant)>>,
    drained: Condvar,
    current_exe: String,
    path_with_shim: String,
    max_concurrent: usize,
}

impl KernelCore {
    #[allow(clippy::too_many_arguments)]
    pub(super) fn new(
        layout: Layout,
        engine: Arc<dyn Engine>,
        fallback_engine: Option<Arc<dyn Engine>>,
        inbox: InboxSpool,
        outbox: OutboxSpool,
        threads: ThreadStore,
        timers: TimerStore,
        event_log: EventLog,
        current_exe: String,
        path_with_shim: String,
        max_concurrent: usize,
    ) -> Arc<Self> {
        Arc::new(Self {
            layout,
            engine,
            fallback_engine,
            inbox,
            outbox,
            threads,
            timers,
            event_log,
            state: Mutex::new(QueueState {
                queues: HashMap::new(),
                active: HashSet::new(),
                waiting: VecDeque::new(),
                running: HashMap::new(),
                in_flight_files: HashSet::new(),
                accepting: true,
            }),
            active_file_lock: Mutex::new(()),
            prompt_cache: Mutex::new(PromptCache::default()),
            last_failure_notice: Mutex::new(HashMap::new()),
            drained: Condvar::new(),
            current_exe,
            path_with_shim,
            max_concurrent: max_concurrent.max(1),
        })
    }

    pub(super) fn current_exe(&self) -> &str {
        &self.current_exe
    }

    pub(super) fn engine_info(&self) -> Value {
        self.engine.info()
    }

    pub(super) fn fallback_info(&self) -> Option<Value> {
        self.fallback_engine.as_ref().map(|e| e.info())
    }

    pub(super) fn next_timer_fire_ms(&self) -> Option<u64> {
        self.timers.next_fire_at_ms()
    }

    pub(super) fn has_active_turns(&self) -> bool {
        !self
            .state
            .lock()
            .expect("queue lock poisoned")
            .active
            .is_empty()
    }

    pub(super) fn has_waiting_addresses(&self) -> bool {
        !self
            .state
            .lock()
            .expect("queue lock poisoned")
            .waiting
            .is_empty()
    }

    pub(super) fn enqueue_new_inbox_files(self: &Arc<Self>) -> bool {
        let already_seen = {
            let guard = self.state.lock().expect("queue lock poisoned");
            if !guard.accepting {
                return false;
            }
            guard.in_flight_files.clone()
        };
        let pending = match self.inbox.scan_excluding(&already_seen) {
            Ok(list) => list,
            Err(err) => {
                eprintln!("kernel: inbox scan failed: {err}");
                return false;
            }
        };
        let mut enqueued = false;
        let mut to_spawn = Vec::new();
        {
            let mut guard = self.state.lock().expect("queue lock poisoned");
            if !guard.accepting {
                return false;
            }
            for spooled in pending {
                if !guard.in_flight_files.insert(spooled.path.clone()) {
                    continue;
                }
                let addr = spooled.event.addr.clone();
                enqueued = true;
                guard
                    .queues
                    .entry(addr.clone())
                    .or_default()
                    .push_back(spooled);
                if !guard.active.contains(&addr) && !guard.waiting.contains(&addr) {
                    guard.waiting.push_back(addr);
                }
            }
            while guard.active.len() < self.max_concurrent {
                let Some(addr) = guard.waiting.pop_front() else {
                    break;
                };
                if guard.queues.get(&addr).is_none_or(VecDeque::is_empty) {
                    continue;
                }
                guard.active.insert(addr.clone());
                to_spawn.push(addr);
            }
        }
        for (idx, addr) in to_spawn.iter().enumerate() {
            let core = Arc::clone(self);
            let spawn_addr = addr.clone();
            if let Err(err) = thread::Builder::new()
                .name("krill-turn".into())
                .spawn(move || core.run_address_worker(spawn_addr))
            {
                eprintln!("kernel: failed spawning worker thread for {addr}: {err}");
                let mut guard = self.state.lock().expect("queue lock poisoned");
                // Re-queue only the unspawned addresses from this batch so active workers
                // between turns are never duplicated.
                for failed_addr in &to_spawn[idx..] {
                    guard.active.remove(failed_addr);
                    if !guard.waiting.contains(failed_addr) {
                        guard.waiting.push_back(failed_addr.clone());
                    }
                }
                if guard.active.is_empty() {
                    self.drained.notify_all();
                }
                break;
            }
        }
        if enqueued {
            self.write_active_snapshot();
        }
        enqueued
    }

    fn write_active_snapshot(&self) {
        // Serialize (snapshot -> atomic rename) so an older snapshot can never overwrite a newer one.
        let _file_guard = self
            .active_file_lock
            .lock()
            .expect("active file lock poisoned");
        let mut turns: Vec<ActiveTurn> = {
            let guard = self.state.lock().expect("queue lock poisoned");
            guard
                .running
                .iter()
                .map(|(addr, info)| {
                    let mut snap = info.clone();
                    snap.queued = guard.queues.get(addr).map_or(0, VecDeque::len);
                    snap
                })
                .collect()
        };
        turns.sort_by(|a, b| {
            a.started_ms
                .cmp(&b.started_ms)
                .then_with(|| a.addr.cmp(&b.addr))
        });
        let _ = write_json_atomic_ephemeral(
            &self.layout.active_turns_path(),
            &json!({
                "pid": std::process::id(),
                "updated_ms": now_ms(),
                "active": turns,
            }),
        );
    }

    pub(super) fn fire_due_timers(&self) -> bool {
        let now = now_ms();
        let due = match self.timers.list_due(now) {
            Ok(list) => list,
            Err(err) => {
                eprintln!("kernel: timer scan failed: {err}");
                return false;
            }
        };
        let mut fired = false;
        for (path, entry) in due {
            // Atomically claim the timer file BEFORE pushing or rescheduling so a concurrently
            // cancelled recurring timer can never be resurrected.
            let claimed = match self.timers.claim(&path) {
                Ok(Some(c)) => c,
                Ok(None) => continue,
                Err(err) => {
                    eprintln!("kernel: failed claiming due timer {}: {err}", entry.id);
                    continue;
                }
            };
            let event = Event::signal(
                next_id("wake"),
                entry.addr.clone(),
                "timer",
                format!("Wake-up: {}", entry.prompt),
                now,
            );
            match self.inbox.push(&event) {
                Ok(_) => {
                    fired = true;
                    if let Err(err) = self.timers.finish_fired(&claimed, &entry, now) {
                        eprintln!("kernel: failed finishing due timer {}: {err}", entry.id);
                    }
                }
                Err(err) => {
                    eprintln!("kernel: failed spooling due timer {}: {err}", entry.id);
                    // Restore timer file so it retries on the next tick.
                    let _ = fs::rename(&claimed, &path);
                }
            }
        }
        fired
    }

    fn run_address_worker(self: Arc<Self>, mut addr: Address) {
        loop {
            let next = {
                let mut guard = self.state.lock().expect("queue lock poisoned");
                let item = if guard.accepting {
                    guard.queues.get_mut(&addr).and_then(VecDeque::pop_front)
                } else {
                    None
                };
                if item.is_none() {
                    if guard.queues.get(&addr).is_some_and(VecDeque::is_empty) {
                        guard.queues.remove(&addr);
                    }
                    guard.active.remove(&addr);
                    // Reuse this worker thread immediately for any waiting address.
                    if guard.accepting {
                        if let Some(next_addr) = guard.waiting.pop_front() {
                            if guard.queues.get(&next_addr).is_some_and(|q| !q.is_empty()) {
                                guard.active.insert(next_addr.clone());
                                addr = next_addr;
                                continue;
                            }
                        }
                    }
                    if guard.active.is_empty() {
                        self.drained.notify_all();
                    }
                    return;
                }
                item
            };
            if let Some(spooled) = next {
                let turn_started_ms = now_ms();
                // Prune any stale cancel marker written BEFORE this turn started so late cancels
                // from an earlier finished turn never poison a brand-new turn.
                prune_stale_cancel_marker(&self.layout.cancel_marker_path(&addr), turn_started_ms);
                {
                    let mut guard = self.state.lock().expect("queue lock poisoned");
                    let preview: String = spooled.event.text.chars().take(160).collect();
                    let queued = guard.queues.get(&addr).map_or(0, VecDeque::len);
                    guard.running.insert(
                        addr.clone(),
                        ActiveTurn {
                            addr: addr.clone(),
                            sender: spooled.event.sender.clone(),
                            trust: spooled.event.trust,
                            kind: spooled.event.kind,
                            started_ms: turn_started_ms,
                            queued,
                            prompt_preview: preview,
                        },
                    );
                }
                self.write_active_snapshot();
                let attempt = self.inbox.record_attempt(&spooled.path);
                if attempt > MAX_EVENT_ATTEMPTS {
                    eprintln!(
                        "kernel: quarantining poison event {} on {} after {} attempts",
                        spooled.event.id,
                        addr,
                        attempt - 1
                    );
                    self.inbox.quarantine_poison(&spooled.path);
                    if spooled.event.kind == EventKind::Message && !spooled.event.ambient {
                        self.deliver_failure_notice(
                            &spooled.event,
                            "(event quarantined after repeated crashes/interruptions; check kernel logs)",
                            None,
                            None,
                        );
                    }
                } else {
                    let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                        self.process_one(&spooled, turn_started_ms, attempt);
                    }));
                    match res {
                        Ok(()) => self.inbox.complete(&spooled.path),
                        Err(payload) => {
                            let panic_msg = payload
                                .downcast_ref::<&str>()
                                .copied()
                                .or_else(|| payload.downcast_ref::<String>().map(String::as_str))
                                .unwrap_or("unknown panic");
                            eprintln!(
                                "kernel: turn worker panicked on {} (attempt {attempt}/{MAX_EVENT_ATTEMPTS}): {panic_msg}",
                                addr
                            );
                            if attempt >= MAX_EVENT_ATTEMPTS {
                                self.inbox.quarantine_poison(&spooled.path);
                                if spooled.event.kind == EventKind::Message
                                    && !spooled.event.ambient
                                {
                                    self.deliver_failure_notice(
                                        &spooled.event,
                                        "(turn panicked repeatedly and was quarantined; check kernel logs)",
                                        None,
                                        None,
                                    );
                                }
                            }
                        }
                    }
                }
                {
                    let mut guard = self.state.lock().expect("queue lock poisoned");
                    guard.running.remove(&addr);
                    guard.in_flight_files.remove(&spooled.path);
                }
                self.write_active_snapshot();
            }
        }
    }

    fn poll_turn_interrupt(
        self: &Arc<Self>,
        addr: &Address,
        turn_started_ms: u64,
        session_id: Option<&str>,
        policy: SteerPolicy,
        steered_paths: &Mutex<Vec<PathBuf>>,
    ) -> Option<TurnInterrupt> {
        let cancel_path = self.layout.cancel_marker_path(addr);
        if consume_fresh_cancel_marker(&cancel_path, turn_started_ms) {
            return Some(TurnInterrupt::Cancel);
        }
        if policy == SteerPolicy::CancelOnly {
            return None;
        }
        // Pull any freshly spooled inbox files so an urgent owner steer arrives mid-turn.
        self.enqueue_new_inbox_files();
        let steered = {
            let mut guard = self.state.lock().expect("queue lock poisoned");
            if !guard.accepting {
                return None;
            }
            let should_steer = guard
                .queues
                .get(addr)
                .and_then(VecDeque::front)
                .is_some_and(|sp| {
                    sp.event.kind == EventKind::Message
                        && !sp.event.ambient
                        && (matches!(sp.event.trust, Some(TrustTier::Owner | TrustTier::Lead))
                            || (sp.event.trust.is_none() && !sp.event.from_bot))
                        && !is_reset_command(&sp.event.text)
                });
            if should_steer {
                guard.queues.get_mut(addr).and_then(VecDeque::pop_front)
            } else {
                None
            }
        }?;
        // Defer inbox deletion until the turn completes so a cancelled/crashed turn never drops
        // the owner's steered message permanently.
        steered_paths
            .lock()
            .expect("steered paths lock poisoned")
            .push(steered.path.clone());
        self.write_active_snapshot();
        let ev = &steered.event;
        if let Err(err) = self.event_log.append(NewMemoryEntry {
            addr: &ev.addr,
            direction: LogDirection::In,
            kind: ev.kind,
            sender: &ev.sender,
            trust: ev.trust,
            session_id,
            model: None,
            text: &ev.text,
            ts_ms: ev.ts_ms,
        }) {
            eprintln!("kernel: failed appending steered memory log: {err}");
        }
        let sender_label = match ev.trust {
            Some(tier) => format!("{} ({})", ev.sender, tier.as_str()),
            None => ev.sender.clone(),
        };
        Some(TurnInterrupt::Steer(format!(
            "[live steer from {sender_label} on {} at {}]\n{}",
            ev.addr,
            iso_utc(ev.ts_ms),
            ev.text
        )))
    }

    fn process_one(self: &Arc<Self>, spooled: &SpooledEvent, turn_started_ms: u64, attempt: u32) {
        let event = &spooled.event;
        let existing = match self.threads.load(&event.addr) {
            Ok(rec) => rec,
            Err(err) => {
                eprintln!("kernel: failed loading thread {}: {err}", event.addr);
                None
            }
        };
        let initial_revision = existing.as_ref().map_or(0, |r| r.revision);
        let is_heartbeat = event.kind == EventKind::Signal && event.sender == "heartbeat";
        let stateless_heartbeat = is_heartbeat
            && self
                .layout
                .resolve_env(&["KRILL_HEARTBEAT_STATELESS"])
                .as_deref()
                .is_none_or(|v| {
                    !matches!(
                        v.trim().to_ascii_lowercase().as_str(),
                        "0" | "false" | "no" | "off"
                    )
                });
        let primary_info = self.engine.info();
        let current_engine_name = primary_info
            .get("engine")
            .and_then(Value::as_str)
            .map(str::to_string);
        let engine_mismatch = existing
            .as_ref()
            .and_then(|r| r.engine.as_deref())
            .zip(current_engine_name.as_deref())
            .is_some_and(|(prev, cur)| prev != cur);
        let session_id = if engine_mismatch || stateless_heartbeat {
            None
        } else {
            existing.as_ref().and_then(|r| r.session_id.as_deref())
        };
        let prev_prompt_hash = if stateless_heartbeat {
            None
        } else {
            existing.as_ref().and_then(|r| r.prompt_hash)
        };
        if let Err(err) = self.event_log.append(NewMemoryEntry {
            addr: &event.addr,
            direction: LogDirection::In,
            kind: event.kind,
            sender: &event.sender,
            trust: event.trust,
            session_id,
            model: None,
            text: &event.text,
            ts_ms: event.ts_ms,
        }) {
            eprintln!("kernel: failed appending inbound memory log: {err}");
        }
        if event.kind == EventKind::Message && !event.ambient && is_reset_command(&event.text) {
            self.handle_reset_command(event, session_id);
            return;
        }
        let prompt_need = if session_id.is_none()
            || session_id.is_some_and(|sid| self.engine.session_needs_system(sid))
        {
            SystemPromptNeed::Required
        } else {
            SystemPromptNeed::OnlyIfChanged
        };
        let workdir = resolve_turn_workdir(&self.layout);
        if workdir == self.layout.workspace_dir() && !workdir.is_dir() {
            let _ = create_private_dirs(&workdir);
        }
        let (system, prompt, prompt_hash) = self.build_turn_prompts_for_engine(
            self.engine.as_ref(),
            event,
            prompt_need,
            prev_prompt_hash,
            &workdir,
            attempt,
        );
        let base_env = vec![
            (
                "KRILL_ROOT".into(),
                self.layout.root().display().to_string(),
            ),
            ("KRILL_WORKDIR".into(), workdir.display().to_string()),
            ("KRILL_ADDR".into(), event.addr.to_string()),
            ("KRILL_BIN".into(), self.current_exe.clone()),
            ("PATH".into(), self.path_with_shim.clone()),
        ];
        let mut env = base_env.clone();
        if stateless_heartbeat {
            env.push(("KRILL_EPHEMERAL_SESSION".into(), "1".into()));
        }
        if is_heartbeat {
            Self::apply_heartbeat_overrides(&self.layout, &primary_info, &mut env);
        }
        struct StreamState {
            started: Instant,
            last_text_emit: Option<Instant>,
            last_progress_emit: Option<Instant>,
            latest_progress: Option<TurnProgress>,
        }
        let stream_id = next_id("str");
        let stream_emitted = AtomicBool::new(false);
        let stream_state = Mutex::new(StreamState {
            started: Instant::now(),
            last_text_emit: None,
            last_progress_emit: None,
            latest_progress: None,
        });
        let stream_cb = |cumulative: &str| {
            let visible = strip_think_blocks(cumulative);
            let trimmed = visible.trim();
            if trimmed.chars().count() < STREAM_MIN_CHARS || is_silence_reply(trimmed) {
                return;
            }
            let now = Instant::now();
            let progress_snap = {
                let mut guard = stream_state.lock().expect("stream state lock poisoned");
                let due = match guard.last_text_emit {
                    None => now.duration_since(guard.started) >= STREAM_INITIAL_DELAY,
                    Some(prev) => now.duration_since(prev) >= STREAM_UPDATE_INTERVAL,
                };
                if !due {
                    return;
                }
                guard.last_text_emit = Some(now);
                guard.latest_progress.clone()
            };
            stream_emitted.store(true, Ordering::Relaxed);
            let _ = self.outbox.push(&Outbound {
                id: next_id("out"),
                addr: event.addr.clone(),
                text: trimmed.to_string(),
                ts_ms: now_ms(),
                reply_to_bot: event.from_bot,
                stream_id: Some(stream_id.clone()),
                partial: true,
                recipient_id: event.sender_id.clone(),
                progress: progress_snap,
            });
        };
        let progress_cb = |progress: &TurnProgress| {
            if progress.is_empty() {
                return;
            }
            let now = Instant::now();
            let should_emit = {
                let mut guard = stream_state.lock().expect("stream state lock poisoned");
                guard.latest_progress = Some(progress.clone());
                match guard.last_progress_emit {
                    None if now.duration_since(guard.started) >= PROGRESS_INITIAL_DELAY
                        || progress.tasks.len() >= 2 =>
                    {
                        guard.last_progress_emit = Some(now);
                        true
                    }
                    Some(prev) if now.duration_since(prev) >= PROGRESS_UPDATE_INTERVAL => {
                        guard.last_progress_emit = Some(now);
                        true
                    }
                    _ => false,
                }
            };
            if should_emit {
                stream_emitted.store(true, Ordering::Relaxed);
                let _ = self.outbox.push(&Outbound {
                    id: next_id("out"),
                    addr: event.addr.clone(),
                    text: String::new(),
                    ts_ms: now_ms(),
                    reply_to_bot: event.from_bot,
                    stream_id: Some(stream_id.clone()),
                    partial: true,
                    recipient_id: event.sender_id.clone(),
                    progress: Some(progress.clone()),
                });
            }
        };
        let can_stream =
            !event.addr.is_system() && !event.ambient && event.kind == EventKind::Message;
        // Never steer a real human message into a background Signal or ambient turn (whose prompt
        // encourages NO_UPDATE/SILENCE and has streaming disabled); let the signal finish and run
        // the queued human message as its own first-class interactive turn.
        let base_steer_policy =
            if self.engine.supports_steer() && event.kind == EventKind::Message && !event.ambient {
                SteerPolicy::Allow
            } else {
                SteerPolicy::CancelOnly
            };
        let steered_paths = Mutex::new(Vec::<PathBuf>::new());
        let interrupt_cb = |mask: InterruptMask| {
            let effective = match (base_steer_policy, mask) {
                (SteerPolicy::Allow, InterruptMask::CancelOrSteer) => SteerPolicy::Allow,
                _ => SteerPolicy::CancelOnly,
            };
            self.poll_turn_interrupt(
                &event.addr,
                turn_started_ms,
                session_id,
                effective,
                &steered_paths,
            )
        };
        let req = TurnRequest {
            system: system.as_deref(),
            prompt: &prompt,
            session_id,
            workdir: &workdir,
            env: &env,
            on_delta: can_stream.then_some(&stream_cb as crate::engine::StreamCallback<'_>),
            on_progress: can_stream.then_some(&progress_cb as ProgressCallback<'_>),
            poll_interrupt: Some(&interrupt_cb as crate::engine::InterruptCallback<'_>),
        };

        let turn_started = Instant::now();
        let mut outcome = self.engine.run_turn(&req);
        // Native engines handle retries safely inside their step loop without re-executing tools.
        // External CLI plugins receive stale-session recovery (missing/expired/wrong-workdir
        // session ID) and one cancel-aware transient rate-limit retry.
        if !self.engine.supports_steer() {
            if session_id.is_some()
                && outcome
                    .as_ref()
                    .err()
                    .is_some_and(is_unresumable_session_error)
            {
                eprintln!(
                    "kernel: stale/unresumable CLI session on {}; retrying fresh session",
                    event.addr
                );
                let (fresh_sys, mut fresh_prompt, _) = self.build_turn_prompts_for_engine(
                    self.engine.as_ref(),
                    event,
                    SystemPromptNeed::Required,
                    None,
                    &workdir,
                    attempt,
                );
                fresh_prompt = format!(
                    "[harness: previous CLI session was unavailable in this workdir; started a fresh session — query `krill ctl memory` if prior thread context is needed]\n{fresh_prompt}"
                );
                let fresh_req = TurnRequest {
                    system: fresh_sys.as_deref(),
                    prompt: &fresh_prompt,
                    session_id: None,
                    ..req
                };
                outcome = self.engine.run_turn(&fresh_req);
            }
            if let Err(ref err) = outcome {
                if is_transient_rate_limit(err) {
                    eprintln!(
                        "kernel: transient rate limit on {}; retrying once after 3s",
                        event.addr
                    );
                    let wait_until = Instant::now() + Duration::from_secs(3);
                    let mut cancelled = false;
                    while Instant::now() < wait_until {
                        if consume_fresh_cancel_marker(
                            &self.layout.cancel_marker_path(&event.addr),
                            turn_started_ms,
                        ) {
                            cancelled = true;
                            break;
                        }
                        thread::sleep(Duration::from_millis(50));
                    }
                    if !cancelled {
                        outcome = self.engine.run_turn(&req);
                    }
                }
            }
            if event.kind == EventKind::Message && !event.ambient {
                if let Ok(ref turn) = outcome {
                    if strip_think_blocks(&turn.response).trim().is_empty() {
                        let retry_sid = turn.session_id.as_deref().or(req.session_id);
                        let retry_req = TurnRequest {
                            session_id: retry_sid,
                            ..req
                        };
                        outcome = self.engine.run_turn(&retry_req);
                    }
                }
            }
        }
        let mut used_fallback = false;
        if let Some(ref fallback) = self.fallback_engine {
            let failover_reason: Option<String> = match &outcome {
                Err(err) if is_failover_eligible(err) => Some(err.to_string()),
                Ok(turn) if is_provider_error_reply(strip_think_blocks(&turn.response).trim()) => {
                    Some(strip_think_blocks(&turn.response).trim().to_string())
                }
                _ => None,
            };
            if let Some(reason) = failover_reason {
                let fb_info = fallback.info();
                let fb_name = fb_info
                    .get("engine")
                    .and_then(Value::as_str)
                    .unwrap_or("fallback");
                let short_reason: String = reason.chars().take(160).collect();
                eprintln!(
                    "kernel: primary engine unavailable on {} ({short_reason}); running 1-hop fallback ({fb_name})",
                    event.addr
                );
                let (fb_sys, mut fb_prompt, _) = self.build_turn_prompts_for_engine(
                    fallback.as_ref(),
                    event,
                    SystemPromptNeed::Required,
                    None,
                    &workdir,
                    attempt,
                );
                fb_prompt = format!(
                    "[harness: primary engine unavailable ({short_reason}); running 1-hop fallback — query `krill ctl memory` if prior thread context is needed]\n{fb_prompt}"
                );
                let mut fb_env = base_env.clone();
                fb_env.push(("KRILL_EPHEMERAL_SESSION".into(), "1".into()));
                if is_heartbeat {
                    Self::apply_heartbeat_overrides(&self.layout, &fb_info, &mut fb_env);
                }
                let fb_req = TurnRequest {
                    system: fb_sys.as_deref(),
                    prompt: &fb_prompt,
                    session_id: None,
                    workdir: &workdir,
                    env: &fb_env,
                    on_delta: can_stream.then_some(&stream_cb as crate::engine::StreamCallback<'_>),
                    on_progress: can_stream.then_some(&progress_cb as ProgressCallback<'_>),
                    poll_interrupt: Some(&interrupt_cb as crate::engine::InterruptCallback<'_>),
                };
                outcome = fallback.run_turn(&fb_req);
                used_fallback = true;
            }
        }
        let turn_duration_ms =
            u64::try_from(turn_started.elapsed().as_millis()).unwrap_or(u64::MAX);

        let consumed_steers =
            std::mem::take(&mut *steered_paths.lock().expect("steered paths lock poisoned"));

        let engine_name = current_engine_name;
        let used_stream_id = stream_emitted.load(Ordering::Relaxed).then_some(stream_id);
        let mut final_progress = stream_state
            .lock()
            .expect("stream state lock poisoned")
            .latest_progress
            .take()
            .filter(|p| !p.is_empty());
        match outcome {
            Ok(turn) => {
                // Complete deferred steered inbox files now that the turn absorbed them.
                for path in consumed_steers {
                    self.inbox.complete(&path);
                    self.state
                        .lock()
                        .expect("queue lock poisoned")
                        .in_flight_files
                        .remove(&path);
                }

                let completed_ms = now_ms();
                let (logged_sid, logged_model) = if stateless_heartbeat {
                    // Stateless heartbeat turns never overwrite or pollute the user's DM thread state.
                    (None, turn.served_model.clone())
                } else {
                    // Re-read thread record before saving: if the turn or operator mutated the session
                    // mid-turn (`ctl session compact|reset|fork`), preserve their newer session_id.
                    let latest = self.threads.load(&event.addr).ok().flatten();
                    let mutated_mid_turn = latest
                        .as_ref()
                        .is_some_and(|r| r.revision > initial_revision);
                    let prev_usage = if mutated_mid_turn {
                        latest.as_ref().and_then(|r| r.usage.as_ref())
                    } else {
                        existing.as_ref().and_then(|r| r.usage.as_ref())
                    };
                    let merged_usage = turn
                        .usage
                        .as_ref()
                        .map(|u| merge_thread_usage(prev_usage, u, turn_duration_ms))
                        .or_else(|| prev_usage.cloned());
                    let (saved_sid, saved_rev, saved_model, saved_engine, saved_prompt_hash) =
                        if mutated_mid_turn {
                            let lr = latest.as_ref();
                            (
                                lr.and_then(|r| r.session_id.clone()),
                                lr.map_or(initial_revision, |r| r.revision),
                                turn.served_model
                                    .clone()
                                    .or_else(|| lr.and_then(|r| r.last_model.clone())),
                                lr.and_then(|r| r.engine.clone()).or(engine_name),
                                if used_fallback {
                                    lr.and_then(|r| r.prompt_hash)
                                } else {
                                    Some(prompt_hash)
                                },
                            )
                        } else if used_fallback {
                            // Never clobber primary session_id/engine on 1-hop failover so primary
                            // resumes seamlessly once its quota/auth recovers.
                            (
                                existing.as_ref().and_then(|r| r.session_id.clone()),
                                initial_revision,
                                turn.served_model.clone().or_else(|| {
                                    existing.as_ref().and_then(|r| r.last_model.clone())
                                }),
                                existing
                                    .as_ref()
                                    .and_then(|r| r.engine.clone())
                                    .or(engine_name),
                                existing.as_ref().and_then(|r| r.prompt_hash),
                            )
                        } else {
                            (
                                turn.session_id.or_else(|| {
                                    existing.as_ref().and_then(|r| r.session_id.clone())
                                }),
                                initial_revision,
                                turn.served_model.clone().or_else(|| {
                                    existing.as_ref().and_then(|r| r.last_model.clone())
                                }),
                                engine_name,
                                Some(prompt_hash),
                            )
                        };
                    let record = ThreadRecord {
                        addr: event.addr.clone(),
                        session_id: saved_sid,
                        last_model: saved_model,
                        updated_ms: completed_ms,
                        usage: merged_usage,
                        revision: saved_rev,
                        engine: saved_engine,
                        // Commit prompt_hash only after a successful primary turn so failed turns never hide edits.
                        prompt_hash: saved_prompt_hash,
                    };
                    if let Err(err) = self.threads.save(&record) {
                        eprintln!("kernel: failed saving thread {}: {err}", event.addr);
                    }
                    (record.session_id, record.last_model)
                };
                if let Err(err) = self.event_log.append(NewMemoryEntry {
                    addr: &event.addr,
                    direction: LogDirection::Out,
                    kind: event.kind,
                    sender: "agent",
                    trust: None,
                    session_id: logged_sid.as_deref(),
                    model: logged_model.as_deref(),
                    text: &turn.response,
                    ts_ms: completed_ms,
                }) {
                    eprintln!("kernel: failed appending outbound memory log: {err}");
                }
                let visible_reply = strip_think_blocks(&turn.response);
                let trimmed_reply = visible_reply.trim();
                if is_provider_error_reply(trimmed_reply) {
                    if let Some(ref mut prog) = final_progress {
                        prog.finalize(TaskStatus::Error);
                    }
                    if (event.kind == EventKind::Message && !event.ambient)
                        || used_stream_id.is_some()
                    {
                        self.deliver_failure_notice(
                            event,
                            trimmed_reply,
                            used_stream_id,
                            final_progress,
                        );
                    }
                } else {
                    if let Some(ref mut prog) = final_progress {
                        prog.finalize(TaskStatus::Complete);
                    }
                    if !is_silence_reply(trimmed_reply) {
                        self.clear_failure_notice(&event.addr);
                    }
                    self.deliver_reply(event, &turn.response, used_stream_id, final_progress);
                }
            }
            Err(err) => {
                // Release unconsumed steered files back to in-flight scan so they are not lost
                // when a turn fails or is cancelled mid-flight.
                if !consumed_steers.is_empty() {
                    let mut guard = self.state.lock().expect("queue lock poisoned");
                    for path in consumed_steers {
                        guard.in_flight_files.remove(&path);
                    }
                }
                eprintln!("kernel: turn failed on {}: {err}", event.addr);
                let failure = format!("(turn failed: {err})");
                self.log_outbound(
                    event,
                    session_id,
                    existing.as_ref().and_then(|r| r.last_model.as_deref()),
                    &failure,
                );
                if let Some(ref mut prog) = final_progress {
                    prog.finalize(TaskStatus::Error);
                }
                if (event.kind == EventKind::Message && !event.ambient) || used_stream_id.is_some()
                {
                    self.deliver_failure_notice(event, &failure, used_stream_id, final_progress);
                }
            }
        }
    }

    fn log_outbound(
        &self,
        event: &Event,
        session_id: Option<&str>,
        model: Option<&str>,
        text: &str,
    ) {
        if let Err(err) = self.event_log.append(NewMemoryEntry {
            addr: &event.addr,
            direction: LogDirection::Out,
            kind: event.kind,
            sender: "agent",
            trust: None,
            session_id,
            model,
            text,
            ts_ms: now_ms(),
        }) {
            eprintln!("kernel: failed appending outbound memory log: {err}");
        }
    }

    fn handle_reset_command(&self, event: &Event, session_id: Option<&str>) {
        let allowed = match event.trust {
            Some(TrustTier::Owner | TrustTier::Lead) => true,
            None => !event.from_bot,
            Some(TrustTier::Peer | TrustTier::External) => false,
        };
        if !allowed {
            if event.from_bot {
                return;
            }
            let msg = "Only an owner or lead can reset this conversation.";
            self.log_outbound(event, session_id, None, msg);
            self.deliver_reply(event, msg, None, None);
            return;
        }
        let msg = match self.threads.reset_session(&event.addr) {
            Ok(_) => "Session reset. Your next message starts a fresh conversation.".to_string(),
            Err(err) => {
                eprintln!("kernel: /reset failed on {}: {err}", event.addr);
                format!("(reset failed: {err})")
            }
        };
        self.log_outbound(event, session_id, None, &msg);
        self.deliver_reply(event, &msg, None, None);
    }

    fn apply_heartbeat_overrides(
        layout: &Layout,
        engine_info: &Value,
        env: &mut Vec<(String, String)>,
    ) {
        if let Some(effort) = layout.resolve_env(&["KRILL_HEARTBEAT_EFFORT"]) {
            if !effort.eq_ignore_ascii_case("inherit") && !effort.eq_ignore_ascii_case("default") {
                env.push(("KRILL_EFFORT".into(), effort));
            }
        } else if engine_info
            .get("effort")
            .and_then(Value::as_str)
            .is_some_and(|s| !s.trim().is_empty())
        {
            // Default heartbeat triage to low reasoning effort whenever the engine uses effort.
            env.push(("KRILL_EFFORT".into(), "low".into()));
        }
        if let Some(model) = layout.resolve_env(&["KRILL_HEARTBEAT_MODEL"]) {
            env.push(("KRILL_MODEL".into(), model));
        }
    }

    fn build_turn_prompts_for_engine(
        &self,
        engine: &dyn Engine,
        event: &Event,
        need: SystemPromptNeed,
        prev_prompt_hash: Option<u64>,
        workdir: &Path,
        attempt: u32,
    ) -> (Option<String>, String, u64) {
        let surgery = if engine.supports_session_surgery() {
            SessionSurgerySupport::Supported
        } else {
            SessionSurgerySupport::ResetOnly
        };
        let engine_info = engine.info();
        let (assembled_system, prompt_hash) = self
            .prompt_cache
            .lock()
            .expect("prompt cache lock poisoned")
            .get_or_build(&self.layout, workdir, surgery, &engine_info);
        let changed = prev_prompt_hash.is_some_and(|h| h != prompt_hash);
        let system =
            if (need == SystemPromptNeed::Required || changed) && !assembled_system.is_empty() {
                Some(assembled_system)
            } else {
                None
            };
        let kind_label = match event.kind {
            EventKind::Message => "message",
            EventKind::Signal => "signal",
        };
        let sender_label = match event.trust {
            Some(tier) => format!("{} ({})", event.sender, tier.as_str()),
            None => event.sender.clone(),
        };
        let mut header = format!(
            "[{kind_label} from {sender_label} on {} at {}]",
            event.addr,
            iso_utc(event.ts_ms)
        );
        if changed && need == SystemPromptNeed::OnlyIfChanged {
            header.push_str("\n[harness: identity/system/runtime/memory updated]");
        }
        if attempt > 1 {
            header.push_str(&format!(
                "\n[harness: retry attempt #{attempt} — previous attempt was interrupted before completion; inspect current state before repeating any side-effecting action]"
            ));
        }
        if event.ambient {
            if event.addressed_to_other {
                header.push_str(
                    "\n[Ambient channel: addressed to someone else. Reply SILENCE unless you truly must add something.]",
                );
            } else {
                header.push_str(
                    "\n[Ambient channel: reply SILENCE unless addressed or genuinely worth adding to.]",
                );
            }
        } else if event.kind == EventKind::Signal && event.sender == "heartbeat" {
            header.push_str(
                "\n[Signal: heartbeat triage — act concisely only if genuinely needed, avoid redundant tool calls when details are already inline, and reply NO_UPDATE if nothing requires notifying the user.]",
            );
        } else if event.kind == EventKind::Signal {
            header.push_str(
                "\n[Signal: take any needed action; reply NO_UPDATE if nothing requires notifying the user.]",
            );
        }
        (system, format!("{header}\n{}", event.text), prompt_hash)
    }

    fn clear_failure_notice(&self, addr: &Address) {
        self.last_failure_notice
            .lock()
            .expect("failure notice lock poisoned")
            .remove(addr);
    }

    fn deliver_failure_notice(
        &self,
        event: &Event,
        text: &str,
        stream_id: Option<String>,
        progress: Option<TurnProgress>,
    ) {
        if stream_id.is_none() {
            let sig = failure_notice_signature(text);
            let now = Instant::now();
            let mut notices = self
                .last_failure_notice
                .lock()
                .expect("failure notice lock poisoned");
            if let Some((prev_sig, prev_at)) = notices.get(&event.addr) {
                if prev_sig == &sig && now.duration_since(*prev_at) < FAILURE_NOTICE_COOLDOWN {
                    eprintln!(
                        "kernel: suppressing duplicate failure notice ({sig}) on {}",
                        event.addr
                    );
                    return;
                }
            }
            if notices.len() >= MAX_TRACKED_FAILURE_NOTICES {
                notices.retain(|_, (_, at)| now.duration_since(*at) < FAILURE_NOTICE_COOLDOWN);
            }
            notices.insert(event.addr.clone(), (sig, now));
        }
        self.deliver_reply(event, text, stream_id, progress);
    }

    fn deliver_reply(
        &self,
        event: &Event,
        raw_reply: &str,
        stream_id: Option<String>,
        progress: Option<TurnProgress>,
    ) {
        let visible = strip_think_blocks(raw_reply);
        let trimmed = visible.trim();
        if is_silence_reply(trimmed) {
            // If a partial draft was already streamed, finalize it cleanly instead of leaving it dangling.
            if let Some(sid) = stream_id {
                let _ = self.outbox.push(&Outbound {
                    id: next_id("out"),
                    addr: event.addr.clone(),
                    text: String::new(),
                    ts_ms: now_ms(),
                    reply_to_bot: event.from_bot,
                    stream_id: Some(sid),
                    partial: false,
                    recipient_id: event.sender_id.clone(),
                    progress: None,
                });
            }
            return;
        }
        if event.addr.is_system() {
            let path = self.threads.last_reply_path(&event.addr);
            if let Err(err) = write_private_atomic(&path, format!("{trimmed}\n").as_bytes()) {
                eprintln!(
                    "kernel: failed writing system reply {}: {err}",
                    path.display()
                );
            }
            return;
        }
        let out = Outbound {
            id: next_id("out"),
            addr: event.addr.clone(),
            text: trimmed.to_string(),
            ts_ms: now_ms(),
            reply_to_bot: event.from_bot,
            stream_id,
            partial: false,
            recipient_id: event.sender_id.clone(),
            progress,
        };
        if let Err(err) = self.outbox.push(&out) {
            eprintln!(
                "kernel: failed writing outbox reply for {}: {err}",
                event.addr
            );
        }
    }

    pub(super) fn wait_for_drain(&self, timeout: Duration) {
        let deadline = Instant::now() + timeout;
        let mut guard = self.state.lock().expect("queue lock poisoned");
        guard.accepting = false;
        while !guard.active.is_empty() {
            let now = Instant::now();
            if now >= deadline {
                eprintln!(
                    "kernel: drain timed out with {} active address(es)",
                    guard.active.len()
                );
                break;
            }
            let (next, _) = self
                .drained
                .wait_timeout(guard, deadline.saturating_duration_since(now))
                .expect("drained condvar poisoned");
            guard = next;
        }
    }
}

fn read_cancel_requested_ms(path: &Path) -> Option<u64> {
    fs::read_to_string(path)
        .ok()
        .and_then(|raw| serde_json::from_str::<Value>(&raw).ok())
        .and_then(|v| v.get("requested_ms").and_then(Value::as_u64))
}

/// Remove any cancel marker that was written strictly before this turn started.
fn prune_stale_cancel_marker(path: &Path, turn_started_ms: u64) {
    if !path.exists() {
        return;
    }
    if let Some(req_ms) = read_cancel_requested_ms(path) {
        if req_ms < turn_started_ms {
            let _ = fs::remove_file(path);
        }
    }
}

/// Consume a cancel marker only if it was written at/after `turn_started_ms` (or has no timestamp).
fn consume_fresh_cancel_marker(path: &Path, turn_started_ms: u64) -> bool {
    if !path.exists() {
        return false;
    }
    let fresh = read_cancel_requested_ms(path).is_none_or(|req_ms| req_ms >= turn_started_ms);
    let _ = fs::remove_file(path);
    fresh
}
