//! The Mind: zero-tool turn kernel, per-address FIFO queues, and exact-deadline timer wheel.
//!
//! Knows nothing about Slack or any external platform. Events arrive on `agent.sock`
//! (or recover from `state/inbox/` on boot), run serially per [`Address`] and in parallel
//! across addresses, and send replies back through whichever adapter owns that address.

use crate::bus::{Bus, BusHandler};
use crate::engine::{Engine, TurnRequest};
use crate::error::Result;
use crate::protocol::{AdapterOp, Address, CtlOp, Event, EventKind, RpcResponse};
use crate::store::{
    iso_utc, next_id, now_ms, write_json_atomic, write_private_atomic, InboxSpool, Layout,
    SpooledEvent, ThreadRecord, ThreadStore, TimerStore,
};
use serde_json::json;
use std::collections::{HashMap, HashSet, VecDeque};
use std::fs;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::thread;
use std::time::Duration;

/// Exit code returned by `agent kernel` on graceful reload so `agent boot` respawns `bin/current`.
pub const EXIT_RELOAD: i32 = 75;

const DRAIN_TIMEOUT: Duration = Duration::from_secs(60);

const DEFAULT_SYSTEM_PROMPT: &str = "\
You are a personal agent operator running inside a minimal microkernel harness.
- You have full native shell access on this host. For persistent, long-running, or interactive work, use tmux sessions (and optionally wire tmux hooks to `agent ctl event` to wake yourself on completion).
- Your environment provides `AGENT_ROOT`, `AGENT_SOCK`, `AGENT_ADDR`, and `AGENT_BIN`.
- Use `agent ctl` for comms and lifecycle actions:
  - `agent ctl send <addr> <text>` — post to another conversation
  - `agent ctl read <addr> [--limit N] [--cursor C]` — read recent history
  - `agent ctl who <adapter>` — list contacts/people
  - `agent ctl wake <secs> <prompt> [--addr <addr>]` — schedule a durable one-shot wake-up
  - `agent ctl timers` / `agent ctl cancel-timer <id>` — inspect or cancel wake-ups
  - `agent ctl status` — inspect kernel state
  - `agent ctl promote <binary> [--addr <addr>] [--note <text>]` — safely deploy a rebuilt binary with automatic Layer 0 rollback
- Your final text reply posts directly back to the originating conversation (`AGENT_ADDR`). Reply with exactly `SILENCE` to post nothing.";

/// Reason [`run_kernel`] exited cleanly.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KernelExit {
    /// Stopped by SIGINT/SIGTERM or external shutdown flag.
    Shutdown,
    /// Stopped by `agent ctl reload`; Layer 0 should immediately spawn `bin/current`.
    Reload,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StopReason {
    Running,
    Shutdown,
    Reload,
}

struct QueueState {
    queues: HashMap<Address, VecDeque<SpooledEvent>>,
    active: HashSet<Address>,
    accepting_turns: bool,
}

struct KernelCore {
    layout: Layout,
    bus: Bus,
    engine: Arc<dyn Engine>,
    inbox: InboxSpool,
    threads: ThreadStore,
    timers: TimerStore,
    timer_lock: Mutex<()>,
    timer_wake: Condvar,
    queue_lock: Mutex<QueueState>,
    drained: Condvar,
    stop_reason: Mutex<StopReason>,
    stop_wake: Condvar,
    started_ms: u64,
    current_exe: String,
}

impl KernelCore {
    fn enqueue_spooled(self: &Arc<Self>, spooled: SpooledEvent) {
        let addr = spooled.event.addr.clone();
        let should_spawn = {
            let mut state = self.queue_lock.lock().expect("queue lock poisoned");
            if !state.accepting_turns {
                // Already persisted on disk in state/inbox/; the next kernel incarnation will run it.
                return;
            }
            state
                .queues
                .entry(addr.clone())
                .or_default()
                .push_back(spooled);
            state.active.insert(addr.clone())
        };
        if should_spawn {
            let core = Arc::clone(self);
            thread::spawn(move || core.run_address_worker(addr));
        }
    }

    fn run_address_worker(self: Arc<Self>, addr: Address) {
        loop {
            let next = {
                let mut state = self.queue_lock.lock().expect("queue lock poisoned");
                let item = if state.accepting_turns {
                    state.queues.get_mut(&addr).and_then(VecDeque::pop_front)
                } else {
                    None
                };
                if item.is_none() {
                    if state.queues.get(&addr).is_some_and(VecDeque::is_empty) {
                        state.queues.remove(&addr);
                    }
                    state.active.remove(&addr);
                    if state.active.is_empty() {
                        self.drained.notify_all();
                    }
                    return;
                }
                item
            };
            if let Some(spooled) = next {
                self.process_one(spooled);
            }
        }
    }

    fn process_one(&self, spooled: SpooledEvent) {
        let event = &spooled.event;
        let existing = match self.threads.load(&event.addr) {
            Ok(rec) => rec,
            Err(err) => {
                eprintln!("kernel: failed loading thread {}: {err}", event.addr);
                None
            }
        };
        let session_id = existing.as_ref().and_then(|r| r.session_id.as_deref());
        let prompt = self.build_prompt(event, session_id.is_none());
        let env = vec![
            (
                "AGENT_ROOT".into(),
                self.layout.root().display().to_string(),
            ),
            (
                "AGENT_SOCK".into(),
                self.layout.socket_path().display().to_string(),
            ),
            ("AGENT_ADDR".into(), event.addr.to_string()),
            ("AGENT_BIN".into(), self.current_exe.clone()),
        ];
        let req = TurnRequest {
            prompt: &prompt,
            session_id,
            workdir: self.layout.root(),
            env: &env,
        };

        let mut outcome = self.engine.run_turn(&req);
        if let Ok(ref turn) = outcome {
            if turn.response.trim().is_empty() {
                // Retry once on an empty turn, matching proven fleet reliability behavior.
                outcome = self.engine.run_turn(&req);
            }
        }

        match outcome {
            Ok(turn) => {
                let record = ThreadRecord {
                    addr: event.addr.clone(),
                    session_id: turn
                        .session_id
                        .or_else(|| existing.and_then(|r| r.session_id)),
                    last_model: turn.served_model,
                    updated_ms: now_ms(),
                };
                if let Err(err) = self.threads.save(&record) {
                    eprintln!("kernel: failed saving thread {}: {err}", event.addr);
                }
                self.deliver_reply(event, &turn.response);
            }
            Err(err) => {
                eprintln!("kernel: turn failed on {}: {err}", event.addr);
                if event.kind == EventKind::Message && !event.ambient {
                    self.deliver_reply(event, &format!("(turn failed: {err})"));
                }
            }
        }

        self.inbox.complete(&spooled.path);
    }

    fn build_prompt(&self, event: &Event, is_first_turn: bool) -> String {
        let mut sections = Vec::new();
        if is_first_turn {
            if let Ok(identity) = fs::read_to_string(self.layout.identity_path()) {
                let trimmed = identity.trim();
                if !trimmed.is_empty() {
                    sections.push(trimmed.to_string());
                }
            }
            let system = fs::read_to_string(self.layout.system_path())
                .ok()
                .filter(|s| !s.trim().is_empty())
                .unwrap_or_else(|| DEFAULT_SYSTEM_PROMPT.to_string());
            sections.push(system.trim().to_string());
        }

        let kind_label = match event.kind {
            EventKind::Message => "message",
            EventKind::Signal => "signal",
        };
        let mut header = format!(
            "[{kind_label} from {} on {} at {}]",
            event.sender,
            event.addr,
            iso_utc(event.ts_ms)
        );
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
        }
        sections.push(format!("{header}\n{}", event.text));
        sections.join("\n\n")
    }

    fn deliver_reply(&self, event: &Event, raw_reply: &str) {
        let trimmed = raw_reply.trim();
        if trimmed.is_empty() || trimmed == "SILENCE" || trimmed == "NO_UPDATE" {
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
        let op = AdapterOp::Send {
            addr: event.addr.clone(),
            text: trimmed.to_string(),
            reply_to_bot: event.from_bot,
        };
        match self.bus.call_adapter(event.addr.adapter(), op) {
            Ok(res) if res.ok => {}
            Ok(res) => eprintln!(
                "kernel: adapter {} rejected reply for {}: {}",
                event.addr.adapter(),
                event.addr,
                res.error.as_deref().unwrap_or("unknown error")
            ),
            Err(err) => eprintln!("kernel: could not deliver reply to {}: {err}", event.addr),
        }
    }

    fn request_stop(&self, reason: StopReason) {
        let mut guard = self.stop_reason.lock().expect("stop lock poisoned");
        if *guard == StopReason::Running {
            *guard = reason;
            self.stop_wake.notify_all();
        }
        self.timer_wake.notify_all();
    }

    fn wait_for_drain(&self, timeout: Duration) {
        let deadline = std::time::Instant::now() + timeout;
        let mut state = self.queue_lock.lock().expect("queue lock poisoned");
        state.accepting_turns = false;
        while !state.active.is_empty() {
            let now = std::time::Instant::now();
            if now >= deadline {
                eprintln!(
                    "kernel: drain timed out with {} active address(es)",
                    state.active.len()
                );
                break;
            }
            let (next, _) = self
                .drained
                .wait_timeout(state, deadline.saturating_duration_since(now))
                .expect("drained condvar poisoned");
            state = next;
        }
    }

    fn run_timer_loop(self: Arc<Self>) {
        loop {
            if *self.stop_reason.lock().expect("stop lock poisoned") != StopReason::Running {
                return;
            }
            let now = now_ms();
            let due = {
                let _guard = self.timer_lock.lock().expect("timer lock poisoned");
                self.timers.pop_due(now)
            };
            match due {
                Ok(entries) => {
                    for entry in entries {
                        let event = Event {
                            id: next_id("wake"),
                            addr: entry.addr,
                            kind: EventKind::Signal,
                            sender: "timer".into(),
                            text: format!("Wake-up: {}", entry.prompt),
                            ts_ms: now_ms(),
                            from_bot: false,
                            ambient: false,
                            addressed_to_other: false,
                        };
                        match self.inbox.push(&event) {
                            Ok(path) => self.enqueue_spooled(SpooledEvent { path, event }),
                            Err(err) => eprintln!("kernel: failed spooling timer wake-up: {err}"),
                        }
                    }
                }
                Err(err) => eprintln!("kernel: timer store error: {err}"),
            }

            let wait_for = {
                let _guard = self.timer_lock.lock().expect("timer lock poisoned");
                match self.timers.next_deadline_ms() {
                    Ok(Some(deadline_ms)) => {
                        let delta = deadline_ms.saturating_sub(now_ms());
                        Duration::from_millis(delta.clamp(50, 30_000))
                    }
                    _ => Duration::from_secs(30),
                }
            };

            let guard = self.timer_lock.lock().expect("timer lock poisoned");
            if *self.stop_reason.lock().expect("stop lock poisoned") != StopReason::Running {
                return;
            }
            let _ = self
                .timer_wake
                .wait_timeout(guard, wait_for)
                .expect("timer condvar poisoned");
        }
    }
}

struct KernelBusHandler {
    core: Arc<KernelCore>,
}

impl BusHandler for KernelBusHandler {
    fn on_event(&self, event: Event) -> Result<()> {
        let path = self.core.inbox.push(&event)?;
        self.core.enqueue_spooled(SpooledEvent { path, event });
        Ok(())
    }

    fn on_ctl(&self, op: CtlOp) -> RpcResponse {
        match op {
            CtlOp::Event { event } => match self.on_event(event) {
                Ok(()) => RpcResponse::ok(0, json!({ "queued": true })),
                Err(err) => RpcResponse::err(0, err.to_string()),
            },
            CtlOp::Send { addr, text } => {
                if addr.is_system() {
                    return RpcResponse::err(0, "cannot send directly to system:* address");
                }
                let adapter = addr.adapter().to_string();
                match self.core.bus.call_adapter(
                    &adapter,
                    AdapterOp::Send {
                        addr,
                        text,
                        reply_to_bot: false,
                    },
                ) {
                    Ok(res) => res,
                    Err(err) => RpcResponse::err(0, err.to_string()),
                }
            }
            CtlOp::Read {
                addr,
                limit,
                cursor,
            } => {
                let adapter = addr.adapter().to_string();
                match self.core.bus.call_adapter(
                    &adapter,
                    AdapterOp::Read {
                        addr,
                        limit: limit.clamp(1, 100),
                        cursor,
                    },
                ) {
                    Ok(res) => res,
                    Err(err) => RpcResponse::err(0, err.to_string()),
                }
            }
            CtlOp::Directory { adapter } => {
                match self.core.bus.call_adapter(&adapter, AdapterOp::Directory) {
                    Ok(res) => res,
                    Err(err) => RpcResponse::err(0, err.to_string()),
                }
            }
            CtlOp::Wake {
                delay_secs,
                addr,
                prompt,
            } => {
                let res = {
                    let _guard = self.core.timer_lock.lock().expect("timer lock poisoned");
                    self.core
                        .timers
                        .schedule(addr, delay_secs, &prompt, now_ms())
                };
                match res {
                    Ok(entry) => {
                        self.core.timer_wake.notify_all();
                        RpcResponse::ok(0, serde_json::to_value(entry).unwrap_or_default())
                    }
                    Err(err) => RpcResponse::err(0, err.to_string()),
                }
            }
            CtlOp::Timers => {
                let res = {
                    let _guard = self.core.timer_lock.lock().expect("timer lock poisoned");
                    self.core.timers.load()
                };
                match res {
                    Ok(list) => RpcResponse::ok(0, json!({ "timers": list })),
                    Err(err) => RpcResponse::err(0, err.to_string()),
                }
            }
            CtlOp::CancelTimer { id } => {
                let res = {
                    let _guard = self.core.timer_lock.lock().expect("timer lock poisoned");
                    self.core.timers.cancel(&id)
                };
                match res {
                    Ok(removed) => {
                        self.core.timer_wake.notify_all();
                        RpcResponse::ok(0, json!({ "removed": removed }))
                    }
                    Err(err) => RpcResponse::err(0, err.to_string()),
                }
            }
            CtlOp::Status => {
                let active = self
                    .core
                    .queue_lock
                    .lock()
                    .expect("queue lock poisoned")
                    .active
                    .len();
                let pending_timers = {
                    let _guard = self.core.timer_lock.lock().expect("timer lock poisoned");
                    self.core.timers.load().map(|t| t.len()).unwrap_or(0)
                };
                RpcResponse::ok(
                    0,
                    json!({
                        "pid": std::process::id(),
                        "root": self.core.layout.root(),
                        "socket": self.core.layout.socket_path(),
                        "started_ms": self.core.started_ms,
                        "uptime_ms": now_ms().saturating_sub(self.core.started_ms),
                        "adapters": self.core.bus.connected_adapters(),
                        "active_turns": active,
                        "threads": self.core.threads.count(),
                        "pending_timers": pending_timers,
                    }),
                )
            }
            CtlOp::Reload => {
                self.core.request_stop(StopReason::Reload);
                RpcResponse::ok(0, json!({ "reloading": true }))
            }
        }
    }
}

/// Run the microkernel until `external_stop` is set or `agent ctl reload` arrives.
///
/// Binds `run/agent.sock`, writes the `run/ready` handshake file, replays any durable
/// `state/inbox/` events, runs the timer wheel, and drains in-flight turns on exit.
///
/// # Errors
///
/// Returns an error if directories cannot be created, the socket cannot bind, or `run/ready`
/// cannot be written.
pub fn run_kernel(
    layout: Layout,
    engine: Arc<dyn Engine>,
    external_stop: Arc<AtomicBool>,
) -> Result<KernelExit> {
    layout.ensure_dirs()?;
    let bus = Bus::new(layout.socket_path());
    let listener = bus.bind()?;
    let started_ms = now_ms();
    let current_exe = std::env::current_exe()
        .unwrap_or_else(|_| PathBuf::from("agent"))
        .display()
        .to_string();

    let core = Arc::new(KernelCore {
        inbox: InboxSpool::new(layout.inbox_dir()),
        threads: ThreadStore::new(layout.threads_dir()),
        timers: TimerStore::new(layout.timers_path()),
        layout: layout.clone(),
        bus: bus.clone(),
        engine,
        timer_lock: Mutex::new(()),
        timer_wake: Condvar::new(),
        queue_lock: Mutex::new(QueueState {
            queues: HashMap::new(),
            active: HashSet::new(),
            accepting_turns: true,
        }),
        drained: Condvar::new(),
        stop_reason: Mutex::new(StopReason::Running),
        stop_wake: Condvar::new(),
        started_ms,
        current_exe,
    });

    let bus_stop = Arc::new(AtomicBool::new(false));
    let handler = Arc::new(KernelBusHandler {
        core: Arc::clone(&core),
    });
    let bus_thread = {
        let bus = bus.clone();
        let bus_stop = Arc::clone(&bus_stop);
        thread::spawn(move || bus.serve(listener, handler, bus_stop))
    };

    let timer_thread = {
        let core = Arc::clone(&core);
        thread::spawn(move || core.run_timer_loop())
    };

    // Signal readiness to Layer 0 only after the socket is accepting connections.
    write_json_atomic(
        &layout.ready_path(),
        &json!({
            "pid": std::process::id(),
            "started_ms": started_ms,
            "socket": layout.socket_path(),
        }),
    )?;

    // Recover any spooled events that survived a previous crash or self-reload.
    for spooled in core.inbox.load_pending()? {
        core.enqueue_spooled(spooled);
    }

    // Wait for either external SIGINT/SIGTERM or an in-band CtlOp::Reload.
    let exit_reason = {
        let mut guard = core.stop_reason.lock().expect("stop lock poisoned");
        loop {
            if *guard != StopReason::Running {
                break *guard;
            }
            if external_stop.load(Ordering::Relaxed) {
                *guard = StopReason::Shutdown;
                break StopReason::Shutdown;
            }
            let (next, _) = core
                .stop_wake
                .wait_timeout(guard, Duration::from_millis(100))
                .expect("stop condvar poisoned");
            guard = next;
        }
    };

    // Allow CtlOp::Reload response to flush before closing the socket, then drain turns.
    thread::sleep(Duration::from_millis(50));
    let _ = fs::remove_file(layout.ready_path());
    core.wait_for_drain(DRAIN_TIMEOUT);
    bus_stop.store(true, Ordering::Relaxed);
    core.timer_wake.notify_all();
    let _ = bus_thread.join();
    let _ = timer_thread.join();

    Ok(match exit_reason {
        StopReason::Reload => KernelExit::Reload,
        StopReason::Shutdown | StopReason::Running => KernelExit::Shutdown,
    })
}
