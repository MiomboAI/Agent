//! The Mind: ultra-minimal file-spool turn kernel.
//!
//! Polls `state/inbox/` and `state/timers/`, runs turns serially per [`Address`] and in
//! parallel across addresses via the configured [`Engine`] plugin, and writes replies
//! atomically to `state/outbox/<plugin>/`. Zero sockets, zero platform code, zero LLM tools.

use crate::engine::{Engine, TurnRequest};
use crate::error::Result;
use crate::store::{
    iso_utc, next_id, now_ms, write_json_atomic, write_private_atomic, Address, Event, EventKind,
    EventLog, InboxSpool, Layout, LogDirection, NewMemoryEntry, Outbound, OutboxSpool,
    SpooledEvent, ThreadRecord, ThreadStore, TimerStore,
};
use serde_json::json;
use std::collections::{HashMap, HashSet, VecDeque};
use std::fs;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::thread;
use std::time::{Duration, Instant};

/// Exit code returned on graceful reload so Layer 0 (`agent boot`) respawns `bin/current`.
pub const EXIT_RELOAD: i32 = 75;

const POLL_INTERVAL: Duration = Duration::from_millis(50);
const DRAIN_TIMEOUT: Duration = Duration::from_secs(60);
const MAX_HOT_MEMORY_CHARS: usize = 8_000;

const DEFAULT_SYSTEM_PROMPT: &str = "\
You are a personal agent operator running inside a minimal file-spool microkernel.
- You have full native shell access on this host. Use tmux for persistent, long-running, or interactive sessions (and optionally wire tmux hooks to `agent ctl event` to wake yourself on completion).
- Your environment provides `AGENT_ROOT`, `AGENT_ADDR`, and `AGENT_BIN`.
- Memory (Bitter-Lesson 3-tier):
  - L2 immutable verbatim log: `$AGENT_ROOT/state/memory/events.jsonl` (never auto-compressed; searchable directly with `rg`/`jq`).
  - L1 high-scent index (SQLite FTS5 + SQL): `agent ctl memory search <query>`, `agent ctl memory read --from N --to M`, `agent ctl memory sessions`, `agent ctl memory sql \"SELECT ...\"`, `agent ctl memory describe`.
  - L0 hot cache (optional): `$AGENT_ROOT/memory.md` — keep tiny (only high-frequency facts like preferences/timezones) and cite source `seq` numbers so stale facts can be verified against L2; defer deep recall to query-time search.
- Multi-CLI parallel workers: your configured engine only fixes the front-end coordinator. You can run any installed coding CLI (`agy`, `claude`, `codex`, `grok`, `kimi`, `muse`, `pi` — check `agent plugins`) simultaneously in parallel tmux sessions:
  - `agent ctl workers spawn <engine> <prompt...> [--name X] [--cwd DIR] [--model M] [--effort E] [--resume WORKER]` — starts `<engine>` in a detached tmux session and drops a completion signal into your inbox when finished (no polling needed)
  - `agent ctl workers run <engine> <prompt...> [--cwd DIR] [--model M]` — synchronous one-shot sub-call to any engine
  - `agent ctl workers list|peek|read|kill` — monitor live tmux panes, read full JSON results, or stop workers
- Use `agent ctl` for comms, wake-ups, and self-modification:
  - `agent ctl send <addr> <text>` / `agent ctl read <addr>` / `agent ctl who <plugin>`
  - `agent ctl wake <secs> <prompt> [--addr <addr>]` / `agent ctl timers` / `agent ctl cancel-timer <id>`
  - `agent ctl status`
  - `agent ctl promote <binary> [--addr <addr>] [--note <text>]` — safely deploy a rebuilt binary with automatic Layer 0 rollback
- Your final text reply posts directly back to the originating conversation (`AGENT_ADDR`). Reply with exactly `SILENCE` to post nothing.";

/// Clean exit reason from [`run_kernel`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KernelExit {
    /// Stopped by SIGINT/SIGTERM or external shutdown flag.
    Shutdown,
    /// Stopped by `run/reload` trigger; Layer 0 should immediately spawn `bin/current`.
    Reload,
}

struct QueueState {
    queues: HashMap<Address, VecDeque<SpooledEvent>>,
    active: HashSet<Address>,
    in_flight_files: HashSet<PathBuf>,
    accepting: bool,
}

struct KernelCore {
    layout: Layout,
    engine: Arc<dyn Engine>,
    inbox: InboxSpool,
    outbox: OutboxSpool,
    threads: ThreadStore,
    timers: TimerStore,
    event_log: EventLog,
    state: Mutex<QueueState>,
    drained: Condvar,
    current_exe: String,
}

impl KernelCore {
    fn enqueue_new_inbox_files(self: &Arc<Self>) {
        let pending = match self.inbox.scan() {
            Ok(list) => list,
            Err(err) => {
                eprintln!("kernel: inbox scan failed: {err}");
                return;
            }
        };
        for spooled in pending {
            let addr = spooled.event.addr.clone();
            let should_spawn = {
                let mut guard = self.state.lock().expect("queue lock poisoned");
                if !guard.accepting || !guard.in_flight_files.insert(spooled.path.clone()) {
                    continue;
                }
                guard
                    .queues
                    .entry(addr.clone())
                    .or_default()
                    .push_back(spooled);
                guard.active.insert(addr.clone())
            };
            if should_spawn {
                let core = Arc::clone(self);
                thread::spawn(move || core.run_address_worker(addr));
            }
        }
    }

    fn fire_due_timers(&self) {
        let due = match self.timers.pop_due(now_ms()) {
            Ok(list) => list,
            Err(err) => {
                eprintln!("kernel: timer scan failed: {err}");
                return;
            }
        };
        for entry in due {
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
            if let Err(err) = self.inbox.push(&event) {
                eprintln!("kernel: failed spooling due timer {}: {err}", entry.id);
            }
        }
    }

    fn run_address_worker(self: Arc<Self>, addr: Address) {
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
                    if guard.active.is_empty() {
                        self.drained.notify_all();
                    }
                    return;
                }
                item
            };
            if let Some(spooled) = next {
                self.process_one(&spooled);
                self.inbox.complete(&spooled.path);
                self.state
                    .lock()
                    .expect("queue lock poisoned")
                    .in_flight_files
                    .remove(&spooled.path);
            }
        }
    }

    fn process_one(&self, spooled: &SpooledEvent) {
        let event = &spooled.event;
        let existing = match self.threads.load(&event.addr) {
            Ok(rec) => rec,
            Err(err) => {
                eprintln!("kernel: failed loading thread {}: {err}", event.addr);
                None
            }
        };
        let session_id = existing.as_ref().and_then(|r| r.session_id.as_deref());
        if let Err(err) = self.event_log.append(NewMemoryEntry {
            addr: &event.addr,
            direction: LogDirection::In,
            kind: event.kind,
            sender: &event.sender,
            session_id,
            model: None,
            text: &event.text,
            ts_ms: event.ts_ms,
        }) {
            eprintln!("kernel: failed appending inbound memory log: {err}");
        }
        let prompt = self.build_prompt(event, session_id.is_none());
        let env = vec![
            (
                "AGENT_ROOT".into(),
                self.layout.root().display().to_string(),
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
                if let Err(err) = self.event_log.append(NewMemoryEntry {
                    addr: &event.addr,
                    direction: LogDirection::Out,
                    kind: event.kind,
                    sender: "agent",
                    session_id: record.session_id.as_deref(),
                    model: record.last_model.as_deref(),
                    text: &turn.response,
                    ts_ms: record.updated_ms,
                }) {
                    eprintln!("kernel: failed appending outbound memory log: {err}");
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
            if let Ok(hot_cache) = fs::read_to_string(self.layout.memory_cache_path()) {
                let trimmed = hot_cache.trim();
                if !trimmed.is_empty() {
                    let body: String = trimmed.chars().take(MAX_HOT_MEMORY_CHARS).collect();
                    let suffix = if trimmed.chars().count() > MAX_HOT_MEMORY_CHARS {
                        "\n…(truncated; keep memory.md concise and query state/memory/events.jsonl for detail)"
                    } else {
                        ""
                    };
                    sections.push(format!("[L0 Hot Memory Cache (memory.md)]\n{body}{suffix}"));
                }
            }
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
        let out = Outbound {
            id: next_id("out"),
            addr: event.addr.clone(),
            text: trimmed.to_string(),
            ts_ms: now_ms(),
            reply_to_bot: event.from_bot,
        };
        if let Err(err) = self.outbox.push(&out) {
            eprintln!(
                "kernel: failed writing outbox reply for {}: {err}",
                event.addr
            );
        }
    }

    fn wait_for_drain(&self, timeout: Duration) {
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

/// Run the file-spool kernel until `stop` is set or `run/reload` appears.
///
/// # Errors
///
/// Returns an error if directories or `run/ready` cannot be created.
pub fn run_kernel(
    layout: Layout,
    engine: Arc<dyn Engine>,
    stop: Arc<AtomicBool>,
) -> Result<KernelExit> {
    layout.ensure_dirs()?;
    let _ = fs::remove_file(layout.reload_path());
    let started_ms = now_ms();
    let current_exe = std::env::current_exe()
        .unwrap_or_else(|_| PathBuf::from("agent"))
        .display()
        .to_string();

    let core = Arc::new(KernelCore {
        inbox: InboxSpool::new(layout.inbox_dir()),
        outbox: OutboxSpool::new(layout.outbox_root()),
        threads: ThreadStore::new(layout.threads_dir()),
        timers: TimerStore::new(layout.timers_dir()),
        event_log: EventLog::open(layout.event_log_path()),
        layout: layout.clone(),
        engine,
        state: Mutex::new(QueueState {
            queues: HashMap::new(),
            active: HashSet::new(),
            in_flight_files: HashSet::new(),
            accepting: true,
        }),
        drained: Condvar::new(),
        current_exe,
    });

    write_json_atomic(
        &layout.ready_path(),
        &json!({ "pid": std::process::id(), "started_ms": started_ms }),
    )?;

    let mut exit = KernelExit::Shutdown;
    let mut last_timer_check = Instant::now()
        .checked_sub(Duration::from_secs(1))
        .unwrap_or_else(Instant::now);

    while !stop.load(Ordering::Relaxed) {
        if layout.reload_path().exists() {
            let _ = fs::remove_file(layout.reload_path());
            exit = KernelExit::Reload;
            break;
        }
        if last_timer_check.elapsed() >= Duration::from_millis(250) {
            core.fire_due_timers();
            last_timer_check = Instant::now();
        }
        core.enqueue_new_inbox_files();
        thread::sleep(POLL_INTERVAL);
    }

    let _ = fs::remove_file(layout.ready_path());
    core.wait_for_drain(DRAIN_TIMEOUT);
    Ok(exit)
}
