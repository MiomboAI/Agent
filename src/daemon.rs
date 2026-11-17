//! Daemon mode: the long-running service loop.
//!
//! Turns are enqueued per conversation key: serial within a
//! conversation, parallel across conversations (the JS `enqueue`
//! over a promise chain per key). A Socket Mode thread feeds
//! inbound messages into the channel, and a heartbeat loop thread
//! paces ticks ([`crate::heartbeat::HEARTBEAT_TICK_MS`], 60s); each
//! due conversation's check queues behind its own user turns. An
//! agent's one-shot wake-ups are checked on the same tick and queued
//! in the conversations that set them, after durable removal.
//! SIGTERM/SIGINT set the shared stop flag; every loop checks it.

use crate::app::{App, HandleOutcome};
use crate::engine::Engine;
use crate::lease::Lease;
use crate::transport::{InboundMessage, Outgoing, Transport};
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{Receiver, RecvTimeoutError, Sender};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

pub enum DaemonEvent {
    Inbound(InboundMessage),
    /// A `block_actions` payload (a choice-button click), with the
    /// bot's user id and the clicker's resolved display name.
    BlockAction {
        payload: serde_json::Value,
        bot_user_id: String,
        user_name: Option<String>,
    },
    HeartbeatTick,
}

pub fn now_ms() -> u64 {
    crate::state::now_ms()
}

const BRIDGE_MENTION_GRACE: Duration = Duration::from_secs(2);
const BRIDGE_DEDUP_RETENTION: Duration = Duration::from_secs(300);

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct DeliveryKey {
    channel: String,
    message_ts: String,
}

impl DeliveryKey {
    fn new(msg: &InboundMessage) -> Self {
        Self { channel: msg.channel.clone(), message_ts: msg.message_ts.clone().unwrap_or_default() }
    }
}

#[derive(Debug)]
struct PendingDelivery {
    key: DeliveryKey,
    message: InboundMessage,
    received_at: Instant,
}

#[derive(Debug, Default)]
struct DeliveryDedup {
    pending: Vec<PendingDelivery>,
    handled: HashMap<DeliveryKey, Instant>,
}

impl DeliveryDedup {
    fn route(&mut self, msg: InboundMessage, now: Instant) -> Option<InboundMessage> {
        if !msg.is_bridge || msg.message_ts.as_deref().unwrap_or("").is_empty() {
            return Some(msg);
        }
        self.handled
            .retain(|_, handled_at| now.saturating_duration_since(*handled_at) < BRIDGE_DEDUP_RETENTION);
        let key = DeliveryKey::new(&msg);
        if self.handled.contains_key(&key) {
            return None;
        }
        if msg.is_mention {
            self.pending.retain(|pending| pending.key != key);
            self.handled.insert(key, now);
            return Some(msg);
        }
        // Waiting briefly lets the app_mention copy carry addressed intent.
        if !self.pending.iter().any(|pending| pending.key == key) {
            self.pending.push(PendingDelivery { key, message: msg, received_at: now });
        }
        None
    }

    fn due(&mut self, now: Instant) -> Vec<InboundMessage> {
        let pending = std::mem::take(&mut self.pending);
        let mut due = Vec::new();
        for delivery in pending {
            if now.saturating_duration_since(delivery.received_at) >= BRIDGE_MENTION_GRACE {
                self.handled.insert(delivery.key, now);
                due.push(delivery.message);
            } else {
                self.pending.push(delivery);
            }
        }
        due
    }
}

/// Arm SIGTERM/SIGINT to set `stop`. The loops all poll it, so
/// shutdown is graceful rather than immediate.
pub fn install_signal_handlers(stop: &Arc<AtomicBool>) -> Result<(), String> {
    #[cfg(unix)]
    {
        signal_hook::flag::register(signal_hook::consts::SIGTERM, Arc::clone(stop))
            .map_err(|e| format!("SIGTERM handler: {e}"))?;
        signal_hook::flag::register(signal_hook::consts::SIGINT, Arc::clone(stop))
            .map_err(|e| format!("SIGINT handler: {e}"))?;
    }
    Ok(())
}

/// The heartbeat loop thread: sends a tick every `tick` until stopped.
pub fn spawn_heartbeat_thread(
    tx: Sender<DaemonEvent>,
    stop: Arc<AtomicBool>,
    tick: Duration,
) -> std::thread::JoinHandle<()> {
    std::thread::spawn(move || {
        eprintln!("heartbeat armed ({}s tick, 5m cycle)", tick.as_secs());
        while !stop.load(Ordering::Relaxed) {
            // Sleep in slices so shutdown does not wait a full tick.
            let mut waited = Duration::ZERO;
            while waited < tick && !stop.load(Ordering::Relaxed) {
                std::thread::sleep(Duration::from_millis(100));
                waited += Duration::from_millis(100);
            }
            if stop.load(Ordering::Relaxed) {
                break;
            }
            if tx.send(DaemonEvent::HeartbeatTick).is_err() {
                break;
            }
        }
    })
}

fn is_quota_error(msg: &str) -> bool {
    let m = msg.to_lowercase();
    m.contains("usage limit") || m.contains("quota exceeded") || m.contains("429")
}

const SOCKET_WATCHDOG_THRESHOLD: Duration = Duration::from_secs(600);
const LEASE_JOB_KEY: &str = "__liveness_lease";
const LEASE_RENEW_TICKS: u8 = 5;

fn lease_socket_healthy(liveness: &crate::transport::SocketLiveness, now: Instant) -> bool {
    liveness.idle_at(now) <= SOCKET_WATCHDOG_THRESHOLD && !liveness.reconnect_requested()
}

fn check_socket_liveness(
    liveness: &crate::transport::SocketLiveness,
    now: Instant,
    threshold: Duration,
) {
    let idle = liveness.idle_at(now);
    if idle > threshold && liveness.request_reconnect() {
        eprintln!(
            "daemon: WARNING socket liveness: no inbound frame for {idle:?} exceeds {threshold:?} threshold; forcing reconnect"
        );
    }
}

/// Run the service loop until `stop` is set or every event sender is
/// gone. Turns are enqueued per conversation key (the JS `enqueue`):
/// one turn at a time per conversation, in message order, while
/// other conversations proceed in parallel on worker threads. The
/// JS achieves the same shape with a promise chain per key, which
/// drops same-conversation races while never blocking others behind
/// a minutes-long engine turn. Heartbeat checks for a conversation
/// queue behind its user turns, exactly as there. Engine failures on
/// a user turn earn one apology post (quota failures get their own
/// wording). On shutdown, in-flight workers are left detached — the
/// JS exit is immediate too.
pub fn run<E, T>(app: App<E, T>, events: Receiver<DaemonEvent>, stop: Arc<AtomicBool>) -> Result<(), String>
where
    E: Engine + Send + Sync + 'static,
    T: Transport + Send + Sync + 'static,
{
    run_with_socket_liveness(app, events, stop, None)
}

/// [`run`] with a socket watchdog checked on every heartbeat tick.
pub fn run_with_socket_liveness<E, T>(
    app: App<E, T>,
    events: Receiver<DaemonEvent>,
    stop: Arc<AtomicBool>,
    socket_liveness: Option<Arc<crate::transport::SocketLiveness>>,
) -> Result<(), String>
where
    E: Engine + Send + Sync + 'static,
    T: Transport + Send + Sync + 'static,
{
    run_with_lease(app, events, stop, socket_liveness, None)
}

/// Run with an optional Slack liveness lease. The initial alarm and renewals
/// use a reserved worker key; HTTP never blocks the dispatcher or user turns.
/// A lease requires socket liveness, so offline/mock daemons never renew one.
pub fn run_with_lease<E, T>(
    app: App<E, T>,
    events: Receiver<DaemonEvent>,
    stop: Arc<AtomicBool>,
    socket_liveness: Option<Arc<crate::transport::SocketLiveness>>,
    lease: Option<Lease>,
) -> Result<(), String>
where
    E: Engine + Send + Sync + 'static,
    T: Transport + Send + Sync + 'static,
{
    enum Job {
        Inbound(InboundMessage),
        BlockAction { payload: serde_json::Value, bot_user_id: String, user_name: Option<String> },
        Heartbeat(String),
        WakeUp(String),
        Lease {
            lease: Arc<Mutex<Lease>>,
            liveness: Arc<crate::transport::SocketLiveness>,
            stop: Arc<AtomicBool>,
        },
    }

    let app = Arc::new(app);
    let (done_tx, done_rx) = std::sync::mpsc::channel::<String>();
    type Queues = std::collections::HashMap<String, std::collections::VecDeque<Job>>;
    let mut queues: Queues = std::collections::HashMap::new();
    let mut active: std::collections::HashSet<String> = std::collections::HashSet::new();
    let mut deliveries = DeliveryDedup::default();
    let lease = lease.zip(socket_liveness.as_ref()).map(|(lease, liveness)| {
        (Arc::new(Mutex::new(lease)), Arc::clone(liveness))
    });
    let mut lease_ticks = 0;

    fn spawn_job<E, T>(app: &Arc<App<E, T>>, done: &std::sync::mpsc::Sender<String>, key: String, job: Job)
    where
        E: Engine + Send + Sync + 'static,
        T: Transport + Send + Sync + 'static,
    {
        let app = Arc::clone(app);
        let done = done.clone();
        std::thread::spawn(move || {
            match job {
                Job::Inbound(msg) => {
                    let channel = msg.channel.clone();
                    let thread_ts = msg.reply_thread_ts.clone();
                    match app.handle_inbound(&msg) {
                        Ok(HandleOutcome::Posted) => eprintln!("daemon: replied key={}", msg.key),
                        Ok(HandleOutcome::Saved) => eprintln!("daemon: saved reply key={}", msg.key),
                        Ok(HandleOutcome::Silence) => {
                            eprintln!("daemon: bridge silence key={}", msg.key)
                        }
                        Ok(HandleOutcome::Empty) => {
                            eprintln!("daemon: empty reply key={}", msg.key)
                        }
                        Ok(HandleOutcome::Skipped) => {
                            eprintln!("daemon: bridge turn skipped key={}", msg.key)
                        }
                        Ok(HandleOutcome::Setup) => {
                            eprintln!("daemon: setup turn key={}", msg.key)
                        }
                        Err(e) => {
                            eprintln!("daemon: engine turn failed key={}: {e}", msg.key);
                            let text = if is_quota_error(&e) {
                                "I have reached the usage limit on the service that powers me, so I cannot complete that right now \u{2014} and asking again will not change that until the limit resets. My operator can see the exact reset time and the options."
                            } else {
                                "My apologies \u{2014} I was unable to complete that. The failure has been recorded. Ask me to try again and I will."
                            };
                            if let Err(post_err) = app.transport.post(Outgoing::Message {
                                channel,
                                thread_ts,
                                text: text.to_string(),
                                markdown: None,
                            }) {
                                eprintln!("daemon: error reply failed: {post_err}");
                            }
                        }
                    }
                }
                Job::BlockAction { payload, bot_user_id, user_name } => {
                    match app.handle_block_action(&payload, &bot_user_id, user_name.as_deref()) {
                        Ok(Some(outcome)) => {
                            eprintln!("daemon: choice handled outcome={outcome:?}")
                        }
                        Ok(None) => eprintln!("daemon: block action ignored"),
                        Err(e) => eprintln!("daemon: block action failed: {e}"),
                    }
                }
                Job::Heartbeat(hb_key) => {
                    if let Some(decision) = app.heartbeat_for_key(&hb_key, now_ms()) {
                        eprintln!("heartbeat key={hb_key} decision={decision:?}");
                    }
                }
                Job::WakeUp(prompt) => {
                    match app.handle_wake_up(&key, &prompt) {
                        Ok(outcome) => eprintln!("wake-up key={key} outcome={outcome:?}"),
                        Err(e) => eprintln!("wake-up failed key={key}: {e}"),
                    }
                }
                Job::Lease { lease, liveness, stop } => {
                    // Recheck in the worker: health can change after dispatch.
                    if !stop.load(Ordering::Relaxed)
                        && lease_socket_healthy(&liveness, Instant::now())
                    {
                        if let Err(error) = lease.lock().expect("lease lock poisoned").renew(now_ms() / 1000) {
                            eprintln!("daemon: liveness lease renewal failed: {error}");
                        }
                    }
                }
            }
            let _ = done.send(key);
        });
    }

    let lease_job = || lease.as_ref().map(|(lease, liveness)| Job::Lease {
        lease: Arc::clone(lease),
        liveness: Arc::clone(liveness),
        stop: Arc::clone(&stop),
    });
    // Arm at boot, after App has loaded successfully. A boot failure leaves the
    // previous process's alarm untouched, and shutdown deliberately leaves it armed.
    if let Some(job) = lease_job() {
        active.insert(LEASE_JOB_KEY.to_string());
        spawn_job(&app, &done_tx, LEASE_JOB_KEY.to_string(), job);
    }
    eprintln!("daemon: service loop running");
    while !stop.load(Ordering::Relaxed) {
        let dispatch = |key: String, job: Job, queues: &mut Queues, active: &mut std::collections::HashSet<String>| {
            if active.contains(&key) {
                queues.entry(key).or_default().push_back(job);
            } else {
                active.insert(key.clone());
                spawn_job(&app, &done_tx, key, job);
            }
        };
        match events.recv_timeout(Duration::from_millis(100)) {
            Ok(DaemonEvent::Inbound(msg)) => {
                if let Some(msg) = deliveries.route(msg, Instant::now()) {
                    let key = msg.key.clone();
                    dispatch(key, Job::Inbound(msg), &mut queues, &mut active);
                }
            }
            Ok(DaemonEvent::BlockAction { payload, bot_user_id, user_name }) => {
                // Queue behind the conversation the button encodes,
                // as the JS does through its message handler.
                let key = crate::transport::parse_block_action(&payload, &bot_user_id)
                    .and_then(|a| a.encoded_key)
                    .unwrap_or_else(|| "block_actions".to_string());
                dispatch(
                    key,
                    Job::BlockAction { payload, bot_user_id, user_name },
                    &mut queues,
                    &mut active,
                );
            }
            Ok(DaemonEvent::HeartbeatTick) => {
                let now = now_ms();
                if let Some(liveness) = &socket_liveness {
                    check_socket_liveness(liveness, Instant::now(), SOCKET_WATCHDOG_THRESHOLD);
                }
                lease_ticks = (lease_ticks + 1) % LEASE_RENEW_TICKS;
                if lease_ticks == 0 && !active.contains(LEASE_JOB_KEY) {
                    if let Some(job) = lease_job() {
                        // Coalesce slow renewals instead of building a backlog.
                        dispatch(LEASE_JOB_KEY.to_string(), job, &mut queues, &mut active);
                    }
                }
                // The store commits removal before returning jobs. A crash
                // may lose a queued wake-up, but can never refire it.
                match app.take_due_timers(now / 1000) {
                    Ok(timers) => {
                        for timer in timers {
                            dispatch(timer.conversation_key, Job::WakeUp(timer.prompt), &mut queues, &mut active);
                        }
                    }
                    Err(error) => eprintln!("daemon: timers check failed: {error}"),
                }
                for key in app.heartbeat_tick_jobs(now) {
                    dispatch(key.clone(), Job::Heartbeat(key), &mut queues, &mut active);
                }
            }
            Err(RecvTimeoutError::Timeout) => {}
            Err(RecvTimeoutError::Disconnected) => break,
        }
        while let Ok(key) = done_rx.try_recv() {
            active.remove(&key);
            if let Some(queue) = queues.get_mut(&key) {
                if let Some(job) = queue.pop_front() {
                    active.insert(key.clone());
                    spawn_job(&app, &done_tx, key, job);
                }
            }
        }
        for msg in deliveries.due(Instant::now()) {
            let key = msg.key.clone();
            dispatch(key, Job::Inbound(msg), &mut queues, &mut active);
        }
    }
    eprintln!("daemon: stopping");
    Ok(())
}

#[cfg(test)]
#[path = "daemon_lease_tests.rs"]
mod lease_tests;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn watchdog_forces_reconnect_after_threshold() {
        let liveness = crate::transport::SocketLiveness::new();
        let last_io = Instant::now();
        liveness.note_io_at(last_io);
        check_socket_liveness(&liveness, last_io + SOCKET_WATCHDOG_THRESHOLD, SOCKET_WATCHDOG_THRESHOLD);
        assert!(!liveness.reconnect_requested(), "the idle time must exceed the threshold");
        check_socket_liveness(
            &liveness,
            last_io + SOCKET_WATCHDOG_THRESHOLD + Duration::from_millis(1),
            SOCKET_WATCHDOG_THRESHOLD,
        );
        assert!(liveness.reconnect_requested(), "stale socket is forcibly reconnected");
    }

    #[test]
    fn lease_requires_recent_socket_activity_without_a_pending_reconnect() {
        let liveness = crate::transport::SocketLiveness::new();
        let now = Instant::now();
        liveness.note_io_at(now);
        assert!(lease_socket_healthy(&liveness, now + SOCKET_WATCHDOG_THRESHOLD));
        assert!(!lease_socket_healthy(&liveness, now + SOCKET_WATCHDOG_THRESHOLD + Duration::from_millis(1)));
        liveness.request_reconnect();
        assert!(!lease_socket_healthy(&liveness, now));
    }
}
