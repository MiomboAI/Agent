//! Optional boot-time configuration and the independent secondary-cron timer.

use crate::daemon::DaemonEvent;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::Sender;
use std::sync::Arc;
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

/// The schedule and instruction for this agent's secondary cron.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SecondaryCronConfig {
    pub interval: Duration,
    pub prompt: String,
}

impl SecondaryCronConfig {
    /// Read the optional schedule once at boot; invalid settings disable it.
    pub fn from_env() -> Option<Self> {
        let interval = std::env::var("SECONDARY_CRON_INTERVAL_MINUTES").ok();
        let prompt = std::env::var("SECONDARY_CRON_PROMPT").ok();
        Self::parse(interval.as_deref(), prompt.as_deref())
    }

    fn parse(interval: Option<&str>, prompt: Option<&str>) -> Option<Self> {
        let minutes: f64 = interval?.trim().parse().ok()?;
        let prompt = prompt?;
        if !minutes.is_finite() || minutes <= 0.0 || prompt.trim().is_empty() {
            return None;
        }
        let interval = Duration::try_from_secs_f64(minutes * 60.0).ok()?;
        if interval.is_zero() || Instant::now().checked_add(interval).is_none() {
            return None;
        }
        Some(Self {
            interval,
            prompt: prompt.to_string(),
        })
    }
}

/// Spawn a timer that queues its first turn after one complete interval.
///
/// Turns execute through the daemon's conversation queues. The timer only
/// sends events and polls shutdown at most every 100 milliseconds.
pub fn spawn_thread(
    tx: Sender<DaemonEvent>,
    stop: Arc<AtomicBool>,
    interval: Duration,
) -> JoinHandle<()> {
    thread::spawn(move || {
        // Configuration rejects zero, but direct callers must not create
        // an unbounded event-producing loop either.
        if interval.is_zero() {
            return;
        }
        eprintln!(
            "secondary cron armed ({}s interval)",
            interval.as_secs_f64()
        );
        while !stop.load(Ordering::Relaxed) {
            let started = Instant::now();
            while !stop.load(Ordering::Relaxed) {
                let remaining = interval.saturating_sub(started.elapsed());
                if remaining.is_zero() {
                    break;
                }
                thread::sleep(remaining.min(Duration::from_millis(100)));
            }
            if stop.load(Ordering::Relaxed) {
                break;
            }
            if tx.send(DaemonEvent::SecondaryCronTick).is_err() {
                break;
            }
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::mpsc;

    #[test]
    fn missing_or_invalid_settings_disable_cron() {
        assert!(SecondaryCronConfig::parse(None, Some("check in")).is_none());
        assert!(SecondaryCronConfig::parse(Some("5"), None).is_none());
        for prompt in ["", " \n\t"] {
            assert!(SecondaryCronConfig::parse(Some("5"), Some(prompt)).is_none());
        }
        for interval in [
            "", "no", "0", "-0", "-1", "NaN", "inf", "-inf", "1e309", "1e308", "1e18", "1e-30",
        ] {
            assert!(
                SecondaryCronConfig::parse(Some(interval), Some("check in")).is_none(),
                "invalid interval {interval:?} enabled cron"
            );
        }
    }

    #[test]
    fn fractional_minutes_preserve_the_instruction() {
        let config = SecondaryCronConfig::parse(Some(" 0.125 "), Some(" Check in.\n"))
            .expect("valid fractional minutes");
        assert_eq!(config.interval, Duration::from_millis(7500));
        assert_eq!(config.prompt, " Check in.\n");
        assert_eq!(
            SecondaryCronConfig::parse(Some("2"), Some("hello"))
                .expect("whole minutes")
                .interval,
            Duration::from_secs(120)
        );
    }

    fn join_promptly(handle: JoinHandle<()>) {
        let deadline = Instant::now() + Duration::from_secs(2);
        while !handle.is_finished() && Instant::now() < deadline {
            thread::sleep(Duration::from_millis(5));
        }
        assert!(
            handle.is_finished(),
            "secondary-cron timer did not stop promptly"
        );
        handle.join().expect("secondary-cron timer panicked");
    }

    #[test]
    fn timer_waits_a_full_interval_and_repeats() {
        let (tx, rx) = mpsc::channel();
        let stop = Arc::new(AtomicBool::new(false));
        let interval = Duration::from_millis(30);
        let started = Instant::now();
        let handle = spawn_thread(tx, Arc::clone(&stop), interval);
        for count in 1..=2 {
            assert!(matches!(
                rx.recv_timeout(Duration::from_secs(2)),
                Ok(DaemonEvent::SecondaryCronTick)
            ));
            assert!(started.elapsed() >= interval * count, "timer fired early");
        }
        stop.store(true, Ordering::Relaxed);
        join_promptly(handle);
    }

    #[test]
    fn timer_stops_before_a_long_interval_fires() {
        let (tx, rx) = mpsc::channel();
        let stop = Arc::new(AtomicBool::new(false));
        let handle = spawn_thread(tx, Arc::clone(&stop), Duration::from_secs(86_400));
        thread::sleep(Duration::from_millis(20));
        stop.store(true, Ordering::Relaxed);
        join_promptly(handle);
        assert!(rx.try_recv().is_err(), "stopped timer emitted a tick");
    }

    #[test]
    fn timer_exits_when_receiver_is_gone() {
        let (tx, rx) = mpsc::channel();
        drop(rx);
        let handle = spawn_thread(
            tx,
            Arc::new(AtomicBool::new(false)),
            Duration::from_millis(10),
        );
        join_promptly(handle);
    }

    #[test]
    fn zero_interval_does_not_spin_or_emit_ticks() {
        let (tx, rx) = mpsc::channel();
        let handle = spawn_thread(tx, Arc::new(AtomicBool::new(false)), Duration::ZERO);
        join_promptly(handle);
        assert!(rx.try_recv().is_err(), "zero interval emitted a tick");
    }
}
