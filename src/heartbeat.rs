//! Heartbeat decision, ported from supervisor.js.
//!
//! No recurring forced turn: an unchanged pane set earns silence, not a
//! model call. The only idle exception is one escalation turn after a
//! long unchanged stretch, backing off 2h, 4h, 8h, then silence.

pub const IDLE_BASE_MS: u64 = 2 * 60 * 60 * 1000;
pub const IDLE_MAX_ESCALATIONS: u32 = 3;

/// How often a supervised entry becomes due for evaluation (JS
/// HEARTBEAT_MS). Entries are only evaluated when due.
pub const HEARTBEAT_MS: u64 = 5 * 60 * 1000;
/// How often the daemon's heartbeat loop wakes to look for due
/// entries (JS HEARTBEAT_TICK_MS).
pub const HEARTBEAT_TICK_MS: u64 = 60_000;

/// Delay before the next idle escalation, or None once the cap is hit
/// (Infinity in the JavaScript version: the comparison never fires).
pub fn idle_escalation_delay_ms(escalations: u32) -> Option<u64> {
    if escalations >= IDLE_MAX_ESCALATIONS {
        return None;
    }
    Some(IDLE_BASE_MS * 2u64.pow(escalations))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Decision {
    /// Run a model turn now (pane change, session end, set change).
    Turn,
    /// Spend nothing; nothing changed.
    Skip,
    /// Rare idle escalation: look for a hung or finished session.
    Escalate,
}

/// `has_entry` false covers a missing/legacy registry entry.
/// `hashes_match` is only meaningful when `same_set` is true.
pub fn heartbeat_decision(
    has_entry: bool,
    same_set: bool,
    hashes_match: bool,
    idle_since_ms: Option<u64>,
    idle_escalations: u32,
    now_ms: u64,
) -> Decision {
    if !has_entry || !same_set {
        return Decision::Turn;
    }
    if !hashes_match {
        return Decision::Turn;
    }
    let since = match idle_since_ms {
        None => return Decision::Skip, // first unchanged observation stamps the clock
        Some(s) => s,
    };
    match idle_escalation_delay_ms(idle_escalations) {
        Some(delay) if now_ms.saturating_sub(since) >= delay => Decision::Escalate,
        _ => Decision::Skip,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const H: u64 = 60 * 60 * 1000; // one hour in ms

    #[test]
    fn no_recurring_forced_turn() {
        // Unchanged for 1h: silence. At 2h: one escalation. At 2h more
        // (4h backoff): second. At 8h more: third. Afterwards: silence.
        assert_eq!(heartbeat_decision(true, true, true, Some(0), 0, H), Decision::Skip);
        assert_eq!(heartbeat_decision(true, true, true, Some(0), 0, 2 * H), Decision::Escalate);
        assert_eq!(heartbeat_decision(true, true, true, Some(0), 1, 4 * H), Decision::Escalate);
        assert_eq!(heartbeat_decision(true, true, true, Some(0), 2, 8 * H), Decision::Escalate);
        assert_eq!(heartbeat_decision(true, true, true, Some(0), 3, 100 * H), Decision::Skip);
    }

    #[test]
    fn real_changes_always_turn() {
        assert_eq!(heartbeat_decision(false, true, true, None, 0, 0), Decision::Turn);
        assert_eq!(heartbeat_decision(true, false, false, Some(0), 0, 0), Decision::Turn);
        assert_eq!(heartbeat_decision(true, true, false, Some(0), 0, 0), Decision::Turn);
        // First unchanged observation only stamps the clock: skip.
        assert_eq!(heartbeat_decision(true, true, true, None, 0, 0), Decision::Skip);
    }

    #[test]
    fn escalation_schedule() {
        assert_eq!(idle_escalation_delay_ms(0), Some(2 * H));
        assert_eq!(idle_escalation_delay_ms(1), Some(4 * H));
        assert_eq!(idle_escalation_delay_ms(2), Some(8 * H));
        assert_eq!(idle_escalation_delay_ms(3), None);
    }
}
