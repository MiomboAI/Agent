//! A Slack scheduled alarm that stays pending while the daemon renews its lease.

use crate::transport::SlackApi;
use std::time::Duration;

const DEFAULT_MINUTES: u64 = 15;
// Five minutes between renewals, plus Slack's 60-second deletion exclusion.
const MIN_MINUTES: u64 = 7;
const MAX_MINUTES: u64 = 120 * 24 * 60;

/// Boot-only lease settings; no channel means the lease is disabled.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LeaseConfig {
    channel: String,
    duration: Duration,
}

impl LeaseConfig {
    /// Read the opt-in channel and lease duration from the process environment.
    pub fn from_env() -> Result<Option<Self>, String> {
        Self::from_values(
            std::env::var("LIVENESS_CHANNEL_ID").ok().as_deref(),
            std::env::var("LIVENESS_LEASE_MINUTES").ok().as_deref(),
        )
    }

    fn from_values(channel: Option<&str>, minutes: Option<&str>) -> Result<Option<Self>, String> {
        let Some(channel) = channel.map(str::trim).filter(|channel| !channel.is_empty()) else {
            return Ok(None);
        };
        let minutes = minutes.map_or(Ok(DEFAULT_MINUTES), |value| {
            value.trim().parse::<u64>().map_err(|_| {
                "LIVENESS_LEASE_MINUTES must be an integer number of minutes".to_string()
            })
        })?;
        Self::new(channel.to_string(), minutes).map(Some)
    }

    /// Validate a channel and a duration compatible with renewal and Slack's scheduling limit.
    pub fn new(channel: String, minutes: u64) -> Result<Self, String> {
        let channel = channel.trim().to_string();
        if channel.is_empty() {
            return Err("LIVENESS_CHANNEL_ID must not be empty".into());
        }
        if !(MIN_MINUTES..=MAX_MINUTES).contains(&minutes) {
            return Err(format!(
                "LIVENESS_LEASE_MINUTES must be between {MIN_MINUTES} and {MAX_MINUTES}"
            ));
        }
        Ok(Self { channel, duration: Duration::from_secs(minutes * 60) })
    }
}

/// In-memory ownership of the pending alarm; dropping it deliberately leaves Slack armed.
#[derive(Debug)]
pub struct Lease {
    api: SlackApi,
    config: LeaseConfig,
    agent_name: String,
    // None before boot discovery; then stale startup IDs or one current alarm.
    pending_ids: Option<Vec<String>>,
}

impl Lease {
    /// Construct without HTTP calls so startup and renewal can run in a daemon job.
    pub fn new(api: SlackApi, config: LeaseConfig, agent_name: String) -> Self {
        Self { api, config, agent_name, pending_ids: None }
    }

    /// Arm a replacement before deleting old alarms, using Unix seconds for the deadline.
    /// List/schedule failures preserve the old alarms; deletion failures are logged and ignored.
    pub fn renew(&mut self, now: u64) -> Result<(), String> {
        let post_at = now.checked_add(self.config.duration.as_secs())
            .ok_or("lease deadline overflow")?;
        let now_ms = now.checked_mul(1000).ok_or("lease timestamp overflow")?;
        if self.pending_ids.is_none() {
            self.pending_ids = Some(self.api.scheduled_message_ids(&self.config.channel)?);
        }
        let text = format!(
            "⚠ {} has been silent since {}",
            self.agent_name,
            crate::state::iso_utc(now_ms),
        );
        let id = self.api.schedule_message(&self.config.channel, &text, post_at)?;
        let previous = self.pending_ids.replace(vec![id]).unwrap_or_default();
        for id in previous {
            if let Err(error) = self.api.delete_scheduled_message(&self.config.channel, &id) {
                eprintln!("lease: could not delete old alarm {id}: {error}");
            }
        }
        Ok(())
    }
}

#[cfg(test)]
#[path = "../tests/support/http.rs"]
mod http;

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{json, Value};

    fn response(value: Value) -> (u16, String, String) {
        (200, String::new(), value.to_string())
    }

    fn lease(base: String, minutes: u64) -> Lease {
        Lease::new(
            SlackApi::with_base_url("test-token".into(), base),
            LeaseConfig::new("CALARM".into(), minutes).expect("valid lease config"),
            "Picard".into(),
        )
    }

    fn body(request: &http::Captured) -> Value {
        serde_json::from_str(&request.body).expect("JSON request")
    }

    #[test]
    fn renewal_schedules_before_deleting_and_lists_only_at_boot() {
        let (base, captured) = http::fake_http::<4096>(vec![
            response(json!({"ok":true,"scheduled_messages":[]})),
            response(json!({"ok":true,"scheduled_message_id":"first"})),
            response(json!({"ok":true,"scheduled_message_id":"second"})),
            response(json!({"ok":true})),
        ]);
        let mut lease = lease(base, 15);
        lease.renew(1_793_450_096).expect("first alarm");
        lease.renew(1_793_450_396).expect("renewal");
        let requests = captured.lock().expect("requests");
        assert_eq!(requests.len(), 4);
        assert_eq!(requests[0].request_line, "POST /chat.scheduledMessages.list HTTP/1.1");
        assert_eq!(requests[1].request_line, "POST /chat.scheduleMessage HTTP/1.1");
        assert_eq!(requests[2].request_line, "POST /chat.scheduleMessage HTTP/1.1");
        assert_eq!(requests[3].request_line, "POST /chat.deleteScheduledMessage HTTP/1.1");
        assert_eq!(body(&requests[1]), json!({
            "channel":"CALARM", "post_at":1_793_450_996_u64,
            "text":"⚠ Picard has been silent since 2026-10-31T12:34:56.000Z"
        }));
        assert_eq!(body(&requests[2])["post_at"], 1_793_451_296_u64);
        assert_eq!(body(&requests[3]), json!({"channel":"CALARM","scheduled_message_id":"first"}));
        assert!(requests.iter().all(|request| request.headers.to_lowercase().contains("authorization: bearer test-token")));
    }

    #[test]
    fn boot_cleanup_arms_replacement_before_removing_stale_alarms() {
        let (base, captured) = http::fake_http::<4096>(vec![
            response(json!({"ok":true,"scheduled_messages":[{"id":"stale-1"},{"id":"stale-2"}]})),
            response(json!({"ok":true,"scheduled_message_id":"current"})),
            response(json!({"ok":true})),
            response(json!({"ok":true})),
        ]);
        lease(base, 60).renew(1_000).expect("boot cleanup");
        let requests = captured.lock().expect("requests");
        assert_eq!(requests.len(), 4);
        assert_eq!(requests[1].request_line, "POST /chat.scheduleMessage HTTP/1.1");
        assert_eq!(body(&requests[1])["post_at"], 4_600);
        assert_eq!(body(&requests[2])["scheduled_message_id"], "stale-1");
        assert_eq!(body(&requests[3])["scheduled_message_id"], "stale-2");
    }

    #[test]
    fn failed_delete_is_ignored_and_next_renewal_replaces_the_current_alarm() {
        let (base, captured) = http::fake_http::<4096>(vec![
            response(json!({"ok":true,"scheduled_messages":[{"id":"stale"}]})),
            response(json!({"ok":true,"scheduled_message_id":"first"})),
            response(json!({"ok":false,"error":"invalid_scheduled_message_id"})),
            response(json!({"ok":true,"scheduled_message_id":"second"})),
            response(json!({"ok":false,"error":"internal_error"})),
            response(json!({"ok":true,"scheduled_message_id":"third"})),
            response(json!({"ok":true})),
        ]);
        let mut lease = lease(base, 15);
        for now in [1_000, 1_300, 1_600] {
            lease.renew(now).expect("deletion failure must not fail renewal");
        }
        let requests = captured.lock().expect("requests");
        assert_eq!(requests.len(), 7);
        for (index, id) in [(2, "stale"), (4, "first"), (6, "second")] {
            assert_eq!(requests[index].request_line, "POST /chat.deleteScheduledMessage HTTP/1.1");
            assert_eq!(body(&requests[index])["scheduled_message_id"], id);
        }
    }

    #[test]
    fn failed_schedule_preserves_old_alarm_and_boot_discovery() {
        let (base, captured) = http::fake_http::<4096>(vec![
            response(json!({"ok":true,"scheduled_messages":[{"id":"stale"}]})),
            response(json!({"ok":false,"error":"internal_error"})),
            response(json!({"ok":true,"scheduled_message_id":"first"})),
            response(json!({"ok":true})),
            response(json!({"ok":false,"error":"internal_error"})),
            response(json!({"ok":true,"scheduled_message_id":"second"})),
            response(json!({"ok":true})),
        ]);
        let mut lease = lease(base, 15);
        assert!(lease.renew(1_000).is_err());
        lease.renew(1_300).expect("retry after boot schedule failure");
        assert!(lease.renew(1_600).is_err());
        lease.renew(1_900).expect("retry after renewal failure");
        let requests = captured.lock().expect("requests");
        assert_eq!(requests.len(), 7);
        assert_eq!(body(&requests[3])["scheduled_message_id"], "stale");
        assert_eq!(body(&requests[6])["scheduled_message_id"], "first");
        assert_eq!(requests.iter().filter(|request| request.request_line.contains("scheduledMessages.list")).count(), 1);
    }

    #[test]
    fn failed_boot_list_does_not_delete_or_schedule_and_can_retry() {
        let (base, captured) = http::fake_http::<4096>(vec![
            response(json!({"ok":false,"error":"internal_error"})),
            response(json!({"ok":true,"scheduled_messages":[{"id":"stale"}]})),
            response(json!({"ok":true,"scheduled_message_id":"current"})),
            response(json!({"ok":true})),
        ]);
        let mut lease = lease(base, 15);
        assert!(lease.renew(1_000).is_err());
        assert_eq!(captured.lock().expect("requests").len(), 1);
        lease.renew(1_300).expect("retry after list failure");
        let requests = captured.lock().expect("requests");
        assert_eq!(requests.len(), 4);
        assert_eq!(requests[0].request_line, requests[1].request_line);
        assert_eq!(body(&requests[3])["scheduled_message_id"], "stale");
    }

    #[test]
    fn config_requires_explicit_channel_and_defaults_to_fifteen_minutes() {
        for channel in [None, Some(""), Some(" \t ")] {
            assert_eq!(LeaseConfig::from_values(channel, Some("invalid")).expect("disabled lease"), None);
        }
        let config = LeaseConfig::from_values(Some(" CALARM "), None)
            .expect("default configuration").expect("enabled");
        assert_eq!(config.channel, "CALARM");
        assert_eq!(config.duration, Duration::from_secs(900));
        let config = LeaseConfig::from_values(Some("CALARM"), Some(" 1440 "))
            .expect("longer laptop lease").expect("enabled");
        assert_eq!(config.duration, Duration::from_secs(86_400));
    }

    #[test]
    fn config_rejects_unsafe_or_unparseable_durations() {
        for minutes in ["", "abc", "-1", "1.5", "0", "5", "6", "172801", "18446744073709551615"] {
            assert!(LeaseConfig::from_values(Some("CALARM"), Some(minutes)).is_err(), "duration: {minutes}");
        }
        for minutes in [7, 172_800] {
            assert!(LeaseConfig::new("CALARM".into(), minutes).is_ok());
        }
        assert!(LeaseConfig::new(" ".into(), 15).is_err());
    }

    #[test]
    fn impossible_timestamps_fail_before_http() {
        let mut lease = lease("http://127.0.0.1:1".into(), 15);
        assert_eq!(lease.renew(u64::MAX).expect_err("overflow"), "lease deadline overflow");
        assert_eq!(lease.renew(u64::MAX / 1000 + 1).expect_err("overflow"), "lease timestamp overflow");
    }
}
