//! Opt-in Slack scheduled-message liveness lease (stateless dead-man's switch).

use super::api::SlackApi;
use crate::error::{Error, Result};
use crate::store::iso_utc;
use std::time::Duration;

const DEFAULT_MINUTES: u64 = 15;
const MIN_MINUTES: u64 = 7;
const MAX_MINUTES: u64 = 120 * 24 * 60;

/// Opt-in dead-man's switch configuration (`LIVENESS_CHANNEL_ID` + `LIVENESS_LEASE_MINUTES`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LeaseConfig {
    /// Channel where silent-agent alarms are scheduled.
    pub channel: String,
    /// Delay before an unrenewed alarm fires.
    pub duration: Duration,
}

impl LeaseConfig {
    /// Parse `LIVENESS_CHANNEL_ID` and `LIVENESS_LEASE_MINUTES` from the environment.
    ///
    /// # Errors
    ///
    /// Returns an error if `LIVENESS_CHANNEL_ID` is set but `LIVENESS_LEASE_MINUTES` is invalid.
    pub fn from_env() -> Result<Option<Self>> {
        let channel = std::env::var("LIVENESS_CHANNEL_ID").ok();
        let Some(channel) = channel
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
        else {
            return Ok(None);
        };
        let minutes = match std::env::var("LIVENESS_LEASE_MINUTES").ok() {
            None => DEFAULT_MINUTES,
            Some(raw) => raw.trim().parse::<u64>().map_err(|_| {
                Error::invalid_input("LIVENESS_LEASE_MINUTES must be an integer number of minutes")
            })?,
        };
        Self::new(channel, minutes).map(Some)
    }

    /// Validate channel and lease duration (`7..=172800` minutes).
    ///
    /// # Errors
    ///
    /// Returns an error if the channel is blank or minutes are out of range.
    pub fn new(channel: String, minutes: u64) -> Result<Self> {
        let channel = channel.trim().to_string();
        if channel.is_empty() {
            return Err(Error::invalid_input(
                "LIVENESS_CHANNEL_ID must not be empty",
            ));
        }
        if !(MIN_MINUTES..=MAX_MINUTES).contains(&minutes) {
            return Err(Error::invalid_input(format!(
                "LIVENESS_LEASE_MINUTES must be between {MIN_MINUTES} and {MAX_MINUTES}"
            )));
        }
        Ok(Self {
            channel,
            duration: Duration::from_secs(minutes * 60),
        })
    }
}

/// Rolling Slack scheduled-message alarm: schedules replacement before deleting old alarms.
#[derive(Debug)]
pub struct Lease {
    api: SlackApi,
    config: LeaseConfig,
    agent_name: String,
    pending_ids: Option<Vec<String>>,
}

impl Lease {
    /// Construct a new rolling lease without making network calls yet.
    #[must_use]
    pub fn new(api: SlackApi, config: LeaseConfig, agent_name: String) -> Self {
        Self {
            api,
            config,
            agent_name,
            pending_ids: None,
        }
    }

    /// Arm a fresh scheduled alarm for `now_secs + duration`, then delete superseded alarms.
    ///
    /// # Errors
    ///
    /// Returns an error if boot discovery or scheduling fails; deletion failures are logged only.
    pub fn renew(&mut self, now_secs: u64) -> Result<()> {
        let post_at = now_secs
            .checked_add(self.config.duration.as_secs())
            .ok_or_else(|| Error::invalid_input("lease deadline overflow"))?;
        let now_ms_val = now_secs
            .checked_mul(1_000)
            .ok_or_else(|| Error::invalid_input("lease timestamp overflow"))?;
        if self.pending_ids.is_none() {
            self.pending_ids = Some(self.api.scheduled_message_ids(&self.config.channel)?);
        }
        let text = format!(
            "⚠ {} has been silent since {}",
            self.agent_name,
            iso_utc(now_ms_val)
        );
        let new_id = self
            .api
            .schedule_message(&self.config.channel, &text, post_at)?;
        let old_ids = self.pending_ids.replace(vec![new_id]).unwrap_or_default();
        for old in old_ids {
            if let Err(err) = self
                .api
                .delete_scheduled_message(&self.config.channel, &old)
            {
                eprintln!("slack lease: could not delete old alarm {old}: {err}");
            }
        }
        Ok(())
    }
}
