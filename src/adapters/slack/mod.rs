//! Self-contained lean Slack Comms adapter (`agent adapter slack`).
//!
//! Keeps every Slack-specific concern—Socket Mode, routing, `mrkdwn` rendering,
//! file uploads, `users.list` roster caching, history pagination, and opt-in
//! scheduled-message liveness alarms—outside the core kernel.

pub mod api;
pub mod lease;
pub mod render;
pub mod runtime;

pub use api::{parse_slack_addr, SlackApi, SlackPerson, SlackTarget, DEFAULT_API_BASE};
pub use lease::{Lease, LeaseConfig};
pub use render::{chunk_text, plan_post, to_slack_mrkdwn, PostPlan, MAX_SLACK_TEXT};
pub use runtime::{
    route_slack_event, run_slack_adapter, strip_allowlisted_bot_mentions, SlackConfig,
};
