//! Rust core of the tmux-supervisor agent service, live-capable:
//! real Slack Socket Mode, real engine adapters for the whole JS
//! catalog (agy, kimi, pi, claude, codex, grok) plus muse, bridge
//! channel behavior, and a daemon mode with a heartbeat loop. Live
//! use needs real tokens in the environment at runtime (go-live is
//! the operator's step); every test runs against local fakes.

pub mod app;
pub mod conversation;
pub mod daemon;
pub mod detect;
pub mod engine;
pub mod gate;
pub mod heartbeat;
pub mod lease;
pub mod people;
pub mod render;
pub mod rules;
pub mod setup;
pub mod state;
pub mod status;
pub mod timers;
pub mod tmux;
pub mod tools;
pub mod transport;

#[cfg(test)]
#[path = "../tests/support/http.rs"]
mod test_http;
