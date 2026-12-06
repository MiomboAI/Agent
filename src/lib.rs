//! Minimalist microkernel agent harness.
//!
//! Separates the system into three small, orthogonal layers:
//! - **Comms Bus** ([`protocol`], [`bus`], [`adapters`]): normalized JSONL protocol over a
//!   local Unix socket (`run/agent.sock`), keeping platform adapters cleanly out of the kernel.
//! - **Zero-Tool Mind** ([`kernel`], [`engine`], [`store`]): durable inbox spool, per-address
//!   FIFO queues, exact-deadline timer wheel, and a pluggable `run_turn` seam supporting
//!   generic commands plus seven unrestricted CLI presets.
//! - **Layer 0 Bootloader** ([`boot`], [`ctl`]): atomic binary promotion (`bin/current` /
//!   `bin/previous`) with `run/ready` verification and automatic rollback with crash-report
//!   injection into `state/inbox/`.

pub mod adapters;
pub mod boot;
pub mod bus;
pub mod ctl;
pub mod engine;
pub mod error;
pub mod kernel;
pub mod protocol;
pub mod store;
