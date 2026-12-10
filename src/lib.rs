//! Ultra-minimal file-spool microkernel agent harness.
//!
//! Three orthogonal pieces, file-spool IPC (zero local IPC sockets), zero platform coupling:
//! - **File Spools & Plugin Discovery** ([`store`]): atomic `0600` files in `state/inbox/`,
//!   `state/outbox/<plugin>/`, `state/threads/`, and `state/timers/`.
//! - **Zero-Tool Mind** ([`kernel`], [`engine`]): serial-per-address / parallel-across-address
//!   turn loop invoking executable engine plugins (`plugins/engines/<name>/run`).
//! - **Layer 0 Watchdog** ([`boot`], [`ctl`]): atomic `bin/current` ↔ `bin/previous` promotion
//!   with `run/ready` verification and automatic rollback crash reporting into `state/inbox/`.

pub mod api_engine;
pub mod boot;
pub mod ctl;
pub mod engine;
pub mod error;
pub mod kernel;
pub mod store;
