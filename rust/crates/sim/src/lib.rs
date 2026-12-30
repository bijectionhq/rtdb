//! One RTDB database in this process on a virtual clock and a simulated disk, for the deterministic tests of its callers.
//!
//! [`SimDatabase`] is built from a [`SimConfig`], whose seed decides every fault, delay, identity and random draw.
//! [`SimHandle`] answers `rtdb_client_api::Database` as a hosted client does: it
//! can lose a request or an answer. [`FaultController`] breaks the link, the disk and the power, and moves the clock.
//! [`EffectTrace`] is what happened, so two runs of one seed can be compared. A suite needs this crate and
//! `rtdb-client-api`, and no server crate of RTDB or Logkeeper.
//!
//! The database is the embedded one over Logkeeper's local log. It has no cell, no pool, no failover and no keeper quorum. The
//! simulation of those is RTDB's own: `tests/sim_tree.rs`, and `examples/dst-rtdb.rs` for `stack dst`.
//!
//! No production binary (`rtdb-cli`, `rtdb-ffi`) may link this crate.
#![forbid(unsafe_code)]
#![cfg_attr(not(test), deny(clippy::disallowed_methods, clippy::disallowed_types))]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

use std::time::Duration;

mod clock;
mod database;
mod faults;
mod handle;
mod link;
mod trace;

pub use rtdb_embedded::NvmeFault;
pub use database::{FaultController, SimConfig, SimDatabase, SimError};
pub use faults::{DiskFaults, FaultProfile, LinkFaults, PerMille};
pub use handle::SimHandle;
pub use trace::{Call, CallEnd, Effect, EffectKind, EffectTrace};
