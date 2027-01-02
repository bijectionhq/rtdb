//! Assembles RTDB processes (Pass O §3.1): `assemble(ProcessSpec, Providers)` composes the engine over a process's port
//! handles. Which real media those handles come from is `rtdb-deploy`'s; memory media are `memory::MemoryMedia`
//! (feature `memory`; `sim` adds its virtual-clock keepers).
//!
//! Authority is the standing's that the cell records for a database: a node writes it because the record seats that node, and
//! stops when it vacates the seat or its log takes no more writes of it. The cell's registers, lifecycle and peer protocol
//! are `rtdb-cell`'s; the edge's splice, the node's client front and its peer relay are `rtdb-cell-ingress`'s.
//!
//! Processes (SPEC §6.1, r4 §3.3): `node` (the agent, the relay and the serving engine), `worker` (compaction jobs),
//! `follower` (pool reads its pool's nodes relay to it), `ingress` (one port for spliced pgwire and routed HTTP/2) and
//! `control` (the admin API and `route/`). One [`driver::HostDriver`] supervises each
//! process; a host process embeds a node by attaching a database through its [`handle::HostHandle`].
#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![forbid(unsafe_code)]
#![recursion_limit = "256"]

#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

#[cfg(all(feature = "dst-fast-crypto", not(feature = "sim")))]
compile_error!("dst-fast-crypto requires the simulated host");

pub mod errors;
mod control;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod control_step;
pub mod assemble;
pub mod handle;
#[cfg(any(test, feature = "memory"))]
pub mod memory;
#[cfg(feature = "test-fixtures")]
#[path = "../tests/support/mod.rs"]
pub mod simulation;
pub use rtdb_host_config::{config, providers, spec, KeyHomeMedia, NodeKeyHome};
mod resources;
pub mod process;
mod keeper_time;
mod proof_clock;
pub mod database_runtime;
mod worker;
#[cfg(feature = "servers")]
mod follower;
mod key_births;
#[cfg(feature = "servers")]
mod read_demand;
mod jobs;

pub mod driver;
pub mod health;
mod maintenance;
pub mod host_effects;
mod meters;
mod runtime;
#[cfg(feature = "servers")]
mod local_listener;
mod reactors;
mod read_only_reclaim;
pub use runtime::{ServerDriver, ServerHandle, HostedOptions};

#[cfg(all(test, feature = "flight-sql"))]
mod tests;
