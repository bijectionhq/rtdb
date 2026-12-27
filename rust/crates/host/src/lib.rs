//! Assembles RTDB processes (Pass O §3.1): `assemble(ProcessSpec, Providers)` composes the engine over a process's port
//! handles. Which real media those handles come from is `rtdb-deploy`'s; memory media are `memory::MemoryMedia`
//! (feature `memory`; `sim` adds its virtual-clock keepers).
//!
//! Authority is the head register's (SPEC r4 §2): a node writes a database because its CAS installed `Hot{segment,
//! writer: me}`, and stops when it seals the head on or is fenced. The cell's registers, lifecycle and peer protocol
//! are `rtdb-cell`'s; the edge's splice, the node's client front and its peer relay are `rtdb-cell::edge`'s.
//!
//! Processes (SPEC §6.1, r4 §3.3): `node` (the agent, the relay and the serving engine), `worker` (compaction jobs),
//! `follower` (pool reads its pool's nodes relay to it), `ingress` (one port for spliced pgwire and routed HTTP/2) and
//! `control` (the admin API and `route/`). One [`driver::HostDriver`] supervises each
//! process; a host process embeds a node by attaching a database through its [`handle::HostHandle`].
#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![deny(unsafe_code)]
#![recursion_limit = "256"]

#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

#[cfg(all(feature = "dst-fast-crypto", not(feature = "sim")))]
compile_error!("dst-fast-crypto requires the simulated host");

pub mod errors;
mod control;
pub mod assemble;
pub mod handle;
#[cfg(any(test, feature = "memory"))]
pub mod memory;
pub mod providers;
pub mod due_signing;
pub mod spec;
pub mod process;
mod proof_clock;
pub mod database_runtime;
mod worker;
#[cfg(feature = "servers")]
mod follower;
pub mod head_objects;
mod key_births;
pub mod pool_kek;
mod firing_authority;
#[cfg(feature = "servers")]
mod read_demand;
mod jobs;
mod logkeeper_logs;
mod peer_cache_server;

pub mod driver;
pub mod health;
mod maintenance;
pub mod host_effects;
pub mod logging;
pub mod config;
mod otlp;
pub mod tracing;
pub mod metric_export;
pub(crate) mod metrics;
mod runtime;
#[cfg(feature = "servers")]
mod local_listener;
mod reactors;
mod resources;
mod second_key_bucket;
pub use runtime::{ServerDriver, ServerHandle, HostedOptions};
pub use resources::{KeyHomeMedia, LogKeyMedia, NodeKeyHome};
pub use second_key_bucket::SecondKeyBucket;
