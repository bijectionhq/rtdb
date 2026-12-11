//! Assembles RTDB processes (Pass O §3.1): `assemble(ProcessSpec, Providers)` composes the engine over a process's port
//! handles. Which real media those handles come from is `rtdb-deploy`'s; memory media are [`memory::MemoryMedia`].
//!
//! Authority is the head register's (SPEC r4 §2): a node writes a database because its CAS installed `Hot{segment,
//! writer: me}`, and stops when it seals the head on or is fenced. The cell's registers, lifecycle and peer protocol
//! are `rtdb-cell`'s; the edge's splice, the node's client front and its peer relay are `rtdb-edge`'s.
//!
//! Processes (SPEC §6.1, r4 §3.3): `node` (the agent, the relay and the serving engine), `worker` (compaction jobs),
//! `follower` (pool reads its pool's nodes relay to it), `ingress` (the edge: a stateless layer-4 SNI splice) and
//! `control` (the admin API and `route/`). One [`driver::HostDriver`] supervises each
//! process; a host process embeds a node by attaching a database through its [`handle::HostHandle`].
#![recursion_limit = "256"]

#[cfg_attr(not(feature = "hosted"), allow(dead_code))]
pub mod errors;
#[cfg(feature = "hosted")]
mod control;
#[cfg(feature = "hosted")]
pub mod assemble;
#[cfg(feature = "hosted")]
pub mod handle;
#[cfg(feature = "hosted")]
pub mod memory;
#[cfg(feature = "hosted")]
pub mod providers;
#[cfg(feature = "hosted")]
pub mod due_signing;
#[cfg(feature = "hosted")]
pub mod spec;
#[cfg(feature = "hosted")]
pub mod process;
#[cfg(feature = "hosted")]
mod routed_ingress;
#[cfg(feature = "hosted")]
pub mod shard_front;
#[cfg(feature = "hosted")]
mod seat_requests;
#[cfg(feature = "hosted")]
mod worker;
#[cfg(feature = "hosted")]
mod follower;
#[cfg(feature = "hosted")]
mod read_demand;
#[cfg(feature = "hosted")]
mod jobs;
#[cfg(feature = "hosted")]
mod logkeeper_logs;
#[cfg(feature = "hosted")]
mod peer_cache_server;

pub mod driver;
pub mod health;
pub mod host_effects;
pub mod logging;
pub mod prometheus;
pub mod config;
pub mod tls;
pub mod tracing;
pub mod metric_export;
mod runtime;
pub mod process_runtime;
pub mod node_assembly;
mod resources;
pub use runtime::{ServerDriver, ServerHandle, ListenerAddresses, PlacedOptions};
#[cfg(feature = "multi")]
pub use resources::{KeyHomeMedia, SourceDues, default_source_kinds, source_kinds};
