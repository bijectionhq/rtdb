//! Configures and opens the listeners, storage, and node runtime used by the Multi launcher and embedded hosts.
//!
//! Authority is the head register's (SPEC r4 §2): a node writes a database because its CAS installed `Hot{segment,
//! writer: me}`, and stops when it seals the head on or is fenced. The cell's registers, lifecycle and peer protocol
//! are `rtdb-cell`'s; the edge's splice, the node's client front and its peer relay are `rtdb-edge`'s.
//!
//! Processes (SPEC §6.1, r4 §3.3): `node` (the agent, the relay and the serving engine), `worker` (compaction jobs),
//! `ingress` (the edge: a stateless layer-4 SNI splice) and `control` (the admin API and `route/`). One [`driver::HostDriver`] supervises each
//! process; a host process embeds a node by attaching a database through its [`handle::HostHandle`].
#![recursion_limit = "256"]

#[cfg(feature = "hosted")]
pub mod command;
#[cfg(feature = "hosted")]
pub mod control;
#[cfg(feature = "hosted")]
pub mod assemble;
#[cfg(feature = "hosted")]
pub mod handle;
#[cfg(feature = "hosted")]
pub mod memory;
#[cfg(feature = "hosted")]
pub mod providers;
#[cfg(feature = "hosted")]
pub mod spec;
#[cfg(feature = "hosted")]
pub mod process;
#[cfg(feature = "hosted")]
pub mod worker;
#[cfg(feature = "hosted")]
mod logkeeper_logs;
#[cfg(feature = "hosted")]
mod peer_cache_server;

pub(crate) mod accept_loop;
pub mod driver;
pub mod health;
pub mod host_effects;
pub mod prometheus;
pub mod config;
pub mod tls;
pub mod tracing;
pub mod metric_export;
mod runtime;
pub mod process_runtime;
pub mod node_assembly;
mod ordered_sections;
mod resources;
pub use runtime::{ServerDriver, ServerHandle, ListenerAddresses, PlacedOptions};
#[cfg(feature = "multi")]
pub use resources::{KeyHomeMedia, domain_source_credentials, source_kinds};
