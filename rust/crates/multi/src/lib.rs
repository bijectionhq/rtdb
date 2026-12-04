//! Configures and opens the listeners, storage, and node runtime used by the Multi launcher and embedded hosts.
//!
//! Authority is the head register's (SPEC r4 §2): a node writes a database because its CAS installed `Hot{segment,
//! writer: me}`, and stops when it seals the head on or is fenced. The cell's registers, lifecycle and peer protocol
//! are `rtdb-cell`'s; the edge's splice, the node's client front and its peer relay are `rtdb-edge`'s.
//!
//! Processes (SPEC §6.1, r4 §3.3): `node` (the agent, the relay and the serving engine), `worker` (compaction jobs),
//! `ingress` (the edge: a stateless layer-4 SNI splice) and `control` (the admin API and `route/`). A host process
//! embeds a node serving it one database (`embedded`).
#![recursion_limit = "256"]

#[cfg(feature = "hosted")]
pub mod agent;
#[cfg(feature = "hosted")]
pub mod command;
#[cfg(feature = "hosted")]
pub mod control;
#[cfg(feature = "hosted")]
pub mod embedded;
#[cfg(feature = "hosted")]
pub mod handoff;
#[cfg(feature = "hosted")]
pub mod heads;
#[cfg(feature = "hosted")]
pub mod lifecycle_api;
#[cfg(feature = "hosted")]
pub mod process;
#[cfg(feature = "hosted")]
pub mod worker;

pub mod health;
pub mod prometheus;
pub mod config;
pub mod tls;
pub mod tracing;
pub mod metric_export;
mod runtime;
pub mod process_runtime;
pub mod node_assembly;
mod sealing_metrics;
pub mod cache_metrics;
mod custody_provider;
mod resources;
pub mod peer_cache;
#[cfg(feature = "multi")]
pub mod domain;
pub use runtime::{ServerDriver, ServerHandle, ListenerAddresses, PlacedOptions};
#[cfg(feature = "multi")]
pub use resources::{domain_segment_keys, domain_source_credentials, source_factories};
