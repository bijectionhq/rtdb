//! RTDB multi: the processes of a shared, autoscaling cell (SPEC revision 4, IDEAL draft 4).
//!
//! Authority is the head register's (SPEC r4 §2): a node writes a database because its CAS installed `Hot{segment,
//! writer: me}`, and stops when it seals the head on or is fenced. The cell's registers, lifecycle and peer protocol
//! are `rtdb-cell`'s; the edge's splice, the node's client front and its peer relay are `rtdb-edge`'s. This crate wires
//! them into processes, and every process authenticates by its node certificate (P6).
//!
//! Processes (SPEC §6.1, r4 §3.3): `node` (the agent, the relay and the serving engine), `worker` (compaction jobs),
//! `ingress` (the edge: a stateless layer-4 SNI splice) and `control` (the admin API and `route/`). A host process
//! embeds a node serving it one database (`embedded`).
#![recursion_limit = "256"]

pub mod agent;
pub mod command;
pub mod control;
pub mod embedded;
pub mod handoff;
pub mod heads;
pub use rtdb_storage::sealing::cipher;
pub mod lifecycle_api;
pub mod process;
pub mod worker;
