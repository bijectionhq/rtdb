//! RTDB multi: many databases on one shared, autoscaling cell (SPEC revision 4, IDEAL draft 4).
//!
//! Authority is the head register's (SPEC r4 §2): a node writes a database because its CAS installed `Hot{segment,
//! writer: me}`, and stops when it seals the head on or is fenced. The registers (`route/`, `name/`, `member/`, `due/`)
//! carry names, routes, member hints and timers; placement is the bounded `rank` over member records; every process
//! authenticates by its node certificate (P6).
//!
//! Processes (SPEC §6.1, r4 §3.3): `node` (the agent, the relay and the serving engine), `worker` (compaction jobs),
//! `ingress` (the edge: a stateless layer-4 SNI splice) and `control` (the admin API and `route/`).
#![recursion_limit = "256"]

pub mod agent;
pub mod cell;
pub mod control;
pub mod format_gate;
pub mod front;
pub mod handoff;
pub use rtdb_storage::sealing::cipher;
pub mod ingress;
pub mod lifecycle_api;
pub mod metrics;
pub mod peer;
pub mod process;
pub mod relay;
pub mod residence;
pub mod worker;
pub mod zone_peers;
