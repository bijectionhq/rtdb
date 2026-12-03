//! RTDB multi: many databases on one shared, autoscaling cell (SPEC revision 3).
//!
//! Authority is the log's (R1): a node holds a database because the keepers admitted its `Writer` claim, and stops
//! when it releases or is fenced. The table carries names, route and member hints and deadlines (P4); location is a
//! pure function over members (P3); every process authenticates by its node certificate (P6).
//!
//! Processes (SPEC §6.1): `node` (the agent, the relay and the serving engine), `worker` (compaction jobs),
//! `ingress` (SNI routing and the session splice) and `reconcile` (the deadlines and drill classes).
#![recursion_limit = "256"]

pub mod agent;
pub mod application;
pub mod candidates;
pub mod cell;
pub mod format_gate;
pub use rtdb_storage::sealing::cipher;
pub mod ingress;
pub mod install;
pub mod peer;
pub mod process;
pub mod reconcile;
pub mod relay;
mod replay_admission;
mod replay_deadline;
pub mod session;
pub mod waker;
pub mod worker;
pub mod zone_peers;
