//! RTDB multi: many deployments on one shared, autoscaling cell (`allium/rtdb-multi.allium`).
//!
//! Each database incarnation has one signed application stream. The directory assigns the holder and Logkeeper fences the writer.
//! Node agents open the stream selected by activation, and gateways route clients to the assigned nodes.
#![recursion_limit = "256"]

pub mod admin;
mod application;
pub use application::ArchiveAliasAdmission;
pub mod agent;
pub mod capability;
pub use rtdb_storage::sealing::cipher;
pub mod control;
pub mod deployment;
pub mod flight_gateway;
mod funded_routes;
pub mod gateway;
pub mod holder_handoff_evidence;
pub mod install;
pub mod serving_resolver;
pub mod lease;
pub mod load;
pub mod placement_capacity;
mod protected_placement;
mod replay_deadline;
mod member_probe;
mod member_roster;
mod replay_admission;
pub mod process;
mod receiver_clock;
pub mod session;
pub mod writer_quiescence;
pub mod writer_retirement;
