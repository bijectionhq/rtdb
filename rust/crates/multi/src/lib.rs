//! RTDB multi: many deployments on one shared, autoscaling cell (`allium/rtdb-multi.allium`).
//!
//! A deployment is one RTDB database, held by one node under a directory-allocated epoch, with its logs on a logkeeper ensemble.
//! This crate wires the directory, the logkeepers and the engine together: node agents claim and open deployments, gateways route clients to their holders.
#![recursion_limit = "256"]

pub mod admin;
mod application;
pub mod agent;
pub mod archive;
pub mod capability;
mod family_custody;
mod catalog_readers;
mod classic_flight;
mod cell_attempt;
pub mod cells;
mod checkpoint_copy_budget;
mod checkpoint_retention;
pub use rtdb_storage::sealing::cipher;
pub mod control;
pub mod deployment;
mod directory_bypass;
pub mod flight_gateway;
pub mod fragments;
pub mod gateway;
pub mod install;
pub mod keys;
pub mod lease;
pub mod load;
pub mod logs;
pub mod journal;
mod ordered_index_storage;
pub mod packing;
pub mod read_width;
mod replay_deadline;
mod member_probe;
mod replay_admission;
pub mod recovery;
pub mod replay_broker;
mod recovery_holds;
pub mod reference;
pub mod process;
mod receiver_clock;
mod reclamation_decision;
pub mod relay;
mod replica_retention;
mod hold_release;
mod hosted_recovery;
mod residence_trace;
pub mod session;
pub mod store;
