#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![forbid(unsafe_code)]

//! Shared gRPC carriage for the RTDB protocol servers.

#![cfg_attr(not(test), deny(clippy::disallowed_types))]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

pub mod admission;
pub mod traffic_lane;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod traffic_lane_step;
pub mod attempt;
pub mod client;
pub mod deadline;
pub mod egress;
mod errors;
#[cfg(feature = "flight")]
pub mod flight;
pub mod login;
pub mod origin;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod refusal_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod relayed_call;
pub use rtdb_grpc_transport::request_body;
pub mod router;
pub mod server;
pub mod status;
