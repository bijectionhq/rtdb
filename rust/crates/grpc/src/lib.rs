#![forbid(unsafe_code)]

//! Shared gRPC carriage for the RTDB protocol servers.

pub mod admission;
pub mod arrow;
pub mod client;
pub mod egress;
mod errors;
pub mod login;
pub mod origin;
pub mod request_body;
pub mod router;
pub mod server;
pub mod status;
