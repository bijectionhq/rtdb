#![forbid(unsafe_code)]

//! Shared gRPC carriage for the RTDB protocol servers.

pub mod admission;
mod errors;
pub mod login;
pub mod origin;
pub mod router;
pub mod server;
pub mod status;
