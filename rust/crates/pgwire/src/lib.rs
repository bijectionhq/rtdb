#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![forbid(unsafe_code)]
#![recursion_limit = "256"]

#![cfg_attr(not(test), deny(clippy::disallowed_types))]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

pub mod codec;
pub mod compat;
mod cancellation;
mod config;
mod connection;
mod copy;
mod error;
mod protocol;
mod server;
pub mod signature;
pub mod sqlstate;
pub mod startup;
mod wire;
pub mod errors;

pub use config::ServerConfig;
pub use server::{ServerDriver, ServerHandle, ServerStatus, refuse_over_capacity};
pub use signature::PgSignature;
pub use startup::{PgStartup, REQUIRE_INSTALLATION_PARAMETER};
pub use wire::ANOMALY_CODE_FIELD;
