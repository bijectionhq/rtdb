#![recursion_limit = "256"]

pub mod compat;
mod config;
mod connection;
mod copy;
mod error;
pub mod handoff;
mod protocol;
mod server;
pub mod signature;
pub mod sqlstate;
pub mod startup;
mod wire;
pub mod errors;

pub use config::{ListenerTransport, ServerConfig};
pub use handoff::{GATEWAY_SESSION_STATE_TAG, PgHandoff, PreparedPgStatement};
pub use server::{SERVING_PROBE, SERVING_REPLY, SERVING_STARTUP, ServerDriver, ServerHandle, ServerStatus, refuse_over_capacity, serve};
pub use signature::PgSignature;
pub use startup::{CAPABILITY_CHAIN_PARAMETER, PgStartup, REQUIRE_INSTALLATION_PARAMETER};
pub use wire::ANOMALY_CODE_FIELD;
