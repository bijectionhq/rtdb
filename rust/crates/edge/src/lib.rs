//! Pool SNI splice, client TLS ALPN dispatch and request-aware routing for admitted shard anchors.
//!
//! The edge decodes no PostgreSQL and holds no database-residency logic; pgwire and Flight SQL are handed the
//! accepted TLS stream in-process.
#![recursion_limit = "256"]

pub mod errors;
pub mod front;
pub mod ingress;
