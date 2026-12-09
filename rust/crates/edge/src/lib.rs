//! Layer-4 cell edge: SNI TLS splice (`ingress`), client TLS ALPN dispatch (`front`), and peer relay (`relay`).
//!
//! The edge decodes no PostgreSQL and holds no database-residency logic; pgwire and Flight SQL are handed the
//! accepted TLS stream in-process.
#![recursion_limit = "256"]

pub mod errors;
pub mod front;
pub mod ingress;
pub mod relay;
