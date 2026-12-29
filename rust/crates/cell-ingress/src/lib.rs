//! Client ingress and request-aware routing for admitted shard anchors.
//!
//! The edge splices pgwire by SNI and accepts cell-wide HTTP/2 sessions for the host's request router.

#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![forbid(unsafe_code)]

#![recursion_limit = "256"]

#![cfg_attr(not(test), deny(clippy::disallowed_types))]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

mod alpn;
pub mod errors;
pub mod front;
pub mod ingress;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod opening_step;
pub mod pool_connections;
