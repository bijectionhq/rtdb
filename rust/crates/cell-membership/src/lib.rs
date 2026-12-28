//! Pool membership, placement and routing in a cell.
#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![forbid(unsafe_code)]

#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

pub mod dispatch;
pub mod membership;
#[cfg(feature = "network")]
pub mod peer_protocol;
pub mod pool_envelope;
pub mod rank;
pub mod routing;
