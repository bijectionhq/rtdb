//! Memory admission, allocation scopes, funded credit and weight-budgeted caches.
#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![deny(unsafe_code)]
#![cfg_attr(not(test), deny(clippy::disallowed_types))]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

pub mod allocation;
pub mod arena;
pub mod credit;
pub mod fair;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod fair_share;
pub mod future;
pub mod lru;
pub mod memory;
pub mod paid;
pub mod qos;
pub mod shares;
pub mod traffic_lane;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod tree_size;
pub mod errors;
