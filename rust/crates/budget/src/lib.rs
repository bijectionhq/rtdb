//! Memory admission, allocation scopes, funded credit and weight-budgeted caches.
#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![deny(unsafe_code)]
#![cfg_attr(not(test), deny(clippy::disallowed_types))]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

pub mod prefetch;
pub mod admission;
pub mod allocation;
pub mod arena;
pub mod credit;
pub use memory::fair;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod fair_share;
pub mod future;
pub mod lru;
pub mod memory;
pub mod options;
pub mod paid;
pub mod qos;
pub mod row_bytes;
pub mod shares;
pub mod traffic_lane;
pub mod workspace;
pub mod errors;

/// How many units of work one parse of a statement may take, in SQL and in XTQL, unless its caller says otherwise.
pub const DEFAULT_PARSE_WORK: usize = 250_000;
