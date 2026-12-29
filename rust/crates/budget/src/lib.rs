//! Memory admission, allocation scopes, funded credit and weight-budgeted caches.
#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![deny(unsafe_code)]
#![cfg_attr(not(test), deny(clippy::disallowed_types))]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

pub mod prefetch;
#[forbid(unsafe_code)]
pub mod admission;
#[forbid(unsafe_code)]
pub mod allocation;
pub mod arena;
pub mod credit;
pub use memory::fair;
#[forbid(unsafe_code)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod fair_share;
#[forbid(unsafe_code)]
pub mod future;
#[forbid(unsafe_code)]
pub mod lru;
#[forbid(unsafe_code)]
pub mod memory;
#[forbid(unsafe_code)]
pub mod options;
#[forbid(unsafe_code)]
pub mod paid;
#[forbid(unsafe_code)]
pub mod qos;
#[forbid(unsafe_code)]
pub mod row_bytes;
#[forbid(unsafe_code)]
pub mod shares;
#[forbid(unsafe_code)]
pub mod traffic_lane;
#[forbid(unsafe_code)]
pub mod workspace;
#[forbid(unsafe_code)]
pub mod errors;

/// How many units of work one parse of a statement may take, in SQL and in XTQL, unless its caller says otherwise.
pub const DEFAULT_PARSE_WORK: usize = 250_000;
