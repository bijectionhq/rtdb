//! Table and index declarations, row validation and valid-time samples.

#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![cfg_attr(not(test), deny(clippy::disallowed_types))]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

#![forbid(unsafe_code)]

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod model;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod seen;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod vector;
pub mod instant;
use rtdb_domain::liveness;
mod expiry;
