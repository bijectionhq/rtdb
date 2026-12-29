//! Escrowed bound ledgers, client write-owner gates and commit-local owner counters.

#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![cfg_attr(not(test), deny(clippy::disallowed_types))]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]
#![forbid(unsafe_code)]

pub mod bound;
pub mod client_write;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod gate;
pub mod owner_counter;
