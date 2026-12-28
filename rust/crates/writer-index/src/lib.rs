//! Passive staged index leases, publication directory and protected page allocation.

#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![forbid(unsafe_code)]
#![recursion_limit = "256"]
#![cfg_attr(not(test), deny(clippy::disallowed_methods, clippy::disallowed_types))]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

pub mod errors;
#[cfg(feature = "storage")]
pub mod index_stages;
#[cfg(feature = "storage")]
pub mod pages;
#[cfg(feature = "storage")]
pub mod publication;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod publication_flow_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod publication_step;
