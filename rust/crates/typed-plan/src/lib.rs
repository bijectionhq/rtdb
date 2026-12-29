//! Operator algebra properties, section access strategies and typed plan receipts.

#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![cfg_attr(not(test), deny(clippy::disallowed_types))]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]
#![forbid(unsafe_code)]

pub mod algebra;
pub mod planning;
pub mod sections;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod section_access;

pub use algebra::properties::ExactFallback;
