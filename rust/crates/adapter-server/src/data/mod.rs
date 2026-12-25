//! Data service bindings for typed reads, writes and change feeds.

pub mod adapter;
pub mod service;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod publication_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod writer_step;
