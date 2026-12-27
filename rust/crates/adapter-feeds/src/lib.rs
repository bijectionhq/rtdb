//! Passive typed reads, change pages and their admitted storage views.
#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![forbid(unsafe_code)]

#![recursion_limit = "256"]

#![cfg_attr(not(test), deny(clippy::disallowed_types))]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

pub mod errors;
pub mod feeds;
pub mod ordered_reads;
pub mod place_census;
pub mod read;
pub mod read_capture;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod read_capture_step;
pub mod read_files;
pub mod read_progress;
pub mod read_tokens;
pub mod retained_batches;
pub mod scope_filter;

/// The persisted store of a hosted database, which serves the storage port of the typed engine.
pub(crate) struct HostedStorage;

impl rtdb_typed_engine::storage::TypedStoragePort for HostedStorage {
    type View<'a> = feeds::DurableSections<'a>;
    type Census<'a> = place_census::HostedCensus<'a>;
    type Changes<'a> = feeds::HostedFeed<'a>;
}
