//! Passive typed reads, change pages and their admitted storage views.
#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![forbid(unsafe_code)]

#![recursion_limit = "256"]

#![cfg_attr(not(test), deny(clippy::disallowed_types))]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod change_step;
pub mod errors;
pub mod feeds;
mod file_access;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod line_point;
pub mod ordered_reads;
pub mod read;
pub mod read_capture;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod read_capture_step;
pub mod read_files;
pub mod read_progress;
pub mod read_tokens;
pub mod retained_batches;
pub mod scope_filter;
mod stored_event;
