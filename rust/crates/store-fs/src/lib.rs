//! Filesystem object storage and probed durability (Pass L §3.1).
//!
//! What a caller is told of an object (there, absent, gone, written) survives a loss of power. The module `names` is the one
//! door to these answers: it syncs a directory before it tells what the directory shows, once until a name in it changes.
#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![forbid(unsafe_code)]

#![cfg_attr(not(test), deny(clippy::disallowed_methods))]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

pub mod blob_store;
pub mod bucket;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod bucket_step;
mod directory_io;
mod names;
mod object_metadata;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod settled;

pub mod durability;
pub mod errors;
mod member_directory;

pub use blob_store::{FsBlobStore, FsConfig};
pub use durability::{AppleSync, probe_full_sync, sync_directory, sync_file};
