//! Filesystem object storage and probed durability (Pass L §3.1).
#![deny(unsafe_code)]

#![cfg_attr(not(test), deny(clippy::disallowed_methods))]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

pub mod blob_store;
mod directory_io;
mod object_metadata;

pub mod durability;
pub mod errors;
mod member_directory;

pub use blob_store::{FsBlobStore, FsConfig};
pub use durability::{AppleSync, probe_full_sync, sync_directory, sync_file};
