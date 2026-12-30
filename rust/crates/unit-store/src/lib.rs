//! Admitted storage I/O, byte retention and read caching.
#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![forbid(unsafe_code)]

#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

#[cfg(test)]
extern crate self as rtdb_unit_store;

mod birth_origin;
pub mod birth_records;
pub mod cache;
pub mod cache_budget;
pub mod collection_kind;
pub mod damaged;
pub mod decoded_cache;
pub mod decoded_page;
pub mod recovery_point;
pub mod plaintext_cache;
pub mod unit_store;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod unit_store_step;

pub mod allocation;
pub mod artefact_io;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod answer_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod copy_trust;
pub mod input_io;
pub mod layout;
pub mod lineage;
pub mod memory;
pub mod object_store;
pub mod nvme_cache;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod nvme_cache_step;
pub mod page_view;
pub mod passthrough;
pub mod scoped_path;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod permanent;
pub mod publication;
pub mod ending;
pub mod errors;
pub mod ephemeral;
pub mod retirement;

pub use rtdb_blob::io_region;
pub use rtdb_blob::{
    HeldView, IoClass, IoLane, IoRegion, ReadContext, ReadContextGuard, ReadContextSlot,
    ReadContextSource, ReadLease,
};
pub use object_store::{SealedPages, StoredUnit};

mod remembered_rows;
pub mod unit_name;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod writer_kind;

