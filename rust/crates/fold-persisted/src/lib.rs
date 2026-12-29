//! Installed heads, catalog pages, and snapshots of the live and persisted index.

#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![forbid(unsafe_code)]
#![cfg_attr(not(test), deny(clippy::disallowed_methods, clippy::disallowed_types))]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

#[cfg(test)]
mod event_input_tests;
#[cfg(feature = "parquet")]
pub mod row_groups;
pub mod derived_kinds;
mod definition_memo;
mod basis_head;
mod branch_table;
mod table_schema;
pub mod catalog;
mod catalog_image;
pub mod census;
pub mod domain_reclaim;
pub mod erasure;
pub mod errors;
mod expiry_deadline;
pub mod expiry_entries;
mod folded_fields;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod fold_meta_step;
pub mod head;
mod head_reads;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod header_range;
pub mod history;
pub mod index;
pub mod live;
pub mod meta;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod named_cut;
mod partition;
pub mod persisted;
pub mod durable_roots;
pub mod read;
pub mod replay_source;
pub mod restorable_floor;
pub mod router_rows;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod row_address;
mod root_ref;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod point_evidence;
pub(crate) mod point_routes;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod section_status;
mod section_names;
pub mod sections;
pub mod sketch;
pub mod typed_columns;
pub mod typed_cell;
pub mod typed_definition;
pub mod unread_cell;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod witness;

/// Persisted sections and their shared transaction fields.
pub mod proto {
    include!(concat!(env!("OUT_DIR"), "/rtdb.fold.rs"));
}

mod schemas {
    include!(concat!(env!("OUT_DIR"), "/schemas.rs"));
}
mod page_names;
mod series_pages;
mod snapshot_refusal;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod sql_step;
pub mod sql_targets;
pub mod timeseries_store;
#[cfg(any(test, feature = "test-support"))]
#[doc(hidden)]
pub mod test_admission;
pub mod snapshot;
#[cfg(test)]
mod live_index_tests;
#[cfg(test)]
mod transaction_tests;

pub use head::{AppliedFrontier, HeadState, IndexRows};
pub use catalog_image::head_extension::{BaseHead, HeadExtension};
pub use partition::{PartitionState, PartitionValue};

pub mod said_limits;
pub mod scoped_hold;


pub mod obligations;
