#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![cfg_attr(not(verus_keep_ghost), deny(unsafe_code))]
#![cfg_attr(not(test), deny(clippy::disallowed_types))]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

pub mod alp;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod arrow_tail;
pub mod dod;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod packed_bits;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod packed_cells;
mod series_pack;
pub mod basis;
pub mod bloom;
pub mod catalog;
pub mod catalog_time;
pub mod row_times;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod time_bounds;
pub mod census;
pub mod columns;
pub mod batch;
pub mod cow_page;
pub mod event;
pub mod event_file;
pub mod fsst;
pub mod derived;
pub mod diagnostic;
pub mod entity_history;
pub mod held;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod kind_summary;
pub mod hll;
pub mod ipc;
mod ipc_decimal;
pub mod parquet;
pub mod table_keys;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod table_keys_step;
pub use event_file::EventFile;
pub use table_keys::DataFormat;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod magic;
pub use magic::detect_format;
pub mod metadata;
pub mod ordered_index_key;
pub mod spatial_index_spec;
pub mod vector_index_spec;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod file_block;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod list_ends;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod frame_step;
pub mod page_directory;
pub mod probe;
pub mod run_index;
pub mod float_xor;
pub mod segment_bitmap;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod segment_bitmap_step;
pub mod timeline_segments;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod tag_marks;
pub mod timeseries;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod label_slots;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod page_facts;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod page_bounds;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod page_ids;
pub mod page_limit;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod page_instants;
pub use page_instants::LeafTimes;
pub mod zone_map;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod zone_skip;
mod statistics;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod dated_file;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod trie_place;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod key_number;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod table_name;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod key_bound;
pub use statistics::columns_for_event_page;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod iid_block;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod iid_bounds;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod iid_native;
mod iid_prefix;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod page_walk;

pub mod generated {
    include!(concat!(env!("OUT_DIR"), "/protos.rs"));
}

pub use iid_block::{SelectionWalk, intersects as intersects_iids, intervals_meet, selection_meets};
pub use iid_bounds::{IID_PREFIX_BYTES, IidPrefixRange, branch_ends};
pub use iid_prefix::matching_iid_rows;
pub mod log_record;

pub mod trie;

pub mod relation_types;

pub mod batch_ipc;
pub use batch_ipc::{FragmentBytes, decode_batches, decode_batches_observed, encode_batch};
#[cfg(test)]
mod batch_ipc_contract;
pub mod system_column;
pub mod errors;
pub use system_column::{Addressability, Bound, DmlAdmissibility, EventKind, IdentityKind, Period, ProtectedKind, SystemColumn, SystemColumnClass};
