#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![cfg_attr(not(verus_keep_ghost), deny(unsafe_code))]
#![cfg_attr(not(test), deny(clippy::disallowed_types))]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

pub mod alp;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
pub mod arrow_tail;
pub mod dod;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
mod packed_bits;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
mod packed_cells;
mod series_pack;
pub mod basis;
pub mod bloom;
pub mod catalog;
pub mod catalog_time;
pub mod row_times;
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
pub mod kind_summary;
pub mod hll;
pub mod ipc;
mod ipc_decimal;
pub mod parquet;
pub mod table_keys;
pub use event_file::EventFile;
pub use table_keys::DataFormat;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
mod magic;
pub use magic::detect_format;
pub mod metadata;
pub mod ordered_index_key;
pub mod spatial_index_spec;
pub mod vector_index_spec;
mod file_block;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
mod list_ends;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
mod frame_step;
pub mod page_directory;
pub mod probe;
pub mod run_index;
pub mod float_xor;
pub mod segment_bitmap;
pub mod timeline_segments;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
mod tag_marks;
mod time_rows;
pub mod timeseries;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
mod label_slots;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
mod page_facts;
mod page_bounds;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
pub mod page_ids;
pub mod page_limit;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
mod page_instants;
pub use page_instants::LeafTimes;
pub mod zone_map;
mod zone_skip;
mod statistics;
mod dated_file;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
pub mod key_bound;
pub use statistics::columns_for_event_page;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
mod iid_block;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
mod iid_bounds;
pub mod iid_native;
mod iid_prefix;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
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
