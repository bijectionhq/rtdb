//! Passive encodings for RTDB storage, indexes and query execution.
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![allow(unexpected_cfgs)]
#![forbid(unsafe_code)]
#![cfg_attr(not(test), deny(clippy::disallowed_types))]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

// The verification areas mount `restore_interval` beside other crates, which name this one.
extern crate self as rtdb_storage_encoding;

/// The most rows one typed answer returns, and the limit a zero limit selects.
pub const MAX_ANSWER_ROWS: u32 = 4096;

pub mod algebra;
pub mod aligned;
pub mod budget;
pub mod cbor_record;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod container_bytes;
pub mod coord;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod counter;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod demand;
pub mod domain_hash;
pub mod exact_sum;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod format_tag;
pub mod hash;
pub mod hashing;
pub mod hll;
pub mod id;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod iid_order;
pub mod index_key;
pub mod key_id;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod keyed;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod keyed_index;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod lawful_keys;
#[allow(clippy::indexing_slicing, clippy::len_zero, reason = "Verus proves every index in bounds, over the length.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod near_list;
pub mod merkle;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod merkle_bounds;
pub mod object;
pub mod order;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod order_time;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod page;
pub mod page_layout;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod page_merge;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod percentile;
pub mod position;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod reach;
pub mod read_token;
pub mod record_reader;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod restore_interval;
pub mod row_key;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod rows;
pub mod schema;
mod scratch;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod span_walk;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod stretch;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod tag_marks;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod tally;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod tighter_limit;
pub mod time;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod valid_coverage;
pub mod zone_label;

pub mod client_input;
pub mod array_text;
pub mod bare_variant;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod bin_start;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod byte_reader;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod byte_sum;
pub mod calendar;
#[cfg(feature = "owned")]
pub mod calendar_value;
#[cfg(feature = "arrow")]
pub mod canonical_size;
#[cfg(feature = "arrow")]
pub mod column_scalar;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod column_type;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod coercion;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod coercion_refusal;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod widening;
pub mod compat;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod cosine_range;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod cut_tick;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod day_carry;
#[cfg(feature = "arrow")]
pub mod decimal_arrow;
pub mod decimal_float;
#[allow(clippy::manual_range_contains, reason = "Verus reads a comparison of two numbers.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod decimal_storage;
pub mod decimal_text;
pub mod diagnostics;
pub mod digest;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod digest_step;
#[allow(clippy::manual_range_contains, reason = "Verus reads a comparison of two numbers.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod exact_ticks;
pub mod extension;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod field;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod flat_truth;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod held;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod identity;
pub mod instant_text;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod key_range;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod key_range_refusal;
#[cfg(feature = "owned")]
pub mod list_value;
#[cfg(feature = "owned")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod list_value_step;
pub mod logical;
#[cfg(feature = "owned")]
pub mod numeric;
#[cfg(feature = "owned")]
pub mod numeric_list;
#[cfg(feature = "owned")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod numeric_list_step;
pub mod ordered;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod ordered_step;
pub mod ordered_hex;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod period_relation;
pub mod pg_type;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod proto_field;
pub mod needed;
#[cfg(feature = "owned")]
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod same_value;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod scalar_table;
#[cfg(feature = "arrow")]
pub mod scalar_list;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod sequence;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod slice_bound;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod signed_word;
pub mod spatial_geometry;
pub mod sql_time;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod stated;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod submessage;
pub mod temporal_text;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod time_bins;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod gather;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod tree;
pub mod tzdb;
pub mod uri;
#[cfg(feature = "owned")]
pub mod value;
/// One walk over what a caller holds.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod walks;
pub mod zone;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod errors_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod identity_order;

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod key_span;
pub mod ordered_merge;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod primary_order;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod request_limit;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod shown_sum;
