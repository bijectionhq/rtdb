//! Passive values, time, numeric text, and errors.
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![allow(unexpected_cfgs)]
#![cfg_attr(not(verus_keep_ghost), forbid(unsafe_code))]
#![cfg_attr(not(test), deny(clippy::disallowed_types))]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

// Derived codecs inside this crate name it by its public path.
extern crate self as rtdb_value;

/// The most rows one typed answer returns, and the limit a zero limit selects.
pub const MAX_ANSWER_ROWS: u32 = 4096;

pub mod algebra;
pub mod aligned;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod big_endian;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod birth;
pub mod bare_variant;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod signed_bytes;
pub mod budget;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod byte_difference;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod bin_start;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod byte_reader;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod byte_order_keys;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod byte_sum;
pub mod cbor_record;
pub mod census;
pub mod cell;
pub mod admission;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod built_in_schema;
pub mod calendar;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod canonical;
#[cfg(feature = "arrow")]
pub mod calendar_value;
#[cfg(feature = "arrow")]
pub mod canonical_size;
#[cfg(feature = "arrow")]
pub mod column_scalar;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod column_type;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod comparison;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod coercion;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod widening;
pub mod compat;
pub mod claim;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod codec;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod container_bytes;
pub mod coord;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod cosine_range;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod counter;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod custody_observation;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod cut_selection;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod cut_tick;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod day_carry;
#[cfg(feature = "arrow")]
pub mod decimal_arrow;
pub mod decimal_float;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod decimal_order;
#[allow(clippy::manual_range_contains, reason = "Verus reads a comparison of two numbers.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod decimal_storage;
pub mod decimal_text;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod decimal20;
pub mod end_order;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod ending;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod epoch_timestamp;
// Before `epochs`, whose sets of names use the order of `DomainName`. Where nothing in a body names a specification,
// Verus takes the functions in this order, and the methods of that type need its specifications first.
pub mod domain;
pub mod epochs;
pub mod schema;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod demand;
pub mod diagnostics;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod division;
pub mod domain_hash;
pub mod error;
pub mod errors;
pub mod exact_sum;
#[allow(clippy::manual_range_contains, reason = "Verus reads a comparison of two numbers.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod exact_ticks;
pub mod extension;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod extremum;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod field;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod flat_truth;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod float_as_decimal;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod float_bits;
pub mod float_order;
pub mod float_text;
#[cfg(all(verus_keep_ghost, feature = "verus"))]
mod foreign;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod format_tag;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod framing;
pub mod hash;
pub mod hashing;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod held;
pub mod id;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod identity;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod iid_order;
pub mod index_key;
pub mod instant_text;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod interval_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod junction;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod key_bounds;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod key_order;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod key_range;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod keyed;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod keyed_index;
pub mod labels;
pub mod lapse;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod lawful_keys;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod lex;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod limbs;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod lex_native;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod lookup;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod tally;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod text_lookup;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod text_order;
pub mod relay;
#[cfg(feature = "arrow")]
pub mod list_value;
#[cfg(feature = "arrow")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod list_value_step;
pub mod logical;
pub mod murmur3;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod nearest_integer;
#[allow(clippy::indexing_slicing, clippy::len_zero, reason = "Verus proves every index in bounds, over the length.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod near_list;
#[cfg(feature = "arrow")]
pub mod numeric;
#[cfg(feature = "arrow")]
pub mod numeric_list;
#[cfg(feature = "arrow")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod numeric_list_step;
pub mod object;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod native_order;
pub mod order;
pub mod order_time;
pub mod ordered;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod ordered_step;
pub mod ordered_hex;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod outcome;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod page;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod page_merge;
pub mod pause;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod percentile;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod period_relation;
pub mod place;
mod scratch;
pub mod position;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod proto_field;
pub mod needed;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod record_field;
pub mod record_reader;
pub mod retry_identity;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod rows;
#[cfg(feature = "arrow")]
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod same_value;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod scalar_order;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod scalar_table;
#[cfg(feature = "arrow")]
pub mod scalar_list;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod sequence;
pub mod settle;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod slice_bound;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod span_walk;
pub mod spatial_geometry;
pub mod sql_time;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod stated;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod stretch;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod submessage;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod sum_total;
pub mod temporal_text;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod tens;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod tighter_limit;
pub mod time;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod time_bins;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod timestamp;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod timestamp_order;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod truth;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod window_target;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod gather;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod tree;
pub mod tzdb;
pub mod uri;
pub mod utf8;
#[cfg(feature = "arrow")]
pub mod value;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod whole_part;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod whole_float;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod valid_coverage;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod varint;
/// One walk over what a caller holds.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod walks;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod word_bits;
pub mod zone;
pub mod unit_digest;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod unit_evidence;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod row_fate;

pub use compat::type_edn;
pub mod traffic_lane;
