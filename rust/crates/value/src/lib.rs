//! Passive values, time, numeric text, and errors.
#![cfg_attr(not(verus_keep_ghost), forbid(unsafe_code))]
#![cfg_attr(not(test), deny(clippy::disallowed_types))]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

// Derived codecs inside this crate name it by its public path.
extern crate self as rtdb_value;

pub mod algebra;
pub mod aligned;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
pub mod big_endian;
pub mod budget;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
pub mod byte_difference;
pub mod bin_start;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
pub mod byte_reader;
pub mod byte_order_keys;
pub mod byte_sum;
pub mod cell;
pub mod admission;
pub mod calendar;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
pub mod canonical;
#[cfg(feature = "arrow")]
pub mod calendar_value;
#[cfg(feature = "arrow")]
pub mod canonical_size;
pub mod comparison;
pub mod compat;
pub mod claim;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
pub mod codec;
pub mod container_bytes;
pub mod coord;
pub mod counter;
pub mod cut_selection;
pub mod cut_tick;
#[cfg(feature = "arrow")]
pub mod decimal_arrow;
pub mod decimal_float;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
pub mod decimal_order;
pub mod decimal_text;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
pub mod decimal20;
pub mod ending;
pub mod epoch_timestamp;
pub mod epochs;
pub mod schema;
pub mod diagnostics;
pub mod division;
pub mod domain;
pub mod domain_hash;
pub mod error;
pub mod errors;
pub mod exact_sum;
pub mod extension;
pub mod extremum;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
pub mod field;
pub mod flat_truth;
pub mod float_bits;
pub mod float_order;
pub mod float_text;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
pub mod format_tag;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
pub mod framing;
pub mod hash;
pub mod hashing;
pub mod id;
pub mod index_key;
pub mod instant_text;
pub mod interval_step;
pub mod junction;
pub mod key_order;
pub mod key_range;
pub mod labels;
pub mod lapse;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
pub mod lex;
pub mod limbs;
pub mod lex_native;
pub mod lookup;
pub mod text_lookup;
pub mod text_order;
pub mod relay;
#[cfg(feature = "arrow")]
pub mod list_value;
pub mod logical;
pub mod murmur3;
pub mod nearest_integer;
#[cfg(feature = "arrow")]
pub mod numeric;
#[cfg(feature = "arrow")]
pub mod numeric_list;
pub mod object;
pub mod native_order;
pub mod order;
pub mod order_time;
pub mod ordered;
pub mod ordered_hex;
pub mod outcome;
pub mod page;
pub mod page_merge;
pub mod pause;
pub mod percentile;
pub mod period_relation;
pub mod place;
mod scratch;
pub mod position;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
pub mod proto_field;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
pub mod record_field;
pub mod record_reader;
pub mod retry_identity;
pub mod scalar_order;
#[cfg(feature = "arrow")]
pub mod scalar_list;
pub mod sequence;
pub mod settle;
pub mod slice_bound;
pub mod spatial_geometry;
pub mod sql_time;
pub mod stretch;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
pub mod submessage;
pub mod sum_total;
pub mod temporal_text;
pub mod tens;
pub mod tighter_limit;
pub mod time;
pub mod timestamp;
pub mod truth;
pub mod tzdb;
pub mod uri;
pub mod utf8;
#[cfg(feature = "arrow")]
pub mod value;
pub mod whole_part;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
pub mod varint;
pub mod word_bits;
pub mod zone;
pub mod unit_digest;

pub use compat::type_edn;
