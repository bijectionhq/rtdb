//! Passive encodings for RTDB storage, indexes and query execution.
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![allow(unexpected_cfgs)]
#![forbid(unsafe_code)]
#![cfg_attr(not(test), deny(clippy::disallowed_types))]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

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
pub mod record_reader;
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
