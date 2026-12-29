//! Pure scalar and byte-order primitives: the total order of numbers and floats, ordered bytes and keys, exact decimals,
//! timestamps and their text. Only timestamp serialization needs the optional Serde feature.
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![allow(unexpected_cfgs)]
#![forbid(unsafe_code)]
#![cfg_attr(not(test), deny(clippy::disallowed_types))]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod arithmetic;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod big_endian;
#[allow(clippy::indexing_slicing, reason = "The sixteen indices are within the fixed-size input.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod big_endian_128;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod signed_bytes;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod byte_difference;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod byte_order_keys;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod comparison;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod decimal_order;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod decimal20;
pub mod decimal128;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod decimal_row;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod decimal_shape;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod division;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod extremum;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod float_as_decimal;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod float_bits;
pub mod float_order;
pub mod float_text;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod key_bounds;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod key_order;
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
pub mod text_lookup;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod text_order;
pub mod murmur3;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod nearest_integer;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod native_order;
pub mod ordered_hex;
pub mod scalar_key;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod scalar_order;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod sum_total;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod tens;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod timestamp;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod timestamp_order;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod lawful_keys;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod truth;
pub mod utf8;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod whole_part;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod whole_float;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod varint;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod wide;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod word_bits;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod packed_bits;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod window_target;
