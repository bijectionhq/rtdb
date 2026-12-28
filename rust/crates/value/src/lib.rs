//! Public wire values, timestamps, canonical records and typed errors.
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![allow(unexpected_cfgs)]
#![forbid(unsafe_code)]
#![cfg_attr(not(test), deny(clippy::disallowed_types))]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

// Derived codecs inside this crate name it by its public path.
extern crate self as rtdb_value;

pub use rtdb_scalar::{big_endian, float_bits, float_order, lex_native, scalar_order};

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod canonical;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod codec;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod ending;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod epoch_timestamp;
pub mod error;
pub mod errors;
#[cfg(all(verus_keep_ghost, feature = "verus"))]
mod foreign;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod framing;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod interval_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod lawful_keys;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod outcome;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod record_field;
pub mod time;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod timestamp;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod timestamp_order;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod database;
pub mod model;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod valid_time;
