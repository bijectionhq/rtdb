//! Instant series edits, axes, framed samples, bucket folds, resampling and native series reductions.

#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![cfg_attr(not(test), deny(clippy::disallowed_types))]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]
#![forbid(unsafe_code)]

use rtdb_schema::model::{F64, Value};
use rtdb_storage_encoding::{exact_sum::Total, shown_sum::{self, Exact, Shown}};

pub mod errors;
pub mod instant;
#[cfg(feature = "execution")]
pub mod pending;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
#[cfg_attr(not(feature = "execution"), allow(dead_code, reason = "Only a walk places the samples of a frame."))]
mod series_axis;
#[cfg_attr(not(feature = "execution"), allow(dead_code, reason = "Only a fold charges and merges panes."))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod bucket_step;
pub mod series_buckets;
pub mod series_frames;
pub mod series_query;
pub mod series_resample;

fn exact_sum(total: Total) -> Exact {
    match total {
        Total::Empty => Exact::Empty,
        Total::Integer(sum) => Exact::Integer(sum),
        Total::Float(sum) => Exact::Double(sum.to_bits()),
    }
}

/// A sum as every fresh read shows it.
pub fn fresh_sum(total: Total) -> Value {
    match shown_sum::fresh(exact_sum(total)) {
        Shown::Null => Value::Null,
        Shown::Integer(sum) => Value::Int64(sum),
        Shown::Double(bits) => Value::Float64(F64(f64::from_bits(bits))),
    }
}
