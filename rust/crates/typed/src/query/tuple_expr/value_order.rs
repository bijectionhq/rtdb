//! The canonical order of two values: by rank, then instants by their number, and two values of any other rank as the
//! parent module compares them. The Verus area is `filter_meaning`.

#![allow(unexpected_cfgs)]

use std::cmp::Ordering;

use super::alike;
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use super::unkeyed_order::well_kept;
use crate::model::Value;

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use crate::{leaf::settled, seek::term::ordered};
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use vstd::prelude::*;

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {

/// The place of a value's kind. `Int64` and `Decimal` share one, because they compare by number across scales.
pub open spec fn rank_of(value: Value) -> i64 {
    match value {
        Value::Null => 0,
        Value::Bool(_) => 1,
        Value::Int64(_) => 2,
        Value::Decimal { .. } => 2,
        Value::Float64(_) => 3,
        Value::Utf8(_) => 4,
        Value::Binary(_) => 5,
        Value::Timestamp(_) => 6,
        Value::Id(_) => 7,
        Value::Vector(_) => 8,
        Value::Point { .. } => 9,
        Value::List(_) => 10,
        Value::Struct(_) => 11,
        Value::Geometry(_) => 12,
    }
}

pub open spec fn order(left: Value, right: Value) -> Ordering {
    if rank_of(left) != rank_of(right) { ordered(rank_of(left), rank_of(right)) } else {
        match (left, right) {
            (Value::Null, _) => Ordering::Equal,
            (Value::Timestamp(left), Value::Timestamp(right)) => ordered(left, right),
            _ => settled(left, right),
        }
    }
}

}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out == rank_of(*value)))]
fn rank(value: &Value) -> i64 {
    match value {
        Value::Null => 0,
        Value::Bool(_) => 1,
        Value::Int64(_) | Value::Decimal { .. } => 2,
        Value::Float64(_) => 3,
        Value::Utf8(_) => 4,
        Value::Binary(_) => 5,
        Value::Timestamp(_) => 6,
        Value::Id(_) => 7,
        Value::Vector(_) => 8,
        Value::Point { .. } => 9,
        Value::List(_) => 10,
        Value::Struct(_) => 11,
        Value::Geometry(_) => 12,
    }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out == ordered(left, right)))]
pub(super) fn numbers(left: i64, right: i64) -> Ordering {
    if left < right { Ordering::Less } else if left == right { Ordering::Equal } else { Ordering::Greater }
}

/// Total comparison order matching the relation IR: `Null` is lowest and equals `Null`; decimals and integers share one
/// exact numeric rank and compare numerically across scales without rounding; floats follow `F64`'s binary64 total order
/// (`-0 < +0 < +inf < NaN`); instants compare as their microseconds; two vectors,
/// points, lists, structs or geometries have no order, and compare by their bytes, which gives a tie-break one answer.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    requires well_kept(*left), well_kept(*right),
    ensures out == order(*left, *right),
))]
pub fn compare_values(left: &Value, right: &Value) -> Ordering {
    match numbers(rank(left), rank(right)) {
        Ordering::Equal => match (left, right) {
            (Value::Null, _) => Ordering::Equal,
            (Value::Timestamp(left), Value::Timestamp(right)) => numbers(*left, *right),
            _ => alike(left, right),
        },
        decided => decided,
    }
}
