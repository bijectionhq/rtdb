//! The order of two indexed values, decided on the values and not on their bytes.
//!
//! It is the order that their keys sort in (`verification/verus/ordered_selection/keys.rs`, READ-KEY-7), so a reader that
//! compares decoded values agrees with a walk in key order.

#![allow(unexpected_cfgs)]

use super::field::Scalar;
#[cfg(verus_keep_ghost)]
use super::field::{key, key_before, tag};
use rtdb_value::lex_native;
use std::cmp::Ordering;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The number of a value's variant, in the order of the variants.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == tag(key(scalar))))]
fn variant(scalar: Scalar<'_>) -> u8 {
    match scalar {
        Scalar::Null => 1,
        Scalar::Bool(_) => 2,
        Scalar::Int64(_) => 3,
        Scalar::Float64(_) => 4,
        Scalar::Utf8(_) => 5,
        Scalar::Binary(_) => 6,
        Scalar::Timestamp(_) => 7,
        Scalar::Id(_) => 8,
        Scalar::Int128(_) => 9,
        Scalar::Decimal(_, _, _) => 10,
        Scalar::Day(_) => 11,
        Scalar::Unordered => 12,
    }
}

/// Compares two values of an ordered key: by variant, then by number, order word or bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == Ordering::Less ==> key_before(key(left), key(right)),
        out == Ordering::Greater ==> key_before(key(right), key(left)),
        (out == Ordering::Equal) == (key(left) == key(right)),
))]
pub fn compare_scalars(left: Scalar<'_>, right: Scalar<'_>) -> Ordering {
    match (left, right) {
        (Scalar::Bool(a), Scalar::Bool(b)) => {
            if a == b { Ordering::Equal } else if b { Ordering::Less } else { Ordering::Greater }
        }
        (Scalar::Int64(a), Scalar::Int64(b)) => a.cmp(&b),
        (Scalar::Float64(a), Scalar::Float64(b)) => a.cmp(&b),
        (Scalar::Utf8(a), Scalar::Utf8(b)) => lex_native::compare(a, b),
        (Scalar::Binary(a), Scalar::Binary(b)) => lex_native::compare(a, b),
        (Scalar::Timestamp(a), Scalar::Timestamp(b)) => a.cmp(&b),
        (Scalar::Id(a), Scalar::Id(b)) => lex_native::compare(a, b),
        (Scalar::Int128(a), Scalar::Int128(b)) => a.cmp(&b),
        (Scalar::Decimal(p, s, a), Scalar::Decimal(q, t, b)) => {
            if p != q { p.cmp(&q) } else if s != t { s.cmp(&t) } else { a.cmp(&b) }
        }
        (Scalar::Day(a), Scalar::Day(b)) => a.cmp(&b),
        _ => variant(left).cmp(&variant(right)),
    }
}
