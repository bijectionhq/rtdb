//! What a PrimaryRows request requires and what distinguishes its scalar values on the wire.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use rtdb_value::lex;
use std::cmp::Ordering;

/// Never advertise a feature set without a selected build.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> served is None,
        out matches Some(pair) ==> served == Some(pair.0)
            && (system_from ==> pair.1@ == "typed.primary-rows,typed.primary-rows-system-from"@)
            && (!system_from ==> pair.1@ == "typed.primary-rows"@),
))]
pub(super) fn required_features<T>(served: Option<T>, system_from: bool) -> Option<(T, &'static str)> {
    let revision = match served {
        Some(revision) => revision,
        None => return None,
    };
    let names = if system_from { "typed.primary-rows,typed.primary-rows-system-from" } else { "typed.primary-rows" };
    Some((revision, names))
}

/// The encoder and equality use the same oneof arm and the same payload, including every double bit.
#[derive(Clone, Copy)]
pub(super) enum Scalar<'a> {
    Null,
    Bool(bool),
    Int64(i64),
    Float64(u64),
    Utf8(&'a str),
    Binary(&'a [u8]),
    TimestampMicros(i64),
    Id(&'a [u8]),
}

/// A storage key is binary even when it has identifier width.
/// A valid time is a timestamp even when its signed payload is zero.
#[derive(Clone, Copy)]
pub(super) enum CursorTerm<'a> {
    Key(&'a [u8]),
    Start(i64),
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match term {
        CursorTerm::Key(bytes) => Scalar::Binary(bytes),
        CursorTerm::Start(time) => Scalar::TimestampMicros(time),
    },
))]
pub(super) fn write_term<'a>(term: CursorTerm<'a>) -> Scalar<'a> {
    match term {
        CursorTerm::Key(key) => Scalar::Binary(key),
        CursorTerm::Start(start) => Scalar::TimestampMicros(start),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> match (left, right) {
        (Scalar::Null, Scalar::Null) => true,
        (Scalar::Bool(a), Scalar::Bool(b)) => a == b,
        (Scalar::Int64(a), Scalar::Int64(b)) => a == b,
        (Scalar::Float64(a), Scalar::Float64(b)) => a == b,
        (Scalar::Utf8(a), Scalar::Utf8(b)) => a@ == b@,
        (Scalar::Binary(a), Scalar::Binary(b)) => a@ == b@,
        (Scalar::TimestampMicros(a), Scalar::TimestampMicros(b)) => a == b,
        (Scalar::Id(a), Scalar::Id(b)) => a@ == b@,
        _ => false,
    },
))]
pub(super) fn same_scalar(left: Scalar<'_>, right: Scalar<'_>) -> bool {
    match (left, right) {
        (Scalar::Null, Scalar::Null) => true,
        (Scalar::Bool(a), Scalar::Bool(b)) => a == b,
        (Scalar::Int64(a), Scalar::Int64(b)) | (Scalar::TimestampMicros(a), Scalar::TimestampMicros(b)) => a == b,
        (Scalar::Float64(a), Scalar::Float64(b)) => a == b,
        (Scalar::Utf8(a), Scalar::Utf8(b)) => a == b,
        (Scalar::Binary(a), Scalar::Binary(b)) | (Scalar::Id(a), Scalar::Id(b)) =>
            matches!(lex::compare(a, b), Ordering::Equal),
        _ => false,
    }
}
