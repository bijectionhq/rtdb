//! What a PrimaryRows request requires and which values its cursor holds.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Never require a feature set for a read that is not sent.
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

/// A value of a cursor under the tag that it has on the wire. A double keeps every bit.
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
