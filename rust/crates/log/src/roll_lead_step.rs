//! How long before its segment ends a writer rolls, in whole seconds and the nanoseconds beside them.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub(super) open spec fn total(span: (u64, u32)) -> int { span.0 * 1_000_000_000 + span.1 }

pub(super) open spec fn normal(span: (u64, u32)) -> bool { span.1 < 1_000_000_000 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == seconds / 4,
))]
#[inline]
pub(super) fn quarter_seconds(seconds: u64) -> u64 {
    seconds / 4
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == seconds % 4, out < 4,
))]
#[inline]
pub(super) fn left_seconds(seconds: u64) -> u64 {
    seconds % 4
}

/// The nanoseconds that the whole quarters of the seconds leave.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires left < 4, nanos < 1_000_000_000,
    ensures out == left * 1_000_000_000 + nanos, out < 4_000_000_000,
))]
#[inline]
pub(super) fn left_nanos(left: u64, nanos: u32) -> u64 {
    left * 1_000_000_000 + nanos as u64
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires left < 4, nanos < 1_000_000_000,
    ensures out == (left * 1_000_000_000 + nanos) / 4, out < 1_000_000_000,
))]
#[inline]
pub(super) fn quarter_nanos(left: u64, nanos: u32) -> u32 {
    (left_nanos(left, nanos) / 4) as u32
}

/// A quarter of a span, without the part of a nanosecond.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires normal(span),
    ensures normal(out), total(out) == total(span) / 4,
))]
#[inline]
pub(super) fn quarter(span: (u64, u32)) -> (u64, u32) {
    (quarter_seconds(span.0), quarter_nanos(left_seconds(span.0), span.1))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires normal(one), normal(other),
    ensures out <==> total(one) < total(other),
))]
#[inline]
pub(super) fn is_shorter(one: (u64, u32), other: (u64, u32)) -> bool {
    one.0 < other.0 || (one.0 == other.0 && one.1 < other.1)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires normal(one), normal(other),
    ensures out == if total(other) < total(one) { other } else { one },
))]
#[inline]
pub(super) fn shorter(one: (u64, u32), other: (u64, u32)) -> (u64, u32) {
    if is_shorter(other, one) { other } else { one }
}

/// The margin, or a quarter of the lifetime where that is less.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires normal(margin), normal(lifetime),
    ensures
        normal(out),
        total(out) == if total(lifetime) / 4 < total(margin) { total(lifetime) / 4 } else { total(margin) },
))]
#[inline]
pub(super) fn lead(margin: (u64, u32), lifetime: (u64, u32)) -> (u64, u32) {
    shorter(margin, quarter(lifetime))
}
