//! Arrow time scales, PostgreSQL interval precision and range bounds.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn truncated(nanos: int) -> int {
    if nanos < 0 { -((-nanos) / 1000 * 1000) } else { nanos / 1000 * 1000 }
}

pub open spec fn paired(lo: Option<Option<i64>>, hi: Option<Option<i64>>) -> Option<Result<(i64, i64), ()>> {
    match (lo, hi) {
        (None, _) | (_, None) => None,
        (Some(Some(a)), Some(Some(b))) => Some(Ok((a, b))),
        (Some(_), Some(_)) => Some(Err(())),
    }
}

pub open spec fn ticks(count: int, scale: int) -> int { count * scale }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == ticks(value as int, 1_000_000_000),
))]
pub(crate) fn seconds(value: i32) -> i128 {
    value as i128 * 1_000_000_000
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == ticks(value as int, 1_000_000),
))]
pub(crate) fn millis(value: i32) -> i128 {
    value as i128 * 1_000_000
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == ticks(value as int, 1_000),
))]
pub(crate) fn micros(value: i64) -> i128 {
    value as i128 * 1_000
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == ticks(value as int, 1_000_000),
))]
pub(crate) fn interval_nanos(value: i32) -> i64 {
    value as i64 * 1_000_000
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == truncated(nanos as int),
))]
pub(crate) fn whole_micros(nanos: i64) -> i64 {
    let wide = nanos as i128;
    if wide < 0 {
        (-((-wide) / 1000 * 1000)) as i64
    } else {
        (wide / 1000 * 1000) as i64
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == value as u32,
))]
pub(crate) fn oid(value: i32) -> u32 {
    value as u32
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if zoned { with_zone } else { plain },
))]
pub(crate) fn timestamp_tag<T>(zoned: bool, plain: T, with_zone: T) -> T {
    if zoned { with_zone } else { plain }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !extended,
))]
pub(crate) fn plain_integer(extended: bool) -> bool {
    !extended
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == paired(lo, hi),
))]
pub(crate) fn bounds(lo: Option<Option<i64>>, hi: Option<Option<i64>>) -> Option<Result<(i64, i64), ()>> {
    match (lo, hi) {
        (Some(Some(a)), Some(Some(b))) => Some(Ok((a, b))),
        (Some(_), Some(_)) => Some(Err(())),
        _ => None,
    }
}
