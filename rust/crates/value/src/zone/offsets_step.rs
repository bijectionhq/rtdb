//! Transition searches and the instants that can show a local clock reading.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn instant(local: i64, offset: i32) -> int { local - offset }

pub open spec fn bounds(local: i64) -> (int, int) { (local - 64_800, local + 64_800) }

pub open spec fn fits(second: int) -> bool { i64::MIN <= second <= i64::MAX }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires low < high,
    ensures low <= out < high, out == low + (high - low) / 2,
))]
pub(crate) fn middle_index(low: usize, high: usize) -> usize {
    low + (high - low) / 2
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> transition <= second,
))]
pub(crate) fn in_effect(transition: i64, second: i64) -> bool {
    transition <= second
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> preferred == Some(after),
))]
pub(crate) fn requested(preferred: Option<i32>, after: i32) -> bool {
    match preferred { Some(offset) => offset == after, None => false }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == instant(local, offset),
))]
pub(crate) fn candidate(local: i64, offset: i32) -> i128 {
    local as i128 - offset as i128
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures (out.0 as int, out.1 as int) == bounds(local),
))]
pub(crate) fn window(local: i64) -> (i128, i128) {
    (candidate(local, 64_800), candidate(local, -64_800))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires -20_000_000_000_000_000_000 <= held, held + 1 < ended,
        ended <= 20_000_000_000_000_000_000,
    ensures held < out < ended, out == held + (ended - held) / 2,
))]
pub(crate) fn middle_second(held: i128, ended: i128) -> i128 {
    held + (ended - held) / 2
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> fits(second as int),
))]
pub(crate) fn representable(second: i128) -> bool {
    i64::MIN as i128 <= second && second <= i64::MAX as i128
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires call_requires(at, (low,)), call_requires(at, (high,)),
    ensures out matches Ok(pair) ==> (call_ensures(at, (low,), Ok(pair.0)) && call_ensures(at, (high,), Ok(pair.1))),
        out matches Err(e) ==> (call_ensures(at, (low,), Err(e)) || call_ensures(at, (high,), Err(e))),
))]
pub(crate) fn endpoints<E, F: Fn(i128) -> Result<i32, E>>(at: F, low: i128, high: i128) -> Result<(i32, i32), E> {
    let before = match at(low) { Ok(offset) => offset, Err(e) => return Err(e) };
    match at(high) { Ok(after) => Ok((before, after)), Err(e) => Err(e) }
}
