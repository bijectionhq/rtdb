//! The bytes that a frame holds, where it ends, and which of its numbers are there.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
/// A count of bytes, or nothing where the word cannot hold it.
pub open spec fn counted(bytes: int) -> Option<u64> {
    if 0 <= bytes <= u64::MAX { Some(bytes as u64) } else { None }
}

pub open spec fn end_of(next: Option<i64>) -> i64 {
    match next { Some(at) => at, None => i64::MAX }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out as int == header as int,
))]
pub(crate) fn header_bytes(header: usize) -> u64 {
    header as u64
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == counted(total + more),
))]
pub(crate) fn added(total: u64, more: u64) -> Option<u64> {
    if more <= u64::MAX - total { Some(total + more) } else { None }
}

/// The bytes of `count` numbers that take `width` bytes each, on top of `total`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == counted(total + count * width),
))]
pub(crate) fn with_numbers(total: u64, count: usize, width: usize) -> Option<u64> {
    let (many, wide) = (count as u64, width as u64);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(many * wide == count * width);
        assert(count * width >= 0) by (nonlinear_arith);
    }
    match many.checked_mul(wide) {
        Some(numbers) => added(total, numbers),
        None => None,
    }
}

/// The bytes of one column: its entry, its name and its numbers.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == counted(entry + name + samples * width),
))]
pub(crate) fn column_bytes(entry: usize, name: usize, samples: usize, width: usize) -> Option<u64> {
    #[cfg(verus_keep_ghost)]
    proof! { assert(samples * width >= 0) by (nonlinear_arith); }
    match added(entry as u64, name as u64) {
        Some(named) => with_numbers(named, samples, width),
        None => None,
    }
}

/// A frame whose bytes no word counts is told as the most, so no budget admits it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match bytes {
        Some(held) => out == held,
        None => out == u64::MAX,
    },
))]
pub(crate) fn held_or_most(bytes: Option<u64>) -> u64 {
    match bytes {
        Some(held) => held,
        None => u64::MAX,
    }
}

/// Where a frame ends: at the start of the next one, and at the end of the axis if none follows.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == end_of(next),
))]
pub(crate) fn frame_end(next: Option<i64>) -> i64 {
    match next {
        Some(at) => at,
        None => i64::MAX,
    }
}

/// A number that is `NaN` is told as none.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        nan ==> out is None,
        !nan ==> out == number,
))]
pub(crate) fn present<T>(number: Option<T>, nan: bool) -> Option<T> {
    if nan { None } else { number }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match emitted {
        Ok(()) => out == Ok(frame),
        Err(error) => out == Err(error),
    },
))]
pub(super) fn retain_frame<T, E>(frame: T, emitted: Result<(), E>) -> Result<T, E> {
    match emitted {
        Ok(()) => Ok(frame),
        Err(error) => Err(error),
    }
}
