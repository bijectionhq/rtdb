//! Validate the offset before discarding sub-microsecond precision.
//! A negative whole second still has a nonnegative offset.
//! Mounted by `verification/verus/w26_c01_steps`.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use crate::timestamp::{EpochError, Timestamp};

#[cfg(verus_keep_ghost)]
verus! {
pub(super) open spec fn valid(nanos: i32) -> bool {
    0 <= nanos < 1_000_000_000
}

pub(super) open spec fn micros(seconds: i64, nanos: i32) -> int {
    seconds * 1_000_000 + nanos / 1_000
}

pub(super) open spec fn fits(seconds: i64, nanos: i32) -> bool {
    i64::MIN <= micros(seconds, nanos) <= i64::MAX
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> valid(nanos)))]
fn within_second(nanos: i32) -> bool {
    nanos >= 0 && nanos < 1_000_000_000
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires valid(nanos),
    ensures out == nanos / 1_000, out < 1_000_000,
))]
fn whole_micros(nanos: i32) -> u32 {
    nanos as u32 / 1_000
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires fraction < 1_000_000,
    ensures out == fraction * 1_000, valid(out),
))]
fn bucket_start(fraction: u32) -> i32 {
    (fraction * 1_000) as i32
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> valid(nanos),
    out matches Some(start) ==> valid(start) && start == nanos / 1_000 * 1_000,
))]
fn aligned_offset(nanos: i32) -> Option<i32> {
    if !within_second(nanos) { return None; }
    Some(bucket_start(whole_micros(nanos)))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> valid(nanos),
    out matches Some(parts) ==> parts.0 == seconds && valid(parts.1)
        && micros(parts.0, parts.1) == micros(seconds, nanos),
))]
fn canonical_parts(seconds: i64, nanos: i32) -> Option<(i64, i32)> {
    match aligned_offset(nanos) {
        Some(start) => Some((seconds, start)),
        None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires valid(parts.1),
    ensures
        out is Some <==> fits(parts.0, parts.1),
        out matches Some(at) ==> at.0 == micros(parts.0, parts.1),
))]
fn representable(parts: (i64, i32)) -> Option<Timestamp> {
    let res = Timestamp::epoch_micros(parts.0, parts.1);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert((parts.1 / 1_000) * 1_000 <= parts.1 < (parts.1 / 1_000 + 1) * 1_000);
        match res {
            Ok(_) => assert(res != Err::<Timestamp, EpochError>(EpochError::Overflow)),
            Err(EpochError::Overflow) => assert(res == Err::<Timestamp, EpochError>(EpochError::Overflow)),
            Err(EpochError::InvalidNanos) => assert(res == Err::<Timestamp, EpochError>(EpochError::InvalidNanos)),
        }
    }
    match res {
        Ok(at) => Some(at),
        Err(EpochError::Overflow) | Err(EpochError::InvalidNanos) => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    at matches Some(value) ==> out == Ok::<Timestamp, EpochError>(value),
    at is None ==> out == Err::<Timestamp, EpochError>(EpochError::Overflow),
))]
fn checked_instant(at: Option<Timestamp>) -> Result<Timestamp, EpochError> {
    match at {
        Some(value) => Ok(value),
        None => Err(EpochError::Overflow),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out == Err(EpochError::InvalidNanos)) <==> !valid(nanos),
    (out == Err(EpochError::Overflow)) <==> valid(nanos) && !fits(seconds, nanos),
    out matches Ok(at) ==> at.0 == micros(seconds, nanos),
))]
pub(super) fn from_parts(seconds: i64, nanos: i32) -> Result<Timestamp, EpochError> {
    match canonical_parts(seconds, nanos) {
        None => Err(EpochError::InvalidNanos),
        Some(parts) => checked_instant(representable(parts)),
    }
}
