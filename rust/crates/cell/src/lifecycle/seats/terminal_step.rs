//! Drop observations and owner-counter answers before a terminal order.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn same_head(seen: u64, expected: u64) -> bool { seen == expected }

// lean-link: parked_step = RTDB.Cell.Standing.terminalVersion
pub open spec fn witnessed_spec(translated: Option<u64>, expected: u64) -> bool {
    match translated {
        Some(version) => version == expected,
        None => false,
    }
}

// lean-link: parked_step = RTDB.Cell.Standing.parkedRevision
pub open spec fn parked_revision_spec(cold: bool, seen: u64, expected: u64) -> bool {
    cold && seen == expected
}

pub open spec fn fits(count: int) -> bool { count <= u64::MAX }

pub open spec fn reported(count: int) -> int {
    if fits(count) { count } else { u64::MAX as int }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == !final_read,
))]
pub(crate) fn can_retry(final_read: bool) -> bool {
    !final_read
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match message { Some(why) => why, None => empty },
))]
pub(crate) fn reason_or<T>(message: Option<T>, empty: T) -> T {
    match message { Some(why) => why, None => empty }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == same_head(seen, expected),
))]
pub(crate) fn head_matches(seen: u64, expected: u64) -> bool {
    seen == expected
}

/// A physical position that the frame cannot translate supplies no terminal time.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == witnessed_spec(translated, expected),
))]
pub(crate) fn witnessed(translated: Option<u64>, expected: u64) -> bool {
    match translated {
        Some(version) => head_matches(version, expected),
        None => false,
    }
}

/// The parked head has its own register revision, independent of the logical cut version.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == parked_revision_spec(cold, seen, expected),
))]
pub(crate) fn parked_revision(cold: bool, seen: u64, expected: u64) -> bool {
    cold && head_matches(seen, expected)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if same_head(seen, expected) { Some(head) } else { None },
))]
pub(crate) fn head_at<T>(head: T, seen: u64, expected: u64) -> Option<T> {
    if head_matches(seen, expected) { Some(head) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == fits(count as int),
))]
pub(crate) fn fits_count(count: u128) -> bool {
    count <= u64::MAX as u128
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures (out is Some) == fits(count as int), out matches Some(n) ==> n == count,
))]
pub(crate) fn exact_count(count: u128) -> Option<u64> {
    if fits_count(count) { Some(count as u64) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == reported(count as int),
))]
pub(crate) fn counter_count(count: u128) -> u64 {
    match exact_count(count) { Some(n) => n, None => u64::MAX }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures read matches Ok(count) ==> (out matches Ok(n) && n == reported(count as int)),
        read matches Err(error) ==> out == Err(error),
))]
pub(crate) fn counter_answer<E>(read: Result<usize, E>) -> Result<u64, E> {
    match read {
        Ok(count) => Ok(counter_count(count as u128)),
        Err(error) => Err(error),
    }
}
