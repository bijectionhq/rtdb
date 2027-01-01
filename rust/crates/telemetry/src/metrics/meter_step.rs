//! Checked descriptor accounting, registration identifiers and timer timestamps.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn fits(bytes: int) -> Option<usize> {
    if 0 <= bytes <= usize::MAX { Some(bytes as usize) } else { None }
}

pub open spec fn descriptor_bytes(labels: int, retained: int) -> int {
    labels * 2 + retained + 512
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == fits(key + value),
))]
pub(super) fn label_bytes(key: usize, value: usize) -> Option<usize> {
    key.checked_add(value)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == fits(bytes + key + value),
))]
pub(super) fn with_label(bytes: usize, key: usize, value: usize) -> Option<usize> {
    match label_bytes(key, value) {
        Some(pair) => bytes.checked_add(pair),
        None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match instrument { Some(n) => fits(bytes + n), None => None },
))]
pub(super) fn scrape_bytes(bytes: usize, instrument: Option<usize>) -> Option<usize> {
    match instrument {
        Some(size) => bytes.checked_add(size),
        None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == fits(2 * labels),
))]
pub(super) fn descriptor_copies(labels: usize) -> Option<usize> {
    labels.checked_add(labels)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == fits(copies + retained),
))]
pub(super) fn retained_bytes(copies: usize, retained: usize) -> Option<usize> {
    copies.checked_add(retained)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == fits(descriptor_bytes(labels as int, retained as int)),
))]
pub(super) fn registration_bytes(labels: usize, retained: usize) -> Option<usize> {
    let copies = match descriptor_copies(labels) {
        Some(bytes) => bytes,
        None => return None,
    };
    match retained_bytes(copies, retained) {
        Some(bytes) => bytes.checked_add(512),
        None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if id < u64::MAX { Some((id + 1) as u64) } else { None },
))]
pub(super) fn next_registration(id: u64) -> Option<u64> {
    id.checked_add(1)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out as int == if elapsed <= i64::MAX as u128 { elapsed as int } else { i64::MAX as int },
))]
pub(super) fn timer_ms(elapsed: u128) -> i64 {
    if elapsed <= i64::MAX as u128 { elapsed as i64 } else { i64::MAX }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    step ==> out == interval,
    !step ==> out == cumulative,
))]
pub(super) fn timer_reader<T>(step: bool, interval: T, cumulative: T) -> T {
    if step { interval } else { cumulative }
}
