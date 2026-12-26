//! Sampling, saturation and report decisions for physical removal.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn complete(bytes: u64, threshold: u64, elapsed: bool, timed_out: bool) -> bool {
    timed_out || (elapsed && bytes >= threshold)
}

pub(crate) open spec fn retained(rate: Option<u64>, stalled: bool, empty: bool) -> (Option<u64>, bool) {
    if empty && stalled { (None, false) } else { (rate, stalled) }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!empty || known),
))]
pub(crate) fn track(empty: bool, known: bool) -> bool {
    !empty || known
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if owed { seen } else { None },
))]
pub(crate) fn timed_since<T>(seen: Option<T>, owed: bool) -> Option<T> {
    if owed { seen } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if still_owed { 0u64 } else { bytes },
))]
pub(crate) fn removed_bytes(bytes: u64, still_owed: bool) -> u64 {
    if still_owed { 0 } else { bytes }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if removed + more > u64::MAX { u64::MAX as int } else { removed + more },
))]
pub(crate) fn accumulate(removed: u64, more: u64) -> u64 {
    if more > u64::MAX - removed { u64::MAX } else { removed + more }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> complete(bytes, threshold, elapsed, timed_out),
))]
pub(crate) fn sample(bytes: u64, threshold: u64, elapsed: bool, timed_out: bool) -> bool {
    (bytes >= threshold && elapsed) || timed_out
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if elapsed == 0 { 1int } else if elapsed > u64::MAX { u64::MAX as int } else { elapsed as int },
))]
pub(crate) fn sample_micros(elapsed: u128) -> u64 {
    if elapsed == 0 { 1 } else if elapsed > u64::MAX as u128 { u64::MAX } else { elapsed as u64 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> bytes < threshold,
))]
pub(crate) fn stalled(bytes: u64, threshold: u64) -> bool {
    bytes < threshold
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == retained(rate, stalled, empty),
))]
pub(crate) fn keep_rate(rate: Option<u64>, stalled: bool, empty: bool) -> (Option<u64>, bool) {
    if stalled && empty { (None, false) } else { (rate, stalled) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> previous != Some((true, true)),
))]
pub(crate) fn report(previous: Option<(bool, bool)>) -> bool {
    match previous {
        Some((same, early)) => !same || !early,
        None => true,
    }
}
