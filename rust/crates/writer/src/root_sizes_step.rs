//! Per-open identifiers and the peak of the latest root sizes on the node.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn advanced(next: u64) -> u64 {
    if next < u64::MAX { (next + 1) as u64 } else { 0 }
}

pub open spec fn peak(held: usize, sample: usize) -> usize {
    if sample > held { sample } else { held }
}

pub open spec fn bytes(reading: Option<usize>) -> usize {
    match reading { Some(value) => value, None => 0 }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires next < u64::MAX,
    ensures out == next + 1,
))]
pub(crate) fn next_open(next: u64) -> u64 {
    next + 1
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == advanced(next),
))]
pub(crate) fn advance(next: u64) -> u64 {
    if next < u64::MAX { next_open(next) } else { 0 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (next, advanced(next)),
))]
pub(crate) fn reserve(next: u64) -> (u64, u64) {
    (next, advance(next))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> held < sample,
))]
pub(crate) fn raises(held: usize, sample: usize) -> bool {
    sample > held
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == peak(held, sample),
))]
pub(crate) fn larger(held: usize, sample: usize) -> usize {
    if raises(held, sample) { sample } else { held }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == Some(peak(bytes(held), sample)),
))]
pub(crate) fn observe(held: Option<usize>, sample: usize) -> Option<usize> {
    match held {
        Some(value) => Some(larger(value, sample)),
        None => Some(sample),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> held == Some(usize::MAX),
))]
pub(crate) fn complete(held: Option<usize>) -> bool {
    match held {
        Some(value) => value == usize::MAX,
        None => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == bytes(held),
))]
pub(crate) fn gauge(held: Option<usize>) -> usize {
    match held {
        Some(value) => value,
        None => 0,
    }
}
