//! Logical answer charges before they enter the sticky page ledger.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

use super::AnswerCharge;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn bounded(bytes: int) -> Option<u64> {
    if bytes <= usize::MAX { Some(bytes as u64) } else { None }
}

pub open spec fn section_cost(resume: bool) -> int { if resume { 256 } else { 0 } }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if resume { Some(section_cost(resume) as u64) } else { None },
))]
pub(super) fn section_bytes(resume: bool) -> Option<u64> {
    if resume { Some(256) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl AnswerCharge {
    #[cfg_attr(verus_keep_ghost, verus_spec(ensures
        final(self).ceiling() == old(self).ceiling(),
        final(self).admitted() == (old(self).admitted() && old(self).accepts(Some(256u64))),
        final(self).used() == old(self).used() + (if old(self).ceiling() is Some && old(self).accepts(Some(256u64)) {
            256int
        } else { 0int }),
    ))]
    pub fn section(&mut self) { self.hold(section_bytes(true)); }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == Some(bytes as u64),
))]
pub(super) fn held_bytes(bytes: usize) -> Option<u64> {
    Some(bytes as u64)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match value { Some(bytes) => bytes, None => 0usize },
))]
pub(super) fn measure_heap(value: Option<usize>) -> usize {
    match value {
        Some(heap) => heap,
        None => 0,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == bounded(inline + heap),
))]
pub(super) fn measure_bytes(inline: usize, heap: usize) -> Option<u64> {
    if inline > usize::MAX - heap { None } else { held_bytes(inline + heap) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == bounded(count * 16),
))]
pub(super) fn sum_bytes(count: usize) -> Option<u64> {
    if count > usize::MAX / 16 { None } else { held_bytes(count * 16) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == Some(8u64),
))]
pub(super) fn count_bytes() -> Option<u64> {
    Some(8)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if fits { None } else { Some(limit) },
))]
pub(super) fn refused(limit: u64, fits: bool) -> Option<u64> {
    if fits { None } else { Some(limit) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.0 == Some(8u64),
    out.1 == match sums { None => None, Some(n) => Some(bounded(n * 16)) },
))]
pub(super) fn count_charges(sums: Option<usize>) -> (Option<u64>, Option<Option<u64>>) {
    (count_bytes(), match sums { Some(n) => Some(sum_bytes(n)), None => None })
}
