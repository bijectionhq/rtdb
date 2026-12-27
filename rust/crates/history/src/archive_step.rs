//! Which epochs an archive index admits, and which of its points a restore target reaches.
//!
//! `verification/verus/w31_c03_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// `target` includes `point`: neither the sequence nor the time of the point lies after it.
pub open spec fn reached(point: u64, target: u64) -> bool { point <= target }

/// An entry goes on from the one before it: a later sequence, and times that never go back.
pub open spec fn going_on(prior: (u64, u64), seq: u64, first: u64, last: u64) -> bool {
    prior.0 < seq && prior.1 <= first <= last
}

/// The base of an epoch stands at one instant, and is its own cut unless it repeats that of an epoch before it.
pub open spec fn rooted(one_instant: bool, linked: bool, own_cut: bool) -> bool {
    one_instant && (linked || own_cut)
}

}

/// Whether a restore to `target` includes `point`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> reached(point, target)))]
pub(super) fn reaches(point: u64, target: u64) -> bool {
    point <= target
}

/// Whether `target` lies after `end`, so that nothing up to `end` shows what stood there.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> end < target,
    out ==> reached(end, target),
))]
pub(super) fn lies_past(target: u64, end: u64) -> bool {
    target > end
}

/// Whether an entry with the sequence `seq` and the times from `first` to `last` goes on from `prior`, a sequence and a time.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> going_on(prior, seq, first, last)))]
pub(super) fn follows(prior: (u64, u64), seq: u64, first: u64, last: u64) -> bool {
    seq > prior.0 && first >= prior.1 && first <= last
}

/// Whether the base of an epoch can stand.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> rooted(one_instant, linked, own_cut)))]
pub(super) fn is_rooted(one_instant: bool, linked: bool, own_cut: bool) -> bool {
    one_instant && (linked || own_cut)
}

/// Whether an epoch continues the one before it. That one has a segment, and its tip is what the epoch names and repeats.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> extended && names_tip && repeats_point))]
pub(super) fn continues(extended: bool, names_tip: bool, repeats_point: bool) -> bool {
    extended && names_tip && repeats_point
}

/// Whether an index can hold an epoch. `continued` is `None` for the first one, whose predecessor may be retired.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> rooted && continued != Some(false)))]
pub(super) fn is_admitted(rooted: bool, continued: Option<bool>) -> bool {
    match continued {
        Some(continued) => rooted && continued,
        None => rooted,
    }
}

/// Whether a pin at `pinned` needs an epoch that starts before `base`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !reached(base, pinned)))]
pub(super) fn is_pinned(pinned: u64, base: u64) -> bool {
    pinned < base
}

/// The place of the last of `count` leading items, or `None` where the target reaches none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> count == 0,
    out matches Some(at) ==> at + 1 == count,
))]
pub(super) fn last_of(count: usize) -> Option<usize> {
    if count == 0 { None } else { Some(count - 1) }
}
