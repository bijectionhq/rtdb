//! What a pass owes, what a walk has met, and when a disposal runs again.
//!
//! `verification/verus/w18_c03_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// When a disposal runs again that keeps an object `condemned` until a time. It never waits past its `next` pass.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <= next,
        condemned matches Some(at) ==> out <= at && (out == at || out == next),
        condemned is None ==> out == next,
))]
pub(super) fn runs_again(condemned: Option<i64>, next: i64) -> i64 {
    match condemned {
        Some(at) => if at < next { at } else { next },
        None => next,
    }
}

/// What an audit notes of `count` entries. It names no database that has none.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> count == 0,
        out matches Some(noted) ==> noted == count,
))]
pub(super) fn audited(count: usize) -> Option<usize> {
    if count == 0 { None } else { Some(count) }
}

/// Whether a writer still appends to the segment that keeps `pack`. A log that is not hot has no such segment.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> appended == Some(pack)))]
pub(super) fn is_appended(appended: Option<u128>, pack: u128) -> bool {
    match appended {
        Some(segment) => segment == pack,
        None => false,
    }
}

/// Whether a pass has nothing to settle: no record, and no published root that took over from a claim.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> records > 0 || published > 0))]
pub(super) fn settles_nothing(records: usize, published: usize) -> bool {
    records == 0 && published == 0
}

/// Whether a pass deleted something, so that it may stop and still get on.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> deleted == 0))]
pub(super) fn has_begun(deleted: usize) -> bool {
    deleted > 0
}

/// Whether a log has a floor that an archived opening can vouch for. Position zero lies before the first commit.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> position == 0))]
pub(super) fn is_floored(position: u64) -> bool {
    position != 0
}

/// Whether a name with a second part lies under an allocation: its first part names the published objects, and a third
/// `follows`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> !published || !follows))]
pub(super) fn is_allocated(published: bool, follows: bool) -> bool {
    published && follows
}

/// Whether a walk has `found` its object, once it met one that is the object or is not. It never forgets it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures found ==> out, met ==> out, out ==> found || met))]
pub(super) fn finds(found: bool, met: bool) -> bool {
    found || met
}

/// Whether a page that did not open leaves a gap in what a walk names. Every other error refuses the walk.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> !damaged && !went))]
pub(super) fn leaves_gap(damaged: bool, went: bool) -> bool {
    damaged || went
}

/// Whether nothing that a pass retired is still `pending`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> pending == 0))]
pub(super) fn is_settled(pending: usize) -> bool {
    pending == 0
}
