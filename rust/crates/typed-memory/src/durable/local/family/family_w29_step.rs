//! How a family publication follows the one before it.
//!
//! `verification/verus/w29_c17_steps` mounts this file, and its crate verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// How a pair of fork admissions compares: the same preparation, an earlier one without an attachment, the same attachment.
pub open spec fn readmitted(pair: (bool, bool, bool)) -> bool { pair.0 && (pair.1 || pair.2) }

/// The newest erase that still waits. None is older than every one.
pub open spec fn newer(prior: Option<u64>, next: Option<u64>) -> bool {
    next is Some && (prior is None || prior->0 < next->0)
}

}

/// Whether a publication is of the epoch of the one before it, or of a later one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> before <= epoch,
))]
pub(super) fn intake_advances(before: u64, epoch: u64) -> bool {
    epoch >= before
}

/// Whether a retirement asks for a new image. Only one that is new and had a payload leaves bytes behind.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (payload && !known),
))]
pub(super) fn retirement_replaces(payload: bool, known: bool) -> bool {
    !known && payload
}

/// Whether a member keeps its route, or goes from a reservation to an attachment.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (same || (reserved && attached)),
))]
pub(super) fn route_follows(same: bool, reserved: bool, attached: bool) -> bool {
    if same { true } else { reserved && attached }
}

/// Whether a member keeps its fork admission. `pair` compares the two where both are there.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> match pair { Some(kept) => readmitted(kept), None => !prior && !next },
))]
pub(super) fn admission_follows(prior: bool, next: bool, pair: Option<(bool, bool, bool)>) -> bool {
    match pair {
        Some((same_preparation, unattached, same_attachment)) => same_preparation && (unattached || same_attachment),
        None => !prior && !next,
    }
}

/// Whether a member waits for a newer erase than before, which discards the old contents.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> newer(prior, next),
))]
pub(super) fn erase_is_newer(prior: Option<u64>, next: Option<u64>) -> bool {
    match (prior, next) {
        (_, None) => false,
        (None, Some(_)) => true,
        (Some(held), Some(found)) => held < found,
    }
}

/// Whether the record of a retired member still names its lineage, its birth and its fork key.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (same_root && same_birth && same_key),
))]
pub(super) fn retirement_matches(same_root: bool, same_birth: bool, same_key: bool) -> bool {
    same_key && same_birth && same_root
}

/// Whether a member that the last publication did not hold was born after it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> epoch < birth,
))]
pub(super) fn birth_is_new(birth: u64, epoch: u64) -> bool {
    birth > epoch
}

/// Whether one bounded turn may retire another reservation.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> retired < limit,
))]
pub(super) fn expiry_has_room(retired: usize, limit: usize) -> bool {
    limit > retired
}
