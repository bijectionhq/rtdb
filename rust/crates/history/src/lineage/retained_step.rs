//! Physical bounds on authenticated restore records and signed floors.
//! Versions and log positions are compared only within their own coordinates.
#![allow(unexpected_cfgs)]
#![cfg_attr(any(not(verus_keep_ghost), feature = "verus"), forbid(unsafe_code))]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn tip_agrees_spec(
    marker: u64, recorded: u64, same_time: bool, digest_named: bool, same_digest: bool,
) -> bool {
    marker == recorded ==> same_time && (digest_named ==> same_digest)
}

pub(super) open spec fn versions_follow_birth_spec(marker: u64, previous: Option<u64>, birth: u64) -> bool {
    &&& birth < marker
    &&& match previous {
        Some(previous) => birth < previous,
        None => true,
    }
}

pub(super) open spec fn floor_expired_spec(targets: usize, cap: Option<u64>, own: u64) -> bool {
    targets == 0 && match cap {
        Some(cap) => cap < own,
        None => false,
    }
}

pub(super) open spec fn covering_floor_spec(expired: bool, own: u64, floor: u64) -> u64 {
    if expired { own } else { floor }
}

} // verus!

/// Whether the latest marker lies within the observed log. One beyond the
/// recorded cut must belong to the segment that is awake.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (marker <= recorded || in_awake_segment),
    marker > recorded && !in_awake_segment ==> !out,
))]
pub(super) fn marker_observed(marker: u64, recorded: u64, in_awake_segment: bool) -> bool {
    marker <= recorded || in_awake_segment
}

/// Whether the head's cut tells the same time and digest as a marker that stands exactly at it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == tip_agrees_spec(marker, recorded, same_time, digest_named, same_digest),
    marker == recorded && !same_time ==> !out,
))]
pub(super) fn tip_agrees(marker: u64, recorded: u64, same_time: bool, digest_named: bool, same_digest: bool) -> bool {
    marker != recorded || (same_time && (!digest_named || same_digest))
}

/// Whether an older Restore is still restorable: its version is not below the observed floor.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (floor <= marker_version),
))]
pub(super) fn above_floor(marker_version: u64, floor: u64) -> bool {
    marker_version >= floor
}

/// Whether a marker is on the log of the database's birth, and after it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (same_cell && same_feed && birth_position < position),
    position <= birth_position ==> !out,
))]
pub(super) fn binds_birth(same_cell: bool, same_feed: bool, position: u64, birth_position: u64) -> bool {
    same_cell && same_feed && position > birth_position
}

/// Whether the versions of a marker and of the Restore before it follow the birth.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == versions_follow_birth_spec(marker, previous, birth),
    marker <= birth ==> !out,
))]
pub(super) fn versions_follow_birth(marker: u64, previous: Option<u64>, birth: u64) -> bool {
    let previous_follows = match previous {
        Some(previous) => previous > birth,
        None => true,
    };
    marker > birth && previous_follows
}

/// Whether the floor that ends a chain keeps the head's floor: it is above it, or the same cut.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (sampled < position || (sampled == position && same_cut)),
    position < sampled && !same_cut ==> !out,
))]
pub(super) fn keeps_floor(position: u64, sampled: u64, same_cut: bool) -> bool {
    position > sampled || (position == sampled && same_cut)
}

/// Whether an incarnation has no restore point left: it is retired below the database's own
/// floor, and no linked child could promote a cut from it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == floor_expired_spec(targets, cap, own),
    cap is None ==> !out,
))]
pub(super) fn floor_expired(targets: usize, cap: Option<u64>, own: u64) -> bool {
    match cap {
        Some(cap) => targets == 0 && cap < own,
        None => false,
    }
}

/// The floor that covers an incarnation: the database's own once the incarnation has expired.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == covering_floor_spec(expired, own, floor),
))]
pub(super) fn covering_floor(expired: bool, own: u64, floor: u64) -> u64 {
    if expired { own } else { floor }
}
