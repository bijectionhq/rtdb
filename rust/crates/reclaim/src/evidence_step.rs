//! What projected evidence says: the coordinate of a root, what holds a lineage, and what a drop left uncertified.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Generation-range certification coverage projected for reclamation and disposal (Pass D law 5).
///
/// Any uncertified generation range projects to [`Coverage::Unknown`], which is always kept.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Coverage {
    Known,
    Unknown,
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn certified(known: bool) -> Coverage { if known { Coverage::Known } else { Coverage::Unknown } }

/// The coordinate that a root was published at, or that of its own body.
pub open spec fn through(published: Option<u64>, listed: u64) -> u64 {
    match published { Some(at) => at, None => listed }
}

pub open spec fn coordinate(at: u64, digest: Option<[u8; 32]>) -> Option<(u64, [u8; 32])> {
    match digest { Some(digest) => Some((at, digest)), None => None }
}

pub open spec fn before(owned: bool, through: u64, at: u64) -> bool { owned && through < at }

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == through(published, listed)))]
pub(super) fn published_at(published: Option<u64>, listed: u64) -> u64 {
    match published {
        Some(at) => at,
        None => listed,
    }
}

/// A root whose body told no digest has no coordinate.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == coordinate(at, digest)))]
pub(super) fn root_coordinate(at: u64, digest: Option<[u8; 32]>) -> Option<(u64, [u8; 32])> {
    match digest {
        Some(digest) => Some((at, digest)),
        None => None,
    }
}

/// Whether a live root of the database ends before `at`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> before(owned, through, at)))]
pub(super) fn ends_before(owned: bool, through: u64, at: u64) -> bool {
    owned && through < at
}

/// Whether any higher epoch exists determines whether the sealed epoch itself fits below the fence.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    epoch < u64::MAX ==> out as int == epoch + 1,
    epoch == u64::MAX ==> out == u64::MAX,
))]
pub(super) fn parked_below(epoch: u64) -> u64 {
    epoch.saturating_add(1)
}

/// Whether anything beside the database still needs its lineage.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (live_children || open_edges || pending_edit || owes_beside_loss),
))]
pub(super) fn holds_lineage(live_children: bool, open_edges: bool, pending_edit: bool, owes_beside_loss: bool) -> bool {
    live_children || open_edges || pending_edit || owes_beside_loss
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == certified(known)))]
pub(super) fn coverage_of(known: bool) -> Coverage {
    if known { Coverage::Known } else { Coverage::Unknown }
}

/// The recorded end of an incident excuses what the drop still stores.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures recorded ==> out is Known, !recorded ==> out == stored,
))]
pub(super) fn excused(stored: Coverage, recorded: bool) -> Coverage {
    if recorded { Coverage::Known } else { stored }
}
