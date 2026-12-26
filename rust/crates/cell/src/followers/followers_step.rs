//! Which followed databases a process keeps, which head a reader may serve from, and which push feeds stay.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What becomes of a slot whose open succeeded.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Opened {
    /// The database was forgotten, or opened anew, since this open began.
    Superseded,
    /// The replica ended before it could be kept.
    Ended,
    Kept,
}

/// What a head says to a reader of its database.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Stands {
    Live,
    /// The database was split, and its successors serve it.
    Split,
    Gone,
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn within(asked: usize, most: usize) -> usize {
    if asked < 1 { 1 } else if asked > most { most } else { asked }
}

/// A replica is there and has not ended.
pub open spec fn followed(ended: Option<bool>) -> bool { ended == Some(false) }

pub open spec fn opened(current: bool, ended: bool) -> Opened {
    if !current { Opened::Superseded } else if ended { Opened::Ended } else { Opened::Kept }
}

pub open spec fn standing(ended: bool, split: bool) -> Stands {
    if !ended { Stands::Live } else if split { Stands::Split } else { Stands::Gone }
}

}

/// How many replicas are kept, and how many opens run at once: at least one, and no more than the permits there can be.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires most >= 1,
    ensures out == within(asked, most), 1 <= out <= most,
))]
pub(super) fn seats(asked: usize, most: usize) -> usize {
    if asked < 1 {
        1
    } else if asked > most {
        most
    } else {
        asked
    }
}

/// Whether a slot holds a replica that still follows. `ended` is `None` while the slot is empty.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> followed(ended)))]
pub(super) fn follows(ended: Option<bool>) -> bool {
    match ended {
        Some(ended) => !ended,
        None => false,
    }
}

/// The replicas counted so far, with one more where it is live.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        !live ==> out == count,
        live && count < usize::MAX ==> out == count + 1,
        out >= count,
))]
pub(super) fn counted(count: usize, live: bool) -> usize {
    if live && count < usize::MAX { count + 1 } else { count }
}

/// Whether somebody still waits on a slot, or still listens to a feed.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> holders >= 1))]
pub(super) fn has_holders(holders: usize) -> bool {
    holders > 0
}

/// Whether the entry of a database is the one that the caller means. `same` is `None` where there is no entry.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> same == Some(true)))]
pub(super) fn holds_slot(same: Option<bool>) -> bool {
    match same {
        Some(same) => same,
        None => false,
    }
}

/// What becomes of an opened slot. `current` says that the database still waits for this very slot.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == opened(current, ended)))]
pub(super) fn settle(current: bool, ended: bool) -> Opened {
    if !current {
        Opened::Superseded
    } else if ended {
        Opened::Ended
    } else {
        Opened::Kept
    }
}

/// Whether a caller may read in this pool. A caller that names no pool may.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (named matches Some(same) ==> same)))]
pub(super) fn pool_admitted(named: Option<bool>) -> bool {
    match named {
        Some(same) => same,
        None => true,
    }
}

/// What a head says. `split` counts only for a head that ended.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == standing(ended, split)))]
pub(super) fn stands(ended: bool, split: bool) -> Stands {
    if !ended {
        Stands::Live
    } else if split {
        Stands::Split
    } else {
        Stands::Gone
    }
}

/// The notifications that a feed holds: never none, since a channel needs a place.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out >= 1, asked >= 1 ==> out == asked, asked == 0 ==> out == 1,
))]
pub(super) fn feed_capacity(asked: usize) -> usize {
    if asked == 0 { 1 } else { asked }
}

/// The feeds that a pruning took out.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires after <= before,
    ensures out + after == before,
))]
pub(super) fn pruned(before: usize, after: usize) -> usize {
    before - after
}

/// Whether a replica applies nothing more, because its log ended or because it met a fault.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> (!ended && !faulted)))]
pub(super) fn replica_ended(ended: bool, faulted: bool) -> bool {
    ended || faulted
}
