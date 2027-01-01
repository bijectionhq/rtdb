//! When a parked cut may resume, and what settles the time of a restore.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What can settle an asked time that the history does not settle yet.
#[derive(Clone, Copy)]
pub enum Settling {
    /// The idle writer of an open database marks the time.
    Mark,
    /// A parked head gets the fence that its next writer reads.
    Fence,
    /// Nothing now. The caller asks again.
    Wait,
}

/// What stands of an asked time after one attempt to settle it.
#[derive(Clone, Copy)]
pub enum TimeStand {
    /// No later commit can be timed up to it.
    Settled,
    /// The log has a new mark, so the head is read again.
    Marked,
    /// A commit can still be timed up to it.
    Open,
}

#[cfg(verus_keep_ghost)]
verus! {
/// A resume rests on the very head that the suspension parked.
pub open spec fn stands_parked(version: u64, expected: u64, cold: bool) -> bool { version == expected && cold }
}

/// Whether the head is still the parked one that the suspension left.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == stands_parked(version, expected, cold),
))]
pub(super) fn is_still_parked(version: u64, expected: u64, cold: bool) -> bool {
    version == expected && cold
}

/// Whether the cut of the suspension is the cut of this head. Only an erase moves a parked head past its fence.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (position == fence),
))]
pub(super) fn keeps_fence(position: u64, fence: u64) -> bool {
    position == fence
}

/// Whether a cut lacks the seal that a resume needs. A database without a record has nothing to seal.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (position != 0 && !sealed),
))]
pub(super) fn lacks_seal(position: u64, sealed: bool) -> bool {
    position != 0 && !sealed
}

/// Whether a head moved since it was observed. A head that is gone moved too.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (current != Some(observed)),
))]
pub(super) fn has_moved(current: Option<u64>, observed: u64) -> bool {
    match current {
        Some(version) => version != observed,
        None => true,
    }
}

/// What can settle an asked time. An open database is marked once, so a writer that does not hold still ends the attempt.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Fence <==> !hot, out is Mark <==> hot && !marked,
))]
pub(super) fn settling(hot: bool, marked: bool) -> Settling {
    if !hot {
        Settling::Fence
    } else if marked {
        Settling::Wait
    } else {
        Settling::Mark
    }
}

/// What stands of the time after the writer was asked for a mark.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Marked <==> written, out is Open <==> !written,
))]
pub(super) fn after_mark(written: bool) -> TimeStand {
    if written { TimeStand::Marked } else { TimeStand::Open }
}

/// What stands of the time behind a stored fence.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Settled <==> settled, out is Open <==> !settled,
))]
pub(super) fn after_fence(settled: bool) -> TimeStand {
    if settled { TimeStand::Settled } else { TimeStand::Open }
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Recheck { Commit, LaterCommit, Moved }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Commit <==> covered,
    out is LaterCommit <==> !covered && same_scope,
    out is Moved <==> !covered && !same_scope,
))]
pub(super) fn recheck(covered: bool, same_scope: bool) -> Recheck {
    if covered { return Recheck::Commit; }
    if same_scope { Recheck::LaterCommit } else { Recheck::Moved }
}

/// Whether this node may give up a refused restore. `ours` says of the seat that it holds, if any, that the standing names it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (ours == Some(true) || parked),
))]
pub(super) fn may_give_up(ours: Option<bool>, parked: bool) -> bool {
    match ours {
        Some(ours) => ours || parked,
        None => parked,
    }
}
