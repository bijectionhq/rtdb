//! Which reader answers for a head, when a parked cut may resume, and what settles the time of a restore.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Which reader answers for a head.
#[derive(Clone, Copy)]
pub enum Source {
    /// The log of an open database, past the opening that its head names.
    Writer,
    /// The end of a dropped database.
    Ended,
    /// The root that the head records.
    Parked,
}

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

/// Which reader answers for a head.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Writer <==> hot, out is Ended <==> !hot && ended,
))]
pub(super) fn source(hot: bool, ended: bool) -> Source {
    if hot {
        Source::Writer
    } else if ended {
        Source::Ended
    } else {
        Source::Parked
    }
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

/// Whether a standing still admits the restore: at the revision that admitted it, and with no loss reserved since.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (revision == expected && !loss_reserved),
))]
pub(super) fn admits_restore(revision: u64, expected: u64, loss_reserved: bool) -> bool {
    revision == expected && !loss_reserved
}
