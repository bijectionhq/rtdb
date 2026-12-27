//! Which roots a head keeps where it reserved the position of a deadline append.
//!
//! The reserved roots hold only if the reserved group was committed at that position. A log that ends below the position
//! never took the group.
//!
//! `verification/verus/pending_deadline_roots` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
pub enum Roots {
    /// The roots that the head already names.
    Current,
    /// The roots that the append reserved.
    Reserved,
}

/// Whether a log that ends at `through` ends below the reserved position. An open log has no end yet.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (through matches Some(end) && end < at),
))]
pub fn ends_below(at: u64, through: Option<u64>) -> bool {
    match through {
        Some(end) => end < at,
        None => false,
    }
}

/// The roots after a read of the group that was committed at the reserved position. `group_end` is the last position of
/// that group.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Reserved <==> group_end == at && same_commitment,
))]
pub fn after_read(at: u64, group_end: u64, same_commitment: bool) -> Roots {
    if group_end == at && same_commitment { Roots::Reserved } else { Roots::Current }
}

/// The roots after a declared loss, from its durable point alone. `None` if the head is not the hot segment that holds
/// the reserved position. No durable point covers nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == Some(Roots::Current) <==> (durable matches Some(end) ==> end < at),
        out == Some(Roots::Reserved) <==>
            (durable matches Some(end) && at <= end) && (hot_base matches Some(base) && base <= at),
))]
pub fn after_loss(at: u64, durable: Option<u64>, hot_base: Option<u64>) -> Option<Roots> {
    match durable {
        Some(end) if end >= at => match hot_base {
            Some(base) if base <= at => Some(Roots::Reserved),
            _ => None,
        },
        _ => Some(Roots::Current),
    }
}

/// Which roots a head can still name, as a collector asks that deletes what nothing names.
pub enum Nameable {
    /// The log ended.
    Nothing,
    Current,
    /// The reserved group may be committed or not, so both keep their pages.
    CurrentAndReserved,
    /// An append is under way whose roots the head doesn't hold.
    NotNow,
}

/// `reserved` says that the head holds the roots of an append, and `under_way` that one is under way.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Nothing <==> ended,
        out is CurrentAndReserved <==> !ended && reserved,
        out is Current <==> !ended && !reserved && !under_way,
))]
pub fn nameable(ended: bool, reserved: bool, under_way: bool) -> Nameable {
    if ended {
        Nameable::Nothing
    } else if reserved {
        Nameable::CurrentAndReserved
    } else if under_way {
        Nameable::NotNow
    } else {
        Nameable::Current
    }
}

/// How the deadline roots of a head stand.
pub enum Stands {
    /// The log goes on, or can.
    Open,
    /// The log ended at this position, and its roots stay as they were there.
    Frozen(u64),
    /// The history was declared lost, and the roots with it.
    Gone,
}

/// `end` is the position where an ended log ends, and whether it ended in a declared loss.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Open <==> end is None,
        forall|at: u64| out == Stands::Frozen(at) <==> end == Some((at, false)),
))]
pub fn stands(end: Option<(u64, bool)>) -> Stands {
    match end {
        None => Stands::Open,
        Some((at, lost)) => if lost { Stands::Gone } else { Stands::Frozen(at) },
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (if count == 1 { record } else { root }),
))]
pub(super) fn reserved_commitment<T>(count: usize, record: T, root: T) -> T {
    if count == 1 { record } else { root }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> match end { Some(limit) => last <= limit, None => true },
))]
pub(super) fn within_end(last: u64, end: Option<u64>) -> bool {
    match end { Some(limit) => last <= limit, None => true }
}
