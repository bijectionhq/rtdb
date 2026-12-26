//! Which forms of the staging root, of a release and of a leased edit stand.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a snapshot says of the staging root.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Restored {
    /// It has no section, so the root is empty.
    Absent,
    /// It records an empty root, which is never written.
    Refused,
    Held,
}

/// What the directory, its charge and its custody make of a staging root.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Shape { Closed, Open, Refused }

/// Why a publication was released, as its receipt names it.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Cause { Abandoned, Erased, Restored, Lapsed }

/// Why a publication was released, with the cut that a restore went back to.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Ending { Abandoned, Erased, Restored(u64), Lapsed }

#[cfg(verus_keep_ghost)]
verus! {

/// A receipt has the cut of a restore exactly where it names one, and the cut lies before the release.
pub(super) open spec fn stands(cause: Cause, cap: Option<u64>, position: u64) -> bool {
    match cap {
        Some(cap) => cause is Restored && cap < position,
        None => !(cause is Restored),
    }
}

pub(super) open spec fn cause_of(ending: Ending) -> Cause {
    match ending {
        Ending::Abandoned => Cause::Abandoned,
        Ending::Erased => Cause::Erased,
        Ending::Restored(_) => Cause::Restored,
        Ending::Lapsed => Cause::Lapsed,
    }
}

}

/// What the snapshot says. `empty` tells of the root that it records, where it records one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Absent <==> empty is None,
    out is Refused <==> empty == Some(true),
))]
pub(super) fn restored(empty: Option<bool>) -> Restored {
    match empty {
        None => Restored::Absent,
        Some(empty) => if empty { Restored::Refused } else { Restored::Held },
    }
}

/// A directory has a charge above zero, and without a directory nothing is charged and no unit is in custody.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Open <==> directory && charged > 0,
    out is Closed <==> !directory && charged == 0 && !custody,
))]
pub(super) fn shape(directory: bool, charged: u64, custody: bool) -> Shape {
    if directory {
        if charged > 0 { Shape::Open } else { Shape::Refused }
    } else if charged == 0 && !custody {
        Shape::Closed
    } else {
        Shape::Refused
    }
}

/// The bytes that a root charges. A root without a directory charges none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    open matches Some(bytes) ==> out == bytes,
    open is None ==> out == 0,
))]
pub(super) fn charged(open: Option<u64>) -> u64 {
    match open {
        Some(bytes) => bytes,
        None => 0,
    }
}

/// Whether the two lists of guards are a prefix that was checked: they name some guard, each climbs, and no guard is in
/// both.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> (present == 0 && absent == 0) || !present_climbs || !absent_climbs || shared,
))]
pub(super) fn guards_stand(present: usize, absent: usize, present_climbs: bool, absent_climbs: bool, shared: bool) -> bool {
    (present > 0 || absent > 0) && present_climbs && absent_climbs && !shared
}

/// The position of a release. No commit has the position zero.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> (position is Some && position != Some(0u64)),
    out matches Some(at) ==> at > 0 && position == Some(at),
))]
pub(super) fn placed(position: Option<u64>) -> Option<u64> {
    match position {
        Some(at) => if at > 0 { Some(at) } else { None },
        None => None,
    }
}

/// How the publication ended, or `None` where the receipt does not stand.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> stands(cause, cap, position),
    out matches Some(ending) ==> cause_of(ending) == cause,
    out matches Some(Ending::Restored(at)) ==> cap == Some(at) && at < position,
))]
pub(super) fn ending(cause: Cause, cap: Option<u64>, position: u64) -> Option<Ending> {
    match (cause, cap) {
        (Cause::Abandoned, None) => Some(Ending::Abandoned),
        (Cause::Erased, None) => Some(Ending::Erased),
        (Cause::Lapsed, None) => Some(Ending::Lapsed),
        (Cause::Restored, Some(at)) => if at < position { Some(Ending::Restored(at)) } else { None },
        _ => None,
    }
}

/// The cause and the cut that the receipt of an ending records.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.0 == cause_of(ending),
    out.1 is Some <==> ending is Restored,
    ending matches Ending::Restored(at) ==> out.1 == Some(at),
))]
pub(super) fn recorded(ending: Ending) -> (Cause, Option<u64>) {
    match ending {
        Ending::Abandoned => (Cause::Abandoned, None),
        Ending::Erased => (Cause::Erased, None),
        Ending::Restored(at) => (Cause::Restored, Some(at)),
        Ending::Lapsed => (Cause::Lapsed, None),
    }
}

/// Whether a Stage may be decided at `at`. The leases of its parts end at the cutoff, which is itself too late.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    cutoff is None ==> out,
    cutoff matches Some(end) ==> out == (at < end),
))]
pub(super) fn before_cutoff(at: i64, cutoff: Option<i64>) -> bool {
    match cutoff {
        Some(end) => at < end,
        None => true,
    }
}

/// Whether an edit takes releases out of the ledger and does nothing else.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> timed || !same_directory || !had_ledger || same_ledger,
))]
pub(super) fn only_expires(timed: bool, same_directory: bool, had_ledger: bool, same_ledger: bool) -> bool {
    !timed && same_directory && had_ledger && !same_ledger
}
