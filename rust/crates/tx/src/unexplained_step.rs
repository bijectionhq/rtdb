//! Replay admission, per-record kind membership and saturating incident totals.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, Ord, PartialEq, PartialOrd))]
pub(crate) enum Kind { Put, Erase, Drop, Remove }

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Admission { Duplicate, Insert, Replace }

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) struct Kinds {
    pub put: bool,
    pub erase: bool,
    pub drop: bool,
    pub remove: bool,
}

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) struct Counts {
    pub put: u64,
    pub erase: u64,
    pub drop: u64,
    pub remove: u64,
}

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn counted(total: u64, present: bool) -> int {
    if present && total < u64::MAX { total + 1 } else { total as int }
}

pub(crate) open spec fn recorded(seen: bool, len: usize, limit: usize) -> Admission {
    if seen { Admission::Duplicate } else if len < limit { Admission::Insert } else { Admission::Replace }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> len >= limit,
))]
pub(crate) fn at_capacity(len: usize, limit: usize) -> bool {
    len >= limit
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == recorded(seen, len, limit),
))]
pub(crate) fn admission(seen: bool, len: usize, limit: usize) -> Admission {
    if seen { return Admission::Duplicate; }
    if at_capacity(len, limit) { Admission::Replace } else { Admission::Insert }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out.put && !out.erase && !out.drop && !out.remove,
))]
pub(crate) fn empty() -> Kinds {
    Kinds { put: false, erase: false, drop: false, remove: false }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.put == (kinds.put || kind is Put),
        out.erase == (kinds.erase || kind is Erase),
        out.drop == (kinds.drop || kind is Drop),
        out.remove == (kinds.remove || kind is Remove),
))]
pub(crate) fn include(kinds: Kinds, kind: Kind) -> Kinds {
    let mut next = kinds;
    match kind {
        Kind::Put => next.put = true,
        Kind::Erase => next.erase = true,
        Kind::Drop => next.drop = true,
        Kind::Remove => next.remove = true,
    }
    next
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> (!kinds.put && !kinds.erase && !kinds.drop && !kinds.remove),
))]
pub(crate) fn reportable(kinds: Kinds) -> bool {
    kinds.put || kinds.erase || kinds.drop || kinds.remove
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == counted(total, true),
))]
pub(crate) fn increment(total: u64) -> u64 {
    if total == u64::MAX { total } else { total + 1 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == counted(total, present),
))]
pub(crate) fn charge(total: u64, present: bool) -> u64 {
    if present { increment(total) } else { total }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.put == counted(old_counts.put, kinds.put),
        out.erase == counted(old_counts.erase, kinds.erase),
        out.drop == counted(old_counts.drop, kinds.drop),
        out.remove == counted(old_counts.remove, kinds.remove),
))]
pub(crate) fn tally(old_counts: Counts, kinds: Kinds) -> Counts {
    Counts {
        put: charge(old_counts.put, kinds.put),
        erase: charge(old_counts.erase, kinds.erase),
        drop: charge(old_counts.drop, kinds.drop),
        remove: charge(old_counts.remove, kinds.remove),
    }
}
