//! Where a database's own history begins, and what its birth record says of an older cut. Every fact was read before.
//!
//! `verification/verus/own_birth` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a birth record says of a cut that lies below it.
#[derive(Clone, Copy)]
pub enum BirthWord {
    /// The record states exactly this cut.
    States,
    /// The record states a later cut, and the history through that one holds this one.
    Holds,
    /// The cut is later than the one that the record states, so the record says nothing of it. Refused.
    Silent,
}

/// What a segment follows, as far as it says whether the birth can be in it.
#[derive(Clone, Copy)]
pub enum Before {
    /// Nothing. It is the log's first segment.
    Nothing,
    /// The root of the database or of the loss that this one was born from.
    Origin,
    /// Another segment. `at_birth` says whether this one starts at the birth, where the head is folded. `empty` says that
    /// the other one holds no record.
    Segment { at_birth: Option<bool>, empty: bool },
    /// Any other root.
    Other,
}

/// Whether the birth must be copied out of a segment before its records go.
#[derive(Clone, Copy)]
pub enum BirthCopy {
    No,
    Owed,
    /// Only if the database was born of another one, which must be read first.
    IfBornOfAnother,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The first position of a database that took over the history through `edge`. Without an edge it took nothing over.
pub open spec fn first_position(edge: Option<u64>) -> int {
    match edge { Some(edge) => edge + 1, None => 1 }
}

pub open spec fn can_hold(before: Before) -> bool {
    match before {
        Before::Nothing => true,
        Before::Origin => true,
        Before::Segment { at_birth: Some(at_birth), .. } => at_birth,
        Before::Segment { at_birth: None, empty } => empty,
        Before::Other => false,
    }
}

} // verus!

/// The last position that was taken over, or 0.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out + 1 == first_position(edge)))]
pub fn taken_through(edge: Option<u64>) -> u64 {
    match edge { Some(edge) => edge, None => 0 }
}

/// The position of this database's birth record. `None` where the history it took over leaves no position.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(first) ==> first == first_position(edge),
        out is None ==> first_position(edge) > u64::MAX,
))]
pub fn first(edge: Option<u64>) -> Option<u64> { taken_through(edge).checked_add(1) }

/// Whether a segment that starts at `base` starts at the birth.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (base == first_position(edge))))]
pub fn starts_at_birth(base: u64, edge: Option<u64>) -> bool {
    match first(edge) { Some(first) => base == first, None => false }
}

/// Whether the entry at `at` can still be read from this log: it is applied, it was not trimmed, and it is the database's own.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (floor <= at <= head && first_position(edge) <= at)))]
pub fn readable(at: u64, head: u64, floor: u64, edge: Option<u64>) -> bool {
    at <= head && at >= floor && at > taken_through(edge)
}

/// What a birth record that states `stated` says of `cut`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is States <==> cut == stated,
        out is Holds <==> cut < stated,
))]
pub fn says(stated: u64, cut: u64) -> BirthWord {
    if cut == stated {
        BirthWord::States
    } else if cut < stated {
        BirthWord::Holds
    } else {
        BirthWord::Silent
    }
}

/// Whether the birth can be in a segment, by what the segment follows. `scoped` says that the head names every birth.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is No <==> !can_hold(before),
        out is IfBornOfAnother <==> can_hold(before) && !(before is Origin) && !scoped,
))]
pub fn copy(before: Before, scoped: bool) -> BirthCopy {
    let (holds, origin) = match before {
        Before::Nothing => (true, false),
        Before::Origin => (true, true),
        Before::Segment { at_birth: Some(at_birth), .. } => (at_birth, false),
        Before::Segment { at_birth: None, empty } => (empty, false),
        Before::Other => (false, false),
    };
    if !holds {
        BirthCopy::No
    } else if origin || scoped {
        BirthCopy::Owed
    } else {
        BirthCopy::IfBornOfAnother
    }
}

/// Whether a seal over the records through `last` answers for them: its writer saw all of them committed, and the segment
/// ends no earlier.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (commit >= last && (end matches Some(end) ==> last <= end)),
))]
pub fn answers(commit: u64, last: u64, end: Option<u64>) -> bool {
    commit >= last && match end { Some(end) => last <= end, None => true }
}
