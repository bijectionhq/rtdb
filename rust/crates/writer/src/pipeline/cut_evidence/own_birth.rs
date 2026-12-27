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

/// The position of the birth record in every log. A log begins at position 0, whatever its database was born of.
pub const BIRTH: u64 = 1;

/// Whether the birth must be copied out of a segment before its records go.
#[derive(Clone, Copy)]
pub enum BirthCopy {
    No,
    Owed,
    /// Only if the database was born of another one, which must be read first.
    IfBornOfAnother,
}

/// Whether a segment that starts at `base` starts at the birth. A creator that stopped before its first append leaves an
/// empty segment behind, so the birth can be on a segment that follows another.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (base == BIRTH)))]
pub fn starts_at_birth(base: u64) -> bool { base == BIRTH }

/// Whether the entry at `at` can still be read from this log: it is applied and it was not trimmed.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (floor <= at <= head && BIRTH <= at)))]
pub fn readable(at: u64, head: u64, floor: u64) -> bool { at <= head && at >= floor && at >= BIRTH }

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

/// Whether the birth can be in a segment that starts at `base`. `scoped` says that the head names every birth.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is No <==> base != BIRTH,
        out is Owed <==> base == BIRTH && scoped,
))]
pub fn copy(base: u64, scoped: bool) -> BirthCopy {
    if base != BIRTH {
        BirthCopy::No
    } else if scoped {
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
