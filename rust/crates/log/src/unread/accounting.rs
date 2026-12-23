//! The decisions of a walk over positions that no stored root covers.
//!
//! A position is accounted for only if it was asked for and passed, or was reported as left out. An unknown answer counts
//! against a loss: a member that says nothing may hold the segment, and an unread mark may hide an erase.
//!
//! `verification/verus/loss_accounting` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn within(part: Option<(u64, u64)>, position: int) -> bool {
    part matches Some((first, last)) && first <= position <= last
}

}

/// The part of the inclusive `range` from `from` on, and the part below it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        forall|position: int| within(Some(range), position) && from <= position <==> #[trigger] within(out.0, position),
        forall|position: int| within(Some(range), position) && position < from <==> #[trigger] within(out.1, position),
        from == 0 ==> out.0 == Some(range) && out.1 is None,
))]
pub fn split(range: (u64, u64), from: u64) -> (Option<(u64, u64)>, Option<(u64, u64)>) {
    let (first, last) = range;
    let needed = if from <= last { Some((if first < from { from } else { first }, last)) } else { None };
    let left_out = if first < from { Some((first, if last < from { last } else { from - 1 })) } else { None };
    (needed, left_out)
}

/// Where the walk stands after an answer.
#[derive(Clone, Copy)]
pub enum Walked {
    /// The answer does not pass the position it was asked for, so it proves nothing.
    Stuck,
    /// Every position is accounted for.
    Whole,
    Next(u64),
}

/// The step after an answer for `at` that holds through `through`, on the way to `last`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out {
        Walked::Stuck => through < at,
        Walked::Whole => at <= through && last <= through,
        Walked::Next(next) => at < next <= last && next == through + 1,
    },
))]
pub fn walked(at: u64, through: u64, last: u64) -> Walked {
    if through < at {
        Walked::Stuck
    } else if through >= last {
        Walked::Whole
    } else {
        Walked::Next(through + 1)
    }
}

/// What a member that did not sign its absence means for a segment. `S` is the operator's statement.
pub enum Owes<S> {
    /// Its store exists and may hold the segment, whatever a statement says.
    Answering,
    /// It said nothing, and its exact store is stated to be destroyed.
    Destroyed(S),
    /// It said nothing and can still answer.
    Silent,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out {
        Owes::Answering => answered,
        Owes::Destroyed(stated) => !answered && statement == Some(stated),
        Owes::Silent => !answered && statement is None,
    },
))]
pub fn owes<S>(answered: bool, statement: Option<S>) -> Owes<S> {
    if answered { return Owes::Answering; }
    match statement {
        Some(stated) => Owes::Destroyed(stated),
        None => Owes::Silent,
    }
}

/// Whether the record at `position` can be an erase that was never published. `published` is the version of the last
/// erase that was. Without one every masking record can be.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> position <= last_masking && (published matches Some(mark) ==> mark < version),
))]
pub fn may_owe_erase(position: u64, last_masking: u64, version: u64, published: Option<u64>) -> bool {
    position <= last_masking && match published {
        Some(mark) => mark < version,
        None => true,
    }
}
