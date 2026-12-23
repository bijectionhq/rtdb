//! Which publication goes first once a flush cut is published.
//!
//! Erasures go first by deadline, then the catalog root, then the other derived publications by what they give back.
//! `verification/verus/publication_turn` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a derived publication is for.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub(super) enum Purpose {
    Erasure,
    RestoreIndexes,
    Compaction,
    Horizon,
    Materialize,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The place of a purpose among the publications that waited.
pub(super) open spec fn place(purpose: Purpose) -> u8 {
    match purpose {
        Purpose::Erasure => 0,
        Purpose::RestoreIndexes => 1,
        Purpose::Compaction => 2,
        Purpose::Horizon => 3,
        Purpose::Materialize => 4,
    }
}

} // verus!

/// `erases` is a rewrite that absorbs an erase, and `rewrite` a cap rewrite that gives indexes back or not.
/// The rest describes the record: a rewrite that only removes one file the horizon emptied is `Horizon`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Erasure == erases,
        out is RestoreIndexes == (!erases && rewrite == Some(true)),
        out is Materialize == (!erases && rewrite == Some(false)),
        out is Horizon == (!erases && rewrite is None && horizon && !tail && inputs == 1 && outputs == 0),
))]
pub(super) fn purpose_of(
    erases: bool, rewrite: Option<bool>, horizon: bool, tail: bool, inputs: usize, outputs: usize,
) -> Purpose {
    if erases { return Purpose::Erasure; }
    match rewrite {
        Some(true) => Purpose::RestoreIndexes,
        Some(false) => Purpose::Materialize,
        None => if horizon && !tail && inputs == 1 && outputs == 0 { Purpose::Horizon } else { Purpose::Compaction },
    }
}

/// The key that orders the waiting publications, lowest first. Only an erasure has a deadline.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.0 == place(purpose),
        out.1 == if purpose is Erasure { deadline } else { 0 },
        out.2 == arrival,
))]
pub(super) fn turn_key(purpose: Purpose, deadline: i64, arrival: u64) -> (u8, i64, u64) {
    match purpose {
        Purpose::Erasure => (0, deadline, arrival),
        Purpose::RestoreIndexes => (1, 0, arrival),
        Purpose::Compaction => (2, 0, arrival),
        Purpose::Horizon => (3, 0, arrival),
        Purpose::Materialize => (4, 0, arrival),
    }
}

/// Whether foreground writes may go between the turn before and this publication. The catalog root stands before the first that lets them.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == !(purpose is Erasure)))]
pub(super) fn lets_writes_in(purpose: Purpose) -> bool {
    match purpose {
        Purpose::Erasure => false,
        _ => true,
    }
}
