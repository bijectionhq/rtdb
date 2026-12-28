//! Which move of a database its standing records, and what the standing refuses while one is under way.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Begin {
    /// The record names this move.
    Stands,
    /// Another move holds the database.
    Other,
    /// An ended database does not move, and a move leads to another pool.
    Refused,
    Open,
}

/// `held` says that a move is recorded, and `same` that it is the one that begins.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if held {
        if same { Begin::Stands } else { Begin::Other }
    } else if ended || same_pool {
        Begin::Refused
    } else {
        Begin::Open
    },
))]
pub(super) fn begin(held: bool, same: bool, ended: bool, same_pool: bool) -> Begin {
    if held { return if same { Begin::Stands } else { Begin::Other }; }
    if ended || same_pool { Begin::Refused } else { Begin::Open }
}

/// Whether the standing takes an event. An end over a move would leave the destination with a log that it may still adopt.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !(moving && ends),
))]
pub(super) fn takes_event(moving: bool, ends: bool) -> bool {
    !(moving && ends)
}

/// Whether a writer may be recorded. During a move the record takes one only with the move that it finishes.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!moving || finishes),
))]
pub(super) fn takes_writer(moving: bool, finishes: bool) -> bool {
    !moving || finishes
}
