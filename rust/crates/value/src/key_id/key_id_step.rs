//! What an attachment cell says of its row.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What an attachment cell says of the units of its row.
#[derive(Clone, Copy)]
pub enum Carried {
    /// The row carries no unit.
    Nothing,
    /// The cell lists the units.
    Listed,
    /// The row may carry a unit that nobody can read.
    Unreadable,
}

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn cell_carries(absent: bool, listed: bool) -> Carried {
    if absent { Carried::Nothing } else if listed { Carried::Listed } else { Carried::Unreadable }
}
}

/// An absent or null cell carries nothing. Any other cell that is no list is not a row without units.
#[cfg_attr(not(feature = "arrow"), allow(dead_code))]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == cell_carries(absent, listed),
))]
pub(super) fn carried(absent: bool, listed: bool) -> Carried {
    if absent {
        Carried::Nothing
    } else if listed {
        Carried::Listed
    } else {
        Carried::Unreadable
    }
}
/// Whether a ledger of `protections` entries can answer for one at all. An empty one is asked no digest.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (protections > 0),
))]
pub(super) fn can_answer(protections: usize) -> bool {
    protections != 0
}
