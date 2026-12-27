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

/// A protected payload must name at least one unit, and keeps every unit it named.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> exists|key: K| #[trigger] units@.contains(key),
        out matches Some(kept) ==> kept == units,
))]
pub(super) fn protected<K: Ord>(units: std::collections::BTreeSet<K>) -> Option<std::collections::BTreeSet<K>> {
    if units.is_empty() { return None; }
    #[cfg(verus_keep_ghost)]
    proof! {
        if !(exists|key: K| units@.contains(key)) {
            assert(units@ =~= Set::<K>::empty());
        }
    }
    Some(units)
}
