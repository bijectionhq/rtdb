//! Whether this pool answers a read of a database, and who is told where a database went that it does not answer for.
//!
//! The Verus area `pool_reach` proves these steps. That a caller is told of no other pool than one its capability covers is in
//! the driver.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What places a database in this pool.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Placed {
    /// It has a name, which serves this database here, or none.
    Name(Option<u128>),
    /// It has no name, and its route says whether it is here.
    Route { here: bool },
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (placed matches Placed::Name(Some(served)) && served == database) || placed == (Placed::Route { here: true }),
))]
pub(super) fn serves_here(database: u128, placed: Placed) -> bool {
    match placed {
        Placed::Name(Some(served)) => served == database,
        Placed::Name(None) => false,
        Placed::Route { here } => here,
    }
}

/// Whether a caller may hear that a database exists that this pool does not serve. `covered` is `None` for a caller without a
/// capability.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out ==> !hidden && admitted && covered != Some(false),
        !hidden && admitted && covered != Some(false) ==> out,
))]
pub(super) fn may_hear(hidden: bool, admitted: bool, covered: Option<bool>) -> bool {
    match covered {
        Some(false) => false,
        Some(true) | None => admitted && !hidden,
    }
}
