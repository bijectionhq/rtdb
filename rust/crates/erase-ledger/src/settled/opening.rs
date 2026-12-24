//! Which rows of settled erases an opening leaves in the ledger.
//!
//! How far a ledger is settled is read first, and only then is it asked whether the root that the database opens from is still
//! published. A root that is published after an erase settled holds none of its rows. One that was replaced meanwhile may hold
//! them, so then nothing is left out. The word is given once and stays for as long as the database is open: a head in memory can
//! be older than a later settled erase.
//!
//! That the two are read in this order stays with the caller.
//!
//! Verus area `settled_erases`.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use super::order::Settled;

#[cfg(verus_keep_ghost)]
verus! {

/// The entry at `position` keeps its rows in the ledger alone.
pub open spec fn is_left(through: Option<u64>, position: u64) -> bool {
    through matches Some(last) && position <= last
}

}

/// The last entry whose rows the opening leaves in the ledger. `root_published` was asked after `settled` was read.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        !root_published ==> out is None,
        root_published ==> (out is Some <==> settled is Some),
        out matches Some(last) ==> settled matches Some(settled) && last == settled.through,
))]
pub fn left_through(settled: Option<Settled>, root_published: bool) -> Option<u64> {
    match settled {
        Some(settled) if root_published => Some(settled.through),
        _ => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == is_left(through, position)))]
pub fn leaves_rows(through: Option<u64>, position: u64) -> bool {
    match through {
        Some(last) => position <= last,
        None => false,
    }
}
