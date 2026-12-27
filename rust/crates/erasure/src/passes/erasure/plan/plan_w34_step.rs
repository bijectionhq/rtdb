//! Which tables of a root an erase searches by unit, and which other database a birth root continues.
//!
//! `verification/verus/w34_c10_steps` mounts this file and `rust/crates/erasure` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How a database that published no root of its own was born.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum BornOn {
    /// On a cut of its parent.
    Fork,
    /// On an imported catalog.
    Import,
}

#[cfg(verus_keep_ghost)]
verus! {

/// A restore undoes none of the rows that survive one, and only posting files and row files hold a unit.
pub open spec fn searched(survives_restore: bool, posting: bool, rows: bool) -> bool {
    !survives_restore && (posting || rows)
}

/// The version from which a table shows rows. A posting left no row unnamed, so it is searched below no version.
pub open spec fn first_version(posting: bool, shown_now: u64) -> u64 {
    if posting { 0 } else { shown_now }
}

/// The owner of the catalog is an ancestor: the parent itself for a fork, and any other database for an import.
pub(super) open spec fn continues(born: BornOn, same: bool) -> bool {
    match born {
        BornOn::Fork => same,
        BornOn::Import => !same,
    }
}

}

/// Whether the files of a table can hold a version that carries a closed unit and that no ledger entry names.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> searched(survives_restore, posting, rows)))]
pub(super) fn is_searched(survives_restore: bool, posting: bool, rows: bool) -> bool {
    !survives_restore && (posting || rows)
}

/// The version from which a table shows rows. The entry that hid a row of the table that stood took its posting whole, so no
/// posting is left unnamed.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == first_version(posting, shown_now)))]
pub(super) fn shown_from(posting: bool, shown_now: u64) -> u64 {
    if posting { 0 } else { shown_now }
}

/// Whether the owner of the catalog that a database was born on is one of its ancestors. `same` compares that owner with the
/// parent of a fork, and with the database itself for an import.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> continues(born, same)))]
pub(super) fn continues_owner(born: BornOn, same: bool) -> bool {
    match born {
        BornOn::Fork => same,
        BornOn::Import => !same,
    }
}
