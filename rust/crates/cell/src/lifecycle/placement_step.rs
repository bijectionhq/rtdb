//! Which founder requests name a database. Verus area `w28_c17_steps`.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether an id names a database: every id but the nil one does.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> id != 0,
))]
pub(super) fn names_database(id: u128) -> bool {
    id != 0
}
