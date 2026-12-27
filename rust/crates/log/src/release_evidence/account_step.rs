//! Pure coverage rule for an archived history account.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether an archive account for `same_database` through `held` covers every record through `through`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (same_database && through <= held)))]
pub(crate) fn covers(same_database: bool, through: u64, held: u64) -> bool {
    same_database && through <= held
}
