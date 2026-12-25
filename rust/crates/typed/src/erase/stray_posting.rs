//! Whether an erase of a unit takes an entry of the unit index by itself.
//!
//! The table `<table>$units` has one entry for each unit that a version of a row carried, and the entry names the row's key. An
//! erase of one unit empties a version of all its units, and the entries of the others stay. A later erase of another one finds
//! no version by its entry, and has to take the entry all the same.
//!
//! Verus area `stray_posting`. The caller reads the versions and the entries.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether an entry of a unit that an erase closes goes by itself. `carried` says that a version which the erase can name still
/// has the unit, and then the entry goes with that version. `taken` says that an ancestor's erase took the entry, so the history
/// hides it already. Any other entry leads to nothing that is left, and still names the row's key.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (!carried && !taken)))]
pub const fn goes_alone(carried: bool, taken: bool) -> bool { !carried && !taken }
