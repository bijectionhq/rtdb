//! What one definition of a table changes in the table catalog: its index declarations, and the oid of a table that was dropped.
//!
//! A record can define a table more than once, as one that drops an index and declares it again does. Each definition is
//! then a change from the one before it, so the catalog holds the indexes of the last one. The Verus area `index_edit`
//! mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Change {
    Keep,
    Install,
    Drop,
}

/// `was` says whether the definition before had an index of the name, of either kind. `next` says whether this one has it
/// just as it was, and is `None` where it has none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Install <==> next == Some(false),
    out is Drop <==> was && next is None,
))]
pub(super) fn change(was: bool, next: Option<bool>) -> Change {
    match next {
        Some(true) => Change::Keep,
        Some(false) => Change::Install,
        None => if was { Change::Drop } else { Change::Keep },
    }
}

/// Whether a definition gives its table a fresh oid: the one before it dropped the table, and this one declares it again. What
/// named the dropped table by its oid then names no table.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (was_dropped && !dropped)))]
pub(super) fn renews(was_dropped: bool, dropped: bool) -> bool { was_dropped && !dropped }
