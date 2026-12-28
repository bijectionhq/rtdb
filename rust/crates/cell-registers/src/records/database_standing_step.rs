//! Which event the standing of a database takes, and which record may stand or reserve a loss.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether a standing takes an event. One with a reserved loss takes only the end that the loss `names`. Without a
/// reservation no event may declare a loss.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> if reserved { names } else { !declares_loss },
))]
pub(super) fn takes(reserved: bool, names: bool, declares_loss: bool) -> bool {
    if reserved { names } else { !declares_loss }
}

/// The revision after `revision`, `None` where none is left.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out { Some(next) => next == revision + 1, None => revision == u64::MAX },
))]
pub(super) fn next_revision(revision: u64) -> Option<u64> {
    if revision < u64::MAX { Some(revision + 1) } else { None }
}

/// Whether a record read under a database's key is that of the database. The first revision is one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (same_database && revision > 0),
))]
pub(super) fn is_addressed(same_database: bool, revision: u64) -> bool {
    same_database && revision != 0
}

/// Whether a loss may be reserved: once, with an order of `order` bytes, and for a successor other than the database.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!reserved && order > 0 && !succeeds_itself),
))]
pub(super) fn may_reserve(reserved: bool, order: usize, succeeds_itself: bool) -> bool {
    !reserved && order > 0 && !succeeds_itself
}
