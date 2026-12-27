//! When a pool still holds segments, and which record speaks of a keeper's store. Verus area `w21_c08_steps`.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// One hold is enough to keep a pool from retiring.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> listed != 0,
))]
pub(crate) fn holds_any(listed: usize) -> bool {
    listed > 0
}

/// The statement that answers for a store: only one that names this exact store.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if covers { statement } else { None },
))]
pub(crate) fn covering_statement<R>(statement: Option<R>, covers: bool) -> Option<R> {
    if covers { statement } else { None }
}
