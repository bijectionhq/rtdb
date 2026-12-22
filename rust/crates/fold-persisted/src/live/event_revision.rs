#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(matches =>
    ensures matches == (system_from == transaction_revision),
))]
pub(crate) fn matches_transaction(system_from: i64, transaction_revision: i64) -> bool {
    system_from == transaction_revision
}

/// The ordinal after a transaction's next `rows` events, which take `next` onwards. `None` where the ordinals run out.
#[cfg_attr(verus_keep_ghost, verus_spec(end =>
    ensures end == if next + rows <= u64::MAX { Some((next + rows) as u64) } else { None },
))]
pub(crate) fn claim(next: u64, rows: u64) -> Option<u64> {
    if rows > u64::MAX - next { return None; }
    Some(next + rows)
}
