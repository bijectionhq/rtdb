//! What one budget takes of its database's share, and gives back.
//!
//! A database may have several budgets at once, and the pool counts them together. Each gives back only what it took, so the
//! pool never stops at nothing while a budget still holds something. `verification/verus/tenant_share` proves it on
//! [`MemoryShares`], and that the pool then shows what the budgets of the database hold.

#![allow(unexpected_cfgs)]

use rtdb_storage_encoding::coord::DatabaseId;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use super::shares::MemoryShares;

/// Takes `bytes` for one budget of `database`, or changes nothing and says no. The budget that the pool shares has `limit` bytes
/// and shows `used`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires old(shares).sound(),
    ensures
        final(shares).sound(),
        out <==> old(shares).taken() + bytes <= u64::MAX
            && old(shares).grants(database, bytes as u64, limit as u64, used as u64),
        out ==> final(shares).holds(database) == old(shares).holds(database) + bytes
            && final(shares).taken() == old(shares).taken() + bytes && final(shares).moves_only(*old(shares), database),
        !out ==> final(shares).as_before(*old(shares)),
))]
pub(super) fn grant(shares: &mut MemoryShares, database: DatabaseId, bytes: usize, limit: usize, used: usize) -> bool {
    shares.take(database, bytes as u64, limit as u64, used as u64)
}

/// At this root reading, the greatest request within the free bytes that the pool grants.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires shares.sound(),
    ensures
        out <= shares.free(limit as u64, used as u64),
        forall|bytes: u64| 0 < bytes <= shares.free(limit as u64, used as u64)
            ==> (#[trigger] shares.grants(database, bytes, limit as u64, used as u64) <==> bytes <= out),
))]
pub(super) fn available(shares: &MemoryShares, database: DatabaseId, limit: usize, used: usize) -> usize {
    let room = shares.available(database, limit as u64, used as u64);
    #[cfg(verus_keep_ghost)]
    proof! { assert(room <= limit); }
    room as usize
}

/// Gives back `bytes` that one budget of `database` took.
#[cfg_attr(verus_keep_ghost, verus_spec(
    requires old(shares).sound(), bytes <= old(shares).holds(database),
    ensures
        final(shares).sound(),
        final(shares).holds(database) == old(shares).holds(database) - bytes,
        final(shares).taken() == old(shares).taken() - bytes, final(shares).moves_only(*old(shares), database),
))]
pub(super) fn give_back(shares: &mut MemoryShares, database: DatabaseId, bytes: usize) {
    shares.give_back(database, bytes as u64);
}
