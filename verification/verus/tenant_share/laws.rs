// What the budgets of one database hold together, and what the pool counts for it.

use crate::coord::DatabaseId;
use crate::share_step::{available, give_back, grant};
use crate::shares::MemoryShares;
use vstd::prelude::*;

verus! {

pub enum Use {
    TakeOne(usize, usize),
    TakeTwo(usize, usize),
    GiveOne(usize),
    GiveTwo(usize),
}

/// At a single reading the estimate is exact within the root's free bytes.
/// A grant within a tenant's own share still has to pass the separate root reservation.
fn availability_predicts_admission(
    shares: &mut MemoryShares, database: DatabaseId, limit: usize, used: usize, bytes: usize,
)
    requires old(shares).sound(), 0 < bytes <= old(shares).free(limit as u64, used as u64),
{
    let room = available(shares, database, limit, used);
    assert(shares.grants(database, bytes as u64, limit as u64, used as u64) <==> bytes <= room);
    assert(shares.taken() + bytes <= limit);
    let accepted = grant(shares, database, bytes, limit, used);
    assert(accepted == (bytes <= room));
}

/// TENANT-SHARE-1: over any claims and returns of two budgets of one database, refused ones included, the pool counts for the
/// database what the two hold. So no return finds less counted than it gives back, and the pool never stops at nothing.
fn the_pool_counts_what_the_budgets_hold(
    shares: &mut MemoryShares, database: DatabaseId, limit: usize, uses: &[Use],
) -> (out: (usize, usize))
    requires old(shares).sound(), old(shares).holds(database) == 0,
    ensures final(shares).sound(), final(shares).holds(database) == out.0 + out.1,
{
    let mut one = 0usize;
    let mut two = 0usize;
    let mut at = 0usize;
    while at < uses.len()
        invariant at <= uses@.len(), shares.sound(), shares.holds(database) == one + two,
        decreases uses@.len() - at,
    {
        match &uses[at] {
            Use::TakeOne(bytes, used) => {
                if one.checked_add(*bytes).is_some() && grant(shares, database, *bytes, limit, *used) { one += *bytes; }
            }
            Use::TakeTwo(bytes, used) => {
                if two.checked_add(*bytes).is_some() && grant(shares, database, *bytes, limit, *used) { two += *bytes; }
            }
            Use::GiveOne(bytes) => {
                if *bytes <= one {
                    give_back(shares, database, *bytes);
                    one -= *bytes;
                }
            }
            Use::GiveTwo(bytes) => {
                if *bytes <= two {
                    give_back(shares, database, *bytes);
                    two -= *bytes;
                }
            }
        }
        at += 1;
    }
    (one, two)
}

}
