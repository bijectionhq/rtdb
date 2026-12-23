use vstd::prelude::*;

use crate::ask_step::{may_ask, Asks, PoolOf};

verus! {

/// A data pool gets nothing from another one but dues and the exchange of recovery images, so no act, read or handoff.
pub fn pools_are_kept_apart(writes: bool, asks: Asks) {
    let admitted = may_ask(PoolOf::Data, PoolOf::Data, false, writes, asks);
    assert(admitted ==> asks is Dues || asks is Image);
}

/// A reader, and any other process whose certificate sends no acts, only keeps its claims, in its own pool.
pub fn a_reader_only_keeps_its_claims(own: PoolOf, from: PoolOf, same_pool: bool, asks: Asks) {
    let admitted = may_ask(own, from, same_pool, false, asks);
    assert(admitted ==> asks is KeepClaims && same_pool);
}

/// Control holds no database, so it takes changes of its records and its own journal, and nothing else.
pub fn control_takes_no_act(from: PoolOf, same_pool: bool, writes: bool, asks: Asks) {
    let admitted = may_ask(PoolOf::Control, from, same_pool, writes, asks);
    assert(admitted ==> asks is Records || asks is Routes);
}

/// Nobody but Control orders a recovery or a new pool key, or tells a pool of new roots.
pub fn only_control_orders_a_recovery(own: PoolOf, from: PoolOf, same_pool: bool, writes: bool, version: u64)
    requires !(from is Control),
{
    let recovers = may_ask(own, from, same_pool, writes, Asks::Recovery);
    assert(!recovers);
    let replaces_key = may_ask(own, from, same_pool, writes, Asks::PoolKey);
    assert(!replaces_key);
    let rotates = may_ask(own, from, same_pool, writes, Asks::Roots { version });
    assert(!rotates);
}

/// A handoff comes from the writer that the head names, in the pool that holds the database.
pub fn only_the_named_writer_hands_over(own: PoolOf, from: PoolOf, same_pool: bool, writes: bool, by_writer: bool) {
    let admitted = may_ask(own, from, same_pool, writes, Asks::Handoff { by_writer });
    assert(admitted ==> by_writer && same_pool);
}

}
