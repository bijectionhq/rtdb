//! A walk from the newest segment down.

use crate::release_step::*;
use vstd::prelude::*;

verus! {

/// `chain` holds, from the newest segment down, whether its key is gone and whether it is of this pool. Every segment below
/// one with a gone key has a gone key too. The walk then finds a live key of this pool wherever there is one.
pub fn a_live_key_of_the_pool_is_found(chain: &Vec<(bool, bool)>) -> (found: bool)
    requires
        forall|i: int, j: int| 0 <= i < j < chain@.len() && (#[trigger] chain@[i]).0 ==> (#[trigger] chain@[j]).0,
    ensures
        found <==> exists|i: int| 0 <= i < chain@.len() && !(#[trigger] chain@[i]).0 && chain@[i].1,
{
    let mut at: usize = 0;
    while at < chain.len()
        invariant
            at <= chain@.len(),
            forall|i: int, j: int| 0 <= i < j < chain@.len() && (#[trigger] chain@[i]).0 ==> (#[trigger] chain@[j]).0,
            forall|i: int| 0 <= i < at ==> !(!(#[trigger] chain@[i]).0 && chain@[i].1),
        decreases chain@.len() - at,
    {
        let (tombstoned, own_pool) = chain[at];
        match seen(tombstoned, own_pool) {
            Seen::AllGone => {
                assert(chain@[at as int].0);
                return false;
            }
            Seen::Kept => {
                assert(!chain@[at as int].0 && chain@[at as int].1);
                return true;
            }
            Seen::Older => {}
        }
        at += 1;
    }
    false
}

/// A log that a seal ended while it was open, as a split does, is never told to have had no segment.
fn an_open_log_had_a_segment(rests: Rests, end: u64) -> (never: bool)
    ensures !never,
{
    match newest(Ended::Opened, rests, end, end) {
        Newest::Never => true,
        _ => false,
    }
}

/// No terminal cause or checkpoint can repair a mismatch in the recorded end.
fn another_end_never_opens(ended: Ended, rests: Rests, end: u64, observed: u64)
    requires end != observed,
{
    let start = newest(ended, rests, end, observed);
    assert(start is Unconfirmed);
}

/// Following an opened predecessor preserves its identity and cannot move the cut forward.
fn descent<T>(named: u128, base: u64, found: u128, start: u64, members: bool, segment: T,
    local: bool, previous: u64, through: u64)
{
    let here = local_extent(local, previous, through);
    let prior = predecessor(named, base, found, start, members, segment);
    assert(here && prior is Some ==> local && previous <= through && found == named
        && start == base && members && prior == Some(segment));
}

}

verus! {

/// Even a valid membership request requires the port of this pool and database.
fn release_authority(port: Option<u64>, database: bool, pool: bool, valid: bool) {
    let own = inspection(port, database, pool);
    let request = may_ask(valid, own.is_some());
    assert((request is Asks) == (valid && database && pool && port is Some));
    assert(request is Asks ==> own == port);
}

}
