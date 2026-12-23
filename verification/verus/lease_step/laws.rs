// What a key lease gives to the wait after a key is retired (`rtdb_keys` `keyrings::leases`).
use crate::lease_step::is_running;
use vstd::prelude::*;

verus! {

/// A lease that ended never runs again.
pub fn an_ended_lease_stays_ended(until: u128, now: u128, later: u128)
    requires now <= later,
{
    let ran = is_running(now, until);
    let runs = is_running(later, until);
    assert(!ran ==> !runs);
}

/// A key that was read at or after `started` and before its retirement is used within one term of the retirement.
pub fn no_use_comes_a_term_after_the_retirement(started: u128, term: u128, retired: u128, now: u128)
    requires started <= retired, retired + term <= u128::MAX,
{
    if is_running(now, started + term) {
        assert(now < retired + term);
    }
}

}
