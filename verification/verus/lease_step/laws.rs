// What a key lease gives to the wait after a key is retired (`rtdb_keys` `keyrings::leases`).
use crate::lease_step::{ends_by, is_running};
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

/// The key above was read at or after `above` and destroyed at `destroyed`. A key that it opened, read at or after `started`, is
/// used within one term of that destruction, however late its own lease began.
pub fn no_opened_key_is_used_a_term_after_its_opener_is_destroyed(above: u128, started: u128, term: u128, destroyed: u128, now: u128)
    requires above <= destroyed, destroyed + term <= u128::MAX, started + term <= u128::MAX,
{
    let (own, opener) = (started + term, above + term);
    let until = ends_by(own, opener, own, opener);
    if is_running(now, until) {
        assert(now < destroyed + term);
    }
}

}
