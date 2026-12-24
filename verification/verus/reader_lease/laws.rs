use crate::reader_lease::{expired, in_step};
use vstd::prelude::*;

verus! {

/// No lease counts as over while the recovery region may still hold a copy of a punctured key.
fn no_lease_ends_before_both_regions_agree(keyrings: usize, punctured: u64, until: Option<i64>, lower: i64) {
    if expired(keyrings, punctured, until, lower) {
        let settled = in_step(keyrings, punctured, until);
        assert(settled);
    }
}

/// Leases that are over stay over.
fn an_ended_lease_stays_ended(keyrings: usize, punctured: u64, until: Option<i64>, lower: i64, later: i64)
    requires lower <= later,
{
    if expired(keyrings, punctured, until, lower) {
        let ended = expired(keyrings, punctured, until, later);
        assert(ended);
    }
}

/// A puncture that was counted without its keyring never settles, however long the wait.
fn a_puncture_without_its_keyring_never_settles(punctured: u64, until: Option<i64>, lower: i64)
    requires punctured > 0,
{
    let settled = in_step(0, punctured, until);
    let ended = expired(0, punctured, until, lower);
    assert(!settled && !ended);
}

}
