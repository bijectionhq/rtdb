//! A turn that is over stays over, and the clock frees none of a granted lease.

use rtdb_value::timestamp::Timestamp;
use vstd::prelude::*;

use crate::standing;

verus! {

/// What one clock ended, no later clock and no later restore brings back.
fn a_turn_that_is_over_stays_over(
    sequence: u64, lapse: i64, now: Timestamp, incarnation: u64, later: Timestamp, restored: u64,
)
    requires now.0 <= later.0, incarnation <= restored,
{
    if !standing::stands(sequence, lapse, now, incarnation) {
        let again = standing::stands(sequence, lapse, later, restored);
        assert(!again);
    }
}

/// Two writers with different clocks charge a granted turn alike.
fn no_clock_changes_a_granted_lease(lease: u64, lapse: i64, now: Timestamp, other: Timestamp) {
    let here = standing::charge(Some(lease), lapse, now);
    let there = standing::charge(Some(lease), lapse, other);
    assert(here == there && here == lease);
}

} // verus!
