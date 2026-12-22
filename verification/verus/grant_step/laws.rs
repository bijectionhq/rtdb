use vstd::prelude::*;

use crate::grant_step::{judge_grant, Granted, Stood};

verus! {

/// A database that is suspended or being suspended never has a serving seat.
pub fn a_suspension_seats_no_server(retired: u64, erasure: bool) {
    let parked = judge_grant(Stood::Suspended(retired), erasure);
    assert(!(parked is Serving));
    let draining = judge_grant(Stood::Suspending(retired), erasure);
    assert(draining == Granted::ErasureOnly(retired));
}

/// An ended or quarantined database has no seat, an erasing one included.
pub fn an_ended_or_quarantined_database_has_no_seat(erasure: bool) {
    let ended = judge_grant(Stood::Ended, erasure);
    assert(ended is Ended);
    let quarantined = judge_grant(Stood::Quarantined, erasure);
    assert(quarantined is Quarantined);
}

}
