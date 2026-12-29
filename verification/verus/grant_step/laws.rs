use vstd::prelude::*;

use crate::grant_step::{judge_grant, Granted, Stood};
use crate::seats_step::{erase_only_grant_has_scope, seat_kind_for_standing, SeatKindTag};

verus! {

/// A database that is suspended or being suspended never has a serving seat.
pub fn a_suspension_seats_no_server(retired: u64, erasure: bool) {
    let parked = judge_grant(Stood::Suspended(retired), erasure);
    assert(!(parked is Serving));
    assert(parked == if erasure { Granted::ErasureOnly(retired) } else { Granted::Suspended });
    let draining = judge_grant(Stood::Suspending(retired), erasure);
    assert(draining == Granted::ErasureOnly(retired));
}

fn serving_and_resuming_keep_the_requested_kind(retired: u64, erasure: bool) {
    let serving = judge_grant(Stood::Serving(retired), erasure);
    let resuming = judge_grant(Stood::Resuming(retired), erasure);
    assert(serving == if erasure { Granted::ErasureOnly(retired) } else { Granted::Serving(retired) });
    assert(resuming == serving);
}

fn the_selected_suspended_seat_refuses_non_erase_calls(retired: u64) {
    let kind = seat_kind_for_standing(true);
    let grant = judge_grant(Stood::Suspended(retired), matches!(kind, SeatKindTag::Erasure));
    let scoped = erase_only_grant_has_scope(matches!(grant, Granted::ErasureOnly(_)), true);
    assert(scoped);
}

/// An ended or quarantined database has no seat, an erasing one included.
pub fn an_ended_or_quarantined_database_has_no_seat(erasure: bool) {
    let ended = judge_grant(Stood::Ended, erasure);
    assert(ended is Ended);
    let quarantined = judge_grant(Stood::Quarantined, erasure);
    assert(quarantined is Quarantined);
}

}
