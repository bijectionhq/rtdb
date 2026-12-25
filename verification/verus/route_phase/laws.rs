// The life of one route.
use crate::phase_step::*;
use vstd::prelude::*;

verus! {

/// ROUTE-PHASE-1: only a vacant route takes a database in, so no second pool claims one that is placed.
proof fn only_a_vacancy_is_claimed(phase: Phase, act: Act)
    requires after(phase, act) is Some, act is Claim || act is ReserveBirth || act is KeepBirth,
    ensures phase is Vacant,
{
}

/// ROUTE-PHASE-2: a move is published only after its destination admitted it.
proof fn a_move_is_published_after_its_admission(phase: Phase, act: Act)
    requires after(phase, act) == Some(Phase::MovePublished),
    ensures phase is MoveAdmitted,
{
}

/// ROUTE-PHASE-3: during a move the route is not given up. It ends at one of the two pools.
proof fn a_moving_database_is_never_vacant(phase: Phase, act: Act)
    requires phase is MoveAsked || phase is MoveAdmitted,
    ensures after(phase, act) != Some(Phase::Vacant),
{
}

/// ROUTE-PHASE-4: a closed pool lets each database leave, and lets each move end.
fn a_closed_pool_lets_out(retired: bool) {
    let vacates = pool_takes(Act::Vacate, true, retired);
    let asks = pool_takes(Act::Reserve, true, retired);
    let finishes = pool_takes(Act::Finish { settled: false }, true, retired);
    let cancels = pool_takes(Act::Cancel, true, retired);
    let aborts = pool_takes(Act::AbortAdmitted, true, retired);
    assert(vacates && asks && finishes && cancels && aborts);
}

}
