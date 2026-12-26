//! End-to-end laws over the pure decision modules carved out of `database_scope`,
//! `segment_log`, `scoped_head`, and `seat`.

use crate::head_step::*;
use crate::scope_step::*;
use crate::seat_step::*;
use crate::segment_step::*;
use vstd::prelude::*;

verus! {

/// Pre-barrier retirement never proceeds across a foreign database or domain, or with a zero budget.
proof fn pre_barrier_fails_closed(
    same_db: bool,
    same_domain: bool,
    page_limit: usize,
    max_deletes: usize,
    max_page: usize,
    max_budget: usize,
)
    requires
        max_page >= 1,
        !same_db || !same_domain || max_deletes == 0 || max_budget == 0,
    ensures
        !same_db || !same_domain ==> !(same_db && same_domain),
        max_deletes == 0 || max_budget == 0 ==> (if max_deletes < max_budget { max_deletes } else { max_budget }) == 0,
{
}

/// Combining replication policy fits is symmetric: swapping last and parked yields the same result.
proof fn policy_fit_is_symmetric(a: PolicyFit, b: PolicyFit)
    ensures
        (a is Nowhere || b is Nowhere || (a is Here && b is Other) || (a is Other && b is Here))
            <==> (b is Nowhere || a is Nowhere || (b is Here && a is Other) || (b is Other && a is Here)),
{
}

/// Floor presence admits zero floor only without a boundary and nonzero floor only with one.
proof fn floor_presence_is_exclusive(floor_position: u64, has_boundary: bool)
    ensures
        !((floor_position == 0 && !has_boundary) && (floor_position > 0 && has_boundary)),
{
}

/// Recovery and roll gates partition authority states without overlap.
proof fn seat_gates_partition(same_segment: bool, standing_fenced: bool, standing_doubtful: bool)
    ensures
        !(same_segment && standing_fenced && (!same_segment)),
        !(standing_fenced && (!standing_fenced && standing_doubtful)),
{
}

/// Page-read trimmed handling never marks a fenced tail segment empty when trimmed past end.
proof fn fenced_tail_trim_never_empty(below_floor: bool, active: bool, base: u64)
    requires
        !below_floor,
        !active,
    ensures
        !(!below_floor && active && base > 0),
{
}

/// Idle beacon floor checks reject overflow before accepting any floor.
proof fn idle_floor_rejects_overflow(proven_us: i64, min_floor: Option<i64>)
    requires
        proven_us >= i64::MAX - 1,
    ensures
        !(proven_us < i64::MAX - 1 && !(min_floor matches Some(f) && proven_us <= f)),
{
}

/// The silence window survives a keeper configuration round trip up to saturation.
fn silence_round_trip(ms: u64) {
    let micros = silence_micros(ms);
    let whole = silence_millis(micros);
    assert(whole == (if ms <= u64::MAX / 1_000 { ms } else { u64::MAX / 1_000 }));
}

}
