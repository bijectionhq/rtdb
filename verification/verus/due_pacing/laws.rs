// The pacing millisecond of a microsecond deadline (Lean `RTDB.System.Units.ceilMillis`, `ceilMillis_spec`): what
// `due::due_commit`, the due queue and the row-deadline window in `cell` arm their timers at.
use crate::pacing::pacing_millis;
use vstd::prelude::*;

verus! {

/// No timer fires before its deadline: the paced millisecond is at or after it.
pub fn a_timer_never_fires_before_its_deadline(at_micros: i64) {
    let millis = pacing_millis(at_micros);
    proof {
        vstd::arithmetic::div_mod::lemma_fundamental_div_mod(at_micros as int, 1000);
        if at_micros > 0 { vstd::arithmetic::div_mod::lemma_mod_pos_bound(at_micros as int, 1000); }
    }
    assert(millis as int * 1000 >= at_micros as int);
}

/// The paced millisecond is the earliest at or after a positive deadline.
pub fn a_positive_deadline_is_paced_at_the_earliest_millisecond(at_micros: i64)
    requires at_micros > 0,
{
    let millis = pacing_millis(at_micros);
    proof {
        vstd::arithmetic::div_mod::lemma_fundamental_div_mod(at_micros as int, 1000);
        vstd::arithmetic::div_mod::lemma_mod_pos_bound(at_micros as int, 1000);
    }
    assert((millis as int - 1) * 1000 < at_micros as int);
}

/// A deadline at or before the epoch is paced at zero, never negative.
pub fn a_past_deadline_is_paced_at_zero(at_micros: i64)
    requires at_micros <= 0,
{
    let millis = pacing_millis(at_micros);
    assert(millis == 0);
}

/// A whole millisecond is paced at itself.
pub fn a_whole_millisecond_is_paced_at_itself(millis: i64)
    requires 0 <= millis, millis as int * 1000 <= i64::MAX as int,
{
    let paced = pacing_millis(millis * 1000);
    proof {
        vstd::arithmetic::div_mod::lemma_mod_multiples_basic(millis as int, 1000);
        vstd::arithmetic::div_mod::lemma_div_multiples_vanish(millis as int, 1000);
    }
    assert(paced == millis);
}

}
