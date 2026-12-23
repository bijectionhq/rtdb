// What a Beacon of an idle writer witnesses (`rtdb_writer` `advance_idle_owner_time` and `advance_receipt_witness`).
use crate::beacon_step::{HorizonStep, horizon_step, judged, reaches_horizon, recordable};
use vstd::prelude::*;

verus! {

/// A Beacon for a receipt moves the head's bound to a time at or past the horizon.
proof fn a_beacon_reaches_its_horizon(horizon: i64, floor: i64, lower: i64, upper: i64)
    requires judged(horizon, floor, lower, upper) == HorizonStep::Append,
    ensures horizon <= lower, floor < lower, recordable(lower),
{
}

/// A horizon that the keepers may have passed is never put off without a retry.
proof fn a_horizon_that_may_have_passed_is_not_dropped(horizon: i64, floor: i64, lower: i64, upper: i64)
    requires lower <= upper, horizon <= upper, recordable(lower),
    ensures judged(horizon, floor, lower, upper) != HorizonStep::NotDue,
{
}

/// The bound that the Beacon recorded reaches the horizon it was appended for.
pub fn the_recorded_bound_reaches_the_horizon(horizon: i64, floor: i64, lower: i64, upper: i64) {
    if matches!(horizon_step(horizon, floor, lower, upper), HorizonStep::Append) {
        let reached = reaches_horizon(Some(lower), horizon);
        assert(reached);
    }
}

}
