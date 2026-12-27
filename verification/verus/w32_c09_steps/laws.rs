//! Composition laws for the decisions used by the production callers.

use crate::replication_step::{Place, passed, placed, spans};
use vstd::prelude::*;

verus! {

/// A reader at the head has seen all that is retained, so it is told nothing twice and misses nothing.
proof fn a_reader_at_the_head_has_seen_every_release(baseline: u64, retained: usize, limit: usize, after: u64)
    requires spans(baseline, retained, limit), after == baseline + retained,
    ensures passed(placed(baseline, retained, after)) == retained,
{
}

/// Once the oldest release is gone, a reader above it has one release less behind it and the same ones before it.
proof fn a_collected_release_moves_no_other_reader(baseline: u64, retained: usize, after: u64)
    requires baseline < after, after <= baseline + retained,
    ensures
        retained - passed(placed(baseline, retained, after))
            == (retained - 1) - passed(placed((baseline + 1) as u64, (retained - 1) as usize, after)),
{
}

/// A reader that saw nothing of a collected release finds no place, so it gets a baseline and no suffix with a gap.
proof fn a_reader_at_a_collected_baseline_starts_again(baseline: u64, retained: usize)
    requires baseline < u64::MAX,
    ensures placed((baseline + 1) as u64, retained, baseline) == Place::Below,
{
}

/// A history below its limit whose head has a successor still spans no more than the numbers after one more release.
proof fn a_lawful_history_that_grows_by_one_stays_in_the_numbers(baseline: u64, retained: usize, limit: usize)
    requires spans(baseline, retained, limit), retained < limit, baseline + retained < u64::MAX,
    ensures spans(baseline, (retained + 1) as usize, limit),
{
}

/// It does not matter in how many parts a time is measured.
proof fn counting_on_twice_is_counting_on_once(from: i64, one: u64, other: u64)
    requires one + other <= u64::MAX,
    ensures counted(counted(from, one) as i64, other) == counted(from, (one + other) as u64),
{
}

/// More measured time never leads to an earlier reading.
proof fn a_stopwatch_never_goes_back(from: i64, one: u64, other: u64)
    requires one <= other,
    ensures counted(from, one) <= counted(from, other),
{
}


}
