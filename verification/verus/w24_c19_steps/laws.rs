//! Composition laws for replay, resampling, retirement, change images and Arrow charges.

use crate::{analytics_step as scratch, retirement_seals_step as seals, series_resample_step as sample,
    transition_step as image, unexplained_step as replay};
use vstd::prelude::*;

verus! {

proof fn duplicates_never_displace_a_record(len: usize, limit: usize)
    ensures replay::recorded(true, len, limit) == replay::Admission::Duplicate,
{
}

proof fn absent_kinds_and_full_counters_never_advance(total: u64, present: bool)
    ensures
        replay::counted(total, false) == total,
        replay::counted(u64::MAX, present) == u64::MAX,
        total <= replay::counted(total, present) <= u64::MAX,
{
}

proof fn only_an_observation_has_both_timestamps(at: i64, instant: i64)
    ensures
        (sample::left(at, instant) is Some && sample::right(at, instant) is Some)
            <==> sample::distance(instant, at) == 0,
{
}

proof fn interpolation_partitions_the_interval(start: i64, at: i64, end: i64)
    requires start < at < end,
    ensures
        sample::distance(start, at) > 0,
        sample::distance(at, end) > 0,
        sample::distance(start, at) + sample::distance(at, end) == sample::distance(start, end),
{
}

proof fn a_second_visit_stops(mark: Option<seals::Mark>, reason: seals::Reason)
    ensures seals::known(Some(seals::joined(mark, reason)), reason),
{
}

proof fn loss_and_wait_commute(mark: Option<seals::Mark>)
    ensures
        seals::joined(Some(seals::joined(mark, seals::Reason::Wait)), seals::Reason::Loss)
            == seals::joined(Some(seals::joined(mark, seals::Reason::Loss)), seals::Reason::Wait),
        seals::joined(Some(seals::joined(mark, seals::Reason::Wait)), seals::Reason::Loss) == seals::Mark::Both,
{
}

proof fn binding_a_selected_scalar_requires_its_place_and_bits(
    table: bool, place: bool, projection: bool, shape: bool, clear: bool, nan: bool,
)
    requires image::selected(table, place, projection), image::bound(shape, clear), image::preserved(nan),
    ensures place && shape && clear && !nan,
{
}

proof fn a_range_reserves_both_endpoints(entry: usize, low: usize, high: usize)
    ensures
        scratch::range_bytes(entry, low, high) >= scratch::capped(256 + low + high),
        scratch::range_bytes(entry, low, high) >= scratch::capped(257 + 2 * entry),
{
}

proof fn splitting_a_saturating_charge_preserves_the_total(a: usize, b: usize, c: usize)
    ensures scratch::capped(scratch::capped(a + b) + c) == scratch::capped(a + b + c),
{
}

}
