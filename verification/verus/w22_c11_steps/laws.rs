//! Consequences of composing the decisions made by the production callers.

use crate::{deadlines_step, erase_seal_step, pool_feed_step, root_step, sources_step};
use vstd::prelude::*;

verus! {

proof fn a_filtered_or_retimed_image_is_refused(source: bool, binding: bool, basis: bool,
    time: i64, certified: i64, filtered: bool)
    requires filtered || time != certified,
    ensures !root_step::admissible(source, binding,
        root_step::whole_point(root_step::exact_cut(basis, time, certified), filtered)),
{
}

proof fn a_retry_needs_both_birth_facts(matching: bool, empty: bool)
    requires root_step::retry(matching, empty),
    ensures !root_step::retry(!matching, empty), !root_step::retry(matching, !empty),
{
}

proof fn an_admitted_range_has_an_owner_and_a_first_entry(
    database: u128, tenure: u64, first: u64, end: u64, finite: bool,
)
    requires erase_seal_step::accepts_group(erase_seal_step::positioned(database, tenure),
        erase_seal_step::interval(first, end), finite),
    ensures database != 0, tenure > 0, first < end, finite,
{
}

proof fn no_target_only_seal_with_unregistered_sources(count: usize, owed: bool)
    requires count > 0,
    ensures !erase_seal_step::at_target(count, owed),
{
}

proof fn erasing_the_last_version_ends_every_slot(erased: usize, elapsed: bool)
    requires erased > 0,
    ensures deadlines_step::cancelled(deadlines_step::gone(erased, false), elapsed),
{
}

proof fn a_surviving_version_preserves_the_clock_decision(erased: usize, elapsed: bool)
    ensures deadlines_step::cancelled(deadlines_step::gone(erased, true), elapsed) == elapsed,
{
}

proof fn a_wider_spread_cannot_advance_a_sweep(now: i64, narrow: i64, wide: i64)
    requires narrow <= wide,
    ensures pool_feed_step::before(pool_feed_step::bounded(now - wide))
        <= pool_feed_step::before(pool_feed_step::bounded(now - narrow)),
{
}

proof fn a_retained_sample_prevents_resampling(empty: bool)
    requires pool_feed_step::keep_sample(empty),
    ensures !pool_feed_step::sample(Some(empty)),
{
}

proof fn a_file_lookup_populates_only_its_own_cache_entry(address: usize, other: usize, slot: usize)
    requires address != other,
    ensures sources_step::cached(sources_step::resolved(address, Some(slot)), address) == Some(slot),
        sources_step::cached(sources_step::resolved(address, Some(slot)), other) == None,
{
}

proof fn segment_order_cannot_change_the_row_count(rows: u64, a: u64, b: u64)
    ensures sources_step::total(sources_step::total(rows as int, a as int), b as int)
        == sources_step::total(sources_step::total(rows as int, b as int), a as int),
{
}

}
