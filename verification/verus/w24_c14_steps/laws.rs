//! Composition of the production steps at their boundary cases.

use crate::{claim_step, position_step, record_reader_step, score_step, staged_step};
use vstd::prelude::*;

verus! {

proof fn absent_scoring_weight_is_the_fallback(bits: u64)
    ensures
        score_step::known_or(None, bits) == score_step::weighted(true, bits),
        score_step::weighted(false, score_step::known_or(None, bits)) == 0,
{
}

proof fn counting_reaches_and_stays_at_the_limit()
    ensures
        score_step::counted((u32::MAX - 1) as u32) == u32::MAX,
        score_step::counted(u32::MAX) == u32::MAX,
{
}

proof fn absent_fields_keep_the_kind_of_requirement(n: usize)
    ensures
        record_reader_step::checked::<u8>(None, Some(n)) == Err(record_reader_step::Failure::Width(n)),
        record_reader_step::checked::<u8>(None, None) == Err(record_reader_step::Failure::Missing),
{
}

proof fn a_read_of_no_rows_has_no_effect(held: Option<(usize, usize)>, limit: usize)
    ensures
        claim_step::precision(0usize, 0, limit) == None,
        claim_step::joined(held, Some((0usize, 0usize))) == claim_step::Merge::Keep,
{
}

proof fn database_reads_are_absorbing(read: Option<(usize, usize)>)
    ensures
        claim_step::joined(None, read) == claim_step::Merge::Keep,
        claim_step::joined(Some((0usize, 0usize)), None) == claim_step::Merge::Database,
{
}



proof fn consecutive_marker_reads_advance_to_distinct_ids(
    ids: Seq<u128>, start: usize, middle: usize, end: usize, first: u128, second: u128,
)
    requires staged_step::run(ids, start, middle, first), staged_step::run(ids, middle, end, second),
    ensures start < middle < end, first != second,
{
    assert(ids[middle as int] == second);
}

proof fn a_run_cannot_hide_a_different_marker(ids: Seq<u128>, start: usize, end: usize, id: u128, i: usize)
    requires staged_step::run(ids, start, end, id), start <= i < end,
    ensures staged_step::at(ids, i) == Some(id),
{
    assert(ids[i as int] == id);
}

proof fn partition_merge_is_associative(a: i64, b: i64, c: i64)
    ensures position_step::latest(position_step::latest(a, b), c)
        == position_step::latest(a, position_step::latest(b, c)),
{
}

proof fn a_tighter_cap_subsumes_a_looser_one(time: (i64, u32), low: (i64, u32), high: (i64, u32))
    requires position_step::within(low, high),
    ensures position_step::capped(Some((
        position_step::capped(Some((time, time)), (high, high)),
        position_step::capped(Some((time, time)), (high, high)),
    )), (low, low)) == position_step::capped(Some((time, time)), (low, low)),
{
}

}
