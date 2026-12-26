//! Composition of the production steps at their boundary cases.

use crate::{claim_step, point_evidence, position_step, record_reader_step, retirement_fields, score_step, staged_step};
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

/// Missing operands cannot reset counts, including between repeated occurrences.
fn interleaved_occurrences(mut counts: Vec<u32>, term: usize, other: usize)
    requires term < counts@.len(), other < counts@.len(), term != other,
{
    let ghost before = counts@;
    score_step::exact_count(&mut counts, Some(term));
    score_step::exact_count(&mut counts, None);
    score_step::exact_count(&mut counts, Some(other));
    score_step::exact_count(&mut counts, Some(term));
    let ghost first = score_step::counted(before[term as int]) as u32;
    assert(counts@[term as int] == score_step::counted(first));
    assert(counts@[other as int] == score_step::counted(before[other as int]));
    assert(forall|i: int| 0 <= i < before.len() && i != term && i != other ==>
        #[trigger] counts@[i] == before[i]);
}

proof fn absent_fields_keep_the_kind_of_requirement(n: usize)
    ensures
        record_reader_step::checked::<u8>(None, Some(n)) == Err(record_reader_step::Failure::Width(n)),
        record_reader_step::checked::<u8>(None, None) == Err(record_reader_step::Failure::Missing),
{
}

/// M59. Capability-only retirements and configured revisions are disjoint, including revision zero.
fn retirement_policy_round_trip<D>(policy: Option<(D, u64)>) {
    let (digest, version) = retirement_fields::write_policy(policy);
    let read = retirement_fields::read_policy(digest, version);
    assert(read == Ok(policy));
}

fn retirement_policy_canonical<D>(digest: Option<D>, version: Option<u64>) {
    let read = retirement_fields::read_policy(digest, version);
    assert(read is Err <==> (digest is Some) != (version is Some));
    if let Ok(revision) = read {
        let written = retirement_fields::write_policy(revision);
        assert(written == (digest, version));
    }
}

/// The three lane coordinates cross the same required-field decision as the snapshot reader.
fn retirement_lane_round_trip(start: u32, layout: u64, revised: u64) {
    let (s, g, r) = retirement_fields::write_lane(start, layout, revised);
    let read = retirement_fields::read_lane(
        record_reader_step::required(s), record_reader_step::required(g), record_reader_step::required(r),
    );
    assert(read == Ok((start, layout, revised)));
}

fn retirement_lane_canonical(s: Option<u32>, g: Option<u64>, r: Option<u64>) {
    let read = retirement_fields::read_lane(
        record_reader_step::required(s), record_reader_step::required(g), record_reader_step::required(r),
    );
    assert(read is Ok <==> s is Some && g is Some && r is Some);
    if let Ok((start, layout, revised)) = read {
        let written = retirement_fields::write_lane(start, layout, revised);
        assert(written == (s, g, r));
    }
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

/// Eviction commutes with any fitting insertion and gives back exactly the resident charge.
fn evicting_a_route_preserves_room(pool: usize, held: usize, evicted: usize, incoming: usize)
    requires evicted <= held,
{
    let remaining = point_evidence::released(held, evicted);
    let room = point_evidence::after_insertion(pool, remaining, incoming);
    if let Some(total) = point_evidence::after_insertion(pool, held, incoming) {
        let after = point_evidence::released(total, evicted);
        assert(room == Some(after));
        assert(after + evicted == total);
    }
}

/// A learned route is affordable in an empty cache.
/// Publishing and then removing it restores the prior byte total.
fn the_cache_never_exceeds_its_pool_share(pool: usize, held: usize, rows: usize) {
    if let Some(charge) = point_evidence::learning_charge(pool, rows) {
        let alone = point_evidence::after_insertion(pool, 0, charge);
        assert(alone == Some(charge));
        if let Some(total) = point_evidence::after_insertion(pool, held, charge) {
            assert(total <= pool / 64 && total <= 4_194_304);
            let restored = point_evidence::released(total, charge);
            assert(restored == held);
        }
    }
}

/// The same closure read gives both passes the same answer and keeps the original binding coordinates.
fn bound_and_plain_agree(mutation: u32, index: u32, unit: u64, read: Result<bool, u64>) {
    let plain = staged_step::closed_reference(unit, read);
    let bound = staged_step::closed_reference(((mutation, index), unit), read);
    match plain {
        Err(error) => { assert(bound == Err(error)); }
        Ok(None) => { assert(bound == Ok(None)); }
        Ok(Some(closed)) => { assert(bound == Ok(Some(((mutation, index), closed)))); }
    }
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
