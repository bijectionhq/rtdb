//! Composition of the production steps at the boundaries between calls.

use crate::contributions::{Contributions, components_fit};
use crate::{erasure_step, format_step, restoration_step, source_step, top_k_step, union_step};
use std::cmp::Ordering;
use vstd::prelude::*;

verus! {

fn worker_preserves_null_and_zero(word: Option<u64>) -> (restored: Option<u64>)
    ensures restored == word,
{
    let (bits, is_null) = top_k_step::pack_word(word);
    top_k_step::unpack_word(bits, is_null)
}

/// All comparisons within an admitted batch break ties by original input position.
fn worker_order_is_arrival_order(base: u64, rows: u64, first: u32, second: u32)
    requires first < second < rows,
{
    if let Some(end) = top_k_step::next_arrival(base, rows) {
        let left = top_k_step::occurrence(base, first);
        let right = top_k_step::occurrence(base, second);
        assert(base <= left < right < end);
    }
}

/// A differing cell wins over any later key and either arrival order.
/// At zero this covers unequal suffixes beneath the same first word.
fn first_difference_decides(
    keys: usize, complete: bool, at: usize, difference: Ordering, later: Ordering, left: u64, right: u64,
)
    requires at < keys, at > 0 || !complete, difference != Ordering::Equal,
{
    let cell = |i: usize| -> (answer: Ordering)
        ensures answer == (if i < at { Ordering::Equal } else if i == at { difference } else { later })
    {
        if i < at { Ordering::Equal } else if i == at { difference } else { later }
    };
    let chosen = top_k_step::compare_row(Ordering::Equal, complete, keys, left, right, cell);
    assert forall|end: usize| #[trigger] top_k_step::tied_prefix(cell, complete, end) implies end <= at by {
        if at < end {
            assert(call_ensures(cell, (at,), Ordering::Equal));
        }
    }
    assert forall|i: usize| i <= at && #[trigger] call_ensures(cell, (i,), chosen)
        && chosen != Ordering::Equal implies chosen == difference by {}
    assert(chosen == difference);
}

/// A worker comparing an earlier cutoff to a later equal key must discard the later row.
fn full_tie_keeps_the_earlier_occurrence(
    keys: usize, complete: bool, base: u64, rows: u64, early: u32, late: u32,
)
    requires keys > 0, early < late < rows,
{
    if let Some(_end) = top_k_step::next_arrival(base, rows) {
        let first = top_k_step::occurrence(base, early);
        let last = top_k_step::occurrence(base, late);
        let equal = |_i: usize| -> (answer: Ordering) ensures answer == Ordering::Equal { Ordering::Equal };
        let order = top_k_step::compare_row(Ordering::Equal, complete, keys, first, last, equal);
        let keep = top_k_step::worker_keeps(Some(order));
        assert(order == Ordering::Less && !keep);
    }
}

/// Retained rows are a subset of admitted rows and each live source has at least one.
fn retention_stays_below_arrival(live: usize, rows: usize, bytes: usize, seen: u64, length: usize, charge: usize)
    requires live <= rows <= seen, length > 0,
{
    if let Some(end) = top_k_step::next_arrival(seen, length as u64) {
        if end <= usize::MAX as u64 {
            let (sources, held, estimate) = top_k_step::retained(live, rows, bytes, length, charge);
            assert(sources <= held <= end);
            assert(estimate >= bytes && estimate >= charge);
        }
    }
}

/// Intervening pages cannot change which dense slot a second survivor refers to.
fn gathering_a_source_twice(first: usize, later: usize)
    requires first < later,
{
    let (saved, append) = top_k_step::gather_slot(usize::MAX, first);
    let (reused, again) = top_k_step::gather_slot(saved, later);
    assert(append && !again && reused == first);
}

/// A successful resize leaves room for every source to become vacant, including the incoming page.
fn one_spare_per_source(capacity: usize, free: usize, limit: usize, width: usize)
    requires free <= capacity, capacity <= limit, limit < usize::MAX,
{
    let target = top_k_step::source_room(capacity, limit);
    assert(target is Some);
    if let Some((slots, spares, bytes)) = top_k_step::source_growth(capacity, free, target.unwrap(), width) {
        assert(capacity < capacity + slots <= limit + 1);
        assert(free + spares == capacity + slots);
        assert(bytes == slots * width);
    }
}

fn one_retraction_undoes_one_contribution(retained: Option<Contributions>) {
    let staged = union_step::apply_count(retained, Contributions::one());
    if let Some(total) = staged {
        let remaining = total.retracted();
        match retained {
            None => { assert(remaining is None); },
            Some(before) => {
                assert(before.count() >= 1);
                assert(remaining is Some);
                let survivor = remaining.unwrap();
                assert(survivor.count() == before.count());
            },
        }
    }
}

fn one_new_leaf_uses_one_component(retained: usize, limit: usize) {
    let leaf = union_step::leaf_fits(retained, limit);
    let merge = components_fit(retained, 1, limit);
    assert(leaf == merge);
    assert(leaf == (retained + 2 <= limit));
}

proof fn adjacent_buckets_do_not_share_a_cut(start: i64, width: u64, next: i64, time: i64, end: Option<i64>)
    requires source_step::bound(start, width) == Some(next), source_step::covers(next, end, time),
    ensures !source_step::covers(start, source_step::bound(start, width), time),
{
}

proof fn every_representable_window_includes_its_start(start: i64, width: u64)
    requires 0 < width <= i64::MAX, start + width <= i64::MAX,
    ensures source_step::covers(start, source_step::bound(start, width), start),
{
}

proof fn keyring_layout_reads_back(objects: u8, pages: u8, expected_objects: u8, expected_pages: u8)
    ensures format_step::accepts(format_step::layout(objects, pages), expected_objects, expected_pages)
        <==> (objects == expected_objects && pages == expected_pages),
{
}

proof fn keyring_header_reads_back(n: u32)
    ensures format_step::version(format_step::header(n).0, format_step::header(n).1,
        format_step::header(n).2, format_step::header(n).3) == n,
{
    assert(((((n >> 24u32) as u8 as u32) << 24u32)
        | (((n >> 16u32) as u8 as u32) << 16u32)
        | (((n >> 8u32) as u8 as u32) << 8u32)
        | (n as u8 as u32)) == n) by (bit_vector);
}

proof fn a_matching_unit_never_revives_a_drop(generation: u64, earlier: bool, later: bool)
    ensures erasure_step::attached_spec(erasure_step::attached_spec(earlier, true), later),
        erasure_step::active_generation_spec(Some((generation, true))) == None,
{
}

fn a_prior_put_neither_uses_the_new_definition_nor_takes_the_delete_origin(
    definition: Option<u64>, version: u64, written: u64,
)
    requires 0 < version, written < version,
{
    let image = erasure_step::put_definition(true, definition);
    let known = erasure_step::carrier_origin(Some(Some(written)), version);
    let unknown = erasure_step::carrier_origin(Some(None), version);
    let delete = erasure_step::carrier_origin(None, version);
    assert(image is None && known < delete && unknown < delete);
}

proof fn replay_fills_only_a_missing_copy(db: u128, child: u128, dependency: Option<u64>, recorded: bool)
    requires db != child,
    ensures restoration_step::order_flags(db, Some(child), dependency) == Some((dependency is Some, true)),
        restoration_step::fill(recorded, true) == !recorded,
        !restoration_step::fill(recorded || restoration_step::fill(recorded, true), true),
{
}



}
