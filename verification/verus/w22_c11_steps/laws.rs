//! Consequences of composing the decisions made by the production callers.

use crate::{deadlines_step, erase_seal_step, pool_feed_step, root_step, sources_step};
use crate::contributions::{Contributions, components_fit};
use crate::union_cost_step::{ComponentChange, stage_component};
use crate::union_step::{apply_count, retained_charge};
use vstd::prelude::*;

verus! {

/// Storing the key as well as the value can only raise the reservation, even at saturation.
fn retaining_a_key_never_reduces_the_charge(key: usize, value: usize) {
    let prepaid = retained_charge(0, value);
    let whole = retained_charge(key, value);
    assert(prepaid <= whole);
    assert(key <= whole && value <= whole);
}

/// A repeated leaf increments the count or overflows, without reserving a second entry.
fn the_same_component_is_never_charged_twice(initial: Contributions, next: Contributions) {
    let mut growth = 0usize;
    let first = stage_component(None, initial, &mut growth);
    assert(first is Insert);
    assert(growth == 1);
    if let ComponentChange::Insert(previous) = first {
        let second = stage_component(Some(previous), next, &mut growth);
        assert(growth == 1);
        assert(!(second is Insert));
        assert((second is Overflow) == (initial.count() + next.count() > u64::MAX));
        if let ComponentChange::Increment(total) = second {
            assert(total.count() == initial.count() + next.count());
        }
    }
}

/// After any prefix, admitting one new key leaves room for the enclosing collection.
/// Even a saturated prefix must not get a fresh allowance.
fn a_new_component_consumes_one_place(held: usize, prefix: usize, limit: usize, incoming: Contributions) {
    let mut growth = prefix;
    let change = stage_component(None, incoming, &mut growth);
    let fits = components_fit(held, growth, limit);
    assert(change is Insert);
    assert(fits == (held + prefix + 2 <= limit));
}

/// One canonical leaf across row edits. A refused operation leaves its multiplicity unchanged.
spec fn contributors(edits: Seq<bool>, n: nat) -> int
    recommends n <= edits.len(),
    decreases n,
{
    if n == 0 { 0 }
    else {
        let prior = contributors(edits, (n - 1) as nat);
        if edits[n - 1] {
            if prior == u64::MAX { prior } else { prior + 1 }
        } else if prior == 0 { 0 } else { prior - 1 }
    }
}

/// Every prefix gives the same answer whether a contributor was retained, removed or added again.
/// The caller supplies one edit per row containing this canonical leaf.
fn leaf_history(edits: &[bool]) {
    let mut at = 0usize;
    let mut held: Option<Contributions> = None;
    while at < edits.len()
        invariant
            at <= edits@.len(),
            0 <= contributors(edits@, at as nat) <= u64::MAX,
            (held is None) == (contributors(edits@, at as nat) == 0),
            held matches Some(total) ==> total.count() == contributors(edits@, at as nat),
        decreases edits@.len() - at,
    {
        let ghost prior = contributors(edits@, at as nat);
        if edits[at] {
            let mut growth = 0usize;
            let change = stage_component(held, Contributions::one(), &mut growth);
            assert((growth == 1) == (prior == 0));
            assert((change is Overflow) == (prior == u64::MAX));
            match change {
                ComponentChange::Insert(total) => held = Some(total),
                ComponentChange::Increment(total) => held = Some(total),
                ComponentChange::Overflow => {},
            }
        } else if let Some(before) = held {
            held = before.retracted();
            assert((held is None) == (prior == 1));
        }
        at += 1;
    }
}

/// Regrouping three partial unions preserves both the overflow decision and the surviving count.
fn partition_order(first: Contributions, middle: Contributions, last: Contributions) {
    let left = match apply_count(Some(first), middle) {
        Some(pair) => apply_count(Some(pair), last),
        None => None,
    };
    let right = match apply_count(Some(last), middle) {
        Some(pair) => apply_count(Some(pair), first),
        None => None,
    };
    let ghost sum = first.count() + middle.count() + last.count();
    assert((left is None) == (sum > u64::MAX));
    assert((right is None) == (sum > u64::MAX));
    if let Some(a) = left {
        if let Some(b) = right {
            assert(a.count() == sum && b.count() == sum);
        }
    }
}

proof fn a_root_keeps_the_whole_certified_cut(
    image: u128, lost: u128, binding: bool, database: bool, version: u64, bound: u64,
    time: i64, certified: i64, filtered: bool,
)
    requires root_step::admissible(root_step::source_matches_spec(image, lost), binding,
        root_step::whole_point(root_step::exact_cut(
            root_step::same_basis_spec(database, version, bound), time, certified,
        ), filtered)),
    ensures image == lost, binding, database, version == bound, time == certified, !filtered,
{
}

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

proof fn an_explicit_erase_reads_before_cancelling_the_last_version(erased: usize, elapsed: bool)
    requires erased > 0,
    ensures
        deadlines_step::plan(true, false, erased) == deadlines_step::HistoryRead::Read,
        deadlines_step::cancelled(deadlines_step::gone(erased, false), elapsed),
        deadlines_step::cancelled(deadlines_step::gone(erased, true), elapsed) == elapsed,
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

/// A failed read cannot establish absence or suppress a later opening.
fn unheld_sweep(head: u64, told: bool) {
    let failed = pool_feed_step::first_read::<u64, ()>(Err(()), told);
    let empty = pool_feed_step::first_read::<u64, ()>(Ok(None), told);
    let opened = pool_feed_step::first_read::<u64, ()>(Ok(Some(head)), told);
    assert(failed is Retry);
    assert((empty is Missing) <==> !told);
    assert(opened == pool_feed_step::FirstRead::Open(head));
}

/// No cursor supplied by the request can start with an unchecked read.
/// A checked absence can only be reported to a subscriber that asked for that id.
fn resumed_sweep(ended: Option<bool>, absent: bool, requested: bool) {
    let follows = pool_feed_step::can_advance(ended);
    let checks = pool_feed_step::needs_proof(Some(false));
    let missing = pool_feed_step::report_missing(absent, requested);
    assert((follows && checks && missing) <==> (ended != Some(true) && absent && requested));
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
