//! Composition laws for the production decisions.

use crate::{authentication_step as auth, count_contributors_step as count, decimal_patch, join_statistics_step as join, meter_step as meter};
use crate::regex_step as regex;
use vstd::prelude::*;

verus! {

/// A four-byte replacement at the slot ends exactly four bytes beyond the encoded displacement.
fn slot_and_parameter_compose(base: usize, delta: u16) -> (end: usize)
    requires delta > 0, base + delta + 4 <= usize::MAX,
    ensures end == base + delta + 4,
{
    let slot = match decimal_patch::position(base, delta) {
        Ok(pos) => pos,
        Err(_) => { assert(false); return 0; },
    };
    assert(slot == base + delta);
    match decimal_patch::end(slot, usize::MAX) {
        Ok(stop) => stop,
        Err(_) => { assert(false); 0 },
    }
}

/// M59: the precision and scale words read back independently in either physical slot order.
fn decimal_words_round_trip(bytes: &mut [u8], p: usize, s: usize, precision: [u8; 4], scale: [u8; 4])
    requires
        p + 4 <= old(bytes)@.len(), s + 4 <= old(bytes)@.len(),
        p + 4 <= s || s + 4 <= p,
    ensures
        final(bytes)@.len() == old(bytes)@.len(),
        final(bytes)@.subrange(p as int, p + 4) == precision@,
        final(bytes)@.subrange(s as int, s + 4) == scale@,
        forall|i: int| 0 <= i < old(bytes)@.len() && (i < p || i >= p + 4) && (i < s || i >= s + 4)
            ==> #[trigger] final(bytes)@[i] == old(bytes)@[i],
{
    let first = decimal_patch::write(bytes, p, precision);
    assert(first is Ok);
    let ghost after_precision = bytes@;
    let second = decimal_patch::write(bytes, s, scale);
    assert(second is Ok);
    assert(bytes@.subrange(p as int, p + 4) =~= after_precision.subrange(p as int, p + 4));
}

/// M59. Reopening the patched schema by its new root preserves both decimal parameter slots.
fn decimal_root_preserves_words(bytes: &mut [u8], p: usize, s: usize, precision: [u8; 4], scale: [u8; 4], root: [u8; 4])
    requires
        4 <= p, 4 <= s, p + 4 <= old(bytes)@.len(), s + 4 <= old(bytes)@.len(),
        p + 4 <= s || s + 4 <= p,
    ensures
        final(bytes)@.subrange(0, 4) == root@,
        final(bytes)@.subrange(p as int, p + 4) == precision@,
        final(bytes)@.subrange(s as int, s + 4) == scale@,
{
    decimal_words_round_trip(bytes, p, s, precision, scale);
    let ghost patched = bytes@;
    let rebased = crate::ipc_decimal_step::write_root(bytes, root);
    assert(rebased is Some);
    assert(bytes@.subrange(p as int, p + 4) =~= patched.subrange(p as int, p + 4));
    assert(bytes@.subrange(s as int, s + 4) =~= patched.subrange(s as int, s + 4));
}

/// Empty partitions cannot undo evidence for a table, even when it has zero rows.
proof fn empty_partition_preserves_evidence(known: bool, flushed: Option<i64>, live: i64)
    ensures join::evidence(join::evidence(known, flushed, live), None, 0)
        == join::evidence(known, flushed, live),
{
}

/// Clamping a recorded estimate again leaves the same estimate.
proof fn stable_distinct_count(n: u64, rows: u64)
    ensures
        join::bounded(join::bounded(n, rows), rows) == join::bounded(n, rows),
        1 <= join::bounded(n, rows) <= join::positive(rows),
{
}

/// If a larger descriptor fits, so does the descriptor before appending the label.
proof fn smaller_registration_fits(labels: usize, added: usize, retained: usize)
    requires meter::fits(meter::descriptor_bytes(labels + added, retained as int)) is Some,
    ensures meter::fits(meter::descriptor_bytes(labels as int, retained as int)) is Some,
{
}

/// Adding a second query invalidates every admitted redemption.
proof fn redemption_is_exclusive(counts: usize, exact: bool)
    requires count::admitted(counts, exact, true),
    ensures count::eligible(counts, exact), !count::admitted(2, exact, true),
{
}

/// Once a grant is present, the next role cannot grant the same database.
proof fn merging_consumes_the_database(blanket: bool, wildcard: bool)
    requires auth::can_merge(false, blanket, wildcard),
    ensures !auth::can_merge(true, blanket, wildcard), !blanket, !wildcard,
{
}

/// Even a literal percent in the input cannot make a percent token a single-byte match.
proof fn like_actions_are_disjoint(token: u8, byte: u8)
    requires regex::percent_spec(token),
    ensures !regex::consumes_spec(token, byte),
{
}

/// A retry keeps the pattern offset fixed and advances the candidate end by exactly one byte.
proof fn retry_advances(end: usize, after: usize)
    requires end < usize::MAX,
    ensures regex::retry(Some((end, after))) matches Some(state)
        && state.0 == end + 1 && state.1 == after && state.2 == Some((state.0, after)),
{
}

}
