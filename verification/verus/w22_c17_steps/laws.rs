//! Composition of the decisions used by the six production callers.

use crate::{column_step, coverage_step, generation_floor_step, keeper_releases_step, purge_step, store_step};
use vstd::prelude::*;

verus! {

/// Even with equal log coordinates, the discharge and every word of a disposal survive framing.
fn purge_discharge_positions(at: u64, end: u64) {
    use crate::purge_step::Member;
    let rewritten = purge_step::discharge(Some(Member::Rewritten(at)));
    let clear = purge_step::discharge(Some(Member::Clear(at)));
    let covered = purge_step::discharge(Some(Member::Covered(at)));
    let disposed = purge_step::discharge(Some(Member::Disposed { issuer: at, terminal: end }));
    assert(rewritten.0 != clear.0 && rewritten.0 != covered.0 && clear.0 != covered.0);
    assert(rewritten.1 == Some(at) && clear.1 == Some(at) && covered.1 == Some(at));
    assert(disposed.1 == Some(at) && disposed.2 == Some(end));
    assert(rewritten.2 is None && clear.2 is None && covered.2 is None);
}

proof fn appending_a_unit_preserves_framing(bytes: int)
    ensures generation_floor_step::complete(bytes) == generation_floor_step::complete(bytes + 40),
{
}

proof fn duplicate_protections_do_not_advance(key: Seq<u8>)
    requires key.len() == 32,
    ensures !generation_floor_step::earlier(key, key),
{
}

proof fn a_complete_seal_has_no_room_for_an_extra_digest_byte(items: u64, size: int)
    requires purge_step::seal_shape(items), purge_step::exact_tail(size, true),
    ensures
        !purge_step::seal_shape((items + 1) as u64),
        !purge_step::exact_tail(size + 1, true),
        !purge_step::exact_tail(size, false),
{
}

/// M59 at the CBOR field boundary. Names, signer version and the entire digest survive reopening.
fn purge_round_trip(activation: u64, cell: &str, pool: &str, digest: &[u8; 32]) {
    let items = purge_step::seal_items();
    let accepted = purge_step::is_seal(items);
    assert(accepted);
    let form = purge_step::seal_form(activation, cell, pool, digest);
    let result = purge_step::read_seal(form, true);
    assert(result is Some);
    if let Some(seal) = result {
        assert(seal.activation == activation && seal.cell@ == cell@ && seal.pool@ == pool@);
        assert(seal.receipt =~= *digest);
    }
}

/// M59 in reverse. No discarded suffix or substituted name can disappear on reissue.
fn purge_reencodes(items: u64, form: purge_step::Seal<'_, &[u8]>, finished: bool) {
    let accepted = purge_step::is_seal(items);
    let opened = purge_step::read_seal(form, finished);
    assert((accepted && (opened is Some)) <==> items == 4 && finished && form.receipt@.len() == 32);
    if accepted {
        if let Some(seal) = opened {
            let width = purge_step::seal_items();
            let again = purge_step::seal_form(seal.activation, seal.cell, seal.pool, &seal.receipt);
            assert(width == items && again.activation == form.activation);
            assert(again.cell@ == form.cell@ && again.pool@ == form.pool@ && again.receipt@ == form.receipt@);
        }
    }
}

fn purge_requires_the_signed_home(activation: u64, selected: u64, digest: [u8; 32], home: i32, attested: i32) {
    match purge_step::signed_receipt(activation, selected, digest) {
        Some(signed) => {
            assert(activation == selected);
            let strict = purge_step::check(signed, digest, Some(attested), home);
            let any = purge_step::check(signed, digest, None, home);
            assert(strict is Ok <==> home == attested);
            assert(any is Ok);
        },
        None => assert(activation != selected),
    }
}

fn changed_content_precedes_key_home(signed: [u8; 32], computed: [u8; 32], home: i32, required: Option<i32>)
    requires signed != computed,
{
    let refused = purge_step::check(signed, computed, required, home);
    assert(refused == Err(purge_step::Fault::Content));
}

proof fn absent_time_and_epoch_have_distinct_tags()
    ensures purge_step::mark(false) != purge_step::mark(true),
{
}

proof fn the_plain_string_oids_use_the_string_fallback(oid: u32)
    requires oid == 25 || oid == 1042 || oid == 1043,
    ensures
        column_step::column(oid) == column_step::Layout::Other,
        column_step::plain_text(oid, true),
{
}

proof fn float_arrays_keep_the_child_type_even_when_all_null(oid: u32, len: usize)
    requires oid == 1021 || oid == 1022,
    ensures
        column_step::column(oid) is Array,
        !column_step::erase_type(true, len, len),
{
}

proof fn either_invalid_digit_rejects_a_timer_byte(high: u8, low: u8)
    ensures (store_step::pair(high, low) is Some) <==>
        (store_step::digit(high) is Some && store_step::digit(low) is Some),
{
}

proof fn a_capital_letter_is_never_canonical(c: u8, other: u8)
    requires 65 <= c <= 70,
    ensures store_step::pair(c, other) is None, store_step::pair(other, c) is None,
{
}

fn changed_prefixes_preserve_the_release_cursor<D, K>(before: &[(D, K)], after: &[(D, K)])
    requires before@.len() > 0, after@.len() > 0, before@.last().1 == after@.last().1,
{
    let first = keeper_releases_step::last_attempted(before);
    let second = keeper_releases_step::last_attempted(after);
    assert(first is Some && first == second);
}

fn a_failed_last_release_advances_without_credit<D, K>(rows: &[(D, K)], settled: usize)
    requires settled < rows@.len(),
{
    let cursor = keeper_releases_step::last_attempted(rows);
    let credit = keeper_releases_step::credit(None);
    let total = keeper_releases_step::accumulate(settled, credit);
    let owed = keeper_releases_step::outstanding(rows.len(), total);
    assert(cursor matches Some(key) && *key == rows@.last().1);
    assert(owed matches Some(n) && n == rows@.len() - settled);
}

proof fn a_drop_incident_is_specific_to_its_end(end: u64, other: u64)
    requires other != end,
    ensures
        coverage_step::recorded(end, coverage_step::drop_position(Some(coverage_step::Ending::Drop(end)))),
        !coverage_step::recorded(other, coverage_step::drop_position(Some(coverage_step::Ending::Drop(end)))),
        !coverage_step::recorded(end, coverage_step::drop_position(Some(coverage_step::Ending::Other))),
{
}

/// A present tombstone settles the lookup even when it names no drop.
/// A matching retirement cannot then supply the missing drop.
fn a_tombstone_controls_the_incident(
    stone: Option<coverage_step::Ending>, retirement: Option<coverage_step::Ending>, incident: Option<u64>,
) {
    let end = match coverage_step::after_tombstone(stone) {
        coverage_step::Lookup::Resolved(answer) => answer,
        coverage_step::Lookup::Retirement => coverage_step::drop_end(retirement),
    };
    let excused = match end {
        Some(at) => coverage_step::incident_matches(at, incident),
        None => false,
    };
    assert(excused <==> (incident is Some && incident == coverage_step::drop_position(
        match stone { Some(_) => stone, None => retirement },
    )));
}

proof fn ordered_ranges_stay_ordered_across_a_middle_range(a: (u64, u64), b: (u64, u64), c: (u64, u64))
    requires coverage_step::in_order(a, b), coverage_step::in_order(b, c),
    ensures coverage_step::in_order(a, c),
{
}

}
