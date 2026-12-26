//! Composition laws for the decisions used by the five production callers.

use crate::{
    database_end_step,
    pool_step::{self, EndCause, EndFields},
    expiry_carries_step, flight_step, lineage_masks_step, point_settling_step,
};
use vstd::prelude::*;

verus! {

/// Both checks use the captured mark. An unread second sample cannot confirm the first.
fn recorded_masks_survive_only_an_unchanged_refresh(
    mark: u64, unreflected: Option<u64>, pending: Result<bool, u8>, now: Option<u64>,
) {
    let ancestors = |_mark: u64| -> (r: Result<bool, u8>) ensures r == pending { pending };
    match lineage_masks_step::begin_refresh(mark, unreflected, ancestors) {
        Err(error) => { assert(unreflected is None && pending == Err::<bool, u8>(error)); },
        Ok(None) => { assert(unreflected is Some || pending == Ok::<bool, u8>(true)); },
        Ok(Some(refresh)) => {
            let same = |captured: u64| -> (r: Option<bool>)
                ensures r == (match now { Some(current) => Some(current == captured), None => None::<bool> })
            {
                match now { Some(current) => Some(current == captured), None => None }
            };
            let confirmed = refresh.confirms(same);
            assert(unreflected is None && pending == Ok::<bool, u8>(false));
            assert(confirmed == (now == Some(mark)));
        },
    }
}

fn settled_mask_never_hides_a_loss(shorter: Option<u64>, gone: u64, unread: u64) {
    let retry = lineage_masks_step::retry_prefix(shorter, unread);
    let incident = lineage_masks_step::loses_counts(gone, unread);
    assert(retry is Some ==> shorter == retry && unread > 0);
    assert(retry is None && unread > 0 ==> shorter is None && incident);
    assert(!incident ==> retry is None && gone == 0 && unread == 0);
}

/// A record waits for the same deadline in whichever order its erases are read.
proof fn the_first_deadline_ignores_the_order_of_erases(held: Option<i64>, one: i64, other: i64)
    ensures
        lineage_masks_step::earliest(Some(lineage_masks_step::earliest(held, one)), other)
            == lineage_masks_step::earliest(Some(lineage_masks_step::earliest(held, other)), one),
{
}

/// No later erase puts off the deadline of a record.
proof fn no_erase_relaxes_a_deadline(held: i64, next: i64)
    ensures lineage_masks_step::earliest(Some(held), next) <= held,
{
}

/// An issuer that is no ancestor never comes before one that is.
proof fn an_ancestor_comes_before_a_stranger(place: usize)
    ensures lineage_masks_step::rank_of(Some(place)) <= lineage_masks_step::rank_of(None),
{
}
/// Exactly one coordinate is later, unless both name the same cut.
fn two_coordinates_are_ordered(a: (i64, u64), b: (i64, u64)) -> (out: (bool, bool))
    ensures out.0 || out.1, (out.0 && out.1) == (a == b),
{
    (expiry_carries_step::included(a, b), expiry_carries_step::included(b, a))
}

fn an_earlier_cut_reads_no_more(at: (i64, u64), early: (i64, u64), late: (i64, u64)) -> (out: (bool, bool))
    requires early.0 < late.0 || (early.0 == late.0 && early.1 <= late.1),
    ensures out.0 ==> out.1,
{
    (expiry_carries_step::included(at, early), expiry_carries_step::included(at, late))
}

fn an_origin_survives_its_checkpoint(origin: Option<(u32, u64)>) -> (out: Result<Option<(u32, u64)>, ()>)
    ensures out == Ok(origin),
{
    let (giver, version) = expiry_carries_step::write_origin(origin);
    let out = expiry_carries_step::read_origin(giver, version);
    proof {
        match out {
            Err(()) => {}
            Ok(None) => {}
            Ok(Some((g, v))) => {}
        }
    }
    out
}

fn a_boundary_ignores_the_order_of_admissions(held: Option<i64>, a: i64, b: i64) -> (out: (i64, i64))
    ensures out.0 == out.1, out.0 <= a, out.0 <= b,
{
    let left = expiry_carries_step::boundary(held, a);
    let right = expiry_carries_step::boundary(held, b);
    (expiry_carries_step::boundary(Some(left), b), expiry_carries_step::boundary(Some(right), a))
}

/// M59: an encoded statement has the expected framing and the entire cause survives.
fn a_written_cause_is_read_again<T, O, D, C>(cause: EndCause<T, O, D, C>)
    -> (out: (bool, bool, bool, Option<EndCause<T, O, D, C>>))
    ensures out == (true, true, false, Some(cause)),
{
    let count = database_end_step::statement_items();
    let shared = database_end_step::shared_cut_items();
    let statement_ok = database_end_step::is_statement(count);
    let cut_ok = database_end_step::is_shared_cut(shared);
    let mistaken = database_end_step::is_statement(shared);
    let read = pool_step::read_end(pool_step::write_end(cause));
    (statement_ok, cut_ok, mistaken, read)
}

/// Every accepted cause consumes exactly its own fields, including any optional facts.
fn a_read_cause_has_its_own_facts<T, O, D, C>(wire: EndFields<T, O, D, C>)
    -> (out: Option<EndFields<T, O, D, C>>)
    ensures out == (if pool_step::end_shape(wire) { Some(wire) } else { None }),
{
    match pool_step::read_end(wire) {
        Some(cause) => Some(pool_step::write_end(cause)),
        None => None,
    }
}

/// A flat candidate needs a complete current message and its own schema entry.
fn dictionary_column_count(v5: bool, delta: bool, named: Option<i64>, requested: i64, flat: bool) {
    let whole = flight_step::whole_dictionary(v5, delta);
    let matched = flight_step::names_dictionary(named, requested);
    let columns = flight_step::flat_columns(None, whole && matched && flat);
    assert(columns == if v5 && !delta && named == Some(requested) && flat { Some(1usize) } else { None });
}

/// A longer body, header or buffer never lowers what a message is charged.
proof fn a_charge_grows_with_its_bytes(one: int, other: int)
    requires 0 <= one <= other, flight_step::counted(other) is Some,
    ensures
        flight_step::counted(one) is Some,
        flight_step::counted(one)->0 <= flight_step::counted(other)->0,
{
}

/// A column with a row needs more than one offset, and a column without one needs none.
proof fn a_row_has_two_offsets(rows: usize, width: usize)
    ensures
        rows == 0 ==> flight_step::offsets_bytes(rows, width) == 0,
        rows > 0 ==> flight_step::offsets_bytes(rows, width) >= 2 * width,
{
    if rows > 0 {
        assert((rows + 1) * width >= 2 * width) by (nonlinear_arith) requires rows > 0, width >= 0;
    }
}

/// A read whose system time ends later leaves no page unread that an earlier one takes.
proof fn a_later_read_takes_every_page_of_an_earlier_one(times: Option<(i64, bool)>, earlier: i64, later: i64)
    requires earlier <= later, point_settling_step::counted(times, earlier),
    ensures point_settling_step::counted(times, later),
{
}

/// A page that may hold an erase is read at every cut.
proof fn an_erase_counts_at_every_cut(from: i64, upper: i64)
    ensures point_settling_step::counted(Some((from, true)), upper),
{
}

}
