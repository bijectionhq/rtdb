//! Composition laws for the decisions used by the production callers.

use vstd::prelude::*;
use crate::{arguments_step, backfill_span, backfill_step, comparison, due_step, id_step, receipt_step, replay_step};

verus! {

/// A rewind cannot substitute the marker's physical log position for its version.
fn restore_coordinates(
    source: u64, lsn: u64, signed: (u64, u64, Option<i64>), restored: (u64, u64, Option<i64>),
    surviving: (u64, Option<i64>), marker: (Option<u64>, Option<i64>),
) {
    let batch = receipt_step::marker_batch(source, lsn, lsn, source, lsn, 32, true, true);
    let versions = receipt_step::marker_versions(signed, restored, surviving, marker);
    assert(batch ==> source < lsn);
    assert(batch && versions && lsn != signed.1 ==> marker.0 != Some(lsn) && restored.1 != lsn);
    assert(versions ==> surviving.1 == marker.1 && surviving.1 == restored.2);
}

/// Only a completed comparison yields a verdict, including disagreement.
fn replays_keep_failures_out_of_the_answer_cache(result: Result<bool, u64>) {
    let pending = comparison::Read::Requested(0u64);
    let absent = comparison::answer(&pending);
    assert(absent is None);
    match comparison::finish::<u64, u64>(result) {
        Ok(read) => {
            let answer = comparison::answer(&read);
            assert(result matches Ok(agrees) && answer == Some(agrees));
        },
        Err(reason) => assert(result == Err::<bool, u64>(reason)),
    }
}

/// Reserving one row charges exactly its slots regardless of how many later rows the batch holds.
fn first_row_charge_ignores_later_rows(rows: usize, count: usize, width: usize) {
    let first = arguments_step::first_row_charge(rows, count, width);
    let single = arguments_step::first_row_charge(1, count, width);
    assert(rows > 0 ==> first == single);
    assert(rows == 0 ==> first is Empty);
    assert(single is Overflow <==> count * width > usize::MAX);
}

/// A retained type list charges the same slots as a row plus its fixed overhead.
/// Either the product or the subsequent addition can overflow.
fn both_counts_agree_on_what_has_an_address(count: usize, width: usize) {
    let row = arguments_step::all_of(count, width);
    let list = arguments_step::list_bytes(count, width);
    let charged = match row {
        None => None,
        Some(bytes) => arguments_step::plus(bytes, 256),
    };
    assert(list == charged);
}

/// One retained type estimate is added to the spare storage without charging the occupied slots twice.
fn retained_type_storage(capacity: usize, used: usize, width: usize, retained: usize) -> (out: Option<usize>)
    requires used <= capacity,
    ensures
        out is Some <==> (capacity - used) * width + 256 + retained <= usize::MAX,
        out matches Some(total) ==> total == (capacity - used) * width + 256 + retained,
{
    let spare = arguments_step::spare_places(capacity, used);
    assert(spare == capacity - used);
    let Some(base) = arguments_step::list_bytes(spare, width) else { return None };
    arguments_step::plus(base, retained)
}

/// A payload that already overflows the reservation cannot fit with either framing charge.
fn a_refused_charge_stays_refused(held: usize, size: usize, value: usize) {
    let payload = arguments_step::plus(held, size);
    let field = arguments_step::with_field(held, size);
    let entry = arguments_step::with_entry(held, size, value);
    assert(payload is None ==> (field is None && entry is None));
}

fn a_comparison_has_no_first_side(left: backfill_step::Operand, right: backfill_step::Operand) {
    let forward = backfill_step::holds_constant(left, right);
    let reversed = backfill_step::holds_constant(right, left);
    assert(forward == reversed);
}

/// Capping the prefix at the address bound preserves the charge of the whole column.
fn a_capped_sum_may_be_taken_in_parts(prior: usize, name: usize, overhead: usize) {
    let whole = backfill_span::named_bytes(prior, name, overhead);
    let prefix = backfill_span::named_bytes(prior, name, 0);
    let split = backfill_span::named_bytes(prefix, 0, overhead);
    assert(whole == split);
    assert(whole == usize::MAX <==> prior + name + overhead >= usize::MAX);
}

fn one_element_membership_tests_the_same_operand_as_equality(value: backfill_step::Operand) {
    let constant = backfill_step::is_constant(value);
    let listed = backfill_step::list_test(backfill_step::Operand::Column, false, constant);
    let equal = backfill_step::holds_constant(value, backfill_step::Operand::Column);
    assert(listed == equal);
}

fn a_current_column_retains_at_least_the_historical_charge(
    prior: usize, name: usize, header: usize, value: usize, stored: usize,
) {
    let historical = backfill_span::retyped_bytes(prior, name);
    let current = backfill_span::column_bytes(prior, name, header, value, stored);
    assert(current >= historical);
    assert(current == usize::MAX || current == historical + 128 + header + value + stored);
}

/// A rewind starts after the suspended writer even if an erase has advanced the predecessor.
fn a_cold_restore_retires_the_suspended_epoch<M, C, E>(
    suspended: u64, predecessor: u64, successor: u64, same_place: bool,
    keeps: bool, retained: Option<(usize, bool)>, marker: Option<M>, cut: Option<C>, opening: Option<E>,
) {
    if receipt_step::restore_scope(suspended, predecessor, same_place, keeps, retained) {
        let route = receipt_step::restore_proof(predecessor, successor, marker, cut, opening);
        if let receipt_step::RestoreProof::Cold(m, c, e) = route {
            assert(suspended < successor && same_place);
            assert(marker == Some(m) && cut == Some(c) && opening == Some(e));
            assert(keeps ==> retained == Some((16usize, false)));
        }
    }
}

/// No receipt proves version zero and another one with the same evidence.
proof fn evidence_tells_zero_from_every_other_version(version: u64, sealed: bool, framed: bool)
    requires version > 0, receipt_step::proved(version, sealed, framed),
    ensures !receipt_step::proved(0, sealed, framed),
{
}

/// A resumption past a fence is past every earlier one.
proof fn a_resumption_is_past_earlier_fences(at: Option<u64>, earlier: u64, fence: u64)
    requires earlier <= fence, receipt_step::past(at, fence),
    ensures receipt_step::past(at, earlier),
{
}

/// A stored id is no unsigned integer. Only the values of a running query are.
proof fn no_stored_id_is_unsigned(cell: id_step::CellForm, same_width: bool, owned: bool)
    ensures id_step::kind(id_step::IdType::Unsigned, cell, same_width, false, owned) is None,
{
}

/// A caller that may own bytes reads each id that another one reads, and as the same kind.
proof fn owning_reads_no_id_otherwise(ty: id_step::IdType, cell: id_step::CellForm, same_width: bool, execution: bool)
    ensures
        id_step::kind(ty, cell, same_width, execution, false) is Some
            ==> id_step::kind(ty, cell, same_width, execution, true) == id_step::kind(ty, cell, same_width, execution, false),
{
}

/// The dues of a request follow at most one database.
proof fn dues_follow_no_second_database(followed: Seq<Option<u128>>, one: u128, other: u128)
    requires due_step::all_follow(followed, one), due_step::all_follow(followed, other),
    ensures one == other,
{
    assert(followed[0] == Some(one));
}

/// A due that waits never comes before the time from which it waits, however long the wait.
proof fn a_wait_never_ends_before_it_began(now: i64, delay: i64)
    requires delay >= 0,
    ensures due_step::stated(now + delay) >= now,
{
}

/// No version of a table that the head does not hold is hidden by its generation.
proof fn an_unheld_table_hides_no_version(version: u64)
    ensures replay_step::first_position(None) <= version,
{
}

}
