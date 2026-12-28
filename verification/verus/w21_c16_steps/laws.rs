//! Composition laws for the decisions shared with the callers.

use crate::{diagnostics_step, floats_step, operator_step, reach_step, terminal_register_step};
use vstd::prelude::*;

verus! {

/// The wire bit means conflict, including when there is no current record.
fn account_edit_round_trip<T>(result: Result<T, Option<T>>) -> (out: Option<Result<T, Option<T>>>)
    ensures out == Some(result),
{
    let (recorded, record) = operator_step::edit_reply(result);
    let named = match record {
        Some(value) => Some((true, value)),
        None => None,
    };
    operator_step::account_edit(!recorded, named)
}

/// The operator listener passes a credential through only for a singleton header.
fn flush_requires_one_header(account: Option<u64>, another: bool) {
    let flush = operator_step::flush_account(false, account, another);
    assert(flush is One <==> account is Some && !another);
    if let Some(value) = account {
        assert(!another ==> flush == operator_step::FlushAccount::One(value));
    }
}

/// No retirement mode can consume an epoch, even when the epoch is zero.
fn retirement_is_independent_of_writers(mode: i32, epoch: u64) {
    let refused = operator_step::retirement(Some(epoch), mode, 1i32, 2i32);
    let accepted = operator_step::retirement(None, mode, 1i32, 2i32);
    assert(refused is None);
    assert(accepted is Some <==> mode == 1 || mode == 2);
    assert(accepted is Some ==> accepted == Some(mode));
}

/// An existing wire image needs its own owner in addition to the native diagnostic's.
fn retained_wire_has_its_own_charge(parsed: usize, wire: usize) {
    if let Some(total) = crate::charges::retained(parsed, Some(wire)) {
        match crate::charges::retained(parsed, None) {
            Some(native) => { assert(total == native + wire + 128); }
            None => { assert(false); }
        }
    }
}

/// A complete context entry includes its key, child and both map and diagnostic overheads.
fn one_context_entry(message: usize, diagnostics: usize, key: usize, child: usize) {
    let total = if let Some(fields) = crate::charges::header(Some(message), diagnostics) {
        if let Some(keyed) = crate::charges::with_key(fields, key) {
            crate::charges::with_child(keyed, child)
        } else { None }
    } else { None };
    assert(crate::charges::exact(total, message + diagnostics + key + child + 512));
}

fn reading_covers_writing_at_the_same_size(bytes: usize) {
    if let Some(read) = crate::charges::reading(bytes) {
        match crate::charges::writing(bytes) {
            Some(write) => { assert(read == write + 56 * bytes); }
            None => { assert(false); }
        }
    }
}

proof fn the_last_allowed_node_has_no_serializable_child()
    ensures
        diagnostics_step::child(128) == Some(129usize),
        diagnostics_step::child(129) is None,
{
}

proof fn transit_arity_distinguishes_tagged_values(a: bool, b: bool)
    requires diagnostics_step::arity(a) == diagnostics_step::arity(b),
    ensures a == b,
{
}

proof fn a_node_can_also_name_a_database(id: u128, canonical: bool)
    requires operator_step::canonical_node(id, canonical),
    ensures operator_step::nonzero(id),
{
}

proof fn recording_keeps_the_reply_revision(revision: u64)
    requires revision > 0,
    ensures
        operator_step::edited(Ok(revision)).0,
        operator_step::revision_of(operator_step::edited(Ok(revision)).1) == revision,
        operator_step::revision_of(operator_step::edited::<u64>(Err(None)).1) != revision,
{
}

proof fn a_successor_binds_the_original_digest(db: u128, cut: u64, digest: u128)
    ensures
        terminal_register_step::memo(
            Some(terminal_register_step::terms(db, cut, digest).0),
            terminal_register_step::terms(db, cut, digest).2,
        ) == Some((db, digest)),
        terminal_register_step::terms(db, cut, digest).3 == 0,
{
}

proof fn inconsistent_retention_is_distinct_from_absence(record: u64, error: u64)
    ensures terminal_register_step::checked::<u64, u64>(record, Err(error)) != Ok(None),
{
}

proof fn interning_twice_keeps_the_first_number(first: usize, later: usize)
    ensures reach_step::assigned(Some(reach_step::assigned(None, first)), later) == first as u64,
{
}

proof fn only_the_named_member_is_excluded(db: u128, member: u128)
    ensures
        reach_step::excluded(reach_step::Readers::OtherThan(db), member) <==> db == member,
        !reach_step::excluded(reach_step::Readers::Live, member),
{
}

proof fn a_variable_list_never_pads_a_missing_row(width: Option<usize>)
    requires floats_step::offsets(width),
    ensures floats_step::advance(width) == 0,
{
}

proof fn one_more_row_costs_one_cell(rows: int, size: int)
    ensures floats_step::allocation(rows + 1, size) == floats_step::allocation(rows, size) + size,
{
    assert((rows + 1) * size == rows * size + size) by (nonlinear_arith);
}
}
