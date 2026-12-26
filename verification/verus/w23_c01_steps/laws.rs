//! Composition laws for the decisions used by the six production callers.

use crate::{control_step, ended_nodes_step, firing_authority_step, letters_step, outcome_step, purge_step};
use vstd::prelude::*;

verus! {

/// Writer and replay agree on exactly which complete firing payloads carry work.
fn an_owed_firing_is_installed(changed: usize, trailing: usize) {
    let owed = control_step::owes_firing(changed);
    let consumed = control_step::read_out(trailing);
    let accepted = control_step::fires(changed, trailing);
    assert(accepted == (owed && consumed));
    assert(owed && trailing == 0 ==> accepted);
}

/// Replay after recovery from the older checkpoint has no further collection to apply.
fn a_second_replay_raises_nothing(retained: u64, recorded: u64, head: u64, observed: u64) {
    let valid = control_step::register_floor(retained, recorded, head);
    let raise = control_step::raises_floor(retained, recorded);
    let agrees = control_step::floor_agrees(observed, recorded);
    if valid && (!raise || agrees) {
        let installed = if raise { observed } else { retained };
        let valid_again = control_step::register_floor(installed, recorded, head);
        let raise_again = control_step::raises_floor(installed, recorded);
        assert(retained <= installed && installed == recorded);
        assert(valid_again && !raise_again);
    }
}

/// A header can match only one triple of action, ancestry and clock witness.
fn a_record_follows_one_state_only(
    action: u8, prior: &[u8], witness: Option<i64>,
    first_kind: u8, first: &[u8], first_time: Option<i64>,
    second_kind: u8, second: &[u8], second_time: Option<i64>,
) {
    let first_parent = control_step::same_digest(prior, first);
    let first_clock = control_step::witnessed_at(witness, first_time);
    let one = control_step::follows(action, first_kind, first_parent, first_clock);
    let second_parent = control_step::same_digest(prior, second);
    let second_clock = control_step::witnessed_at(witness, second_time);
    let other = control_step::follows(action, second_kind, second_parent, second_clock);
    if one && other {
        assert(first_kind == second_kind && first@ == second@ && first_time == second_time);
    }
}

/// A repeated generation opens exactly the named, non-nil event.
fn repeated_event_round_trip(event: [u8; 16]) -> (out: Result<[u8; 16], outcome_step::EventError>)
    ensures
        out == Ok(event) <==> outcome_step::named(event@),
        out == Err(outcome_step::EventError::Nil) <==> !outcome_step::named(event@),
{
    let read = outcome_step::read_event(event.as_slice(), event.as_slice());
    if let Ok(id) = read {
        assert(id =~= event);
    }
    read
}

/// M59. Absence and a present zero digest retain their distinct representations.
fn mask_round_trip(mask: Option<[u8; 32]>) -> (out: Result<Option<[u8; 32]>, purge_step::MaskWidth>)
    ensures out == Ok(mask),
{
    let wire = purge_step::write_mask(&mask);
    let read = purge_step::read_mask(wire);
    if let Some(expected) = mask {
        if let Ok(Some(actual)) = read {
            assert(actual =~= expected);
        }
    }
    read
}

/// M59. Any accepted mask encodes back to every original byte.
fn mask_canonical(wire: &[u8]) {
    match purge_step::read_mask(wire) {
        Ok(mask) => {
            let again = purge_step::write_mask(&mask);
            assert(again@ =~= wire@);
        }
        Err(_) => assert(wire@.len() != 0 && wire@.len() != 32),
    }
}

/// A generation that repeats the id of an event names that event as well.
proof fn a_repeated_id_names_the_event(generation: Seq<u8>, event: Seq<u8>)
    requires generation =~= event, outcome_step::named(event),
    ensures outcome_step::named(generation),
{
}

/// No key is stated shredded twice.
proof fn rising_positions_are_distinct(positions: Seq<u64>, one: int, other: int)
    requires
        purge_step::rising(positions),
        0 <= one < positions.len(),
        0 <= other < positions.len(),
        positions[one] == positions[other],
    ensures one == other,
{
    if one < other {
        assert(positions[one] < positions[other]);
    } else if other < one {
        assert(positions[other] < positions[one]);
    }
}

/// A receipt whose log line is settled names no hold.
proof fn a_settled_log_line_has_no_hold(in_order: bool, holds: nat)
    requires purge_step::admits(in_order, holds, false),
    ensures holds == 0,
{
}

/// What was asked for by the time of the erase was asked for by the time of the receipt.
proof fn a_request_precedes_its_receipt(requested: Option<i64>, erased: i64, observed: i64)
    requires purge_step::dated_by(requested, erased), purge_step::dated_by(Some(erased), observed),
    ensures purge_step::dated_by(requested, observed),
{
}

/// A retirement that covers an erase covers every earlier one.
proof fn a_retirement_covers_earlier_erases(earlier: u64, erased: u64, floor: u64)
    requires earlier <= erased, purge_step::covered(erased, floor),
    ensures purge_step::covered(earlier, floor),
{
}

/// A recorded policy does not move where a capability stands, and without one no configured grant stands.
proof fn a_policy_moves_no_capability(roots: u64, one: Option<u64>, other: Option<u64>)
    ensures
        firing_authority_step::stands_at(true, roots, one) == firing_authority_step::stands_at(true, roots, other),
        firing_authority_step::stands_at(false, roots, None) is None,
{
}

/// Time that goes on never leads back to an earlier turn.
proof fn turns_never_go_back(one: int, other: int)
    requires one <= other,
    ensures ended_nodes_step::turn(one) <= ended_nodes_step::turn(other),
{
}

/// An operator who has been told is not told again, however long the work goes on.
proof fn an_operator_is_told_once(elapsed: u128, least: u128)
    ensures !ended_nodes_step::reported(true, elapsed, least),
{
}

/// The lowercase of an ASCII character is ASCII, is its own lowercase, and is no capital.
proof fn lowercase_is_settled(code: u32)
    requires code < 0x80,
    ensures
        0 <= letters_step::lowered(code) < 0x80,
        !letters_step::capital(letters_step::lowered(code) as u32),
        letters_step::lowered(letters_step::lowered(code) as u32) == letters_step::lowered(code),
{
}

/// What case passes over is no letter and no digit, so it never decides a sigma.
proof fn what_case_passes_over_has_none(code: u32)
    requires letters_step::passed_over(code),
    ensures !letters_step::capital(code), !letters_step::small(code), !letters_step::digit(code),
{
}

}
