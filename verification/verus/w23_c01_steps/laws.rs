//! Composition laws for the decisions used by the six production callers.

use vstd::prelude::*;

verus! {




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
