//! Composition laws for the steps used at the six call sites.

use crate::end_step::{After, Delivery, Route, dispatch};
use crate::rendezvous_step::{Relation, at_boundary, boundary, lexical, reversed};
use crate::{binding_step, compared_step, occupied, removals_step, rendezvous_step};
use vstd::prelude::*;

verus! {

proof fn removing_a_row_or_its_table_stops_every_later_lookup(table: bool, row: bool, drop_table: bool)
    ensures !removals_step::visible(table || drop_table, row || !drop_table),
{
}

proof fn a_due_entry_stays_due(deadline: i64, commit: i64, later: i64)
    requires removals_step::due_at(deadline, commit), commit <= later,
    ensures removals_step::due_at(deadline, later),
{
}

proof fn swapping_the_first_different_bytes_reverses_their_order(a: u8, b: u8)
    ensures rendezvous_step::reversed(rendezvous_step::order(a as int, b as int))
        == rendezvous_step::order(b as int, a as int),
{
}

proof fn equal_identifiers_tie_at_the_end(id: Seq<u8>)
    ensures rendezvous_step::lexical(id, id, rendezvous_step::Relation::Equal),
{
    assert(rendezvous_step::boundary(id, id, id.len() as int));
}

/// Prefix equality alone does not tie two worker names of different lengths.
proof fn lexical_tie_is_byte_equality(a: Seq<u8>, b: Seq<u8>, order: Relation)
    requires lexical(a, b, order),
    ensures (order is Equal) == (a == b),
{
    let i = choose|i: int| #[trigger] boundary(a, b, i) && order == at_boundary(a, b, i);
    if i < a.len() && i < b.len() {
        assert(a[i] != b[i]);
    } else if order is Equal {
        assert(i == a.len() && i == b.len());
        assert(a =~= b);
    }
}

/// The ordering of cached preferences agrees with structural equality in both directions.
fn only_the_same_preference_ties(a: &[u8], b: &[u8], first: &[u8], second: &[u8]) {
    let order = rendezvous_step::preference(a, b, first, second);
    proof {
        if lexical(a@, b@, reversed(order)) && !(order is Equal) {
            lexical_tie_is_byte_equality(a@, b@, reversed(order));
            assert(a@ != b@);
        } else {
            lexical_tie_is_byte_equality(a@, b@, Relation::Equal);
            lexical_tie_is_byte_equality(first@, second@, order);
        }
        assert((order is Equal) == (a@ == b@ && first@ == second@));
    }
}

proof fn encoding_reserves_the_fixed_room_even_for_no_bytes(value: usize)
    ensures binding_step::output_room(0, value) == 256,
{
}

proof fn a_full_buffer_cannot_lose_its_charge_to_overhead(bytes: usize, value: usize)
    requires bytes * binding_step::capped(1 + value) >= usize::MAX,
    ensures binding_step::output_room(bytes, value) == usize::MAX,
{
}

/// No successor that consumes the held batch can install a Cold head, even with a retained fence.
fn no_held_successor_is_a_cold_transition<H, S, F>(after: After, recovery: H, terminal: H, fence: F) {
    let recover = dispatch::<H, S, F>(Route::Recover(recovery), after);
    let finish = dispatch::<H, S, F>(Route::EndHeld(terminal), after);
    let moved = dispatch::<H, S, F>(Route::Move, after);
    let parked = dispatch::<H, S, F>(Route::Park, after);
    let private = dispatch::<H, S, F>(Route::ParkFromFence(fence), after);
    assert((moved is Some || parked is Some || private is Some) <==> (recover is None && finish is None));
}

/// The two held routes are exclusive and each carry their own evidence.
fn a_recovery_and_a_held_end_are_exclusive<H, S, F>(after: After, recovery: H, terminal: H) {
    let recover = dispatch::<H, S, F>(Route::Recover(recovery), after);
    let finish = dispatch::<H, S, F>(Route::EndHeld(terminal), after);
    assert(recover is None || finish is None);
    assert((recover == Some(Delivery::Recover(recovery))) <==> (after is Hot));
    assert((finish == Some(Delivery::Recover(terminal))) <==> (after is Ended));
}

fn a_witness_preserves_the_requested_start(after: u64, cut: u64, commits: &[occupied::Counted]) {
    if let Some(first) = occupied::first_version(after, cut) {
        assert(after < first && first <= cut);
        if let Ok(found) = occupied::first_occupied(commits) {
            let witness = occupied::witness_after(after, found);
            assert(witness is Some <==> found is None);
            if let Some(start) = witness {
                assert(start == after && start < first);
                assert(forall|i: int| 0 <= i < commits@.len() ==> (#[trigger] commits@[i]).rows == 0);
            }
        }
    } else {
        assert(cut <= after);
    }
}

proof fn replaying_to_an_earlier_cut_never_advances_the_start(floor: u64, early: u64, late: u64)
    requires early <= late,
    ensures compared_step::floor_at(compared_step::floor_at(floor, late), early)
        == compared_step::floor_at(floor, early),
{
}

fn comparison_cannot_excuse_an_ordinary_failure<E>(failure: E) {
    let ordinary = compared_step::replay_failure(false, failure);
    assert(ordinary == Err(failure));
}

proof fn an_erase_conflict_is_independent_of_comparison_order(
    own: Option<compared_step::Notice>, replay: Option<compared_step::Notice>,
)
    ensures compared_step::disagrees(own, replay) == compared_step::disagrees(replay, own),
{
}

}
