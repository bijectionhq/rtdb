//! What the decisions of the six production callers give together.

use crate::{
    first_expiry_step, operand_step, placement_step, refusal_step, root_objects_step,
    kek_order_step::{Exchange, ordered, ordering, settled, successor, telling}, register::Ruling,
};
use vstd::prelude::*;

verus! {

/// A term that the corpus states twice scores by its last weight.
proof fn a_later_weight_replaces_the_earlier(held: Seq<u64>, term: usize, first: u64, second: u64)
    requires term < held.len(),
    ensures
        operand_step::weighed_at(operand_step::weighed_at(held, Some(term), first), Some(term), second)
            =~= operand_step::weighed_at(held, Some(term), second),
{
}

proof fn a_child_with_its_own_root_protects_none(refusal: Option<bool>)
    ensures !root_objects_step::protects(root_objects_step::reference_says(refusal, true)),
{
}

/// An orphaned reference is kept only for a child whose refusal was not admitted, so a birth that never was keeps nothing.
proof fn only_a_lost_child_is_kept_by_an_orphaned_reference(refusal: Option<bool>, replaced: bool)
    ensures
        root_objects_step::reference_says(refusal, replaced) is Orphaned <==> refusal == Some(false) && !replaced,
        !root_objects_step::protects(root_objects_step::reference_says(Some(true), replaced)),
{
    match refusal {
        None | Some(true) | Some(false) => {}
    }
}

proof fn a_pass_below_a_higher_cut_takes_no_less(lower: u64, higher: u64, at: Option<u64>)
    requires lower <= higher, root_objects_step::in_pass(Some(lower), at),
    ensures root_objects_step::in_pass(Some(higher), at), root_objects_step::in_pass(None, at),
{
}

/// Only a nonempty decoded key selects an identity. A failed parse retains the entire byte slice.
fn the_decode_decides_which_locality_is_placed(key: &[u8], id: u64) {
    let decoded = placement_step::locality_key(key, Ok::<u64, ()>(id));
    let unreadable = placement_step::locality_key(key, Err::<u64, ()>(()));
    assert(decoded is Typed <==> key@.len() > 0);
    assert(key@.len() > 0 ==> decoded == placement_step::LocalityKey::Typed(id));
    assert(key@.len() == 0 ==> decoded == placement_step::LocalityKey::Binary(key));
    assert(unreadable == placement_step::LocalityKey::Binary(key));
}

/// Every row without a locality value has the one empty key, and home takes no placed row.
proof fn a_row_without_a_locality_value_has_the_empty_key<C>(key: Seq<u8>, cell: C, home: C)
    ensures
        placement_step::lies_at(None, home).0.len() == 0,
        placement_step::lies_at(None, home).1 == home,
        placement_step::lies_at(Some((key, cell)), home) == (key, cell),
{
}

proof fn a_stated_bound_has_contributors_in_order(full: Option<bool>, indices: Seq<u32>, bare: bool, at: int)
    requires
        refusal_step::disclosed(full, refusal_step::rising(indices), bare) is Stated,
        0 <= at, at + 1 < indices.len(),
    ensures full is Some, indices[at] < indices[at + 1],
{
}

/// An answer with as many places as the read asked for has more than the limit, so none is left out unseen.
proof fn a_full_answer_is_past_the_limit(limit: usize, count: usize)
    requires limit < usize::MAX,
    ensures count >= first_expiry_step::sought(limit) <==> count > limit,
{
}

proof fn the_first_expiry_ignores_the_order_of_rows(one: Option<i64>, other: Option<i64>, third: Option<i64>)
    ensures
        first_expiry_step::earliest_of(one, other) == first_expiry_step::earliest_of(other, one),
        first_expiry_step::earliest_of(first_expiry_step::earliest_of(one, other), third)
            == first_expiry_step::earliest_of(one, first_expiry_step::earliest_of(other, third)),
{
}

proof fn a_row_that_does_not_count_moves_no_expiry(first: Option<i64>, expires: Option<i64>, valid: bool, nominated: bool)
    requires !valid || !nominated,
    ensures first_expiry_step::earliest_of(first, first_expiry_step::standing(expires, valid, nominated)) == first,
{
}

/// A key that extends the last one is the next key itself, or is longer, or has a greater byte after it.
proof fn no_key_lies_between_the_last_and_the_next(last: Seq<u8>, key: Seq<u8>)
    requires key.len() > last.len(), key.take(last.len() as int) == last,
    ensures
        first_expiry_step::above(last).len() <= key.len(),
        first_expiry_step::above(last)[last.len() as int] <= key[last.len() as int],
        key.len() == last.len() + 1 && key[last.len() as int] == 0 ==> key =~= first_expiry_step::above(last),
{
    assert forall|i: int| 0 <= i < last.len() implies key[i] == last[i] by {
        assert(key.take(last.len() as int)[i] == key[i]);
    }
}

fn a_generation_follows_only_one(first: u32, other: u32) {
    let a = successor(first);
    let b = successor(other);
    assert(a is None <==> first == u32::MAX);
    if let Some(next) = a {
        assert(next > first && next == first + 1);
        assert(b == Some(next) ==> first == other);
    }
}

fn a_settled_exchange_tells_the_order_that_stands(row: u64, confirmed: bool) {
    let repeat: Ruling<(), ()> = ordering(true);
    let confirmation: Ruling<u64, ()> = telling(Some((row, confirmed)));
    assert(repeat is Keep);
    assert(confirmed ==> confirmation is Keep);
    assert(!confirmed ==> confirmation == Ruling::Write(row));
    let written = settled(Exchange::Applied(row));
    let kept = settled(Exchange::Kept(Some(row)));
    let again = ordered(Exchange::Kept(Some(row)));
    assert(written == Ok::<Option<u64>, ()>(Some(row)));
    assert(kept == written && again == Ok::<u64, ()>(row));
    let absent = settled::<u64>(Exchange::Kept(None));
    let no_order = ordered::<u64>(Exchange::Kept(None));
    let contended = settled::<u64>(Exchange::Contended);
    assert(absent == Ok::<Option<u64>, ()>(None) && no_order is Err && contended is Err);
}

}
