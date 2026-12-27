//! Laws over the steps of a sort, a nested column, a set of anchors, a counter address and a key cell.

use crate::{address::{self, Address}, flat_keys_step, logical::ScalarType, order_step, sort_step};
use crate::counter_admission::{Terms, counter_add, counter_key, settlement, wait_allowed};
use std::cmp::Ordering;
use vstd::{arithmetic::div_mod::{lemma_fundamental_div_mod, lemma_mod_division_less_than_divisor}, prelude::*, std_specs::cmp::OrdSpec};

verus! {

fn adds_and_settlements_share_the_key(
    end: i64, scope: usize, cap: usize, amount: u64, close: i64, epoch: u64, revision: u64,
) {
    let key = counter_key(end, scope, cap);
    let add = counter_add(amount, end, scope, cap, close);
    let retire = settlement(epoch, key, revision, Terms::Retire, cap);
    assert(add && epoch > 0 && revision > 0 ==> retire);
    assert(add ==> end > 0 && close > end);
}

fn retry_wait_is_decision_only(delay: u64, attempt: u32, limit: u64) {
    let terms = Terms::Retry(delay, attempt);
    let replay = settlement(1, true, 1, terms, 0);
    let fresh = wait_allowed(terms, limit);
    assert((replay && fresh) == (0 < delay <= limit && attempt > 0));
    assert(attempt > 0 && delay > limit ==> replay && !fresh);
}

/// Even one fallible scalar rules out discarding the tail of a partially sorted block.
fn fallible_keys_keep_the_whole_input(legs: order_step::Legs, ty: &ScalarType) -> (partial: bool)
    ensures ((*ty) is Uri || (*ty) is Interval || (*ty) is IntervalMonthDayMicro) ==> !partial,
{
    let next = order_step::with_leg(legs, order_step::scalar_class(ty));
    sort_step::consistent(next.may_refuse, next.exact, next.inexact)
}

/// The classes of a type do not depend on the order in which its legs are read.
proof fn the_order_of_legs_does_not_count(legs: order_step::Legs, one: order_step::LegClass, other: order_step::LegClass)
    ensures
        order_step::joined(order_step::joined(legs, one), other) == order_step::joined(order_step::joined(legs, other), one),
{
}

/// No later leg makes a type sortable that an earlier one ruled out.
proof fn a_ruled_out_type_stays_out(legs: order_step::Legs, class: order_step::LegClass)
    requires legs.may_refuse || (legs.exact && legs.inexact),
    ensures ({
        let next = order_step::joined(legs, class);
        next.may_refuse || (next.exact && next.inexact)
    }),
{
}


/// The fixed hash distinguishes the two truth values from each other and from an absent key.
proof fn fixed_cells_never_share_a_hash(left: Option<bool>, right: Option<bool>)
    ensures (flat_keys_step::fixed_word(left) == flat_keys_step::fixed_word(right)) == (left == right),
{
}

/// The item and the row that a place of the elements picks lead back to it, and to no item outside the list.
proof fn a_pick_names_one_place(place: int, items: int)
    requires 0 <= place, 0 < items,
    ensures 0 <= place % items < items, items * (place / items) + place % items == place,
{
    lemma_fundamental_div_mod(place, items);
    lemma_mod_division_less_than_divisor(place, items);
}

/// Adds meet in one counter only within one tenure and for one actor.
proof fn one_counter_has_one_tenure_and_actor(one: Address, other: Address)
    requires address::address_order(one, other) == Ordering::Equal,
    ensures one.tenure == other.tenure, one.actor == other.actor,
{
    address::addresses_are_ordered();
    assert(one.cmp_spec(&other) == Ordering::Equal);
}

}
