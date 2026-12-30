//! What the paths of an aggregate decide alike: which of two winners a merge keeps, and which total it refuses.
//!
//! Workers fold the rows of a batch in parts. The winner of a part is offered to the kept one with the row that it stood in
//! ([`wins`]). Values that tie can differ in their bits, as two NaNs do, and then the earlier row wins, as it does in a fold
//! of all rows. By `one_of_two_wins` and `winners_are_transitive` the last winner does not depend on the order in which the
//! parts come. [`refuses`] says for each path which infinite total is an overflow. Verus area `part_merge` checks the code.

#![allow(unexpected_cfgs)]

use rtdb_scalar::truth::Order;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// Whether an offered value replaces the kept one, given its order against that one and the rows that they stood in.
pub open spec fn is_better(order: Order, offered: int, kept: int, minimum: bool) -> bool {
    match order {
        Order::Equal => offered < kept,
        Order::Less => minimum,
        Order::Greater => !minimum,
    }
}

pub open spec fn order_of(one: int, other: int) -> Order {
    if one < other { Order::Less } else if one > other { Order::Greater } else { Order::Equal }
}

/// Whether the value `one.0` of the row `one.1` is better than the other one. The values stand for their places in the order.
pub open spec fn beats(one: (int, int), other: (int, int), minimum: bool) -> bool {
    is_better(order_of(one.0, other.0), one.1, other.1, minimum)
}

pub proof fn one_of_two_wins(one: (int, int), other: (int, int), minimum: bool)
    requires one.1 != other.1,
    ensures beats(one, other, minimum) != beats(other, one, minimum),
{
}

pub proof fn winners_are_transitive(one: (int, int), other: (int, int), third: (int, int), minimum: bool)
    requires
        beats(one, other, minimum),
        beats(other, third, minimum),
    ensures
        beats(one, third, minimum),
{
}

} // verus!

/// Whether the winner of a part replaces the kept one. `order` is `None` where nothing is kept.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match order { None => true, Some(order) => is_better(order, offered_row as int, kept_row as int, minimum) }),
))]
pub fn wins(order: Option<Order>, offered_row: usize, kept_row: usize, minimum: bool) -> bool {
    match order {
        None => true,
        Some(Order::Equal) => offered_row < kept_row,
        Some(Order::Less) => minimum,
        Some(Order::Greater) => !minimum,
    }
}

/// Whether a total is refused as an overflow: an SQL SUM is infinite only if an input is.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (is_sql && is_infinite && !has_special_input)))]
pub fn refuses(is_sql: bool, is_infinite: bool, has_special_input: bool) -> bool {
    is_sql && is_infinite && !has_special_input
}
