//! What a merge of ordered heads and exact reads knows of its inputs, and the order of two bounds.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use rtdb_scalar::truth::Order;

#[cfg(verus_keep_ghost)]
use crate::bound_tie::covers;
use crate::bound_tie::{Head, Turn, tie};

#[cfg(verus_keep_ghost)]
verus! {

/// The bound that a head states.
pub open spec fn stated<B>(head: Option<Head<B>>) -> Option<B> {
    match head {
        Some(Head::Bounded(bound)) => Some(bound),
        _ => None,
    }
}

/// The head whose bound is that of the whole merge.
pub open spec fn led_by(turn: Turn) -> Option<usize> {
    match turn {
        Turn::First(at) => Some(at),
        _ => None,
    }
}

}

/// Whether a merge can be made of so many ordered heads. Without one, the scan is a union.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> heads > 0))]
pub(super) fn has_ordered_head(heads: usize) -> bool {
    heads > 0
}

/// Whether an exact read is left. Its rows have no bound, so the merge has none either.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> exact > 0))]
pub(super) fn reads_exact(exact: usize) -> bool {
    exact > 0
}

/// Whether the merge has no row left: no exact read, and no `live` head.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> exact == 0 && !live))]
pub(super) fn is_drained(exact: usize, live: bool) -> bool {
    !reads_exact(exact) && !live
}

/// What the merge knows of a head. The bound of a head without a further row says nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Spent <==> spent,
    out is Unread <==> !spent && bound is None,
    stated(Some(out)) == if spent { None } else { bound },
))]
pub(super) fn head_of<B>(spent: bool, bound: Option<B>) -> Head<B> {
    if spent {
        return Head::Spent;
    }
    match bound {
        None => Head::Unread,
        Some(bound) => Head::Bounded(bound),
    }
}

/// The head whose bound is that of the merge. While a row without a bound can still come, there is none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == led_by(turn)))]
pub(super) fn leading_head(turn: Turn) -> Option<usize> {
    match turn {
        Turn::First(at) => Some(at),
        Turn::Exact | Turn::Unread(_) | Turn::Done => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == stated(head)))]
pub(super) fn stated_bound<B>(head: Option<Head<B>>) -> Option<B> {
    match head {
        None => None,
        Some(head) => match head {
            Head::Spent | Head::Unread => None,
            Head::Bounded(bound) => Some(bound),
        },
    }
}

/// The order of two bounds: that of their keys, and at one key the bound that covers more rows first.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    keys != Order::Equal ==> out == keys,
    keys == Order::Equal ==> (out != Order::Greater) == covers(descending, left, right),
    keys == Order::Equal ==> (out != Order::Less) == covers(descending, right, left),
))]
pub(super) fn bounds_order(keys: Order, descending: bool, left: Option<u128>, right: Option<u128>) -> Order {
    match keys {
        Order::Less => Order::Less,
        Order::Equal => tie(descending, left, right),
        Order::Greater => Order::Greater,
    }
}

/// Whether a bound of this order strictly precedes the other one, so that its head is read first.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> order == Order::Less))]
pub(super) fn is_before(order: Order) -> bool {
    match order {
        Order::Less => true,
        Order::Equal | Order::Greater => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (*batch) is None,
))]
pub(super) fn retire_exact<T>(batch: &Option<T>) -> bool {
    batch.is_none()
}

#[cfg(test)]
#[test]
fn exact_input_survives_every_emitted_batch() {
    assert!(!retire_exact(&Some(0)));
    assert!(retire_exact(&None::<usize>));
}
