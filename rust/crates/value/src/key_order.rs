//! The decisions of the sort order over keys: family rank, the place of absent keys and the direction.
//!
//! `OrderKey::walk` orders keys of different families by family rank and only then within the family (`by_rank`).
//! `Direction::compare_key` sorts absent keys first or last (`by_absence`) and reverses present ones for `DESC`
//! (`directed`). Lean `RTDB.Query.Relational` states the order these build (`ranked`, `sorted`) and proves it
//! reflexive and antisymmetric, the premises under which SQL equality is the order's (Verus area `key_order`,
//! link area `key_order`). The order within each family is a separate obligation.

#![allow(unexpected_cfgs)]

use crate::truth::Order;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: key_order
pub open spec fn rank_order(left: u8, right: u8) -> Option<Order> {
    if left < right {
        Some(Order::Less)
    } else if right < left {
        Some(Order::Greater)
    } else {
        None
    }
}

// lean-link: key_order
pub open spec fn absence_order(nulls_first: bool, left_absent: bool, right_absent: bool) -> Option<Order> {
    if left_absent {
        if right_absent {
            Some(Order::Equal)
        } else if nulls_first {
            Some(Order::Less)
        } else {
            Some(Order::Greater)
        }
    } else if right_absent {
        if nulls_first { Some(Order::Greater) } else { Some(Order::Less) }
    } else {
        None
    }
}

// lean-link: key_order
pub open spec fn reversed(order: Order) -> Order {
    match order {
        Order::Less => Order::Greater,
        Order::Equal => Order::Equal,
        Order::Greater => Order::Less,
    }
}

// lean-link: key_order
pub open spec fn directed_order(descending: bool, order: Order) -> Order {
    if descending { reversed(order) } else { order }
}

}

/// How two keys order by family rank alone. `None` when they share a family and compare within it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == rank_order(left, right),
))]
// lean-link: key_order = RTDB.Query.Relational.byRank
pub fn by_rank(left: u8, right: u8) -> Option<Order> {
    if left < right {
        Some(Order::Less)
    } else if left > right {
        Some(Order::Greater)
    } else {
        None
    }
}

/// Where absent keys sort, first or last. `None` when both keys are present and compare by value.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == absence_order(nulls_first, left_absent, right_absent),
))]
// lean-link: key_order = RTDB.Query.Relational.byAbsence
pub fn by_absence(nulls_first: bool, left_absent: bool, right_absent: bool) -> Option<Order> {
    match (left_absent, right_absent) {
        (true, true) => Some(Order::Equal),
        (true, false) => Some(if nulls_first { Order::Less } else { Order::Greater }),
        (false, true) => Some(if nulls_first { Order::Greater } else { Order::Less }),
        (false, false) => None,
    }
}

/// The order of two present keys in a direction: reversed for `DESC`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == directed_order(descending, order),
))]
// lean-link: key_order = RTDB.Query.Relational.directed
pub fn directed(descending: bool, order: Order) -> Order {
    if !descending {
        return order;
    }
    match order {
        Order::Less => Order::Greater,
        Order::Equal => Order::Equal,
        Order::Greater => Order::Less,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;
    use std::cmp::Ordering;

    #[test]
    fn the_decisions_agree_with_the_standard_order() {
        for (left, right) in [(0u8, 1u8), (1, 1), (2, 1)] {
            let expected = left.cmp(&right);
            assert_eq!(by_rank(left, right).map(Ordering::from), (expected != Ordering::Equal).then_some(expected));
        }
        for order in [Ordering::Less, Ordering::Equal, Ordering::Greater] {
            assert_eq!(Ordering::from(directed(true, order.into())), order.reverse());
            assert_eq!(Ordering::from(directed(false, order.into())), order);
        }
        assert_eq!(by_absence(true, true, false), Some(Order::Less));
        assert_eq!(by_absence(false, true, false), Some(Order::Greater));
        assert_eq!(by_absence(false, false, true), Some(Order::Less));
        assert_eq!(by_absence(false, true, true), Some(Order::Equal));
        assert_eq!(by_absence(true, false, false), None);
    }
}
