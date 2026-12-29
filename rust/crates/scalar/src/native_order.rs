//! The order of the standard library and the one that Verus and Lean read, each as the other.
//!
//! `verification/verus/native_order` mounts this file.

#![allow(unexpected_cfgs)]

use crate::truth::Order;
use std::cmp::Ordering;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// Both say the same of two operands.
pub open spec fn one_order(order: Order, native: Ordering) -> bool {
    &&& (order is Less <==> native is Less)
    &&& (order is Equal <==> native is Equal)
    &&& (order is Greater <==> native is Greater)
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures one_order(out, native)))]
pub fn read(native: Ordering) -> Order {
    match native {
        Ordering::Less => Order::Less,
        Ordering::Equal => Order::Equal,
        Ordering::Greater => Order::Greater,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures one_order(order, out)))]
pub fn native(order: Order) -> Ordering {
    match order {
        Order::Less => Ordering::Less,
        Order::Equal => Ordering::Equal,
        Order::Greater => Ordering::Greater,
    }
}

/// Whether the operands tie.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (native is Equal)))]
pub fn ties(native: Ordering) -> bool { matches!(native, Ordering::Equal) }

#[cfg(verus_keep_ghost)]
verus! {

impl vstd::std_specs::convert::FromSpecImpl<Ordering> for Order {
    open spec fn obeys_from_spec() -> bool { true }
    open spec fn from_spec(order: Ordering) -> Self {
        match order {
            Ordering::Less => Self::Less,
            Ordering::Equal => Self::Equal,
            Ordering::Greater => Self::Greater,
        }
    }
}

impl vstd::std_specs::convert::FromSpecImpl<Order> for Ordering {
    open spec fn obeys_from_spec() -> bool { true }
    open spec fn from_spec(order: Order) -> Self {
        match order {
            Order::Less => Self::Less,
            Order::Equal => Self::Equal,
            Order::Greater => Self::Greater,
        }
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl From<Ordering> for Order {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures one_order(out, order)))]
    fn from(order: Ordering) -> Self { read(order) }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl From<Order> for Ordering {
    fn from(order: Order) -> Self { native(order) }
}

#[cfg(test)]
#[test]
fn conversions_preserve_each_order() {
    for (scalar, library) in [
        (Order::Less, Ordering::Less),
        (Order::Equal, Ordering::Equal),
        (Order::Greater, Ordering::Greater),
    ] {
        assert_eq!(Order::from(library), scalar);
        assert_eq!(Ordering::from(scalar), library);
    }
}
