//! Which of two order bounds with one key covers more unread rows.
//!
//! A bound without an `_iid` covers every row at its key. The bound of a merge is the first of the bounds of its heads, so
//! a row that strictly precedes it precedes what every head can still give. `verification/verus/bound_tie` mounts this
//! file beside `bound_cutoff`, which takes that early stop.

#![allow(unexpected_cfgs)]

use rtdb_value::truth::Order;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// Each row at the key that the right bound covers, the left one covers too.
pub open spec fn covers(descending: bool, left: Option<u128>, right: Option<u128>) -> bool {
    match left {
        None => true,
        Some(first) => match right {
            None => false,
            Some(second) => if descending { second <= first } else { first <= second },
        },
    }
}

}

/// The place of the left bound against the right one, both at one key: the one that covers more rows comes first.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out != Order::Greater) == covers(descending, left, right),
        (out != Order::Less) == covers(descending, right, left),
))]
pub fn tie(descending: bool, left: Option<u128>, right: Option<u128>) -> Order {
    match left {
        None => match right {
            None => Order::Equal,
            Some(_) => Order::Less,
        },
        Some(first) => match right {
            None => Order::Greater,
            Some(second) => {
                if first == second {
                    Order::Equal
                } else if (second < first) == descending {
                    Order::Less
                } else {
                    Order::Greater
                }
            }
        },
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn an_open_bound_comes_first_in_both_directions() {
        for descending in [false, true] {
            assert_eq!(tie(descending, None, Some(5)), Order::Less);
            assert_eq!(tie(descending, Some(5), None), Order::Greater);
            assert_eq!(tie(descending, None, None), Order::Equal);
            assert_eq!(tie(descending, Some(5), Some(5)), Order::Equal);
        }
        assert_eq!((tie(false, Some(1), Some(2)), tie(true, Some(1), Some(2))), (Order::Less, Order::Greater));
    }
}
