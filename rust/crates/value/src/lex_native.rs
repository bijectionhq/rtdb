#![allow(unexpected_cfgs)]

//! The standard library's slice comparison, under the contract of the verified byte order.
//!
//! A walk compares every key it nominates, so production keeps the vectorized comparison of `std`. What is trusted is a
//! library specification for items of any type: `<[T] as Ord>::cmp` compares item by item, and a proper prefix is less.
//! That this is the order of [`lex::compare`](crate::lex::compare) on bytes is proved. The trusted contract stays in its
//! own file, so that a proof over [`lex`](crate::lex) alone does not take it.

use std::cmp::Ordering;

#[cfg(verus_keep_ghost)]
use crate::lex::{before, before_is_precedes};
#[cfg(verus_keep_ghost)]
use vstd::{prelude::*, std_specs::cmp::OrdSpec};

#[cfg(verus_keep_ghost)]
verus! {

/// The order of the first items that differ. A proper prefix is less.
pub open spec fn item_order<T: Ord>(left: Seq<T>, right: Seq<T>) -> Ordering
    decreases left.len(),
{
    if left.len() == 0 {
        if right.len() == 0 { Ordering::Equal } else { Ordering::Less }
    } else if right.len() == 0 {
        Ordering::Greater
    } else {
        match left[0].cmp_spec(&right[0]) {
            Ordering::Equal => item_order(left.drop_first(), right.drop_first()),
            order => order,
        }
    }
}

pub assume_specification<T: Ord> [<[T] as Ord>::cmp](left: &[T], right: &[T]) -> (order: Ordering)
    ensures T::obeys_cmp_spec() ==> order == item_order(left@, right@),
;

pub proof fn bytes_in_order(a: Seq<u8>, b: Seq<u8>)
    ensures
        (item_order(a, b) == Ordering::Less) == before(a, b),
        (item_order(a, b) == Ordering::Greater) == before(b, a),
        (item_order(a, b) == Ordering::Equal) == (a == b),
    decreases a.len(),
{
    before_is_precedes(a, b);
    before_is_precedes(b, a);
    if a.len() == 0 && b.len() == 0 { assert(a =~= b); }
    if a.len() > 0 && b.len() > 0 {
        let (x, y) = (a.drop_first(), b.drop_first());
        bytes_in_order(x, y);
        before_is_precedes(x, y);
        before_is_precedes(y, x);
        if a[0] == b[0] && x == y {
            assert forall|i: int| 0 <= i < a.len() implies a[i] == b[i] by {
                if i > 0 { assert(x[i - 1] == y[i - 1]); }
            }
            assert(a =~= b);
        }
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out == Ordering::Less) == before(left@, right@),
        (out == Ordering::Greater) == before(right@, left@),
        (out == Ordering::Equal) == (left@ == right@),
))]
pub fn compare(left: &[u8], right: &[u8]) -> Ordering {
    #[cfg(verus_keep_ghost)]
    proof! { bytes_in_order(left@, right@); }
    left.cmp(right)
}

#[cfg(test)]
mod tests {
    #[test]
    fn the_library_order_is_the_verified_order() {
        let mut keys: Vec<Vec<u8>> = vec![vec![], vec![0], vec![0, 0], vec![127], vec![128], vec![255], vec![255, 0]];
        // Lengths around the block sizes a vectorized comparison splits at, with a difference in each region.
        for len in [7, 8, 9, 15, 16, 17, 31, 32, 33, 63, 64, 65] {
            for at in [0, len / 2, len - 1] {
                for byte in [0, 127, 128, 255] {
                    let mut key = vec![100; len];
                    key[at] = byte;
                    keys.push(key);
                }
            }
        }
        for left in &keys {
            for right in &keys {
                assert_eq!(super::compare(left, right), crate::lex::compare(left, right), "{left:?} {right:?}");
            }
        }
    }
}
