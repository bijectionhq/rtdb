#![allow(unexpected_cfgs)]

//! The standard library's slice comparison, under the contract of the verified byte order.
//!
//! A walk compares every key it nominates, so production keeps the vectorized comparison of `std`. That it answers as
//! [`lex::compare`](crate::lex::compare) does is proved from the one trusted sentence of
//! [`byte_order_keys`](crate::byte_order_keys). This function stays in its own file, so that a proof over
//! [`lex`](crate::lex) alone does not take that sentence.

use std::cmp::Ordering;

#[cfg(verus_keep_ghost)]
use crate::{byte_order_keys::{byte_strings_compare_lexicographically, two_byte_strings}, lex::before};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out == Ordering::Less) == before(left@, right@),
        (out == Ordering::Greater) == before(right@, left@),
        (out == Ordering::Equal) == (left@ == right@),
))]
pub fn compare(left: &[u8], right: &[u8]) -> Ordering {
    #[cfg(verus_keep_ghost)]
    proof! {
        byte_strings_compare_lexicographically::<0>();
        two_byte_strings(left@, right@);
    }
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
