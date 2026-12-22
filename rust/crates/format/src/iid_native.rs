#![allow(unexpected_cfgs)]

//! The comparison of two entity ids, under the contract of the verified byte order.
//!
//! This is a library specification, not a proof: `external_body` takes from `std` that the order of two 16-byte arrays
//! read as big-endian numbers is the lexicographic order of [`lex::before`](rtdb_value::lex). A search of a page's block
//! makes this comparison at every step, so it is two loads and one comparison of numbers, with no call. The trusted
//! contract stays in its own file, so that only the area that needs it takes it.

#[cfg(verus_keep_ghost)]
use rtdb_value::lex;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[inline]
#[cfg_attr(verus_keep_ghost, verifier::external_body)]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == lex::before(left@, right@)))]
pub(crate) fn before(left: &[u8; 16], right: &[u8; 16]) -> bool {
    u128::from_be_bytes(*left) < u128::from_be_bytes(*right)
}

#[cfg(test)]
mod tests {
    #[test]
    fn the_number_order_is_the_verified_order() {
        let mut ids = vec![[0u8; 16], [255; 16]];
        for at in 0..16 {
            for byte in [0, 1, 127, 128, 255] {
                let mut id = [100; 16];
                id[at] = byte;
                ids.push(id);
            }
        }
        for left in &ids {
            for right in &ids {
                assert_eq!(super::before(left, right), rtdb_value::lex::compare(left, right).is_lt(), "{left:?} {right:?}");
            }
        }
    }
}
