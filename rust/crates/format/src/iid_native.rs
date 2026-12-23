#![allow(unexpected_cfgs)]

//! The comparison of two entity ids, under the contract of the verified byte order.
//!
//! A search of a page's block makes this comparison at every step, so it is two loads and one comparison of numbers, with
//! no call. That the numbers order as the bytes do is proved. The one trusted fact is the value that the standard library
//! documents for `u128::from_be_bytes`. It stays in this file, so that only the areas that need it take it.

#[cfg(verus_keep_ghost)]
use rtdb_value::lex;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The bytes as a number, the first highest.
pub open spec fn number(bytes: Seq<u8>) -> int
    decreases bytes.len(),
{
    if bytes.len() == 0 { 0 } else { 256 * number(bytes.drop_last()) + bytes.last() as int }
}

pub assume_specification[ <u128>::from_be_bytes ](bytes: [u8; 16]) -> (n: u128)
    ensures n == number(bytes@),
;

/// Bytes that come first among as many are the smaller number.
pub proof fn number_order(a: Seq<u8>, b: Seq<u8>)
    requires a.len() == b.len(),
    ensures lex::before(a, b) == (number(a) < number(b)),
    decreases a.len(),
{
    lex::order(a, b);
    if a.len() == 0 {
        assert(a =~= b);
    } else {
        let (x, y) = (a.drop_last(), b.drop_last());
        let end = a.len() - 1;
        number_order(x, y);
        number_order(y, x);
        lex::order(x, y);
        if x == y {
            assert forall|i: int| 0 <= i < end implies a[i] == b[i] by { assert(x[i] == y[i]); }
            assert(lex::shared(a, b, end));
            if a[end] == b[end] { assert(a =~= b); } else { lex::first_difference(a, b, end); }
        } else if lex::before(x, y) {
            extended(a, b);
        } else {
            extended(b, a);
        }
    }
}

/// The order of all bytes but the last decides.
proof fn extended(a: Seq<u8>, b: Seq<u8>)
    requires a.len() == b.len(), a.len() > 0, lex::before(a.drop_last(), b.drop_last()),
    ensures lex::before(a, b),
{
    let (x, y) = (a.drop_last(), b.drop_last());
    let i = choose|i: int| #[trigger] lex::shared(x, y, i) && lex::smaller(x, y, i);
    assert forall|n: int| 0 <= n < i implies a[n] == b[n] by { assert(x[n] == y[n]); }
    assert(x[i] == a[i] && y[i] == b[i]);
    assert(lex::shared(a, b, i) && lex::smaller(a, b, i));
}

}

#[inline]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == lex::before(left@, right@)))]
pub(crate) fn before(left: &[u8; 16], right: &[u8; 16]) -> bool {
    #[cfg(verus_keep_ghost)]
    proof! { number_order(left@, right@); }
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
