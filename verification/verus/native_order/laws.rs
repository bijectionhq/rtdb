// The two spellings of an order, and the word that a float is kept under.

use crate::{
    float_bits::{canonical_of, from_key, from_retained, key, key_of, retained, retained_words},
    native_order::{native, read},
    truth::Order,
};
use vstd::prelude::*;

verus! {

// LAW: an order that goes to the library and comes back is the same.
pub fn an_order_comes_back(order: Order) -> (out: Order)
    ensures out == order,
{
    read(native(order))
}

// LAW: a float that is kept under its key comes back as itself, and every NaN as the quiet NaN.
pub fn a_float_comes_back(bits: u64) -> (out: u64)
    ensures out == canonical_of(bits),
{
    let word = key(bits);
    assert(key_of(bits) == word);
    from_key(word)
}

/// A retained field preserves every bit, including the sign and payload of a NaN.
pub fn a_retained_float_comes_back(bits: u64) -> (out: u64)
    ensures out == bits,
{
    let word = retained(bits);
    proof { retained_words(bits); }
    from_retained(word)
}

}
