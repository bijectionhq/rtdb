// What the bytes of a coefficient spell.

use crate::{
    coefficient::{followed_by, narrow, spelled, worth},
    key::DecimalCoeff,
    native_order::read,
    scalar_order::int_order,
    truth::Order,
};
use vstd::prelude::*;

verus! {

/// Borrowing a key preserves both the narrow comparison input and the sign used for wide coefficients.
pub fn borrowed_inputs(coefficient: &DecimalCoeff<'_>) -> (out: (Option<i128>, Order))
    ensures
        out.0 is Some <==> narrow(worth(*coefficient)),
        out.0 matches Some(value) ==> value == worth(*coefficient),
        out.1 == int_order(worth(*coefficient), 0),
{
    let borrowed = coefficient.as_borrowed();
    assert(worth(borrowed) == worth(*coefficient));
    (borrowed.as_i128(), read(borrowed.sign()))
}

// LAW: one byte is a signed byte.
pub proof fn one_byte_is_signed(byte: u8)
    ensures spelled(seq![byte]) == (if byte >= 128 { byte - 256 } else { byte as int }),
{
    let bytes = seq![byte];
    assert(bytes.drop_last().len() == 0);
    reveal_with_fuel(followed_by, 2);
}

// LAW: a byte appended to a coefficient multiplies it by 256 and is added.
pub proof fn a_byte_more(bytes: Seq<u8>, byte: u8)
    requires bytes.len() > 0,
    ensures spelled(bytes.push(byte)) == spelled(bytes) * 256 + byte,
{
    reveal(followed_by);
    assert(bytes.push(byte).drop_last() == bytes);
}

}
