//! What a decimal coefficient is worth, and its sign, without a big integer.
//!
//! `verification/verus/decimal_coefficient` mounts this file.

#![allow(unexpected_cfgs)]

use super::key::{DecimalCoeff, bytes_of};
use {
    rtdb_scalar::native_order,
    rtdb_value::scalar_order,
    rtdb_scalar::truth::Order,
};
use std::cmp::Ordering;
#[cfg(verus_keep_ghost)]
use {rtdb_scalar::native_order::one_order, rtdb_value::scalar_order::int_order};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Two to the 119th: an `i128` below it, and not below its negation, takes one more byte.
const ROOM: i128 = 664613997892457936451903530140172288;

#[cfg(verus_keep_ghost)]
verus! {

/// `start` followed by the digits `bytes` in base 256.
#[verifier::opaque]
pub open spec fn followed_by(start: int, bytes: Seq<u8>) -> int
    decreases bytes.len(),
{
    if bytes.len() == 0 { start } else { followed_by(start, bytes.drop_last()) * 256 + bytes.last() }
}

/// The number that big-endian two's-complement bytes spell. No byte spells zero.
pub open spec fn spelled(bytes: Seq<u8>) -> int {
    if bytes.len() == 0 { 0 } else { followed_by(if bytes[0] >= 128 { -1 } else { 0 }, bytes) }
}

pub open spec fn worth(coefficient: DecimalCoeff<'_>) -> int {
    match coefficient {
        DecimalCoeff::I128(value) => value as int,
        DecimalCoeff::Bytes(bytes) => spelled(bytes@),
    }
}

pub open spec fn narrow(value: int) -> bool { i128::MIN <= value <= i128::MAX }

/// A number that has left the range of `i128` does not come back with more bytes.
proof fn stays_wide(start: int, bytes: Seq<u8>, at: int)
    requires 0 <= at <= bytes.len(), !narrow(followed_by(start, bytes.take(at))),
    ensures !narrow(followed_by(start, bytes)),
    decreases bytes.len() - at,
{
    if at == bytes.len() {
        assert(bytes.take(at) == bytes);
    } else {
        reveal(followed_by);
        assert(bytes.take(at + 1).drop_last() == bytes.take(at));
        assert(bytes.take(at + 1).last() == bytes[at]);
        stays_wide(start, bytes, at + 1);
    }
}

proof fn stays_negative(bytes: Seq<u8>)
    ensures followed_by(-1, bytes) < 0,
    decreases bytes.len(),
{
    reveal(followed_by);
    if bytes.len() > 0 { stays_negative(bytes.drop_last()); }
}

proof fn zero_is_all_zeros(bytes: Seq<u8>)
    ensures
        followed_by(0, bytes) >= 0,
        followed_by(0, bytes) == 0 <==> (forall|i: int| 0 <= i < bytes.len() ==> bytes[i] == 0),
    decreases bytes.len(),
{
    reveal(followed_by);
    if bytes.len() > 0 {
        let front = bytes.drop_last();
        zero_is_all_zeros(front);
        assert forall|i: int| 0 <= i < front.len() implies front[i] == bytes[i] by {}
        assert(bytes.last() == bytes[bytes.len() - 1]);
        if followed_by(0, bytes) == 0 {
            assert forall|i: int| 0 <= i < bytes.len() implies bytes[i] == 0 by {
                if i < front.len() { assert(front[i] == 0); }
            }
        }
    }
}

}

/// The number as an `i128`, and `None` when it is outside its range.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match out {
    Some(value) => value == spelled(bytes@),
    None => !narrow(spelled(bytes@)),
}))]
#[cfg_attr(verus_keep_ghost, verifier::loop_isolation(false))]
fn narrowed(bytes: &[u8]) -> Option<i128> {
    if bytes.len() == 0 {
        return Some(0);
    }
    let mut value: i128 = if bytes[0] >= 128 { -1 } else { 0 };
    let mut at: usize = 0;
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost start = value as int; }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(followed_by(start, bytes@.take(0)) == start) by {
            reveal(followed_by);
            assert(bytes@.take(0).len() == 0);
        }
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= bytes@.len(),
            bytes@.len() > 0,
            start == (if bytes@[0] >= 128 { -1int } else { 0int }),
            value == followed_by(start, bytes@.take(at as int)),
        decreases bytes@.len() - at,
    ))]
    while at < bytes.len() {
        #[cfg(verus_keep_ghost)]
        proof! {
            reveal(followed_by);
            assert(bytes@.take(at + 1).drop_last() == bytes@.take(at as int));
            assert(bytes@.take(at + 1).last() == bytes@[at as int]);
        }
        if value < -ROOM || value >= ROOM {
            #[cfg(verus_keep_ghost)]
            proof! { stays_wide(start, bytes@, at + 1); }
            return None;
        }
        value = value * 256 + bytes[at] as i128;
        at += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(bytes@.take(at as int) == bytes@); }
    Some(value)
}

/// The number beside zero.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == int_order(spelled(bytes@), 0)))]
fn beside_zero(bytes: &[u8]) -> Order {
    if bytes.len() == 0 {
        return Order::Equal;
    }
    if bytes[0] >= 128 {
        #[cfg(verus_keep_ghost)]
        proof! { stays_negative(bytes@); }
        return Order::Less;
    }
    #[cfg(verus_keep_ghost)]
    proof! { zero_is_all_zeros(bytes@); }
    let mut at: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= bytes@.len(),
            bytes@.len() > 0,
            bytes@[0] < 128,
            followed_by(0, bytes@) >= 0,
            followed_by(0, bytes@) == 0 <==> (forall|i: int| 0 <= i < bytes@.len() ==> bytes@[i] == 0),
            forall|i: int| 0 <= i < at ==> bytes@[i] == 0,
        decreases bytes@.len() - at,
    ))]
    while at < bytes.len() {
        if bytes[at] != 0 {
            return Order::Greater;
        }
        at += 1;
    }
    Order::Equal
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl DecimalCoeff<'_> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match out {
        Some(value) => value == worth(*self),
        None => !narrow(worth(*self)),
    }))]
    pub fn as_i128(&self) -> Option<i128> {
        match self {
            Self::I128(value) => Some(*value),
            Self::Bytes(bytes) => narrowed(bytes_of(bytes)),
        }
    }

    /// The coefficient beside zero.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures one_order(int_order(worth(*self), 0), out)))]
    pub(super) fn sign(&self) -> Ordering {
        native_order::native(match self {
            Self::I128(value) => scalar_order::integers(*value, 0),
            Self::Bytes(bytes) => beside_zero(bytes_of(bytes)),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::DecimalCoeff;
    use num_bigint::{BigInt, Sign};
    use std::{borrow::Cow, cmp::Ordering};

    #[test]
    fn bytes_are_read_as_the_big_integer_they_spell() {
        let mut spellings: Vec<Vec<u8>> = vec![vec![]];
        for length in [1, 2, 15, 16, 17, 18, 32, 33] {
            for first in [0x00, 0x01, 0x7f, 0x80, 0xff] {
                for second in [0x00, 0x7f, 0x80, 0xff] {
                    for rest in [0x00, 0xff] {
                        let mut bytes = vec![rest; length];
                        if let Some(byte) = bytes.get_mut(1) { *byte = second; }
                        bytes[0] = first;
                        spellings.push(bytes);
                    }
                }
            }
        }
        for bytes in spellings {
            let whole = BigInt::from_signed_bytes_be(&bytes);
            let coefficient = DecimalCoeff::Bytes(Cow::Borrowed(&bytes));
            assert_eq!(coefficient.as_i128(), i128::try_from(&whole).ok(), "{bytes:?}");
            let sign = match whole.sign() {
                Sign::Minus => Ordering::Less,
                Sign::NoSign => Ordering::Equal,
                Sign::Plus => Ordering::Greater,
            };
            assert_eq!(coefficient.sign(), sign, "{bytes:?}");
        }
    }
}
