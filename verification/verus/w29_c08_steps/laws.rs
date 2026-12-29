//! Composition laws for the decisions that the resolver, the geometry operations and the decimal parser use.

use crate::{decimal_text_step::digit, decimal_text_w29_step::{a_refusal_stays, fraction_of, is_sign, marks_exponent, read, stepped}, resolver_w29_step::below};
use vstd::prelude::*;

verus! {

/// An interval that holds an instant holds its own start, so the refusal of an empty one loses no instant.
proof fn an_interval_with_an_instant_starts_with_one(from: i64, to: i64, at: i64)
    requires from <= at, below(at, to),
    ensures below(from, to),
{
}

/// A sign, a digit and an exponent marker are never taken for each other, so the parts of a spelling meet at one place.
proof fn the_parts_of_a_spelling_are_distinct(byte: u8)
    ensures
        !(is_sign(byte) && marks_exponent(byte)),
        !(digit(byte as int, 48) && (is_sign(byte) || marks_exponent(byte))),
{
}

/// A coefficient that holds a sign or an exponent marker has no scale, so the cut before the marker loses nothing.
proof fn a_marker_inside_a_coefficient_is_refused(bytes: Seq<u8>, at: int)
    requires 0 <= at < bytes.len(), is_sign(bytes[at]) || marks_exponent(bytes[at]),
    ensures fraction_of(read(bytes, bytes.len() as int)) is None,
{
    assert(read(bytes, at + 1) is None) by {
        reveal(read);
        if let Some(state) = read(bytes, at) { assert(stepped(state, bytes[at]) is None); }
    }
    a_refusal_stays(bytes, at + 1, bytes.len() as int);
}

/// An empty coefficient has no digit, so a lone sign or exponent is no number.
proof fn an_empty_coefficient_is_refused(bytes: Seq<u8>)
    requires bytes.len() == 0,
    ensures fraction_of(read(bytes, 0)) is None,
{
    reveal(read);
}

/// A digit before the point leaves the fraction as it was.
proof fn a_whole_digit_leaves_the_fraction(bytes: Seq<u8>, count: int)
    requires
        0 <= count < bytes.len(), digit(bytes[count] as int, 48),
        read(bytes, count) matches Some(state) && !state.point,
    ensures
        read(bytes, count + 1) matches Some(state) && state.digits && !state.point
            && state.fraction == read(bytes, count)->0.fraction,
{
    assert(read(bytes, count + 1) == stepped(read(bytes, count)->0, bytes[count])) by { reveal(read); }
}

}
