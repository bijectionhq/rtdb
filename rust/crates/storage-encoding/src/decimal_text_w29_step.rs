//! Where the parts of a decimal spelling begin and end, and how many fractional digits its coefficient has.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use super::decimal_text_step::{consume, digit_at, Coefficient};
#[cfg(verus_keep_ghost)]
use super::decimal_text_step::digit;

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn is_sign(byte: u8) -> bool { byte == 43 || byte == 45 }

pub open spec fn marks_exponent(byte: u8) -> bool { byte == 69 || byte == 101 }

/// One byte of a coefficient: a digit counts behind the point, and one point may stand anywhere.
pub(crate) open spec fn stepped(state: Coefficient, byte: u8) -> Option<Coefficient> {
    if digit(byte as int, 48) {
        if state.point && state.fraction == i64::MAX { None }
        else { Some(Coefficient { point: state.point, digits: true,
            fraction: (state.fraction + if state.point { 1int } else { 0int }) as i64 }) }
    } else if byte == 46 && !state.point {
        Some(Coefficient { point: true, digits: state.digits, fraction: state.fraction })
    } else { None }
}

#[verifier::opaque]
pub(crate) open spec fn read(bytes: Seq<u8>, count: int) -> Option<Coefficient>
    decreases count,
{
    if count <= 0 {
        Some(Coefficient { point: false, digits: false, fraction: 0 })
    } else {
        match read(bytes, count - 1) {
            Some(state) => stepped(state, bytes[count - 1]),
            None => None,
        }
    }
}

pub(crate) open spec fn fraction_of(state: Option<Coefficient>) -> Option<i64> {
    match state {
        Some(state) => if state.digits { Some(state.fraction) } else { None },
        None => None,
    }
}

/// No later byte repairs a coefficient.
pub(crate) proof fn a_refusal_stays(bytes: Seq<u8>, refused: int, count: int)
    requires 0 <= refused <= count, read(bytes, refused) is None,
    ensures read(bytes, count) is None,
    decreases count - refused,
{
    reveal(read);
    if refused < count { a_refusal_stays(bytes, refused, count - 1); }
}

}

/// The value of a character among blocks of ten digits, each given by its zero.
#[allow(clippy::indexing_slicing, reason = "The loop guard bounds the index.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> (exists|i: int| 0 <= i < zeroes@.len() && digit(code as int, (#[trigger] zeroes@[i]) as int)),
    out matches Some(value) ==> value < 10
        && (exists|i: int| 0 <= i < zeroes@.len() && value + (#[trigger] zeroes@[i]) == code),
))]
pub(crate) fn digit_among(code: u32, zeroes: &[u32]) -> Option<u8> {
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= zeroes@.len(),
            forall|i: int| 0 <= i < at ==> !digit(code as int, (#[trigger] zeroes@[i]) as int),
        decreases zeroes@.len() - at,
    ))]
    while at < zeroes.len() {
        let zero = zeroes[at];
        let found = digit_at(code, zero);
        if found.is_some() {
            #[cfg(verus_keep_ghost)]
            proof! { assert(zero == zeroes@[at as int]); assert(digit(code as int, zeroes@[at as int] as int)); }
            return found;
        }
        at += 1;
    }
    None
}

/// The ASCII digit of a value below ten.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires value < 10,
    ensures digit(out as int, 48), out - 48 == value,
))]
pub(crate) fn ascii_digit(value: u8) -> u8 {
    48 + value
}

/// How many bytes the sign takes. A second sign is no part of it.
#[allow(clippy::indexing_slicing, reason = "The loop guard bounds the index.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <= text@.len(),
    out == (if text@.len() > 0 && is_sign(text@[0]) { 1int } else { 0int }),
))]
pub(crate) fn sign_width(text: &[u8]) -> usize {
    if text.len() > 0 && (text[0] == 43 || text[0] == 45) { 1 } else { 0 }
}

/// Where the first exponent marker stands, or the end of a spelling without one.
#[allow(clippy::indexing_slicing, reason = "The loop guard bounds the index.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <= text@.len(),
    forall|i: int| 0 <= i < out ==> !marks_exponent(#[trigger] text@[i]),
    out < text@.len() ==> marks_exponent(text@[out as int]),
))]
pub(crate) fn exponent_at(text: &[u8]) -> usize {
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= text@.len(),
            forall|i: int| 0 <= i < at ==> !marks_exponent(#[trigger] text@[i]),
        decreases text@.len() - at,
    ))]
    while at < text.len() {
        if text[at] == 69 || text[at] == 101 { return at; }
        at += 1;
    }
    at
}

/// The digits that remain without the leading zeroes. Zero itself has none.
#[allow(clippy::indexing_slicing, reason = "The loop guard bounds the index.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <= digits@.len(),
    forall|i: int| 0 <= i < digits@.len() - out ==> #[trigger] digits@[i] == 48,
    out > 0 ==> digits@[digits@.len() - out] != 48,
))]
pub(crate) fn significant_digits(digits: &[u8]) -> usize {
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= digits@.len(),
            forall|i: int| 0 <= i < at ==> #[trigger] digits@[i] == 48,
        decreases digits@.len() - at,
    ))]
    while at < digits.len() {
        if digits[at] != 48 { return digits.len() - at; }
        at += 1;
    }
    0
}

/// How many digits stand behind the point. A coefficient has at least one digit, at most one point and nothing else.
#[allow(clippy::indexing_slicing, reason = "The loop guard bounds the index.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == fraction_of(read(mantissa@, mantissa@.len() as int)),
))]
pub(crate) fn fraction_digits(mantissa: &[u8]) -> Option<i64> {
    let mut state = Coefficient { point: false, digits: false, fraction: 0 };
    let mut at = 0usize;
    #[cfg(verus_keep_ghost)]
    proof! { assert(read(mantissa@, 0) == Some(state)) by { reveal(read); } }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= mantissa@.len(),
            read(mantissa@, at as int) == Some(state),
        decreases mantissa@.len() - at,
    ))]
    while at < mantissa.len() {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(read(mantissa@, at + 1) == stepped(state, mantissa@[at as int])) by { reveal(read); }
        }
        match consume(state, mantissa[at]) {
            Some(next) => { state = next; }
            None => {
                #[cfg(verus_keep_ghost)]
                proof! { a_refusal_stays(mantissa@, at + 1, mantissa@.len() as int); }
                return None;
            }
        }
        at += 1;
    }
    if state.digits { Some(state.fraction) } else { None }
}
