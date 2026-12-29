//! The coefficient that a decimal text has at the scale of a type.
//!
//! The digits are read once, from the first one on. The digits past the places of the type decide the rounding and nothing
//! else: the first of them tells whether half a place is reached. So a text of any length needs no big number, and one that
//! the type does not hold is refused and never cut. `verification/verus/decimal_row` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_scalar::decimal_row::{Signed, settled};
use rtdb_scalar::decimal_shape::DecimalShape;
use rtdb_scalar::wide::{Wide, of, raised, times_plus};

#[cfg(verus_keep_ghost)]
use rtdb_scalar::decimal_row::{a_nearest_quotient, a_sign_goes_out, holds, nearest, signed, size, spelled};
#[cfg(verus_keep_ghost)]
use rtdb_scalar::wide::{places_rise, room, up, value};
#[cfg(verus_keep_ghost)]
use rtdb_scalar::{limbs::low_is_below_its_place, tens::{tens, tens_rise}};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn is_digit(byte: u8) -> bool { 48 <= byte <= 57 }

/// How many digits stand among the first `n` bytes.
#[verifier::opaque]
pub open spec fn count(text: Seq<u8>, n: nat) -> nat
    decreases n,
{
    if n == 0 { 0 }
    else if is_digit(text[n - 1]) { count(text, (n - 1) as nat) + 1 }
    else { count(text, (n - 1) as nat) }
}

/// The number that the digits among the first `n` bytes write. A point and a sign write nothing.
#[verifier::opaque]
pub open spec fn number(text: Seq<u8>, n: nat) -> int
    decreases n,
{
    if n == 0 { 0 }
    else if is_digit(text[n - 1]) { number(text, (n - 1) as nat) * 10 + (text[n - 1] - 48) }
    else { number(text, (n - 1) as nat) }
}

/// Where the exponent begins, looked for from `from` on, or else the end of the text.
#[verifier::opaque]
pub open spec fn mantissa(text: Seq<u8>, from: nat) -> nat
    decreases text.len() - from,
{
    if from >= text.len() || text[from as int] == 69 || text[from as int] == 101 { from } else { mantissa(text, from + 1) }
}

/// The coefficient that the text writes: its digits before the exponent, with its sign.
pub open spec fn written(text: Seq<u8>) -> int {
    signed(text.len() > 0 && text[0] == 45, number(text, mantissa(text, 0)))
}

/// The digits that are dropped, once `seen` of them are read and `keep` stay.
pub open spec fn gone(seen: int, keep: int) -> nat { if seen > keep { (seen - keep) as nat } else { 0 } }

proof fn count_next(text: Seq<u8>, i: nat)
    requires i < text.len(),
    ensures count(text, i + 1) == if is_digit(text[i as int]) { count(text, i) + 1 } else { count(text, i) },
{
    reveal(count);
}

/// Each further digit is a place more.
proof fn digits_rise(text: Seq<u8>, a: nat, b: nat)
    requires a <= b,
    ensures
        count(text, a) <= count(text, b),
        0 <= number(text, a),
        number(text, a) * tens((count(text, b) - count(text, a)) as nat) <= number(text, b),
        number(text, b) < tens(count(text, b)),
    decreases b,
{
    reveal(count);
    reveal(number);
    if a < b {
        digits_rise(text, a, (b - 1) as nat);
        let (more, short) = ((count(text, b) - count(text, a)) as nat, (count(text, (b - 1) as nat) - count(text, a)) as nat);
        if is_digit(text[b - 1]) {
            assert(number(text, a) * (10 * tens(short)) == 10 * (number(text, a) * tens(short))) by (nonlinear_arith);
        }
    } else {
        if b > 0 { digits_rise(text, (b - 1) as nat, (b - 1) as nat); }
        assert(number(text, a) * 1 == number(text, a));
    }
}

/// One more digit behind `out`, whose dropped digits are worth `rest`.
proof fn one_more_digit(out: int, rest: int, places: nat, digit: int)
    requires 0 <= rest < tens(places), 0 <= digit <= 9,
    ensures
        (out * tens(places) + rest) * 10 + digit == out * tens(places + 1) + (rest * 10 + digit),
        0 <= rest * 10 + digit < tens(places + 1),
        places > 0 ==> (2 * rest >= tens(places) <==> 2 * (rest * 10 + digit) >= tens(places + 1)),
{
    let unit = tens(places);
    assert(tens(places + 1) == 10 * unit);
    assert((out * unit + rest) * 10 == out * (10 * unit) + rest * 10) by (nonlinear_arith);
    if places > 0 { assert(unit == 10 * tens((places - 1) as nat)); }
}

/// The sign of a number does not change what is nearest to it.
proof fn a_sign_keeps_the_nearest(negative: bool, number: int, unit: int, out: int)
    requires nearest(number, unit, out), number >= 0, out >= 0, unit >= 1,
    ensures nearest(signed(negative, number), unit, signed(negative, out)),
{
    a_sign_goes_out(negative, out, unit);
    assert(out * unit >= 0) by (nonlinear_arith) requires out >= 0, unit >= 1;
}

}

/// Where the exponent begins, and how many digits stand before it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.0 == mantissa(text@, 0),
    out.0 <= text@.len(),
    out.1 == count(text@, out.0 as nat),
))]
fn digits(text: &[u8]) -> (usize, usize) {
    let (mut i, mut seen) = (0usize, 0usize);
    #[cfg(verus_keep_ghost)]
    proof! { assert(count(text@, 0) == 0) by { reveal(count); } }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant i <= text@.len(), seen <= i, seen == count(text@, i as nat), mantissa(text@, 0) == mantissa(text@, i as nat),
        decreases text@.len() - i,
    ))]
    while i < text.len() && text[i] != 69 && text[i] != 101 {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(mantissa(text@, i as nat) == mantissa(text@, i as nat + 1)) by { reveal(mantissa); }
            count_next(text@, i as nat);
        }
        if text[i] >= 48 && text[i] <= 57 { seen += 1; }
        i += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(mantissa(text@, i as nat) == i) by { reveal(mantissa); } }
    (i, seen)
}

/// The number that the first `keep` digits before `end` write, rounded by the digits after them, or none past 640 bits.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires end <= text@.len(), keep <= count(text@, end as nat),
    ensures
        out matches Some(near) ==>
            nearest(number(text@, end as nat), tens((count(text@, end as nat) - keep) as nat), value(near)),
        out is None ==> 2 * number(text@, end as nat) >= room() * tens((count(text@, end as nat) - keep) as nat),
))]
fn rounded(text: &[u8], end: usize, keep: usize) -> Option<Wide> {
    let mut out = of(0);
    let (mut i, mut seen, mut further) = (0usize, 0usize, false);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(count(text@, 0) == 0) by { reveal(count); }
        assert(number(text@, 0) == 0) by { reveal(number); }
        assert(0 * tens(0) == 0);
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= end, end <= text@.len(), seen <= i, seen == count(text@, i as nat), keep <= count(text@, end as nat),
            ({
                let (unit, all) = (tens(gone(seen as int, keep as int)), number(text@, i as nat));
                let rest = all - value(out) * unit;
                0 <= rest < unit && further == (2 * rest >= unit)
            }),
        decreases end - i,
    ))]
    while i < end {
        let byte = text[i];
        #[cfg(verus_keep_ghost)]
        proof! {
            count_next(text@, i as nat);
            let before = number(text@, i as nat);
            assert(number(text@, i as nat + 1) == if is_digit(byte) { before * 10 + (byte - 48) } else { before })
                by { reveal(number); }
        }
        if byte >= 48 && byte <= 57 {
            let digit = byte - 48;
            #[cfg(verus_keep_ghost)]
            proof! {
                let places = gone(seen as int, keep as int);
                let rest = number(text@, i as nat) - value(out) * tens(places);
                one_more_digit(value(out), rest, places, digit as int);
                digits_rise(text@, i as nat + 1, end as nat);
                if seen < keep {
                    assert(value(out) * 1 == value(out));
                    assert((value(out) * 10 + digit) * 1 == value(out) * 10 + digit);
                    let (all, short) = (number(text@, i as nat + 1), (count(text@, end as nat) - keep) as nat);
                    let long = (count(text@, end as nat) - count(text@, i as nat + 1)) as nat;
                    tens_rise(short, long);
                    low_is_below_its_place(out@, 10);
                    places_rise(0, 10);
                    assert(all >= room() ==> all * tens(long) >= room() * tens(long)) by (nonlinear_arith) requires tens(long) >= 1;
                    assert(room() * tens(long) >= room() * tens(short)) by (nonlinear_arith)
                        requires tens(long) >= tens(short), room() >= 1;
                    assert(room() * tens(short) >= 0) by (nonlinear_arith) requires tens(short) >= 1, room() >= 1;
                } else {
                    assert(tens(1) == 10 * tens(0) && tens(0) == 1);
                }
            }
            if seen < keep {
                out = match times_plus(&out, 10, digit as u64) { Some(out) => out, None => return None };
            } else if seen == keep {
                further = digit >= 5;
            }
            seen += 1;
        }
        i += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        let unit = tens((count(text@, end as nat) - keep) as nat);
        let (all, kept) = (number(text@, end as nat), value(out));
        low_is_below_its_place(out@, 10);
        places_rise(0, 10);
        assert(room() >= 2) by { places_rise(0, 1); places_rise(1, 10); }
        a_nearest_quotient(false, false, all, unit, kept, all - kept * unit, if further { kept + 1 } else { kept });
        assert(kept * 1 == kept);
        assert(kept + 1 >= room() ==> kept * unit >= (room() - 1) * unit) by (nonlinear_arith) requires unit >= 1;
        assert((room() - 1) * unit == room() * unit - unit) by (nonlinear_arith);
        assert(room() * unit >= 2 * unit) by (nonlinear_arith) requires room() >= 2, unit >= 1;
    }
    if further { times_plus(&out, 1, 1) } else { Some(out) }
}

/// The coefficient at the scale of the type, for a decimal text whose digits stand at `scale`, or none where the type does
/// not hold it. It is the nearest number of the last place, a half away from zero.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(limbs) ==> holds(shape, spelled(limbs@))
        && nearest(written(text@) * up(shape.scale - scale), up(scale - shape.scale), spelled(limbs@)),
    out is None ==> 2 * size(written(text@) * up(shape.scale - scale)) >= room() * up(scale - shape.scale)
        || exists|out: int| #[trigger] nearest(written(text@) * up(shape.scale - scale), up(scale - shape.scale), out)
            && !holds(shape, out),
))]
pub fn coefficient_of(text: &[u8], scale: i32, shape: DecimalShape) -> Option<[u64; 4]> {
    let (end, long) = digits(text);
    let negative = text.len() > 0 && text[0] == 45;
    let by = shape.scale as i64 - scale as i64;
    let dropped = if by < 0 { (-by) as u64 } else { 0 };
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost all = number(text@, end as nat);
        let ghost unit = up(-by as int);
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        digits_rise(text@, 0, end as nat);
        assert(all >= 0) by { digits_rise(text@, end as nat, end as nat); }
        if by < 0 { tens_rise(0, dropped as nat); } else if by > 0 { tens_rise(0, by as nat); }
        a_sign_goes_out(negative, all, up(by as int));
        assert(all * 1 == all && room() * 1 == room());
        assert(all * up(by as int) >= all) by (nonlinear_arith) requires all >= 0, up(by as int) >= 1;
        if dropped > long {
            // Each digit is dropped, and the first dropped place holds none.
            tens_rise(long as nat + 1, dropped as nat);
            assert(tens(long as nat + 1) == 10 * tens(long as nat));
            assert(0 * unit == 0);
            assert(nearest(all, unit, 0));
        }
    }
    let near = if dropped > long as u64 {
        of(0)
    } else {
        match rounded(text, end, long - dropped as usize) { Some(near) => near, None => return None }
    };
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(nearest(all, unit, value(near)));
        assert(by >= 0 ==> value(near) == all) by {
            if by >= 0 { assert(value(near) * 1 == value(near)); }
        }
        assert(value(near) * 1 == value(near));
        low_is_below_its_place(near@, 10);
        places_rise(0, 10);
    }
    let near = match raised(&near, by) { Some(near) => near, None => return None };
    #[cfg(verus_keep_ghost)]
    proof! {
        low_is_below_its_place(near@, 10);
        assert(value(near) * 1 == value(near));
        a_sign_keeps_the_nearest(negative, all * up(by as int), unit, value(near));
    }
    let near = Signed { negative, size: near };
    #[cfg(verus_keep_ghost)]
    proof! { assert(nearest(written(text@) * up(by as int), unit, near.number())); }
    settled(&near, shape)
}
