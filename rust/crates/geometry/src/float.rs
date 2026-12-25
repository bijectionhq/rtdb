//! The operations on binary64 that decisions rest on. Each has one promise, and everything above is proved from these.
//!
//! What is TRUSTED stands in the two axioms: the machine compares as IEEE 754 says, and a sum or difference is rounded to
//! the side on which it lies. `verification/rtdb/TRACE.md` lists both. `rounds_in_order` is a premise that a law has to name.
//! The tests below try all three. That comparisons compose is computed from the bits.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;
#[cfg(verus_keep_ghost)]
use vstd::std_specs::{cmp::{le_ensures, lt_ensures}, ops::{AddSpec, SubSpec, add_ensures, sub_ensures}};

#[cfg(verus_keep_ghost)]
verus! {

/// `x` is a number and not NaN.
pub open spec fn number(x: f64) -> bool { x.ieee_le(x) }

/// What a margin can be: neither negative, nor infinite, nor NaN.
pub open spec fn margin(x: f64) -> bool { 0.0f64.ieee_le(x) && x.ieee_le(1e308f64) }

/// TRUSTED: `<=` and `<` of two `f64` are the comparisons of IEEE 754. NaN is in no order with anything.
/// <https://doc.rust-lang.org/std/primitive.f64.html>
pub axiom fn comparisons_are_ieee()
    ensures
        forall|x: f64, y: f64, o: bool| #[trigger] le_ensures::<f64>(x, y, o) ==> o == x.ieee_le(y),
        forall|x: f64, y: f64, o: bool| #[trigger] lt_ensures::<f64>(x, y, o) ==> o == x.ieee_lt(y),
;

/// TRUSTED: `+` and `-` of two `f64` never trap. A number less a margin is rounded to no more than the number, and a number
/// with a margin added to no less. IEEE 754 rounds in order, and the number itself is a value to round to.
pub axiom fn margins_round_to_their_side()
    ensures
        forall|x: f64, y: f64| #[trigger] x.sub_req(y),
        forall|x: f64, y: f64| #[trigger] x.add_req(y),
        forall|x: f64, m: f64, o: f64| #[trigger] sub_ensures::<f64>(x, m, o) && number(x) && margin(m) ==> o.ieee_le(x),
        forall|x: f64, m: f64, o: f64| #[trigger] add_ensures::<f64>(x, m, o) && number(x) && margin(m) ==> x.ieee_le(o),
;

/// Two numbers from which one margin is taken stay in order, and so do two to which one margin is added.
pub open spec fn order_kept(x: f64, y: f64, m: f64) -> bool {
    x.ieee_le(y) && margin(m) ==> {
        &&& forall|p: f64, q: f64| #[trigger] sub_ensures::<f64>(x, m, p) && #[trigger] sub_ensures::<f64>(y, m, q) ==> p.ieee_le(q)
        &&& forall|p: f64, q: f64| #[trigger] add_ensures::<f64>(x, m, p) && #[trigger] add_ensures::<f64>(y, m, q) ==> p.ieee_le(q)
    }
}

/// PREMISE, neither proved nor trusted here: rounding keeps two numbers in order. IEEE 754 says so, but neither Verus nor
/// vstd does. What rests on it names it.
pub open spec fn rounds_in_order() -> bool { forall|x: f64, y: f64, m: f64| #[trigger] order_kept(x, y, m) }

/// `out` is what `x - y` gives.
pub open spec fn less(x: f64, y: f64, out: f64) -> bool { sub_ensures::<f64>(x, y, out) }

/// `out` is what `x + y` gives.
pub open spec fn more(x: f64, y: f64, out: f64) -> bool { add_ensures::<f64>(x, y, out) }

/// Only numbers are in order.
pub proof fn ordered_are_numbers(x: f64, y: f64)
    requires x.ieee_le(y),
    ensures number(x), number(y),
{
    assert(x.ieee_le(y) ==> x.ieee_le(x) && y.ieee_le(y)) by (bit_vector);
}

pub proof fn in_order(x: f64, y: f64, z: f64)
    requires x.ieee_le(y), y.ieee_le(z),
    ensures x.ieee_le(z),
{
    assert(x.ieee_le(y) && y.ieee_le(z) ==> x.ieee_le(z)) by (bit_vector);
}

/// Of two numbers one is at most the other.
pub proof fn one_is_at_most(x: f64, y: f64)
    requires number(x), number(y),
    ensures x.ieee_le(y) || y.ieee_le(x),
{
    assert(x.ieee_le(x) && y.ieee_le(y) ==> x.ieee_le(y) || y.ieee_le(x)) by (bit_vector);
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == x.ieee_le(y)))]
pub(crate) fn at_most(x: f64, y: f64) -> bool {
    #[cfg(verus_keep_ghost)]
    proof! { comparisons_are_ieee(); }
    x <= y
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == number(x)))]
pub(crate) fn is_number(x: f64) -> bool { at_most(x, x) }

/// The lower of two values, and the number where the other is NaN. `x` where they are equal.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == x || out == y, number(x) ==> out.ieee_le(x), number(y) ==> out.ieee_le(y),
))]
pub(crate) fn least(x: f64, y: f64) -> f64 {
    #[cfg(verus_keep_ghost)]
    proof! { if number(x) && number(y) { one_is_at_most(x, y); } }
    if at_most(x, y) || !is_number(y) { x } else { y }
}

/// The higher of two values, and the number where the other is NaN. `x` where they are equal.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == x || out == y, number(x) ==> x.ieee_le(out), number(y) ==> y.ieee_le(out),
))]
pub(crate) fn greatest(x: f64, y: f64) -> f64 {
    #[cfg(verus_keep_ghost)]
    proof! { if number(x) && number(y) { one_is_at_most(x, y); } }
    if at_most(y, x) || !is_number(y) { x } else { y }
}

/// `x` less a margin, never above `x`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures less(x, by, out), number(x) && margin(by) ==> out.ieee_le(x)))]
pub(crate) fn lowered(x: f64, by: f64) -> f64 {
    #[cfg(verus_keep_ghost)]
    proof! { margins_round_to_their_side(); }
    x - by
}

/// `x` with a margin added, never below `x`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures more(x, by, out), number(x) && margin(by) ==> x.ieee_le(out)))]
pub(crate) fn raised(x: f64, by: f64) -> f64 {
    #[cfg(verus_keep_ghost)]
    proof! { margins_round_to_their_side(); }
    x + by
}

#[cfg(test)]
mod tests {
    use super::*;

    const VALUES: [f64; 14] = [
        f64::NEG_INFINITY, f64::MIN, -180.0, -1e-10, -f64::MIN_POSITIVE, -5e-324, -0.0, 0.0, 5e-324, 1e-10, 1.0, 180.0, f64::MAX,
        f64::INFINITY,
    ];

    #[test]
    fn numbers_are_in_one_order_and_nan_in_none() {
        for (i, &x) in VALUES.iter().enumerate() {
            for (j, &y) in VALUES.iter().enumerate() {
                let equal = x == 0.0 && y == 0.0;
                assert_eq!(at_most(x, y), i <= j || equal, "{x} {y}");
                assert_eq!((least(x, y), greatest(x, y)), if i <= j { (x, y) } else { (y, x) }, "{x} {y}");
            }
            assert!(!at_most(x, f64::NAN) && !at_most(f64::NAN, x));
            assert_eq!((least(x, f64::NAN), least(f64::NAN, x)), (x, x));
            assert_eq!((greatest(x, f64::NAN), greatest(f64::NAN, x)), (x, x));
        }
        assert!(!is_number(f64::NAN) && !is_number(least(f64::NAN, f64::NAN)));
    }

    #[test]
    fn a_margin_never_rounds_past_the_number() {
        for x in VALUES {
            for by in [0.0, 5e-324, 1e-10, 1.0, 180.0, 1e308] {
                assert!(lowered(x, by) <= x && x <= raised(x, by), "{x} {by}");
                for y in VALUES.into_iter().filter(|y| x <= *y) {
                    assert!(lowered(x, by) <= lowered(y, by) && raised(x, by) <= raised(y, by), "{x} {y} {by}");
                }
            }
        }
    }
}
