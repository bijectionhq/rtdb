//! The operations on binary64 that decisions rest on. Each has one promise, and everything above is proved from these.
//!
//! Nothing is trusted. That the machine compares and rounds as IEEE 754 says is the premise `ieee`, and that rounding keeps
//! two numbers in order is the premise `rounds_in_order`. What rests on one of them names it. The tests below try both. That
//! comparisons compose is computed from the bits.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;
#[cfg(verus_keep_ghost)]
use vstd::std_specs::{cmp::le_ensures, ops::{AddSpec, DivSpec, MulSpec, SubSpec, add_ensures, div_ensures, mul_ensures, sub_ensures}};

#[cfg(verus_keep_ghost)]
verus! {

/// `x` is a number and not NaN.
pub open spec fn number(x: f64) -> bool { x.ieee_le(x) }

/// `x` is the higher one of two numbers. NaN is above nothing, and nothing is above it.
pub open spec fn above(x: f64, y: f64) -> bool { y.ieee_le(x) && !x.ieee_le(y) }

/// What a margin can be: neither negative, nor infinite, nor NaN.
pub open spec fn margin(x: f64) -> bool { 0.0f64.ieee_le(x) && x.ieee_le(1e308f64) }

/// PREMISE, neither proved nor trusted here: the machine compares two `f64` as IEEE 754 says, no operation on them traps, and
/// `+` and `-` round a margin to its side. A number less a margin is no more than the number, and with the margin added no less.
/// Neither Verus nor vstd says so. Every contract that rests on it requires it.
pub open spec fn ieee() -> bool {
    &&& forall|x: f64, y: f64, o: bool| #[trigger] le_ensures::<f64>(x, y, o) ==> o == x.ieee_le(y)
    &&& forall|x: f64, y: f64| #[trigger] x.sub_req(y)
    &&& forall|x: f64, y: f64| #[trigger] x.add_req(y)
    &&& forall|x: f64, y: f64| #[trigger] x.mul_req(y)
    &&& forall|x: f64, y: f64| #[trigger] x.div_req(y)
    &&& forall|x: f64, m: f64, o: f64| #[trigger] sub_ensures::<f64>(x, m, o) && number(x) && margin(m) ==> o.ieee_le(x)
    &&& forall|x: f64, m: f64, o: f64| #[trigger] add_ensures::<f64>(x, m, o) && number(x) && margin(m) ==> x.ieee_le(o)
}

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

/// `out` is what `x * y` gives.
pub open spec fn product(x: f64, y: f64, out: f64) -> bool { mul_ensures::<f64>(x, y, out) }

/// `out` is what `x / y` gives.
pub open spec fn quotient(x: f64, y: f64, out: f64) -> bool { div_ensures::<f64>(x, y, out) }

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

#[cfg_attr(verus_keep_ghost, verus_spec(out => requires ieee(), ensures out == x.ieee_le(y)))]
pub(crate) fn at_most(x: f64, y: f64) -> bool {
    x <= y
}

/// Whether what lies at `lower` or farther can be nearer than `best`. What is passed over isn't: no distance from `lower` on is
/// below `best`. A bound that is no number passes over nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ieee(),
    ensures
        !out ==> forall|distance: f64| lower.ieee_le(distance) ==> #[trigger] best.ieee_le(distance),
        best.ieee_le(lower) ==> !out,
))]
pub(crate) fn may_be_nearer(lower: f64, best: f64) -> bool {
    let out = !at_most(best, lower);
    #[cfg(verus_keep_ghost)]
    proof! {
        if !out {
            assert forall|distance: f64| lower.ieee_le(distance) implies #[trigger] best.ieee_le(distance) by {
                in_order(best, lower, distance);
            }
        }
    }
    out
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => requires ieee(), ensures out == number(x)))]
pub(crate) fn is_number(x: f64) -> bool { at_most(x, x) }

#[cfg_attr(verus_keep_ghost, verus_spec(out => requires ieee(), ensures out == above(x, y)))]
pub(crate) fn is_above(x: f64, y: f64) -> bool { at_most(y, x) && !at_most(x, y) }

/// The lower of two values, and the number where the other is NaN. `x` where they are equal.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ieee(),
    ensures out == x || out == y, number(x) ==> out.ieee_le(x), number(y) ==> out.ieee_le(y),
))]
pub(crate) fn least(x: f64, y: f64) -> f64 {
    #[cfg(verus_keep_ghost)]
    proof! { if number(x) && number(y) { one_is_at_most(x, y); } }
    if at_most(x, y) || !is_number(y) { x } else { y }
}

/// The higher of two values, and the number where the other is NaN. `x` where they are equal.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ieee(),
    ensures out == x || out == y, number(x) ==> x.ieee_le(out), number(y) ==> y.ieee_le(out),
))]
pub(crate) fn greatest(x: f64, y: f64) -> f64 {
    #[cfg(verus_keep_ghost)]
    proof! { if number(x) && number(y) { one_is_at_most(x, y); } }
    if at_most(y, x) || !is_number(y) { x } else { y }
}

/// `x` less a margin, never above `x`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => requires ieee(), ensures less(x, by, out), number(x) && margin(by) ==> out.ieee_le(x)))]
pub(crate) fn lowered(x: f64, by: f64) -> f64 {
    x - by
}

/// `x` with a margin added, never below `x`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => requires ieee(), ensures more(x, by, out), number(x) && margin(by) ==> x.ieee_le(out)))]
pub(crate) fn raised(x: f64, by: f64) -> f64 {
    x + by
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => requires ieee(), ensures product(x, y, out)))]
pub(crate) fn times(x: f64, y: f64) -> f64 { x * y }

#[cfg_attr(verus_keep_ghost, verus_spec(out => requires ieee(), ensures quotient(x, y, out)))]
pub(crate) fn over(x: f64, y: f64) -> f64 { x / y }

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
            assert!(!is_above(x, f64::NAN) && !is_above(f64::NAN, x) && !is_above(x, x));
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
