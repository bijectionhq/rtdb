//! The exact parts of a variance.
//!
//! The square of an integer enters the exact sum of squares as doubles ([`split_square`]). The sum of the inputs and the
//! sum of their squares are integers times powers of two, and [`places`] says how far each is shifted before
//! `count * squares - sum * sum` is divided by `count * divisor` (`one_quotient`).
//!
//! `verification/verus/variance_places` mounts this file. That an integer of at most 52 bits times a power of two is a
//! double, and that the quotient is rounded once, stays with the caller.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;
#[cfg(verus_keep_ghost)]
use vstd::arithmetic::div_mod::lemma_fundamental_div_mod;

/// `2^52`.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const PART: u128 = 4503599627370496;

/// How far the two sums and the quotient of a variance are shifted.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Places {
    /// The shift of the sum of squares.
    pub squares: u64,
    /// The shift of the square of the sum.
    pub product: u64,
    pub numerator: u64,
    pub denominator: u64,
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn times(digit: int, place: int) -> int { digit * place }

/// `part` is an integer of at most 52 bits times `place`.
pub open spec fn of_52_bits(part: int, place: int) -> bool {
    exists|digit: int| 0 <= digit < PART && part == #[trigger] times(digit, place)
}

/// A sum with the place `sum` and a sum of squares with the place `squares` reach one place, and no shift is wasted.
pub open spec fn aligns(out: Places, sum: int, squares: int) -> bool {
    &&& out.squares - out.product == squares - 2 * sum
    &&& out.squares == 0 || out.product == 0
    &&& out.numerator - out.denominator == squares - out.squares
    &&& out.numerator == 0 || out.denominator == 0
}

}

/// `size * size` as three parts, each an integer of at most 52 bits times 1, `2^52` and `2^104`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.0 + out.1 + out.2 == size as int * size as int,
        of_52_bits(out.0 as int, 1),
        of_52_bits(out.1 as int, PART as int),
        of_52_bits(out.2 as int, PART as int * PART as int),
))]
pub fn split_square(size: u64) -> (u128, u128, u128) {
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(0 <= size as int * size as int <= 340282366920938463426481119284349108225int) by (nonlinear_arith)
            requires 0 <= size <= 18446744073709551615int;
    }
    let square = size as u128 * size as u128;
    let rest = square / PART;
    let (low, middle, high) = (square % PART, rest % PART, rest / PART);
    #[cfg(verus_keep_ghost)]
    proof! {
        lemma_fundamental_div_mod(square as int, PART as int);
        lemma_fundamental_div_mod(rest as int, PART as int);
        assert(square == low + middle * 4503599627370496int + high * 20282409603651670423947251286016int);
        assert(PART as int * PART as int == 20282409603651670423947251286016int) by (compute_only);
        assert(times(low as int, 1) == low);
        assert(times(middle as int, PART as int) == middle * 4503599627370496int);
        assert(times(high as int, PART as int * PART as int) == high * 20282409603651670423947251286016int);
    }
    (low, middle * PART, high * 20282409603651670423947251286016)
}

/// The shifts for a sum that counts units of `2^sum` and a sum of squares that counts units of `2^squares`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures aligns(out, sum as int, squares as int)))]
pub fn places(sum: i32, squares: i32) -> Places {
    let (product, squares) = (2 * sum as i64, squares as i64);
    let place = if squares < product { squares } else { product };
    Places {
        squares: (squares - place) as u64,
        product: (product - place) as u64,
        numerator: if place > 0 { place as u64 } else { 0 },
        denominator: if place < 0 { (-place) as u64 } else { 0 },
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn the_parts_of_a_square_are_doubles_that_add_up_to_it() {
        for size in [0, 1, (1 << 26) + 1, (1 << 53) - 1, 1 << 63, u64::MAX] {
            let (low, middle, high) = split_square(size);
            assert_eq!(low + middle + high, u128::from(size) * u128::from(size), "{size}");
            for part in [low, middle, high] {
                assert_eq!(part as f64 as u128, part, "{size}");
            }
        }
    }

    #[test]
    fn both_sums_reach_the_lower_place() {
        assert_eq!(places(0, 0), Places { squares: 0, product: 0, numerator: 0, denominator: 0 });
        assert_eq!(places(-3, -4), Places { squares: 2, product: 0, numerator: 0, denominator: 6 });
        assert_eq!(places(5, 4), Places { squares: 0, product: 6, numerator: 4, denominator: 0 });
        assert_eq!(places(i32::MIN, i32::MAX).squares, (1 << 32) + (1 << 31) - 1);
    }
}
