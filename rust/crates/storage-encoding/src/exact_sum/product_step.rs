//! The columns of a product of two numbers of 128 bits, each a number of 64 bits high.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The whole product of two halves.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == x * y,
))]
pub(super) fn partial(x: u64, y: u64) -> u128 {
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(0 <= x * y <= 0xffff_ffff_ffff_ffff * 0xffff_ffff_ffff_ffff) by (nonlinear_arith)
            requires 0 <= x <= 0xffff_ffff_ffff_ffff, 0 <= y <= 0xffff_ffff_ffff_ffff;
    }
    x as u128 * y as u128
}

/// The second column: what the lowest product carries, and the low halves of the two mixed products.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == first_high + left_low + right_low,
))]
pub(super) fn middle(first_high: u64, left_low: u64, right_low: u64) -> u128 {
    first_high as u128 + left_low as u128 + right_low as u128
}

/// The two columns above it, without the carry of the second: the highest product and the high halves of the mixed ones.
/// The greatest answer is the greatest number of 128 bits.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == x * y + left_high + right_high,
))]
pub(super) fn above(x: u64, y: u64, left_high: u64, right_high: u64) -> u128 {
    let last = partial(x, y);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(x * y <= 0xffff_ffff_ffff_ffff * 0xffff_ffff_ffff_ffff) by (nonlinear_arith)
            requires 0 <= x <= 0xffff_ffff_ffff_ffff, 0 <= y <= 0xffff_ffff_ffff_ffff;
    }
    last + left_high as u128 + right_high as u128
}

/// The limbs of an answer, the lowest first.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@[0] == first, out@[1] == second, out@[2] == third, out@[3] == fourth,
))]
pub(super) fn limbs(first: u64, second: u64, third: u64, fourth: u64) -> [u64; 4] {
    [first, second, third, fourth]
}
