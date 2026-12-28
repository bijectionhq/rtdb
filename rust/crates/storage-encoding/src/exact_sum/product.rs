//! The exact product of two numbers of 128 bits, in four limbs.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
use rtdb_scalar::limbs::{base, low, place};

#[path = "product_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod product_step;

#[cfg(verus_keep_ghost)]
verus! {

proof fn four_limbs(limbs: Seq<u64>)
    requires limbs.len() == 4,
    ensures low(limbs, 4) == limbs[0] + limbs[1] * base() + limbs[2] * (base() * base())
        + limbs[3] * (base() * base() * base()),
{
    reveal_with_fuel(low, 5);
    reveal_with_fuel(place, 5);
    assert(place(0) == 1);
    assert(place(1) == base());
    assert(place(2) == base() * base());
    assert(place(3) == base() * base() * base());
    assert(low(limbs, 1) == limbs[0]) by (nonlinear_arith)
        requires low(limbs, 1) == 0 + limbs[0] * place(0), place(0) == 1;
}

proof fn by_halves(a0: int, a1: int, b0: int, b1: int, unit: int)
    ensures (a0 + a1 * unit) * (b0 + b1 * unit) == a0 * b0 + (a0 * b1) * unit + (a1 * b0) * unit + (a1 * b1) * (unit * unit),
{
    let a1u = a1 * unit;
    let b1u = b1 * unit;
    assert((a0 + a1u) * (b0 + b1u) == a0 * b0 + a0 * b1u + a1u * b0 + a1u * b1u) by (nonlinear_arith);
    assert(a0 * b1u == (a0 * b1) * unit) by (nonlinear_arith) requires b1u == b1 * unit;
    assert(a1u * b0 == (a1 * b0) * unit) by (nonlinear_arith) requires a1u == a1 * unit;
    assert(a1u * b1u == (a1 * b1) * (unit * unit)) by (nonlinear_arith) requires a1u == a1 * unit, b1u == b1 * unit;
}

proof fn half_product(x: u64, y: u64)
    ensures 0 <= x * y <= (base() - 1) * (base() - 1),
{
    assert(0 <= x * y <= (base() - 1) * (base() - 1)) by (nonlinear_arith)
        requires 0 <= x <= base() - 1, 0 <= y <= base() - 1;
}

} // verus!

/// The low and the high half of a number.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures n == out.0 + out.1 * base()))]
fn halves(n: u128) -> (u64, u64) {
    #[cfg(verus_keep_ghost)]
    proof! {
        let lo: u64 = n as u64;
        let hi: u64 = (n >> 64u128) as u64;
        assert(n == (lo as u128) + ((hi as u128) << 64u128)) by (bit_vector)
            requires lo == n as u64, hi == (n >> 64u128) as u64;
        vstd::arithmetic::power2::lemma2_to64();
        vstd::bits::lemma_u128_shl_is_mul(hi as u128, 64u128);
    }
    (n as u64, (n >> 64) as u64)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures low(out@, 4) == a * b))]
pub(super) fn product(a: u128, b: u128) -> [u64; 4] {
    let (a0, a1) = halves(a);
    let (b0, b1) = halves(b);
    #[cfg(verus_keep_ghost)]
    proof! {
        half_product(a0, b0);
        half_product(a0, b1);
        half_product(a1, b0);
        half_product(a1, b1);
        by_halves(a0 as int, a1 as int, b0 as int, b1 as int, base());
    }
    let first = product_step::partial(a0, b0);
    let left = product_step::partial(a0, b1);
    let right = product_step::partial(a1, b0);
    let (limb0, first_high) = halves(first);
    let (left_low, left_high) = halves(left);
    let (right_low, right_high) = halves(right);
    let (limb1, carry) = halves(product_step::middle(first_high, left_low, right_low));
    let top = product_step::above(a1, b1, left_high, right_high);
    #[cfg(verus_keep_ghost)]
    proof! {
        let u = base();
        assert(first_high <= u - 2 && left_high <= u - 2 && right_high <= u - 2 && carry <= 2 && top + carry <= u128::MAX)
            by (nonlinear_arith)
            requires
                u == 0x1_0000_0000_0000_0000int,
                0 <= limb0 < u, 0 <= left_low < u, 0 <= right_low < u, 0 <= limb1 < u,
                limb0 + first_high * u <= (u - 1) * (u - 1),
                left_low + left_high * u <= (u - 1) * (u - 1),
                right_low + right_high * u <= (u - 1) * (u - 1),
                first_high + left_low + right_low == limb1 + carry * u,
                top <= (u - 1) * (u - 1) + left_high + right_high;
    }
    let (limb2, limb3) = halves(top + carry as u128);
    let out = product_step::limbs(limb0, limb1, limb2, limb3);
    #[cfg(verus_keep_ghost)]
    proof! {
        four_limbs(out@);
        let u = base();
        let hi: int = limb2 + limb3 * u;
        assert(limb0 + limb1 * u + limb2 * (u * u) + limb3 * (u * u * u)
            == first + left * u + right * u + (hi - left_high - right_high - carry) * (u * u))
            by (nonlinear_arith)
            requires
                first == limb0 + first_high * u,
                left == left_low + left_high * u,
                right == right_low + right_high * u,
                first_high + left_low + right_low == limb1 + carry * u,
                hi == limb2 + limb3 * u;
    }
    out
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::product;

    #[test]
    fn a_product_keeps_every_carry() {
        assert_eq!(product(u128::MAX, u128::MAX), [1, 0, u64::MAX - 1, u64::MAX]);
        assert_eq!(product(u128::MAX, 1), [u64::MAX, u64::MAX, 0, 0]);
        assert_eq!(product(1 << 64, 1 << 64), [0, 0, 1, 0]);
        assert_eq!(product(0, u128::MAX), [0; 4]);
    }
}
