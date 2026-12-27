//! Multiplication and exact division of a six-limb magnitude by one word.
//! Signed accumulation uses the common coefficient and carry operations.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use crate::limbs::{base, low, low_is_below_its_place, low_reads_its_limbs, place};
#[cfg(verus_keep_ghost)]
use vstd::{arithmetic::div_mod::{lemma_fundamental_div_mod, lemma_mod_pos_bound}, prelude::*};

#[cfg(verus_keep_ghost)]
verus! {
/// The limbs from `n` up, as a number of their own.
pub open spec fn high(limbs: Seq<u64>, n: nat) -> int
    decreases 6 - n,
{
    if n >= 6 { 0 } else { limbs[n as int] + base() * high(limbs, n + 1) }
}

/// The limbs as a number without a sign.
pub open spec fn whole(limbs: Seq<u64>) -> int { low(limbs, 6) }

proof fn high_reads_its_limbs(left: Seq<u64>, right: Seq<u64>, n: nat)
    requires left.len() == 6, right.len() == 6, forall|i: int| n <= i < 6 ==> left[i] == right[i],
    ensures high(left, n) == high(right, n),
    decreases 6 - n,
{
    if n < 6 { high_reads_its_limbs(left, right, n + 1); }
}

/// A number is its first `n` limbs beside the rest.
proof fn split(limbs: Seq<u64>, n: nat)
    requires limbs.len() == 6, n <= 6,
    ensures whole(limbs) == low(limbs, n) + place(n) * high(limbs, n),
    decreases 6 - n,
{
    if n < 6 {
        split(limbs, n + 1);
        let (limb, unit, rest) = (limbs[n as int] as int, place(n), high(limbs, n + 1));
        assert(low(limbs, n + 1) == low(limbs, n) + limb * unit);
        assert(place(n + 1) == unit * base());
        assert(limb * unit + (unit * base()) * rest == unit * (limb + base() * rest)) by (nonlinear_arith);
    } else {
        assert(place(n) * 0 == 0);
    }
}

}

/// The product, or `None` where it passes 384 bits.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(product) ==> whole(product@) == whole(limbs@) * factor,
        out is None ==> whole(limbs@) * factor >= place(6),
))]
pub(super) fn scaled(limbs: [u64; 6], factor: u64) -> Option<[u64; 6]> {
    let mut out = [0u64; 6];
    let mut carry = 0u64;
    let mut i = 0usize;
    #[cfg(verus_keep_ghost)]
    proof! { assert(0 * factor == 0 && 0 * place(0) == 0); }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= 6, out@.len() == 6, limbs@.len() == 6,
            low(out@, i as nat) + carry * place(i as nat) == low(limbs@, i as nat) * factor,
        decreases 6 - i,
    ))]
    while i < 6 {
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost before = out@;
            let ghost held = carry;
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(limbs@[i as int] * factor <= 0xffff_ffff_ffff_ffff * 0xffff_ffff_ffff_ffff) by (nonlinear_arith)
                requires limbs@[i as int] <= 0xffff_ffff_ffff_ffff, factor <= 0xffff_ffff_ffff_ffff;
        }
        let wide = limbs[i] as u128 * factor as u128 + carry as u128;
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(wide == (wide as u64) as u128 + ((wide >> 64) as u64) as u128 * 0x1_0000_0000_0000_0000u128) by (bit_vector);
        }
        out[i] = wide as u64;
        carry = (wide >> 64) as u64;
        #[cfg(verus_keep_ghost)]
        proof! {
            let (unit, limb, digit) = (place(i as nat), limbs@[i as int] as int, out@[i as int] as int);
            low_reads_its_limbs(out@, before, i as nat);
            assert(digit + carry * base() == limb * factor + held);
            assert((digit + carry * base()) * unit == digit * unit + carry * (unit * base())) by (nonlinear_arith);
            assert((limb * factor + held) * unit == (limb * unit) * factor + held * unit) by (nonlinear_arith);
            assert((low(limbs@, i as nat) + limb * unit) * factor == low(limbs@, i as nat) * factor + (limb * unit) * factor)
                by (nonlinear_arith);
        }
        i += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        low_is_below_its_place(out@, 6);
        if carry == 0 {
            assert(carry * place(6) == 0) by (nonlinear_arith) requires carry == 0;
        } else {
            assert(carry * place(6) >= place(6)) by (nonlinear_arith) requires carry >= 1, place(6) > 0;
        }
    }
    if carry == 0 { Some(out) } else { None }
}

/// The quotient and the rest of a division.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires divisor > 0,
    ensures whole(limbs@) == whole(out.0@) * divisor + out.1, out.1 < divisor,
))]
pub(super) fn divided(limbs: [u64; 6], divisor: u64) -> ([u64; 6], u64) {
    let mut out = [0u64; 6];
    let mut rest = 0u64;
    let mut i = 6usize;
    #[cfg(verus_keep_ghost)]
    proof! { assert(0 * divisor == 0); }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= 6, out@.len() == 6, limbs@.len() == 6, rest < divisor,
            high(limbs@, i as nat) == high(out@, i as nat) * divisor + rest,
        decreases i,
    ))]
    while i > 0 {
        i -= 1;
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost before = out@;
            let ghost held = rest as int;
        }
        let wide = rest as u128 * 0x1_0000_0000_0000_0000 + limbs[i] as u128;
        let digit = wide / divisor as u128;
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_fundamental_div_mod(wide as int, divisor as int);
            lemma_mod_pos_bound(wide as int, divisor as int);
            assert(wide < divisor * base()) by (nonlinear_arith)
                requires wide == held * base() + limbs@[i as int], held <= divisor - 1, limbs@[i as int] <= base() - 1;
            assert(digit < base()) by (nonlinear_arith)
                requires divisor * digit <= wide, wide < divisor * base(), divisor > 0;
        }
        out[i] = digit as u64;
        rest = (wide % divisor as u128) as u64;
        #[cfg(verus_keep_ghost)]
        proof! {
            high_reads_its_limbs(out@, before, i as nat + 1);
            let above = high(before, i as nat + 1);
            assert(high(limbs@, i as nat) == limbs@[i as int] + base() * high(limbs@, i as nat + 1));
            assert(high(out@, i as nat) == digit + base() * above);
            assert(limbs@[i as int] + base() * (above * divisor + held) == (digit + base() * above) * divisor + rest) by (nonlinear_arith)
                requires held * base() + limbs@[i as int] == divisor * digit + rest;
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        split(limbs@, 0);
        split(out@, 0);
        assert(1 * high(limbs@, 0) == high(limbs@, 0) && 1 * high(out@, 0) == high(out@, 0));
    }
    (out, rest)
}
