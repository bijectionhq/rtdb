//! A number as an odd whole number and a power of two.
//!
//! The Verus area is `exact_sum`. `ExactSum::text` prints the digits in base 16.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::{arithmetic::power2::{lemma2_to64, lemma2_to64_rest, lemma_pow2_adds, lemma_pow2_pos, lemma_pow2_unfold, pow2}, prelude::*};

use super::{magnitude::{highest, window}, state::LIMBS};
#[cfg(verus_keep_ghost)]
use super::{
    magnitude::{one_division, shows, split_at, tail, under, value},
    state::place_is_a_power,
};
#[cfg(verus_keep_ghost)]
use rtdb_scalar::limbs::{base, low, place};

#[cfg(verus_keep_ghost)]
verus! {

/// The number that the digits write in base 2^64, the highest first.
#[verifier::opaque]
pub open spec fn joined(digits: Seq<u64>) -> int
    decreases digits.len(),
{
    if digits.len() == 0 { 0 } else { joined(digits.drop_last()) * base() + digits.last() }
}

/// `n` is an odd number times `2^at`.
pub open spec fn odd_at(n: int, at: nat) -> bool { exists|odd: int| #[trigger] is_odd_part(n, at, odd) }

pub open spec fn is_odd_part(n: int, at: nat, odd: int) -> bool { odd % 2 == 1 && odd >= 0 && n == odd * pow2(at) }

}

/// The place of the lowest bit, and `None` for zero.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None ==> value(*limbs) == 0,
        out matches Some(at) ==> at < 2240 && odd_at(value(*limbs), at as nat),
))]
fn lowest(limbs: &[u64; LIMBS]) -> Option<u32> {
    let mut i = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant i <= LIMBS, limbs@.len() == LIMBS, low(limbs@, i as nat) == 0,
        decreases LIMBS - i,
    ))]
    while i < LIMBS {
        let limb = limbs[i];
        if limb != 0 {
            let mut left = limb;
            let mut at = 0u32;
            #[cfg(verus_keep_ghost)]
            proof! { lemma2_to64(); lemma2_to64_rest(); }
            #[cfg_attr(verus_keep_ghost, verus_spec(
                invariant left > 0, limb == left * pow2(at as nat), at < 64,
                decreases left,
            ))]
            while left % 2 == 0 {
                left /= 2;
                #[cfg(verus_keep_ghost)]
                proof! {
                    let unit = pow2(at as nat) as int;
                    lemma2_to64(); lemma2_to64_rest();
                    lemma_pow2_unfold(at as nat + 1);
                    assert(limb == left * (2 * unit)) by (nonlinear_arith) requires limb == (2 * left) * unit;
                    if at == 63 {
                        assert(limb >= 2 * unit) by (nonlinear_arith) requires limb == left * (2 * unit), left > 0, unit > 0;
                        lemma_pow2_unfold(64);
                    }
                }
                at += 1;
            }
            #[cfg(verus_keep_ghost)]
            proof! {
                let (all, k) = (LIMBS as nat, i as nat);
                let (unit, small, wide) = (place(k), pow2(at as nat) as int, pow2((63 - at) as nat) as int);
                split_at(limbs@, k + 1, all);
                place_is_a_power(k);
                lemma2_to64(); lemma2_to64_rest();
                lemma_pow2_adds(at as nat, (63 - at) as nat);
                lemma_pow2_unfold(64);
                lemma_pow2_adds(at as nat, 64 * k);
                assert(at as nat + 64 * k == (i * 64 + at) as nat);
                assert(at as nat + (63 - at) as nat == 63);
                let more = tail(limbs@, k + 1, all) * wide;
                let odd = left + 2 * more;
                assert(more >= 0) by (nonlinear_arith) requires more == tail(limbs@, k + 1, all) * wide, tail(limbs@, k + 1, all) >= 0, wide > 0;
                lemma_pow2_pos((63 - at) as nat);
                assert(low(limbs@, all) == odd * (small * unit)) by (nonlinear_arith)
                    requires
                        low(limbs@, all) == limb * unit + tail(limbs@, k + 1, all) * (unit * base()),
                        limb == left * small, base() == 2 * (small * wide), odd == left + 2 * more, more == tail(limbs@, k + 1, all) * wide;
                assert(is_odd_part(value(*limbs), (i * 64 + at) as nat, odd));
            }
            return Some(i as u32 * 64 + at);
        }
        #[cfg(verus_keep_ghost)]
        proof! { assert(limb * place(i as nat) == 0) by (nonlinear_arith) requires limb == 0; }
        i += 1;
    }
    None
}

/// The odd part of the number in 64-bit digits, the highest first and not zero, and the power of two beside it. `None` for
/// zero.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None ==> value(*limbs) == 0,
        out matches Some(parts) ==> {
            &&& parts.1 < 2240 && parts.0@.len() > 0 && parts.0@[0] != 0
            &&& is_odd_part(value(*limbs), parts.1 as nat, joined(parts.0@))
        },
))]
pub(super) fn odd_part(limbs: &[u64; LIMBS]) -> Option<(Vec<u64>, u32)> {
    let (at, high) = match (lowest(limbs), highest(limbs)) {
        (Some(at), Some(high)) => (at, high),
        _ => return None,
    };
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost total = value(*limbs);
        let ghost odd = choose|odd: int| #[trigger] is_odd_part(total, at as nat, odd);
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        lemma_pow2_pos(at as nat);
        if high < at {
            if high as nat + 1 < at as nat { vstd::arithmetic::power2::lemma_pow2_strictly_increases(high as nat + 1, at as nat); }
            assert(total >= pow2(at as nat)) by (nonlinear_arith) requires total == odd * pow2(at as nat), odd >= 1, pow2(at as nat) > 0;
        }
    }
    let mut left = (high - at) / 64 + 1;
    let mut digits: Vec<u64> = Vec::new();
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost mut past = total; }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(joined(digits@) == 0) by { reveal(joined); }
        let top = (at + 64 * left) as nat;
        if high as nat + 1 < top { vstd::arithmetic::power2::lemma_pow2_strictly_increases(high as nat + 1, top); }
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            total == value(*limbs), at <= high < 2240, left <= (high - at) / 64 + 1,
            digits@.len() == (high - at) / 64 + 1 - left,
            0 <= past < pow2((at + 64 * left) as nat),
            total == joined(digits@) * pow2((at + 64 * left) as nat) + past,
            digits@.len() > 0 ==> digits@[0] != 0,
            total >= pow2(high as nat),
        decreases left,
    ))]
    while left > 0 {
        left -= 1;
        let digit = window(limbs, at + 64 * left);
        #[cfg(verus_keep_ghost)]
        proof! {
            let p = (at + 64 * left) as nat;
            let (unit, before) = (pow2(p) as int, joined(digits@));
            let above = choose|above: int| #[trigger] shows(limbs@, p, above, digit);
            let rest = under(limbs@, p);
            lemma2_to64(); lemma2_to64_rest();
            lemma_pow2_pos(p);
            lemma_pow2_adds(64, p);
            assert(64 + p == (at + 64 * (left + 1)) as nat);
            assert(total == above * (base() * unit) + (digit * unit + rest)) by (nonlinear_arith)
                requires total == (above * base() + digit) * unit + rest;
            assert(0 <= digit * unit + rest < base() * unit) by (nonlinear_arith)
                requires 0 <= digit <= base() - 1, 0 <= rest < unit;
            one_division(base() * unit, before, past, above, digit * unit + rest);
            let next = digits@.push(digit);
            assert(next.drop_last() =~= digits@);
            reveal(joined);
            assert(joined(next) == before * base() + digit);
            if digits@.len() == 0 {
                // The highest bit lies in the first digit.
                assert(before == 0);
                if p < high as nat { vstd::arithmetic::power2::lemma_pow2_strictly_increases(p, high as nat); }
                assert(digit != 0) by (nonlinear_arith) requires digit * unit + rest >= unit, rest < unit;
            }
            past = rest;
        }
        digits.push(digit);
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert((at + 64 * left) as nat == at as nat);
        assert(odd * pow2(at as nat) + 0 == joined(digits@) * pow2(at as nat) + past);
        one_division(pow2(at as nat) as int, odd, 0, joined(digits@), past);
    }
    Some((digits, at))
}
