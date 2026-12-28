//! Which rows of a sorted group a percentile reads, decided exactly.
//!
//! A fraction in `[0, 1]` is a binary64, so it is exactly `significand / 2^shift` (`fraction`, over
//! `float_bits::significand_of` and `place_of`). Over `count` sorted rows:
//!
//! - `PERCENTILE_DISC` reads the row at `rank` (from 0), the first whose cumulative share `(rank + 1) / count` reaches
//!   the fraction (`discrete_ranks`): `ceil(fraction * count) - 1`, and row 0 for a zero fraction.
//! - `PERCENTILE_CONT` reads position `fraction * (count - 1)`: the row `low` below it and the row `high` above it,
//!   which is `low` exactly when the position is a whole row (`continuous_ranks`). `rest / 2^shift` is the part of a
//!   row past `low` that the interpolation weighs.
//!
//! Both decide in integers, so no rounding of `fraction * count` through binary64 moves the row: the rank is that of
//! the fraction's exact value. Lean `RTDB.Query.Aggregates` states the same ranks (`discreteRanks`, `continuousRanks`),
//! proves them unique and within the rows (`discreteRanks_unique`, `discreteRank_within`, `continuousRanks_unique`,
//! `continuousHigh_within`), and its controls show the floored discrete rank and a high row equal to the low one are
//! wrong. Verus area `percentile` proves the code against the specs, and link area `percentile` proves the specs equal
//! to the Lean ones.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;
#[cfg(verus_keep_ghost)]
use vstd::arithmetic::div_mod::{lemma_fundamental_div_mod, lemma_mod_pos_bound};
#[cfg(verus_keep_ghost)]
use vstd::arithmetic::power2::{lemma2_to64, lemma2_to64_rest, lemma_pow2_adds, lemma_pow2_strictly_increases, pow2};
#[cfg(verus_keep_ghost)]
use vstd::bits::{lemma_u128_shl_is_mul, lemma_u64_shl_is_mul};

#[cfg(verus_keep_ghost)]
verus! {

/// `PERCENTILE_DISC` of the fraction `numerator / whole` over `count` sorted rows reads the row at `rank`: its
/// cumulative share reaches the fraction, and no earlier row's does. Lean `RTDB.Query.Aggregates.discreteRanks`.
// lean-link: percentile = RTDB.Query.Aggregates.discreteRanks
pub open spec fn discrete_ranks(count: nat, numerator: nat, whole: nat, rank: nat) -> bool {
    numerator * count <= rank * whole + whole && (rank == 0 || rank * whole < numerator * count)
}

/// `PERCENTILE_CONT` of the fraction `numerator / whole` over `positions + 1` sorted rows reads position
/// `numerator / whole * positions`: it lies in the row `low` or less than one row past it, and `high` is the next row
/// unless the position is `low` itself. Lean `RTDB.Query.Aggregates.continuousRanks`.
// lean-link: percentile = RTDB.Query.Aggregates.continuousRanks
pub open spec fn continuous_ranks(positions: nat, numerator: nat, whole: nat, low: nat, high: nat) -> bool {
    low * whole <= numerator * positions && numerator * positions < low * whole + whole && low <= high
        && high <= low + 1 && (high == low ==> low * whole == numerator * positions)
        && (low * whole == numerator * positions ==> high == low)
}

/// `2^128` lies beyond every `u128`, and so does every larger power.
proof fn beyond_u128(shift: nat)
    requires
        shift >= 128,
    ensures
        pow2(shift) > u128::MAX,
{
    lemma2_to64();
    lemma2_to64_rest();
    lemma_pow2_adds(64, 64);
    assert(pow2(128) == 0x1_0000_0000_0000_0000 * 0x1_0000_0000_0000_0000);
    if shift > 128 {
        lemma_pow2_strictly_increases(128, shift);
    }
}

/// `2^shift` as a `u128` below `2^128`.
proof fn within_u128(shift: nat)
    requires
        shift < 128,
    ensures
        1 <= pow2(shift) <= u128::MAX,
{
    lemma2_to64();
    lemma2_to64_rest();
    lemma_pow2_adds(64, 63);
    if shift < 127 {
        lemma_pow2_strictly_increases(shift, 127);
    }
    if shift > 0 {
        lemma_pow2_strictly_increases(0, shift);
    }
}

}

/// A fraction in `[0, 1]`, given as its bits, exactly: `significand / 2^shift` with the binary64 significand and the
/// place of its lowest bit (`1074 - place`), so the significand is at most `2^shift`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        rtdb_value::float_bits::magnitude_of(bits) <= 0x3ff0_0000_0000_0000,
    ensures
        out.0 as nat == rtdb_value::float_bits::significand_of(bits),
        out.1 as nat + rtdb_value::float_bits::place_of(bits) == 1074,
        52 <= out.1 <= 1074,
        out.0 as nat <= pow2(out.1 as nat),
))]
pub fn fraction(bits: u64) -> (u64, u32) {
    let magnitude = if bits >= 0x8000_0000_0000_0000 { bits - 0x8000_0000_0000_0000 } else { bits };
    let field = magnitude / 0x0010_0000_0000_0000;
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(magnitude as nat == rtdb_value::float_bits::magnitude_of(bits));
        lemma_fundamental_div_mod(magnitude as int, 0x0010_0000_0000_0000);
        lemma_mod_pos_bound(magnitude as int, 0x0010_0000_0000_0000);
        assert(field * 0x0010_0000_0000_0000 <= magnitude < field * 0x0010_0000_0000_0000 + 0x0010_0000_0000_0000);
        assert(field <= 1023);
    };
    let fraction = magnitude - field * 0x0010_0000_0000_0000;
    let significand = if field == 0 { fraction } else { fraction + 0x0010_0000_0000_0000 };
    let place = if field == 0 { 0 } else { field - 1 };
    let shift = (1074 - place) as u32;
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(field as nat == rtdb_value::float_bits::field_of(bits));
        assert(fraction as nat == rtdb_value::float_bits::fraction_of(bits));
        assert(significand as nat == rtdb_value::float_bits::significand_of(bits));
        assert(place as nat == rtdb_value::float_bits::place_of(bits));
        lemma2_to64();
        lemma2_to64_rest();
        if field == 1023 {
            // One: the magnitude is 1.0's bits, so the significand is the hidden bit alone.
            assert(fraction == 0);
            assert(shift == 52);
        } else {
            assert(significand < 0x0020_0000_0000_0000);
            assert(shift >= 53);
            if shift > 53 {
                lemma_pow2_strictly_increases(53, shift as nat);
            }
        }
    };
    (significand, shift)
}

/// The row `PERCENTILE_DISC` reads, from 0, for the fraction `numerator / 2^shift` of `count` sorted rows: the least
/// rank whose cumulative share reaches the fraction.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        1 <= count,
        numerator as nat <= pow2(shift as nat),
    ensures
        discrete_ranks(count as nat, numerator as nat, pow2(shift as nat), out as nat),
        out < count,
))]
pub fn discrete(count: u64, numerator: u64, shift: u32) -> u64 {
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(numerator as int * count as int <= u128::MAX) by (nonlinear_arith)
            requires
                numerator <= u64::MAX,
                count <= u64::MAX,
        ;
        assert(numerator as nat * count as nat <= pow2(shift as nat) * count as nat) by (nonlinear_arith)
            requires
                numerator as nat <= pow2(shift as nat),
        ;
    };
    let product = numerator as u128 * count as u128;
    if product == 0 {
        // A zero fraction reads the first row.
        return 0;
    }
    if shift >= 128 {
        // The fraction is below one row's share: the first row reaches it.
        #[cfg(verus_keep_ghost)]
        proof! { beyond_u128(shift as nat); };
        return 0;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        within_u128(shift as nat);
        lemma_u128_shl_is_mul(1, shift as u128);
    };
    let whole = 1u128 << shift;
    let rank = (product - 1) / whole;
    #[cfg(verus_keep_ghost)]
    proof! {
        let (p, w, r) = ((product - 1) as int, whole as int, rank as int);
        assert(w == pow2(shift as nat));
        lemma_fundamental_div_mod(p, w);
        lemma_mod_pos_bound(p, w);
        assert(r * w <= p < r * w + w) by (nonlinear_arith)
            requires
                p == w * r + p % w,
                0 <= p % w < w,
        ;
        assert(r < count) by (nonlinear_arith)
            requires
                r * w <= p,
                p < numerator as int * count as int,
                numerator as int * count as int <= w * count as int,
                w >= 1,
        ;
    };
    rank as u64
}

/// The rows `PERCENTILE_CONT` reads for the fraction `numerator / 2^shift` of `positions + 1` sorted rows: the row
/// `low` at or below position `fraction * positions`, the row `high` at or above it, and the part of a row past
/// `low`, `rest / 2^shift`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        numerator as nat <= pow2(shift as nat),
    ensures
        continuous_ranks(positions as nat, numerator as nat, pow2(shift as nat), out.0 as nat, out.1 as nat),
        out.1 <= positions,
        out.2 as int == numerator as int * positions as int - out.0 as int * pow2(shift as nat),
))]
pub fn continuous(positions: u64, numerator: u64, shift: u32) -> (u64, u64, u128) {
    #[cfg(verus_keep_ghost)]
    proof! {
        assert((numerator as int * positions as int) < u128::MAX) by (nonlinear_arith)
            requires
                numerator <= u64::MAX,
                positions <= u64::MAX,
        ;
        assert(numerator as nat * positions as nat <= pow2(shift as nat) * positions as nat) by (nonlinear_arith)
            requires
                numerator as nat <= pow2(shift as nat),
        ;
    };
    let product = numerator as u128 * positions as u128;
    if shift >= 128 {
        // The position lies within the first row.
        #[cfg(verus_keep_ghost)]
        proof! {
            beyond_u128(shift as nat);
            assert(product > 0 ==> positions >= 1) by (nonlinear_arith)
                requires
                    product == numerator as int * positions as int,
            ;
        };
        return (0, if product == 0 { 0 } else { 1 }, product);
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        within_u128(shift as nat);
        lemma_u128_shl_is_mul(1, shift as u128);
    };
    let whole = 1u128 << shift;
    let low = product / whole;
    let rest = product % whole;
    #[cfg(verus_keep_ghost)]
    proof! {
        let (p, w, l) = (product as int, whole as int, low as int);
        assert(w == pow2(shift as nat));
        lemma_fundamental_div_mod(p, w);
        lemma_mod_pos_bound(p, w);
        assert(l * w + rest as int == p && 0 <= rest < w) by (nonlinear_arith)
            requires
                p == w * l + p % w,
                rest as int == p % w,
                0 <= p % w < w,
        ;
        assert(l * w <= positions as int * w) by (nonlinear_arith)
            requires
                l * w <= p,
                p <= w * positions as int,
        ;
        assert(l <= positions) by (nonlinear_arith)
            requires
                l * w <= positions as int * w,
                w >= 1,
        ;
        assert(rest > 0 ==> l < positions) by (nonlinear_arith)
            requires
                l * w + rest as int == p,
                p <= w * positions as int,
                w >= 1,
        ;
    };
    let high = if rest == 0 { low } else { low + 1 };
    (low as u64, high as u64, rest)
}

/// `2^-shift` as binary64 bits, exactly, for a fraction's shift (`52..=1074`): a normal power of two down to `2^-1022`,
/// then a subnormal one. Its value times `2^1074` is `2^(1074 - shift)` (`float_bits::scaled_of`), so the weight
/// `rest * 2^-shift` that `PERCENTILE_CONT` interpolates by is the exact `rest / 2^shift` rounded once.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        52 <= shift <= 1074,
    ensures
        rtdb_value::float_bits::scaled_of(out) == pow2((1074 - shift) as nat),
))]
pub fn power_below_one(shift: u32) -> u64 {
    if shift <= 1022 {
        let field = (1023 - shift) as u64;
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma2_to64();
            lemma2_to64_rest();
            assert(field * pow2(52) <= u64::MAX) by (nonlinear_arith)
                requires
                    1 <= field <= 971,
                    pow2(52) == 0x0010_0000_0000_0000,
            ;
            lemma_u64_shl_is_mul(field, 52);
            let bits = field * 0x0010_0000_0000_0000;
            assert(bits < 0x8000_0000_0000_0000);
            assert(rtdb_value::float_bits::magnitude_of((field << 52) as u64) == bits);
            assert(bits / 0x0010_0000_0000_0000 == field);
            assert(rtdb_value::float_bits::field_of((field << 52) as u64) == field);
            assert(rtdb_value::float_bits::fraction_of((field << 52) as u64) == 0);
            assert(rtdb_value::float_bits::significand_of((field << 52) as u64) == 0x0010_0000_0000_0000);
            assert(rtdb_value::float_bits::place_of((field << 52) as u64) == (1022 - shift) as nat);
            rtdb_value::float_bits::scale_pow2((1022 - shift) as nat);
            lemma_pow2_adds(52, (1022 - shift) as nat);
            assert(52 + (1022 - shift) as nat == (1074 - shift) as nat);
        };
        field << 52
    } else {
        let power = (1074 - shift) as u64;
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma2_to64();
            lemma2_to64_rest();
            if power < 52 {
                lemma_pow2_strictly_increases(power as nat, 52);
            }
            assert(pow2(power as nat) < 0x0010_0000_0000_0000);
            lemma_u64_shl_is_mul(1, power);
            let bits = pow2(power as nat);
            assert(rtdb_value::float_bits::magnitude_of((1u64 << power) as u64) == bits);
            assert(bits / 0x0010_0000_0000_0000 == 0);
            assert(rtdb_value::float_bits::field_of((1u64 << power) as u64) == 0);
            assert(rtdb_value::float_bits::significand_of((1u64 << power) as u64) == bits);
            assert(rtdb_value::float_bits::place_of((1u64 << power) as u64) == 0);
            assert(rtdb_value::float_bits::scale(0) == 1);
        };
        1u64 << power
    }
}
