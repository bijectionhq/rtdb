//! Whole numbers of any size, as `ratio.rs` uses them. The arithmetic of each function is one call of `num_bigint`, and
//! `wide_step.rs` cuts a number into digits and back.
//!
//! The Verus area `exact_sum` replaces this file with a specification of the same functions, so the proof takes the
//! arithmetic of `num_bigint` from production.

use num_bigint::BigUint;

#[path = "wide_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod wide_step;

pub(super) type Wide = BigUint;

/// How many bits the number has.
pub(super) fn bits(n: &Wide) -> u64 { n.bits() }

pub(super) fn shifted(n: &Wide, by: u64) -> Wide { n << by }

pub(super) fn at_least(left: &Wide, right: &Wide) -> bool { left >= right }

/// `n / by`, rounded down.
#[allow(clippy::expect_used, reason = "The only caller, `ratio::divided`, asks for a quotient of 64 bits, as Verus proves.")]
pub(super) fn quotient(n: &Wide, by: &Wide) -> u64 {
    let whole = n / by;
    let mut limbs = whole.iter_u64_digits();
    wide_step::one_limb(limbs.len(), limbs.next()).expect("the quotient fits 64 bits")
}

pub(super) fn remainder(n: &Wide, by: &Wide) -> Wide { n % by }

/// The number that digits of 32 bits write, the lowest first.
pub(super) fn of_halves(halves: &[u32]) -> Wide { BigUint::from_slice(halves) }

pub(super) fn of(n: u128) -> Wide { of_halves(&wide_step::halves(n)) }
