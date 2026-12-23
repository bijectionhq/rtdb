//! Whole numbers of any size, as `ratio.rs` uses them.
//!
//! The Verus area `exact_sum` replaces this file with a specification of the same functions, so the proof takes the
//! arithmetic of `num_bigint` from production.

use std::cmp::Ordering;

use num_bigint::BigUint;
use num_traits::ToPrimitive;

use super::nearest::Rest;

pub(super) type Wide = BigUint;

/// How many bits the number has.
pub(super) fn bits(n: &Wide) -> u64 { n.bits() }

pub(super) fn shifted(n: &Wide, by: u64) -> Wide { n << by }

pub(super) fn at_least(left: &Wide, right: &Wide) -> bool { left >= right }

/// The quotient, which fits 64 bits, and the rest against half of the divisor.
#[allow(clippy::expect_used, reason = "`rounded_ratio` scales both sides so that the quotient has at most 53 bits, as Verus proves.")]
pub(super) fn divided(n: &Wide, by: &Wide) -> (u64, Rest) {
    let quotient = (n / by).to_u64().expect("a rounded significand fits 64 bits");
    let rest: Wide = n % by;
    (quotient, match (rest << 1usize).cmp(by) {
        Ordering::Less => Rest::Less,
        Ordering::Equal => Rest::Half,
        Ordering::Greater => Rest::More,
    })
}

/// The number in limbs, the lowest first.
pub(super) fn of_limbs<const N: usize>(limbs: &[u64; N]) -> Wide {
    let mut bytes = Vec::with_capacity(N * 8);
    for limb in limbs { bytes.extend_from_slice(&limb.to_le_bytes()); }
    BigUint::from_bytes_le(&bytes)
}

pub(super) fn of(n: u128) -> Wide { BigUint::from(n) }
