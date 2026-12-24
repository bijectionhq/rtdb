//! Whole numbers of any size, as `ratio.rs` uses them. Each function is one call of `num_bigint`.
//!
//! The Verus area `exact_sum` replaces this file with a specification of the same functions, so the proof takes the
//! arithmetic of `num_bigint` from production.

use num_bigint::BigUint;
use num_traits::ToPrimitive;

pub(super) type Wide = BigUint;

/// How many bits the number has.
pub(super) fn bits(n: &Wide) -> u64 { n.bits() }

pub(super) fn shifted(n: &Wide, by: u64) -> Wide { n << by }

pub(super) fn at_least(left: &Wide, right: &Wide) -> bool { left >= right }

/// `n / by`, rounded down.
#[allow(clippy::expect_used, reason = "The only caller, `ratio::divided`, asks for a quotient of 64 bits, as Verus proves.")]
pub(super) fn quotient(n: &Wide, by: &Wide) -> u64 { (n / by).to_u64().expect("the quotient fits 64 bits") }

pub(super) fn remainder(n: &Wide, by: &Wide) -> Wide { n % by }

/// The number that digits of 32 bits write, the lowest first.
pub(super) fn of_halves(halves: &[u32]) -> Wide { BigUint::from_slice(halves) }

pub(super) fn of(n: u128) -> Wide { BigUint::from(n) }
