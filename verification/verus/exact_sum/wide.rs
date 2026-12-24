//! The specification that stands for `exact_sum/wide.rs`: whole numbers and their arithmetic.

use vstd::{arithmetic::power2::pow2, prelude::*};
use crate::limbs::base;
use crate::ratio::low_halves;

verus! {

#[verifier::external_body]
pub struct Wide { held: u8 }

pub uninterp spec fn number(n: Wide) -> nat;

#[verifier::external_body]
pub fn bits(n: &Wide) -> (out: u64)
    requires number(*n) > 0,
    ensures out > 0, pow2((out - 1) as nat) <= number(*n) < pow2(out as nat), out < 0x1_0000_0000_0000,
{ unimplemented!() }

#[verifier::external_body]
pub fn shifted(n: &Wide, by: u64) -> (out: Wide)
    ensures number(out) == number(*n) * pow2(by as nat),
{ unimplemented!() }

#[verifier::external_body]
pub fn at_least(left: &Wide, right: &Wide) -> (out: bool)
    ensures out == (number(*left) >= number(*right)),
{ unimplemented!() }

#[verifier::external_body]
pub fn quotient(n: &Wide, by: &Wide) -> (out: u64)
    requires number(*by) > 0, number(*n) < number(*by) * base(),
    ensures out == number(*n) / number(*by),
{ unimplemented!() }

#[verifier::external_body]
pub fn remainder(n: &Wide, by: &Wide) -> (out: Wide)
    requires number(*by) > 0,
    ensures number(out) == number(*n) % number(*by),
{ unimplemented!() }

#[verifier::external_body]
pub fn of_halves(halves: &[u32]) -> (out: Wide)
    ensures number(out) == low_halves(halves@, halves@.len()),
{ unimplemented!() }

#[verifier::external_body]
pub fn of(n: u128) -> (out: Wide)
    ensures number(out) == n,
{ unimplemented!() }

}
