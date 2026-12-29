//! The powers of ten, for the proofs over decimals.
//!
//! No statement here has a quantifier, so there is no trigger. The module holds nothing outside a proof.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn tens(power: nat) -> int
    decreases power,
{
    if power == 0 { 1 } else { 10 * tens((power - 1) as nat) }
}

pub proof fn tens_rise(low: nat, high: nat)
    requires low <= high,
    ensures 1 <= tens(low) <= tens(high),
    decreases high,
{
    reveal(tens);
    if high == 0 {
        assert(tens(high) == 1);
    } else if low == high {
        tens_rise((low - 1) as nat, (high - 1) as nat);
    } else {
        tens_rise(low, (high - 1) as nat);
    }
}

/// Places that are taken in two steps.
pub proof fn tens_add(a: nat, b: nat)
    ensures tens(a + b) == tens(a) * tens(b),
    decreases b,
{
    reveal(tens);
    if b > 0 {
        tens_add(a, (b - 1) as nat);
        assert((a + b - 1) as nat == a + (b - 1) as nat);
        assert(tens(a + b) == 10 * tens(a + (b - 1) as nat));
        assert(tens(a) * (10 * tens((b - 1) as nat)) == 10 * (tens(a) * tens((b - 1) as nat))) by (nonlinear_arith);
    } else {
        assert(tens(a) * 1 == tens(a));
    }
}

}
