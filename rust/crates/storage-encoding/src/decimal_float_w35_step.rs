//! Which operation rounds a decimal to binary64.
//!
//! `verification/verus/w35_c08_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Rounding {
    /// Zero has no sign.
    Zero,
    Infinite,
    /// The coefficient times a power of ten is an integer.
    Whole,
    /// The magnitude rounds to zero, which keeps the sign.
    Vanishing,
    Quotient,
}

#[cfg(verus_keep_ghost)]
verus! {

/// `out` rounds a decimal of these facts. An earlier fact settles the result before a later one is asked.
pub(super) open spec fn rounds(zero: bool, overflows: bool, whole: bool, underflows: bool, out: Rounding) -> bool {
    &&& out is Zero <==> zero
    &&& out is Infinite <==> !zero && overflows
    &&& out is Whole <==> !zero && !overflows && whole
    &&& out is Vanishing <==> !zero && !overflows && !whole && underflows
    &&& out is Quotient <==> !(zero || overflows || whole || underflows)
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures rounds(zero, overflows, whole, underflows, out)))]
pub(super) fn rounding(zero: bool, overflows: bool, whole: bool, underflows: bool) -> Rounding {
    if zero {
        Rounding::Zero
    } else if overflows {
        Rounding::Infinite
    } else if whole {
        Rounding::Whole
    } else if underflows {
        Rounding::Vanishing
    } else {
        Rounding::Quotient
    }
}
