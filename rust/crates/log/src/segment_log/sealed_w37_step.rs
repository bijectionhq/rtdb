//! Which segment records keep that are gathered into one send.
//!
//! `verification/verus/w37_c04_steps` mounts this file and Cargo Verus checks it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whose segment two sides keep together.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Kept {
    First,
    Second,
    /// They were sealed for different segments, so no segment takes both.
    Neither,
}

#[cfg(verus_keep_ghost)]
verus! {

/// A side that names no segment follows the other one. Two that name one must agree.
pub(super) open spec fn kept(first_bound: bool, second_bound: bool, same: bool) -> Kept {
    if !first_bound {
        Kept::Second
    } else if !second_bound || same {
        Kept::First
    } else {
        Kept::Neither
    }
}

}

/// Whose segment two sides keep, where a side is bound if it names one, and `same` says that both name the same.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == kept(first_bound, second_bound, same)))]
pub(super) fn joined(first_bound: bool, second_bound: bool, same: bool) -> Kept {
    if first_bound && second_bound && !same {
        return Kept::Neither;
    }
    if first_bound {
        Kept::First
    } else {
        Kept::Second
    }
}
