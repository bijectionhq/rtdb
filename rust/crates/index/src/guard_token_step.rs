//! The version in front of a sealed read guard.
//!
//! `verification/verus/w37_c04_steps` mounts this file and Cargo Verus checks it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The bytes of a token whose sealed premise has `sealed` bytes: four for the version, and never past the largest length.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out as int == if sealed + 4 <= usize::MAX { sealed + 4 } else { usize::MAX as int },
))]
pub(super) fn token_len(sealed: usize) -> usize {
    if sealed <= usize::MAX - 4 {
        sealed + 4
    } else {
        usize::MAX
    }
}

/// Whether a token of the version `told` opens in a build that issues `own`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> told == own))]
pub(super) fn opens(told: u32, own: u32) -> bool {
    told == own
}
