//! When a filtered birth has to be staged, and which attempts at one still run.
//!
//! `verification/verus/w29_c07_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether a filtered birth is refused for want of a staged attempt: a store that retires files by window collects the files of
/// a birth that nobody staged.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> (staged || !windowed)))]
pub(super) fn owes_staging(staged: bool, windowed: bool) -> bool {
    windowed && !staged
}

/// How often a filtered root was written, counting the attempt that starts now. `None` once `most` were overtaken.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> spent >= most,
        out matches Some(now) ==> now == spent + 1 && now <= most,
))]
#[allow(clippy::arithmetic_side_effects, reason = "Verus proves the sum in range.")]
pub(super) fn next_write(spent: usize, most: usize) -> Option<usize> {
    if spent < most { Some(spent + 1) } else { None }
}
