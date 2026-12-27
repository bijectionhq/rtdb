//! Which length of a capability chain a server reads.
//!
//! `verification/verus/w37_c05_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(super) enum Length {
    Empty,
    TooLong,
    Fits,
}

/// How the length of a chain stands beside the longest that a header carries.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Empty <==> length == 0,
    out is Fits <==> 0 < length <= most,
))]
pub(super) fn measured(length: usize, most: usize) -> Length {
    if length == 0 {
        Length::Empty
    } else if length > most {
        Length::TooLong
    } else {
        Length::Fits
    }
}
