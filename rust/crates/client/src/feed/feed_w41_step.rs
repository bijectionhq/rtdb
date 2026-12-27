//! What a page that is not admitted is to its feed.
//!
//! `verification/verus/w41_c02_steps` mounts this file and `rust/crates/client` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Why the caller gets nothing of a page.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Missed {
    /// A page went by before it. Another feed at the same cursor makes that good.
    Gap,
    /// No server that follows the protocol sends it.
    Malformed,
}

/// `outside_window` says that the page is refused only for where it starts or ends.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Gap <==> outside_window,
    out is Malformed <==> !outside_window,
))]
pub(super) fn missed(outside_window: bool) -> Missed {
    if outside_window { Missed::Gap } else { Missed::Malformed }
}
