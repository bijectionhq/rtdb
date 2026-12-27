//! Where the walk below a seat's segment goes from a segment that continues another.
//!
//! `verification/verus/w36_c07_steps` mounts this file and `rust/crates/log` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What stands below a segment.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Below<S, E> {
    /// An empty segment that the seat rolled through. The walk goes on from it.
    Empty(S),
    /// The end of the records below.
    End(E),
    /// No record.
    Nothing,
}

#[cfg(verus_keep_ghost)]
verus! {

/// Only an empty segment is walked through. The end that the predecessor names is never passed over otherwise.
pub(crate) open spec fn stands_below<S, E>(empty: Option<S>, end: E) -> Below<S, E> {
    match empty {
        Some(segment) => Below::Empty(segment),
        None => Below::End(end),
    }
}

}

/// What stands below a segment whose predecessor ends at `end`, where `empty` is that predecessor if the seat rolled
/// through it and it holds no record.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == stands_below(empty, end)))]
pub(crate) fn below_segment<S, E>(empty: Option<S>, end: E) -> Below<S, E> {
    match empty {
        Some(segment) => Below::Empty(segment),
        None => Below::End(end),
    }
}
