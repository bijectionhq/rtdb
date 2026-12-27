//! Which database a bound name serves.
//!
//! `verification/verus/w33_c09_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The database that a name serves, seen from the one that is asked for.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Bound {
    Own,
    /// The one that the record of its loss names.
    Successor,
    Other,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(crate) open spec fn bound_as(own: bool, successor: bool) -> Bound {
    if own { Bound::Own } else if successor { Bound::Successor } else { Bound::Other }
}

}

/// What a bound name serves. One that still serves the database itself is never told as its successor.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == bound_as(own, successor),
        out is Own <==> own,
))]
pub(crate) fn bound_to(own: bool, successor: bool) -> Bound {
    if own {
        Bound::Own
    } else if successor {
        Bound::Successor
    } else {
        Bound::Other
    }
}
