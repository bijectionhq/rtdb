//! When a file view that was read without following is already the reader's.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Which view of a file the reading database opens.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum View {
    /// The file as it was published.
    Published,
    /// The file through every successor in the scope of the reader.
    Followed,
}

/// Only a reader of the published file may skip the look for successors.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> view is Published))]
pub(super) fn none_apply(view: View) -> bool {
    match view {
        View::Published => true,
        View::Followed => false,
    }
}
