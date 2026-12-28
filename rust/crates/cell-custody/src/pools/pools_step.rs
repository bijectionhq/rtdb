//! Which pools a node of the cell opens the log of, and which databases have a feed key.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether two names of pools, or of storage domains, are one. A node opens no log outside its own domain.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (asked@ == own@),
))]
pub(super) fn names_same(asked: &str, own: &str) -> bool {
    asked == own
}

/// Whether the record of a database names a feed. The record that fences an id names none.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !fences,
))]
pub(super) fn names_feed(fences: bool) -> bool {
    !fences
}
